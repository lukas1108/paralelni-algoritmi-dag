from __future__ import annotations
import os
import threading
import json
from enum import Enum
from typing import Callable, Dict, List, Optional, Any, Set, Tuple
import subprocess
from queue import Queue, Empty
import time
import traceback
from multiprocessing import Pool as MPPool
from multiprocessing import TimeoutError as MPTimeoutError


class State(Enum):
    PENDING = "PENDING"
    READY = "READY"
    RUNNING = "RUNNING"
    DONE = "DONE"
    FAILED = "FAILED"


class Node:

    def __init__(self, node_data: Dict[str, Any]):

        # POLJA
        self.id: str = node_data["id"]
        self.deps: List[str] = node_data.get("deps", [])
        self.action: Optional[Dict[str, Any]] = node_data.get("action")
        # os.path.normpath sluzi da normalizuje putanje  
        self.outputs: List[str] = [os.path.normpath(p) for p in node_data.get("outputs", [])]
        self.inputs: List[str] = [os.path.normpath(p) for p in node_data.get("inputs", [])]
        # prebacuje resurse u float
        raw_res = node_data.get("resources", {"CPU": 0, "RAM": 0}) # defaultno 0
        self.resources: Dict[str, float] = {
            "CPU": float(raw_res.get("CPU", 0)),
            "RAM": float(raw_res.get("RAM", 0)),
        }

        # ZAVISNOSTI
        self.pending_deps: int = len(self.deps)  # brojac nedovrsenih zavisnosti
        # inicijalno stanje je READY ako nema zavisnosti, inace PENDING
        self.state: State = State.READY if self.pending_deps == 0 else State.PENDING
        self.dependents: List[Node] = [] # lista cvorova koji z\vise od ovog
        self.dependency_nodes: List[Node] = [] # reference na zavisnosti (node objekti)

        # Greska ako postoji
        self.last_error: Optional[str] = None

    def __repr__(self): # kao toString
        return f"Node({self.id}, {self.state.value}, deps={self.pending_deps})"


class Graph:
    """
    Globalna reprezentacija grafa izracunavanja,
    sadrzi sve cvorove i obezbedjuje thread-safe pristup
    """
    def __init__(self):
        #iz JSON-a:
        self.nodes: Dict[str, Node] = {}
        self.capacity = {"CPU": 0.0, "RAM": 0.0}
        self.targets: List[str] = []

        # lock za sve operacije nad grafom i stanjima cvorova
        self.lock = threading.Lock()
        # condition variable za budjenje planera
        self.condition = threading.Condition(self.lock)

    def load_from_json(self, filepath: str) -> Tuple[bool, str]:
        """
        Ucitava graf iz JSON fajla. Vraca (success, message)
        """
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                data = json.load(f)

            # kapacitet i targets
            cap = data.get("capacity", {"CPU": 1, "RAM": 1})
            self.capacity = {"CPU": float(cap.get("CPU", 1)), "RAM": float(cap.get("RAM", 1))}
            if self.capacity["CPU"] < 0 or self.capacity["RAM"] < 0:
                return False, "Negativan capacity nije dozvoljen"
            self.targets = data.get("targets", [])

            # CVOROVI
            nodes_data = data.get("nodes", [])
            self.nodes = {}

            seen_ids: Set[str] = set() # sprecavamo duplikate
            # PRVI PROLAZ: validacija
            for nd in nodes_data:
                #validacija ID
                nid = nd.get("id")
                if not nid or not isinstance(nid, str):
                    return False, "Svi cvorovi moraju imati string 'id'"
                if nid in seen_ids:
                    return False, f"Duplikat id: {nid}"
                seen_ids.add(nid)

                # validacija resursa
                res = nd.get("resources", {})
                cpu = float(res.get("CPU", 0))
                ram = float(res.get("RAM", 0))
                if cpu < 0 or ram < 0:
                    return False, f"Negativni resursi za cvor {nid}"
                if cpu > self.capacity["CPU"]:
                    return False, f"Node {nid} zahteva vise CPU ({cpu}) nego sto ima ukupno ({self.capacity['CPU']})"
                if ram > self.capacity["RAM"]:
                    return False, f"Node {nid} zahteva vise RAM ({ram}) nego sto ima ukupno ({self.capacity['RAM']})"
                nd["resources"] = {"CPU": cpu, "RAM": ram}

                # self dependnecy i duplikati
                deps = nd.get("deps", [])
                if nid in deps:
                    return False, f"Self-dependency na {nid}"
                if len(deps) != len(set(deps)):
                    return False, f"Duplikat u deps liste za {nid}"

            # DRUGI PROLAZ: kreiraj Node objekte
            for node_data in nodes_data:
                node = Node(node_data)
                self.nodes[node.id] = node

            # povezivanje zavisnosti (deps -> dependency_nodes i dependents)
            for node in self.nodes.values():
                for dep_id in node.deps:
                    if dep_id not in self.nodes:
                        return False, f"Node {node.id} zavisi od nepostojeceg cvora {dep_id}"
                    dep_node = self.nodes[dep_id]
                    node.dependency_nodes.append(dep_node)
                    dep_node.dependents.append(node)

            return True, f"Graf ucitan uspesno: {len(self.nodes)} cvorova"

        except FileNotFoundError:
            return False, f"Fajl {filepath} ne postoji"
        except json.JSONDecodeError as e:
            return False, f"JSON parse greska: {e}"
        except Exception as e:
            return False, f"Greska pri ucitavanju: {e}"

    def reset(self):
        """Resetuje stanja svih cvorova na inicijalna stanja"""
        with self.lock: # bitan je lock!!!
            for node in self.nodes.values():
                node.pending_deps = len(node.deps)
                node.state = State.READY if node.pending_deps == 0 else State.PENDING
                node.last_error = None

    def get_node(self, node_id: str) -> Optional[Node]:
        """Vraca cvor po ID-u"""
        return self.nodes.get(node_id)

    def get_stats(self) -> Dict[str, Any]:
        """Vraca statistiku o grafu"""
        with self.lock: # takodje bitan lock jer se cita
            stats = {
                "total_nodes": len(self.nodes),
                "states": {
                    "PENDING": 0,
                    "READY": 0,
                    "RUNNING": 0,
                    "DONE": 0,
                    "FAILED": 0
                }
            }
            for node in self.nodes.values():
                stats["states"][node.state.value] += 1
            return stats

    def get_subgraph(self, target_id: str) -> Optional[Set[str]]:
        """
        Vraca podgraf (skup node ID-eva) potreban za izgradnju target-a:
        target + svi njegovi prethodnici
        """
        
        if target_id not in self.nodes:
            return None

        visited: Set[str] = set()

        def dfs(node_id: str):
            if node_id in visited:
                return
            visited.add(node_id)
            node = self.nodes[node_id]
            for dep_id in node.deps:
                dfs(dep_id)

        dfs(target_id)
        return visited

    # === ATOMICNE OPERACIJE ZA THREAD-SAFETY ===

    def try_start_with_resources(self, node_id: str, rr: "ResourceRegistry") -> bool:
        """
        Atomski proverava da je node READY, pokusava alokaciju resursa i prelazi u RUNNING
        """
        # zakljucaj graf da proveris stanje
        with self.lock:
            node = self.nodes.get(node_id)
            if not node or node.state != State.READY:
                return False
            cpu = float(node.resources.get("CPU", 0))
            ram = float(node.resources.get("RAM", 0))
        # alociraj resurse izvan graph.lock (stalan redosled zakljucavanja)
        if rr.allocate(cpu, ram):
            with self.lock:
                # potvrdi da je i dalje READY
                node = self.nodes.get(node_id)
                if node and node.state == State.READY:
                    node.state = State.RUNNING
                    return True
                # u medjuvremenu neko drugi je startovao cvor → vrati resurse
                rr.release(cpu, ram)
        return False

    def mark_node_done(self, node_id: str) -> List[str]:
        """
        Atomski oznacava cvor kao DONE i azurira zavisnike.
        Automatski 'guta' lance meta-cvorova (action=None) i oznacava ih DONE.
        Vraca listu ID-eva cvorova koji su postali READY (tj. imaju akciju).
        """
        with self.lock:
            node = self.nodes.get(node_id)
            if not node:
                return []

            node.state = State.DONE
            newly_ready: List[str] = []
            stack: List[Node] = []

            # Azuriraj neposredne zavisnike
            for dependent in node.dependents:
                dependent.pending_deps -= 1
                if dependent.pending_deps == 0 and dependent.state == State.PENDING:
                    if dependent.action is None:
                        # meta-cvor: odmah DONE i nastavi propagaciju
                        dependent.state = State.DONE
                        stack.append(dependent)
                    else:
                        dependent.state = State.READY
                        newly_ready.append(dependent.id)

            # "progutaj" ceo lanac meta-cvorova
            while stack:
                cur = stack.pop()
                for nxt in cur.dependents:
                    nxt.pending_deps -= 1
                    if nxt.pending_deps == 0 and nxt.state == State.PENDING:
                        if nxt.action is None:
                            nxt.state = State.DONE
                            stack.append(nxt)
                        else:
                            nxt.state = State.READY
                            newly_ready.append(nxt.id)

            self.condition.notify_all() # OBAVESTAVA NITI KOJE CEKAJU
            return newly_ready

    def mark_node_failed(self, node_id: str, error_msg: str) -> None:
        """Atomski oznacava cvor kao FAILED i budi niti cekace"""
        with self.lock:
            node = self.nodes.get(node_id)
            if not node:
                return
            node.state = State.FAILED
            node.last_error = error_msg
            self.condition.notify_all()

    def get_ready_nodes(self, subgraph: Optional[Set[str]] = None) -> List[str]:
        """
        Vraca listu ID-eva cvorova koji su READY.
        Ako je subgraph dat, vraca samo cvorove iz tog podgrafa
        """
        with self.lock:
            if subgraph is None:
                return [nid for nid, n in self.nodes.items() if n.state == State.READY]
            return [nid for nid in subgraph if (nid in self.nodes and self.nodes[nid].state == State.READY)]

    def is_build_complete(self, target_id: str) -> Tuple[bool, bool]:
        """
        Proverava da li je build zavrsen
        Vraca (is_complete, is_success)
        """
        with self.lock:
            target = self.nodes.get(target_id)
            if not target:
                return (True, False)
            if target.state == State.DONE:
                return (True, True)
            if target.state == State.FAILED:
                return (True, False)
            return (False, False)

    def has_running_builds(self) -> bool:
        """
        Proverava da li ima cvorova u RUNNING stanju, koristi se za clean komandu.
        """
        with self.lock:
            return any(node.state == State.RUNNING for node in self.nodes.values())

    def get_all_outputs(self) -> List[str]:
        """
        Vraca listu svih output fajlova iz svih cvorova, koristi se za clean.
        """
        with self.lock:
            all_outputs: List[str] = []
            for node in self.nodes.values():
                all_outputs.extend(node.outputs)
            return all_outputs


class ResourceRegistry:
    """
    Globalni registar resursa. Thread-safe pracenje slobodnih i zauzetih resursa
    """
    def __init__(self, cpu: float, ram: float):
        self.total_cpu = float(cpu)
        self.total_ram = float(ram)
        self.used_cpu = 0.0
        self.used_ram = 0.0

        self.lock = threading.Lock()

    def allocate(self, cpu: float, ram: float) -> bool:
        """
        Pokusava da rezervise resurse. Vraca False ako nema dovoljno.
        """
        with self.lock:
            if self.used_cpu + cpu <= self.total_cpu and self.used_ram + ram <= self.total_ram:
                self.used_cpu += cpu
                self.used_ram += ram
                return True
            return False

    def release(self, cpu: float, ram: float):
        """Oslobadja resurse"""
        with self.lock:
            self.used_cpu -= cpu
            self.used_ram -= ram
            # spreacavanje negativnih vrednosti:
            self.used_cpu = max(0.0, self.used_cpu)
            self.used_ram = max(0.0, self.used_ram)

    def get_status(self) -> Dict[str, float]:
        """Vraca trenutno stanje resursa"""
        with self.lock:
            return {
                "total_cpu": self.total_cpu,
                "total_ram": self.total_ram,
                "used_cpu": self.used_cpu,
                "used_ram": self.used_ram,
                "free_cpu": self.total_cpu - self.used_cpu,
                "free_ram": self.total_ram - self.used_ram
            }

class Future:
    """
    Objekat koji cuva rezultat asinhronog izvrsavanja.
    Thread-safe za visestruko pozivanje result/exception.
    """
    def __init__(self):
        self._result: Any = None
        self._exception: Optional[Exception] = None
        self._done = False
        
        # lock i condition za sinhronizaciju
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
    
    def set_result(self, value: Any):
        """Postavlja rezultat i budi sve niti koje cekaju"""
        with self._lock:
            if self._done:
                raise RuntimeError("Future je vec zavrsen")
            self._result = value
            self._done = True
            self._condition.notify_all()
    
    def set_exception(self, exc: Exception):
        """Postavlja izuzetak i budi sve niti koje cekaju"""
        with self._lock:
            if self._done:
                raise RuntimeError("Future je vec zavrsen")
            self._exception = exc
            self._done = True
            self._condition.notify_all()
    
    def done(self) -> bool:
        """Proverava da li je Future zavrsen"""
        with self._lock:
            return self._done
    
    def result(self, timeout: Optional[float] = None) -> Any:
        """
        Blokira dok se ne dobije rezultat ili ne istekne timeout.
        Vraca rezultat ili podize izuzetak ako ga je bilo.
        Koristi while petlju za zastitu od spurious wakeups.
        """
        with self._lock:
            if timeout is None:
                # bez timeouta: cekaj dok nije gotovo
                while not self._done:
                    self._condition.wait()
            else:
                # sa timeout-om: prati preostalo vrijeme
                end_time = time.time() + timeout
                remaining = timeout
                while not self._done:
                    if remaining <= 0:
                        raise TimeoutError("Zadatak se nije zavrsio u zadatom roku")
                    self._condition.wait(remaining)
                    remaining = end_time - time.time()
            
            # Ako je bilo greske
            if self._exception is not None:
                raise self._exception
            
            return self._result
    
    def exception(self, timeout: Optional[float] = None) -> Optional[Exception]:
        """
        Blokira dok se ne dobije rezultat ili ne istekne timeout.
        Vraca rezultat ili podize izuzetak ako ga je bilo.
        Koristi while petlju za zastitu od spurious wakeups.
        """
        with self._lock:
            if timeout is None:
                # bez timeouta: cekaj dok nije gotovo
                while not self._done:
                    self._condition.wait()
            else:
                # sa timeout-om: prati preostalo vrijeme
                end_time = time.time() + timeout
                remaining = timeout
                while not self._done:
                    if remaining <= 0:
                        raise TimeoutError("Zadatak se nije zavrsio u zadatom roku")
                    self._condition.wait(remaining)
                    remaining = end_time - time.time()
            
            return self._exception

class _Task:
    """Interna struktura koja predstavlja jedan zadatak u pool-u"""
    def __init__(self, func: Callable, args: Tuple, 
                 callback: Optional[Callable], callback_args: Optional[Tuple],
                 err_callback: Optional[Callable], err_args: Optional[Tuple],
                 future: Future):
        self.func = func
        self.args = args
        self.callback = callback
        self.callback_args = callback_args if callback_args is not None else ()
        self.err_callback = err_callback
        self.err_args = err_args if err_args is not None else ()
        self.future = future


class RafThreadPool:
    """
    Thread pool koji omogucava paralelno izvrsavanje zadataka.
    Enkapsulira upravljanje zivotom niti, rasporedjivanje zadataka i vracanje rezultata.
    """
    def __init__(self, num_workers: int = 4):
        self.num_workers = num_workers
        self._task_queue: Queue = Queue() # red zadataka
        
        # stanje pool-a
        self._closed = False
        self._terminated = False
        self._lock = threading.Lock()
        
        # brojac aktivnih niti
        self._active_count = 0
        self._active_lock = threading.Lock()
        
        # lista radnih niti
        self._workers = []
        
        # pokreni radne niti
        for i in range(num_workers):
            #daemon=False znaci da python nece automatski zavrsiti program dok workeri rade
            worker = threading.Thread(target=self._worker_loop, args=(i,), daemon=False)
            worker.start()
            self._workers.append(worker)
    
    def _worker_loop(self, worker_id: int):
        """
        Glavna petlja radne niti.
        Uzima zadatke iz reda, izvrsava ih i poziva callback-e.
        """
        while True:
            try:
                # uzmi zadatak iz reda (ceka max 0.1s)
                task: _Task = self._task_queue.get(timeout=0.1)
            except Empty:
                # ako nema zadataka, proveri da li je pool zatvoren
                with self._lock:
                    if self._closed and self._task_queue.empty():
                        break
                continue
            
            # ako je terminate pozvan, prekini obradu i pozovi err_callback
            with self._lock:
                if self._terminated:
                    error = RuntimeError("Pool je terminiran")
                    task.future.set_exception(error)
                    if task.err_callback:
                        try:
                            task.err_callback(error, *task.err_args)
                        except Exception as e:
                            print(f"[Worker-{worker_id}] Greska u err_callback: {e}")
                    self._task_queue.task_done()
                    continue
            
            # povecaj brojac aktivnih niti
            with self._active_lock:
                self._active_count += 1
            
            # pokusaj da izvrsis zadatak
            try:
                result = task.func(*task.args)
                task.future.set_result(result)
                
                # callback ako postoji
                if task.callback:
                    try:
                        task.callback(result, *task.callback_args)
                    except Exception as cb_exc:
                        print(f"[Worker-{worker_id}] Greska u callback-u: {cb_exc}")
            
            except Exception as exc:
                task.future.set_exception(exc)
                
                # pozovi err_callback ako postoji
                if task.err_callback:
                    try:
                        task.err_callback(exc, *task.err_args)
                    except Exception as err_cb_exc:
                        print(f"[Worker-{worker_id}] Greska u err_callback-u: {err_cb_exc}")
            
            finally:
                # smanji brojac aktivnih niti
                with self._active_lock:
                    self._active_count -= 1
                
                # oznaci zadatak kao zavrsen
                self._task_queue.task_done()
    
    def apply_async(self, func: Callable, args: Tuple = (), 
                    callback: Optional[Callable] = None, 
                    callback_args: Optional[Tuple] = None,
                    err_callback: Optional[Callable] = None,
                    err_args: Optional[Tuple] = None) -> Future:
    
        with self._lock:
            if self._closed:
                raise RuntimeError("Pool je zatvoren - ne mogu se dodavati novi zadaci")
            future = Future()
            task = _Task(func, args, callback, callback_args, err_callback, err_args, future)
            self._task_queue.put(task)
            return future
    
    def close(self):
        """
        Zatvara pool - ne mogu se dodavati novi zadaci.
        Postojeci zadaci u redu ce biti obradjeni.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
    
    def terminate(self):
        """
        Prekida slanje preostalih zadataka iz reda.
        Za svaki preostali zadatak poziva err_callback sa greskom.
        !!! Zadaci koji su vec preuzeti od strane workera ce biti dovrseni !!!
        """
        with self._lock:
            if self._terminated:
                return
            self._terminated = True
            self._closed = True
            
            # obradi sve preostale zadatke iz reda
            remaining_tasks = []
            while not self._task_queue.empty():
                try:
                    task = self._task_queue.get_nowait()
                    remaining_tasks.append(task)
                    self._task_queue.task_done()
                except Empty:
                    break
            
            # pozovi err_callback za sve preostale zadatke
            error = RuntimeError("Pool je terminiran")
            for task in remaining_tasks:
                task.future.set_exception(error)
                if task.err_callback:
                    try:
                        task.err_callback(error, *task.err_args)
                    except Exception as e:
                        print(f"[Terminate] Greska u err_callback: {e}")
    
    def join(self, timeout: Optional[float] = None):
        """
        Blokira dok sve radne niti ne zavrse.
        Mora se pozvati nakon close().
        """
        with self._lock:
            if not self._closed:
                raise RuntimeError("Pool mora biti zatvoren pre join()")
        
        # sackaj da se svi zadaci zavrse (task_done za svaki get)
        self._task_queue.join()
        
        # sacekaj da sve worker niti zavrse
        for worker in self._workers:
            worker.join(timeout)
    
    def num_active(self) -> int:
        """Vraca broj trenutno zauzetih niti"""
        with self._active_lock:
            return self._active_count
    
    def is_closed(self) -> bool:
        """Vraca True ako je pool zatvoren"""
        with self._lock:
            return self._closed
        
class Planer(threading.Thread):
    """
    Planer nit koja upravlja izvrsavanjem jednog build procesa.
    
    Svaki planer:
    - Dobija ciljni cvor i izracunava podgraf
    - Koristi globalni RafThreadPool za izvrsavanje
    - Petlja: Dispatch (salje READY cvorove) + Cekanje (spava bez spin-locka)
    - Callback po zavrsetku: azurira stanja, oslobadja resurse, budi planere
    """
    
    # globalni brojac aktivnih planera (class variable)
    _active_planers_lock = threading.Lock()
    _active_planers_count = 0
    
    def __init__(self, target_id: str, graph: "Graph", 
                 resource_registry: "ResourceRegistry", 
                 thread_pool: Any,
                 output_queue: Optional[Queue] = None):
        """
        ARGUMENTI:
            target_id: ID ciljnog cvora za build
            graph: Globalni graf (deli se izmedju planera)
            resource_registry: Globalni registar resursa
            thread_pool: Globalni thread pool
            output_queue: Red za slanje poruka glavnoj niti (za ispis)
        """
        super().__init__(daemon=False)
        
        self.target_id = target_id
        self.graph = graph
        self.resource_registry = resource_registry
        self.thread_pool = thread_pool
        self.output_queue = output_queue
        
        # izracunaj podgraf (target + svi prethodnici)
        self.subgraph: Optional[Set[str]] = self.graph.get_subgraph(target_id)
        
        # flag za zaustavljanje planera (cancel)
        self._stop_requested = False
        self._stop_lock = threading.Lock()
        
        # registruj aktivnog planera
        with Planer._active_planers_lock:
            Planer._active_planers_count += 1
    
    def _send_message(self, msg: str):
        """Salje poruku u output queue za ispis"""
        if self.output_queue:
            self.output_queue.put(msg)
    
    def request_stop(self):
        """Zahteva zaustavljanje planera (za cancel komandu)"""
        with self._stop_lock:
            self._stop_requested = True
        # probudi planer da proveri stop flag
        with self.graph.condition:
            self.graph.condition.notify_all()
    
    def _should_stop(self) -> bool:
        """Proverava da li je zahtevano zaustavljanje"""
        with self._stop_lock:
            return self._stop_requested
    
    def run(self):
        """Glavna petlja planera"""
        try:
            # proveri da li target postoji
            if self.subgraph is None:
                self._send_message(f"[Planer] Greska: Target '{self.target_id}' ne postoji")
                return
            
            self._send_message(f"[Planer] Pocinje build za target '{self.target_id}'")
            self._send_message(f"[Planer] Podgraf sadrzi {len(self.subgraph)} cvorova")
            
            # glavna petlja: dispatch + cekanje
            while True:
                # proveri da li je zahtevano zaustavljanje
                if self._should_stop():
                    self._send_message(f"[Planer] Build '{self.target_id}' prekinut (cancel)")
                    break
                
                # FAZA 1: DISPATCH - salje READY cvorove na izvrsavanje
                dispatched_any = self._dispatch_phase()
                
                # FAZA 2: Proveri da li je build zavrsen
                is_complete, is_success = self.graph.is_build_complete(self.target_id)
                
                if is_complete:
                    if is_success:
                        self._send_message(f"[Planer] Build '{self.target_id}' uspesno zavrsen")
                    else:
                        self._send_message(f"[Planer] Build '{self.target_id}' neuspesan")
                    break
                
                # FAZA 3: CEKANJE - spava dok se ne oslobode resursi ili zavrsi zadatak
                # koristi condition variable (bez spin-locka!!!)
                if not dispatched_any:
                    self._wait_for_changes()
        
        finally:
            # deregistruj planera
            with Planer._active_planers_lock:
                Planer._active_planers_count -= 1
            
            self._send_message(None)  # signal glavnoj niti da je gotovo
    
    def _dispatch_phase(self) -> bool:
        """Izmijenjeno da radi sa oba pool-a"""
        dispatched_count = 0
        
        while True:
            ready_nodes = self.graph.get_ready_nodes(self.subgraph)
            if not ready_nodes:
                break
            
            dispatched_this_iteration = False
            
            for node_id in ready_nodes:
                if self.graph.try_start_with_resources(node_id, self.resource_registry):
                    node = self.graph.get_node(node_id)
                    self._send_message(f"[Planer] Pokrece cvor '{node_id}'")
                    
                    cpu = node.resources["CPU"]
                    ram = node.resources["RAM"]
                    
                    # IZMJENA: Koristi helper funkciju za ProcessPool
                    if isinstance(self.thread_pool, MyProcessPool):
                        # za ProcessPool: mora top-level funkcija
                        self.thread_pool.apply_async(
                            func=_execute_node_process,
                            args=(node_id, node.action),
                            callback=self._on_task_done,
                            callback_args=(node_id, cpu, ram),
                            err_callback=self._on_task_failed,
                            err_args=(node_id, cpu, ram)
                        )
                    else:
                        # za ThreadPool: moze metoda
                        self.thread_pool.apply_async(
                            func=self._execute_node,
                            args=(node_id,),
                            callback=self._on_task_done,
                            callback_args=(node_id, cpu, ram),
                            err_callback=self._on_task_failed,
                            err_args=(node_id, cpu, ram)
                        )
                    
                    dispatched_count += 1
                    dispatched_this_iteration = True
                    break
            
            if not dispatched_this_iteration:
                break
        
        return dispatched_count > 0
    
    def _wait_for_changes(self):
        """
        Ceka (bez aktivnog cekanja!) dok se ne dogodi neka promena:
        - Zavrsi sse neki zadatak (oslobode resursi)
        - Neki cvor postane READY
        
        Koristi graph.condition za efikasno cekanje.
        """
        with self.graph.condition:
            # timeout od 0.5s da periodicno proverimo stop flag
            self.graph.condition.wait(timeout=0.5)
    
    def _execute_node(self, node_id: str) -> str:
        """
        Izvrsava akciju cvora (shell ili python).
        Ova funkcija se poziva u worker niti iz thread pool-a.
        """
        node = self.graph.get_node(node_id)
        
        if node is None:
            raise RuntimeError(f"Cvor {node_id} ne postoji")
        
        # ako cvor nema akciju (meta-cvor), automatski je uspesan
        if node.action is None:
            return f"Meta-cvor {node_id} (bez akcije)"
        
        action_type = node.action.get("type")
        
        if action_type == "shell":
            # izvrsi shell komandu
            cmd = node.action.get("cmd")
            if not cmd:
                raise ValueError(f"Shell akcija za {node_id} nema 'cmd'")
            
            result = subprocess.run(
                cmd, 
                shell=True, 
                capture_output=True, 
                text=True,
                timeout=300  # 5 minuta timeout
            )
            
            if result.returncode != 0:
                raise RuntimeError(
                    f"Shell komanda neuspesna (exit code {result.returncode})\n"
                    f"stdout: {result.stdout}\n"
                    f"stderr: {result.stderr}"
                )
            
            return f"Shell: {cmd} (exit code 0)"
        
        elif action_type == "py":
            # izvrsi Python kod
            code = node.action.get("code")
            if not code:
                raise ValueError(f"Python akcija za {node_id} nema 'code'")
            
            # izvrsavanje Python koda (samo za povjerljiv kod u okviru ovog projekta)
            exec_globals = {}
            exec(code, exec_globals)
            
            return f"Python: izvrseno {len(code)} karaktera"
        
        else:
            raise ValueError(f"Nepoznat tip akcije: {action_type}")
    
    def _on_task_done(self, result: str, node_id: str, cpu: float, ram: float):
        """
        Callback koji se poziva kada se zadatak uspesno zavrsi.
        Poziva se iz worker niti thread pool-a.
        """
        # 1. oslobodi resurse
        self.resource_registry.release(cpu, ram)
        
        # 2. azuriraj stanje cvora na DONE i propagiraj na zavisnike
        newly_ready = self.graph.mark_node_done(node_id)
        
         # 3. loguj zavrsetak cvora
        self._send_message(f"[Planer] Cvor '{node_id}' zavrsen: {result}")
        
        # 4. loguj samo jedinstvene READY cvorove
        if newly_ready:
            unique_ready = list(dict.fromkeys(newly_ready))  # uklanja duplikate, cuva redosled
            self._send_message(f"[Planer]   - Novi READY cvorovi: {unique_ready}")

        # graph.mark_node_done vec poziva condition.notify_all() 
        # tako da ce planeri biti probudjeni
    
    def _on_task_failed(self, exc: Exception, node_id: str, cpu: float, ram: float):
        """
        Callback koji se poziva kada zadatak ne uspe (izuzetak).
        Poziva se iz worker niti thread pool-a.
        """
        # 1. oslpbodi resurse
        self.resource_registry.release(cpu, ram)
        
        # 2. oznaci cvor kao FAILED
        error_msg = str(exc)
        self.graph.mark_node_failed(node_id, error_msg)
        
        # 3. loguj
        self._send_message(f"[Planer] Cvor '{node_id}' neuspesan: {error_msg}")
        
        # graph.mark_node_failed vec poziva condition.notify_all()
    
    @classmethod
    def get_active_count(cls) -> int:
        """Vraca broj trenutno aktivnih planera (class method)"""
        with cls._active_planers_lock:
            return cls._active_planers_count

"""
Komandni interfejs za DAG build sistem.
Glavna nit ceka komande i pokrece pozadinske niti za obradu.
"""
# ============================================================================
# GLOBALNE PROMENLJIVE (dele se izmedju komandnih niti)
# ============================================================================

# Globalni graf, registar resursa i thread pool
global_graph: Optional[Graph] = None
global_resource_registry: Optional[ResourceRegistry] = None
global_thread_pool: Optional[RafThreadPool] = None

# Lista aktivnih planera (za cancel komandu)
active_planers: List[Planer] = []
active_planers_lock = threading.Lock()

# Lock za komande koje menjaju globalno stanje
command_lock = threading.Lock()


# ============================================================================
# HANDLER FUNKCIJE ZA KOMANDE
# ============================================================================

def handle_load(args: List[str], output_queue: Queue):
    """
    Komanda: load <path.json>
    Ucitava graf iz JSON fajla.
    !!! Ne dozvoljava load ako je neki build u toku  !!!
    """
    global global_graph, global_resource_registry, global_thread_pool
    
    if len(args) < 1:
        output_queue.put("Greska: load zahteva putanju do JSON fajla")
        output_queue.put("Upotreba: load <path.json>")
        output_queue.put(None)
        return
    
    filepath = args[0]
    
    with command_lock:
        # PROVJERA: Da li ima aktivnih planera?
        if Planer.get_active_count() > 0:
            output_queue.put("Greska: Ne moze se ucitati novi graf dok je build u toku")
            output_queue.put("Koristite 'cancel' da zaustavite aktivne build-ove")
            output_queue.put(None)
            return
        
        # kreiraj novi graf
        new_graph = Graph()
        success, msg = new_graph.load_from_json(filepath)
        
        if not success:
            output_queue.put(f"Greska pri ucitavanju: {msg}")
            output_queue.put(None)
            return
        
        # uspesno ucitano - zameni globalne promenljive
        
        # ako postoji stari pool, zatvori ga
        if global_thread_pool is not None:
            try:
                if not global_thread_pool.is_closed():
                    global_thread_pool.close()
                    global_thread_pool.join(timeout=5)
            except:
                pass
        
        global_graph = new_graph
        global_resource_registry = ResourceRegistry(
            cpu=new_graph.capacity["CPU"],
            ram=new_graph.capacity["RAM"]
        )
        global_thread_pool = RafThreadPool(num_workers=4)
        
        output_queue.put(msg)
        output_queue.put(f"Kapacitet: CPU={new_graph.capacity['CPU']}, RAM={new_graph.capacity['RAM']}")
        
        if new_graph.targets:
            output_queue.put(f"Targets: {', '.join(new_graph.targets)}")
    
    output_queue.put(None)


def handle_build(args: List[str], output_queue: Queue):
    """
    Komanda: build <target>
    Instancira novu Planer komponentu i pokrece build.
    
    !!! Komandna nit samo pokrece planer i zavrsava
    Glavna nit cita poruke iz queue-a !!!
    """
    if len(args) < 1:
        output_queue.put("Greska: build zahteva target")
        output_queue.put("Upotreba: build <target>")
        output_queue.put(None)
        return
    
    target_id = args[0]
    
    # proveri da li je graf ucitan
    if global_graph is None:
        output_queue.put("Greska: Graf nije ucitan. Prvo pokrenite 'load <path.json>'")
        output_queue.put(None)
        return
    
    # proveri da li target postoji
    if global_graph.get_subgraph(target_id) is None:
        output_queue.put(f"Unknown target: {target_id}")
        output_queue.put(None)
        return
    
    # kreiraj i pokreni planer
    planer = Planer(
        target_id=target_id,
        graph=global_graph,
        resource_registry=global_resource_registry,
        thread_pool=global_thread_pool,
        output_queue=output_queue
    )
    
    # registruj planera
    with active_planers_lock:
        active_planers.append(planer)
    
    # pokreni planera
    planer.start()


def handle_clean(args: List[str], output_queue: Queue):
    """
    Komanda: clean
    Brise artefakte i resetuje stanja.
    Ne dozvoljava pokretanje ako je build u toku.
    """
    if global_graph is None:
        output_queue.put("Greska: Graf nije ucitan")
        output_queue.put(None)
        return
    
    # proveri da li je build u toku
    if global_graph.has_running_builds():
        output_queue.put("Greska: Ne moze se pokrenuti clean dok je build u toku")
        output_queue.put(None)
        return
    
    # pitaj korisnika za potvrdu
    output_queue.put("Da li ste sigurni? (da/ne)")
    output_queue.put(None)  # signal glavnoj niti da ceka odgovor
    
    # glavna nit ce poslati odgovor kroz novi queue poziv
    # (ovo se implementira u glavnoj petlji)


def handle_clean_confirmed(output_queue: Queue):
    """Nastavak clean komande nakon potvrde"""
    if global_graph is None:
        output_queue.put("Greska: Graf nije ucitan")
        output_queue.put(None)
        return
    
    with command_lock:
        # uzmi sve output fajlove
        all_outputs = global_graph.get_all_outputs()
        
        deleted_count = 0
        for filepath in all_outputs:
            try:
                if os.path.exists(filepath):
                    os.remove(filepath)
                    deleted_count += 1
                    output_queue.put(f"Obrisan: {filepath}")
            except Exception as e:
                output_queue.put(f"Greska pri brisanju {filepath}: {e}")
        
        # resetuj stanja cvorova
        global_graph.reset()
        
        output_queue.put(f"Clean zavrsen: obrisano {deleted_count} fajlova")
        output_queue.put("Stanja cvorova resetovana")
    
    output_queue.put(None)


def handle_stats(args: List[str], output_queue: Queue):
    """
    Komanda: stats
    Ispisuje statistiku sistema.
    """
    if global_graph is None:
        output_queue.put("Greska: Graf nije ucitan")
        output_queue.put(None)
        return
    
    # uzmi statistiku grafa
    stats = global_graph.get_stats()
    
    output_queue.put("=== STATISTIKA ===")
    output_queue.put(f"Ukupno cvorova: {stats['total_nodes']}")
    output_queue.put("")
    output_queue.put("Stanja cvorova:")
    for state, count in stats['states'].items():
        output_queue.put(f"  {state}: {count}")
    
    # resursi
    if global_resource_registry:
        res_status = global_resource_registry.get_status()
        output_queue.put("")
        output_queue.put("Resursi:")
        output_queue.put(f"  CPU: {res_status['used_cpu']:.2f} / {res_status['total_cpu']:.2f}")
        output_queue.put(f"  RAM: {res_status['used_ram']:.2f} / {res_status['total_ram']:.2f}")
    
    # thread pool
    if global_thread_pool:
        output_queue.put("")
        output_queue.put(f"Aktivnih radnih niti: {global_thread_pool.num_active()}")
    
    # planeri
    output_queue.put(f"Aktivnih planera: {Planer.get_active_count()}")
    
    output_queue.put(None)


def handle_describe(args: List[str], output_queue: Queue):
    """
    Komanda: describe <node_id>
    Ispisuje detalje o cvoru.
    """
    if len(args) < 1:
        output_queue.put("Greska: describe zahteva node_id")
        output_queue.put("Upotreba: describe <node_id>")
        output_queue.put(None)
        return
    
    if global_graph is None:
        output_queue.put("Greska: Graf nije ucitan")
        output_queue.put(None)
        return
    
    node_id = args[0]
    node = global_graph.get_node(node_id)
    
    if node is None:
        output_queue.put(f"Greska: Cvor '{node_id}' ne postoji")
        output_queue.put(None)
        return
    
    output_queue.put(f"=== Cvor: {node_id} ===")
    output_queue.put(f"Stanje: {node.state.value}")
    output_queue.put(f"Zavisnosti: {node.deps if node.deps else 'nema'}")
    output_queue.put(f"Ulazi: {node.inputs if node.inputs else 'nema'}")
    output_queue.put(f"Izlazi: {node.outputs if node.outputs else 'nema'}")
    output_queue.put(f"Resursi: CPU={node.resources['CPU']}, RAM={node.resources['RAM']}")
    
    if node.action:
        output_queue.put(f"Akcija: {node.action}")
    else:
        output_queue.put("Akcija: meta-cvor (bez akcije)")
    if node.last_error:
        output_queue.put(f"Poslednja greska: {node.last_error}")
    
    output_queue.put(None)


def handle_cancel(args: List[str], output_queue: Queue):
    """
    Komanda: cancel
    Zaustavlja novo zakazivanje; pokrenuti zadaci se dovrsavaju.
    """
    global global_thread_pool
    # proveri da li ima aktivnih planera
    active_count = Planer.get_active_count()
    
    if active_count == 0:
        output_queue.put("Nijedan build nije u toku")
        output_queue.put(None)
        return
    
    output_queue.put(f"Prekidam {active_count} aktivnih build-ova...")
    
    # zaustavi sve aktivne planere
    with active_planers_lock:
        for planer in active_planers:
            planer.request_stop()
            
    with active_planers_lock:
        active_planers[:] = [p for p in active_planers if p.is_alive()]
    
    # terminiraj thread pool
    if global_thread_pool and not global_thread_pool.is_closed():
        output_queue.put("Terminiram RafThreadPool...")
        global_thread_pool.terminate()
        global_thread_pool.close()
        global_thread_pool.join()
        
        # kreiraj novi pool
        global_thread_pool = RafThreadPool(num_workers=4)
        output_queue.put("Kreiran novi RafThreadPool")
    
    output_queue.put("Cancel zavrsen")
    output_queue.put(None)


def handle_exit(args: List[str], output_queue: Queue):
    """
    Komanda: exit
    Uradi cancel po potrebi, zatvori pool i izadji.
    """
    # ako ima aktivnih planera, uradi cancel
    if Planer.get_active_count() > 0:
        output_queue.put("Zaustavljam aktivne build-ove...")
        
        with active_planers_lock:
            for planer in active_planers:
                planer.request_stop()
    
    # zatvori thread pool
    if global_thread_pool and not global_thread_pool.is_closed():
        if isinstance(global_thread_pool, RafThreadPool):
            output_queue.put("Zatvaram RafThreadPool...")
        elif isinstance(global_thread_pool, MyProcessPool):
            output_queue.put("Zatvaram MyProcessPool...")

        global_thread_pool.close()
        global_thread_pool.join()
    
    output_queue.put("Dovidjenja!")
    output_queue.put(None)
    output_queue.put("__EXIT__")  # specijalni signal za izlaz


# BONUS
#######################
def handle_use_processes(args: List[str], output_queue: Queue):
    """
    Komanda: use_processes
    Prebacuje na MyProcessPool.
    """
    global global_thread_pool
    
    if global_graph is None:
        output_queue.put("Greska: Graf nije ucitan")
        output_queue.put(None)
        return
    
    if Planer.get_active_count() > 0:
        output_queue.put("Greska: Ne moze se promijeniti pool dok je build u toku")
        output_queue.put(None)
        return
    
    with command_lock:
        # zatvori stari pool
        if global_thread_pool and not global_thread_pool.is_closed():
            global_thread_pool.close()
            global_thread_pool.join()
        
        # kreiraj ProcessPool
        global_thread_pool = MyProcessPool(num_workers=4)
        output_queue.put("Prebaceno na MyProcessPool (procesi)")
    
    output_queue.put(None)


def handle_use_threads(args: List[str], output_queue: Queue):
    """
    Komanda: use_threads
    Prebacuje na RafThreadPool.
    """
    global global_thread_pool
    
    if global_graph is None:
        output_queue.put("Greska: Graf nije ucitan")
        output_queue.put(None)
        return
    
    if Planer.get_active_count() > 0:
        output_queue.put("Greska: Ne moze se promijeniti pool dok je build u toku")
        output_queue.put(None)
        return
    
    with command_lock:
        # zatvori stari pool
        if global_thread_pool and not global_thread_pool.is_closed():
            global_thread_pool.close()
            global_thread_pool.join()
        
        # kreiraj ThreadPool
        global_thread_pool = RafThreadPool(num_workers=4)
        output_queue.put("Prebaceno na RafThreadPool (niti)")
    
    output_queue.put(None)


# ============================================================================
# GLAVNA PETLJA (GLAVNA NIT)
# ============================================================================

def main():
    """Glavna petlja koja ceka komande i pokrece komandne niti"""
    print("=== DAG Build Sistem ===")
    print("Dostupne komande: load, build, clean, stats, describe, cancel, exit")
    print("Unesite 'help' za vise informacija\n")
    
    # flag za clean confirmation
    waiting_for_clean_confirmation = False
    clean_confirmation_queue = None
    
    while True:
        try:
            # CISCENJE: ukloni zavrsene planere iz liste
            _cleanup_finished_planers()
            
            # citaj komandu
            if waiting_for_clean_confirmation:
                prompt = "Potvrda> "
            else:
                prompt = "> "
            
            line = input(prompt).strip()
            
            if not line:
                continue
            
            # specijalni slucaj: potvrda za clean
            if waiting_for_clean_confirmation:
                if line.lower() in ['da', 'yes', 'y']:
                    waiting_for_clean_confirmation = False
                    # pokreni clean_confirmed u novoj niti
                    output_queue = clean_confirmation_queue
                    t = threading.Thread(
                        target=handle_clean_confirmed,
                        args=(output_queue,),
                        daemon=False
                    )
                    t.start()
                    
                    # citaj poruke
                    while True:
                        msg = output_queue.get()
                        if msg is None:
                            break
                        print(msg)
                else:
                    print("Clean otkazan")
                    waiting_for_clean_confirmation = False
                
                continue
            
            # parsiraj komandu
            parts = line.split()
            cmd = parts[0].lower()
            args = parts[1:]
            
            # help komanda
            if cmd == "help":
                print("Dostupne komande:")
                print("  load <path.json>  - Ucitava graf iz JSON fajla")
                print("  build <target>    - Pokrece build za dati target")
                print("  clean             - Brise artefakte i resetuje stanja")
                print("  stats             - Prikazuje statistiku sistema")
                print("  describe <node>   - Prikazuje detalje o cvoru")
                print("  cancel            - Zaustavlja aktivne build-ove")
                print("  exit              - Izlazi iz programa")
                continue
            
            # kreiraj output queue za komunikaciju sa komandnom niti
            output_queue = Queue()
            
            # mapiraj komande na handler funkcije
            handlers = {
                'load': handle_load,
                'build': handle_build,
                'clean': handle_clean,
                'stats': handle_stats,
                'describe': handle_describe,
                'cancel': handle_cancel,
                'use_processes': handle_use_processes,
                'use_threads': handle_use_threads,
                'exit': handle_exit
            }
            
            if cmd not in handlers:
                print(f"Nepoznata komanda: {cmd}")
                print("Unesite 'help' za listu komandi")
                continue
            
            # pokreni komandnu nit
            handler = handlers[cmd]
            command_thread = threading.Thread(
                target=handler,
                args=(args, output_queue),
                daemon=False
            )
            command_thread.start()
            
            # citaj poruke iz output queue i ispisuj ih
            while True:
                msg = output_queue.get()
                
                if msg == "__EXIT__":
                    # specijalni signal za izlaz
                    return
                
                if msg is None:
                    # kraj poruka od komandne niti
                    break
                
                # specijalni slucaj: clean ceka potvrdu
                if cmd == "clean" and msg == "Da li ste sigurni? (da/ne)":
                    print(msg)
                    waiting_for_clean_confirmation = True
                    clean_confirmation_queue = output_queue
                    break
                
                print(msg)
        
        except KeyboardInterrupt:
            print("\n\nPrekinuto sa Ctrl+C")
            print("Koristite 'exit' komandu za uredno zatvaranje")
        except EOFError:
            print("\n\nEOF detektovan - izlazim...")
            break
        except Exception as e:
            print(f"Greska: {e}")
            traceback.print_exc()


def _cleanup_finished_planers():
    """
    Uklanja zavrsene planere iz active_planers liste.
    Poziva se u glavnoj petlji prije svake komande.
    """
    with active_planers_lock:
        # filtriraj samo zive planere
        active_planers[:] = [p for p in active_planers if p.is_alive()]


class MyProcessPool:
    """
    Wrapper oko multiprocessing.Pool sa istim interfejsom kao RafThreadPool.
    Omogucava paralelno izvrsavanje kroz odvojene procese.
    """
    
    def __init__(self, num_workers: int = 4):
        self.num_workers = num_workers
        self._pool = MPPool(processes=num_workers)
        self._closed = False
        self._active_count = 0
        self._active_lock = threading.Lock()
        
        # mapa Future objekata za pracenje
        self._futures_map = {}
        self._futures_lock = threading.Lock()
    
    def apply_async(self, func: Callable, args: Tuple = (),
                    callback: Optional[Callable] = None,
                    callback_args: Optional[Tuple] = None,
                    err_callback: Optional[Callable] = None,
                    err_args: Optional[Tuple] = None) -> Future:
        """
        Dodaje zadatak za izvrsavanje u odvojenom procesu.
        """
        if self._closed:
            raise RuntimeError("Pool je zatvoren - ne mogu se dodavati novi zadaci")
        
        # kreiraj Future objekat za pracenje
        future = Future()
        
        # wrapper funkcija koja hvata rezultate
        def _result_handler(result):
            """Poziva se kada zadatak uspesno zavrsi"""
            with self._active_lock:
                self._active_count -= 1
            
            future.set_result(result)
            
            if callback:
                try:
                    callback(result, *(callback_args or ()))
                except Exception as e:
                    print(f"[ProcessPool] Greska u callback-u: {e}")
        
        def _error_handler(exc):
            """Poziva se kada zadatak ne uspe"""
            with self._active_lock:
                self._active_count -= 1
            
            future.set_exception(exc)
            
            if err_callback:
                try:
                    err_callback(exc, *(err_args or ()))
                except Exception as e:
                    print(f"[ProcessPool] Greska u err_callback-u: {e}")
        
        # povecaj brojac aktivnih zadataka
        with self._active_lock:
            self._active_count += 1
        
        # posalji zadatak u pool
        try:
            async_result = self._pool.apply_async(
                func,
                args=args,
                callback=_result_handler,
                error_callback=_error_handler
            )
            
            # sacuvaj za terminate()
            with self._futures_lock:
                self._futures_map[id(future)] = async_result
            
        except Exception as e:
            with self._active_lock:
                self._active_count -= 1
            future.set_exception(e)
            if err_callback:
                err_callback(e, *(err_args or ()))
        
        return future
    
    def close(self):
        """Zatvara pool - ne mogu se dodavati novi zadaci."""
        if self._closed:
            return
        self._closed = True
        self._pool.close()
    
    def terminate(self):
        """
        Terminira pool - prekida sve aktivne zadatke.
        PAZNJA: Ovo nasilno prekida procese!
        """
        self._closed = True
        self._pool.terminate()
        
        # oznaci sve preostale Future kao terminirane
        with self._futures_lock:
            error = RuntimeError("Pool je terminiran")
            for future_id, async_result in self._futures_map.items():
                # nema elegantnog nacina da dohvatimo Future iz ID-a,
                # ali terminate() ce ionako ubiti procese
                pass
    
    def join(self):
        """Blokira dok svi procesi ne zavrse."""
        if not self._closed:
            raise RuntimeError("Pool mora biti zatvoren pre join()")
        self._pool.join()

    
    def num_active(self) -> int:
        """Vraca broj trenutno aktivnih zadataka."""
        with self._active_lock:
            return self._active_count
    
    def is_closed(self) -> bool:
        """Vraca True ako je pool zatvoren."""
        return self._closed


# ============================================================================
# HELPER FUNKCIJE ZA PICKLING (ProcessPool zahteva)
# ============================================================================

def _execute_node_process(node_id: str, action: Dict[str, Any]) -> str:
    """
    Helper funkcija za izvrsavanje node-a u odvojenom procesu.
    MORA biti top-level funkcija (ne metoda) zbog pickle-a.
    """
    if action is None:
        return f"Meta-cvor {node_id}"
    
    action_type = action.get("type")
    
    if action_type == "shell":
        cmd = action.get("cmd")
        if not cmd:
            raise ValueError(f"Shell akcija za {node_id} nema 'cmd'")
        
        result = subprocess.run(
            cmd,
            shell=True,
            capture_output=True,
            text=True,
            timeout=300
        )
        
        if result.returncode != 0:
            raise RuntimeError(
                f"Shell komanda neuspesna (exit code {result.returncode})\n"
                f"stderr: {result.stderr}"
            )
        
        return f"Shell: {cmd}"
    
    elif action_type == "py":
        code = action.get("code")
        if not code:
            raise ValueError(f"Python akcija za {node_id} nema 'code'")
        
        exec_globals = {}
        exec(code, exec_globals)
        
        return f"Python: izvrseno {len(code)} karaktera"
    
    else:
        raise ValueError(f"Nepoznat tip akcije: {action_type}")


# ============================================================================
# ENTRY POINT
# ============================================================================

if __name__ == "__main__":
    main()