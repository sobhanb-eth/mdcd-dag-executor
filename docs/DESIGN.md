# DESIGN: dagx (DAG Task Executor)

System architecture covering client interfaces, internal modules, thread
ownership, shared state and locks, architectural tradeoffs, invariants, and
design patterns.

## Core Building Blocks

Every concurrency mechanism in `dagx` is built from standard Python
synchronization primitives, with zero external services and zero runtime
dependencies:

1. **Bounded queues:** `BoundedBlockingQueue` and `PriorityBlockingQueue`
   (`src/dagx/primitives/queue.py`), built from one `threading.Lock` and two
   `threading.Condition` variables (`not_full`, `not_empty`) with `while`-loop
   predicates and drain-then-stop `close()`.
2. **Fixed worker pool:** `Executor` (`src/dagx/executor.py`) running N
   `dagx-exec-*` threads over one shared ready queue, with worker-local
   work-stealing when the shared queue is full.
3. **One lock per run state (atomic step):** `_RunState._lock`
   (`src/dagx/scheduler.py`) protects dependency decrement-and-test ("last
   finisher wins"), node claim, cancellation race, and FR-7 consumer
   refcounting.
4. **Single-owner actor for observability:** `EventLog`
   (`src/dagx/events.py`) owns its event list on one dedicated
   `dagx-log-owner` thread fed by a bounded non-blocking mailbox.
5. **Clean shutdown path:** close the ready queue (`notify_all`), drain or mark
   unstarted nodes `CANCELLED`, join every worker thread, then close and join
   the log actor.

---

## View 1: Client Calls

Clients interact with `dagx` through three surfaces that all converge on the
same `Graph`, `Executor`, and `EventLog` core:

| Surface | Entry Point | Key Calls |
|---|---|---|
| Python Engine API | `dagx.graph`, `dagx.executor`, `dagx.strategy`, `dagx.proxy` | `g.add(name, fn, dependsOn=[...], retry=k)`, `g.validate()`, `fut = ex.run(g)`, `fut.result()`, `ex.cancel(fut)`, `ex.shutdown()` |
| CLI Product | `python -m dagx` (`src/dagx/product/cli.py`) | `validate <yaml>`, `run <yaml> --workers N --timeline`, `serve --host H --port P`, `timeline <run_id>`, `cancel <run_id>` |
| Web Studio & REST API | `studio/` (compiled to `src/dagx/product/web/`) + `src/dagx/product/dashboard.py` | `GET /`, `GET /api/kinds`, `GET /api/presets`, `POST /api/validate`, `POST /api/runs`, `GET /api/runs/<id>`, `GET /api/runs/<id>/events`, `GET /api/runs/<id>/verify`, `POST /api/runs/<id>/cancel` |

---

## View 2: Internal Parts

```mermaid
flowchart LR
    subgraph Product["Product Layer (src/dagx/product/)"]
        CLI["cli.py (Facade)"]
        Web["web/ (Built Web UI from studio/)"]
        Board["dashboard.py Board (Facade)"]
        Loader["loader.py (Factory Registry)"]
        Kinds["builtin_kinds.py (11 Kinds)"]
        Yaml["yamlmini.py + presets.py"]
    end

    subgraph Engine["Concurrency Core (src/dagx/)"]
        Graph["graph.py (Builder + Kahn Iterator)"]
        Model["model.py (NodeId, State, TaskResult, NO_VALUE, RELEASED)"]
        Strat["strategy.py (FIFO / Fair / LongestPath)"]
        Proxy["proxy.py (CachingNodeProxy)"]
        Exec["executor.py (Pool + Futures + Work-Stealing)"]
        Sched["scheduler.py (_RunState: Last-Finisher-Wins + FR-7)"]
        Queue["primitives/queue.py (Lock + CondVar Queue)"]
    end

    subgraph Obs["Observability & Contracts"]
        Events["events.py (Single-Owner EventLog Actor + Observer)"]
        Contracts["contracts.py (5 Invariant Checkers)"]
    end

    Web --> Board
    CLI --> Loader
    CLI --> Board
    Board --> Loader
    Board --> Exec
    Board --> Events
    Loader --> Kinds
    Loader --> Yaml
    Loader --> Graph
    Exec --> Strat
    Exec --> Queue
    Exec --> Sched
    Sched --> Model
    Sched --> Events
    Events --> Contracts
```

---

## View 3: Threads and Ownership

| Thread Name | Count | Created By | Responsibility | Allowed Locks |
|---|---|---|---|---|
| Caller / Main / HTTP handler threads | 1..K | User code or `ThreadingHTTPServer` | Parse YAML, validate `Graph`, submit runs, cancel runs, read snapshots, call `shutdown()` | `Board._lock`, `Executor._mutex`, `_RunState._lock`, Queue lock |
| `dagx-exec-0` .. `dagx-exec-(N-1)` | N | `Executor.__init__` | Pop ready `(state, node_id)` from shared queue (or local work-stealing stack), run `node.fn(*args)` outside any lock, complete + schedule ready children | Queue lock, `_RunState._lock`, `EventLog._state_lock` (tiny `seq` bump only), `Executor._mutex` (pop finished run) |
| `dagx-log-owner` | 1 | `EventLog.__init__` | Single writer of `EventLog._events` and sole dispatcher of `Observer` callbacks (`Board._on_event`) | Mailbox queue lock, `EventLog._state_lock`, `EventLog._sub_lock`, `Board._lock` (inside `_on_event`) |

**Strict lock discipline:**
- User node functions (`node.fn(*args)`) never run while holding any lock.
- Blocking queue puts never run while holding `_RunState._lock`.
- `EventLog.emit()` uses non-blocking `try_put()` so observability never stalls worker threads.
- `Board._on_event` only updates in-memory dicts under `Board._lock` (no disk or network I/O under locks).

---

## View 4: Shared State and Lock Ownership Map

| Shared Data | Location | Protecting Lock | Invariant |
|---|---|---|---|
| `_items` / `_heap`, `_closed` | `BoundedBlockingQueue` / `PriorityBlockingQueue` | `self._lock` (`_not_full`, `_not_empty` condvars) | `0 <= size <= capacity`; after `close()` no item enters; `take()` drains then raises `QueueClosed` |
| `remaining`, `remaining_consumers`, `results`, `in_flight`, `enqueued`, `node_state`, `runs`, `events`, `stop`, `outstanding`, `_resolved` | `_RunState` / `_ExecRunState` | `self._lock` (`self.cv`) | Each node enqueued at most once; `remaining[c] == 0` fires exactly once; parent output kept live until all consumers reach a terminal state |
| `_runs`, `_shut_down`, `_run_seq` | `Executor` | `self._mutex` | After `shutdown()`, no new run starts and every worker thread has exited |
| `_events`, `_next_seq`, `_dropped`, `_closed` | `EventLog` | `self._state_lock` (writes only on `dagx-log-owner`) | `seq` strictly increasing per send; `_events` appended solely by owner thread |
| `_subscribers` | `EventLog` | `self._sub_lock` | Snapshot copied before notifying observers outside `_sub_lock` |
| `_cache`, `_hits`, `_misses`, `_evictions` | `CachingNodeProxy` | `self._lock` | `len(_cache) <= max_entries`; wrapped `fn` executes outside `_lock` |
| `_runs`, `_futures`, `_pools`, `_done_nodes` | `Board` | `self._lock` | Every dynamically created `(workers, strategy)` pool is shut down in `Board.shutdown()` |

**Lock ordering and deadlock freedom:**
1. Workers acquire `Queue._lock`, release it, acquire `_RunState._lock`, release it, then call `try_put` outside `_RunState._lock`.
2. `Executor.run()` constructs `_ExecRunState` outside `Executor._mutex` and seeds the queue outside `Executor._mutex`.
3. Workers never block on `put()` when the shared queue is full; `_RunAdapter` spills overflow jobs to the worker's local `pending` stack (work-stealing), preventing pool deadlocks even on a 2-worker pool running a 1,000-node graph.

---

## Architecture Decisions and Tradeoffs

| Concurrency Shape | Decision for `dagx` | Rationale |
|---|---|---|
| **Fixed Worker Pool + Futures** | Chosen for task execution | Matches many small independent jobs with bounded concurrency (`N` workers). Callers submit graphs from any thread and receive a `Future[RunResult]`. |
| **Single-Owner Actor (`EventLog`)** | Chosen for observability | One dedicated thread (`dagx-log-owner`) drains a bounded mailbox and notifies observers, keeping logging and UI updates decoupled from engine locks. |
| **Condition Variables** | Chosen for blocking queues | Workers sleep on `_not_empty` and producers sleep on `_not_full` inside `while` loops (zero busy-waiting, safe against spurious wakeups and stolen signals). |
| **Per-Node Actor Threads** | Rejected | Spawning 10,000 threads for a 10,000-node DAG wastes memory and context switches; a fixed pool handles 10,000 nodes with constant thread count. |
| **Single-Threaded `asyncio` Only** | Rejected | Node callables are ordinary synchronous Python functions (`fn(dep1, dep2)`); blocking file or C-extension calls would freeze an event loop. |
| **Blocking Wait Inside Pool** | Explicitly avoided | Nodes are only enqueued when `remaining[node] == 0`, and full-queue pushes spill to the worker's local `pending` stack instead of blocking. |

---

## Core Execution Invariants

| # | Invariant | Enforcing Guard | Verification Test |
|---|---|---|---|
| 1 | No node runs twice | `_RunState._complete_success` decrements `remaining[child]` and tests `== 0` under `_lock`; `run_node` rejects nodes already in `results` or `in_flight`. | `tests/test_verification_harness.py::test_no_double_run`, `tests/test_scheduler.py` (10,000 barrier diamonds) |
| 2 | No node starts before all parents succeed | `remaining[child]` starts at `len(deps)` and decrements only on `Outcome.OUTPUT`. | `tests/test_verification_harness.py::test_no_early_start`, `python -m tests.harness.run --graphs 100 --seed 42` |
| 3 | No downstream node runs after failure | `_complete_error` marks descendants `SKIPPED` under `_lock` and never decrements their `remaining` counts. | `tests/test_verification_harness.py::test_no_downstream_after_failure`, `tests/test_failure_semantics.py` |
| 4 | Cancel never starts an unstarted node | `cancel_now()` marks unstarted nodes `CANCELLED` under `_lock`; workers check `results` under the same lock before calling `fn`. | `tests/test_verification_harness.py::test_no_start_after_cancel`, `tests/test_failure_semantics.py` (10,000 cancel races) |
| 5 | Shutdown leaves zero leaked threads | `Executor.shutdown()` closes the ready queue (`notify_all`), joins all workers, resolves unfinished futures with `RunShutdown`, and `EventLog.close()` joins `dagx-log-owner`. | `tests/test_verification_harness.py::test_no_leaked_threads`, `tests/test_dashboard_api.py` |

---

## Design Patterns Summary

| Pattern | Module(s) | Role in `dagx` |
|---|---|---|
| **Factory Method (Registry)** | `src/dagx/product/loader.py`, `builtin_kinds.py` | Open-Closed node creation via `register_kind`; adding new kinds requires zero edits to `loader.py`. |
| **Null Object / Sentinel** | `src/dagx/model.py` (`NO_VALUE`, `RELEASED`) | Distinguishes skipped/cancelled/released outputs from a task legitimately returning Python `None`. |
| **Proxy** | `src/dagx/proxy.py` (`CachingNodeProxy`) | Memoizes pure node callables by SHA-256 input hash with bounded LRU eviction and lock-free `fn` execution. |
| **Strategy** | `src/dagx/strategy.py`, `executor.py` | Swaps queue ordering (`FifoStrategy`, `FairStrategy`, `LongestPathStrategy`) without touching the worker loop. |
| **Observer** | `src/dagx/events.py`, `dashboard.py` | Pushes live run updates from the `EventLog` owner thread to `Board._on_event` without coupling engine and HTTP layers. |
| **Builder & Iterator** | `src/dagx/graph.py` | Fluent DAG construction (`Graph.add()`) and encapsulated Kahn topological traversal (`topological_order()`). |
| **State** | `src/dagx/model.py` | Explicit `NodeState` + `ALLOWED_TRANSITIONS` table checked at every state transition. |
| **Memento** | `src/dagx/events.py` (`RunSnapshot`) | Immutable event and count snapshots returned safely to callers and UI endpoints. |
| **Facade & Adapter** | `cli.py`, `Board`, `_RunAdapter`, `loader.build_graph` | Simplified entry points hiding pool internals and adapting single-run state to the shared executor. |

---

## Shutdown Path Diagram

```mermaid
sequenceDiagram
    participant Caller
    participant Board
    participant Executor
    participant Queue as ReadyQueue
    participant Worker as dagx-exec-i
    participant Log as EventLog (dagx-log-owner)

    Caller->>Board: shutdown()
    Board->>Executor: shutdown(timeout)
    Executor->>Executor: _shut_down = True (under _mutex)
    Executor->>Executor: state.mark_shutdown() on every live run
    Executor->>Queue: close() -> notify_all()
    Worker->>Queue: take() drains queued jobs, then QueueClosed
    Worker-->>Executor: thread exits
    Executor->>Executor: join() every worker thread
    Executor->>Executor: state.finish_after_shutdown() resolves Futures with RunShutdown
    Board->>Log: close() -> mailbox.close() -> join(dagx-log-owner)
    Log-->>Board: owner thread exits, 0 leaked threads
```

---

## UML Class Diagram (Core Architecture)

```mermaid
classDiagram
    class NodeId {
        +str name
    }
    class Node {
        +NodeId id
        +Callable fn
        +Tuple~NodeId~ deps
        +int retry
    }
    class TaskResult {
        +NodeId node
        +Outcome outcome
        +Any output
        +BaseException error
        +bool released
        +str preview
    }
    class Graph {
        +add(name, fn, dependsOn, retry)
        +validate()
        +topological_order()
    }
    class SchedulingStrategy {
        <<interface>>
        +str name
        +prepare(graph)
        +priority(node_id, seq, hints)
    }
    class FifoStrategy
    class FairStrategy
    class LongestPathStrategy
    class CachingNodeProxy {
        +__call__(*args)
        +stats() CacheStats
    }
    class Executor {
        +run(graph, run_id) Future
        +cancel(future) bool
        +shutdown(timeout)
    }
    class EventLog {
        +emit(kind, node, run_id, worker, attempt, error)
        +attach(observer)
        +verify(run_id, deps)
        +close()
    }
    class Board {
        +run(yaml_text, workers, strategy) str
        +run_detail(run_id) dict
        +verify_run(run_id) dict
        +cancel(run_id) bool
        +shutdown()
    }

    Graph "1" *-- "*" Node
    Node --> NodeId
    TaskResult --> NodeId
    SchedulingStrategy <|.. FifoStrategy
    SchedulingStrategy <|.. FairStrategy
    SchedulingStrategy <|.. LongestPathStrategy
    Executor --> SchedulingStrategy
    Executor --> EventLog
    Board --> Executor
    Board --> EventLog
```

---

## UML Sequence Diagram: Diamond Join ("Last Finisher Wins" + FR-7 Release)

```mermaid
sequenceDiagram
    participant W1 as Worker 1 (left)
    participant W2 as Worker 2 (right)
    participant State as _RunState (_lock)
    participant Q as ReadyQueue
    participant Log as EventLog Actor

    W1->>W1: run left(root_out) outside lock
    W2->>W2: run right(root_out) outside lock
    W1->>State: acquire _lock
    W1->>State: results[left] = out_L, state = SUCCEEDED
    W1->>State: remaining_consumers[root] -> 1 (not 0 yet)
    W1->>State: remaining[join] 2 -> 1 (not 0, do not enqueue)
    W1->>Log: emit(node_succeeded, left, W1) [try_put]
    W1->>State: release _lock

    W2->>State: acquire _lock
    W2->>State: results[right] = out_R, state = SUCCEEDED
    W2->>State: remaining_consumers[root] -> 0 -> replace results[root] with RELEASED (FR-7)
    W2->>State: remaining[join] 1 -> 0 -> LAST FINISHER WINS!
    W2->>State: enqueued.add(join), state[join] = READY
    W2->>Log: emit(node_succeeded, right, W2) [try_put]
    W2->>State: release _lock

    W2->>Q: try_put((state, join)) outside _lock
```
