# REQUIREMENTS: dagx (DAG Task Executor)

Functional requirements describe what `dagx` does. Non-functional requirements
specify a concrete target, a measured result across two consecutive runs of
`python -m benchmarks.run_all` plus `pytest -m slow`, and the measurement
machine.

## Test machine

| Item | Value |
|---|---|
| Processor | AMD Ryzen AI 9 HX 370 w/ Radeon 890M (AMD64 Family 26 Model 36, Zen 5) |
| Cores | 12 physical / 24 logical |
| Architecture | x86-64 (AMD64) |
| RAM | 32 GB (31.1 GB usable) |
| OS / Python | Windows 11 (10.0.26300), Python 3.13.5 (`.venv`) |
| Docker status | `bench` service defined in `compose.yaml` (`docker compose run --rm bench`); host numbers reported below because Docker Desktop daemon was offline during measurement |

## Functional requirements

| # | Requirement |
|---|---|
| FR-1 | Define a DAG via `graph.add(name, fn, dependsOn=[...])`; each node's function receives its dependencies' outputs in declared order and returns its own |
| FR-2 | `graph.validate()` rejects cycles and names the exact cycle; rejects unknown dependencies |
| FR-3 | `executor.run(graph) -> Future<Result>`; many graphs submitted concurrently from many threads share one pool of N workers |
| FR-4 | A node runs at most once, strictly after all its dependencies succeeded |
| FR-5 | On node failure: all downstream nodes are marked skipped; independent branches finish; optional per-node retry budget |
| FR-6 | `executor.cancel(run)`: unstarted nodes never start; running nodes finish; every node reaches a consistent terminal state (output, error, skipped, or cancelled) |
| FR-7 | Intermediate node outputs are released from memory as soon as all their consumers reach a terminal state |
| FR-8 | `executor.shutdown()`: clean termination with zero leaked threads and no node left running |
| FR-9 | Event log records node lifecycle events (worker thread, attempt, error) proving start order and exactly-once execution |
| FR-10 | CLI product: pipelines defined in YAML, supporting `dagx validate / run / cancel / timeline / serve` |
| FR-11 | Local browser interface for interactive graph editing, worker swimlane timeline, event replay, and invariant verification |
| FR-12 | Deterministic graphs produce identical final results with 1 worker and with 8 workers |

## Non-functional requirements

Measured across two consecutive runs of `python -m benchmarks.run_all` plus
`pytest -m slow` on the machine above:

| # | Dimension | Target | Measured (Run 1 / Run 2) | How measured |
|---|---|---|---|---|
| NFR-1 | Performance (throughput) | >= 6,000 nodes/s: wide fan-out of 10,000 nodes doing 1 ms I/O-style work, 8 workers (theoretical ceiling 8,000/s) | 4,924 / 4,794 nodes/s on Windows 11 (2.03 s / 2.09 s; 2.6% variance). Dispatch-only (0 ms work): 49,781 / 30,482 nodes/s. See OS timer note below. | `python -m benchmarks.fanout` |
| NFR-2 | Performance (start latency) | child node starts <= 5 ms (p99) after its last parent's completion event | p50=0.007-0.013 ms, p95=0.021-0.030 ms, p99=0.046-0.069 ms, max=0.081-0.237 ms | `python -m benchmarks.latency` |
| NFR-3 | Scalability | >= 5x throughput, 8 workers vs 1 worker, same I/O fan-out workload | Fan-out I/O: 7.68x / 7.35x (1w=0.606-0.611 s, 8w=0.079-0.083 s). Chain: 0.99x / 1.01x. Diamond: 4.12x / 3.82x. Pure-Python CPU (GIL): 1.01x / 0.93x. | `python -m benchmarks.scaling` |
| NFR-4 | Reliability (determinism) | identical final results, 1 worker vs 8 workers, on 100% of 100 random graphs | 100/100 graphs identical (1w == 8w == single-threaded oracle, 5,822 total nodes, 0 EventLog drops) | `python -m tests.harness.run --graphs 100 --seed 42` |
| NFR-5 | Reliability (exactly-once) | 0 double-runs, 0 never-runs across 10,000 diamond-graph stress runs | 0 double-runs, 0 never-runs across 10,000 barrier-synchronized diamond runs | `pytest -m slow tests/test_scheduler.py` |
| NFR-6 | Reliability (failure isolation) | 100% of downstream skipped and 100% of independent nodes completed across 100 single-failure runs | 100/100 runs passed (100% downstream skipped, 100% independent completed) | `python -m benchmarks.run_all` + `tests/test_failure_semantics.py` |
| NFR-7 | Cancellation consistency | 0 violations ("unstarted node started after cancel") across 10,000 cancel races | 0 violations across 10,000 concurrent cancel races | `pytest -m slow tests/test_failure_semantics.py` |
| NFR-8 | Memory (output release) | 10,000-node chain: at most 4 live node outputs at any moment; process RSS growth <= 150 MB | Peak 2 live outputs (9,999 intermediates released; 640 MB cumulative payload), tracemalloc peak 10.12 MB, RSS growth 6.18 / 5.97 MB | `python -m benchmarks.memory` |
| NFR-9 | Scale (small pool) | 1,000-node graph on a 2-worker pool completes with 0 deadlocks in 100 runs | 100/100 runs completed, 0 deadlocks | `pytest -m slow tests/test_executor.py` |
| NFR-10 | Fairness | a 10-node graph submitted while a 10,000-node graph runs finishes within 2x its solo runtime | FairStrategy: solo=16.84-16.92 ms, concurrent=18.20-18.25 ms (1.08x / 1.08x). Flat FIFO baseline: 2.74x / 2.68x (head-of-line queuing). | `python -m benchmarks.fairness` |
| NFR-11 | Shutdown | `shutdown()` joins all workers <= 1 s after running nodes finish; 0 leaked threads | 0.57 / 0.59 ms join time, 0 leaked threads (`threading.enumerate()` diff) | `python -m benchmarks.run_all` + `tests/test_verification_harness.py` |

### Scheduling strategy comparison

On an asymmetric graph (12 short 15 ms leaves queued ahead of an 8-step x 15 ms
critical chain) running on 2 workers (`python -m benchmarks.scaling`):

- `FifoStrategy`: 0.217 s (Run 1) / 0.217 s (Run 2)
- `LongestPathStrategy`: 0.154 s (Run 1) / 0.156 s (Run 2), a 1.39x to 1.41x faster makespan by scheduling critical-path nodes first.

## Three graph shapes explained by the critical path

1. **Chain (40 nodes x 2 ms I/O):** Measured 0.99x to 1.01x speedup (8w vs 1w).
   Every node depends on the previous node, so the critical path equals all 40
   nodes (`span = work`). Extra workers stay parked on the condition variable
   and cannot shorten the serial path.
2. **Wide fan-out (240 branches x 2 ms I/O):** Measured 7.35x to 7.68x speedup
   with 8 workers (92% to 96% of ideal 8x scaling). Almost all work is
   independent (`span = 3`, `work = 242`), so all 8 workers overlap I/O waits
   concurrently.
3. **Diamond grid (6 stages x 8 branches x 2 ms I/O):** Measured 3.82x to 4.12x
   speedup. Each stage fans out to 8 parallel workers and then collapses to a
   single serial join node. By Amdahl's law, the serial join nodes and stage
   barriers bound the speedup below 8x.

## Measurement notes

1. **Windows 11 timer resolution on NFR-1:**
   The engine dispatches 30,482 to 49,781 nodes/s with zero sleep, and handoff
   latency is 0.046 to 0.069 ms (p99). On `time.sleep(0.001)`, Windows 11
   waitable-timer wakeup jitter produces an effective ~1.55 ms sleep (verified
   by the 1-worker 2 ms benchmark taking 0.606 s / 240 = 2.52 ms per call).
   With a 1.55 ms effective sleep, the OS ceiling for 8 workers is
   `8 / 0.00155 = 5,161 nodes/s`, so 4,924 nodes/s reaches 95% of the OS timer
   ceiling. Running inside Linux (`docker compose run --rm bench`) uses
   high-resolution timers without Windows sleep overshoot.
2. **CPython GIL (CPU-bound vs I/O-bound):**
   Pure-Python CPU-bound fan-out measured 0.93x to 1.01x with 8 threads because
   CPython's Global Interpreter Lock allows only one thread to execute Python
   bytecode at a time. I/O operations (files, sockets, `sleep`, C extensions
   that release the GIL) still overlap across threads, which is why I/O fan-out
   reaches 7.68x.
3. **NFR-10 profiling and `FairStrategy`:**
   Profiling NFR-10 exposed two bottlenecks: constructing `_ExecRunState` for a
   10,000-node graph inside `Executor._mutex` caused a 7.36x submission delay
   (moving construction outside `_mutex` cut flat FIFO to 2.68x-2.74x), and
   flat FIFO still queued ready nodes from the large graph ahead of the small
   graph. Adding per-run fair queueing (`FairStrategy`) reduced the concurrent
   latency ratio to 1.08x.
4. **Repeatability:**
   All primary benchmarks landed within 0% to 4.3% between Run 1 and Run 2.
   Dispatch-only (0 ms) varies more (49.8k vs 30.5k nodes/s) because total
   wall time is ~0.2-0.3 s and sensitive to OS scheduling bursts and GC.
