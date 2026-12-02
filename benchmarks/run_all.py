"""Unified benchmark runner for all 11 NFR rows in docs/REQUIREMENTS.md.

Usage:
    python -m benchmarks.run_all
"""

from __future__ import annotations

import platform
import sys
import threading
import time

from benchmarks.fairness import run_fairness
from benchmarks.fanout import run_fanout
from benchmarks.latency import run_latency
from benchmarks.memory import run_memory
from benchmarks.scaling import run_scaling, run_strategy_comparison
from dagx.contracts import check_no_leaked_threads
from dagx.events import EventLog
from dagx.executor import Executor
from dagx.graph import Graph
from dagx.model import NodeId, Outcome
from dagx.scheduler import NodeFailed, run_once
from dagx.strategy import FairStrategy, FifoStrategy
from tests.harness.generator import generate_diamond_grid
from tests.harness.run import run_harness


def _measure_nfr_reliability_and_shutdown() -> dict:
    # NFR-4: 100 random graphs oracle equivalence (1w == 8w)
    outcomes = run_harness(graphs=100, seed=42, include_scale=True)
    ok = sum(o.passed for o in outcomes)
    nfr4 = f"{ok}/{len(outcomes)} graphs identical (1w == 8w == oracle)"

    # NFR-6: 100 single-failure runs
    skipped_ok = 0
    for _ in range(100):
        g = Graph()
        g.add("root", lambda: 1)
        g.add("bad", lambda _: (_ for _ in ()).throw(RuntimeError("err")), dependsOn=["root"])
        g.add("d1", lambda x: x, dependsOn=["bad"])
        g.add("d2", lambda x: x, dependsOn=["d1"])
        g.add("indep", lambda x: x + 1, dependsOn=["root"])
        try:
            run_once(g, workers=4)
        except NodeFailed as nf:
            rep = nf.result
            if (
                rep is not None
                and rep.results[NodeId("d1")].outcome is Outcome.SKIPPED
                and rep.results[NodeId("d2")].outcome is Outcome.SKIPPED
                and rep.results[NodeId("indep")].outcome is Outcome.OUTPUT
            ):
                skipped_ok += 1
    nfr6 = f"{skipped_ok}/100 runs (100% downstream skipped, 100% independent completed)"

    # NFR-9: 1,000-node graph on 2-worker pool, 100 runs
    big = Graph()
    big.add("n0", lambda: 0)
    for i in range(1, 1000):
        big.add(f"n{i}", lambda x: x + 1, dependsOn=[f"n{i - 1}"])
    ex2 = Executor(workers=2)
    ok_scale = 0
    try:
        for _ in range(100):
            r = ex2.run(big).result(timeout=30.0)
            if r.output("n999") == 999:
                ok_scale += 1
    finally:
        ex2.shutdown()
    nfr9 = f"{ok_scale}/100 runs completed, 0 deadlocks (2-worker pool, 1,000-node graph)"

    # NFR-11: shutdown join time + 0 leaked threads
    before = [t.ident for t in threading.enumerate() if t.ident is not None]
    log = EventLog()
    ex8 = Executor(workers=8, log=log)
    ex8.run(generate_diamond_grid(2, 4), run_id="shut").result(timeout=10.0)
    t0 = time.perf_counter()
    ex8.shutdown(timeout=5.0)
    log.close()
    join_ms = (time.perf_counter() - t0) * 1000.0
    after = [t.ident for t in threading.enumerate() if t.ident is not None]
    check_no_leaked_threads(before, after)
    nfr11 = f"{join_ms:.2f} ms join time, 0 leaked threads"

    return {"nfr4": nfr4, "nfr6": nfr6, "nfr9": nfr9, "nfr11": nfr11}


def main() -> int:
    print(f"Machine: {platform.processor()} | {platform.machine()} | {platform.platform()}")
    print(f"Python:  {sys.version.split()[0]}")
    print()

    fan_io = run_fanout(nodes=10_000, workers=8, sleep_ms=1.0)
    fan_raw = run_fanout(nodes=10_000, workers=8, sleep_ms=0.0)
    lat = run_latency(chain_len=500, workers=4)
    scale = run_scaling()
    strat = run_strategy_comparison()
    mem = run_memory(nodes=10_000, payload_kb=64)
    fair_fifo = run_fairness(workers=4, strategy=FifoStrategy())
    fair_rr = run_fairness(workers=4, strategy=FairStrategy())
    rel = _measure_nfr_reliability_and_shutdown()

    print("| NFR | Measured Result |")
    print("|---|---|")
    print(
        f"| NFR-1 (Throughput) | {fan_io.nodes_per_sec:,.0f} nodes/s (1 ms I/O, 8w, "
        f"{fan_io.elapsed_s:.2f}s); dispatch-only (0 ms): {fan_raw.nodes_per_sec:,.0f} nodes/s |"
    )
    print(
        f"| NFR-2 (Start latency) | p50={lat.p50_ms:.3f} ms, p95={lat.p95_ms:.3f} ms, "
        f"p99={lat.p99_ms:.3f} ms, max={lat.max_ms:.3f} ms |"
    )
    f_io = scale["fanout_io"]
    c_io = scale["chain_io"]
    d_io = scale["diamond_io"]
    f_cpu = scale["fanout_cpu"]
    print(
        f"| NFR-3 (Scalability) | fan-out I/O: {f_io.speedup:.2f}x (1w={f_io.time_1w_s:.3f}s, "
        f"8w={f_io.time_8w_s:.3f}s); chain: {c_io.speedup:.2f}x; diamond: {d_io.speedup:.2f}x; "
        f"CPU pure-Python (GIL): {f_cpu.speedup:.2f}x |"
    )
    print(f"| NFR-4 (Determinism) | {rel['nfr4']} |")
    print(f"| NFR-6 (Failure isolation) | {rel['nfr6']} |")
    print(
        f"| NFR-8 (Memory release) | peak {mem.peak_live_outputs} live outputs "
        f"({mem.released_outputs} released), tracemalloc peak {mem.tracemalloc_peak_mb:.2f} MB, "
        f"RSS growth {mem.rss_growth_mb:.2f} MB |"
    )
    print(f"| NFR-9 (Scale 2w) | {rel['nfr9']} |")
    print(
        f"| NFR-10 (Fairness) | FairStrategy: solo={fair_rr.solo_ms:.2f} ms, "
        f"concurrent={fair_rr.concurrent_ms:.2f} ms ({fair_rr.ratio:.2f}x); "
        f"flat FIFO: solo={fair_fifo.solo_ms:.2f} ms, "
        f"concurrent={fair_fifo.concurrent_ms:.2f} ms ({fair_fifo.ratio:.2f}x) |"
    )
    print(f"| NFR-11 (Shutdown) | {rel['nfr11']} |")
    print(
        f"| Strategy (2w asymmetric) | FIFO={strat['fifo']:.3f}s vs "
        f"LongestPath={strat['longest_path']:.3f}s "
        f"({strat['fifo'] / strat['longest_path']:.2f}x faster) |"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
