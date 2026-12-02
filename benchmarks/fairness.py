"""NFR-10: Multi-graph fairness benchmark.

Measures whether a 10-node graph submitted while a 10,000-node layered graph
is running on the same worker pool finishes within 2x its solo runtime.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

from dagx.executor import Executor
from dagx.graph import Graph
from dagx.strategy import FairStrategy, FifoStrategy, SchedulingStrategy


@dataclass(frozen=True)
class FairnessResult:
    strategy: str
    small_nodes: int
    large_nodes: int
    solo_ms: float
    concurrent_ms: float
    ratio: float


def _build_small(n: int = 10, delay_s: float = 0.005) -> Graph:
    g = Graph()
    g.add("s0", lambda: (time.sleep(delay_s), 0)[-1])
    for i in range(1, n - 1):
        g.add(f"s{i}", lambda _x: (time.sleep(delay_s), 1)[-1], dependsOn=["s0"])
    g.add(
        f"s{n - 1}",
        lambda *vals: sum(vals),
        dependsOn=[f"s{i}" for i in range(1, n - 1)],
    )
    return g


def _build_large_layered(layers: int = 250, width: int = 40, delay_s: float = 0.0005) -> Graph:
    """10,000-node layered graph (250 layers x 40 nodes) doing light I/O work."""
    g = Graph()
    prev = []
    for layer in range(layers):
        cur = []
        for w in range(width):
            name = f"L{layer}_{w}"
            deps = [prev[w]] if prev else []
            g.add(name, lambda *a: (time.sleep(delay_s), 1)[-1], dependsOn=deps)
            cur.append(name)
        prev = cur
    return g


def run_fairness(
    workers: int = 4,
    strategy: SchedulingStrategy | None = None,
) -> FairnessResult:
    strat = strategy or FairStrategy()
    small = _build_small(10, delay_s=0.005)
    large = _build_large_layered(layers=250, width=40, delay_s=0.0005)

    ex = Executor(workers=workers, queue_capacity=256, strategy=strat)
    try:
        # Warm up + measure solo baseline (median of 5 runs).
        solo_runs = []
        for _ in range(5):
            t0 = time.perf_counter()
            ex.run(small).result(timeout=30.0)
            solo_runs.append((time.perf_counter() - t0) * 1000.0)
        solo_runs.sort()
        solo_ms = solo_runs[len(solo_runs) // 2]

        # Start the 10,000-node graph and wait until it is actively running,
        # then submit the 10-node graph onto the same shared pool.
        large_fut = ex.run(large, run_id="large-10k")
        time.sleep(0.02)

        t0 = time.perf_counter()
        ex.run(small, run_id="small-10").result(timeout=30.0)
        concurrent_ms = (time.perf_counter() - t0) * 1000.0

        ex.cancel(large_fut)
        try:
            large_fut.result(timeout=30.0)
        except Exception:
            pass
    finally:
        ex.shutdown()

    return FairnessResult(
        strategy=strat.name,
        small_nodes=len(small),
        large_nodes=len(large),
        solo_ms=solo_ms,
        concurrent_ms=concurrent_ms,
        ratio=concurrent_ms / solo_ms if solo_ms > 0 else 0.0,
    )


if __name__ == "__main__":
    for strat in (FifoStrategy(), FairStrategy()):
        res = run_fairness(strategy=strat)
        print(
            f"NFR-10 fairness [{res.strategy}] ({res.small_nodes} vs {res.large_nodes} nodes): "
            f"solo={res.solo_ms:.2f}ms  concurrent={res.concurrent_ms:.2f}ms  "
            f"ratio={res.ratio:.2f}x"
        )
