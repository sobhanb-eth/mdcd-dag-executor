"""NFR-1: Wide fan-out throughput benchmark.

Measures wall-clock throughput (nodes/s) on a wide fan-out of 10,000 nodes
performing 1 ms I/O-style work across 8 workers, plus pure scheduling
overhead (0 ms work) so both engine dispatch rate and I/O overlap are clear.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

from dagx.executor import Executor
from dagx.graph import Graph


@dataclass(frozen=True)
class FanoutResult:
    nodes: int
    workers: int
    sleep_ms: float
    elapsed_s: float
    nodes_per_sec: float


def run_fanout(nodes: int = 10_000, workers: int = 8, sleep_ms: float = 1.0) -> FanoutResult:
    delay = sleep_ms / 1000.0

    def io_work(*_args) -> int:
        if delay > 0:
            time.sleep(delay)
        return 1

    g = Graph()
    g.add("root", lambda: 0)
    branches = []
    for i in range(nodes - 2):
        name = f"b{i}"
        g.add(name, io_work, dependsOn=["root"])
        branches.append(name)
    g.add("sink", lambda *vals: len(vals), dependsOn=branches)

    ex = Executor(workers=workers, queue_capacity=max(4096, nodes + 16))
    try:
        t0 = time.perf_counter()
        res = ex.run(g, run_id=f"fanout-{nodes}-w{workers}").result(timeout=120.0)
        elapsed = time.perf_counter() - t0
    finally:
        ex.shutdown()

    assert res.output("sink") == nodes - 2
    return FanoutResult(
        nodes=nodes,
        workers=workers,
        sleep_ms=sleep_ms,
        elapsed_s=elapsed,
        nodes_per_sec=nodes / elapsed,
    )


if __name__ == "__main__":
    io_res = run_fanout(nodes=10_000, workers=8, sleep_ms=1.0)
    raw_res = run_fanout(nodes=10_000, workers=8, sleep_ms=0.0)
    print(
        f"NFR-1 I/O fan-out ({io_res.nodes} nodes, {io_res.workers}w, {io_res.sleep_ms}ms): "
        f"{io_res.nodes_per_sec:,.0f} nodes/s ({io_res.elapsed_s:.3f}s)"
    )
    print(
        f"NFR-1 dispatch-only ({raw_res.nodes} nodes, {raw_res.workers}w, 0ms): "
        f"{raw_res.nodes_per_sec:,.0f} nodes/s ({raw_res.elapsed_s:.3f}s)"
    )
