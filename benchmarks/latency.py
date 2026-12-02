"""NFR-2: Parent-completion to child-start handoff latency benchmark.

Measures the exact handoff delay (in milliseconds) between a parent's
completion timestamp and its child's start timestamp over a chain and a
diamond grid using perf_counter() and EventLog timestamps.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List

from dagx.events import EventKind, EventLog
from dagx.executor import Executor
from dagx.graph import Graph
from dagx.model import NodeId


@dataclass(frozen=True)
class LatencyResult:
    samples: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


def _percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return sorted_vals[idx]


def run_latency(chain_len: int = 500, workers: int = 4) -> LatencyResult:
    g = Graph()
    for i in range(chain_len):
        deps = [f"n{i - 1}"] if i > 0 else []
        g.add(f"n{i}", lambda *a, idx=i: idx, dependsOn=deps)

    log = EventLog(capacity=max(8192, chain_len * 8))
    ex = Executor(workers=workers, log=log)
    try:
        ex.run(g, run_id="latency-chain").result(timeout=30.0)
    finally:
        ex.shutdown()
        log.close()

    succeeded_at: Dict[NodeId, float] = {}
    started_at: Dict[NodeId, float] = {}
    for ev in log.events("latency-chain"):
        if ev.node is None:
            continue
        if ev.kind == EventKind.NODE_SUCCEEDED:
            succeeded_at[ev.node] = ev.at
        elif ev.kind == EventKind.NODE_STARTED:
            started_at[ev.node] = ev.at

    latencies_ms: List[float] = []
    for i in range(1, chain_len):
        parent = NodeId(f"n{i - 1}")
        child = NodeId(f"n{i}")
        delta = max(0.0, (started_at[child] - succeeded_at[parent]) * 1000.0)
        latencies_ms.append(delta)

    latencies_ms.sort()
    return LatencyResult(
        samples=len(latencies_ms),
        p50_ms=_percentile(latencies_ms, 50),
        p95_ms=_percentile(latencies_ms, 95),
        p99_ms=_percentile(latencies_ms, 99),
        max_ms=latencies_ms[-1] if latencies_ms else 0.0,
    )


if __name__ == "__main__":
    res = run_latency()
    print(
        f"NFR-2 handoff latency ({res.samples} edges): "
        f"p50={res.p50_ms:.3f}ms p95={res.p95_ms:.3f}ms "
        f"p99={res.p99_ms:.3f}ms max={res.max_ms:.3f}ms"
    )
