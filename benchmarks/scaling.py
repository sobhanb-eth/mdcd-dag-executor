"""NFR-3 + 3-shape critical-path benchmark (chain, fan-out, diamond) + GIL + Strategy.

Measures:
1. I/O-style scaling (1 worker vs 8 workers) on wide fan-out (NFR-3).
2. Three graph shapes (projects.md): chain (no speedup possible), fan-out
   (near-linear), diamond (bounded by the join / critical path).
3. Pure-Python CPU-bound workload measured separately and reported honestly
   to expose the Python GIL effect.
4. Strategy comparison (FifoStrategy vs LongestPathStrategy) on an asymmetric
   graph where one long chain competes with short independent leaves.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Dict

from dagx.executor import Executor
from dagx.graph import Graph
from dagx.strategy import FifoStrategy, LongestPathStrategy


@dataclass(frozen=True)
class ScalingRow:
    shape: str
    workload: str
    nodes: int
    time_1w_s: float
    time_8w_s: float
    speedup: float


def _io_fn(delay_s: float):
    def fn(*_args) -> int:
        time.sleep(delay_s)
        return 1

    return fn


def _cpu_fn(iters: int):
    def fn(*_args) -> int:
        acc = 0
        for i in range(iters):
            acc = (acc + i * i) % 1_000_003
        return acc

    return fn


def _build_chain(n: int, fn) -> Graph:
    g = Graph()
    for i in range(n):
        g.add(f"c{i}", fn, dependsOn=[f"c{i - 1}"] if i > 0 else [])
    return g


def _build_fanout(width: int, fn) -> Graph:
    g = Graph()
    g.add("root", lambda: 0)
    kids = []
    for i in range(width):
        name = f"f{i}"
        g.add(name, fn, dependsOn=["root"])
        kids.append(name)
    g.add("sink", lambda *vals: len(vals), dependsOn=kids)
    return g


def _build_diamond(stages: int, width: int, fn) -> Graph:
    g = Graph()
    g.add("start", fn)
    prev = ["start"]
    for s in range(stages):
        layer = []
        for w in range(width):
            name = f"s{s}_b{w}"
            g.add(name, fn, dependsOn=prev)
            layer.append(name)
        join = f"s{s}_join"
        g.add(join, fn, dependsOn=layer)
        prev = [join]
    return g


def _time_graph(graph: Graph, workers: int) -> float:
    ex = Executor(workers=workers, queue_capacity=max(4096, len(graph) + 16))
    try:
        t0 = time.perf_counter()
        ex.run(graph).result(timeout=120.0)
        return time.perf_counter() - t0
    finally:
        ex.shutdown()


def run_scaling() -> Dict[str, ScalingRow]:
    io_2ms = _io_fn(0.002)
    cpu_heavy = _cpu_fn(60_000)

    specs = [
        ("fanout_io", "I/O (2ms sleep)", _build_fanout(240, io_2ms)),
        ("chain_io", "I/O (2ms sleep)", _build_chain(40, io_2ms)),
        ("diamond_io", "I/O (2ms sleep)", _build_diamond(6, 8, io_2ms)),
        ("fanout_cpu", "CPU (pure Python, GIL)", _build_fanout(40, cpu_heavy)),
    ]
    rows: Dict[str, ScalingRow] = {}
    for key, workload, graph in specs:
        t1 = _time_graph(graph, workers=1)
        t8 = _time_graph(graph, workers=8)
        rows[key] = ScalingRow(
            shape=key,
            workload=workload,
            nodes=len(graph),
            time_1w_s=t1,
            time_8w_s=t8,
            speedup=t1 / t8 if t8 > 0 else 0.0,
        )
    return rows


def run_strategy_comparison() -> Dict[str, float]:
    """Compare FIFO vs LongestPath on an asymmetric graph with 2 workers.

    Graph has 12 short 15ms leaves submitted first plus one 8-step x 15ms
    critical chain. FIFO delays the chain behind the leaves; LongestPath
    starts the chain immediately, cutting makespan significantly.
    """
    step = _io_fn(0.015)

    def build_asymmetric() -> Graph:
        g = Graph()
        for i in range(12):
            g.add(f"leaf_{i}", step)
        for j in range(8):
            g.add(f"crit_{j}", step, dependsOn=[f"crit_{j - 1}"] if j > 0 else [])
        return g

    out: Dict[str, float] = {}
    for strat in (FifoStrategy(), LongestPathStrategy()):
        g = build_asymmetric()
        ex = Executor(workers=2, strategy=strat)
        try:
            t0 = time.perf_counter()
            ex.run(g).result(timeout=30.0)
            out[strat.name] = time.perf_counter() - t0
        finally:
            ex.shutdown()
    return out


if __name__ == "__main__":
    for row in run_scaling().values():
        print(
            f"{row.shape:<12} ({row.workload:<23}, {row.nodes:>3} nodes): "
            f"1w={row.time_1w_s:.3f}s  8w={row.time_8w_s:.3f}s  speedup={row.speedup:.2f}x"
        )
    strat_times = run_strategy_comparison()
    print(
        f"Strategy (2w asymmetric): fifo={strat_times['fifo']:.3f}s  "
        f"longest_path={strat_times['longest_path']:.3f}s  "
        f"gain={strat_times['fifo'] / strat_times['longest_path']:.2f}x"
    )
