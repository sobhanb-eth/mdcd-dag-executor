"""CLI entry point for the verification harness.

Usage:
    python -m tests.harness.run --graphs 100 --seed 42
"""

from __future__ import annotations

import argparse
import sys
import time
from typing import List, Optional

from dagx.events import EventLog
from dagx.executor import Executor
from tests.harness.checker import CheckOutcome, check_graph_equivalence
from tests.harness.generator import generate_suite


def run_harness(
    graphs: int = 100, seed: int = 42, include_scale: bool = True
) -> List[CheckOutcome]:
    suite = generate_suite(graphs, seed=seed, include_scale=include_scale)
    # Large mailbox capacity so zero events are dropped during verification.
    log = EventLog(capacity=200_000)
    exec_1w = Executor(workers=1, log=log)
    exec_8w = Executor(workers=8, log=log)
    outcomes: List[CheckOutcome] = []
    deps_by_run = []
    try:
        for label, graph in suite:
            deps = {nid: node.deps for nid, node in graph.nodes().items()}
            outcomes.append(
                check_graph_equivalence(
                    graph,
                    label=label,
                    exec_1w=exec_1w,
                    exec_8w=exec_8w,
                    log=log,
                )
            )
            deps_by_run.append((f"{label}-w1", deps))
            deps_by_run.append((f"{label}-w8", deps))
    finally:
        exec_1w.shutdown()
        exec_8w.shutdown()
        log.close()
    assert log.dropped() == 0, f"EventLog dropped {log.dropped()} events during harness"
    # Now that the single-owner log actor has drained completely, verify every
    # run's event stream through EventLog.verify().
    for run_id, deps in deps_by_run:
        log.verify(run_id, deps)
    return outcomes


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="dagx verification harness")
    parser.add_argument("--graphs", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-scale", action="store_true")
    args = parser.parse_args(argv)

    t0 = time.perf_counter()
    outcomes = run_harness(
        graphs=args.graphs,
        seed=args.seed,
        include_scale=not args.no_scale,
    )
    elapsed = time.perf_counter() - t0
    total_nodes = sum(o.nodes for o in outcomes)
    total_released = sum(o.released_8w for o in outcomes)
    print(
        f"PASS: {len(outcomes)}/{len(outcomes)} graphs verified "
        f"(oracle == 1w == 8w, EventLog invariants green, "
        f"total_nodes={total_nodes}, released_intermediates={total_released}, "
        f"elapsed={elapsed:.2f}s)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
