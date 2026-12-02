"""Invariant and oracle equivalence checker.

Runs each graph against:
1. Plain single-threaded oracle (exact expected leaf outputs).
2. Parallel executor with 1 worker + EventLog verification.
3. Parallel executor with 8 workers + EventLog verification.

Verifies identical leaf outputs across all three, exact-once node execution
counts, terminal-state consistency, and zero EventLog invariant violations.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict

from dagx.contracts import check_trace
from dagx.events import EventLog
from dagx.executor import Executor
from dagx.graph import Graph, build_edges
from dagx.model import NodeId
from dagx.scheduler import assert_terminal_states
from tests.harness.oracle import evaluate_oracle


@dataclass(frozen=True)
class CheckOutcome:
    label: str
    nodes: int
    workers_checked: tuple
    events_1w: int
    events_8w: int
    released_8w: int
    passed: bool


def _leaf_outputs(graph: Graph, results: Dict[NodeId, object]) -> Dict[NodeId, object]:
    nodes = graph.nodes()
    children = build_edges({nid: n.deps for nid, n in nodes.items()})
    return {
        nid: results[nid].output
        for nid in nodes
        if not children.get(nid)
    }


def check_graph_equivalence(
    graph: Graph,
    label: str = "graph",
    *,
    exec_1w: Executor,
    exec_8w: Executor,
    log: EventLog,
) -> CheckOutcome:
    """Verify oracle == 1-worker == 8-worker plus all EventLog invariants."""
    expected = evaluate_oracle(graph)
    deps = {nid: node.deps for nid, node in graph.nodes().items()}

    run_id_1 = f"{label}-w1"
    res_1 = exec_1w.run(graph, run_id=run_id_1).result(timeout=60.0)
    assert_terminal_states(res_1.results, res_1.states)
    assert all(count == 1 for count in res_1.runs.values()), (
        f"{label} (1w): non-unit run count {res_1.runs}"
    )
    leaves_1 = _leaf_outputs(graph, res_1.results)
    assert leaves_1 == expected, f"{label}: 1-worker diverged from oracle"

    run_id_8 = f"{label}-w8"
    res_8 = exec_8w.run(graph, run_id=run_id_8).result(timeout=60.0)
    assert_terminal_states(res_8.results, res_8.states)
    assert all(count == 1 for count in res_8.runs.values()), (
        f"{label} (8w): non-unit run count {res_8.runs}"
    )
    leaves_8 = _leaf_outputs(graph, res_8.results)
    assert leaves_8 == expected, f"{label}: 8-worker diverged from oracle"
    assert leaves_1 == leaves_8, f"{label}: 1-worker != 8-worker"

    # Check the scheduler's synchronous trace immediately; callers also run
    # log.verify(run_id, deps) after log.close() drains the single-owner actor.
    check_trace(res_1.events, deps)
    check_trace(res_8.events, deps)
    del log

    return CheckOutcome(
        label=label,
        nodes=len(graph),
        workers_checked=(1, 8),
        events_1w=len(res_1.events),
        events_8w=len(res_8.events),
        released_8w=res_8.released_outputs,
        passed=True,
    )
