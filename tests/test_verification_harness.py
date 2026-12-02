"""Verification harness pytest suites and invariant checks.

Each day-02 never-happen line has a dedicated named test here:
- test_no_double_run
- test_no_early_start
- test_no_downstream_after_failure
- test_no_start_after_cancel
- test_no_leaked_threads
Plus the documented naive-mode race proof (projects.md teaching device) and
the fast/full random-graph oracle equivalence runs.
"""

from __future__ import annotations

import threading
import time

import pytest

from dagx.contracts import (
    ContractViolation,
    check_no_double_run,
    check_no_downstream_after_failure,
    check_no_leaked_threads,
    check_no_start_after_cancel,
    check_start_after_parents,
)
from dagx.events import EventLog
from dagx.executor import Executor, RunCancelled
from dagx.graph import Graph
from dagx.model import NodeId, Outcome
from dagx.scheduler import NodeFailed, run_once
from tests.harness.generator import generate_diamond_grid
from tests.harness.run import run_harness


def test_harness_fast_subset_passes() -> None:
    """Fast CI gate: 20 seeded random graphs (including 1,000-node scale)."""
    outcomes = run_harness(graphs=20, seed=42, include_scale=True)
    assert len(outcomes) == 20
    assert any(o.nodes == 1000 for o in outcomes)
    assert all(o.passed for o in outcomes)


@pytest.mark.slow
def test_harness_full_100_graphs_passes() -> None:
    """Full NFR-4 proof: 100 seeded random graphs (1w == 8w == oracle)."""
    outcomes = run_harness(graphs=100, seed=42, include_scale=True)
    assert len(outcomes) == 100
    assert all(o.passed for o in outcomes)


def test_no_double_run() -> None:
    """Never-happen line 1: no node runs twice across 200 diamond runs."""
    g = generate_diamond_grid(layers=3, width=4)
    deps = {nid: n.deps for nid, n in g.nodes().items()}
    ex = Executor(workers=8)
    try:
        for _ in range(200):
            res = ex.run(g).result(timeout=10.0)
            check_no_double_run(res.events, deps)
            assert all(cnt == 1 for cnt in res.runs.values())
    finally:
        ex.shutdown()


def test_no_early_start() -> None:
    """Never-happen line 2: every node starts strictly after all parents finish."""
    outcomes = run_harness(graphs=15, seed=99, include_scale=False)
    assert len(outcomes) == 15
    g = generate_diamond_grid(layers=4, width=4)
    deps = {nid: n.deps for nid, n in g.nodes().items()}
    res = run_once(g, workers=8)
    check_start_after_parents(res.events, deps)


def test_no_downstream_after_failure() -> None:
    """Never-happen line 3: a failed node's downstream never runs."""
    g = Graph()
    g.add("root", lambda: "ok")
    g.add("bad", lambda _: (_ for _ in ()).throw(RuntimeError("fail")), dependsOn=["root"])
    g.add("down1", lambda x: x, dependsOn=["bad"])
    g.add("down2", lambda x: x, dependsOn=["down1"])
    g.add("indep", lambda x: f"{x}-indep", dependsOn=["root"])
    deps = {nid: n.deps for nid, n in g.nodes().items()}

    with pytest.raises(NodeFailed) as exc_info:
        run_once(g, workers=4)
    report = exc_info.value.result
    assert report is not None
    check_no_downstream_after_failure(report.events, deps)
    assert report.results[NodeId("down1")].outcome is Outcome.SKIPPED
    assert report.results[NodeId("down2")].outcome is Outcome.SKIPPED
    assert report.results[NodeId("indep")].outcome is Outcome.OUTPUT


def test_no_start_after_cancel() -> None:
    """Never-happen line 4: cancelling a run never starts an unstarted node."""
    started = threading.Event()
    release = threading.Event()
    g = Graph()
    g.add("a", lambda: (started.set(), release.wait(2.0), "a")[-1])
    g.add("b", lambda x: x + "b", dependsOn=["a"])
    g.add("c", lambda x: x + "c", dependsOn=["b"])
    deps = {nid: n.deps for nid, n in g.nodes().items()}

    ex = Executor(workers=2)
    try:
        fut = ex.run(g)
        assert started.wait(2.0)
        assert ex.cancel(fut) is True
        release.set()
        with pytest.raises(RunCancelled) as exc_info:
            fut.result(timeout=5.0)
        report = exc_info.value.result
        assert report is not None
        check_no_start_after_cancel(report.events, deps)
        assert report.results[NodeId("b")].outcome is Outcome.CANCELLED
        assert report.results[NodeId("c")].outcome is Outcome.CANCELLED
    finally:
        ex.shutdown()


def test_no_leaked_threads() -> None:
    """Never-happen line 5: shutdown joins every worker and log thread."""
    before = [t.ident for t in threading.enumerate() if t.ident is not None]
    log = EventLog()
    ex = Executor(workers=8, log=log)
    g = generate_diamond_grid(layers=2, width=4)
    ex.run(g, run_id="shutdown-check").result(timeout=5.0)
    ex.shutdown(timeout=1.0)
    log.close()
    after = [t.ident for t in threading.enumerate() if t.ident is not None]
    check_no_leaked_threads(before, after)


def test_naive_mode_violates_exactly_once_while_guarded_mode_holds() -> None:
    """Documented teaching proof (projects.md): unguarded check-then-act
    double-schedules the diamond join; guarded last-finisher-wins never does."""
    g = Graph()
    g.add("root", lambda: 1)
    g.add("left", lambda x: x + 1, dependsOn=["root"])
    g.add("right", lambda x: x + 2, dependsOn=["root"])
    g.add("join", lambda a, b: a + b, dependsOn=["left", "right"])
    deps = {nid: n.deps for nid, n in g.nodes().items()}

    # Barrier widens the real check-then-act window so both parents see each
    # other done before either marks join enqueued.
    added_bar = threading.Barrier(2)
    checked_bar = threading.Barrier(2)
    recorded_bar = threading.Barrier(2)

    def hook(stage: str, node_id: NodeId) -> None:
        if stage == "added" and str(node_id) in ("left", "right"):
            added_bar.wait(timeout=2.0)
        elif stage == "checked" and str(node_id) == "join":
            checked_bar.wait(timeout=2.0)
        elif stage == "recorded" and str(node_id) in ("left", "right"):
            recorded_bar.wait(timeout=2.0)

    naive_res = run_once(g, workers=4, naive_check=True, naive_hook=hook)
    assert naive_res.runs[NodeId("join")] == 2
    with pytest.raises(ContractViolation):
        check_no_double_run(naive_res.events, deps)

    # Guarded mode under high contention: zero double-runs.
    t0 = time.perf_counter()
    for _ in range(100):
        guarded = run_once(g, workers=4)
        assert guarded.runs[NodeId("join")] == 1
        check_no_double_run(guarded.events, deps)
    assert time.perf_counter() - t0 < 10.0
