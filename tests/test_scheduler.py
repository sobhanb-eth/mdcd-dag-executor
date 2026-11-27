"""Tests for the DAG scheduler core.

The diamond race is the point: two parents finishing at the same instant
must schedule the join exactly once ("last finisher wins"). The guarded
mode proves zero violations over barrier-synchronized stress runs and the
event log satisfies the contract checkers. The naive-mode demonstration
below is documented once and shows the bug the guard removes.
"""

import threading
import time

import pytest

from dagx.contracts import ContractViolation, check_no_double_run, check_trace
from dagx.graph import Graph
from dagx.model import NodeId
from dagx.scheduler import NodeFailed, naive_all_parents_done, run_once
from examples.log_analysis import build_graph

LEFT = NodeId("left")
RIGHT = NodeId("right")
JOIN = NodeId("join")


def deps_map(graph):
    """{node: its deps} in the shape the contracts checkers take."""
    return {nid: node.deps for nid, node in graph.nodes().items()}


def make_diamond(barrier=None):
    """top -> (left, right) -> join, with the two parents finishing
    together (the barrier releases them in the same instant)."""
    def top():
        return "top-out"

    def left(_top):
        if barrier is not None:
            barrier.wait(timeout=5)
        return "left-out"

    def right(_top):
        if barrier is not None:
            barrier.wait(timeout=5)
        return "right-out"

    def join(_l, _r):
        return "join-out"

    g = Graph()
    g.add("top", top)
    g.add("left", left, dependsOn=["top"])
    g.add("right", right, dependsOn=["top"])
    g.add("join", join, dependsOn=["left", "right"])
    return g


def _diamond_stress(iterations):
    for _ in range(iterations):
        barrier = threading.Barrier(2)
        g = make_diamond(barrier)
        result = run_once(g, workers=4)
        assert result.runs[JOIN] == 1, "the join node must run exactly once"
        assert all(count == 1 for count in result.runs.values())
        # event-log check (acceptance): every started has all parents'
        # succeeded before it; each node exactly once
        check_trace(result.events, deps_map(g))


class TestGuardedDiamond:
    def test_single_run_event_log_is_clean(self):
        g = make_diamond()
        result = run_once(g, workers=4)
        assert all(count == 1 for count in result.runs.values())
        check_trace(result.events, deps_map(g))
        assert result.output("join") == "join-out"

    def test_diamond_race_100_runs(self):
        _diamond_stress(100)

    @pytest.mark.slow
    def test_diamond_race_10000_runs(self):
        _diamond_stress(10_000)


class TestNaiveDemonstration:
    """Documented once, per the issue. The naive mode is the teaching
    device from projects.md ("nodes run twice or never"). The hooks below
    are fault injection: they widen the real race window so the
    demonstration reproduces instead of relying on luck. The guarded mode
    above removes the check entirely (the counter decides) and shows zero
    double runs in 10,000 runs."""

    def test_naive_mode_runs_the_join_twice(self):
        added = threading.Barrier(2)
        checked = threading.Barrier(2)
        recorded = threading.Barrier(2)

        def hook(phase, node):
            if phase == "added" and node in (LEFT, RIGHT):
                added.wait(timeout=5)
            elif phase == "checked" and node == JOIN:
                checked.wait(timeout=5)
            elif phase == "recorded" and node in (LEFT, RIGHT):
                recorded.wait(timeout=5)

        result = run_once(make_diamond(), workers=4, naive_check=True, naive_hook=hook)
        assert result.runs[JOIN] == 2  # the bug, reproduced on purpose
        with pytest.raises(ContractViolation):
            check_no_double_run(result.events)

    def test_naive_check_never_runs_the_join_on_stale_views(self):
        # The other face of the same bug: both finishers check before the
        # other's record is visible, both see "not ready", and the join
        # never runs at all.
        deps = (LEFT, RIGHT)
        left_view = {LEFT}  # right's record not visible yet
        right_view = {RIGHT}  # left's record not visible yet
        assert naive_all_parents_done(left_view, deps) is False
        assert naive_all_parents_done(right_view, deps) is False
        # neither parent enqueues the join -> it never runs


class TestPermutationIndependence:
    def test_one_worker_and_eight_workers_agree(self):
        r1 = run_once(build_graph(), workers=1)
        r8 = run_once(build_graph(), workers=8)
        assert r1.output("report") == r8.output("report")


class TestFailure:
    def test_failure_names_the_node_and_stops_the_run(self):
        def bad(_v):
            raise ValueError("boom")

        g = Graph()
        g.add("ok", lambda: 1)
        g.add("bad", bad, dependsOn=["ok"])
        g.add("after", lambda v: v, dependsOn=["bad"])
        with pytest.raises(NodeFailed) as excinfo:
            run_once(g, workers=2)
        assert excinfo.value.node == NodeId("bad")
        assert str(excinfo.value) == "node failed: bad"
        assert isinstance(excinfo.value.__cause__, ValueError)
        started = [ev.node for ev in excinfo.value.events if ev.kind == "started"]
        assert NodeId("after") not in started  # the counter never fires

    def test_dependency_outputs_arrive_in_declared_order(self):
        seen = {}

        def join(a, b):
            seen["args"] = (a, b)
            return a + b

        g = Graph()
        g.add("x", lambda: "X")
        g.add("y", lambda: "Y")
        g.add("join", join, dependsOn=["y", "x"])
        result = run_once(g, workers=2)
        assert seen["args"] == ("Y", "X")  # declared order, not insertion order
        assert result.output("join") == "YX"


class TestNoStarvation:
    def test_slow_node_does_not_starve_quick_ones(self):
        def slow():
            time.sleep(0.2)
            return "slow"

        g = Graph()
        g.add("slow", slow)
        for i in range(50):
            g.add(f"q{i}", (lambda i=i: lambda: i)())
        result = run_once(g, workers=2)
        assert result.runs[NodeId("slow")] == 1
        assert all(result.runs[NodeId(f"q{i}")] == 1 for i in range(50))


class TestBasics:
    def test_workers_validation(self):
        with pytest.raises(ValueError):
            run_once(Graph(), workers=0)

    def test_empty_graph(self):
        result = run_once(Graph(), workers=2)
        assert dict(result.results) == {}
        assert result.runs == {}

    def test_outputs_flow_along_edges(self):
        g = Graph()
        g.add("a", lambda: 2)
        g.add("b", lambda v: v * 10, dependsOn=["a"])
        assert run_once(g).output("b") == 20
