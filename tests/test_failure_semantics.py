"""Tests for failure isolation, retries, and cancellation.

The four acceptance lines: 100 single-failure runs with 100% of downstream
skipped and 100% of independent nodes completed (event-log checked), 10,000
cancel races barrier-synced at the scheduling instant with 0 unstarted
nodes started after cancel, retry budgets (k failures then success runs k+1
times; exhausted budget means FAILED and SKIPPED downstream), and every
node ending in exactly one terminal state. The null-object rule is checked
where skipped outputs are produced.
"""

import threading
import time

import pytest

from dagx.contracts import ContractViolation, check_no_start_after_cancel, check_trace
from dagx.executor import Executor, RunCancelled
from dagx.graph import Graph
from dagx.model import NO_VALUE, NodeId, NodeState, Outcome, TaskResult
from dagx.scheduler import NodeFailed, assert_terminal_states, run_once


def deps_map(graph):
    return {nid: node.deps for nid, node in graph.nodes().items()}


def failure_graph():
    """A failing branch (a -> bad -> deep1 -> deep2) and an independent
    branch (x -> y) that must keep running to completion."""
    def bad(_v):
        raise ValueError("boom")

    def slow_root():
        time.sleep(0.02)  # the independent branch takes its time
        return 2

    g = Graph()
    g.add("a", lambda: 1)
    g.add("bad", bad, dependsOn=["a"])
    g.add("deep1", lambda v: v, dependsOn=["bad"])
    g.add("deep2", lambda v: v, dependsOn=["deep1"])
    g.add("x", slow_root)
    g.add("y", lambda v: v + 1, dependsOn=["x"])
    return g


class TestFailurePropagation:
    def test_downstream_skipped_independents_completed(self):
        g = failure_graph()
        with pytest.raises(NodeFailed) as excinfo:
            run_once(g, workers=3)
        report = excinfo.value.result
        assert excinfo.value.node == NodeId("bad")
        assert report.results[NodeId("bad")].outcome is Outcome.ERROR
        assert report.results[NodeId("deep1")].outcome is Outcome.SKIPPED
        assert report.results[NodeId("deep2")].outcome is Outcome.SKIPPED
        assert report.results[NodeId("y")].outcome is Outcome.OUTPUT
        assert report.results[NodeId("y")].output == 3  # the branch really ran
        # event-log checked: no started for anything downstream of "bad"
        check_trace(report.events, deps_map(g))
        assert_terminal_states(report.results, report.states)

    def test_100_single_failure_runs_property(self):
        for _ in range(100):
            g = failure_graph()
            with pytest.raises(NodeFailed) as excinfo:
                run_once(g, workers=3)
            report = excinfo.value.result
            # 100% downstream skipped, 100% independent completed
            assert report.results[NodeId("deep1")].outcome is Outcome.SKIPPED
            assert report.results[NodeId("deep2")].outcome is Outcome.SKIPPED
            assert report.results[NodeId("y")].outcome is Outcome.OUTPUT
            check_trace(report.events, deps_map(g))
            assert_terminal_states(report.results, report.states)

    def test_skipped_outputs_are_the_null_object(self):
        g = failure_graph()
        with pytest.raises(NodeFailed) as excinfo:
            run_once(g, workers=3)
        report = excinfo.value.result
        skipped = report.results[NodeId("deep1")]
        assert skipped.output is NO_VALUE  # never None
        assert not skipped.output
        assert report.states[NodeId("deep1")] is NodeState.SKIPPED
        assert report.states[NodeId("bad")] is NodeState.FAILED


class TestRetry:
    def test_k_failures_then_success_runs_k_plus_1(self):
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) <= 2:
                raise ValueError("flaky")
            return "ok"

        g = Graph()
        g.add("flaky", flaky, retry=2)
        g.add("after", lambda v: v + "!", dependsOn=["flaky"])
        report = run_once(g, workers=2)
        assert report.runs[NodeId("flaky")] == 3  # 2 failures + 1 success
        assert report.output("after") == "ok!"  # the result flows downstream
        retried = [ev for ev in report.events if ev.kind == "retried"]
        assert len(retried) == 2
        started = [ev for ev in report.events if ev.kind == "started"]
        assert len(started) == 2  # flaky once + after once: retries log
        # "retried", so the exactly-once checker still holds
        check_trace(report.events, deps_map(g))
        assert_terminal_states(report.results, report.states)

    def test_exhausted_budget_fails_and_skips_downstream(self):
        def always():
            raise ValueError("nope")

        g = Graph()
        g.add("bad", always, retry=1)
        g.add("child", lambda v: v, dependsOn=["bad"])
        with pytest.raises(NodeFailed) as excinfo:
            run_once(g, workers=2)
        report = excinfo.value.result
        assert report.runs[NodeId("bad")] == 2  # 1 try + 1 retry
        assert report.results[NodeId("bad")].outcome is Outcome.ERROR
        assert report.results[NodeId("child")].outcome is Outcome.SKIPPED
        assert_terminal_states(report.results, report.states)


def wide_graph(n=10):
    """n independent roots with tiny sleeps: plenty of claim-vs-cancel
    surface."""
    g = Graph()
    for i in range(n):
        g.add(f"n{i}", lambda: time.sleep(0.0005))
    return g


def _cancel_race_once(executor):
    """One barrier-synced race: the submitter and this thread start at the
    same instant, so cancel() races the workers' claims."""
    g = wide_graph()
    holder = {}
    started = threading.Event()
    barrier = threading.Barrier(2)

    def submit():
        barrier.wait(timeout=10)
        holder["future"] = executor.run(g)
        started.set()

    t = threading.Thread(target=submit)
    t.start()
    barrier.wait(timeout=10)
    assert started.wait(timeout=10)
    future = holder["future"]
    executor.cancel(future)  # True or False are both legal race outcomes
    t.join(10)
    try:
        report = future.result(timeout=30)
    except RunCancelled as cancelled:
        report = cancelled.result
    return g, report


class TestCancelRace:
    def _assert_one_race(self, executor):
        g, report = _cancel_race_once(executor)
        # 0 unstarted nodes started after cancel: no node may be both
        # CANCELLED and have a "started" event
        started = {ev.node for ev in report.events if ev.kind == "started"}
        for node_id, result in report.results.items():
            if result.outcome is Outcome.CANCELLED:
                assert node_id not in started, f"{node_id} started after cancel"
        check_no_start_after_cancel(report.events, deps_map(g))
        assert_terminal_states(report.results, report.states)

    def test_cancel_race_100_runs(self):
        ex = Executor(workers=2)
        try:
            for _ in range(100):
                self._assert_one_race(ex)
        finally:
            ex.shutdown()

    @pytest.mark.slow
    def test_cancel_race_10000_runs(self):
        ex = Executor(workers=2)
        try:
            for _ in range(10_000):
                self._assert_one_race(ex)
        finally:
            ex.shutdown()


class TestTerminalInvariant:
    def test_invariant_rejects_a_broken_state(self):
        good = {NodeId("a"): TaskResult(NodeId("a"), Outcome.OUTPUT, output=1)}
        bad_states = {NodeId("a"): NodeState.RUNNING}  # not terminal
        with pytest.raises(ContractViolation):
            assert_terminal_states(good, bad_states)
