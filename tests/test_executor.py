"""Tests for the worker pool executor.

The four acceptance lines: 1,000-node chain and fan-out on a 2-worker pool
with zero hangs (100 runs in the slow lane), concurrent submission from 8
client threads with every future resolved, shutdown after and during a run
with the thread-list diff empty, and the fairness smoke test where a small
graph completes while a huge one runs. cancel() and the API contracts are
covered too.
"""

import threading
import time

import pytest

from dagx.executor import Executor, RunCancelled, RunShutdown
from dagx.graph import Graph
from dagx.model import NodeId
from dagx.scheduler import NodeFailed


def chain_graph(n, sleep=0.0):
    """n nodes in a line: n0 -> n1 -> ... -> n(n-1)."""
    def step(v, _i=None):
        if sleep:
            time.sleep(sleep)
        return v + 1

    g = Graph()
    g.add("n0", lambda: 0)
    for i in range(1, n):
        g.add(f"n{i}", step, dependsOn=[f"n{i-1}"])
    return g


def fanout_graph(n):
    """n leaves feeding one join (the diamond shape, widened)."""
    g = Graph()
    for i in range(n):
        g.add(f"leaf{i}", lambda: 1)
    g.add("join", lambda *args: sum(args), dependsOn=[f"leaf{i}" for i in range(n)])
    return g


def small_graph():
    """10 quick nodes: one chain of 3 plus 7 independent ones."""
    g = Graph()
    g.add("a", lambda: 1)
    g.add("b", lambda v: v + 1, dependsOn=["a"])
    g.add("c", lambda v: v * 2, dependsOn=["b"])
    for i in range(7):
        g.add(f"s{i}", lambda: i)
    return g


def dagx_threads():
    return {t.name for t in threading.enumerate() if t.name.startswith("dagx-exec-")}


class TestScale:
    def test_1000_chain_on_2_workers(self):
        ex = Executor(workers=2)
        try:
            result = ex.run(chain_graph(1000)).result(timeout=60)
            assert result.output("n999") == 999  # n0 is 0, each step adds 1
            assert all(count == 1 for count in result.runs.values())
        finally:
            ex.shutdown()

    def test_1000_fanout_on_2_workers(self):
        ex = Executor(workers=2)
        try:
            result = ex.run(fanout_graph(1000)).result(timeout=60)
            assert result.output("join") == 1000
            assert all(count == 1 for count in result.runs.values())
        finally:
            ex.shutdown()

    @pytest.mark.slow
    def test_scale_100_runs_no_hangs(self):
        ex = Executor(workers=2)
        try:
            futures = [ex.run(chain_graph(1000)) for _ in range(100)]
            futures += [ex.run(fanout_graph(1000)) for _ in range(100)]
            for f in futures:
                f.result(timeout=120)  # a hang would trip the timeout
        finally:
            ex.shutdown()


class TestConcurrentSubmission:
    def test_eight_client_threads_all_futures_resolve(self):
        ex = Executor(workers=4)
        futures = []
        lock = threading.Lock()
        barrier = threading.Barrier(8)

        def client():
            barrier.wait(timeout=10)
            for _ in range(5):
                f = ex.run(small_graph())
                with lock:
                    futures.append(f)

        threads = [threading.Thread(target=client) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
            assert not t.is_alive(), "client thread hung"
        assert len(futures) == 40
        for f in futures:
            f.result(timeout=30)
        ex.shutdown()


class TestShutdown:
    def test_shutdown_after_completion_leaves_no_threads(self):
        before = dagx_threads()
        ex = Executor(workers=3)
        assert dagx_threads() - before == {f"dagx-exec-{i}" for i in range(3)}
        result = ex.run(small_graph()).result(timeout=10)
        assert result.output("c") == 4
        ex.shutdown()
        assert dagx_threads() == before, "no thread left running"
        # states final: every future is done with a result
        assert result.runs[NodeId("c")] == 1

    def test_shutdown_during_run_threads_joined_states_final(self):
        before = dagx_threads()
        ex = Executor(workers=2)
        future = ex.run(chain_graph(200, sleep=0.005))  # about a second of work
        time.sleep(0.1)
        ex.shutdown()
        assert dagx_threads() == before, "no thread left running"
        assert future.done(), "states final after shutdown"
        try:
            future.result(timeout=5)
        except RunShutdown:
            pass  # the normal outcome for an interrupted run

    def test_run_after_shutdown_raises(self):
        ex = Executor(workers=1)
        ex.shutdown()
        with pytest.raises(RuntimeError):
            ex.run(small_graph())


class TestFairness:
    def test_small_graph_completes_while_huge_runs(self):
        ex = Executor(workers=2)
        try:
            huge = ex.run(chain_graph(10_000))
            small = ex.run(small_graph())
            result = small.result(timeout=10)  # must not wait for the huge one
            assert result.output("c") == 4
            assert not huge.done(), "the huge graph must still be running"
            huge.result(timeout=60)
        finally:
            ex.shutdown()


class TestCancelAndErrors:
    def test_cancel_stops_scheduling(self):
        ex = Executor(workers=2)
        try:
            future = ex.run(chain_graph(200, sleep=0.005))
            time.sleep(0.05)
            assert ex.cancel(future) is True
            with pytest.raises(RunCancelled):
                future.result(timeout=5)
            assert ex.cancel(future) is False  # already resolved
        finally:
            ex.shutdown()

    def test_node_failure_names_the_node(self):
        def bad(_v):
            raise ValueError("boom")

        g = Graph()
        g.add("ok", lambda: 1)
        g.add("bad", bad, dependsOn=["ok"])
        ex = Executor(workers=2)
        try:
            future = ex.run(g)
            with pytest.raises(NodeFailed) as excinfo:
                future.result(timeout=10)
            assert excinfo.value.node == NodeId("bad")
        finally:
            ex.shutdown()

    def test_future_timeout(self):
        ex = Executor(workers=1)
        try:
            future = ex.run(chain_graph(200, sleep=0.01))
            with pytest.raises(TimeoutError):
                future.result(timeout=0.05)
            future.result(timeout=30)  # it does finish eventually
        finally:
            ex.shutdown()
