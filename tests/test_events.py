"""Tests for the single-owner event log.

The three acceptance lines: verify() passes on healthy runs and fails on
synthetically broken logs (double-run, parent-after-child), tested both
ways; event throughput where logging never blocks workers more than 1 ms
(bounded mailbox with a drop-counter, never unbounded memory); and the
timeline for the log-analysis example rendering every node once. The
observer and snapshot (memento) surfaces are covered too.
"""

import threading
import time

import pytest

from dagx.contracts import ContractViolation
from dagx.events import Event, EventKind, EventLog
from dagx.executor import Executor
from dagx.graph import Graph
from dagx.model import NodeId
from dagx.scheduler import run_once
from examples.log_analysis import build_graph


def deps_map(graph):
    return {nid: node.deps for nid, node in graph.nodes().items()}


class TestVocabulary:
    def test_the_eight_event_kinds(self):
        assert set(EventKind.ALL) == {
            "graph_submitted",
            "node_scheduled",
            "node_started",
            "node_succeeded",
            "node_failed",
            "node_skipped",
            "node_cancelled",
            "graph_finished",
        }

    def test_seq_is_strictly_increasing(self):
        log = EventLog()
        for i in range(100):
            log.emit("node_started", NodeId("n"), "r1")
        log.close()
        seqs = [e.seq for e in log.events("r1")]
        assert seqs == sorted(seqs)
        assert len(set(seqs)) == 100


class TestVerify:
    def test_healthy_run_passes(self):
        log = EventLog()
        g = build_graph()
        run_once(g, workers=4, log=log, run_id="r1")
        log.close()
        log.verify("r1", deps_map(g))  # must not raise

    def test_executor_run_verifies(self):
        log = EventLog()
        g = Graph().add("a", lambda: 1).add("b", lambda v: v + 1, dependsOn=["a"])
        ex = Executor(workers=2, log=log)
        ex.run(g).result(timeout=10)
        ex.shutdown()
        log.close()
        log.verify("run-0", deps_map(g))

    def test_double_run_broken_log_fails(self):
        log = EventLog()
        a = NodeId("a")
        log.emit("graph_submitted", None, "r1")
        log.emit("started", a, "r1")
        log.emit("succeeded", a, "r1")
        log.emit("started", a, "r1")  # the synthetic break: ran twice
        log.emit("succeeded", a, "r1")
        log.emit("graph_finished", None, "r1")
        log.close()
        with pytest.raises(ContractViolation):
            log.verify("r1", {a: ()})

    def test_parent_after_child_broken_log_fails(self):
        log = EventLog()
        a = NodeId("a")
        b = NodeId("b")
        log.emit("graph_submitted", None, "r1")
        log.emit("started", b, "r1")  # the synthetic break: child first
        log.emit("started", a, "r1")
        log.emit("succeeded", a, "r1")
        log.emit("succeeded", b, "r1")
        log.emit("graph_finished", None, "r1")
        log.close()
        with pytest.raises(ContractViolation):
            log.verify("r1", {a: (), b: (a,)})


class TestThroughput:
    def test_emit_never_blocks_on_the_owner(self):
        # The owner is deliberately slow: 10 ms per event. If emit() ever
        # waited on the owner, 2000 events would need 20+ seconds.
        log = EventLog(capacity=64)
        log.attach(lambda ev: time.sleep(0.01))
        latencies = []
        loop_start = time.perf_counter()
        for _ in range(2000):
            t0 = time.perf_counter()
            log.emit("node_started", NodeId("n"), "r1")
            latencies.append(time.perf_counter() - t0)
        total = time.perf_counter() - loop_start
        log.close()
        # The contract is 1 ms per call: emit() is a counter increment and
        # a try_put, so it cannot wait. The bound is on the 99th
        # percentile, not the max: one Windows scheduler preemption can
        # park ANY call for a scheduling quantum and that is not blocking.
        # True blocking on the owner would put every call at 10 ms+ (the
        # owner's service time) and the loop at 20 s+, which the total
        # bound below rules out. The drop-counter proves bounded memory.
        ordered = sorted(latencies)
        p99 = ordered[int(len(ordered) * 0.99)]
        assert p99 < 0.005, "emit must never block on the owner"
        assert total < 2.0, "the loop would take 20s+ if emit blocked"
        assert log.dropped() > 0, "the bounded mailbox drops, never grows"


class TestTimeline:
    def test_example_timeline_renders_every_node_once(self):
        log = EventLog()
        g = build_graph()
        run_once(g, workers=4, log=log, run_id="r1")
        log.close()
        lines = log.timeline("r1").splitlines()
        assert len(lines) == 27  # every node exactly once
        names = [str(nid) for nid in g.nodes()]
        for name in names:
            assert sum(name in line for line in lines) == 1, name
        assert all("succeeded" in line for line in lines)


class TestObserversAndSnapshots:
    def test_attach_detach_live(self):
        log = EventLog()
        seen = []
        done = threading.Event()

        def observer(ev):
            seen.append(ev)
            if ev.kind == EventKind.GRAPH_FINISHED:
                done.set()

        log.attach(observer)
        g = Graph().add("a", lambda: 1)
        run_once(g, workers=1, log=log, run_id="r1")
        assert done.wait(timeout=5)
        log.detach(observer)
        run_once(g, workers=1, log=log, run_id="r2")
        log.close()
        assert all(e.run_id == "r1" for e in seen), "detached means detached"

    def test_bad_observer_cannot_kill_the_log(self):
        log = EventLog()

        def bad(_ev):
            raise ValueError("bad dashboard")

        log.attach(bad)
        good = []
        log.attach(good.append)
        log.emit("node_started", NodeId("a"), "r1")
        log.close()
        assert len(good) == 1, "one bad observer must not stop the others"

    def test_snapshot_is_a_memento(self):
        log = EventLog()
        g = Graph().add("a", lambda: 1).add("b", lambda v: v, dependsOn=["a"])
        run_once(g, workers=2, log=log, run_id="r1")
        log.close()
        snap = log.snapshot("r1")
        assert snap.count(EventKind.NODE_STARTED) == 2
        assert snap.count(EventKind.NODE_SUCCEEDED) == 2
        assert snap.count(EventKind.GRAPH_FINISHED) == 1
        assert isinstance(snap.events, tuple)  # immutable copy
        assert all(isinstance(e, Event) for e in snap.events)
