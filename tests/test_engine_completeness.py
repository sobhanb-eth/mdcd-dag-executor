"""Tests for FR-7 memory release, Strategy, Proxy, Event telemetry,
and interactive demo node kinds."""

from __future__ import annotations

import gc
import threading
import time
import weakref

import pytest

from dagx.events import EventKind, EventLog
from dagx.executor import Executor
from dagx.graph import Graph
from dagx.model import RELEASED, NodeId, Outcome, make_preview
from dagx.product import builtin_kinds, loader, yamlmini  # noqa: F401
from dagx.proxy import CachingNodeProxy
from dagx.scheduler import NodeFailed, run_once
from dagx.strategy import (
    FifoStrategy,
    LongestPathStrategy,
    compute_critical_path,
    compute_remaining_heights,
    make_strategy,
)


class _TrackedPayload:
    """Custom object supporting weakref so tests can prove exact GC release."""

    def __init__(self, tag: int) -> None:
        self.tag = tag
        self.blob = bytearray(4096)

    def __repr__(self) -> str:
        return f"Payload({self.tag})"


def test_fr7_chain_releases_intermediate_outputs_and_keeps_leaf() -> None:
    refs = []
    g = Graph()
    g.add("n0", lambda: _track(refs, 0))
    for i in range(1, 20):
        prev = f"n{i - 1}"
        g.add(f"n{i}", lambda p, idx=i: _track(refs, idx, p.tag), dependsOn=[prev])

    result = run_once(g, workers=2)
    gc.collect()

    assert result.released_outputs == 19
    assert result.results[NodeId("n0")].released is True
    assert result.results[NodeId("n0")].output is RELEASED
    assert result.results[NodeId("n18")].released is True
    assert result.results[NodeId("n19")].released is False
    assert isinstance(result.output("n19"), _TrackedPayload)
    assert result.output("n19").tag == 19
    # Every intermediate object was garbage-collected; only the leaf stays live.
    alive = [i for i, ref in enumerate(refs) if ref() is not None]
    assert alive == [19]
    assert len(result.previews) == 20
    assert "Payload(0)" in result.previews[NodeId("n0")]


def _track(refs: list, idx: int, prev_tag: int = -1) -> _TrackedPayload:
    del prev_tag
    obj = _TrackedPayload(idx)
    refs.append(weakref.ref(obj))
    return obj


def test_fr7_keeps_parent_live_across_retries_then_releases() -> None:
    refs = []
    attempts = {"n": 0}

    def flaky_child(parent: _TrackedPayload) -> int:
        attempts["n"] += 1
        assert parent is not RELEASED
        assert parent.tag == 42
        if attempts["n"] < 3:
            raise RuntimeError("try again")
        return parent.tag + 1

    g = Graph()
    g.add("root", lambda: _track(refs, 42))
    g.add("child", flaky_child, dependsOn=["root"], retry=2)

    result = run_once(g, workers=2)
    gc.collect()

    assert result.output("child") == 43
    assert attempts["n"] == 3
    assert result.released_outputs == 1
    assert refs[0]() is None


def test_fr7_releases_parent_when_downstream_skipped_or_cancelled() -> None:
    refs = []
    g = Graph()
    g.add("ok_parent", lambda: _track(refs, 1))
    g.add("bad_parent", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    g.add("join", lambda a, b: (a, b), dependsOn=["ok_parent", "bad_parent"])

    with pytest.raises(NodeFailed) as exc_info:
        run_once(g, workers=2)
    gc.collect()

    report = exc_info.value.result
    assert report is not None
    assert report.results[NodeId("join")].outcome is Outcome.SKIPPED
    assert report.results[NodeId("ok_parent")].released is True
    assert refs[0]() is None


def test_make_preview_bounds_large_payloads() -> None:
    huge_bytes = bytearray(2_000_000)
    assert make_preview(huge_bytes) == "<bytearray 2000000 bytes>"
    long_str = "x" * 500
    preview = make_preview(long_str, max_len=50)
    assert len(preview) == 50
    assert preview.endswith("...")


def test_longest_path_strategy_prioritizes_critical_chain() -> None:
    # Build two independent branches: short_leaf (height 1) added first,
    # long_0 -> long_1 -> long_2 -> long_3 (height 4) added second.
    order = []
    g = Graph()
    g.add("short_a", lambda: order.append("short_a"))
    g.add("short_b", lambda: order.append("short_b"))
    g.add("long_0", lambda: order.append("long_0"))
    g.add("long_1", lambda _: order.append("long_1"), dependsOn=["long_0"])
    g.add("long_2", lambda _: order.append("long_2"), dependsOn=["long_1"])
    g.add("long_3", lambda _: order.append("long_3"), dependsOn=["long_2"])

    heights = compute_remaining_heights(g)
    assert heights[NodeId("long_0")] == 4
    assert heights[NodeId("short_a")] == 1
    assert [str(n) for n in compute_critical_path(g)] == [
        "long_0",
        "long_1",
        "long_2",
        "long_3",
    ]

    # Use a paused gate on the single worker so all roots sit in the queue
    # before priority selection runs.
    gate = threading.Event()
    entered = threading.Event()
    blocker = Graph()
    blocker.add("gate", lambda: (entered.set(), gate.wait(5.0)))

    ex = Executor(workers=1, strategy=LongestPathStrategy())
    try:
        assert ex.strategy_name == "longest_path"
        f_block = ex.run(blocker)
        assert entered.wait(2.0)
        f_main = ex.run(g)
        gate.set()
        f_block.result(timeout=5.0)
        f_main.result(timeout=5.0)
    finally:
        ex.shutdown()

    # long_0..long_2 (heights 4, 3, 2) must run before height-1 short leaves.
    assert order.index("long_0") < order.index("short_a")
    assert order.index("long_1") < order.index("short_a")
    assert order.index("long_2") < order.index("short_a")
    assert isinstance(make_strategy("fifo"), FifoStrategy)
    assert isinstance(make_strategy("longest_path"), LongestPathStrategy)


def test_caching_node_proxy_memoizes_evicts_and_is_thread_safe() -> None:
    calls = {"n": 0}
    lock = threading.Lock()

    def slow_double(x: int) -> int:
        time.sleep(0.01)
        with lock:
            calls["n"] += 1
        return x * 2

    proxy = CachingNodeProxy(slow_double, node_name="double", max_entries=2)
    assert proxy(5) == 10
    assert proxy(5) == 10
    assert calls["n"] == 1
    assert proxy.stats().hits == 1
    assert proxy.stats().misses == 1

    # Eviction beyond max_entries=2
    assert proxy(6) == 12
    assert proxy(7) == 14
    assert proxy.stats().evictions == 1
    assert proxy.stats().entries == 2

    # Concurrent safety across 8 threads hitting cached values
    results = []
    threads = [
        threading.Thread(target=lambda: results.append(proxy(7)))
        for _ in range(8)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)
    assert results == [14] * 8
    assert proxy.stats().hits >= 9


def test_event_log_captures_worker_attempt_and_error() -> None:
    attempts = {"n": 0}

    def flaky_then_ok() -> str:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise ValueError("first try failed")
        return "ok"

    g = Graph()
    g.add("flaky", flaky_then_ok, retry=1)
    g.add("bad", lambda _: (_ for _ in ()).throw(RuntimeError("permanent")), dependsOn=["flaky"])

    log = EventLog()
    with pytest.raises(NodeFailed):
        run_once(g, workers=2, log=log, run_id="telemetry-run")
    log.close()

    events = log.events("telemetry-run")
    started = [
        e for e in events if e.kind == EventKind.NODE_STARTED and e.node == NodeId("flaky")
    ]
    retried = [
        e for e in events if e.kind == EventKind.NODE_SCHEDULED and e.node == NodeId("flaky")
    ]
    failed = [
        e for e in events if e.kind == EventKind.NODE_FAILED and e.node == NodeId("bad")
    ]

    assert started and started[0].worker.startswith("dagx-worker-")
    assert started[0].attempt == 1
    assert retried and "first try failed" in retried[0].error
    assert failed and "RuntimeError: permanent" in failed[0].error
    assert failed[0].worker.startswith("dagx-worker-")


def test_builtin_demo_kinds_run_success_retry_and_failure_isolation() -> None:
    yaml_text = """
name: demo-kinds
nodes:
  - name: a
    kind: work
    params:
      duration_ms: 10
      label: alpha
  - name: b
    kind: flaky
    depends_on: [a]
    retry: 2
    params:
      duration_ms: 10
      fail_times: 2
  - name: c
    kind: transform
    depends_on: [b]
    params:
      duration_ms: 5
      op: upper
  - name: out
    kind: combine
    depends_on: [a, c]
    params:
      duration_ms: 5
      label: final
"""
    graph, name = loader.build_graph(yamlmini.loads(yaml_text))
    assert name == "demo-kinds"
    result = run_once(graph, workers=2)
    assert "RECOVERED ON ATTEMPT 3" in result.output("out")
    assert "fail" in builtin_kinds.describe_kinds()

    fail_yaml = """
name: demo-fail
nodes:
  - name: good
    kind: work
    params:
      duration_ms: 10
      label: independent
  - name: boom
    kind: fail
    params:
      duration_ms: 10
      message: expected failure
  - name: blocked
    kind: work
    depends_on: [boom]
    params:
      duration_ms: 10
"""
    fg, _ = loader.build_graph(yamlmini.loads(fail_yaml))
    with pytest.raises(NodeFailed) as exc_info:
        run_once(fg, workers=2)
    report = exc_info.value.result
    assert report is not None
    assert report.results[NodeId("good")].outcome is Outcome.OUTPUT
    assert report.results[NodeId("boom")].outcome is Outcome.ERROR
    assert report.results[NodeId("blocked")].outcome is Outcome.SKIPPED
