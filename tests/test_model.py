"""Unit tests for the domain model.

Every contract docstring in dagx.model is exercised here. The invariants are
checked callee-side (in constructors), so each test violates one through the
public surface and expects a ValueError (day-02: "who checks it").
"""

import pytest

from dagx.model import (
    ALLOWED_TRANSITIONS,
    NO_VALUE,
    TERMINAL_STATES,
    Node,
    NodeId,
    NodeState,
    Outcome,
    TaskResult,
    can_transition,
)


def _fn(*args):
    return sum(args)


class TestNodeId:
    def test_valid_name(self):
        assert NodeId("parse").name == "parse"

    def test_empty_name_rejected(self):
        with pytest.raises(ValueError):
            NodeId("")

    def test_blank_name_rejected(self):
        with pytest.raises(ValueError):
            NodeId("   ")

    def test_equality_and_hash(self):
        assert NodeId("a") == NodeId("a")
        assert hash(NodeId("a")) == hash(NodeId("a"))
        assert NodeId("a") != NodeId("b")


class TestNodeState:
    def test_terminal_states_absorbing(self):
        for state in TERMINAL_STATES:
            assert ALLOWED_TRANSITIONS[state] == frozenset()

    def test_normal_path(self):
        assert can_transition(NodeState.PENDING, NodeState.READY)
        assert can_transition(NodeState.READY, NodeState.RUNNING)
        assert can_transition(NodeState.RUNNING, NodeState.SUCCEEDED)

    def test_running_cannot_be_skipped(self):
        assert not can_transition(NodeState.RUNNING, NodeState.SKIPPED)

    def test_retry_edge_running_to_ready(self):
        assert can_transition(NodeState.RUNNING, NodeState.READY)

    def test_no_transition_out_of_terminal(self):
        assert not can_transition(NodeState.SUCCEEDED, NodeState.RUNNING)
        assert not can_transition(NodeState.FAILED, NodeState.PENDING)


class TestTaskResult:
    def test_output_result(self):
        r = TaskResult(node=NodeId("a"), outcome=Outcome.OUTPUT, output=42)
        assert r.output == 42

    def test_error_result(self):
        err = RuntimeError("boom")
        r = TaskResult(node=NodeId("a"), outcome=Outcome.ERROR, error=err)
        assert r.error is err

    def test_skipped_result(self):
        r = TaskResult(node=NodeId("a"), outcome=Outcome.SKIPPED)
        assert r.output is NO_VALUE and r.error is None

    def test_cancelled_result(self):
        r = TaskResult(node=NodeId("a"), outcome=Outcome.CANCELLED)
        assert r.output is NO_VALUE and r.error is None

    def test_no_value_is_a_null_object(self):
        assert not NO_VALUE
        assert repr(NO_VALUE) == "NO_VALUE"

    def test_error_without_exception_rejected(self):
        with pytest.raises(ValueError):
            TaskResult(node=NodeId("a"), outcome=Outcome.ERROR)

    def test_exception_only_with_error_outcome(self):
        with pytest.raises(ValueError):
            TaskResult(node=NodeId("a"), outcome=Outcome.OUTPUT, error=RuntimeError("x"))

    def test_skipped_carries_no_output(self):
        with pytest.raises(ValueError):
            TaskResult(node=NodeId("a"), outcome=Outcome.SKIPPED, output=1)


class TestNode:
    def test_stores_fields(self):
        node = Node(id=NodeId("b"), fn=_fn, deps=(NodeId("a"),), retry=2)
        assert node.deps == (NodeId("a"),)
        assert node.retry == 2

    def test_non_callable_rejected(self):
        with pytest.raises(ValueError):
            Node(id=NodeId("a"), fn="not a function")

    def test_negative_retry_rejected(self):
        with pytest.raises(ValueError):
            Node(id=NodeId("a"), fn=_fn, retry=-1)

    def test_duplicate_deps_rejected(self):
        with pytest.raises(ValueError):
            Node(id=NodeId("c"), fn=_fn, deps=(NodeId("a"), NodeId("a")))

    def test_self_dependency_rejected(self):
        with pytest.raises(ValueError):
            Node(id=NodeId("a"), fn=_fn, deps=(NodeId("a"),))

    def test_deps_coerced_to_tuple(self):
        node = Node(id=NodeId("b"), fn=_fn, deps=[NodeId("a")])
        assert isinstance(node.deps, tuple)
