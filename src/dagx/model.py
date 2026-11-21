"""Core types: NodeId, NodeState, TaskResult, Node.

Contract vocabulary follows the day-02 slide:

- Precondition: what the caller must guarantee before calling.
- Postcondition: what the function guarantees after it returns.
- Invariant: what always holds, whatever the calls.
- Checked by: caller or callee, named per docstring.

No raw strings as identifiers and no magic numbers (refactoring.guru:
smells/primitive-obsession, replace-data-value-with-object).
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Tuple

# ---------------------------------------------------------------------------
# NodeId


@dataclass(frozen=True)
class NodeId:
    """Identifies one node of a graph by name (value object).

    Precondition (caller): none beyond passing a string.
    Postcondition (callee): .name is a non-empty, stripped string.
    Invariant: immutable and hashable; equal names mean equal ids.
    Checked by: callee (constructor raises ValueError).
    """

    name: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("node name must be a non-empty string")

    def __str__(self) -> str:
        return self.name


# ---------------------------------------------------------------------------
# NodeState


class NodeState(enum.Enum):
    """Lifecycle state of one node during a run.

    Precondition (caller): transitions go through executor code only.
    Postcondition (callee): a node ends in exactly one terminal state.
    Invariant: TERMINAL_STATES are absorbing; no transition leaves them.
    Checked by: callee (executor) and contracts.py.
    """

    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"


TERMINAL_STATES: frozenset = frozenset(
    {NodeState.SUCCEEDED, NodeState.FAILED, NodeState.SKIPPED, NodeState.CANCELLED}
)

#: Allowed lifecycle edges (day-02: clear error semantics; a bad transition
#: is an error, not a silent no-op). RUNNING -> SKIPPED is disallowed: once a
#: node runs, it finishes as SUCCEEDED or FAILED. RUNNING -> READY is the
#: retry edge (day-06: retries): the node re-enters the queue for its next
#: attempt.
ALLOWED_TRANSITIONS: Mapping[NodeState, frozenset] = {
    NodeState.PENDING: frozenset({NodeState.READY, NodeState.SKIPPED, NodeState.CANCELLED}),
    NodeState.READY: frozenset({NodeState.RUNNING, NodeState.SKIPPED, NodeState.CANCELLED}),
    NodeState.RUNNING: frozenset({NodeState.SUCCEEDED, NodeState.FAILED, NodeState.READY}),
    NodeState.SUCCEEDED: frozenset(),
    NodeState.FAILED: frozenset(),
    NodeState.SKIPPED: frozenset(),
    NodeState.CANCELLED: frozenset(),
}


def can_transition(old: NodeState, new: NodeState) -> bool:
    """True if the lifecycle allows old -> new.

    Precondition (caller): old and new are NodeState values.
    Postcondition (callee): returns a bool, never raises.
    Checked by: callee.
    """
    return new in ALLOWED_TRANSITIONS[old]


# ---------------------------------------------------------------------------
# TaskResult


class Outcome(enum.Enum):
    """What happened to one node: its output, its error, a skip or a
    cancel."""

    OUTPUT = "output"
    ERROR = "error"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"


class _NoValue:
    """Null Object for "there is no output" (refactoring.guru:
    introduce-null-object). Skipped and cancelled nodes carry this instead
    of None, so a user function never sees a bare None that pretends to be
    data.

    Invariant: falsy, single repr, one instance (NO_VALUE).
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "NO_VALUE"

    def __bool__(self) -> bool:
        return False


NO_VALUE = _NoValue()


class _Released:
    """Sentinel for an intermediate output released under FR-7 once all
    downstream consumers finished (refactoring.guru: introduce-null-object).

    Invariant: falsy, single repr, one instance (RELEASED).
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "RELEASED"

    def __bool__(self) -> bool:
        return False


RELEASED = _Released()


def make_preview(value: Any, max_len: int = 200) -> str:
    """Build a bounded string preview without copying large payloads.

    Precondition (caller): max_len >= 16.
    Postcondition (callee): returns a string of length <= max_len. Large
    byte buffers, long strings, and big collections are summarized by size
    so calling this never allocates a multi-megabyte repr.
    Checked by: callee.
    """
    if value is NO_VALUE or value is RELEASED:
        return repr(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<{type(value).__name__} {len(value)} bytes>"
    if isinstance(value, str):
        if len(value) <= max_len:
            return value
        return value[: max_len - 3] + "..."
    if isinstance(value, list) and len(value) > 20:
        return f"<list len={len(value)}>"
    if isinstance(value, dict) and len(value) > 20:
        return f"<dict len={len(value)}>"
    text = repr(value)
    if len(text) <= max_len:
        return text
    return text[: max_len - 3] + "..."


#: Terminal state per outcome (day-02: one typed outcome per node, no
#: silent half-states).
OUTCOME_TO_STATE: Mapping = {
    Outcome.OUTPUT: NodeState.SUCCEEDED,
    Outcome.ERROR: NodeState.FAILED,
    Outcome.SKIPPED: NodeState.SKIPPED,
    Outcome.CANCELLED: NodeState.CANCELLED,
}


@dataclass(frozen=True)
class TaskResult:
    """The single outcome of one node run.

    Precondition (caller): exactly one of the four outcomes is meant.
    Postcondition (callee): the fields are consistent with .outcome (see
    invariant).
    Invariant: outcome=ERROR iff error is not None; SKIPPED and CANCELLED
    carry NO_VALUE as output (the Null Object, coerced here) and no error;
    outcome=OUTPUT means error is None. When released is True, output is
    RELEASED and preview carries a bounded summary for inspection.
    Checked by: callee (__post_init__ raises ValueError).
    """

    node: NodeId
    outcome: Outcome
    output: Any = None
    error: BaseException | None = None
    released: bool = False
    preview: str = ""

    def __post_init__(self) -> None:
        if self.outcome is Outcome.ERROR and self.error is None:
            raise ValueError("outcome=ERROR requires an error")
        if self.outcome is not Outcome.ERROR and self.error is not None:
            raise ValueError("an error is only allowed with outcome=ERROR")
        if self.outcome in (Outcome.SKIPPED, Outcome.CANCELLED):
            if self.output is not None and self.output is not NO_VALUE:
                raise ValueError(f"outcome={self.outcome.name} carries no output")
            object.__setattr__(self, "output", NO_VALUE)  # never None


# ---------------------------------------------------------------------------
# Node


@dataclass
class Node:
    """One unit of work: a function plus the ids of the nodes it depends on.

    Precondition (caller): fn takes one argument per dependency, in dep
    order (the dependencies' outputs).
    Postcondition (callee): .id, .fn and .deps are stored; .deps is a tuple
    with no duplicates.
    Invariant: retry >= 0; fn is callable; no self-dependency.
    Checked by: callee (__post_init__ raises ValueError).
    """

    id: NodeId
    fn: Callable[..., Any]
    deps: Tuple[NodeId, ...] = ()
    retry: int = 0
    policy: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not callable(self.fn):
            raise ValueError("node fn must be callable")
        if self.retry < 0:
            raise ValueError("retry must be >= 0")
        self.deps = tuple(self.deps)
        if len(set(self.deps)) != len(self.deps):
            raise ValueError("duplicate dependency")
        if self.id in self.deps:
            raise ValueError("a node cannot depend on itself")
