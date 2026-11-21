"""The never-happen list as code (day-02 slide).

Slide: "What must never happen? Your team project will start from exactly
this list." Each line of the list is an invariant over a run trace, with a
check function here. The trace is deliberately dumb: a list of TraceEvent,
so tests can build violating doubles cheaply and the event log
can feed the same functions later.

Invariant (module): a check raises ContractViolation exactly when the
trace violates its line, and never raises otherwise.
Checked by: callee (each function) over caller-supplied traces.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, List, Mapping, Sequence

from dagx.model import NodeId


class ContractViolation(AssertionError):
    """Raised when a never-happen line is violated by a run trace."""


#: The five lines of the day-02 list, verbatim in meaning.
NEVER_HAPPEN: Mapping[str, str] = {
    "double_run": "a node runs twice",
    "early_start": "a node runs before its parents finished",
    "downstream_after_failure": "a failed node's downstream runs",
    "start_after_cancel": "cancel starts a node",
    "leaked_threads": "shutdown leaves a thread or node hanging",
}


@dataclass(frozen=True)
class TraceEvent:
    """One step of a run: kind ("started", "succeeded", "failed", "skipped",
    "cancelled") for one node, at a monotonically increasing index."""

    kind: str
    node: NodeId
    at: int


def _starts(trace: Sequence[TraceEvent]) -> Dict[NodeId, List[int]]:
    out: Dict[NodeId, List[int]] = {}
    for ev in trace:
        if ev.kind == "started":
            out.setdefault(ev.node, []).append(ev.at)
    return out


def check_no_double_run(
    trace: Sequence[TraceEvent], deps: Mapping[NodeId, Sequence[NodeId]] | None = None
) -> None:
    """Never-happen line 1: a node runs twice.

    Precondition (caller): trace ordered by .at.
    Postcondition (callee): raises ContractViolation on two "started"
    events for one node; returns None otherwise. deps is unused here; it
    exists so every trace check shares one signature.
    Checked by: callee.
    """
    for node, ats in _starts(trace).items():
        if len(ats) > 1:
            raise ContractViolation(
                f"{NEVER_HAPPEN['double_run']}: {node} started {len(ats)} times"
            )


def check_start_after_parents(
    trace: Sequence[TraceEvent], deps: Mapping[NodeId, Sequence[NodeId]]
) -> None:
    """Never-happen line 2: a node runs before its parents finished.

    Precondition (caller): deps maps every node to its dependency ids.
    Postcondition (callee): every "started" event has a "succeeded" event
    for each dependency at an earlier .at; raises otherwise.
    Checked by: callee.
    """
    succeeded_at: Dict[NodeId, int] = {}
    for ev in sorted(trace, key=lambda e: e.at):
        if ev.kind == "started":
            for parent in deps.get(ev.node, ()):
                done = succeeded_at.get(parent)
                if done is None or done >= ev.at:
                    raise ContractViolation(
                        f"{NEVER_HAPPEN['early_start']}: {ev.node} at {ev.at}, "
                        f"parent {parent} not succeeded before it"
                    )
        elif ev.kind == "succeeded":
            succeeded_at[ev.node] = ev.at


def check_no_downstream_after_failure(
    trace: Sequence[TraceEvent], deps: Mapping[NodeId, Sequence[NodeId]]
) -> None:
    """Never-happen line 3: a failed node's downstream runs.

    Precondition (caller): deps maps every node to its dependency ids.
    Postcondition (callee): no "started" event exists for any transitive
    consumer of a failed node at any time; raises otherwise.
    Checked by: callee.
    """
    children: Dict[NodeId, List[NodeId]] = {}
    for node, parents in deps.items():
        for parent in parents:
            children.setdefault(parent, []).append(node)

    def descendants(root: NodeId) -> Iterable[NodeId]:
        seen, stack = set(), [root]
        while stack:
            cur = stack.pop()
            for child in children.get(cur, ()):
                if child not in seen:
                    seen.add(child)
                    yield child
                    stack.append(child)

    failed = [ev.node for ev in trace if ev.kind in ("failed", "skipped")]
    started = set(_starts(trace))
    for root in failed:
        for node in descendants(root):
            if node in started:
                raise ContractViolation(
                    f"{NEVER_HAPPEN['downstream_after_failure']}: {node} started "
                    f"downstream of failed {root}"
                )


def check_no_start_after_cancel(
    trace: Sequence[TraceEvent], deps: Mapping[NodeId, Sequence[NodeId]]
) -> None:
    """Never-happen line 4: cancel starts a node.

    Precondition (caller): trace contains at most one "cancelled" event per
    node and represents one run of one graph (deps keys cover all nodes).
    Postcondition (callee): after the run is cancelled, no node starts that
    had not started before; raises otherwise.
    Checked by: callee.
    """
    del deps  # the check is per-run; kept for a uniform signature
    cancel_at: int | None = None
    for ev in trace:
        if ev.kind == "cancelled":
            cancel_at = ev.at if cancel_at is None else min(cancel_at, ev.at)
    if cancel_at is None:
        return
    started = _starts(trace)
    for node, ats in started.items():
        if all(at > cancel_at for at in ats):
            raise ContractViolation(
                f"{NEVER_HAPPEN['start_after_cancel']}: {node} started at {ats[0]} "
                f"after cancel at {cancel_at}"
            )


def check_no_leaked_threads(before: Sequence[int], after: Sequence[int]) -> None:
    """Never-happen line 5: shutdown leaves a thread hanging.

    Precondition (caller): "before" and "after" are thread ident sets taken
    before the run and after shutdown joins.
    Postcondition (callee): raises if any thread survived the shutdown;
    returns None otherwise.
    Checked by: callee.
    """
    leaked = set(after) - set(before)
    if leaked:
        raise ContractViolation(f"{NEVER_HAPPEN['leaked_threads']}: {sorted(leaked)}")


#: All five checks, in list order, for one-call validation in later issues.
TRACE_CHECKS = (
    check_no_double_run,
    check_start_after_parents,
    check_no_downstream_after_failure,
    check_no_start_after_cancel,
)


def check_trace(
    trace: Sequence[TraceEvent], deps: Mapping[NodeId, Sequence[NodeId]]
) -> None:
    """Run every trace invariant over one trace.

    Precondition (caller): trace and deps as above.
    Postcondition (callee): raises ContractViolation on the first violation.
    Checked by: callee.
    """
    for check in TRACE_CHECKS:
        check(trace, deps)
