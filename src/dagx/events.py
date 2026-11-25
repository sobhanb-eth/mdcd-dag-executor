"""The event log: one append-only record that proves the concurrency claims
and feeds the product (timeline, stats).

Shape (day-05 actors): one owner thread owns the log state, engine threads
only send into a bounded mailbox and never touch the list. No lock around
I/O anywhere (day-09). The mailbox is a BoundedBlockingQueue: when it is full
the event is dropped and counted, because bounded memory beats unbounded
queues (day-04 "why bounded?").

The two invariants the log exists to prove (projects.md "How we check it"):
every node started after all its parents finished, and each node ran once.
`verify()` checks them by replaying the run's events through the contract
checkers.

Contracts in day-02 form on the public methods. Module invariant: sequence
numbers are strictly increasing per run and assigned at send time, so the
order reflects the real interleaving.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from dagx.contracts import TraceEvent, check_trace
from dagx.model import NodeId
from dagx.primitives.queue import BoundedBlockingQueue, QueueClosed


class EventKind:
    """The event vocabulary (one class of constants, not a bare enum, so
    the engine can send the short trace names too).

    Engine trace kinds map onto these: "retried" is a node_scheduled (the
    unit was scheduled again), "started" and friends map one to one.
    """

    GRAPH_SUBMITTED = "graph_submitted"
    NODE_SCHEDULED = "node_scheduled"
    NODE_STARTED = "node_started"
    NODE_SUCCEEDED = "node_succeeded"
    NODE_FAILED = "node_failed"
    NODE_SKIPPED = "node_skipped"
    NODE_CANCELLED = "node_cancelled"
    GRAPH_FINISHED = "graph_finished"

    ALL = (
        GRAPH_SUBMITTED,
        NODE_SCHEDULED,
        NODE_STARTED,
        NODE_SUCCEEDED,
        NODE_FAILED,
        NODE_SKIPPED,
        NODE_CANCELLED,
        GRAPH_FINISHED,
    )


_TRACE_TO_EVENT = {
    "retried": EventKind.NODE_SCHEDULED,
    "started": EventKind.NODE_STARTED,
    "succeeded": EventKind.NODE_SUCCEEDED,
    "failed": EventKind.NODE_FAILED,
    "skipped": EventKind.NODE_SKIPPED,
    "cancelled": EventKind.NODE_CANCELLED,
}

#: What verify() feeds to the contract checkers.
_EVENT_TO_TRACE = {
    EventKind.NODE_STARTED: "started",
    EventKind.NODE_SUCCEEDED: "succeeded",
    EventKind.NODE_FAILED: "failed",
    EventKind.NODE_SKIPPED: "skipped",
    EventKind.NODE_CANCELLED: "cancelled",
}


@dataclass(frozen=True)
class Event:
    """One log entry.

    Precondition (caller): built by EventLog.emit only.
    Postcondition (callee): seq is unique per run and strictly increasing
    with send order; at is a wall-clock timestamp for humans, seq is the
    order for machines.
    Checked by: callee (the emitter assigns seq).
    """

    kind: str
    node: Optional[NodeId]
    seq: int
    at: float
    run_id: str
    note: str = ""
    worker: str = ""
    attempt: int = 0
    error: str = ""


@dataclass(frozen=True)
class RunSnapshot:
    """Memento: an immutable copy of one run's events plus plain counts,
    safe to hand to a dashboard without exposing the live log."""

    run_id: str
    events: Tuple[Event, ...]
    counts: Mapping[str, int]

    def count(self, kind: str) -> int:
        return self.counts.get(kind, 0)


class EventLog:
    """Single-owner event log (the day-05 logger-as-actor).

    Precondition (caller): any thread may emit() and attach(); close() is
    called once, by whoever owns the log's lifetime.
    Postcondition (callee): every accepted event reaches the log exactly
    once, in seq order; emit() never blocks on the owner (try_put only).
    Invariant: the owner thread is the only writer and the only dispatcher;
    the sequence counter and the event list share one tiny state lock so
    readers see a consistent snapshot. No lock is ever held around I/O.
    Checked by: callee and the tests.
    """

    def __init__(self, capacity: int = 4096) -> None:
        self._mailbox: BoundedBlockingQueue = BoundedBlockingQueue(capacity)
        self._events: List[Event] = []  # owner thread only
        self._subscribers: List[Callable[[Event], None]] = []
        self._sub_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._next_seq = 0
        self._dropped = 0
        self._closed = False
        self._owner = threading.Thread(target=self._run_owner, name="dagx-log-owner")
        self._owner.start()

    # -- sending (any thread) ---------------------------------------------

    def emit(
        self,
        kind: str,
        node: Optional[NodeId] = None,
        run_id: str = "",
        note: str = "",
        worker: str = "",
        attempt: int = 0,
        error: str = "",
    ) -> None:
        """Send one event into the mailbox. Never blocks.

        Precondition (caller): kind is an EventKind or a trace name.
        Postcondition (callee): the event is queued for the owner, or
        dropped and counted when the mailbox is full (bounded memory).
        Checked by: callee.
        """
        mapped = _TRACE_TO_EVENT.get(kind, kind)
        with self._state_lock:
            if self._closed:
                return
            seq = self._next_seq
            self._next_seq += 1
        event = Event(
            kind=mapped,
            node=node,
            seq=seq,
            at=time.time(),
            run_id=run_id,
            note=note,
            worker=worker,
            attempt=attempt,
            error=error,
        )
        if not self._mailbox.try_put(event):
            with self._state_lock:
                self._dropped += 1

    def dropped(self) -> int:
        """How many events were dropped by the bounded mailbox."""
        with self._state_lock:
            return self._dropped

    def close(self) -> None:
        """Wake the owner, drain what is queued, join it (day-09: wake
        everyone, join everyone). Idempotent."""
        with self._state_lock:
            self._closed = True
        self._mailbox.close()
        self._owner.join(timeout=10.0)

    # -- subscribing (any thread) -----------------------------------------

    def attach(self, observer: Callable[[Event], None]) -> None:
        """Observe events live (design-patterns/observer). Observers run on
        the owner thread: keep them quick and never raise (an exception is
        swallowed so one bad dashboard cannot kill the log)."""
        with self._sub_lock:
            self._subscribers.append(observer)

    def detach(self, observer: Callable[[Event], None]) -> None:
        with self._sub_lock:
            if observer in self._subscribers:
                self._subscribers.remove(observer)

    # -- reading ----------------------------------------------------------

    def events(self, run_id: Optional[str] = None) -> Tuple[Event, ...]:
        """Postcondition: the events in seq order, optionally for one run.
        Read-only copy (memento shape), safe to keep."""
        with self._state_lock:
            events = sorted(self._events, key=lambda e: e.seq)
        if run_id is not None:
            events = [e for e in events if e.run_id == run_id]
        return tuple(events)

    def snapshot(self, run_id: str) -> RunSnapshot:
        """Memento for "what happened" queries: one run's events plus
        counts per kind."""
        events = self.events(run_id)
        counts: Dict[str, int] = {}
        for e in events:
            counts[e.kind] = counts.get(e.kind, 0) + 1
        return RunSnapshot(run_id=run_id, events=events, counts=counts)

    def verify(self, run_id: str, deps: Mapping[NodeId, Sequence[NodeId]]) -> None:
        """Check the two invariants for one run (projects.md: every node
        started after all its parents finished, and ran once).

        Precondition (caller): deps maps every node to its dependency ids.
        Postcondition (callee): returns None on a healthy log; raises
        ContractViolation naming the broken invariant otherwise.
        Checked by: callee (the contract checkers, replayed over the run).
        """
        trace = [
            TraceEvent(kind=_EVENT_TO_TRACE[e.kind], node=e.node, at=e.seq)
            for e in self.events(run_id)
            if e.node is not None and e.kind in _EVENT_TO_TRACE
        ]
        check_trace(trace, deps)

    def timeline(self, run_id: str) -> str:
        """Render "who ran what, when": one line per node, in start order.

        Precondition (caller): the run is finished (otherwise the line for
        a running node has no end time yet).
        Postcondition (callee): every node of the run appears exactly once.
        Checked by: callee.
        """
        events = [e for e in self.events(run_id) if e.node is not None]
        first: Dict[NodeId, Event] = {}
        last: Dict[NodeId, Event] = {}
        outcome: Dict[NodeId, str] = {}
        for e in events:
            first.setdefault(e.node, e)
            last[e.node] = e
            if e.kind != EventKind.NODE_SCHEDULED:
                outcome[e.node] = e.kind.replace("node_", "")
        lines = []
        base = min((e.at for e in events), default=0.0)
        for node_id in sorted(first, key=lambda n: first[n].seq):
            start = first[node_id]
            end = last[node_id]
            lines.append(
                f"{start.at - base:8.3f}s .. {end.at - base:8.3f}s  "
                f"{str(node_id):<12}  {outcome.get(node_id, 'scheduled')}"
            )
        return "\n".join(lines)

    # -- the owner thread -------------------------------------------------

    def _run_owner(self) -> None:
        """Owner loop: take, record, notify. The only writer of the log."""
        while True:
            try:
                event = self._mailbox.take()
            except QueueClosed:
                return
            with self._state_lock:
                self._events.append(event)
            with self._sub_lock:
                subscribers = list(self._subscribers)
            for observer in subscribers:
                try:
                    observer(event)
                except Exception:  # noqa: BLE001 - one bad observer cannot kill the log
                    pass
