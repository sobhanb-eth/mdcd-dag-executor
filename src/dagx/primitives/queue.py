"""Bounded blocking queue: the day-04 recipe, lock + conditions only.

Built from ``threading.Lock`` and ``threading.Condition`` and nothing else.
No ``queue.Queue`` (course rule: only what the course teaches). The course
recipe, kept exact:

- The condition variable sleeps until the state changes, then the state is
  checked again in a loop (never ``if``, never a spin).
- The bounded queue gives backpressure plus ``close()`` for a clean
  shutdown. Producers wait on ``not_full``, consumers wait on ``not_empty``,
  both under one lock (day-09: "shared data then which lock protects it").

Contracts in day-02 form are on each method. Module invariant:
``0 <= size <= capacity`` at every observable moment.
"""

from __future__ import annotations

import heapq
import threading
from collections import deque
from typing import Deque, Generic, List, Tuple, TypeVar

T = TypeVar("T")


class QueueClosed(RuntimeError):
    """End-of-stream signal.

    Producers see it when they try to put on a closed queue. Consumers see
    it only when the queue is closed and drained (drain-then-stop).
    """


class BoundedBlockingQueue(Generic[T]):
    """Bounded FIFO queue with blocking put/take and a closing rule.

    Precondition (caller): capacity >= 1 on construction; any thread may
    call any method.
    Postcondition (callee): see the per-method contracts.
    Invariant: 0 <= size <= capacity, and after close() no new item ever
    enters.
    Checked by: callee (every method holds the lock; _append asserts the
    invariant).
    """

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self._capacity = capacity
        self._items: Deque[T] = deque()
        self._lock = threading.Lock()
        self._not_full = threading.Condition(self._lock)
        self._not_empty = threading.Condition(self._lock)
        self._closed = False

    @property
    def capacity(self) -> int:
        """Postcondition: the capacity given at construction."""
        return self._capacity

    def put(self, item: T) -> None:
        """Enqueue, blocking while the queue is full (backpressure).

        Precondition (caller): none. Fullness is handled by waiting, so the
        caller never has to check size first (the check-then-act trap from
        day-03 is inside the lock, where it belongs).
        Postcondition (callee): item is the last element and size grew by
        one; or QueueClosed is raised if the queue closed before space
        appeared.
        Invariant: 0 < size <= capacity on return.
        Checked by: callee (waits on not_full while holding the lock).
        """
        with self._lock:
            while len(self._items) >= self._capacity and not self._closed:
                self._not_full.wait()
            if self._closed:
                raise QueueClosed("put on a closed queue")
            self._append(item)

    def try_put(self, item: T) -> bool:
        """Non-blocking put.

        Precondition (caller): none.
        Postcondition (callee): True iff the item was enqueued; False when
        the queue is full or closed. Never blocks.
        Checked by: callee.
        """
        with self._lock:
            if self._closed or len(self._items) >= self._capacity:
                return False
            self._append(item)
            return True

    def take(self) -> T:
        """Dequeue, blocking while the queue is empty. Drains before it
        stops: after close() the remaining items still come out.

        Precondition (caller): none.
        Postcondition (callee): returns the oldest item and size shrank by
        one; raises QueueClosed only when the queue is closed AND empty
        (that is the "no more values" signal).
        Invariant: 0 <= size < capacity on return.
        Checked by: callee (waits on not_empty while holding the lock).
        """
        with self._lock:
            while not self._items and not self._closed:
                self._not_empty.wait()
            if not self._items:
                raise QueueClosed("take on a closed and drained queue")
            item = self._items.popleft()
            self._not_full.notify()
            return item

    def close(self) -> None:
        """Close the queue and wake every waiter (day-09: "shutdown: wake
        everyone, join everyone").

        Precondition (caller): none.
        Postcondition (callee): put and try_put reject from now on; take
        drains what is left, then signals QueueClosed. Idempotent.
        Checked by: callee.
        """
        with self._lock:
            self._closed = True
            self._not_full.notify_all()
            self._not_empty.notify_all()

    def qsize(self) -> int:
        """Postcondition: the number of items currently queued. A snapshot,
        accurate only while no other thread runs (day-02: says what it
        guarantees, and what it does not)."""
        with self._lock:
            return len(self._items)

    def _append(self, item: T) -> None:
        """Append under the lock and wake one consumer.

        Precondition (caller): not closed and size < capacity (the public
        methods guarantee this right before calling, under the same lock).
        Postcondition (callee): item is last; one not_empty waiter is
        signalled.
        Invariant: 0 < size <= capacity afterwards.
        Checked by: callee (assert).
        """
        assert len(self._items) < self._capacity, "invariant: size < capacity"
        self._items.append(item)
        assert len(self._items) <= self._capacity, "invariant: size <= capacity"
        self._not_empty.notify()


class PriorityBlockingQueue(Generic[T]):
    """Bounded priority queue using the exact same lock + condition recipe.

    Used by Executor when a non-FIFO SchedulingStrategy (such as
    LongestPathStrategy) is selected. Items are stored as (priority, seq, item)
    in a binary heap so ties break strictly in submission order.
    """

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self._capacity = capacity
        self._heap: List[Tuple[Tuple[int, ...], int, T]] = []
        self._seq = 0
        self._lock = threading.Lock()
        self._not_full = threading.Condition(self._lock)
        self._not_empty = threading.Condition(self._lock)
        self._closed = False

    @property
    def capacity(self) -> int:
        return self._capacity

    def put(self, item: T, priority: Tuple[int, ...] = (0,)) -> None:
        with self._lock:
            while len(self._heap) >= self._capacity and not self._closed:
                self._not_full.wait()
            if self._closed:
                raise QueueClosed("put on a closed queue")
            self._push(item, priority)

    def try_put(self, item: T, priority: Tuple[int, ...] = (0,)) -> bool:
        with self._lock:
            if self._closed or len(self._heap) >= self._capacity:
                return False
            self._push(item, priority)
            return True

    def take(self) -> T:
        with self._lock:
            while not self._heap and not self._closed:
                self._not_empty.wait()
            if not self._heap:
                raise QueueClosed("take on a closed and drained queue")
            _, _, item = heapq.heappop(self._heap)
            self._not_full.notify()
            return item

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._not_full.notify_all()
            self._not_empty.notify_all()

    def qsize(self) -> int:
        with self._lock:
            return len(self._heap)

    def _push(self, item: T, priority: Tuple[int, ...]) -> None:
        assert len(self._heap) < self._capacity, "invariant: size < capacity"
        self._seq += 1
        heapq.heappush(self._heap, (priority, self._seq, item))
        assert len(self._heap) <= self._capacity, "invariant: size <= capacity"
        self._not_empty.notify()
