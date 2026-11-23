"""Tests for the bounded blocking queue.

Acceptance from the issue: 4 producers x 4 consumers, 10,000 items, every
item taken exactly once, order per producer preserved; close() wakes all
blocked waiters and no thread survives the join; no busy-waiting (waiters
park on the condition variable, proven by instrumentation). The repeated
stress lives in the slow lane (ci/check.sh --slow).
"""

import threading
import time

import pytest

from dagx.primitives.queue import BoundedBlockingQueue, QueueClosed


class TestBasics:
    def test_capacity_validation(self):
        with pytest.raises(ValueError):
            BoundedBlockingQueue(0)

    def test_fifo_order(self):
        q = BoundedBlockingQueue(4)
        q.put(1)
        q.put(2)
        q.put(3)
        assert [q.take(), q.take(), q.take()] == [1, 2, 3]

    def test_qsize_tracks_length(self):
        q = BoundedBlockingQueue(2)
        assert q.qsize() == 0
        q.put("a")
        assert q.qsize() == 1


class TestBlocking:
    def test_full_blocks_put_until_take(self):
        q = BoundedBlockingQueue(1)
        q.put("a")
        done = threading.Event()

        def producer():
            q.put("b")
            done.set()

        t = threading.Thread(target=producer)
        t.start()
        assert not done.wait(0.2), "put must block while the queue is full"
        assert q.take() == "a"
        assert done.wait(2.0), "the take must unblock the put"
        t.join(2.0)
        assert q.take() == "b"

    def test_empty_blocks_take_until_put(self):
        q = BoundedBlockingQueue(1)
        got = []
        started = threading.Event()
        done = threading.Event()

        def consumer():
            started.set()
            got.append(q.take())
            done.set()

        t = threading.Thread(target=consumer)
        t.start()
        assert started.wait(2.0)
        assert not done.wait(0.2), "take must block while the queue is empty"
        q.put("x")
        assert done.wait(2.0), "the put must unblock the take"
        t.join(2.0)
        assert got == ["x"]

    def test_waiters_park_on_the_condition_variable(self):
        # "Runs only when signalled" instrumentation: a counting wrapper on
        # the condition's wait proves the consumer parks there. A spin loop
        # (sleep/poll) would never touch Condition.wait at all.
        q = BoundedBlockingQueue(1)
        waits = []
        orig_wait = q._not_empty.wait

        def counting_wait(timeout=None):
            waits.append(timeout)
            return orig_wait(timeout)

        q._not_empty.wait = counting_wait
        done = threading.Event()

        def consumer():
            q.take()
            done.set()

        t = threading.Thread(target=consumer)
        t.start()
        time.sleep(0.2)
        assert not done.is_set()
        assert len(waits) >= 1, "the waiter must park on the condition variable"
        q.put("x")
        assert done.wait(2.0)
        t.join(2.0)


class TestTryPut:
    def test_try_put_true_when_space(self):
        q = BoundedBlockingQueue(1)
        assert q.try_put("a") is True

    def test_try_put_false_when_full(self):
        q = BoundedBlockingQueue(1)
        q.put("a")
        assert q.try_put("b") is False
        assert q.qsize() == 1

    def test_try_put_false_when_closed(self):
        q = BoundedBlockingQueue(1)
        q.close()
        assert q.try_put("a") is False


class TestClose:
    def test_close_drains_then_stops(self):
        q = BoundedBlockingQueue(4)
        q.put(1)
        q.put(2)
        q.close()
        assert q.take() == 1
        assert q.take() == 2
        with pytest.raises(QueueClosed):
            q.take()

    def test_put_after_close_raises(self):
        q = BoundedBlockingQueue(1)
        q.close()
        with pytest.raises(QueueClosed):
            q.put("x")

    def test_close_is_idempotent(self):
        q = BoundedBlockingQueue(1)
        q.close()
        q.close()

    def test_close_wakes_blocked_producer(self):
        q = BoundedBlockingQueue(1)
        q.put("full")
        errors = []
        started = threading.Event()

        def producer():
            started.set()
            try:
                q.put("never")
            except QueueClosed:
                errors.append("closed")

        t = threading.Thread(target=producer)
        t.start()
        assert started.wait(2.0)
        time.sleep(0.1)  # let it settle on not_full
        q.close()
        t.join(2.0)
        assert not t.is_alive(), "close must wake the blocked producer"
        assert errors == ["closed"]

    def test_close_wakes_blocked_consumer(self):
        q = BoundedBlockingQueue(1)
        errors = []
        started = threading.Event()

        def consumer():
            started.set()
            try:
                q.take()
            except QueueClosed:
                errors.append("closed")

        t = threading.Thread(target=consumer)
        t.start()
        assert started.wait(2.0)
        time.sleep(0.1)  # let it settle on not_empty
        q.close()
        t.join(2.0)
        assert not t.is_alive(), "close must wake the blocked consumer"
        assert errors == ["closed"]


def _exchange(producers=4, consumers=4, per_producer=2500):
    """Run one barrier-synchronized exchange and return the taken items."""
    total = producers * per_producer
    q = BoundedBlockingQueue(64)
    barrier = threading.Barrier(producers + consumers)
    taken = []
    taken_lock = threading.Lock()

    def producer(p):
        barrier.wait()
        for seq in range(per_producer):
            q.put((p, seq))

    def consumer():
        barrier.wait()
        while True:
            try:
                item = q.take()
            except QueueClosed:
                return
            with taken_lock:
                taken.append(item)

    threads = [threading.Thread(target=producer, args=(p,)) for p in range(producers)]
    threads += [threading.Thread(target=consumer) for _ in range(consumers)]
    for t in threads:
        t.start()
    for t in threads[:producers]:
        t.join(60.0)
        assert not t.is_alive(), "producer hung"
    q.close()
    for t in threads[producers:]:
        t.join(60.0)
        assert not t.is_alive(), "consumer hung (lost wakeup?)"

    assert len(taken) == total
    assert len(set(taken)) == total, "an item was taken twice or lost"
    for p in range(producers):
        seqs = [seq for (pp, seq) in taken if pp == p]
        assert seqs == list(range(per_producer)), f"order broken for producer {p}"
    return taken


class TestStress:
    def test_multi_producer_multi_consumer_exactly_once(self):
        _exchange()

    @pytest.mark.slow
    def test_no_lost_wakeup_repeated_100x(self):
        for _ in range(100):
            _exchange(producers=4, consumers=4, per_producer=500)
