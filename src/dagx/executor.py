"""Executor: one pool of workers, many graphs, one shared ready queue.

The product surface over the scheduler (projects.md: "many graphs can be
submitted from many threads at the same time and share one pool of N
workers"). Design notes worth defending:

- Fairness: every run's ready nodes enter ONE FIFO ready queue, so a tiny
  graph submitted during a huge one interleaves with it instead of queueing
  behind it. The queue order is the scheduling policy slot (FIFO today,
  longest-path later), day-01's Strategy.
- Deadlock freedom (day-04: "tasks that wait for tasks in the same pool can
  deadlock"): a worker never blocks on the ready queue. When the queue is
  full the scheduling worker runs the ready node itself (work stealing,
  the day-04 playground shape), so the pool drains on any worker count.
  Client-side submission does block: that is the backpressure.
- Shutdown (day-09: "wake everyone, join everyone"): shutdown() stops
  scheduling, drains what is queued, joins every worker, and resolves the
  futures of unfinished runs with RunShutdown so nobody waits forever.
- Futures: `run(graph)` returns a Future that resolves with a RunResult
  (outputs, the event log, per-node run counts) or raises NodeFailed
  naming the node (with downstream skip and per-node retry support).

Contracts in day-02 form on the public methods. Module invariant: after
shutdown() returns, no thread named dagx-exec-* is alive.
"""

from __future__ import annotations

import threading
from typing import Dict, Generic, List, Optional, Tuple, TypeVar

from dagx.events import EventLog
from dagx.graph import Graph
from dagx.model import NodeId, NodeState, Outcome, TaskResult
from dagx.primitives.queue import BoundedBlockingQueue, PriorityBlockingQueue, QueueClosed
from dagx.scheduler import NodeFailed, RunError, RunResult, _RunState
from dagx.strategy import FifoStrategy, SchedulingStrategy

T = TypeVar("T")

Job = Tuple["_ExecRunState", NodeId]


class RunCancelled(RunError):
    """The run was cancelled with cancel() before it finished. Carries the
    final report as .result (every node terminal)."""

    def __init__(self, msg: str, result: Optional[RunResult] = None) -> None:
        self.result = result
        super().__init__(msg)


class RunShutdown(RunError):
    """The executor was shut down while the run was still going. Carries
    the final report as .result (every node terminal)."""

    def __init__(self, msg: str, result: Optional[RunResult] = None) -> None:
        self.result = result
        super().__init__(msg)


class Future(Generic[T]):
    """A one-shot result slot (the day-04 future shape: fill once, read
    many, block until ready).

    Precondition (caller): set_result or set_exception is called exactly
    once (the executor guarantees it).
    Postcondition (callee): result() returns the value or raises the
    stored exception; it raises TimeoutError if nothing arrives in time.
    Checked by: callee.
    """

    def __init__(self) -> None:
        self._event = threading.Event()
        self._result: Optional[T] = None
        self._exception: Optional[BaseException] = None

    def set_result(self, value: T) -> None:
        self._result = value
        self._event.set()

    def set_exception(self, error: BaseException) -> None:
        self._exception = error
        self._event.set()

    def done(self) -> bool:
        return self._event.is_set()

    def result(self, timeout: Optional[float] = None) -> T:
        if not self._event.wait(timeout):
            raise TimeoutError("future not resolved in time")
        if self._exception is not None:
            raise self._exception
        return self._result  # type: ignore[return-value]

    def exception(self, timeout: Optional[float] = None) -> Optional[BaseException]:
        if not self._event.wait(timeout):
            raise TimeoutError("future not resolved in time")
        return self._exception


class _RunAdapter:
    """One run's view of the shared ready queue.

    Node ids go in, jobs bound to this run come out. A worker never blocks
    here: if the queue is full the job goes on the worker's local pile and
    gets run directly (work stealing).
    """

    def __init__(
        self,
        jobs: BoundedBlockingQueue | PriorityBlockingQueue,
        state: "_ExecRunState",
        pending: List[Job],
        strategy: SchedulingStrategy,
    ) -> None:
        self._jobs = jobs
        self._state = state
        self._pending = pending
        self._strategy = strategy

    def put(self, node_id: NodeId) -> None:
        job: Job = (self._state, node_id)
        if isinstance(self._jobs, PriorityBlockingQueue):
            prio = self._strategy.priority(
                node_id, self._state.next_job_seq(), self._state.strategy_hints
            )
            queued = self._jobs.try_put(job, priority=prio)
        else:
            queued = self._jobs.try_put(job)
        if not queued:
            self._pending.append(job)


class _ExecRunState(_RunState):
    """A scheduler run state plus its future (scheduler.py stays untouched;
    this is the executor's extension of it).

    Invariant: the future is resolved exactly once, under the state lock.
    Checked by: callee.
    """

    def __init__(
        self,
        graph: Graph,
        log: Optional[EventLog] = None,
        run_id: str = "run",
        retain_intermediate_outputs: bool = False,
        strategy: Optional[SchedulingStrategy] = None,
    ) -> None:
        super().__init__(
            graph,
            log=log,
            run_id=run_id,
            retain_intermediate_outputs=retain_intermediate_outputs,
        )
        self.future: Future[RunResult] = Future()
        self._resolved = False
        self._cancel_reason: Optional[str] = None
        self._strategy = strategy or FifoStrategy()
        self.strategy_hints: Dict[NodeId, int] = self._strategy.prepare(graph)
        self._job_seq = 0

    def next_job_seq(self) -> int:
        with self._lock:
            self._job_seq += 1
            return self._job_seq

    def seed(
        self,
        ready: List[NodeId],
        jobs: BoundedBlockingQueue | PriorityBlockingQueue,
    ) -> None:
        """Seed the first ready nodes as jobs on the shared queue.

        The base class puts bare node ids on a run-local queue; the shared
        queue carries (state, node) jobs instead. The client-side put
        blocks when the queue is full: that is the backpressure (workers
        drain it, so blocking here is safe).
        """
        with self._lock:
            ready = [n for n in ready if n not in self.results]  # shutdown race
            for node_id in ready:
                assert node_id not in self.enqueued, "exactly-once enqueue"
                self.enqueued.add(node_id)
                self.transition(node_id, NodeState.READY)
            self.outstanding += len(ready)
        for node_id in ready:
            try:
                if isinstance(jobs, PriorityBlockingQueue):
                    prio = self._strategy.priority(
                        node_id, self.next_job_seq(), self.strategy_hints
                    )
                    jobs.put((self, node_id), priority=prio)
                else:
                    jobs.put((self, node_id))
            except QueueClosed:
                # shutdown raced the submission: shutdown marks those nodes
                # cancelled, so nothing is lost
                return

    def resolve_if_terminal(self) -> None:
        """Resolve the future when the run reached a final state.

        Postcondition (callee): every node terminal means the future is
        resolved with the full report: RunResult on success, NodeFailed on
        failure, RunCancelled on cancel, RunShutdown on shutdown (each
        exception carries .result). Quiescence before completion resolves
        with RunError (internal). Otherwise nothing happens.
        """
        with self._lock:
            if self._resolved:
                return
            result: Optional[RunResult] = None
            error: Optional[BaseException] = None
            if len(self.results) != self.total:
                if self.outstanding != 0:
                    return
                error = RunError("run quiesced before completion (internal: lost wakeup?)")
            else:
                result = RunResult(
                    results=dict(self.results),
                    events=tuple(self.events),
                    runs=dict(self.runs),
                    states=dict(self.node_state),
                    released_outputs=self.released_count,
                    previews=dict(self.previews),
                )
                failed = [n for n, r in self.results.items() if r.outcome is Outcome.ERROR]
                if self._cancel_reason == "cancelled":
                    cancelled = sum(
                        1 for r in self.results.values() if r.outcome is Outcome.CANCELLED
                    )
                    error = RunCancelled(
                        f"run cancelled: {cancelled} nodes cancelled", result=result
                    )
                elif failed:
                    failed_node = self.failed_node or failed[0]
                    error = NodeFailed(failed_node, tuple(self.events), result=result)
                    error.__cause__ = self.results[failed_node].error
                elif self._cancel_reason == "shutdown":
                    error = RunShutdown(
                        "executor shut down while the run was going", result=result
                    )
            self._resolved = True
        if error is not None:
            self.future.set_exception(error)
        else:
            self.future.set_result(result)  # type: ignore[arg-type]
        if self.log is not None:
            self.log.emit("graph_finished", None, self.run_id)

    def cancel_now(self) -> bool:
        """Cancel this run in one critical section (day-03 API-race: the
        claim and the marking share the lock, so "cancel vs node about to
        start" has exactly two outcomes: the node started before the
        cancel and finishes, or it never starts).

        Precondition (caller): none.
        Postcondition (callee): True iff the run was still going. Unstarted
        nodes become CANCELLED (with the NO_VALUE output) and never start;
        running nodes run to completion.
        Checked by: callee.
        """
        with self._lock:
            if self._resolved or self._cancel_reason is not None:
                return False
            self._cancel_reason = "cancelled"
            self.stop = True
            for node_id in self.nodes:
                if node_id in self.results or node_id in self.in_flight:
                    continue
                self.results[node_id] = TaskResult(node_id, Outcome.CANCELLED)
                self.transition(node_id, NodeState.CANCELLED)
                self.event("cancelled", node_id)
                self._release_parents_of(node_id)
            self.cv.notify_all()
        self.resolve_if_terminal()
        return True

    def mark_shutdown(self) -> None:
        """Stop the run and mark unstarted nodes CANCELLED (the same
        critical-section shape as cancel_now)."""
        with self._lock:
            if self._resolved or self._cancel_reason is not None:
                return
            self._cancel_reason = "shutdown"
            self.stop = True
            for node_id in self.nodes:
                if node_id in self.results or node_id in self.in_flight:
                    continue
                self.results[node_id] = TaskResult(node_id, Outcome.CANCELLED)
                self.transition(node_id, NodeState.CANCELLED)
                self.event("cancelled", node_id)
                self._release_parents_of(node_id)
            self.cv.notify_all()

    def finish_after_shutdown(self) -> None:
        """After the workers are joined nothing runs anymore: sweep any
        node without a result into CANCELLED and resolve the future."""
        with self._lock:
            for node_id in self.nodes:
                if node_id not in self.results and node_id not in self.in_flight:
                    self.results[node_id] = TaskResult(node_id, Outcome.CANCELLED)
                    self.transition(node_id, NodeState.CANCELLED)
                    self.event("cancelled", node_id)
                    self._release_parents_of(node_id)
        self.resolve_if_terminal()


class Executor:
    """N workers running many graphs fairly over one ready queue.

    Precondition (caller): workers >= 1; node functions terminate.
    Postcondition (callee): run() returns a future per graph; shutdown()
    leaves no thread behind.
    Invariant: a submitted run is scheduled exactly once per node (the
    scheduler's claim and counter carry over through the adapter).
    Checked by: callee and the tests.
    """

    def __init__(
        self,
        workers: int = 4,
        queue_capacity: int = 4096,
        log: Optional[EventLog] = None,
        strategy: Optional[SchedulingStrategy] = None,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be >= 1")
        if queue_capacity < 1:
            raise ValueError("queue_capacity must be >= 1")
        self._strategy: SchedulingStrategy = strategy or FifoStrategy()
        self._jobs: BoundedBlockingQueue | PriorityBlockingQueue = (
            BoundedBlockingQueue(queue_capacity)
            if isinstance(self._strategy, FifoStrategy)
            else PriorityBlockingQueue(queue_capacity)
        )
        self._mutex = threading.Lock()
        self._runs: Dict[Future[RunResult], _ExecRunState] = {}
        self._shut_down = False
        self._log = log
        self._run_seq = 0
        self._threads = [
            threading.Thread(target=self._worker, args=(i,), name=f"dagx-exec-{i}")
            for i in range(workers)
        ]
        for t in self._threads:
            t.start()

    @property
    def strategy_name(self) -> str:
        return self._strategy.name

    @property
    def workers(self) -> int:
        return len(self._threads)

    def run(
        self,
        graph: Graph,
        run_id: Optional[str] = None,
        *,
        retain_intermediate_outputs: bool = False,
    ) -> Future[RunResult]:
        """Submit one graph and get its future (the issue's run(graph)).

        Precondition (caller): the executor is not shut down (checked);
        run_id, when given, is unique (it names the run in the event log).
        Postcondition (callee): the future resolves with a RunResult when
        every node ran, or raises NodeFailed naming the first failing
        node. Submitting blocks while the ready queue is full (that is the
        backpressure).
        Checked by: callee.
        """
        graph.validate()
        with self._mutex:
            if self._shut_down:
                raise RuntimeError("executor is shut down")
            if run_id is None:
                run_id = f"run-{self._run_seq}"
            self._run_seq += 1
        # Build per-run state outside self._mutex (day-03: keep critical
        # sections tiny so submitting a 10,000-node graph never blocks a
        # small graph's submission).
        state = _ExecRunState(
            graph,
            log=self._log,
            run_id=run_id,
            retain_intermediate_outputs=retain_intermediate_outputs,
            strategy=self._strategy,
        )
        with self._mutex:
            if self._shut_down:
                raise RuntimeError("executor is shut down")
            if self._log is not None:
                self._log.emit("graph_submitted", None, run_id)
            if state.total == 0:
                if self._log is not None:
                    self._log.emit("graph_finished", None, run_id)
                state.future.set_result(RunResult(results={}, events=(), runs={}))
                return state.future
            self._runs[state.future] = state
        ready = state.initial_ready()
        state.seed(ready, self._jobs)  # client-side put: blocking is fine
        state.resolve_if_terminal()
        return state.future

    def cancel(self, future: Future[RunResult]) -> bool:
        """Cancel one run: unstarted nodes become CANCELLED and never
        start; running nodes run to completion (projects.md). The race
        "cancel vs node about to start" resolves in one critical section
        (day-03).

        Precondition (caller): the future came from this executor.
        Postcondition (callee): True iff the run was still going; the
        future resolves with RunCancelled once every node is terminal.
        Checked by: callee.
        """
        with self._mutex:
            state = self._runs.get(future)
        if state is None:
            return False
        return state.cancel_now()

    def shutdown(self, timeout: float = 10.0) -> None:
        """Wake everyone, join everyone (day-09).

        Precondition (caller): no new runs are submitted (checked: run()
        raises afterwards).
        Postcondition (callee): the ready queue is closed and drained,
        every worker thread has exited (RunError if one is stuck), and
        every unfinished run's future resolves with RunShutdown.
        Checked by: callee (thread join + the tests' thread-list diff).
        """
        with self._mutex:
            self._shut_down = True
            live = list(self._runs.values())
        for state in live:
            state.mark_shutdown()
        self._jobs.close()  # workers drain what is queued, then stop
        for t in self._threads:
            t.join(timeout=timeout)
            if t.is_alive():
                raise RunError(f"worker thread hung: {t.name}")
        for state in live:
            state.finish_after_shutdown()
        with self._mutex:
            self._runs.clear()

    def _worker(self, index: int) -> None:
        """Pool worker: take jobs from the shared queue and run them.

        The local pile is the work-stealing fallback: a worker that cannot
        queue a ready node runs it itself, so the pool can never deadlock
        by holding jobs it cannot hand off (day-04).
        """
        pending: List[Job] = []
        while True:
            if pending:
                state, node_id = pending.pop()
            else:
                try:
                    state, node_id = self._jobs.take()  # type: ignore[misc]
                except QueueClosed:
                    return
            state.run_node(
                node_id,
                _RunAdapter(self._jobs, state, pending, self._strategy),
                False,
                None,
            )
            state.resolve_if_terminal()
            if state.future.done():
                with self._mutex:
                    self._runs.pop(state.future, None)
