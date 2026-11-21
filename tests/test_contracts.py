"""Unit tests for the execution invariant checkers.

Every line of the day-02 list gets one clean trace that passes and one
violating double (a fake trace built by hand) that must be caught. The
doubles are the point: the check is worthless if nothing proves it fires.
"""

import pytest

from dagx.contracts import (
    NEVER_HAPPEN,
    ContractViolation,
    TraceEvent,
    check_no_double_run,
    check_no_downstream_after_failure,
    check_no_leaked_threads,
    check_no_start_after_cancel,
    check_start_after_parents,
    check_trace,
)
from dagx.model import NodeId

A = NodeId("a")
B = NodeId("b")
C = NodeId("c")

# a -> b -> c
DEPS = {A: (), B: (A,), C: (B,)}


def clean_trace():
    return [
        TraceEvent("started", A, 0),
        TraceEvent("succeeded", A, 1),
        TraceEvent("started", B, 2),
        TraceEvent("succeeded", B, 3),
        TraceEvent("started", C, 4),
        TraceEvent("succeeded", C, 5),
    ]


class TestDoubleRun:
    def test_clean(self):
        check_no_double_run(clean_trace())

    def test_violation_caught(self):
        double = [
            TraceEvent("started", A, 0),
            TraceEvent("started", A, 1),
        ]
        with pytest.raises(ContractViolation, match=NEVER_HAPPEN["double_run"]):
            check_no_double_run(double)


class TestEarlyStart:
    def test_clean(self):
        check_start_after_parents(clean_trace(), DEPS)

    def test_violation_caught(self):
        early = [
            TraceEvent("started", B, 0),
            TraceEvent("succeeded", A, 1),
            TraceEvent("succeeded", B, 2),
        ]
        with pytest.raises(ContractViolation, match=NEVER_HAPPEN["early_start"]):
            check_start_after_parents(early, DEPS)


class TestDownstreamAfterFailure:
    def test_clean_skips_do_not_start(self):
        trace = [
            TraceEvent("started", A, 0),
            TraceEvent("failed", A, 1),
            TraceEvent("skipped", B, 2),
            TraceEvent("skipped", C, 3),
        ]
        check_no_downstream_after_failure(trace, DEPS)

    def test_violation_caught(self):
        bad = [
            TraceEvent("started", A, 0),
            TraceEvent("failed", A, 1),
            TraceEvent("started", C, 2),
        ]
        with pytest.raises(ContractViolation, match=NEVER_HAPPEN["downstream_after_failure"]):
            check_no_downstream_after_failure(bad, DEPS)


class TestStartAfterCancel:
    def test_clean_running_finishes(self):
        trace = [
            TraceEvent("started", A, 3),
            TraceEvent("cancelled", A, 5),
            TraceEvent("succeeded", A, 6),
        ]
        check_no_start_after_cancel(trace, DEPS)

    def test_violation_caught(self):
        bad = [
            TraceEvent("cancelled", A, 5),
            TraceEvent("started", B, 6),
        ]
        with pytest.raises(ContractViolation, match=NEVER_HAPPEN["start_after_cancel"]):
            check_no_start_after_cancel(bad, DEPS)


class TestLeakedThreads:
    def test_clean(self):
        check_no_leaked_threads([1, 2], [1, 2])

    def test_violation_caught(self):
        with pytest.raises(ContractViolation, match=NEVER_HAPPEN["leaked_threads"]):
            check_no_leaked_threads([1, 2], [1, 2, 3])


class TestCheckTrace:
    def test_clean_trace_passes(self):
        check_trace(clean_trace(), DEPS)

    def test_first_violation_raises(self):
        bad = [
            TraceEvent("started", B, 0),
            TraceEvent("started", B, 1),
        ]
        with pytest.raises(ContractViolation):
            check_trace(bad, DEPS)
