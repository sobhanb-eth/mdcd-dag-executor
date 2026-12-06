# REFACTORING: Smell-to-Technique Evidence Trail

This document records the concrete refactorings applied in `dagx` using the
refactoring catalog from [refactoring.guru](https://refactoring.guru/refactoring/catalog),
keeping refactoring commits separate from feature work and keeping the test
suite green before and after every change.

## Summary Matrix

| # | Code Smell | Technique / Pattern | Module(s) | Commit | Verification |
|---|---|---|---|---|---|
| 1 | Primitive Obsession | Replace Data Value with Object | `src/dagx/model.py` | `bbe99fc` | `tests/test_model.py` green |
| 2 | Missing Special Case | Introduce Null Object (`NO_VALUE`, `RELEASED`) | `src/dagx/model.py`, `src/dagx/scheduler.py` | `bbe99fc` | `tests/test_failure_semantics.py`, `tests/test_engine_completeness.py` green |
| 3 | Switch Statements | Replace Conditional with Polymorphism (Factory Registry) | `src/dagx/product/loader.py`, `src/dagx/product/builtin_kinds.py` | `6036bec` | `tests/test_product.py`, `tests/test_engine_completeness.py` green |
| 4 | Duplicate Code (Rule of Three) | Extract Method (pure refactor) | `src/dagx/executor.py` | `f91900a` | `tests/` + `ruff check .` green before and after |
| 5 | Long Method | Extract Method (pure refactor) | `src/dagx/scheduler.py` | `f91900a` | `tests/` + `ruff check .` green before and after |
| 6 | Hardcoded Scheduling Policy | Substitute Algorithm (Strategy pattern) | `src/dagx/strategy.py`, `src/dagx/executor.py` | `b238c1f` | `benchmarks/fairness.py` (2.74x -> 1.08x), `benchmarks/scaling.py` (1.41x faster makespan) |

---

## Detailed Entries

### Entry 1: Primitive Obsession -> Replace Data Value with Object
- **Smell:** [Primitive Obsession](https://refactoring.guru/smells/primitive-obsession)
- **Technique:** [Replace Data Value with Object](https://refactoring.guru/replace-data-value-with-object)
- **Commit:** `bbe99fc`
- **Before:** Raw strings for node names and raw flags for outcomes allowed silent empty names, state-comparison typos, and invalid transitions.
- **After:** Introduced immutable value object `NodeId` (rejects blank strings at construction), `NodeState` enum with an explicit `ALLOWED_TRANSITIONS` table, and frozen `TaskResult` enforcing outcome/error invariants in `__post_init__`.
- **Verification:** `pytest tests/test_model.py tests/test_contracts.py` green.

### Entry 2: Ambiguous `None` Returns -> Introduce Null Object
- **Smell:** Special-case `None` checks risking confusion between a task returning Python `None` and a skipped, cancelled, or released output.
- **Technique:** [Introduce Null Object](https://refactoring.guru/introduce-null-object)
- **Commit:** `bbe99fc`
- **After:** Added dedicated falsy sentinels `NO_VALUE` (skipped/cancelled nodes) and `RELEASED` (FR-7 consumer-refcount released intermediates) in `src/dagx/model.py`, each with explicit semantics and unmistakable `repr`.
- **Verification:** `tests/test_failure_semantics.py` and `tests/test_engine_completeness.py` green.

### Entry 3: Switch Statements -> Replace Conditional with Polymorphism (Factory Registry)
- **Smell:** [Switch Statements](https://refactoring.guru/smells/switch-statements)
- **Technique:** [Replace Conditional with Polymorphism](https://refactoring.guru/replace-conditional-with-polymorphism) + [Factory Method](https://refactoring.guru/design-patterns/factory-method)
- **Commit:** `6036bec`
- **Before:** Parsing YAML `kind:` fields via an `if/elif` chain inside `loader.py` would require editing `loader.py` for every new node kind.
- **After:** `loader.py` maintains a decorator registry `register_kind(name)`, allowing new node kinds in `builtin_kinds.py` or user code to be added without modifying `loader.py` (Open-Closed Principle).
- **Verification:** `tests/test_product.py` (`test_new_kind_is_added_by_registration`) and `tests/test_engine_completeness.py` green.

### Entry 4: Duplicate Code (Rule of Three) -> Extract Method (Pure Refactoring)
- **Smell:** [Duplicate Code](https://refactoring.guru/smells/duplicate-code)
- **Technique:** [Extract Method](https://refactoring.guru/extract-method)
- **Commit:** `f91900a`
- **Before:** `cancel_now`, `mark_shutdown`, and `finish_after_shutdown` in `src/dagx/executor.py` each acquired `self._lock` and ran the same loop to mark unstarted nodes `CANCELLED`, transition state, emit `"cancelled"`, and release consumed parent outputs.
- **After:** Extracted `_ExecRunState._cancel_unstarted_nodes(self)` under `self._lock` so all three callers delegate to one implementation with zero behavior change.
- **Verification:** `ruff check .` clean and full fast pytest suite passed before and after `f91900a`.

### Entry 5: Long Method -> Extract Method (Pure Refactoring)
- **Smell:** [Long Method](https://refactoring.guru/smells/long-method)
- **Technique:** [Extract Method](https://refactoring.guru/extract-method)
- **Commit:** `f91900a`
- **Before:** `_RunState._complete` in `src/dagx/scheduler.py` spanned 115 lines interleaving retry scheduling, terminal failure and skip propagation, FR-7 intermediate output release, and last-finisher-wins child enqueueing.
- **After:** Split `_complete` into a compact dispatcher delegating to `_complete_error(...)` and `_complete_success(...)`, preserving exact lock boundaries and critical sections.
- **Verification:** `ruff check .` clean and full fast pytest suite passed before and after `f91900a`.

### Entry 6: Hardcoded Queue Ordering -> Substitute Algorithm (Strategy Pattern)
- **Smell:** Scheduling order coupled directly to `Executor` internals.
- **Technique:** [Substitute Algorithm](https://refactoring.guru/substitute-algorithm) via [Strategy Pattern](https://refactoring.guru/design-patterns/strategy)
- **Commit:** `b238c1f`
- **Before:** Flat FIFO scheduling delayed a 10-node graph by 2.74x behind a 10,000-node graph and delayed a critical chain behind short leaves by 1.41x.
- **After:** Extracted `SchedulingStrategy` (`FifoStrategy`, `FairStrategy`, `LongestPathStrategy`). Swapping policies requires zero edits to `Executor._worker` or `_RunState`, reducing NFR-10 concurrent latency ratio from 2.74x to 1.08x (`FairStrategy`) and asymmetric makespan by 1.41x (`LongestPathStrategy`).
- **Verification:** `tests/test_engine_completeness.py`, `benchmarks/fairness.py`, and `benchmarks/scaling.py`.
