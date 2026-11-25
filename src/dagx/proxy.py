"""Input-hash caching proxy for pure nodes (day-01 Proxy pattern).

Wraps any node callable behind the exact same callable interface
(refactoring.guru: design-patterns/proxy). When the same node is called
again with identical inputs, the cached output is returned without re-running
the underlying function.

Concurrency rules (day-03, day-09):
- One lock protects the LRU table and stats counters.
- The wrapped function runs OUTSIDE the lock so slow or blocking nodes never
  stall other cache readers or writers.
- Capacity is strictly bounded (LRU eviction) so memory stays predictable.
"""

from __future__ import annotations

import hashlib
import json
import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable, Tuple


@dataclass(frozen=True)
class CacheStats:
    """Point-in-time metrics snapshot for CachingNodeProxy."""

    hits: int
    misses: int
    evictions: int
    entries: int
    max_entries: int


def fingerprint_inputs(node_name: str, args: Tuple[Any, ...]) -> str:
    """Compute a deterministic SHA-256 key for (node_name, args).

    Handles JSON-serializable values directly and falls back to type-tagged
    bytes or repr for custom objects.
    """
    hasher = hashlib.sha256()
    hasher.update(node_name.encode("utf-8"))
    hasher.update(b"\x00")
    try:
        encoded = json.dumps(args, sort_keys=True, separators=(",", ":")).encode("utf-8")
        hasher.update(b"J")
        hasher.update(encoded)
    except TypeError:
        for arg in args:
            hasher.update(type(arg).__qualname__.encode("utf-8"))
            hasher.update(b":")
            if isinstance(arg, (bytes, bytearray)):
                hasher.update(arg)
            else:
                hasher.update(repr(arg).encode("utf-8"))
            hasher.update(b"\x00")
    return hasher.hexdigest()


class CachingNodeProxy:
    """Thread-safe bounded LRU caching proxy around a pure node function.

    Precondition (caller): fn is deterministic with respect to its arguments;
    max_entries >= 1.
    Postcondition (callee): calling the proxy returns fn(*args), serving hits
    from cache without re-invoking fn.
    Invariant: len(cache) <= max_entries; fn is never called while holding
    self._lock.
    Checked by: callee.
    """

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        node_name: str = "node",
        max_entries: int = 256,
    ) -> None:
        if not callable(fn):
            raise ValueError("wrapped fn must be callable")
        if max_entries < 1:
            raise ValueError("max_entries must be >= 1")
        self._fn = fn
        self._node_name = node_name
        self._max_entries = max_entries
        self._cache: OrderedDict[str, Any] = OrderedDict()
        self._lock = threading.Lock()
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def __call__(self, *args: Any) -> Any:
        key = fingerprint_inputs(self._node_name, args)
        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
                self._hits += 1
                return self._cache[key]
            self._misses += 1
        # Run user work outside the lock (day-03 / day-09 rule).
        value = self._fn(*args)
        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
                self._cache[key] = value
            else:
                if len(self._cache) >= self._max_entries:
                    self._cache.popitem(last=False)
                    self._evictions += 1
                self._cache[key] = value
        return value

    def stats(self) -> CacheStats:
        """Return a consistent snapshot of hit/miss/eviction counters."""
        with self._lock:
            return CacheStats(
                hits=self._hits,
                misses=self._misses,
                evictions=self._evictions,
                entries=len(self._cache),
                max_entries=self._max_entries,
            )

    def clear(self) -> None:
        """Drop all cached entries while preserving lifetime counters."""
        with self._lock:
            self._cache.clear()
