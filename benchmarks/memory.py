"""NFR-8: Memory release benchmark on a 10,000-node chain.

Verifies projects.md ("A 10,000-node chain with large outputs must not hold
all outputs in memory") and NFR-8 ("at most 4 live node outputs at any moment;
process RSS growth <= 150 MB"). Uses weakref live-object tracking,
tracemalloc peak allocation, and OS-level process RSS measurement.
"""

from __future__ import annotations

import ctypes
import gc
import sys
import tracemalloc
import weakref
from dataclasses import dataclass

from dagx.graph import Graph
from dagx.scheduler import run_once


class _Payload:
    """Sized payload supporting weakref so live count is exact."""

    __slots__ = ("data", "__weakref__")

    def __init__(self, size_bytes: int) -> None:
        self.data = bytearray(size_bytes)


def _process_rss_mb() -> float:
    """Return current process RSS in megabytes on Windows or POSIX."""
    if sys.platform == "win32":
        class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.c_ulong),
                ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = PROCESS_MEMORY_COUNTERS()
        counters.cb = ctypes.sizeof(counters)
        get_proc = ctypes.windll.kernel32.GetCurrentProcess
        get_proc.restype = ctypes.c_void_p
        get_mem = ctypes.windll.psapi.GetProcessMemoryInfo
        get_mem.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ulong]
        get_mem.restype = ctypes.c_int
        handle = get_proc()
        if get_mem(handle, ctypes.byref(counters), counters.cb):
            return counters.WorkingSetSize / (1024 * 1024)
        return 0.0
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    kb = int(line.split()[1])
                    return kb / 1024.0
    except OSError:
        pass
    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return usage / 1024.0


@dataclass(frozen=True)
class MemoryResult:
    nodes: int
    payload_kb: int
    peak_live_outputs: int
    released_outputs: int
    tracemalloc_peak_mb: float
    rss_growth_mb: float


def run_memory(nodes: int = 10_000, payload_kb: int = 64) -> MemoryResult:
    size_bytes = payload_kb * 1024
    live_refs = []
    peak_live = {"count": 0}

    def make_step():
        def step(*_prev) -> _Payload:
            # Prune dead weakrefs from the tracking list so we measure exact
            # live payload objects at every step.
            obj = _Payload(size_bytes)
            live_refs[:] = [r for r in live_refs if r() is not None]
            live_refs.append(weakref.ref(obj))
            if len(live_refs) > peak_live["count"]:
                peak_live["count"] = len(live_refs)
            return obj

        return step

    g = Graph()
    for i in range(nodes):
        g.add(f"m{i}", make_step(), dependsOn=[f"m{i - 1}"] if i > 0 else [])

    gc.collect()
    rss_before = _process_rss_mb()
    tracemalloc.start()
    try:
        res = run_once(g, workers=2, timeout=60.0)
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    gc.collect()
    rss_after = _process_rss_mb()

    return MemoryResult(
        nodes=nodes,
        payload_kb=payload_kb,
        peak_live_outputs=peak_live["count"],
        released_outputs=res.released_outputs,
        tracemalloc_peak_mb=peak_bytes / (1024 * 1024),
        rss_growth_mb=max(0.0, rss_after - rss_before),
    )


if __name__ == "__main__":
    res = run_memory()
    total_if_retained_mb = (res.nodes * res.payload_kb) / 1024.0
    print(
        f"NFR-8 memory ({res.nodes} chain x {res.payload_kb} KB = {total_if_retained_mb:.0f} MB "
        f"unreleased): peak_live_outputs={res.peak_live_outputs}, "
        f"released={res.released_outputs}, "
        f"tracemalloc_peak={res.tracemalloc_peak_mb:.2f} MB, "
        f"rss_growth={res.rss_growth_mb:.2f} MB"
    )
