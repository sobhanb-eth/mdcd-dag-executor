"""The built-in node kinds for the demo pipelines.

Each kind is a registered factory: it takes the node's params mapping and
returns the node function. Adding a kind means registering another factory
(SOLID O, day-01: add code, don't edit it); see loader.register_kind.
These six are the vocabulary of the projects.md log-analysis example:
read, parse, count, merge, top10, report.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict, Mapping

from dagx.product.loader import register_kind

#: Metadata for the interactive palette and CLI inspection (Open-Closed:
#: lives next to the registered factories, never inside the engine).
KIND_SPECS: Dict[str, Dict[str, Any]] = {
    "read": {
        "category": "log-etl",
        "description": "Read non-empty lines from a local text or log file.",
        "default_params": {"path": "examples/logs/file1.log"},
    },
    "parse": {
        "category": "log-etl",
        "description": "Extract request path tokens from log lines.",
        "default_params": {},
    },
    "count": {
        "category": "log-etl",
        "description": "Count occurrences of each path token.",
        "default_params": {},
    },
    "merge": {
        "category": "log-etl",
        "description": "Sum per-branch count maps into one aggregate map.",
        "default_params": {},
    },
    "top10": {
        "category": "log-etl",
        "description": "Select the top N entries sorted by descending count.",
        "default_params": {"limit": 10},
    },
    "report": {
        "category": "log-etl",
        "description": "Format ranked pairs into a multi-line text report.",
        "default_params": {},
    },
    "work": {
        "category": "compute",
        "description": "Timed I/O-style task returning a deterministic payload.",
        "default_params": {"duration_ms": 120, "label": "step"},
    },
    "transform": {
        "category": "compute",
        "description": "Transform upstream value (upper, prefix, count_items, summary).",
        "default_params": {"op": "summary", "duration_ms": 80},
    },
    "combine": {
        "category": "compute",
        "description": "Join outputs from multiple upstream branches into one record.",
        "default_params": {"label": "joined", "duration_ms": 80},
    },
    "flaky": {
        "category": "fault",
        "description": "Fail the first fail_times attempts, then succeed (for retry demos).",
        "default_params": {"fail_times": 2, "duration_ms": 90, "message": "transient error"},
    },
    "fail": {
        "category": "fault",
        "description": "Always raise an error (for failure-isolation and skip demos).",
        "default_params": {"duration_ms": 80, "message": "injected failure"},
    },
}


def describe_kinds() -> Dict[str, Dict[str, Any]]:
    """Return a copy of the registered kind metadata for API and UI consumers."""
    return {name: dict(spec) for name, spec in KIND_SPECS.items()}


@register_kind("read")
def make_read(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Read one text file and return its lines (non-empty, stripped)."""
    path = str(params["path"])

    def read() -> list:
        with open(path, "r", encoding="utf-8") as handle:
            return [line.strip() for line in handle if line.strip()]

    return read


@register_kind("parse")
def make_parse(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Extract the request path from each log line ("VERB /path ...")."""
    del params

    def parse(lines: list) -> list:
        return [line.split()[1] for line in lines]

    return parse


@register_kind("count")
def make_count(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Count request paths in one file's parsed lines."""
    del params

    def count(paths: list) -> dict:
        counts: dict = {}
        for path in paths:
            counts[path] = counts.get(path, 0) + 1
        return counts

    return count


@register_kind("merge")
def make_merge(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Join per-file counts into one."""
    del params

    def merge(*counts: dict) -> dict:
        total: dict = {}
        for count_map in counts:
            for key, value in count_map.items():
                total[key] = total.get(key, 0) + value
        return total

    return merge


@register_kind("top10")
def make_top10(params: Mapping[str, Any]) -> Callable[..., Any]:
    """The ten most requested paths (count desc, then name)."""
    limit = int(params.get("limit", 10))

    def top10(total: dict) -> list:
        return sorted(total.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]

    return top10


@register_kind("report")
def make_report(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Render the result as text (the pipeline's final output)."""
    del params

    def report(top: list) -> str:
        return "\n".join(f"{key}: {value}" for key, value in top)

    return report


@register_kind("work")
def make_work(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Timed I/O-style step for live demos and concurrency visualization."""
    duration_ms = max(0, int(params.get("duration_ms", 100)))
    label = str(params.get("label", "work"))
    value = params.get("value")

    def work(*inputs: Any) -> Any:
        if duration_ms > 0:
            time.sleep(duration_ms / 1000.0)
        if value is not None:
            return value
        if not inputs:
            return f"{label}:ok"
        joined = ", ".join(str(x) for x in inputs)
        return f"{label}({joined})"

    return work


@register_kind("transform")
def make_transform(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Transform upstream output(s) using a named pure operation."""
    op = str(params.get("op", "summary"))
    duration_ms = max(0, int(params.get("duration_ms", 60)))
    prefix = str(params.get("prefix", ""))

    def transform(*inputs: Any) -> Any:
        if duration_ms > 0:
            time.sleep(duration_ms / 1000.0)
        first = inputs[0] if inputs else ""
        if op == "upper":
            return str(first).upper()
        if op == "prefix":
            return f"{prefix}{first}"
        if op == "count_items":
            if isinstance(first, (list, dict, tuple, set, str)):
                return len(first)
            return len(inputs)
        return f"transformed[{len(inputs)}]: {first}"

    return transform


@register_kind("combine")
def make_combine(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Combine multiple upstream branch outputs into one readable summary."""
    label = str(params.get("label", "combine"))
    separator = str(params.get("separator", " | "))
    duration_ms = max(0, int(params.get("duration_ms", 60)))

    def combine(*inputs: Any) -> str:
        if duration_ms > 0:
            time.sleep(duration_ms / 1000.0)
        parts = [str(item) for item in inputs]
        return f"{label}: " + separator.join(parts)

    return combine


@register_kind("flaky")
def make_flaky(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Fail the first N attempts then succeed, for demonstrating retries."""
    fail_times = max(0, int(params.get("fail_times", 1)))
    duration_ms = max(0, int(params.get("duration_ms", 70)))
    message = str(params.get("message", "transient failure"))
    lock = threading.Lock()
    attempts = {"count": 0}

    def flaky(*inputs: Any) -> str:
        if duration_ms > 0:
            time.sleep(duration_ms / 1000.0)
        with lock:
            attempts["count"] += 1
            current = attempts["count"]
        if current <= fail_times:
            raise RuntimeError(f"{message} (attempt {current}/{fail_times})")
        suffix = f" from {len(inputs)} input(s)" if inputs else ""
        return f"recovered on attempt {current}{suffix}"

    return flaky


@register_kind("fail")
def make_fail(params: Mapping[str, Any]) -> Callable[..., Any]:
    """Controlled failure node for demonstrating skip propagation and isolation."""
    duration_ms = max(0, int(params.get("duration_ms", 60)))
    message = str(params.get("message", "injected node failure"))

    def fail(*inputs: Any) -> Any:
        del inputs
        if duration_ms > 0:
            time.sleep(duration_ms / 1000.0)
        raise RuntimeError(message)

    return fail
