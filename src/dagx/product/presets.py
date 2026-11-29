"""Built-in runnable demo presets for the dagx studio and CLI.

Each preset reads from examples/*.yaml so the CLI (`dagx run`) and the
browser studio always demonstrate the exact same pipeline definitions.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

_EXAMPLES_DIR = Path(__file__).resolve().parents[3] / "examples"

_PRESET_META: List[Dict[str, str]] = [
    {
        "id": "log-analysis",
        "file": "log_analysis.yaml",
        "title": "Log Analysis (8 Files)",
        "category": "success",
        "summary": (
            "The projects.md flagship pipeline: 8 parallel log branches "
            "(read -> parse -> count) converging into merge -> top10 -> report."
        ),
    },
    {
        "id": "diamond-race",
        "file": "diamond_race.yaml",
        "title": "Diamond Fan-Out & Join",
        "category": "concurrency",
        "summary": (
            "4 concurrent shards finishing together at one join, proving "
            "last-finisher-wins exactly-once scheduling across workers."
        ),
    },
    {
        "id": "failure-isolation",
        "file": "failure_isolation.yaml",
        "title": "Failure & Skip Isolation",
        "category": "failure",
        "summary": (
            "One branch fails with HTTP 503; its downstream nodes are marked "
            "SKIPPED while the independent branch finishes cleanly."
        ),
    },
    {
        "id": "retry-recovery",
        "file": "retry_recovery.yaml",
        "title": "Flaky Retry Recovery",
        "category": "retry",
        "summary": (
            "A flaky upstream node fails twice and recovers on attempt 3 "
            "using retry=2, unblocking the downstream join."
        ),
    },
    {
        "id": "cyclic-invalid",
        "file": "cyclic_invalid.yaml",
        "title": "Cycle Detection (Invalid)",
        "category": "validation",
        "summary": (
            "Intentional cycle (extract -> transform -> load -> extract) to "
            "demonstrate FR-2 validation rejecting and naming the exact cycle."
        ),
    },
]


def list_presets() -> List[Dict[str, Any]]:
    """Return every built-in preset with its YAML text loaded from disk."""
    items: List[Dict[str, Any]] = []
    for meta in _PRESET_META:
        path = _EXAMPLES_DIR / meta["file"]
        yaml_text = path.read_text(encoding="utf-8") if path.is_file() else ""
        items.append(
            {
                "id": meta["id"],
                "title": meta["title"],
                "category": meta["category"],
                "summary": meta["summary"],
                "yaml": yaml_text,
            }
        )
    return items
