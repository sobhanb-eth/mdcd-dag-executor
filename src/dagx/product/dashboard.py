"""The dashboard: local web studio and JSON API over live DAG runs
(day-06: "a web app grows: start simple, grow step by step").

One process serves the compiled static React 19 Studio bundle from
``src/dagx/product/web/`` (built from ``studio/`` with Vite, served offline
with no Node.js runtime) plus a structured JSON API; no external services
(the course rule). The Board acts as a Facade (day-01) owning the Executor
pool(s), the single-owner EventLog, and the run registry. HTTP handler
threads only call Board methods.

Legacy routes (preserved for CLI and backward compatibility):
    GET  /                       compiled React 19 studio entry (web/index.html)
    GET  /static/<path>          built JS, CSS, self-hosted fonts, and official logos
    GET  /state                  JSON: runs, per-node states, stats
    GET  /timeline/<id>          plain-text timeline for one run
    POST /run                    body = pipeline YAML, starts a run (202)
    POST /cancel/<id>            cancel one run

Structured Studio API:
    GET  /api/kinds              registered node kinds + default params
    GET  /api/presets            built-in runnable demo pipelines
    POST /api/validate           validate YAML or graph JSON (cycles named)
    GET  /api/runs               list runs with metrics
    POST /api/runs               start a run with workers + strategy options
    GET  /api/runs/<id>          full run detail, previews, outputs, graph
    GET  /api/runs/<id>/events   ordered Event telemetry (worker, attempt, error)
    GET  /api/runs/<id>/verify   live 5-invariant verification report
    POST /api/runs/<id>/cancel   cancel one run

Contracts in day-02 form on Board methods. Module invariant: one Board
owns all Executors, the EventLog, and the run registry; shutdown() joins
every pool and closes the log.
"""

from __future__ import annotations

import json
import mimetypes
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from dagx.contracts import (
    ContractViolation,
    TraceEvent,
    check_no_double_run,
    check_no_downstream_after_failure,
    check_no_start_after_cancel,
    check_start_after_parents,
)
from dagx.events import EventKind, EventLog
from dagx.executor import Executor, Future, RunCancelled, RunShutdown
from dagx.graph import CycleError, Graph, GraphError, build_edges
from dagx.model import RELEASED, NodeId, Outcome
from dagx.product import builtin_kinds, loader, presets, yamlmini
from dagx.scheduler import NodeFailed, RunResult, assert_terminal_states
from dagx.strategy import compute_critical_path, compute_remaining_heights, make_strategy

_WEB_DIR = Path(__file__).resolve().parent / "web"

_CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".map": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".woff2": "font/woff2",
    ".woff": "font/woff",
}

_EVENT_TO_TRACE = {
    EventKind.NODE_STARTED: "started",
    EventKind.NODE_SUCCEEDED: "succeeded",
    EventKind.NODE_FAILED: "failed",
    EventKind.NODE_SKIPPED: "skipped",
    EventKind.NODE_CANCELLED: "cancelled",
}


def _load_web_asset(rel_path: str) -> Optional[Tuple[bytes, str]]:
    """Read a static file under src/dagx/product/web safely (no traversal)."""
    clean = rel_path.lstrip("/")
    if not clean:
        clean = "index.html"
    candidate = (_WEB_DIR / clean).resolve()
    try:
        candidate.relative_to(_WEB_DIR.resolve())
    except ValueError:
        return None
    if not candidate.is_file():
        return None
    ctype = (
        _CONTENT_TYPES.get(candidate.suffix.lower())
        or mimetypes.guess_type(candidate.name)[0]
        or "application/octet-stream"
    )
    return candidate.read_bytes(), ctype


def _yaml_scalar(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value)
    if not text or any(ch in text for ch in (":", "#", "[", "]", ",", '"', "'", "\n")):
        escaped = text.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    return text


def doc_to_yaml(doc: Dict[str, Any]) -> str:
    """Serialize a structured pipeline dict into the yamlmini subset."""
    lines = [f"name: {_yaml_scalar(doc.get('name') or 'pipeline')}", "nodes:"]
    for spec in doc.get("nodes") or []:
        lines.append(f"  - name: {_yaml_scalar(spec.get('name', ''))}")
        lines.append(f"    kind: {_yaml_scalar(spec.get('kind', 'work'))}")
        deps = spec.get("depends_on") or []
        if deps:
            dep_str = ", ".join(_yaml_scalar(d) for d in deps)
            lines.append(f"    depends_on: [{dep_str}]")
        retry = int(spec.get("retry") or 0)
        if retry > 0:
            lines.append(f"    retry: {retry}")
        params = spec.get("params") or {}
        if isinstance(params, dict) and params:
            lines.append("    params:")
            for k, v in params.items():
                lines.append(f"      {k}: {_yaml_scalar(v)}")
    return "\n".join(lines) + "\n"


def _compute_layers(graph: Graph) -> Dict[str, int]:
    """Longest-distance-from-root topological layer for clean left-to-right layout."""
    nodes = graph.nodes()
    layers: Dict[NodeId, int] = {}
    for nid in graph.topological_order():
        deps = nodes[nid].deps
        layers[nid] = 0 if not deps else 1 + max(layers[d] for d in deps)
    return {str(k): v for k, v in layers.items()}


def _describe_doc(doc: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], List[List[str]]]:
    nodes_out: List[Dict[str, Any]] = []
    edges: List[List[str]] = []
    for spec in doc.get("nodes") or []:
        if not isinstance(spec, dict):
            continue
        name = str(spec.get("name") or "")
        deps = [str(d) for d in (spec.get("depends_on") or [])]
        nodes_out.append(
            {
                "name": name,
                "kind": str(spec.get("kind") or ""),
                "depends_on": deps,
                "retry": int(spec.get("retry") or 0),
                "params": dict(spec.get("params") or {}),
            }
        )
        for dep in deps:
            edges.append([dep, name])
    return nodes_out, edges


def validate_pipeline_payload(
    *,
    yaml_text: Optional[str] = None,
    graph_doc: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Parse and validate a pipeline without executing it.

    Returns topological layers and critical path on success, or typed error
    details (including the exact cycle node list on CycleError).
    """
    try:
        if graph_doc is not None:
            doc = graph_doc
            yaml_out = doc_to_yaml(doc)
        elif yaml_text is not None:
            parsed = yamlmini.loads(yaml_text)
            if not isinstance(parsed, dict):
                raise ValueError("pipeline document must be a YAML mapping")
            doc = parsed
            yaml_out = yaml_text
        else:
            raise ValueError("provide either 'yaml' or 'graph'")
    except Exception as exc:  # noqa: BLE001
        return {
            "valid": False,
            "error_type": type(exc).__name__,
            "error": str(exc),
            "cycle": [],
            "nodes": [],
            "edges": [],
            "critical_path": [],
        }

    raw_nodes, raw_edges = _describe_doc(doc)
    try:
        graph, name = loader.build_graph(doc)
        graph.validate()
    except CycleError as exc:
        return {
            "valid": False,
            "name": str(doc.get("name") or "pipeline"),
            "error_type": "CycleError",
            "error": str(exc),
            "cycle": [str(n) for n in exc.cycle],
            "nodes": raw_nodes,
            "edges": raw_edges,
            "critical_path": [],
            "yaml": yaml_out,
        }
    except (GraphError, loader.UnknownNodeKindError, ValueError) as exc:
        return {
            "valid": False,
            "name": str(doc.get("name") or "pipeline"),
            "error_type": type(exc).__name__,
            "error": str(exc),
            "cycle": [],
            "nodes": raw_nodes,
            "edges": raw_edges,
            "critical_path": [],
            "yaml": yaml_out,
        }

    layers = _compute_layers(graph)
    heights = compute_remaining_heights(graph)
    crit = [str(n) for n in compute_critical_path(graph)]
    crit_set = set(crit)
    children = build_edges({nid: n.deps for nid, n in graph.nodes().items()})
    enriched_nodes = []
    for item in raw_nodes:
        nid = NodeId(item["name"])
        enriched_nodes.append(
            {
                **item,
                "layer": layers.get(item["name"], 0),
                "height": heights.get(nid, 1),
                "is_leaf": not bool(children.get(nid)),
                "on_critical_path": item["name"] in crit_set,
                "downstream_count": _count_downstream(nid, children),
            }
        )
    return {
        "valid": True,
        "name": name,
        "nodes": enriched_nodes,
        "edges": raw_edges,
        "critical_path": crit,
        "yaml": yaml_out,
    }


def _count_downstream(start: NodeId, children: Dict[NodeId, List[NodeId]]) -> int:
    seen = set()
    stack = list(children.get(start, ()))
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        stack.extend(children.get(cur, ()))
    return len(seen)


class Board:
    """The dashboard's brain: runs, live state, telemetry, verification, stats.

    Precondition (caller): HTTP handler threads call these methods only.
    Postcondition (callee): run() returns a run id at once (runs execute
    on the pool); state() and run_detail() return consistent snapshots.
    Invariant: the registry is guarded by one lock; all spawned Executor
    pools are closed and joined in shutdown().
    Checked by: callee and the tests.
    """

    def __init__(self, workers: int = 4, strategy_name: str = "fair") -> None:
        self.workers = workers
        self.default_strategy = strategy_name
        self.log = EventLog(capacity=16_384)
        self.executor = Executor(
            workers=workers,
            log=self.log,
            strategy=make_strategy(strategy_name),
        )
        self._pools: Dict[Tuple[int, str], Executor] = {
            (workers, self.executor.strategy_name): self.executor
        }
        self._lock = threading.Lock()
        self._runs: Dict[str, Dict[str, Any]] = {}
        self._futures: Dict[str, Future] = {}
        self._executors_by_run: Dict[str, Executor] = {}
        self._seq = 0
        self._started_at = time.time()
        self._done_nodes = 0
        self.log.attach(self._on_event)

    def _get_pool(self, workers: int, strategy_name: str) -> Executor:
        w = max(1, min(16, int(workers)))
        strat = make_strategy(strategy_name)
        key = (w, strat.name)
        with self._lock:
            pool = self._pools.get(key)
            if pool is None:
                pool = Executor(workers=w, log=self.log, strategy=strat)
                self._pools[key] = pool
            return pool

    def _on_event(self, event) -> None:
        """Observer on the log owner thread: fold node events into live state."""
        with self._lock:
            run = self._runs.get(event.run_id)
            if run is None:
                return
            if event.kind == EventKind.GRAPH_FINISHED:
                run["finished_at"] = event.at
                return
            if event.node is None:
                return
            name = str(event.node)
            state = {
                EventKind.NODE_SCHEDULED: "ready",
                EventKind.NODE_STARTED: "running",
                EventKind.NODE_SUCCEEDED: "succeeded",
                EventKind.NODE_FAILED: "failed",
                EventKind.NODE_SKIPPED: "skipped",
                EventKind.NODE_CANCELLED: "cancelled",
            }.get(event.kind)
            if state is not None:
                run["nodes"][name] = state
                meta = run["node_runtime"].setdefault(
                    name,
                    {
                        "worker": "",
                        "attempts": 0,
                        "error": "",
                        "started_at": None,
                        "ended_at": None,
                    },
                )
                if event.worker:
                    meta["worker"] = event.worker
                if event.attempt:
                    meta["attempts"] = max(meta["attempts"], event.attempt)
                if event.error:
                    meta["error"] = event.error
                if event.kind == EventKind.NODE_STARTED and meta["started_at"] is None:
                    meta["started_at"] = event.at
                if state in ("succeeded", "failed", "skipped", "cancelled"):
                    meta["ended_at"] = event.at
                    self._done_nodes += 1

    @staticmethod
    def _final_status_and_report(future: Future) -> Tuple[str, Optional[RunResult], str]:
        try:
            res = future.result(timeout=0)
            return "done", res, ""
        except RunCancelled as exc:
            return "cancelled", exc.result, str(exc)
        except RunShutdown as exc:
            return "cancelled", exc.result, str(exc)
        except NodeFailed as exc:
            if exc.__cause__:
                cause = f"{type(exc.__cause__).__name__}: {exc.__cause__}"
            else:
                cause = str(exc)
            return "failed", exc.result, cause
        except Exception as exc:  # noqa: BLE001
            return "failed", None, str(exc)

    def run(
        self,
        yaml_text: str,
        name_hint: str = "",
        *,
        workers: Optional[int] = None,
        strategy: Optional[str] = None,
        retain_intermediate_outputs: bool = False,
    ) -> str:
        """Start one pipeline from YAML text; returns its run id."""
        doc = yamlmini.loads(yaml_text)
        if not isinstance(doc, dict):
            raise ValueError("pipeline must be a YAML mapping")
        return self.run_doc(
            doc,
            yaml_text=yaml_text,
            name_hint=name_hint,
            workers=workers,
            strategy=strategy,
            retain_intermediate_outputs=retain_intermediate_outputs,
        )

    def run_doc(
        self,
        doc: Dict[str, Any],
        *,
        yaml_text: Optional[str] = None,
        name_hint: str = "",
        workers: Optional[int] = None,
        strategy: Optional[str] = None,
        retain_intermediate_outputs: bool = False,
    ) -> str:
        """Start one pipeline from a parsed document; returns its run id."""
        graph, name = loader.build_graph(doc)
        graph.validate()
        yaml_source = yaml_text if yaml_text is not None else doc_to_yaml(doc)
        pool = (
            self.executor
            if workers is None and strategy is None
            else self._get_pool(
                workers if workers is not None else self.workers,
                strategy or self.default_strategy,
            )
        )
        raw_nodes, raw_edges = _describe_doc(doc)
        layers = _compute_layers(graph)
        heights = compute_remaining_heights(graph)
        crit = [str(n) for n in compute_critical_path(graph)]
        children = build_edges({nid: n.deps for nid, n in graph.nodes().items()})
        used = {dep for node in graph.nodes().values() for dep in node.deps}
        leaves = [str(n) for n in graph.topological_order() if n not in used]
        deps_map = {nid: node.deps for nid, node in graph.nodes().items()}
        node_specs = {}
        for item in raw_nodes:
            nid = NodeId(item["name"])
            node_specs[item["name"]] = {
                **item,
                "layer": layers.get(item["name"], 0),
                "height": heights.get(nid, 1),
                "is_leaf": item["name"] in leaves,
                "on_critical_path": item["name"] in crit,
                "downstream_count": _count_downstream(nid, children),
            }
        with self._lock:
            run_id = f"{name_hint or name}-{self._seq}"
            self._seq += 1
            self._runs[run_id] = {
                "id": run_id,
                "name": name,
                "nodes": {n["name"]: "pending" for n in raw_nodes},
                "node_specs": node_specs,
                "node_runtime": {},
                "edges": raw_edges,
                "leaves": leaves,
                "critical_path": crit,
                "deps_map": deps_map,
                "yaml": yaml_source,
                "workers": pool.workers,
                "strategy": pool.strategy_name,
                "started_at": time.time(),
                "finished_at": None,
            }
        future = pool.run(
            graph,
            run_id=run_id,
            retain_intermediate_outputs=retain_intermediate_outputs,
        )
        with self._lock:
            self._futures[run_id] = future
            self._executors_by_run[run_id] = pool
        return run_id

    def cancel(self, run_id: str) -> bool:
        """Cancel one run."""
        with self._lock:
            future = self._futures.get(run_id)
            pool = self._executors_by_run.get(run_id, self.executor)
        if future is None:
            return False
        return pool.cancel(future)

    def state(self) -> Dict[str, Any]:
        """Legacy /state snapshot (kept compatible with CLI and HTTP clients)."""
        with self._lock:
            runs = []
            for rid, info in self._runs.items():
                future = self._futures.get(rid)
                status = "running"
                report = None
                if future is not None and future.done():
                    status, report, _ = self._final_status_and_report(future)
                entry: Dict[str, Any] = {
                    "id": rid,
                    "status": status,
                    "nodes": dict(info["nodes"]),
                }
                if status == "done" and report is not None:
                    entry["outputs"] = {
                        leaf: str(report.results[NodeId(leaf)].output)
                        for leaf in info.get("leaves", [])
                        if NodeId(leaf) in report.results
                    }
                runs.append(entry)
            done = self._done_nodes
        elapsed = max(time.time() - self._started_at, 1e-9)
        running = sum(1 for r in runs for s in r["nodes"].values() if s == "running")
        return {
            "runs": runs,
            "stats": {
                "events": len(self.log.events()),
                "dropped": self.log.dropped(),
                "throughput_per_s": done / elapsed,
                "workers": self.workers,
                "workers_busy": min(running, self.workers),
            },
        }

    def list_runs(self) -> List[Dict[str, Any]]:
        """Structured run summaries for the studio sidebar."""
        with self._lock:
            items = list(self._runs.items())
            futures = dict(self._futures)
        out: List[Dict[str, Any]] = []
        for rid, info in reversed(items):
            future = futures.get(rid)
            status = "running"
            report = None
            error_msg = ""
            if future is not None and future.done():
                status, report, error_msg = self._final_status_and_report(future)
            nodes_state = dict(info["nodes"])
            if report is not None:
                for nid, st in report.states.items():
                    nodes_state[str(nid)] = st.name.lower()
            counts: Dict[str, int] = {}
            for st_name in nodes_state.values():
                counts[st_name] = counts.get(st_name, 0) + 1
            ended = info.get("finished_at")
            duration_ms = (
                round(max(0.0, (ended - info["started_at"]) * 1000.0), 1)
                if ended is not None
                else round(max(0.0, (time.time() - info["started_at"]) * 1000.0), 1)
            )
            out.append(
                {
                    "id": rid,
                    "name": info["name"],
                    "status": status,
                    "workers": info["workers"],
                    "strategy": info["strategy"],
                    "total_nodes": len(nodes_state),
                    "counts": counts,
                    "released_outputs": report.released_outputs if report is not None else 0,
                    "duration_ms": duration_ms,
                    "error": error_msg,
                }
            )
        return out

    def run_detail(self, run_id: str) -> Optional[Dict[str, Any]]:
        """Full structured snapshot of one run for the DAG canvas and inspector."""
        with self._lock:
            info = self._runs.get(run_id)
            if info is None:
                return None
            future = self._futures.get(run_id)
            nodes_live = dict(info["nodes"])
            runtime_copy = {k: dict(v) for k, v in info["node_runtime"].items()}
            specs_copy = {k: dict(v) for k, v in info["node_specs"].items()}
            edges = list(info["edges"])
            leaves = list(info["leaves"])
            crit = list(info["critical_path"])
            yaml_src = info["yaml"]
            workers = info["workers"]
            strategy = info["strategy"]
            started_at = info["started_at"]
            finished_at = info["finished_at"]
            name = info["name"]

        status = "running"
        report = None
        error_msg = ""
        if future is not None and future.done():
            status, report, error_msg = self._final_status_and_report(future)

        nodes_detail: List[Dict[str, Any]] = []
        outputs: Dict[str, str] = {}
        for node_name, spec in specs_copy.items():
            nid = NodeId(node_name)
            rt = runtime_copy.get(node_name, {})
            st_name = nodes_live.get(node_name, "pending")
            preview = ""
            output_text = ""
            released = False
            node_error = rt.get("error", "")
            attempts = rt.get("attempts", 0)
            if report is not None:
                if nid in report.states:
                    st_name = report.states[nid].name.lower()
                if nid in report.runs:
                    attempts = report.runs[nid]
                tr = report.results.get(nid)
                if tr is not None:
                    released = tr.released
                    preview = tr.preview or report.previews.get(nid, "")
                    if tr.outcome is Outcome.OUTPUT:
                        if tr.released or tr.output is RELEASED:
                            output_text = preview
                        else:
                            output_text = str(tr.output)
                            if node_name in leaves:
                                outputs[node_name] = output_text
                    elif tr.outcome is Outcome.ERROR and tr.error is not None:
                        node_error = f"{type(tr.error).__name__}: {tr.error}"
            duration_ms = None
            if rt.get("started_at") is not None and rt.get("ended_at") is not None:
                duration_ms = round(max(0.0, (rt["ended_at"] - rt["started_at"]) * 1000.0), 1)
            nodes_detail.append(
                {
                    **spec,
                    "state": st_name,
                    "worker": rt.get("worker", ""),
                    "attempts": attempts,
                    "duration_ms": duration_ms,
                    "preview": preview,
                    "output": output_text,
                    "released": released,
                    "error": node_error,
                }
            )

        ended = finished_at if finished_at is not None else time.time()
        return {
            "id": run_id,
            "name": name,
            "status": status,
            "error": error_msg,
            "workers": workers,
            "strategy": strategy,
            "duration_ms": round(max(0.0, (ended - started_at) * 1000.0), 1),
            "released_outputs": report.released_outputs if report is not None else 0,
            "nodes": nodes_detail,
            "edges": edges,
            "leaves": leaves,
            "critical_path": crit,
            "outputs": outputs,
            "yaml": yaml_src,
        }

    def run_events(self, run_id: str) -> Optional[Dict[str, Any]]:
        """Ordered telemetry event list for swimlanes and replay scrubber."""
        with self._lock:
            if run_id not in self._runs:
                return None
        events = self.log.events(run_id)
        base = min((e.at for e in events), default=0.0)
        rows = [
            {
                "seq": e.seq,
                "at": e.at,
                "offset_ms": round(max(0.0, (e.at - base) * 1000.0), 2),
                "kind": e.kind,
                "node": str(e.node) if e.node is not None else None,
                "worker": e.worker,
                "attempt": e.attempt,
                "error": e.error,
                "note": e.note,
            }
            for e in events
        ]
        workers = sorted({r["worker"] for r in rows if r["worker"]})
        return {
            "run_id": run_id,
            "total_events": len(rows),
            "dropped_events": self.log.dropped(),
            "workers": workers,
            "events": rows,
        }

    def verify_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        """Evaluate every day-02 never-happen invariant against this run."""
        with self._lock:
            info = self._runs.get(run_id)
            if info is None:
                return None
            deps = dict(info["deps_map"])
            future = self._futures.get(run_id)

        events = self.log.events(run_id)
        trace = [
            TraceEvent(kind=_EVENT_TO_TRACE[e.kind], node=e.node, at=e.seq)
            for e in events
            if e.node is not None and e.kind in _EVENT_TO_TRACE
        ]

        checks_spec = [
            ("no_double_run", "No node runs twice (exactly-once)", check_no_double_run),
            (
                "start_after_parents",
                "Every node starts after all parents succeeded",
                check_start_after_parents,
            ),
            (
                "no_downstream_after_failure",
                "No downstream node runs after a parent fails",
                check_no_downstream_after_failure,
            ),
            (
                "no_start_after_cancel",
                "No unstarted node starts after cancellation",
                check_no_start_after_cancel,
            ),
        ]
        results = []
        all_ok = True
        for key, label, fn in checks_spec:
            try:
                fn(trace, deps)
                results.append({"id": key, "label": label, "passed": True, "detail": "verified"})
            except ContractViolation as exc:
                all_ok = False
                results.append({"id": key, "label": label, "passed": False, "detail": str(exc)})

        released_outputs = 0
        if future is not None and future.done():
            _, report, _ = self._final_status_and_report(future)
            if report is not None:
                released_outputs = report.released_outputs
                try:
                    assert_terminal_states(report.results, report.states)
                    results.append(
                        {
                            "id": "terminal_states",
                            "label": "Every node reached one consistent terminal state",
                            "passed": True,
                            "detail": f"{len(report.results)} nodes verified",
                        }
                    )
                except ContractViolation as exc:
                    all_ok = False
                    results.append(
                        {
                            "id": "terminal_states",
                            "label": "Every node reached one consistent terminal state",
                            "passed": False,
                            "detail": str(exc),
                        }
                    )
        else:
            results.append(
                {
                    "id": "terminal_states",
                    "label": "Every node reached one consistent terminal state",
                    "passed": True,
                    "detail": "run in progress",
                }
            )

        return {
            "run_id": run_id,
            "all_passed": all_ok,
            "checked_events": len(trace),
            "dropped_events": self.log.dropped(),
            "released_outputs": released_outputs,
            "checks": results,
        }

    def timeline(self, run_id: str) -> Optional[str]:
        with self._lock:
            if run_id not in self._runs:
                return None
        return self.log.timeline(run_id)

    def shutdown(self) -> None:
        with self._lock:
            pools = list(self._pools.values())
            self._pools.clear()
        for pool in pools:
            pool.shutdown()
        self.log.close()


class _Handler(BaseHTTPRequestHandler):
    board: Board  # set by create_server()

    def log_message(self, fmt, *args):  # quiet server, one process rule
        del fmt, args

    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code: int, payload: Any) -> None:
        body = json.dumps(payload).encode("utf-8")
        self._send(code, body, "application/json; charset=utf-8")

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length else b""

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        path = urlparse(self.path).path
        if path == "/":
            asset = _load_web_asset("index.html")
            if asset is None:
                self._send(404, b"index missing", "text/plain")
            else:
                self._send(200, asset[0], asset[1])
            return
        if path.startswith("/static/"):
            asset = _load_web_asset(path[len("/static/"):])
            if asset is None:
                self._send(404, b"asset not found", "text/plain")
            else:
                self._send(200, asset[0], asset[1])
            return
        if path == "/state":
            self._send_json(200, self.board.state())
            return
        if path.startswith("/timeline/"):
            text = self.board.timeline(path[len("/timeline/"):])
            if text is None:
                self._send(404, b"no such run", "text/plain")
            else:
                self._send(200, text.encode("utf-8"), "text/plain; charset=utf-8")
            return
        if path == "/api/kinds":
            self._send_json(200, {"kinds": builtin_kinds.describe_kinds()})
            return
        if path == "/api/presets":
            self._send_json(200, {"presets": presets.list_presets()})
            return
        if path == "/api/runs":
            self._send_json(
                200,
                {"runs": self.board.list_runs(), "stats": self.board.state()["stats"]},
            )
            return
        if path.startswith("/api/runs/"):
            rest = path[len("/api/runs/"):]
            if rest.endswith("/events"):
                rid = rest[: -len("/events")]
                data = self.board.run_events(rid)
                if data is None:
                    self._send_json(404, {"error": "no such run"})
                else:
                    self._send_json(200, data)
                return
            if rest.endswith("/verify"):
                rid = rest[: -len("/verify")]
                data = self.board.verify_run(rid)
                if data is None:
                    self._send_json(404, {"error": "no such run"})
                else:
                    self._send_json(200, data)
                return
            data = self.board.run_detail(rest)
            if data is None:
                self._send_json(404, {"error": "no such run"})
            else:
                self._send_json(200, data)
            return
        self._send(404, b"not found", "text/plain")

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        path = urlparse(self.path).path
        raw = self._read_body()
        if path == "/run":
            try:
                run_id = self.board.run(raw.decode("utf-8"))
            except Exception as exc:  # noqa: BLE001 - report as bad request
                self._send(400, str(exc).encode("utf-8"), "text/plain")
                return
            self._send_json(202, {"run_id": run_id})
            return
        if path.startswith("/cancel/"):
            ok = self.board.cancel(path[len("/cancel/"):])
            self._send_json(200, {"cancelled": ok})
            return
        if path == "/api/validate":
            try:
                text = raw.decode("utf-8")
                if text.lstrip().startswith("{"):
                    data = json.loads(text)
                    res = validate_pipeline_payload(
                        yaml_text=data.get("yaml"),
                        graph_doc=data.get("graph"),
                    )
                else:
                    res = validate_pipeline_payload(yaml_text=text)
            except Exception as exc:  # noqa: BLE001
                self._send_json(400, {"valid": False, "error": str(exc)})
                return
            self._send_json(200, res)
            return
        if path == "/api/runs":
            try:
                data = json.loads(raw.decode("utf-8"))
                workers = data.get("workers")
                strategy = data.get("strategy")
                name_hint = str(data.get("name_hint") or "")
                retain = bool(data.get("retain_intermediate_outputs", False))
                if "graph" in data and data["graph"] is not None:
                    run_id = self.board.run_doc(
                        data["graph"],
                        name_hint=name_hint,
                        workers=workers,
                        strategy=strategy,
                        retain_intermediate_outputs=retain,
                    )
                else:
                    run_id = self.board.run(
                        str(data.get("yaml") or ""),
                        name_hint=name_hint,
                        workers=workers,
                        strategy=strategy,
                        retain_intermediate_outputs=retain,
                    )
            except Exception as exc:  # noqa: BLE001
                self._send_json(400, {"error": str(exc), "error_type": type(exc).__name__})
                return
            self._send_json(202, {"run_id": run_id})
            return
        if path.startswith("/api/runs/") and path.endswith("/cancel"):
            rid = path[len("/api/runs/"): -len("/cancel")]
            ok = self.board.cancel(rid)
            self._send_json(200, {"cancelled": ok})
            return
        self._send(404, b"not found", "text/plain")


def create_server(
    host: str = "127.0.0.1",
    port: int = 8765,
    workers: int = 4,
    strategy: str = "fair",
) -> tuple:
    """Start the dashboard server in the background.

    Postcondition (callee): returns (server, board, thread); the server
    answers on host:port; board.shutdown() + server.shutdown() stop it.
    Checked by: callee and the tests.
    """
    board = Board(workers=workers, strategy_name=strategy)
    handler = type("BoardHandler", (_Handler,), {"board": board})
    server = ThreadingHTTPServer((host, port), handler)
    thread = threading.Thread(target=server.serve_forever, name="dagx-dashboard")
    thread.daemon = True
    thread.start()
    return server, board, thread
