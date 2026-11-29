"""The dagx command line (design-patterns/facade: one call surface over
loader, engine and dashboard).

    dagx validate <pipeline.yaml>       check a pipeline (cycles name the cycle)
    dagx run <pipeline.yaml>            run it and print the leaf outputs
    dagx timeline <run-id>              timeline of a run on the dashboard
    dagx cancel <run-id>                cancel a run on the dashboard
    dagx serve                          the live dashboard

Exit codes (day-02: clear error semantics): 0 ok, 1 pipeline or run
error, 2 usage.
"""

from __future__ import annotations

import argparse
import sys
import urllib.error
import urllib.request
from typing import List, Optional

from dagx.events import EventLog
from dagx.product import (
    builtin_kinds,  # noqa: F401 - registering the kinds is the point
    dashboard,
    loader,
)
from dagx.scheduler import NodeFailed, run_once


def _leaf_outputs(graph, result) -> None:
    """Print every leaf node's output (a pipeline's final answers)."""
    used = set()
    for node in graph.nodes().values():
        used.update(node.deps)
    for node_id in graph.topological_order():
        if node_id not in used:
            print(result.results[node_id].output)


def _http(url: str, data: Optional[bytes] = None) -> str:
    request = urllib.request.Request(
        url, data=data, method="POST" if data is not None else "GET"
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read().decode("utf-8")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="dagx", description="the DAG task executor")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("validate", help="check a pipeline file")
    p.add_argument("pipeline")

    p = sub.add_parser("run", help="run a pipeline and print the leaf outputs")
    p.add_argument("pipeline")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--run-id", default="")
    p.add_argument("--timeline", action="store_true", help="print the timeline too")

    p = sub.add_parser("timeline", help="timeline of a run on the dashboard")
    p.add_argument("run_id")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)

    p = sub.add_parser("cancel", help="cancel a run on the dashboard")
    p.add_argument("run_id")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)

    p = sub.add_parser("serve", help="the live dashboard")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--workers", type=int, default=4)

    args = parser.parse_args(argv)

    if args.command == "validate":
        try:
            graph, name = loader.load_pipeline(args.pipeline)
        except Exception as exc:  # noqa: BLE001 - report the error, exit 1
            print(f"error: {exc}", file=sys.stderr)
            return 1
        print(f"ok: {name} ({len(graph)} nodes)")
        return 0

    if args.command == "run":
        try:
            graph, name = loader.load_pipeline(args.pipeline)
        except Exception as exc:  # noqa: BLE001
            print(f"error: {exc}", file=sys.stderr)
            return 1
        log = EventLog()
        run_id = args.run_id or name
        try:
            result = run_once(graph, workers=args.workers, log=log, run_id=run_id)
        except NodeFailed as failed:
            log.close()
            print(f"node failed: {failed.node}", file=sys.stderr)
            return 1
        _leaf_outputs(graph, result)
        log.close()  # drains the owner, so the timeline is complete
        if args.timeline:
            print()
            print(log.timeline(run_id))
        return 0

    base = f"http://{args.host}:{args.port}"

    if args.command == "timeline":
        try:
            print(_http(f"{base}/timeline/{args.run_id}"))
        except (urllib.error.URLError, OSError) as exc:
            print(f"error: no dagx serve running at {base} ({exc})", file=sys.stderr)
            return 1
        return 0

    if args.command == "cancel":
        try:
            print(_http(f"{base}/cancel/{args.run_id}", data=b""))
        except (urllib.error.URLError, OSError) as exc:
            print(f"error: no dagx serve running at {base} ({exc})", file=sys.stderr)
            return 1
        return 0

    # serve
    server, board, thread = dashboard.create_server(args.host, args.port,
                                                    workers=args.workers)
    print(f"dashboard on http://{args.host}:{args.port}")
    try:
        while thread.is_alive():
            thread.join(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        board.shutdown()
    return 0
