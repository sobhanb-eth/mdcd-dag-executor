"""End-to-end HTTP and web interface asset tests for dagx Studio."""

from __future__ import annotations

import json
import re
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Tuple

import pytest

from dagx.contracts import check_no_leaked_threads
from dagx.product import dashboard


def _req(base: str, path: str, payload: Any = None, raw: bytes | None = None) -> Tuple[int, Any]:
    data = raw
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    method = "POST" if data is not None else "GET"
    request = urllib.request.Request(f"{base}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=10) as resp:
            ctype = resp.headers.get("Content-Type", "")
            body = resp.read()
            if "application/json" in ctype:
                return resp.status, json.loads(body.decode("utf-8"))
            return resp.status, body
    except urllib.error.HTTPError as err:
        return err.code, err.read()


def _wait_terminal(base: str, run_id: str, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        code, data = _req(base, f"/api/runs/{run_id}")
        assert code == 200
        if data["status"] != "running":
            return data
        time.sleep(0.03)
    raise AssertionError(f"run {run_id} did not finish within {timeout}s")


@pytest.fixture()
def live_studio():
    before_threads = [t.ident for t in threading.enumerate() if t.ident is not None]
    server, board, _thread = dashboard.create_server("127.0.0.1", 0, workers=4)
    port = server.server_address[1]
    base = f"http://127.0.0.1:{port}"
    try:
        yield base, board
    finally:
        server.shutdown()
        server.server_close()
        board.shutdown()
        time.sleep(0.05)
        after_threads = [t.ident for t in threading.enumerate() if t.ident is not None]
        check_no_leaked_threads(before_threads, after_threads)


def test_static_assets_and_official_brand_logos_served(live_studio) -> None:
    base, _ = live_studio
    code, html_bytes = _req(base, "/")
    assert code == 200
    html_text = html_bytes.decode("utf-8")
    assert "dagx Studio" in html_text

    # Every Vite-emitted static asset linked by index.html must return 200
    linked = re.findall(r'(?:src|href)="(/static/[^"]+)"', html_text)
    assert any(p.endswith(".js") for p in linked), f"missing JS bundle in {linked}"
    assert any(p.endswith(".css") for p in linked), f"missing CSS bundle in {linked}"
    for asset_path in linked:
        acode, abody = _req(base, asset_path)
        assert acode == 200, f"expected 200 for {asset_path}, got {acode}"
        assert len(abody) > 0
        if asset_path.endswith(".js"):
            bundle_text = abody.decode("utf-8")
            assert "Project Team" in bundle_text
            for dev_name in (
                "Sobhan Bahrami",
                "Arman Gevorgyan",
                "Metaksya Shahbazyan",
                "Luiza Mkrtchyan",
            ):
                assert dev_name in bundle_text, f"missing developer in JS bundle: {dev_name}"

    # Both official institutional logos must load locally with PNG headers
    for logo_path in ("/static/assets/ufar-logo.png", "/static/assets/utoulouse-logo.png"):
        lcode, lbody = _req(base, logo_path)
        assert lcode == 200, f"expected 200 for {logo_path}, got {lcode}"
        assert b"\x89PNG" in lbody

    # Nonexistent static assets and path traversal must return 404
    missing_code, _ = _req(base, "/static/nonexistent.js")
    assert missing_code == 404

    code, _ = _req(base, "/static/../../pyproject.toml")
    assert code == 404


def test_kinds_presets_and_cycle_validation(live_studio) -> None:
    base, _ = live_studio
    code, kdata = _req(base, "/api/kinds")
    assert code == 200
    for expected in ("read", "parse", "count", "merge", "top10", "report", "work", "fail", "flaky"):
        assert expected in kdata["kinds"]

    code, pdata = _req(base, "/api/presets")
    assert code == 200
    by_id = {p["id"]: p for p in pdata["presets"]}
    expected_presets = {
        "log-analysis",
        "diamond-race",
        "failure-isolation",
        "retry-recovery",
        "cyclic-invalid",
    }
    assert expected_presets <= set(by_id)

    # Valid preset returns critical path and layers
    code, v_ok = _req(base, "/api/validate", {"yaml": by_id["diamond-race"]["yaml"]})
    assert code == 200
    assert v_ok["valid"] is True
    assert len(v_ok["critical_path"]) >= 4

    # Cyclic preset returns typed CycleError with named cycle nodes
    code, v_cyc = _req(base, "/api/validate", {"yaml": by_id["cyclic-invalid"]["yaml"]})
    assert code == 200
    assert v_cyc["valid"] is False
    assert v_cyc["error_type"] == "CycleError"
    assert set(v_cyc["cycle"]) == {"extract", "transform", "load"}


def test_run_success_failure_retry_cancel_and_verify(live_studio) -> None:
    base, _ = live_studio
    _, pdata = _req(base, "/api/presets")
    by_id = {p["id"]: p for p in pdata["presets"]}

    # 1. Diamond success run + FR-7 intermediate release + 5 invariants
    code, r1 = _req(
        base,
        "/api/runs",
        {"yaml": by_id["diamond-race"]["yaml"], "workers": 4, "strategy": "fair"},
    )
    assert code == 202
    detail = _wait_terminal(base, r1["run_id"])
    assert detail["status"] == "done"
    assert detail["released_outputs"] > 0
    assert "final_join" in detail["outputs"]

    code, evs = _req(base, f"/api/runs/{r1['run_id']}/events")
    assert code == 200
    assert evs["total_events"] >= 10
    assert len(evs["workers"]) >= 1

    code, ver = _req(base, f"/api/runs/{r1['run_id']}/verify")
    assert code == 200
    assert ver["all_passed"] is True
    assert len(ver["checks"]) == 5

    # 2. Failure isolation run (broken_enrich fails, downstream skipped, publish_ok succeeds)
    code, r2 = _req(
        base,
        "/api/runs",
        {"yaml": by_id["failure-isolation"]["yaml"], "workers": 4, "strategy": "fifo"},
    )
    assert code == 202
    fdet = _wait_terminal(base, r2["run_id"])
    assert fdet["status"] == "failed"
    states = {n["name"]: n["state"] for n in fdet["nodes"]}
    assert states["broken_enrich"] == "failed"
    assert states["build_index"] == "skipped"
    assert states["notify_all"] == "skipped"
    assert states["publish_ok"] == "succeeded"

    code, fver = _req(base, f"/api/runs/{r2['run_id']}/verify")
    assert code == 200
    assert fver["all_passed"] is True

    # 3. Retry recovery run (flaky succeeds on attempt 3)
    code, r3 = _req(
        base,
        "/api/runs",
        {"yaml": by_id["retry-recovery"]["yaml"], "workers": 2, "strategy": "longest_path"},
    )
    assert code == 202
    rdet = _wait_terminal(base, r3["run_id"])
    assert rdet["status"] == "done"
    flaky_node = next(n for n in rdet["nodes"] if n["name"] == "unstable_api")
    assert flaky_node["attempts"] == 3

    # 4. Mid-flight cancel run from canvas graph JSON
    slow_graph = {
        "name": "cancel-demo",
        "nodes": [
            {
                "name": "s1",
                "kind": "work",
                "depends_on": [],
                "retry": 0,
                "params": {"duration_ms": 220},
            },
            {
                "name": "s2",
                "kind": "work",
                "depends_on": ["s1"],
                "retry": 0,
                "params": {"duration_ms": 220},
            },
            {
                "name": "s3",
                "kind": "work",
                "depends_on": ["s2"],
                "retry": 0,
                "params": {"duration_ms": 220},
            },
        ],
    }
    code, r4 = _req(base, "/api/runs", {"graph": slow_graph, "workers": 2, "strategy": "fair"})
    assert code == 202
    time.sleep(0.05)
    code, cres = _req(base, f"/api/runs/{r4['run_id']}/cancel", raw=b"")
    assert code == 200
    assert cres["cancelled"] is True
    cdet = _wait_terminal(base, r4["run_id"])
    assert cdet["status"] == "cancelled"
    cstates = {n["name"]: n["state"] for n in cdet["nodes"]}
    assert cstates["s3"] == "cancelled"

    code, cver = _req(base, f"/api/runs/{r4['run_id']}/verify")
    assert code == 200
    assert cver["all_passed"] is True
