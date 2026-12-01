"""Tests for the YAML loader, CLI, and HTTP dashboard.

End to end: YAML to validate to run to timeline. CLI exit codes both ways.
The dashboard is exercised over real HTTP on an ephemeral port: a live run
updates during execution, the timeline renders, and cancel works. The
Open-Closed acceptance is the custom-kind test: a new node kind is added
by registering a factory, no switch edit anywhere.
"""

import json
import time
import urllib.request

import pytest

from dagx.product import (
    builtin_kinds,  # noqa: F401 - kinds must be registered
    dashboard,
    loader,
    yamlmini,
)
from dagx.product.cli import main as cli_main
from dagx.scheduler import run_once

PIPELINE = "examples/log_analysis.yaml"


def http(url, data=None):
    request = urllib.request.Request(
        url, data=data, method="POST" if data is not None else "GET"
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read().decode("utf-8")


# ---------------------------------------------------------------------------
# The YAML subset


class TestYamlMini:
    def test_mapping_nested_list_scalars(self):
        doc = yamlmini.loads(
            "# comment\n"
            "name: demo  # trailing comment\n"
            "workers: 8\n"
            "flag: true\n"
            "nodes:\n"
            "  - name: a\n"
            "    kind: read\n"
            "    params:\n"
            "      path: x.log\n"
            "    depends_on: [b, c]\n"
            "    retry: 2\n"
            "  - name: b\n"
            "    kind: parse\n"
        )
        assert doc["name"] == "demo"
        assert doc["workers"] == 8
        assert doc["flag"] is True
        assert doc["nodes"][0] == {
            "name": "a",
            "kind": "read",
            "params": {"path": "x.log"},
            "depends_on": ["b", "c"],
            "retry": 2,
        }
        assert doc["nodes"][1]["kind"] == "parse"

    def test_quoted_strings_and_block_list(self):
        doc = yamlmini.loads('title: "a: b"\nitems:\n  - one\n  - two\n')
        assert doc["title"] == "a: b"
        assert doc["items"] == ["one", "two"]

    def test_bad_text_is_a_typed_error(self):
        with pytest.raises(yamlmini.YamlError):
            yamlmini.loads("key: value\n  deeper: wrong\n")


# ---------------------------------------------------------------------------
# The factory registry (Open-Closed)


def _make_double(params):
    factor = int(params.get("factor", 2))

    def double(*values):
        base = values[0] if values else 1  # roots have no dependencies
        return base * factor

    return double


class TestLoader:
    def test_unknown_kind_names_the_kind(self):
        with pytest.raises(loader.UnknownNodeKindError, match="mystery"):
            loader.build_graph(
                {"name": "x", "nodes": [{"name": "n", "kind": "mystery"}]}
            )

    def test_new_kind_is_added_by_registration(self):
        # the Open-Closed demo: no switch edit, just a registration
        loader.register_kind("test-double", _make_double)
        graph, name = loader.build_graph(
            {
                "name": "oc",
                "nodes": [
                    {"name": "a", "kind": "test-double", "params": {"factor": 3}},
                    {
                        "name": "b",
                        "kind": "test-double",
                        "params": {"factor": 3},
                        "depends_on": ["a"],
                    },
                ],
            }
        )
        assert name == "oc"
        report = run_once(graph, workers=2)
        assert report.output("b") == 9  # 3 then x3 again

    def test_demo_pipeline_loads_27_nodes(self):
        graph, name = loader.load_pipeline(PIPELINE)
        assert name == "log-analysis"
        assert len(graph) == 27


# ---------------------------------------------------------------------------
# CLI


class TestCli:
    def test_validate_ok(self, capsys):
        assert cli_main(["validate", PIPELINE]) == 0
        assert "27 nodes" in capsys.readouterr().out

    def test_validate_cycle_exits_nonzero_naming_the_cycle(self, tmp_path, capsys):
        cyclic = tmp_path / "cyclic.yaml"
        cyclic.write_text(
            "name: cyclic\n"
            "nodes:\n"
            "  - name: a\n"
            "    kind: report\n"
            "    depends_on: [b]\n"
            "  - name: b\n"
            "    kind: report\n"
            "    depends_on: [a]\n",
            encoding="utf-8",
        )
        assert cli_main(["validate", str(cyclic)]) == 1
        err = capsys.readouterr().err
        assert "cycle" in err and "a" in err and "b" in err

    def test_run_prints_the_report(self, capsys):
        assert cli_main(["run", PIPELINE]) == 0
        out = capsys.readouterr().out
        assert "/index: 13" in out  # the report is really printed

    def test_run_1_and_8_workers_identical_output(self, capsys):
        # FR-12: the result must not depend on the worker count
        assert cli_main(["run", PIPELINE, "--workers", "1"]) == 0
        one = capsys.readouterr().out
        assert cli_main(["run", PIPELINE, "--workers", "8"]) == 0
        eight = capsys.readouterr().out
        assert one == eight

    def test_run_timeline_renders_every_node_once(self, capsys):
        assert cli_main(["run", PIPELINE, "--timeline", "--workers", "4"]) == 0
        out = capsys.readouterr().out
        timeline = out[out.index("\n\n") :] if "\n\n" in out else out
        for name in ("read1", "parse8", "count4", "merge", "top10", "report"):
            assert timeline.count(name) == 1, name

    def test_run_failing_pipeline_exits_nonzero(self, tmp_path, capsys):
        bad = tmp_path / "bad.yaml"
        bad.write_text(
            "name: bad\nnodes:\n  - name: boom\n    kind: test-boom\n",
            encoding="utf-8",
        )
        assert cli_main(["run", str(bad)]) == 1
        assert "node failed: boom" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Dashboard


def slow_pipeline_yaml(node_count=5, sleep_s=0.2):
    nodes = []
    for i in range(node_count):
        deps = f"depends_on: [n{i-1}]" if i else ""
        nodes.append(
            f"  - name: n{i}\n    kind: test-sleepy\n"
            f"    params: {{seconds: {sleep_s}}}\n    {deps}\n"
        )
    return "name: sleepy\nnodes:\n" + "".join(nodes)


def _make_sleepy(params):
    seconds = float(params.get("seconds", 0.1))

    def sleepy(*_deps):
        time.sleep(seconds)
        return "slept"

    return sleepy


def _make_boom(params):
    del params

    def boom():
        raise ValueError("boom")

    return boom


loader.register_kind("test-sleepy", _make_sleepy)
loader.register_kind("test-boom", _make_boom)


class TestDashboard:
    def test_live_run_updates_timeline_and_stats(self):
        server, board, thread = dashboard.create_server("127.0.0.1", 0, workers=2)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        try:
            run_id = json.loads(http(f"{base}/run", slow_pipeline_yaml().encode()))[
                "run_id"
            ]
            saw_live_state = False
            status = None
            for _ in range(400):
                state = json.loads(http(f"{base}/state"))
                run = next(r for r in state["runs"] if r["id"] == run_id)
                status = run["status"]
                if status == "running" and any(
                    s in ("ready", "running") for s in run["nodes"].values()
                ):
                    saw_live_state = True  # the page sees live intermediate state
                if status == "done":
                    break
                time.sleep(0.02)
            assert status == "done"
            assert saw_live_state, "the dashboard must show the run while it runs"
            timeline = http(f"{base}/timeline/{run_id}")
            assert timeline.count("n0") == 1 and timeline.count("n4") == 1
            stats = json.loads(http(f"{base}/state"))["stats"]
            assert stats["events"] > 0 and stats["workers"] == 2
        finally:
            server.shutdown()
            board.shutdown()
            thread.join(5)

    def test_example_pipeline_timeline_via_http(self):
        server, board, thread = dashboard.create_server("127.0.0.1", 0, workers=4)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        try:
            with open(PIPELINE, "r", encoding="utf-8") as handle:
                text = handle.read()
            run_id = json.loads(http(f"{base}/run", text.encode()))["run_id"]
            for _ in range(400):
                state = json.loads(http(f"{base}/state"))
                run = next(r for r in state["runs"] if r["id"] == run_id)
                if run["status"] == "done":
                    break
                time.sleep(0.02)
            assert run["status"] == "done"
            assert len(run["nodes"]) == 27
            timeline = http(f"{base}/timeline/{run_id}")
            assert len(timeline.splitlines()) == 27
        finally:
            server.shutdown()
            board.shutdown()
            thread.join(5)

    def test_cancel_endpoint(self):
        server, board, thread = dashboard.create_server("127.0.0.1", 0, workers=1)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        try:
            run_id = json.loads(
                http(f"{base}/run", slow_pipeline_yaml(6, 0.3).encode())
            )["run_id"]
            reply = json.loads(http(f"{base}/cancel/{run_id}", b""))
            assert reply["cancelled"] is True
            for _ in range(200):
                state = json.loads(http(f"{base}/state"))
                run = next(r for r in state["runs"] if r["id"] == run_id)
                if run["status"] != "running":
                    break
                time.sleep(0.02)
            assert run["status"] == "cancelled"
            assert any(s == "cancelled" for s in run["nodes"].values())
        finally:
            server.shutdown()
            board.shutdown()
            thread.join(5)
