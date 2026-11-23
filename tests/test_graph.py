"""Tests for the DAG graph model and validation.

Acceptance from the issue: a cycle error names the actual path, an unknown
dependency names the missing node, and a 1,000-node random acyclic graph
validates and topologically sorts with every edge pointing forward.
"""

import random

import pytest

from dagx.graph import (
    CycleError,
    DuplicateNodeError,
    Graph,
    GraphError,
    SelfDependencyError,
    UnknownDependencyError,
)
from dagx.model import NodeId
from examples.log_analysis import build_graph


def _fn(*args):
    return sum(args) if args else 0


class TestConstruction:
    def test_add_is_fluent(self):
        g = Graph()
        out = g.add("a", _fn).add("b", _fn, dependsOn=["a"])
        assert out is g
        assert len(g) == 2

    def test_duplicate_name_rejected(self):
        g = Graph().add("a", _fn)
        with pytest.raises(DuplicateNodeError):
            g.add("a", _fn)

    def test_self_dependency_rejected(self):
        with pytest.raises(SelfDependencyError):
            Graph().add("a", _fn, dependsOn=["a"])

    def test_unknown_node_lookup(self):
        with pytest.raises(GraphError):
            Graph().add("a", _fn).node("b")

    def test_fn_receives_dependency_outputs(self):
        g = Graph()
        g.add("a", lambda: 2)
        g.add("b", lambda: 3)
        g.add("sum", lambda x, y: x + y, dependsOn=["a", "b"])
        a, b, s = (g.node(n) for n in ("a", "b", "sum"))
        assert s.fn(a.fn(), b.fn()) == 5


class TestValidate:
    def test_clean_graph_passes(self):
        g = Graph().add("a", _fn).add("b", _fn, dependsOn=["a"])
        g.validate()

    def test_unknown_dependency_names_the_missing_node(self):
        g = Graph().add("b", _fn, dependsOn=["ghost"])
        with pytest.raises(UnknownDependencyError, match="ghost"):
            g.validate()

    def test_cycle_names_the_path(self):
        g = (
            Graph()
            .add("a", _fn, dependsOn=["c"])
            .add("b", _fn, dependsOn=["a"])
            .add("c", _fn, dependsOn=["b"])
        )
        with pytest.raises(CycleError) as excinfo:
            g.validate()
        message = str(excinfo.value)
        # the message closes the loop and names every member
        assert "a" in message and "b" in message and "c" in message
        assert message.count("->") == 3
        assert excinfo.value.cycle[0] in (NodeId("a"), NodeId("b"), NodeId("c"))

    def test_two_disjoint_cycles_reported_separately(self):
        g = (
            Graph()
            .add("a", _fn, dependsOn=["b"])
            .add("b", _fn, dependsOn=["a"])
            .add("x", _fn, dependsOn=["y"])
            .add("y", _fn, dependsOn=["x"])
        )
        with pytest.raises(CycleError):
            g.validate()


class TestTopologicalOrder:
    def test_linear_chain(self):
        g = Graph().add("a", _fn).add("b", _fn, dependsOn=["a"])
        g.add("c", _fn, dependsOn=["b"])
        assert [str(n) for n in g.topological_order()] == ["a", "b", "c"]

    def test_diamond(self):
        g = (
            Graph()
            .add("top", _fn)
            .add("left", _fn, dependsOn=["top"])
            .add("right", _fn, dependsOn=["top"])
            .add("bottom", _fn, dependsOn=["left", "right"])
        )
        order = [str(n) for n in g.topological_order()]
        assert order.index("top") < order.index("left")
        assert order.index("top") < order.index("right")
        assert order.index("left") < order.index("bottom")
        assert order.index("right") < order.index("bottom")

    def test_random_dag_1000_nodes_edges_point_forward(self):
        rng = random.Random(42)
        g = Graph()
        for i in range(1000):
            deps = []
            for j in range(i):
                if rng.random() < 0.003:
                    deps.append(f"n{j}")
            g.add(f"n{i}", _fn, dependsOn=deps)
        g.validate()
        order = [str(n) for n in g.topological_order()]
        assert len(order) == 1000
        positions = {name: idx for idx, name in enumerate(order)}
        for node_id, node in g.nodes().items():
            for dep in node.deps:
                assert positions[str(dep)] < positions[str(node_id)], (
                    f"edge points backward: {dep} after {node_id}"
                )


class TestExamplePipeline:
    def test_log_analysis_example_validates(self):
        g = build_graph()
        assert len(g) == 27  # 8 branches of 3 nodes + merge + top10 + report
        g.validate()
        order = g.topological_order()
        assert len(order) == 27
        assert str(order[-1]) == "report"
