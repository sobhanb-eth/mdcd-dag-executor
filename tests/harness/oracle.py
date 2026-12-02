"""Plain single-threaded oracle for DAG execution (projects.md reference).

Evaluates a validated Graph in topological order on the caller thread,
with zero concurrency. The parallel executor's leaf outputs must match
this oracle identically for every deterministic graph.
"""

from __future__ import annotations

from typing import Any, Dict

from dagx.graph import Graph, build_edges
from dagx.model import NodeId


def evaluate_oracle(graph: Graph) -> Dict[NodeId, Any]:
    """Run every node in topological order on one thread and return leaf outputs.

    Precondition (caller): graph is acyclic and node functions are pure.
    Postcondition (callee): returns a mapping of every leaf NodeId to its
    computed output value.
    Checked by: callee (graph.validate()).
    """
    graph.validate()
    nodes = graph.nodes()
    children = build_edges({nid: n.deps for nid, n in nodes.items()})
    values: Dict[NodeId, Any] = {}
    for node_id in graph.topological_order():
        node = nodes[node_id]
        args = [values[dep] for dep in node.deps]
        values[node_id] = node.fn(*args)
    return {nid: values[nid] for nid in nodes if not children.get(nid)}
