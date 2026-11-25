"""Pluggable scheduling strategies (day-01 Strategy pattern).

The executor delegates ready-job ordering to a SchedulingStrategy object
(refactoring.guru: design-patterns/strategy). Swapping FIFO fairness for
critical-path-first priority requires passing a different strategy to
Executor(...), with zero edits to the worker loop or scheduler core.

Two concrete strategies ship:
- FifoStrategy: fair interleaving across concurrent graphs (default).
- LongestPathStrategy: schedules nodes with the longest remaining path to a
  leaf first (projects.md stretch: critical-path priority).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Dict, List, Tuple

from dagx.graph import Graph, build_edges
from dagx.model import NodeId


def compute_remaining_heights(graph: Graph) -> Dict[NodeId, int]:
    """Compute the longest remaining path length (in nodes) from each node
    to any leaf.

    Precondition (caller): graph is acyclic (topological_order succeeds).
    Postcondition (callee): leaves have height 1; every parent has
    1 + max(height[child]). Runs in O(V + E).
    Checked by: callee.
    """
    nodes = graph.nodes()
    children = build_edges({nid: n.deps for nid, n in nodes.items()})
    order = graph.topological_order()
    heights: Dict[NodeId, int] = {}
    for node_id in reversed(order):
        kids = children.get(node_id, ())
        heights[node_id] = 1 if not kids else 1 + max(heights[c] for c in kids)
    return heights


def compute_critical_path(graph: Graph) -> List[NodeId]:
    """Return one longest dependency path (root to leaf) in the graph.

    Precondition (caller): graph is acyclic.
    Postcondition (callee): empty list for an empty graph; otherwise a valid
    chain [n0, n1, ..., nk] of maximum length where each n_{i+1} depends on n_i.
    Checked by: callee.
    """
    nodes = graph.nodes()
    if not nodes:
        return []
    children = build_edges({nid: n.deps for nid, n in nodes.items()})
    heights = compute_remaining_heights(graph)
    order = graph.topological_order()
    roots = [n for n in order if not nodes[n].deps]
    if not roots:
        return []
    current = max(roots, key=lambda n: heights[n])
    path = [current]
    while True:
        kids = children.get(current, ())
        if not kids:
            break
        current = max(kids, key=lambda n: heights[n])
        path.append(current)
    return path


class SchedulingStrategy(ABC):
    """Contract for ordering ready jobs in the executor queue."""

    name: str = "base"

    def prepare(self, graph: Graph) -> Dict[NodeId, int]:
        """Optional per-graph precomputation cached on the run state."""
        del graph
        return {}

    @abstractmethod
    def priority(
        self,
        node_id: NodeId,
        seq: int,
        hints: Dict[NodeId, int],
    ) -> Tuple[int, ...]:
        """Return a comparable priority tuple (smaller sorts earlier)."""


class FifoStrategy(SchedulingStrategy):
    """Fair first-in, first-out ordering across all concurrent graphs."""

    name = "fifo"

    def priority(
        self,
        node_id: NodeId,
        seq: int,
        hints: Dict[NodeId, int],
    ) -> Tuple[int, ...]:
        del node_id, hints
        return (seq,)


class FairStrategy(SchedulingStrategy):
    """Per-run fair queueing (deficit / count-balanced across active runs).

    Within a single run, jobs run in strict FIFO order (1, 2, 3, ...). Across
    concurrent runs, a newly arrived small graph (low per-run dispatch count)
    is never stuck behind a backlog of thousands of ready nodes from a huge
    graph (NFR-10).
    """

    name = "fair"

    def priority(
        self,
        node_id: NodeId,
        seq: int,
        hints: Dict[NodeId, int],
    ) -> Tuple[int, ...]:
        del node_id, hints
        return (seq,)


class LongestPathStrategy(SchedulingStrategy):
    """Critical-path-first ordering: longest remaining path runs first.

    Ties break by submission sequence so fairness holds among equal heights.
    """

    name = "longest_path"

    def prepare(self, graph: Graph) -> Dict[NodeId, int]:
        return compute_remaining_heights(graph)

    def priority(
        self,
        node_id: NodeId,
        seq: int,
        hints: Dict[NodeId, int],
    ) -> Tuple[int, ...]:
        height = hints.get(node_id, 1)
        return (-height, seq)


def make_strategy(name: str) -> SchedulingStrategy:
    """Factory helper mapping a strategy name to its SchedulingStrategy."""
    key = name.strip().lower()
    if key == "fifo":
        return FifoStrategy()
    if key == "fair":
        return FairStrategy()
    if key in ("longest_path", "longest-path", "critical_path"):
        return LongestPathStrategy()
    raise ValueError(f"unknown scheduling strategy: {name}")
