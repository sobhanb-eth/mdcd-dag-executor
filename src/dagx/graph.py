"""Graph model: nodes plus dependency edges, with honest validation.

The client describes work as a graph (projects.md section 1: ``graph.add(name,
function, dependsOn=[...])``), and ``validate()`` rejects cycles and names the
cycle, and rejects unknown dependencies. Construction is builder style
(refactoring.guru: design-patterns/builder), the topological view is an
iterator the scheduler can consume without seeing adjacency
(design-patterns/iterator, encapsulate-collection), and validation failures
are typed exceptions carrying the offending path
(replace-error-code-with-exception).

Contracts in day-02 form on each method. Module invariant: every stored node
has a NodeId key equal to its node.id.
"""

from __future__ import annotations

from typing import Callable, Dict, Iterable, List, Mapping, Sequence, Tuple

from dagx.model import Node, NodeId


class GraphError(ValueError):
    """Base class for graph description errors. Clear error semantics
    (day-02): a typed exception, never an error code."""


class DuplicateNodeError(GraphError):
    """Two nodes were added with the same name."""


class SelfDependencyError(GraphError):
    """A node lists itself as a dependency."""


class UnknownDependencyError(GraphError):
    """A node depends on a name that was never added.

    Carries .node (the node that has the bad dependency) and .missing (the
    name it wants) so the message names the missing node.
    """

    def __init__(self, node: NodeId, missing: NodeId) -> None:
        self.node = node
        self.missing = missing
        super().__init__(f"unknown dependency: {node} depends on missing node '{missing}'")


class CycleError(GraphError):
    """The graph contains a dependency cycle.

    Carries .cycle: the node ids around the loop, in dependency direction,
    without repetition. The message closes the loop: a -> b -> c -> a.
    """

    def __init__(self, cycle: Sequence[NodeId]) -> None:
        self.cycle = tuple(cycle)
        path = " -> ".join(str(n) for n in self.cycle + (self.cycle[0],))
        super().__init__(f"dependency cycle: {path}")


class Graph:
    """A DAG of nodes under construction.

    Precondition (caller): names are unique, dependencies name existing or
    later-added nodes (validate() settles the final word).
    Postcondition (callee): add() stores exactly what was passed.
    Invariant: keys of _nodes equal their node.id values.
    Checked by: callee.
    """

    def __init__(self) -> None:
        self._nodes: Dict[NodeId, Node] = {}

    def add(
        self,
        name: str,
        fn: Callable[..., object],
        dependsOn: Sequence[str] = (),
        retry: int = 0,
    ) -> "Graph":
        """Add one node and return self (builder style).

        fn takes one argument per dependency, in dependsOn order: the
        dependencies' outputs. retry is the node's retry budget (day-06:
        retries): a failed attempt is re-scheduled up to `retry` times.

        Precondition (caller): name is new, fn is callable, dependsOn names
        are unique, retry >= 0 (model checks these).
        Postcondition (callee): the node is stored last in insertion order.
        Checked by: callee (DuplicateNodeError, SelfDependencyError).
        """
        node_id = NodeId(name)
        dep_ids = tuple(NodeId(d) for d in dependsOn)
        if node_id in self._nodes:
            raise DuplicateNodeError(f"duplicate node name: {node_id}")
        if node_id in dep_ids:
            raise SelfDependencyError(f"node depends on itself: {node_id}")
        self._nodes[node_id] = Node(id=node_id, fn=fn, deps=dep_ids, retry=retry)
        return self

    def node(self, name: str) -> Node:
        """Precondition (caller): the name exists.
        Postcondition (callee): returns that node; GraphError otherwise.
        Checked by: callee."""
        node_id = NodeId(name)
        try:
            return self._nodes[node_id]
        except KeyError:
            raise GraphError(f"no such node: {node_id}") from None

    def nodes(self) -> Mapping[NodeId, Node]:
        """Postcondition: a read-only view of the nodes (encapsulate-
        collection: the adjacency never leaks)."""
        return dict(self._nodes)

    def __len__(self) -> int:
        return len(self._nodes)

    def validate(self) -> None:
        """Reject unknown dependencies and cycles, naming the offender.

        Precondition (caller): none (that is the point).
        Postcondition (callee): returns None on a well-formed DAG; raises
        UnknownDependencyError or CycleError with the offending path.
        Checked by: callee.
        """
        for node_id, node in self._nodes.items():
            for dep in node.deps:
                if dep not in self._nodes:
                    raise UnknownDependencyError(node_id, dep)
        cycle = self._find_cycle()
        if cycle is not None:
            raise CycleError(cycle)

    def topological_order(self) -> List[NodeId]:
        """Kahn's algorithm over the dependency edges.

        Precondition (caller): the graph is acyclic (checked here).
        Postcondition (callee): every node appears exactly once and every
        dependency appears before its dependents.
        Checked by: callee (raises CycleError via validate()).
        """
        self.validate()
        in_degree: Dict[NodeId, int] = {n: 0 for n in self._nodes}
        children: Dict[NodeId, List[NodeId]] = {n: [] for n in self._nodes}
        for node_id, node in self._nodes.items():
            for dep in node.deps:
                children[dep].append(node_id)
                in_degree[node_id] += 1
        ready = [n for n in self._nodes if in_degree[n] == 0]
        order: List[NodeId] = []
        while ready:
            current = ready.pop(0)  # insertion order keeps runs deterministic
            order.append(current)
            for child in children[current]:
                in_degree[child] -= 1
                if in_degree[child] == 0:
                    ready.append(child)
        assert len(order) == len(self._nodes), "validated acyclic, Kahn must emit all"
        return order

    def _find_cycle(self) -> Tuple[NodeId, ...] | None:
        """DFS along dependency edges (node -> what it depends on).

        Postcondition (callee): returns one cycle as a path without
        repetition, or None. White/gray/black marking, the stack carries the
        path so the cycle can be named (projects.md: "rejects cycles and
        names the cycle").
        """
        WHITE, GRAY, BLACK = 0, 1, 2
        color: Dict[NodeId, int] = {n: WHITE for n in self._nodes}
        path: List[NodeId] = []

        def visit(node_id: NodeId) -> Tuple[NodeId, ...] | None:
            color[node_id] = GRAY
            path.append(node_id)
            for dep in self._nodes[node_id].deps:
                if color[dep] == GRAY:
                    start = path.index(dep)
                    return tuple(path[start:])
                if color[dep] == WHITE:
                    found = visit(dep)
                    if found is not None:
                        return found
            path.pop()
            color[node_id] = BLACK
            return None

        for node_id in self._nodes:
            if color[node_id] == WHITE:
                found = visit(node_id)
                if found is not None:
                    return found
        return None


def build_edges(deps: Mapping[NodeId, Iterable[NodeId]]) -> Dict[NodeId, List[NodeId]]:
    """Reverse the dependency map: node -> its direct consumers.

    Helper for the scheduler and the checkers (children in one place
    instead of re-derived everywhere).
    """
    children: Dict[NodeId, List[NodeId]] = {}
    for node_id, parents in deps.items():
        for parent in parents:
            children.setdefault(parent, []).append(node_id)
    return children
