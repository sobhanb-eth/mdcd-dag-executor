"""YAML pipelines into executable graphs: the factory registry.

Node kinds are created by REGISTERING a factory (design-patterns/factory
method, and SOLID O from day-01: add code, don't edit it). This module
never mentions a concrete kind, so adding one is a registration somewhere
else, not a switch-case edit (smells/switch-statements, prevented).

The loader adapts the YAML document to the engine's Graph API
(design-patterns/adapter). Pipeline document shape:

    name: my-pipeline
    nodes:
      - name: read1
        kind: read
        params:
          path: examples/logs/file1.log
      - name: parse1
        kind: parse
        depends_on: [read1]
        retry: 0

Contracts in day-02 form on the public functions.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Mapping, Optional, Tuple

from dagx.graph import Graph
from dagx.product import yamlmini

#: The kind registry: name -> factory(params) -> node function.
KINDS: Dict[str, Callable[[Mapping[str, Any]], Callable[..., Any]]] = {}


class UnknownNodeKindError(ValueError):
    """A pipeline uses a kind nobody registered. Carries the kind name."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        super().__init__(f"unknown node kind: {kind} (registered: {sorted(KINDS)})")


def register_kind(name: str, factory: Optional[Callable] = None):
    """Register a factory for one node kind (the Open-Closed seam).

    Usable as a decorator (``@register_kind("x")``) or as a plain call
    (``register_kind("x", make_x)``).

    Precondition (caller): the factory takes the params mapping and
    returns the node function; the name is not yet registered.
    Postcondition (callee): pipelines can use `kind: <name>`.
    Checked by: callee (duplicate names raise ValueError).
    """

    def _register(fn: Callable[[Mapping[str, Any]], Callable[..., Any]]):
        if name in KINDS:
            raise ValueError(f"node kind already registered: {name}")
        KINDS[name] = fn
        return fn

    if factory is None:
        return _register
    return _register(factory)


def build_graph(doc: Mapping[str, Any]) -> Tuple[Graph, str]:
    """Build the engine graph from a parsed pipeline document.

    Precondition (caller): doc has a nodes list (checked here).
    Postcondition (callee): returns (graph, pipeline name); every node's
    function comes from its kind's registered factory.
    Checked by: callee (UnknownNodeKindError, ValueError on a bad spec).
    """
    name = str(doc.get("name") or "pipeline")
    specs = doc.get("nodes")
    if not isinstance(specs, list) or not specs:
        raise ValueError("pipeline has no nodes")
    graph = Graph()
    for spec in specs:
        if not isinstance(spec, dict):
            raise ValueError(f"bad node spec in {name}")
        node_name = str(spec.get("name") or "")
        kind = str(spec.get("kind") or "")
        if not node_name:
            raise ValueError(f"node without a name in {name}")
        if kind not in KINDS:
            raise UnknownNodeKindError(kind)
        params = spec.get("params") or {}
        if not isinstance(params, dict):
            raise ValueError(f"params must be a mapping: {node_name}")
        fn = KINDS[kind](params)
        deps = [str(d) for d in (spec.get("depends_on") or [])]
        graph.add(node_name, fn, dependsOn=deps, retry=int(spec.get("retry") or 0))
    return graph, name


def load_pipeline(path: str) -> Tuple[Graph, str]:
    """Load a pipeline file into an executable graph.

    Precondition (caller): the file is in the YAML subset (checked here).
    Postcondition (callee): the graph is validated (cycles name the cycle).
    Checked by: callee.
    """
    doc = yamlmini.load_file(path)
    if not isinstance(doc, dict):
        raise ValueError(f"pipeline must be a mapping: {path}")
    graph, name = build_graph(doc)
    graph.validate()
    return graph, name
