"""Seeded random DAG generator across the course's benchmark and stress shapes.

Every generated node computes an order-sensitive deterministic integer hash
from its node index and parent outputs, so any wrong dependency order,
missing input, or corrupt handoff immediately diverges from the oracle.
"""

from __future__ import annotations

import random
from typing import List

from dagx.graph import Graph

_MOD = (1 << 61) - 1


def _make_node_fn(idx: int):
    """Order-sensitive deterministic function of parent outputs."""

    def compute(*args: int) -> int:
        acc = (idx * 2654435761 + 17) % _MOD
        for pos, val in enumerate(args, start=1):
            acc = (acc * 1315423911 + int(val) * (pos * 31 + 7)) % _MOD
        return acc

    return compute


def generate_chain(size: int) -> Graph:
    """Linear dependency chain n0 -> n1 -> ... -> n_{size-1}."""
    g = Graph()
    for i in range(size):
        deps = [f"n{i - 1}"] if i > 0 else []
        g.add(f"n{i}", _make_node_fn(i), dependsOn=deps)
    return g


def generate_fanout(width: int) -> Graph:
    """Single root fanning out to `width` independent branches, joined at sink."""
    g = Graph()
    g.add("root", _make_node_fn(0))
    mids = []
    for i in range(1, width + 1):
        name = f"branch_{i}"
        g.add(name, _make_node_fn(i), dependsOn=["root"])
        mids.append(name)
    g.add("sink", _make_node_fn(width + 1), dependsOn=mids)
    return g


def generate_diamond_grid(layers: int, width: int) -> Graph:
    """Stacked diamond stages (high contention at every join)."""
    g = Graph()
    idx = 0
    g.add("start", _make_node_fn(idx))
    idx += 1
    prev_layer: List[str] = ["start"]
    for layer in range(layers):
        cur_layer: List[str] = []
        for w in range(width):
            name = f"L{layer}_N{w}"
            g.add(name, _make_node_fn(idx), dependsOn=prev_layer)
            idx += 1
            cur_layer.append(name)
        join_name = f"L{layer}_join"
        g.add(join_name, _make_node_fn(idx), dependsOn=cur_layer)
        idx += 1
        prev_layer = [join_name]
    return g


def generate_layered(rng: random.Random, size: int) -> Graph:
    """Random layered DAG with 1..4 parents per node from earlier layers."""
    g = Graph()
    num_layers = max(3, min(12, size // 4))
    layers: List[List[str]] = [[] for _ in range(num_layers)]
    for i in range(size):
        layer_idx = 0 if i == 0 else rng.randint(0, num_layers - 1)
        name = f"n{i}"
        deps: List[str] = []
        if layer_idx > 0:
            earlier = [n for prev in layers[:layer_idx] for n in prev]
            if earlier:
                k = min(len(earlier), rng.randint(1, 4))
                deps = rng.sample(earlier, k)
        g.add(name, _make_node_fn(i), dependsOn=deps)
        layers[layer_idx].append(name)
    return g


def generate_random_dag(rng: random.Random, size: int) -> Graph:
    """Random acyclic graph using strict index ordering (edges go i -> j, i < j)."""
    g = Graph()
    for i in range(size):
        deps: List[str] = []
        if i > 0:
            max_parents = min(i, 4)
            k = rng.randint(0, max_parents)
            if k > 0:
                chosen = rng.sample(range(i), k)
                deps = [f"n{p}" for p in sorted(chosen)]
        g.add(f"n{i}", _make_node_fn(i), dependsOn=deps)
    return g


def generate_suite(count: int, seed: int = 42, include_scale: bool = True) -> List[tuple]:
    """Produce a deterministic list of (label, Graph) pairs covering all shapes."""
    rng = random.Random(seed)
    suite = []
    shapes = ("chain", "fanout", "diamond", "layered", "random")
    for idx in range(count):
        if include_scale and idx == count - 1:
            suite.append((f"g{idx:03d}_scale_1000", generate_layered(rng, 1000)))
            continue
        shape = shapes[idx % len(shapes)]
        size = rng.randint(8, 120)
        if shape == "chain":
            g = generate_chain(min(size, 60))
        elif shape == "fanout":
            g = generate_fanout(min(size, 64))
        elif shape == "diamond":
            g = generate_diamond_grid(layers=rng.randint(2, 6), width=rng.randint(2, 6))
        elif shape == "layered":
            g = generate_layered(rng, size)
        else:
            g = generate_random_dag(rng, size)
        suite.append((f"g{idx:03d}_{shape}_{len(g)}", g))
    return suite
