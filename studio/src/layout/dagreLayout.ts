import dagre from "@dagrejs/dagre";
import type { PipelineNodeSpec } from "../types";

export const NODE_WIDTH = 228;
export const NODE_HEIGHT = 96;

export interface Point {
  x: number;
  y: number;
}

/**
 * Compute clean left-to-right hierarchical coordinates using Dagre.
 * Preserves deterministic spacing across fan-outs, diamonds, and chains
 * without overlapping cards.
 */
export function computeDagrePositions(
  nodes: Pick<PipelineNodeSpec, "name" | "depends_on">[],
): Map<string, Point> {
  const g = new dagre.graphlib.Graph();
  g.setDefaultEdgeLabel(() => ({}));
  g.setGraph({
    rankdir: "LR",
    nodesep: 42,
    ranksep: 88,
    marginx: 32,
    marginy: 28,
    edgesep: 20,
  });

  const known = new Set(nodes.map((n) => n.name));
  for (const node of nodes) {
    g.setNode(node.name, { width: NODE_WIDTH, height: NODE_HEIGHT });
  }
  for (const node of nodes) {
    for (const dep of node.depends_on) {
      if (known.has(dep) && dep !== node.name) {
        g.setEdge(dep, node.name);
      }
    }
  }

  dagre.layout(g);

  const positions = new Map<string, Point>();
  for (const node of nodes) {
    const pos = g.node(node.name);
    if (pos) {
      positions.set(node.name, {
        x: Math.round((pos.x - NODE_WIDTH / 2) / 16) * 16,
        y: Math.round((pos.y - NODE_HEIGHT / 2) / 16) * 16,
      });
    } else {
      positions.set(node.name, { x: 48, y: 48 });
    }
  }
  return positions;
}
