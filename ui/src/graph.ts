import Graph from "graphology";
import forceAtlas2 from "graphology-layout-forceatlas2";
import type { VEdge, VNode } from "./api";

const PALETTE = [
  "#2563eb",
  "#7c3aed",
  "#0891b2",
  "#059669",
  "#d97706",
  "#db2777",
  "#4f46e5",
];

export const COLOR_DIM_NODE = "#cbd5e1";
export const COLOR_DIM_EDGE = "#e2e8f0";
export const COLOR_ANCHOR = "#f59e0b";
export const COLOR_HIGHLIGHT_NODE = "#2563eb";
export const COLOR_HIGHLIGHT_EDGE = "#f97316";

export function labelColor(label: string): string {
  let h = 0;
  for (let i = 0; i < label.length; i++) {
    h = (h * 31 + label.charCodeAt(i)) >>> 0;
  }
  return PALETTE[h % PALETTE.length];
}

export function buildGraph(
  nodes: Iterable<VNode>,
  edges: Iterable<{ edge: VEdge; source: string; target: string }>,
  layout = true,
): Graph {
  const g = new Graph({ multi: true, allowSelfLoops: true, type: "directed" });
  for (const n of nodes) {
    if (g.hasNode(n.key)) continue;
    const color = labelColor(n.label || "default");
    g.addNode(n.key, {
      label: n.key,
      x: Math.random() * 10,
      y: Math.random() * 10,
      size: 6,
      color,
      labelVisibility: "auto",
      vLabel: n.label,
      props: n.props ?? {},
    });
  }
  for (const { edge, source, target } of edges) {
    if (!g.hasNode(source) || !g.hasNode(target)) continue;
    const key = String(edge.id);
    if (g.hasEdge(key)) continue;
    g.addDirectedEdgeWithKey(key, source, target, {
      label: edge.label,
      color: "#94a3b8",
      size: 1,
      labelVisibility: "hidden",
      vLabel: edge.label,
      props: edge.props ?? {},
    });
  }
  if (layout && g.order > 0) {
    const settings = forceAtlas2.inferSettings(g);
    forceAtlas2.assign(g, { iterations: g.order > 500 ? 30 : 60, settings });
  }
  return g;
}

export function applyHighlight(
  g: Graph,
  highlightedNodes: Set<string>,
  highlightedEdges: Set<string>,
  anchor?: string,
): void {
  g.updateEachNodeAttributes((key, attr) => {
    const isAnchor = key === anchor;
    const on = highlightedNodes.has(key);
    return {
      ...attr,
      color: isAnchor
        ? COLOR_ANCHOR
        : on
          ? COLOR_HIGHLIGHT_NODE
          : COLOR_DIM_NODE,
      size: isAnchor ? 11 : on ? 8 : 3,
      labelVisibility: isAnchor || on ? "visible" : "hidden",
      zIndex: isAnchor ? 3 : on ? 2 : 0,
    };
  });
  g.updateEachEdgeAttributes((key, attr, source, target) => {
    const on =
      highlightedEdges.has(key) ||
      (highlightedNodes.has(source) && highlightedNodes.has(target));
    return {
      ...attr,
      color: on ? COLOR_HIGHLIGHT_EDGE : COLOR_DIM_EDGE,
      size: on ? 2 : 0.5,
      labelVisibility: on ? "visible" : "hidden",
    };
  });
}

export function resetHighlight(g: Graph): void {
  g.updateEachNodeAttributes((_key, attr) => ({
    ...attr,
    color: labelColor(String(attr.vLabel ?? "default")),
    size: 6,
    labelVisibility: "auto",
    zIndex: 0,
  }));
  g.updateEachEdgeAttributes((_key, attr) => ({
    ...attr,
    color: "#94a3b8",
    size: 1,
    labelVisibility: "hidden",
  }));
}
