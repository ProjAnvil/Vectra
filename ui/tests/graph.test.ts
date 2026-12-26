import { describe, expect, it } from "vitest";
import {
  COLOR_ANCHOR,
  COLOR_DIM_NODE,
  COLOR_HIGHLIGHT_NODE,
  applyHighlight,
  buildGraph,
  labelColor,
  resetHighlight,
} from "../src/graph";
import type { VEdge, VNode } from "../src/api";

const nodes: VNode[] = [
  { id: 1, key: "a", label: "Service", props: { env: "prod" } },
  { id: 2, key: "b", label: "Service" },
  { id: 3, key: "c", label: "Store" },
];
const edge = { id: 10, src: 1, dst: 2, label: "CALLS" } as VEdge;
const edges = [{ edge, source: "a", target: "b" }];

describe("graph builder", () => {
  it("builds nodes, directed edges and coordinates without layout", () => {
    const g = buildGraph(nodes, edges, false);
    expect(g.order).toBe(3);
    expect(g.size).toBe(1);
    expect(g.hasDirectedEdge("10")).toBe(true);
    expect(g.getNodeAttribute("a", "vLabel")).toBe("Service");
    expect(Number.isFinite(g.getNodeAttribute("a", "x"))).toBe(true);
  });

  it("deduplicates nodes and edges", () => {
    const g = buildGraph([...nodes, nodes[0]], [...edges, ...edges], false);
    expect(g.order).toBe(3);
    expect(g.size).toBe(1);
  });

  it("drops edges whose endpoints are missing", () => {
    const g = buildGraph(nodes.slice(0, 1), edges, false);
    expect(g.order).toBe(1);
    expect(g.size).toBe(0);
  });

  it("assigns deterministic colors by label", () => {
    expect(labelColor("Service")).toBe(labelColor("Service"));
    expect(labelColor("Service")).not.toBe(labelColor("Store"));
  });
});

describe("highlight and reset", () => {
  it("dims non-matching elements and marks the anchor", () => {
    const g = buildGraph(nodes, edges, false);
    applyHighlight(g, new Set(["a", "b"]), new Set(["10"]), "a");

    expect(g.getNodeAttribute("a", "color")).toBe(COLOR_ANCHOR);
    expect(g.getNodeAttribute("b", "color")).toBe(COLOR_HIGHLIGHT_NODE);
    expect(g.getNodeAttribute("c", "color")).toBe(COLOR_DIM_NODE);
    expect(g.getNodeAttribute("c", "labelVisibility")).toBe("hidden");
    expect(g.getEdgeAttribute("10", "color")).not.toBe("#e2e8f0");
    expect(g.getNodeAttribute("a", "vLabel")).toBe("Service");
    expect(Number.isFinite(g.getNodeAttribute("a", "x"))).toBe(true);
    expect(g.getEdgeAttribute("10", "vLabel")).toBe("CALLS");

    resetHighlight(g);
    expect(g.getNodeAttribute("a", "vLabel")).toBe("Service");
    expect(g.getNodeAttribute("c", "labelVisibility")).toBe("auto");
    expect(g.getNodeAttribute("a", "color")).toBe(labelColor("Service"));
    expect(g.getEdgeAttribute("10", "color")).toBe("#94a3b8");
  });

  it("handles empty highlight sets", () => {
    const g = buildGraph(nodes, edges, false);
    applyHighlight(g, new Set(), new Set());
    expect(g.getNodeAttribute("a", "color")).toBe(COLOR_DIM_NODE);
  });
});
