import { describe, expect, it, vi } from "vitest";
import {
  ApiError,
  MAX_LIMIT,
  VectraClient,
  clampLimit,
  directionPattern,
  escapeLabel,
  inducedEdgesQuery,
  neighborQuery,
  overviewQuery,
  quote,
  rowsToSubgraph,
  searchQuery,
} from "../src/api";

describe("query builders and boundaries", () => {
  it("escapes single quotes and backslashes", () => {
    expect(quote("a'b\\c")).toBe("'a\\'b\\\\c'");
    expect(quote("")).toBe("''");
  });

  it("clamps limits to [1, MAX_LIMIT]", () => {
    expect(clampLimit(0)).toBe(50);
    expect(clampLimit(-5)).toBe(50);
    expect(clampLimit(Number.NaN)).toBe(50);
    expect(clampLimit(Number.POSITIVE_INFINITY)).toBe(50);
    expect(clampLimit(1)).toBe(1);
    expect(clampLimit(999999)).toBe(MAX_LIMIT);
    expect(clampLimit(12.9)).toBe(12);
  });

  it("rejects invalid edge labels", () => {
    expect(escapeLabel("CALLS")).toBe("CALLS");
    expect(() => escapeLabel("CALLS] DELETE (n)")).toThrow("invalid label");
    expect(() => escapeLabel("1BAD")).toThrow("invalid label");
    expect(() => escapeLabel("")).toThrow("invalid label");
  });

  it("builds direction patterns", () => {
    expect(directionPattern("out")).toBe("-[e]->");
    expect(directionPattern("in", "CALLS")).toBe("<-[e:CALLS]-");
    expect(directionPattern("both")).toBe("-[e]-");
  });

  it("builds search and neighbor queries with escaped literals", () => {
    expect(searchQuery("o'brien", 10)).toBe(
      "MATCH (n) WHERE n.key CONTAINS 'o\\'brien' OR n.label CONTAINS 'o\\'brien' RETURN n LIMIT 10",
    );
    expect(neighborQuery("a'b", "out", 100, "CALLS")).toBe(
      "MATCH (a {key:'a\\'b'})-[e:CALLS]->(b) RETURN a, b, e LIMIT 100",
    );
    expect(overviewQuery(5000)).toBe(
      "MATCH (a)-[e]->(b) RETURN a, b, e LIMIT 5000",
    );
  });

  it("builds induced edge query only for non-empty key sets", () => {
    expect(inducedEdgesQuery([], 100)).toBeNull();
    expect(inducedEdgesQuery(["a", "b"], 100)).toBe(
      "MATCH (a)-[e]->(b) WHERE a.key IN ['a', 'b'] AND b.key IN ['a', 'b'] RETURN a, b, e LIMIT 100",
    );
    const huge = Array.from({ length: 6000 }, (_, i) => `k${i}`);
    expect(inducedEdgesQuery(huge, 100)?.includes("k5999")).toBe(false);
  });
});

describe("rowsToSubgraph", () => {
  const rows = [
    {
      a: { id: 1, key: "gw", label: "Service" },
      b: { id: 2, key: "pay", label: "Service" },
      e: { id: 10, src: 1, dst: 2, label: "CALLS" },
    },
    { n: { id: 3, key: "orphan", label: "Store" } },
    { e: { id: 99, src: 1, dst: 999, label: "BROKEN" } },
  ];

  it("collects nodes and keeps only edges with both endpoints present", () => {
    const sub = rowsToSubgraph(rows);
    expect([...sub.nodes.keys()]).toEqual(["gw", "pay", "orphan"]);
    expect([...sub.edges.keys()]).toEqual([10]);
    expect(sub.edges.get(10)?.source).toBe("gw");
    expect(sub.edges.get(10)?.target).toBe("pay");
  });

  it("handles empty rows", () => {
    const sub = rowsToSubgraph([]);
    expect(sub.nodes.size).toBe(0);
    expect(sub.edges.size).toBe(0);
  });
});

describe("VectraClient", () => {
  it("decodes success and error envelopes", async () => {
    const fetchMock = vi.fn()
      .mockResolvedValueOnce({
        ok: true,
        json: async () => ({ nodes: 3, edges: 2, sccs: 0, cyclicNodes: 0 }),
      })
      .mockResolvedValueOnce({
        ok: false,
        status: 403,
        json: async () => ({
          error: { code: "READ_ONLY", message: "vectra-ui is read-only" },
        }),
      })
      .mockResolvedValueOnce({
        ok: false,
        status: 502,
        json: async () => { throw new Error("html"); },
      });
    vi.stubGlobal("fetch", fetchMock);

    const client = new VectraClient();
    await expect(client.stats()).resolves.toMatchObject({ nodes: 3 });
    await expect(
      client.cypher("CREATE (n:X)"),
    ).rejects.toBeInstanceOf(ApiError);
    await expect(client.stats()).rejects.toMatchObject({
      status: 502,
      code: "INVALID_RESPONSE",
    });
    vi.unstubAllGlobals();
  });
});
