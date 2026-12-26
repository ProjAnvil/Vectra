export interface VNode {
  id: number;
  key: string;
  label: string;
  props?: Record<string, unknown>;
}

export interface VEdge {
  id: number;
  src: number;
  dst: number;
  label: string;
  props?: Record<string, unknown>;
}

export interface CypherResponse {
  columns: string[];
  rows: Record<string, unknown>[];
  count: number;
}

export interface StatsResponse {
  nodes: number;
  edges: number;
  sccs: number;
  cyclicNodes: number;
}

export interface QueryResponse {
  count: number;
  nodes: { key: string; depth: number }[];
  layers: string[][];
}

export type Direction = "out" | "in" | "both";

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(`${code}: ${message}`);
  }
}

export const MAX_LIMIT = 5000;

export function clampLimit(n: number): number {
  if (!Number.isFinite(n) || n < 1) return 50;
  return Math.min(Math.floor(n), MAX_LIMIT);
}

export function quote(value: string): string {
  return "'" + value.replace(/\\/g, "\\\\").replace(/'/g, "\\'") + "'";
}

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function escapeLabel(label: string): string {
  if (!IDENT.test(label)) {
    throw new Error(`invalid label: ${label}`);
  }
  return label;
}

export function directionPattern(direction: Direction, label?: string): string {
  const rel = label ? `[e:${escapeLabel(label)}]` : "[e]";
  switch (direction) {
    case "out":
      return `-${rel}->`;
    case "in":
      return `<-${rel}-`;
    case "both":
      return `-${rel}-`;
  }
}

export function searchQuery(text: string, limit: number): string {
  const needle = quote(text);
  return `MATCH (n) WHERE n.key CONTAINS ${needle} OR n.label CONTAINS ${needle} RETURN n LIMIT ${clampLimit(limit)}`;
}

export function overviewQuery(limit: number): string {
  return `MATCH (a)-[e]->(b) RETURN a, b, e LIMIT ${clampLimit(limit)}`;
}

export function lonelyNodesQuery(limit: number): string {
  return `MATCH (n) RETURN n LIMIT ${clampLimit(limit)}`;
}

export function neighborQuery(
  key: string,
  direction: Direction,
  limit: number,
  label?: string,
): string {
  return `MATCH (a {key:${quote(key)}})${directionPattern(direction, label)}(b) RETURN a, b, e LIMIT ${clampLimit(limit)}`;
}

export function inducedEdgesQuery(keys: string[], limit: number): string | null {
  if (keys.length === 0) return null;
  const list = "[" + keys.slice(0, MAX_LIMIT).map(quote).join(", ") + "]";
  return `MATCH (a)-[e]->(b) WHERE a.key IN ${list} AND b.key IN ${list} RETURN a, b, e LIMIT ${clampLimit(limit)}`;
}

export class VectraClient {
  constructor(private readonly base = "") {}

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const resp = await fetch(this.base + path, init);
    let body: unknown;
    try {
      body = await resp.json();
    } catch {
      throw new ApiError(resp.status, "INVALID_RESPONSE", `HTTP ${resp.status}`);
    }
    if (!resp.ok) {
      const err = (body as { error?: { code?: string; message?: string } })?.error;
      throw new ApiError(resp.status, err?.code ?? "HTTP_ERROR", err?.message ?? `HTTP ${resp.status}`);
    }
    return body as T;
  }

  stats(): Promise<StatsResponse> {
    return this.request<StatsResponse>("/v1/stats");
  }

  cypher(query: string): Promise<CypherResponse> {
    return this.request<CypherResponse>("/v1/cypher", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query }),
    });
  }

  query(from: string[], direction: Direction, maxDepth: number): Promise<QueryResponse> {
    return this.request<QueryResponse>("/v1/query", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ from, direction, maxDepth }),
    });
  }

  node(key: string): Promise<VNode> {
    return this.request<VNode>("/v1/nodes/" + encodeURIComponent(key));
  }
}

export function rowsToSubgraph(rows: Record<string, unknown>[]): {
  nodes: Map<string, VNode>;
  edges: Map<number, { edge: VEdge; source: string; target: string }>;
} {
  const nodes = new Map<string, VNode>();
  const edges = new Map<number, { edge: VEdge; source: string; target: string }>();
  const idToKey = new Map<number, string>();
  for (const row of rows) {
    for (const col of ["a", "b", "n"]) {
      const v = row[col] as VNode | undefined;
      if (v && typeof v.key === "string" && typeof v.id === "number") {
        nodes.set(v.key, v);
        idToKey.set(v.id, v.key);
      }
    }
  }
  for (const row of rows) {
    const e = row.e as VEdge | undefined;
    if (!e || typeof e.src !== "number" || typeof e.dst !== "number") continue;
    const source = idToKey.get(e.src);
    const target = idToKey.get(e.dst);
    if (!source || !target) continue;
    if (!nodes.has(source) || !nodes.has(target)) continue;
    edges.set(e.id, { edge: e, source, target });
  }
  return { nodes, edges };
}
