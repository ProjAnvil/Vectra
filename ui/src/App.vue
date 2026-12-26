<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from "vue";
import Graph from "graphology";
import Sigma from "sigma";
import {
  VectraClient,
  clampLimit,
  inducedEdgesQuery,
  lonelyNodesQuery,
  neighborQuery,
  overviewQuery,
  rowsToSubgraph,
  searchQuery,
  type Direction,
  type StatsResponse,
  type VEdge,
  type VNode,
} from "./api";
import { applyHighlight, buildGraph, resetHighlight } from "./graph";

const client = new VectraClient();
const stats = ref<StatsResponse | null>(null);
const searchText = ref("");
const direction = ref<Direction>("both");
const depth = ref(1);
const labelFilter = ref("");
const limit = ref(500);
const results = ref<VNode[]>([]);
const selected = ref<{ title: string; props: Record<string, unknown> } | null>(null);
const highlightedCount = ref(0);
const busy = ref(false);
const errorMsg = ref("");

const canvasEl = ref<HTMLElement | null>(null);
let graph = new Graph({ multi: true, allowSelfLoops: true, type: "directed" });
let sigma: Sigma | null = null;
let resizeObserver: ResizeObserver | null = null;
let anchorKey: string | undefined;

function setError(e: unknown): void {
  errorMsg.value = e instanceof Error ? e.message : String(e);
}

function mountSigma(): void {
  if (!canvasEl.value) return;
  sigma?.kill();
  sigma = new Sigma(graph, canvasEl.value, {
    settings: {
      itemSizesReference: "screen",
      labelDensity: 0.08,
      labelRenderedSizeThreshold: 6,
      enableEdgeEvents: true,
    },
  });
  sigma.on("clickNode", ({ node }) => {
    const attrs = graph.getNodeAttributes(node);
    selected.value = {
      title: `${attrs.vLabel ?? ""}: ${node}`.trim(),
      props: (attrs.props as Record<string, unknown>) ?? {},
    };
    void highlightNode(node);
  });
  sigma.on("clickEdge", ({ edge }) => {
    const attrs = graph.getEdgeAttributes(edge);
    const source = graph.source(edge);
    const target = graph.target(edge);
    selected.value = {
      title: `${source} -[${attrs.vLabel ?? ""}]-> ${target}`,
      props: (attrs.props as Record<string, unknown>) ?? {},
    };
  });
  sigma.on("clickStage", () => {
    clearHighlight();
  });
}

function addSubgraph(
  nodes: Map<string, VNode>,
  edges: Map<number, { edge: VEdge; source: string; target: string }>,
  near?: string,
): void {
  const pos = near && graph.hasNode(near) ? graph.getNodeAttributes(near) : null;
  for (const n of nodes.values()) {
    if (!graph.hasNode(n.key)) {
      graph.addNode(n.key, {
        label: n.key,
        x: (pos?.x ?? 0) + (Math.random() - 0.5) * 4,
        y: (pos?.y ?? 0) + (Math.random() - 0.5) * 4,
        size: 6,
        color: "#2563eb",
        labelVisibility: "auto",
        vLabel: n.label,
        props: n.props ?? {},
      });
    }
  }
  for (const { edge, source, target } of edges.values()) {
    if (!graph.hasNode(source) || !graph.hasNode(target)) continue;
    const key = String(edge.id);
    if (!graph.hasEdge(key)) {
      graph.addDirectedEdgeWithKey(key, source, target, {
        label: edge.label,
        color: "#94a3b8",
        size: 1,
        labelVisibility: "hidden",
        vLabel: edge.label,
        props: edge.props ?? {},
      });
    }
  }
}

async function loadOverview(): Promise<void> {
  busy.value = true;
  errorMsg.value = "";
  try {
    const cap = clampLimit(limit.value);
    const [st, edgeRes, nodeRes] = await Promise.all([
      client.stats(),
      client.cypher(overviewQuery(cap)),
      client.cypher(lonelyNodesQuery(cap)),
    ]);
    stats.value = st;
    const fromEdges = rowsToSubgraph(edgeRes.rows);
    const fromNodes = rowsToSubgraph(nodeRes.rows).nodes;
    for (const [k, v] of fromNodes) fromEdges.nodes.set(k, v);
    graph = buildGraph(fromEdges.nodes.values(), fromEdges.edges.values(), true);
    anchorKey = undefined;
    highlightedCount.value = 0;
    selected.value = null;
    results.value = [];
    mountSigma();
  } catch (e) {
    setError(e);
  } finally {
    busy.value = false;
  }
}

async function search(): Promise<void> {
  errorMsg.value = "";
  const text = searchText.value.trim();
  if (!text) {
    results.value = [];
    return;
  }
  busy.value = true;
  try {
    const res = await client.cypher(searchQuery(text, 50));
    results.value = [...rowsToSubgraph(res.rows).nodes.values()];
    if (results.value.length === 0) {
      errorMsg.value = `no node matches "${text}"`;
    }
  } catch (e) {
    setError(e);
  } finally {
    busy.value = false;
  }
}

async function highlightNode(key: string): Promise<void> {
  busy.value = true;
  errorMsg.value = "";
  anchorKey = key;
  try {
    const cap = clampLimit(limit.value);
    const label = labelFilter.value.trim() || undefined;
    let hiNodes = new Set<string>([key]);
    let hiEdges = new Set<string>();

    if (depth.value <= 1) {
      const res = await client.cypher(
        neighborQuery(key, direction.value, cap, label),
      );
      const sub = rowsToSubgraph(res.rows);
      for (const k of sub.nodes.keys()) hiNodes.add(k);
      for (const id of sub.edges.keys()) hiEdges.add(String(id));
      addSubgraph(sub.nodes, sub.edges, key);
    } else {
      const bfs = await client.query([key], direction.value, depth.value);
      const keys = bfs.nodes.map((n) => n.key);
      hiNodes = new Set(keys);
      const q = inducedEdgesQuery(keys, cap);
      if (q) {
        const res = await client.cypher(q);
        const sub = rowsToSubgraph(res.rows);
        for (const id of sub.edges.keys()) hiEdges.add(String(id));
        addSubgraph(sub.nodes, sub.edges, key);
      }
    }

    const attrs = graph.hasNode(key) ? graph.getNodeAttributes(key) : null;
    selected.value = {
      title: `${attrs?.vLabel ?? ""}: ${key}`.trim(),
      props: (attrs?.props as Record<string, unknown>) ?? {},
    };
    // Index newly added nodes and edges before attribute updates. Sigma 4's
    // partial refresh with skipIndexation throws "can't be repaint" otherwise.
    sigma?.refresh();
    applyHighlight(graph, hiNodes, hiEdges, key);
    highlightedCount.value = hiNodes.size;
    sigma?.refresh();
  } catch (e) {
    setError(e);
  } finally {
    busy.value = false;
  }
}

function clearHighlight(): void {
  anchorKey = undefined;
  highlightedCount.value = 0;
  selected.value = null;
  resetHighlight(graph);
  sigma?.refresh();
}

function pickResult(node: VNode): void {
  selected.value = {
    title: `${node.label}: ${node.key}`.trim(),
    props: node.props ?? {},
  };
  void highlightNode(node.key);
}

onMounted(async () => {
  resizeObserver = new ResizeObserver(() => sigma?.refresh());
  if (canvasEl.value) resizeObserver.observe(canvasEl.value);
  await loadOverview();
});

onBeforeUnmount(() => {
  resizeObserver?.disconnect();
  sigma?.kill();
});
</script>

<template>
  <div class="flex h-full flex-col bg-base-100 text-base-content">
    <div class="navbar min-h-12 border-b border-base-300 px-4">
      <div class="flex-1 gap-2">
        <span class="text-lg font-semibold">vectra-ui</span>
        <span v-if="stats" class="badge badge-ghost">nodes: {{ stats.nodes }}</span>
        <span v-if="stats" class="badge badge-ghost">edges: {{ stats.edges }}</span>
        <span v-if="highlightedCount" class="badge badge-warning">
          highlighted: {{ highlightedCount }}
        </span>
      </div>
      <div class="flex-none">
        <button class="btn btn-sm btn-primary" :disabled="busy" @click="loadOverview">
          Reload
        </button>
      </div>
    </div>

    <div v-if="errorMsg" role="alert" class="alert alert-error rounded-none py-2 text-sm">
      <span>{{ errorMsg }}</span>
    </div>

    <div class="flex min-h-0 flex-1">
      <aside class="flex w-80 shrink-0 flex-col gap-3 overflow-y-auto border-r border-base-300 bg-base-200 p-3">
        <form @submit.prevent="search">
          <label class="label" for="search-input">
            <span class="label-text font-medium">Search node key or label</span>
          </label>
          <div class="join w-full">
            <input
              id="search-input"
              v-model="searchText"
              class="input input-bordered input-sm join-item min-w-0 flex-1"
              placeholder="e.g. payments"
              data-testid="search-input"
            />
            <button class="btn btn-sm btn-primary join-item" type="submit" data-testid="search-btn">
              Find
            </button>
          </div>
        </form>

        <ul v-if="results.length" class="menu menu-sm bg-base-100 rounded-box" data-testid="search-results">
          <li v-for="n in results" :key="n.key">
            <button type="button" @click="pickResult(n)">
              <span class="truncate">{{ n.key }}</span>
              <span class="badge badge-outline badge-xs">{{ n.label }}</span>
            </button>
          </li>
        </ul>

        <div class="divider my-0"></div>

        <div class="grid grid-cols-2 gap-2">
          <div>
            <label class="label" for="direction"><span class="label-text">Direction</span></label>
            <select id="direction" v-model="direction" class="select select-bordered select-sm w-full" data-testid="direction">
              <option value="both">both</option>
              <option value="out">out</option>
              <option value="in">in</option>
            </select>
          </div>
          <div>
            <label class="label" for="depth"><span class="label-text">Hops</span></label>
            <input id="depth" v-model.number="depth" type="number" min="1" max="5"
              class="input input-bordered input-sm w-full" data-testid="depth" />
          </div>
        </div>

        <div class="grid grid-cols-2 gap-2">
          <div>
            <label class="label" for="edge-label"><span class="label-text">Edge label</span></label>
            <input id="edge-label" v-model="labelFilter" class="input input-bordered input-sm w-full"
              placeholder="optional" data-testid="edge-label" />
          </div>
          <div>
            <label class="label" for="limit"><span class="label-text">Element limit</span></label>
            <input id="limit" v-model.number="limit" type="number" min="1" max="5000"
              class="input input-bordered input-sm w-full" data-testid="limit" />
          </div>
        </div>

        <div class="flex gap-2">
          <button class="btn btn-sm btn-accent flex-1" :disabled="!anchorKey || busy"
            data-testid="highlight-btn" @click="anchorKey && highlightNode(anchorKey)">
            Highlight
          </button>
          <button class="btn btn-sm btn-ghost" data-testid="clear-btn" @click="clearHighlight">
            Clear
          </button>
        </div>
      </aside>

      <main id="sigma-canvas" ref="canvasEl" data-testid="graph-canvas"></main>

      <aside class="w-72 shrink-0 overflow-y-auto border-l border-base-300 bg-base-200 p-3" data-testid="inspector">
        <div v-if="selected">
          <h2 class="text-sm font-semibold break-all">{{ selected.title }}</h2>
          <div class="divider my-2"></div>
          <pre class="text-xs whitespace-pre-wrap break-all">{{ JSON.stringify(selected.props, null, 2) }}</pre>
        </div>
        <p v-else class="text-sm opacity-60">Click a node or edge to inspect properties.</p>
      </aside>
    </div>
  </div>
</template>
