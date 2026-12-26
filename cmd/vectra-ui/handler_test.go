package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/projanvil/vectra"
)

func testGraph(t *testing.T) *vectra.Graph {
	t.Helper()
	g := vectra.New()
	g.AddNode("a", "Service", map[string]any{"env": "prod"})
	g.AddNode("b", "Service", map[string]any{"env": "dev"})
	g.AddNode("c", "Store", nil)
	g.AddEdge("a", "b", "CALLS", nil)
	g.AddEdge("b", "c", "USES", nil)
	if err := g.SaveFile(filepath.Join(t.TempDir(), "graph.vg")); err != nil {
		t.Fatal(err)
	}
	return g
}

func postJSON(h http.Handler, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
	return rec
}

func getPath(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestHandlerUIAndAPI(t *testing.T) {
	h := newHandler(testGraph(t))

	ui := getPath(h, "/")
	if ui.Code != http.StatusOK || !strings.Contains(ui.Body.String(), "<!doctype html>") {
		t.Fatalf("UI: status=%d body=%q", ui.Code, ui.Body.String())
	}

	stats := getPath(h, "/v1/stats")
	if stats.Code != http.StatusOK || !strings.Contains(stats.Body.String(), `"nodes":3`) {
		t.Fatalf("stats: status=%d body=%q", stats.Code, stats.Body.String())
	}

	node := getPath(h, "/v1/nodes/a")
	if node.Code != http.StatusOK || !strings.Contains(node.Body.String(), `"key":"a"`) {
		t.Fatalf("node: status=%d body=%q", node.Code, node.Body.String())
	}

	rec := postJSON(h, "/v1/cypher", `{"query":"MATCH (a {key:'a'})-[e]-(b) RETURN a, e, b"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("cypher: status=%d body=%q", rec.Code, rec.Body.String())
	}
	var out struct {
		Rows []map[string]any `json:"rows"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Rows) != 1 {
		t.Fatalf("expected 1 incident edge row, got %d", len(out.Rows))
	}
	for _, col := range []string{"a", "e", "b"} {
		if _, ok := out.Rows[0][col]; !ok {
			t.Fatalf("missing column %q in row: %v", col, out.Rows[0])
		}
	}
}

func TestHandlerRejectsWrites(t *testing.T) {
	h := newHandler(testGraph(t))
	rec := postJSON(h, "/v1/cypher", `{"query":"CREATE (n:Service {key:'evil'})"}`)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "READ_ONLY") {
		t.Fatalf("write: status=%d body=%q", rec.Code, rec.Body.String())
	}
	st := getPath(h, "/v1/stats")
	if !strings.Contains(st.Body.String(), `"nodes":3`) {
		t.Fatalf("graph was mutated: %q", st.Body.String())
	}
}

func TestHandlerCypherBoundaries(t *testing.T) {
	h := newHandler(testGraph(t))
	cases := []struct {
		name string
		body string
		want int
		code string
	}{
		{"empty body", "", http.StatusBadRequest, "VALIDATION"},
		{"bad json", "{", http.StatusBadRequest, "VALIDATION"},
		{"missing query", `{}`, http.StatusBadRequest, "VALIDATION"},
		{"empty query", `{"query":""}`, http.StatusBadRequest, "VALIDATION"},
		{"parse error", `{"query":"MATCH (broken"}`, http.StatusBadRequest, "PARSE"},
		{"unknown function", `{"query":"MATCH (n) RETURN bogus(n.key)"}`, http.StatusBadRequest, "PARSE"},
		{"write create", `{"query":"CREATE (n:X {key:'x'})"}`, http.StatusForbidden, "READ_ONLY"},
		{"write delete", `{"query":"MATCH (n {key:'a'}) DELETE n"}`, http.StatusForbidden, "READ_ONLY"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := postJSON(h, "/v1/cypher", tc.body)
			if rec.Code != tc.want || !strings.Contains(rec.Body.String(), tc.code) {
				t.Fatalf("status=%d body=%q (want %d %s)", rec.Code, rec.Body.String(), tc.want, tc.code)
			}
		})
	}

	// Oversized body is truncated by io.LimitReader and fails JSON decode.
	big := `{"query":"MATCH (n) RETURN n LIMIT 1","pad":"` + strings.Repeat("x", 1<<20+10) + `"}`
	if rec := postJSON(h, "/v1/cypher", big); rec.Code != http.StatusBadRequest {
		t.Fatalf("oversized body: status=%d", rec.Code)
	}

	if rec := getPath(h, "/v1/nodes/missing"); rec.Code != http.StatusNotFound ||
		!strings.Contains(rec.Body.String(), "NODE_NOT_FOUND") {
		t.Fatalf("missing node: status=%d body=%q", rec.Code, rec.Body.String())
	}
	if rec := getPath(h, "/v1/unknown"); rec.Code != http.StatusNotFound ||
		!strings.Contains(rec.Body.String(), "NOT_FOUND") {
		t.Fatalf("unknown API: status=%d body=%q", rec.Code, rec.Body.String())
	}
	if rec := getPath(h, "/v1/health"); rec.Code != http.StatusOK {
		t.Fatalf("health: status=%d", rec.Code)
	}
}

func TestHandlerQueryBoundaries(t *testing.T) {
	h := newHandler(testGraph(t))
	cases := []struct {
		name string
		body string
		want int
		code string
	}{
		{"bad json", "{", http.StatusBadRequest, "VALIDATION"},
		{"empty from", `{"from":[]}`, http.StatusBadRequest, "VALIDATION"},
		{"bad direction", `{"from":["a"],"direction":"sideways"}`, http.StatusBadRequest, "VALIDATION"},
		{"missing start", `{"from":["zzz"]}`, http.StatusBadRequest, "NODE_NOT_FOUND"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := postJSON(h, "/v1/query", tc.body)
			if rec.Code != tc.want || !strings.Contains(rec.Body.String(), tc.code) {
				t.Fatalf("status=%d body=%q (want %d %s)", rec.Code, rec.Body.String(), tc.want, tc.code)
			}
		})
	}

	for _, tc := range []struct {
		dir      string
		maxDepth int
		want     []string
	}{
		{"out", 1, []string{"a", "b"}},
		{"out", 2, []string{"a", "b", "c"}},
		{"in", 1, []string{"a"}},
		{"both", 1, []string{"a", "b"}},
		{"both", 2, []string{"a", "b", "c"}},
	} {
		body, _ := json.Marshal(map[string]any{
			"from": []string{"a"}, "direction": tc.dir, "maxDepth": tc.maxDepth,
		})
		rec := postJSON(h, "/v1/query", string(body))
		if rec.Code != http.StatusOK {
			t.Fatalf("dir=%s depth=%d: status=%d body=%q", tc.dir, tc.maxDepth, rec.Code, rec.Body.String())
		}
		var out struct {
			Count int         `json:"count"`
			Nodes []nodeDepth `json:"nodes"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if out.Count != len(tc.want) || len(out.Nodes) != len(tc.want) {
			t.Fatalf("dir=%s depth=%d: got %v want %v", tc.dir, tc.maxDepth, out.Nodes, tc.want)
		}
		got := map[string]bool{}
		for _, n := range out.Nodes {
			got[n.Key] = true
		}
		for _, k := range tc.want {
			if !got[k] {
				t.Fatalf("dir=%s depth=%d: missing %q in %v", tc.dir, tc.maxDepth, k, got)
			}
		}
	}
}

func TestEmbeddedUIMatchesBuiltFile(t *testing.T) {
	disk, err := os.ReadFile(filepath.Join("web", "index.html"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(uiHTML, disk) {
		t.Fatalf("embedded UI differs from web/index.html (%d vs %d bytes): rebuild the frontend before go build", len(uiHTML), len(disk))
	}
	if !strings.Contains(string(uiHTML), "vectra-ui") {
		t.Fatal("embedded UI is missing the vectra-ui marker")
	}
}
