package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/projanvil/vectra"
)

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error": apiError{Code: code, Message: msg}})
}

type cypherRequest struct {
	Query string `json:"query"`
}

type queryRequest struct {
	From      []string `json:"from"`
	Direction string   `json:"direction"`
	MaxDepth  uint32   `json:"maxDepth"`
}

type nodeDepth struct {
	Key   string `json:"key"`
	Depth uint32 `json:"depth"`
}

func parseDirection(s string) (string, error) {
	switch s {
	case "", "out":
		return "out", nil
	case "in":
		return "in", nil
	case "both":
		return "both", nil
	default:
		return "", errors.New("direction must be out, in, or both")
	}
}

func bfsNodes(g *vectra.Graph, starts []vectra.NodeID, dir vectra.Direction, maxDepth uint32) []nodeDepth {
	opts := []vectra.BFSOption{vectra.WithDirection(dir)}
	if maxDepth > 0 {
		opts = append(opts, vectra.WithMaxDepth(maxDepth))
	}
	res, err := g.BFS(starts, opts...)
	if err != nil {
		return nil
	}
	out := make([]nodeDepth, 0, res.Count())
	for _, id := range res.Nodes() {
		node, ok := g.NodeByID(id)
		if ok {
			out = append(out, nodeDepth{Key: node.Key, Depth: res.Depth(id)})
		}
	}
	return out
}

func mergeDepth(a, b []nodeDepth) []nodeDepth {
	seen := make(map[string]int, len(a)+len(b))
	out := make([]nodeDepth, 0, len(a)+len(b))
	add := func(nd nodeDepth) {
		if i, ok := seen[nd.Key]; ok {
			if nd.Depth < out[i].Depth {
				out[i].Depth = nd.Depth
			}
			return
		}
		seen[nd.Key] = len(out)
		out = append(out, nd)
	}
	for _, nd := range a {
		add(nd)
	}
	for _, nd := range b {
		add(nd)
	}
	return out
}

// newHandler exposes the read-only API plus the embedded single-file UI.
// API routes use /v1/* so they take precedence over the GET / UI fallback.
func newHandler(g *vectra.Graph) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		st := g.Stats()
		writeJSON(w, http.StatusOK, map[string]any{
			"nodes":       st.Nodes,
			"edges":       st.Edges,
			"sccs":        st.SCCs,
			"cyclicNodes": st.CyclicNodes,
		})
	})
	mux.HandleFunc("GET /v1/nodes/{key}", func(w http.ResponseWriter, r *http.Request) {
		node, ok := g.NodeByKey(r.PathValue("key"))
		if !ok {
			writeErr(w, http.StatusNotFound, "NODE_NOT_FOUND", "node not found")
			return
		}
		writeJSON(w, http.StatusOK, node)
	})
	mux.HandleFunc("POST /v1/query", func(w http.ResponseWriter, r *http.Request) {
		var req queryRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "VALIDATION", "bad request body: "+err.Error())
			return
		}
		dir, err := parseDirection(req.Direction)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "VALIDATION", err.Error())
			return
		}
		if len(req.From) == 0 {
			writeErr(w, http.StatusBadRequest, "VALIDATION", "missing from")
			return
		}
		starts := make([]vectra.NodeID, 0, len(req.From))
		for _, k := range req.From {
			node, ok := g.NodeByKey(k)
			if !ok {
				writeErr(w, http.StatusBadRequest, "NODE_NOT_FOUND", "start node not found: "+k)
				return
			}
			starts = append(starts, node.ID)
		}
		var nodes []nodeDepth
		if dir == "both" {
			nodes = mergeDepth(bfsNodes(g, starts, vectra.DirOut, req.MaxDepth),
				bfsNodes(g, starts, vectra.DirIn, req.MaxDepth))
		} else {
			d := vectra.DirOut
			if dir == "in" {
				d = vectra.DirIn
			}
			nodes = bfsNodes(g, starts, d, req.MaxDepth)
		}
		layers := make([][]string, req.MaxDepth+1)
		for _, nd := range nodes {
			if int(nd.Depth) < len(layers) {
				layers[nd.Depth] = append(layers[nd.Depth], nd.Key)
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"count":  len(nodes),
			"nodes":  nodes,
			"layers": layers,
		})
	})
	mux.HandleFunc("POST /v1/cypher", func(w http.ResponseWriter, r *http.Request) {
		var req cypherRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "VALIDATION", "bad request body: "+err.Error())
			return
		}
		if req.Query == "" {
			writeErr(w, http.StatusBadRequest, "VALIDATION", "missing query")
			return
		}
		isWrite, err := vectra.CypherIsWrite(req.Query)
		if err != nil {
			var ce *vectra.CypherError
			if errors.As(err, &ce) {
				writeErr(w, http.StatusBadRequest, "PARSE", err.Error())
				return
			}
			writeErr(w, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		if isWrite {
			writeErr(w, http.StatusForbidden, "READ_ONLY", "vectra-ui is read-only")
			return
		}
		res, err := g.Cypher(req.Query)
		if err != nil {
			var ce *vectra.CypherError
			if errors.As(err, &ce) {
				writeErr(w, http.StatusBadRequest, "PARSE", err.Error())
				return
			}
			writeErr(w, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"columns": res.Columns,
			"rows":    res.Rows,
			"count":   len(res.Rows),
		})
	})
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if len(r.URL.Path) >= 4 && r.URL.Path[:4] == "/v1/" {
			writeErr(w, http.StatusNotFound, "NOT_FOUND", "unknown API route")
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		_, _ = w.Write(uiHTML)
	})
	return mux
}
