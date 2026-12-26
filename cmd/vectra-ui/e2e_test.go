package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/projanvil/vectra"
)

// TestBinaryE2E builds the actual vectra-ui binary, starts it against a .vg
// snapshot, and checks the embedded UI plus the read-only API over HTTP.
func TestBinaryE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping binary e2e in -short mode")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "vectra-ui")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	snapshot := filepath.Join(dir, "sample.vg")
	g := vectra.New()
	g.AddNode("gw", "Service", map[string]any{"env": "prod"})
	g.AddNode("pay", "Service", map[string]any{"env": "prod"})
	g.AddNode("db", "Store", nil)
	g.AddEdge("gw", "pay", "CALLS", map[string]any{"w": 2})
	g.AddEdge("pay", "db", "USES", nil)
	if err := g.Seal(); err != nil {
		t.Fatal(err)
	}
	if err := g.SaveFile(snapshot); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	cmd := exec.Command(bin, "-snapshot", snapshot, "-http", addr)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	base := "http://" + addr
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get(base + "/v1/health")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not become ready: %v\n%s", err, stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	get := func(path string) (int, string) {
		resp, err := client.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	post := func(path, body string) (int, string) {
		resp, err := client.Post(base+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	if code, body := get("/"); code != http.StatusOK ||
		!strings.Contains(body, "vectra-ui") ||
		strings.Contains(body, "cdn.jsdelivr.net") {
		t.Fatalf("embedded UI: code=%d len=%d", code, len(body))
	}
	if code, body := get("/v1/stats"); code != http.StatusOK ||
		!strings.Contains(body, `"nodes":3`) || !strings.Contains(body, `"edges":2`) {
		t.Fatalf("stats: code=%d body=%q", code, body)
	}
	if code, body := post("/v1/cypher",
		`{"query":"MATCH (a {key:'gw'})-[e]-(b) RETURN a, e, b"}`); code != http.StatusOK ||
		!strings.Contains(body, `"CALLS"`) {
		t.Fatalf("neighbor cypher: code=%d body=%q", code, body)
	}
	if code, body := post("/v1/query",
		`{"from":["gw"],"direction":"out","maxDepth":2}`); code != http.StatusOK {
		t.Fatalf("bfs query: code=%d body=%q", code, body)
	} else {
		var out struct {
			Count int `json:"count"`
		}
		if err := json.Unmarshal([]byte(body), &out); err != nil || out.Count != 3 {
			t.Fatalf("bfs count: got %d err=%v body=%q", out.Count, err, body)
		}
	}
	if code, body := post("/v1/cypher",
		`{"query":"CREATE (n:X {key:'bad'})"}`); code != http.StatusForbidden {
		t.Fatalf("write guard: code=%d body=%s", code, body)
	}
}
