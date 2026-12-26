// vectra-ui opens one Vectra snapshot file and serves a read-only graph
// explorer on a local HTTP port. The frontend is embedded in the binary.
//
// Usage: vectra-ui -snapshot graph.vg -http :8080
package main

import (
	"context"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/projanvil/vectra"
)

//go:embed web/index.html
var uiHTML []byte

func main() {
	snapshot := flag.String("snapshot", "", "path to a .vg snapshot file (empty = empty graph)")
	httpAddr := flag.String("http", ":8080", "HTTP listen address")
	flag.Parse()
	if flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}

	g := vectra.New()
	if *snapshot != "" {
		loaded, err := vectra.LoadFile(*snapshot)
		if err != nil {
			fmt.Fprintln(os.Stderr, "vectra-ui: load snapshot:", err)
			os.Exit(1)
		}
		g = loaded
	}
	defer g.Close()

	srv := &http.Server{
		Addr:              *httpAddr,
		Handler:           newHandler(g),
		ReadHeaderTimeout: 10 * time.Second,
	}
	done := make(chan struct{})
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		close(done)
	}()

	fmt.Fprintf(os.Stderr, "vectra-ui http=%s snapshot=%q\n", *httpAddr, *snapshot)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, "vectra-ui:", err)
		os.Exit(1)
	}
	<-done
}
