package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"ledger-engine/internal/testdb"
)

func TestServerGracefulShutdown(t *testing.T) {
	pool := testdb.Open(t)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATABASE_URL", pool.Config().ConnString())
	t.Setenv("LEDGER_ADDR", address)
	t.Setenv("LEDGER_STRATEGY", "rowlock")
	t.Setenv("LEDGER_API_TOKEN", "test-client-token-123")
	t.Setenv("LEDGER_ADMIN_TOKEN", "test-admin-token-456")
	t.Setenv("LEDGER_REQUEST_TIMEOUT", "5s")
	t.Setenv("LEDGER_EXPIRATION_INTERVAL", "1h")
	dir := t.TempDir()
	cpu, heap := filepath.Join(dir, "cpu.prof"), filepath.Join(dir, "heap.prof")
	t.Setenv("LEDGER_CPU_PROFILE", cpu)
	t.Setenv("LEDGER_HEAP_PROFILE", heap)

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	finished := make(chan error, 1)
	go func() { finished <- run(ctx, slog.New(slog.NewTextHandler(io.Discard, nil))) }()

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
ready:
	for {
		select {
		case <-poll.C:
			response, err := client.Get("http://" + address + "/ready")
			if err == nil {
				_ = response.Body.Close()
				if response.StatusCode == http.StatusOK {
					break ready
				}
			}
		case err := <-finished:
			t.Fatalf("server stopped before it was ready: %v", err)
		case <-deadline.C:
			t.Fatal("server did not become ready before the deadline")
		}
	}
	stop()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server did not shut down")
	}
	for _, path := range []string{cpu, heap} {
		info, err := os.Stat(path)
		if err != nil || info.Size() == 0 {
			t.Fatalf("profile %s was not flushed: %v", path, err)
		}
	}
}
