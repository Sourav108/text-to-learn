package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"
)

// TestRunServesHealthAndShutsDown starts the real server, probes /healthz,
// then cancels the context and expects a clean, timely shutdown.
func TestRunServesHealthAndShutsDown(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln, slog.New(slog.NewTextHandler(io.Discard, nil))) }()

	url := "http://" + ln.Addr().String() + "/healthz"
	if err := probe(t.Context(), url); err != nil {
		t.Fatalf("probe: %v", err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil", err)
		}
	case <-time.After(shutdownTimeout + time.Second):
		t.Fatal("run did not return after context cancel")
	}

	if err := probe(t.Context(), url); err == nil {
		t.Fatal("probe succeeded after shutdown")
	}
}
