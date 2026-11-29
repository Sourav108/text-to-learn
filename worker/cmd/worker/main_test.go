package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/config"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func testConfig(t *testing.T, vars map[string]string) config.Config {
	t.Helper()
	base := map[string]string{"CONTRACTS_DIR": "../../../contracts", "FAKE_LATENCY": "0s"}
	for k, v := range vars {
		base[k] = v
	}
	cfg, err := config.Load(func(k string) string { return base[k] })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// TestServesGenerateAndShutsDown starts the real server with the fake
// provider, generates a course over HTTP, then shuts down cleanly.
func TestServesGenerateAndShutsDown(t *testing.T) {
	cfg := testConfig(t, nil)
	handler, err := build(cfg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln, handler, cfg.WriteTimeout(), quiet) }()

	base := "http://" + ln.Addr().String()
	if err := probe(t.Context(), base+"/readyz"); err != nil {
		t.Fatalf("readyz: %v", err)
	}
	body, _ := os.ReadFile("../../../contracts/examples/http/generate-request.valid.json")
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/v1/generate", bytes.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("generate status %d", resp.StatusCode)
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
	if err := probe(t.Context(), base+"/healthz"); err == nil {
		t.Fatal("probe succeeded after shutdown")
	}
}

func TestBuildFailsFastWithoutContracts(t *testing.T) {
	cfg := testConfig(t, map[string]string{"CONTRACTS_DIR": t.TempDir()})
	if _, err := build(cfg, quiet); err == nil {
		t.Fatal("build succeeded without contracts")
	}
}

func TestBuildWiresGeminiWithoutCallingIt(t *testing.T) {
	cfg := testConfig(t, map[string]string{"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k", "GEMINI_MODEL": "m"})
	if _, err := build(cfg, quiet); err != nil {
		t.Fatal(err)
	}
}
