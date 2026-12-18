package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSetup_DisabledDefaultsToNoopAndStdout(t *testing.T) {
	var buf bytes.Buffer
	tel, err := Setup(context.Background(), SetupOptions{
		Level:        slog.LevelInfo,
		StdoutWriter: &buf,
	})
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	defer func() { _ = tel.Shutdown(context.Background()) }()

	if tel.Config.TracesEnabled() || tel.Config.MetricsEnabled() || tel.Config.LogsEnabled() {
		t.Fatal("expected OTLP export off by default")
	}
	tel.Logger.Info("boot_check", "ok", true)
	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatalf("invalid JSON line %q: %v", buf.String(), err)
	}
	if rec["msg"] != "boot_check" {
		t.Fatalf("msg = %v, want boot_check", rec["msg"])
	}
}

func TestSetup_InvalidEnvFailsNamingSetting(t *testing.T) {
	t.Setenv(EnvEndpoint, "ftp://bad.example.com")
	_, err := Setup(context.Background(), SetupOptions{StdoutWriter: io.Discard})
	if err == nil || !strings.Contains(err.Error(), EnvEndpoint) {
		t.Fatalf("err = %v, want substring %q", err, EnvEndpoint)
	}
}

func TestSetup_HTTPHappyPathExportsAndShutdownFlushes(t *testing.T) {
	var traceHits, metricHits, logHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/traces":
			traceHits.Add(1)
		case "/v1/metrics":
			metricHits.Add(1)
		case "/v1/logs":
			logHits.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Setenv(EnvEndpoint, srv.URL)
	t.Setenv(EnvProtocol, ProtocolHTTPProtobuf)

	var buf bytes.Buffer
	tel, err := Setup(context.Background(), SetupOptions{
		Level:        slog.LevelInfo,
		StdoutWriter: &buf,
	})
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}

	ctx, sp := tel.TracerProvider.Tracer("test").Start(context.Background(), "op")
	tel.Logger.InfoContext(ctx, "hello_otel")
	sp.End()

	cnt, err := tel.MeterProvider.Meter("test").Int64Counter("test_counter")
	if err != nil {
		t.Fatalf("counter: %v", err)
	}
	cnt.Add(ctx, 1)

	if err := tel.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if traceHits.Load() == 0 || metricHits.Load() == 0 || logHits.Load() == 0 {
		t.Fatalf("expected OTLP hits across all signals, got traces=%d metrics=%d logs=%d",
			traceHits.Load(), metricHits.Load(), logHits.Load())
	}
}

func TestErrorReporter_RateLimitsToOncePerMinute(t *testing.T) {
	var buf bytes.Buffer
	local := slog.New(slog.NewJSONHandler(&buf, nil))
	now := time.Unix(1_700_000_000, 0)
	r := NewErrorReporter(local, func() time.Time { return now })

	r.Handle(errors.New("collector down 1"))
	now = now.Add(30 * time.Second)
	r.Handle(errors.New("collector down 2"))
	now = now.Add(31 * time.Second)
	r.Handle(errors.New("collector down 3"))

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("logged %d lines, want 2: %s", len(lines), buf.String())
	}
}
