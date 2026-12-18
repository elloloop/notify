package server

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
)

// healthState is a tiny exported view of the service's liveness. /healthz
// returns 200 + a JSON body when ready, 503 when shutting down or not-ready.
// The atomic boolean keeps the handler lock-free on the hot path.
type healthState struct {
	ready atomic.Bool
}

func newHealthState() *healthState {
	return &healthState{}
}

func (h *healthState) markReady()    { h.ready.Store(true) }
func (h *healthState) markNotReady() { h.ready.Store(false) }

// ServeHTTP implements the /healthz handler. The body is intentionally JSON so
// container orchestrators that scrape it can read structured output.
func (h *healthState) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	body := map[string]string{"status": "ok"}
	if !h.ready.Load() {
		body["status"] = "not_ready"
		w.WriteHeader(http.StatusServiceUnavailable)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	_ = json.NewEncoder(w).Encode(body)
}

// newJSONLogger returns a slog.Logger writing JSON lines to stdout at the
// configured level. JSON is the production default — humans get jq, machines
// get structured ingestion.
func newJSONLogger(level slog.Level) *slog.Logger {
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	return slog.New(handler)
}

func newMetricsMux(health *healthState) *http.ServeMux {
	return newMetricsMuxWithServerMetrics(health, nil)
}

func newMetricsMuxWithServerMetrics(health *healthState, metrics *ServerMetrics) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/healthz", health)
	mux.Handle("/health", health) // alias for ops-tool muscle memory
	mux.Handle("/metrics", metrics.handler())
	return mux
}
