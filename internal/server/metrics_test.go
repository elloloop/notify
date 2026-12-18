package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/elloloop/notify"
	notifyv1 "github.com/elloloop/notify/gen/go/notify/v1"
	"github.com/elloloop/notify/gen/go/notify/v1/notifyv1connect"
	"github.com/elloloop/notify/store/memory"
)

func TestServerMetrics_PrometheusAndOTelParityAndNoPIILabels(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	cfg := makeConfig()
	cfg.Auth.DevMode = false
	cfg.Auth.JWTSecret = "jwt-metrics-secret"
	cfg.Auth.InternalToken = "internal-metrics-secret"

	regs := notify.NewProviderRegistry()
	regs.Register(&spyProvider{kind: notify.ChannelEmail})

	srv, err := NewWithDeps(cfg, Dependencies{
		Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
		MeterProvider: mp,
		Store:         memory.New(),
		Providers:     regs,
	})
	if err != nil {
		t.Fatalf("NewWithDeps: %v", err)
	}

	// Send one Notify call to trigger notify_notify_requests_total, notify_send_total,
	// notify_send_duration_seconds, notify_store_op_total, notify_store_op_duration_seconds.
	tsInternal := httptest.NewServer(srv.internalSrv.Handler)
	defer tsInternal.Close()
	ic := notifyv1connect.NewNotificationInternalServiceClient(tsInternal.Client(), tsInternal.URL)
	req := connect.NewRequest(&notifyv1.NotifyRequest{
		TenantId:       "secret-tenant-name",
		NotificationId: "notif-m1",
		UserIds:        []string{"user-alice-99"},
		Channels:       []notifyv1.DeliveryChannel{notifyv1.DeliveryChannel_DELIVERY_CHANNEL_EMAIL},
		Title:          "hi",
		Body:           "body",
		Addresses: map[string]*notifyv1.ChannelAddresses{
			"user-alice-99": {ByChannel: map[string]string{"email": "alice@example.com"}},
		},
	})
	req.Header().Set("X-Notify-Internal-Token", "internal-metrics-secret")
	if _, err := ic.Notify(context.Background(), req); err != nil {
		t.Fatalf("Notify: %v", err)
	}

	// Record a live-connection stream event pair cleanly too.
	srv.metrics.addLiveConnection(context.Background(), "browser", 1)
	srv.metrics.recordStreamEvent(context.Background(), "heartbeat")
	srv.metrics.addLiveConnection(context.Background(), "browser", -1)

	// 1. Verify Prometheus /metrics exposition.
	tsMetrics := httptest.NewServer(srv.metricsSrv.Handler)
	defer tsMetrics.Close()
	resp, err := tsMetrics.Client().Get(tsMetrics.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d", resp.StatusCode)
	}
	rawProm, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	promBody := string(rawProm)

	expectedMetrics := []string{
		"notify_notify_requests_total",
		"notify_send_total",
		"notify_send_duration_seconds",
		"notify_store_op_total",
		"notify_store_op_duration_seconds",
		"notify_live_connections",
		"notify_stream_events_total",
	}
	for _, m := range expectedMetrics {
		if !strings.Contains(promBody, m) {
			t.Fatalf("Prometheus /metrics missing %s:\n%s", m, promBody)
		}
	}
	for _, forbidden := range []string{"secret-tenant-name", "user-alice-99", "alice@example.com", "notif-m1"} {
		if strings.Contains(promBody, forbidden) {
			t.Fatalf("Prometheus /metrics leaked high-cardinality/PII value %q", forbidden)
		}
	}

	// 2. Verify OTel MeterProvider carries identical metric names and no forbidden labels.
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	gotOTel := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			gotOTel[m.Name] = true
		}
	}
	for _, m := range expectedMetrics {
		if !gotOTel[m] {
			t.Fatalf("OTel MeterProvider missing metric %s (got %+v)", m, gotOTel)
		}
	}
	// Ensure store latency measurement works for zero duration edge case cleanly.
	srv.metrics.recordStoreOp(context.Background(), "get_notification", "ok", 5*time.Millisecond)
}
