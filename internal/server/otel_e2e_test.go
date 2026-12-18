package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/elloloop/notify"
	notifyv1 "github.com/elloloop/notify/gen/go/notify/v1"
	"github.com/elloloop/notify/gen/go/notify/v1/notifyv1connect"
	"github.com/elloloop/notify/internal/observability"
	"github.com/elloloop/notify/store/memory"
)

type fakeOTLPCollector struct {
	srv     *httptest.Server
	mu      sync.Mutex
	traces  []*tracepb.Span
	metrics []*metricspb.Metric
	logs    []*logspb.LogRecord
}

func startFakeOTLPCollector(t *testing.T) *fakeOTLPCollector {
	t.Helper()
	fc := &fakeOTLPCollector{}
	fc.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		fc.mu.Lock()
		defer fc.mu.Unlock()
		switch r.URL.Path {
		case "/v1/traces":
			var req coltracepb.ExportTraceServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			for _, rs := range req.GetResourceSpans() {
				for _, ss := range rs.GetScopeSpans() {
					fc.traces = append(fc.traces, ss.GetSpans()...)
				}
			}
		case "/v1/metrics":
			var req colmetricspb.ExportMetricsServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			for _, rm := range req.GetResourceMetrics() {
				for _, sm := range rm.GetScopeMetrics() {
					fc.metrics = append(fc.metrics, sm.GetMetrics()...)
				}
			}
		case "/v1/logs":
			var req collogspb.ExportLogsServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			for _, rl := range req.GetResourceLogs() {
				for _, sl := range rl.GetScopeLogs() {
					fc.logs = append(fc.logs, sl.GetLogRecords()...)
				}
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(fc.srv.Close)
	return fc
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestE2E_FakeOTLPCollector_SucceedRefusedFail(t *testing.T) {
	collector := startFakeOTLPCollector(t)

	t.Setenv("NOTIFY_STORE_DRIVER", "memory")
	t.Setenv("NOTIFY_AUTH_JWT_SECRET", "e2e-jwt-secret-value")
	t.Setenv("NOTIFY_INTERNAL_TOKEN", "e2e-internal-secret-value")
	t.Setenv("NOTIFY_TRACE_TRUSTED_CALLERS", "service:internal")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.srv.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_SERVICE_NAME", "notify-e2e")
	t.Setenv("OTEL_METRIC_EXPORT_INTERVAL", "50ms")

	cfg, err := LoadConfigFromEnv()
	if err != nil {
		t.Fatalf("LoadConfigFromEnv: %v", err)
	}
	cfg.LogLevel = "info"
	cfg.LiveConnections.Enabled = false

	var stdoutBuf syncBuffer
	tel, err := observability.Setup(context.Background(), observability.SetupOptions{
		Level:        cfg.SlogLevel(),
		StdoutWriter: &stdoutBuf,
	})
	if err != nil {
		t.Fatalf("observability.Setup: %v", err)
	}

	store := &e2eStore{Store: memory.New()}
	regs := notify.NewProviderRegistry()
	regs.Register(&spyProvider{kind: notify.ChannelEmail})

	srv, err := NewWithDeps(cfg, Dependencies{
		Logger:            tel.Logger,
		TracerProvider:    tel.TracerProvider,
		MeterProvider:     tel.MeterProvider,
		TelemetryShutdown: tel.Shutdown,
		Store:             store,
		Providers:         regs,
	})
	if err != nil {
		t.Fatalf("NewWithDeps: %v", err)
	}

	clientLn := mustListen(t)
	internalLn := mustListen(t)
	metricsLn := mustListen(t)
	srv.UseTestListeners(clientLn, internalLn, metricsLn)

	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(runCtx) }()

	if err := waitForHealthOK("http://" + metricsLn.Addr().String() + "/healthz"); err != nil {
		t.Fatalf("healthz: %v", err)
	}

	tpHeader, upstreamTID, _ := makeRemoteTraceparent(t)
	ic := notifyv1connect.NewNotificationInternalServiceClient(&http.Client{}, "http://"+internalLn.Addr().String())
	cc := notifyv1connect.NewNotificationClientServiceClient(&http.Client{}, "http://"+clientLn.Addr().String())

	// 1. Request that succeeds (trusted caller joins upstream trace).
	reqOK := connect.NewRequest(&notifyv1.NotifyRequest{
		TenantId:       "acme",
		NotificationId: "e2e-ok-1",
		UserIds:        []string{"user-ok"},
		Channels:       []notifyv1.DeliveryChannel{notifyv1.DeliveryChannel_DELIVERY_CHANNEL_EMAIL},
		Title:          "Welcome",
		Body:           "Hello",
		Addresses: map[string]*notifyv1.ChannelAddresses{
			"user-ok": {ByChannel: map[string]string{"email": "user@example.com"}},
		},
	})
	reqOK.Header().Set("X-Notify-Internal-Token", "e2e-internal-secret-value")
	reqOK.Header().Set("traceparent", tpHeader)
	reqOK.Header().Set("X-Request-Id", "e2e-req-ok")
	if _, err := ic.Notify(context.Background(), reqOK); err != nil {
		t.Fatalf("succeed request: %v", err)
	}

	// 2. Requests that are refused:
	// (a) unauthenticated client call (untrusted caller gets linked root trace + fixed reason_code)
	reqRefused := connect.NewRequest(&notifyv1.GetNotificationsRequest{})
	reqRefused.Header().Set("traceparent", tpHeader)
	reqRefused.Header().Set("X-Request-Id", "e2e-req-refused")
	if _, err := cc.GetNotifications(context.Background(), reqRefused); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("refused code = %v, want unauthenticated", connect.CodeOf(err))
	}

	// (b) invalid Notify call (refusal metric on notify_notify_requests_total + refusal log & span)
	reqInvalid := connect.NewRequest(&notifyv1.NotifyRequest{TenantId: "acme"})
	reqInvalid.Header().Set("X-Notify-Internal-Token", "e2e-internal-secret-value")
	reqInvalid.Header().Set("X-Request-Id", "e2e-req-invalid")
	if _, err := ic.Notify(context.Background(), reqInvalid); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("invalid Notify code = %v, want invalid_argument", connect.CodeOf(err))
	}

	// 3. Request that fails with an internal store fault.
	store.fail = true
	reqFail := connect.NewRequest(&notifyv1.NotifyRequest{
		TenantId:       "acme",
		NotificationId: "e2e-fail-1",
		UserIds:        []string{"user-fail"},
		Channels:       []notifyv1.DeliveryChannel{notifyv1.DeliveryChannel_DELIVERY_CHANNEL_EMAIL},
		Title:          "Fail",
		Body:           "Boom",
	})
	reqFail.Header().Set("X-Notify-Internal-Token", "e2e-internal-secret-value")
	reqFail.Header().Set("X-Request-Id", "e2e-req-fail")
	if _, err := ic.Notify(context.Background(), reqFail); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("fail code = %v, want internal", connect.CodeOf(err))
	}
	store.fail = false

	// Check /metrics HTTP endpoint while still live.
	resp, err := (&http.Client{}).Get("http://" + metricsLn.Addr().String() + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	rawMetrics, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(rawMetrics), "notify_notify_requests_total") {
		t.Fatalf("/metrics missing notify_notify_requests_total:\n%s", string(rawMetrics))
	}

	// Shut down server (flushes OTLP traces, metrics, and logs).
	cancelRun()
	if err := <-runDone; err != nil {
		t.Fatalf("Run exit: %v", err)
	}

	// Verify stdout JSON logs.
	stdoutText := stdoutBuf.String()
	for _, banned := range []string{"user@example.com", "e2e-internal-secret-value"} {
		if strings.Contains(stdoutText, banned) {
			t.Fatalf("stdout JSON leaked secret/PII %q", banned)
		}
	}
	stdoutRecs := decodeJSONLines(t, stdoutText)
	var gotRefusal, gotError bool
	okTraceID := ""
	for _, rec := range stdoutRecs {
		switch rec["msg"] {
		case "refusal":
			if rec["request_id"] == "e2e-req-refused" && rec["reason_code"] == "unauthenticated" {
				gotRefusal = true
			}
		case "request_error":
			if rec["request_id"] == "e2e-req-fail" && rec["cause"] != "" {
				gotError = true
			}
		case "request":
			if rec["request_id"] == "e2e-req-ok" && rec["result_code"] == "ok" && rec["calling_service"] == "internal" {
				okTraceID, _ = rec["trace_id"].(string)
			}
		}
	}
	if !gotRefusal || !gotError || okTraceID != upstreamTID.String() {
		t.Fatalf("stdout logs missing expected entries: gotRefusal=%v gotError=%v okTraceID=%q\n%s",
			gotRefusal, gotError, okTraceID, stdoutText)
	}

	// Verify OTLP spans, logs, and metrics arrived at fake collector.
	collector.mu.Lock()
	defer collector.mu.Unlock()

	var okSpan, refusedSpan, failSpan, dbSpan, provSpan bool
	for _, sp := range collector.traces {
		tid := hex.EncodeToString(sp.GetTraceId())
		switch sp.GetName() {
		case notifyv1connect.NotificationInternalServiceNotifyProcedure:
			if tid == upstreamTID.String() && len(sp.GetParentSpanId()) > 0 {
				okSpan = true
			}
			if sp.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
				failSpan = true
			}
		case notifyv1connect.NotificationClientServiceGetNotificationsProcedure:
			if tid != upstreamTID.String() && len(sp.GetLinks()) == 1 && hex.EncodeToString(sp.GetLinks()[0].GetTraceId()) == upstreamTID.String() {
				refusedSpan = true
			}
		case "db.CreateNotification":
			dbSpan = true
		case "provider.Send":
			provSpan = true
		}
	}
	if !okSpan || !refusedSpan || !failSpan || !dbSpan || !provSpan {
		t.Fatalf("missing OTLP spans: ok=%v refused=%v fail=%v db=%v prov=%v", okSpan, refusedSpan, failSpan, dbSpan, provSpan)
	}

	var otlpLogsOK, otlpLogsRefusal, otlpLogsErr bool
	for _, lr := range collector.logs {
		body := lr.GetBody().GetStringValue()
		switch body {
		case "request":
			otlpLogsOK = true
		case "refusal":
			otlpLogsRefusal = true
		case "request_error":
			otlpLogsErr = true
		}
	}
	if !otlpLogsOK || !otlpLogsRefusal || !otlpLogsErr {
		t.Fatalf("missing OTLP logs: ok=%v refusal=%v error=%v", otlpLogsOK, otlpLogsRefusal, otlpLogsErr)
	}

	metricNames := map[string]bool{}
	notifyCodes := map[string]bool{}
	for _, m := range collector.metrics {
		metricNames[m.GetName()] = true
		if m.GetName() == "notify_notify_requests_total" {
			for _, dp := range m.GetSum().GetDataPoints() {
				for _, kv := range dp.GetAttributes() {
					if kv.GetKey() == "code" {
						notifyCodes[kv.GetValue().GetStringValue()] = true
					}
				}
			}
		}
	}
	for _, need := range []string{
		"notify_notify_requests_total",
		"notify_send_total",
		"notify_send_duration_seconds",
		"notify_store_op_total",
		"notify_store_op_duration_seconds",
	} {
		if !metricNames[need] {
			t.Fatalf("missing OTLP pushed metric %s (got %+v)", need, metricNames)
		}
	}
	for _, code := range []string{"ok", "invalid_argument", "internal"} {
		if !notifyCodes[code] {
			t.Fatalf("notify_notify_requests_total missing code=%s (got %+v)", code, notifyCodes)
		}
	}
}

type e2eStore struct {
	notify.Store
	fail bool
}

func (e *e2eStore) CreateNotification(ctx context.Context, n *notify.Notification) (bool, error) {
	if e.fail {
		return false, errors.New("e2e simulated store outage")
	}
	return e.Store.CreateNotification(ctx, n)
}
