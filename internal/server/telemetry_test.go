package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/elloloop/notify"
	notifyv1 "github.com/elloloop/notify/gen/go/notify/v1"
	"github.com/elloloop/notify/gen/go/notify/v1/notifyv1connect"
	"github.com/elloloop/notify/store/memory"
)

func makeRemoteTraceparent(t *testing.T) (string, trace.TraceID, trace.SpanID) {
	t.Helper()
	tid, err := trace.TraceIDFromHex("aaaabbbbccccddddeeeeffff00001111")
	if err != nil {
		t.Fatal(err)
	}
	sid, err := trace.SpanIDFromHex("1122334455667788")
	if err != nil {
		t.Fatal(err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(trace.ContextWithRemoteSpanContext(context.Background(), sc), carrier)
	return carrier["traceparent"], tid, sid
}

type failingNotifyStore struct {
	notify.Store
	failCreate bool
}

func (f *failingNotifyStore) CreateNotification(ctx context.Context, n *notify.Notification) (bool, error) {
	if f.failCreate {
		return false, errors.New("db write timed out")
	}
	return f.Store.CreateNotification(ctx, n)
}

type spyProvider struct {
	kind notify.ChannelKind
}

func (s *spyProvider) Kind() notify.ChannelKind { return s.kind }
func (s *spyProvider) Name() string             { return "spy-email" }
func (s *spyProvider) Send(_ context.Context, _ notify.Message) (notify.Receipt, error) {
	return notify.Receipt{Status: notify.StatusDelivered}, nil
}

func decodeJSONLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("json line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func TestServerTelemetry_TracesLogsAndCallers(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg := makeConfig()
	cfg.Auth.DevMode = false
	cfg.Auth.JWTSecret = "jwt-test-secret"
	cfg.Auth.InternalToken = "internal-test-secret"
	cfg.TraceTrustedCallers = []string{"service:internal"}

	store := &failingNotifyStore{Store: memory.New()}
	regs := notify.NewProviderRegistry()
	regs.Register(&spyProvider{kind: notify.ChannelEmail})

	srv, err := NewWithDeps(cfg, Dependencies{
		Logger:         logger,
		TracerProvider: tp,
		Store:          store,
		Providers:      regs,
	})
	if err != nil {
		t.Fatalf("NewWithDeps: %v", err)
	}

	tpHeader, upstreamTID, upstreamSID := makeRemoteTraceparent(t)

	t.Run("trusted internal caller joins trace and emits db and provider spans", func(t *testing.T) {
		logBuf.Reset()
		// Call internal handler over HTTP test server using Server's handler.
		ts := httptest.NewServer(srv.internalSrv.Handler)
		defer ts.Close()
		ic := notifyv1connect.NewNotificationInternalServiceClient(ts.Client(), ts.URL)

		req := connect.NewRequest(&notifyv1.NotifyRequest{
			TenantId:       "acme",
			NotificationId: "notif-1",
			UserIds:        []string{"user-1"},
			Channels:       []notifyv1.DeliveryChannel{notifyv1.DeliveryChannel_DELIVERY_CHANNEL_EMAIL},
			Title:          "hi",
			Body:           "body",
			Addresses: map[string]*notifyv1.ChannelAddresses{
				"user-1": {ByChannel: map[string]string{"email": "user@example.com"}},
			},
		})
		req.Header().Set("X-Notify-Internal-Token", "internal-test-secret")
		req.Header().Set("traceparent", tpHeader)
		req.Header().Set("X-Request-Id", "bad email value@example.com")

		if _, err := ic.Notify(context.Background(), req); err != nil {
			t.Fatalf("Notify: %v", err)
		}

		spans := sr.Ended()
		var serverSpan, dbSpan, provSpan sdktrace.ReadOnlySpan
		for _, sp := range spans {
			switch {
			case sp.Name() == notifyv1connect.NotificationInternalServiceNotifyProcedure:
				serverSpan = sp
			case sp.Name() == "db.CreateNotification":
				dbSpan = sp
			case sp.Name() == "provider.Send":
				provSpan = sp
			}
		}
		if serverSpan == nil || dbSpan == nil || provSpan == nil {
			t.Fatalf("missing expected spans: server=%v db=%v prov=%v", serverSpan != nil, dbSpan != nil, provSpan != nil)
		}
		if serverSpan.SpanContext().TraceID() != upstreamTID || serverSpan.Parent().SpanID() != upstreamSID {
			t.Fatalf("trusted internal call did not join upstream trace: %s vs %s", serverSpan.SpanContext().TraceID(), upstreamTID)
		}
		if dbSpan.SpanContext().TraceID() != upstreamTID || provSpan.SpanContext().TraceID() != upstreamTID {
			t.Fatalf("child spans did not share joined trace")
		}

		recs := decodeJSONLines(t, logBuf.String())
		if len(recs) != 1 || recs[0]["msg"] != "request" {
			t.Fatalf("expected 1 request line, got %+v", recs)
		}
		r := recs[0]
		if r["result_code"] != "ok" || r["calling_service"] != "internal" {
			t.Fatalf("unexpected fields: %+v", r)
		}
		if rid, _ := r["request_id"].(string); rid == "" || strings.Contains(rid, "@") {
			t.Fatalf("bad request_id %q", rid)
		}
		// Never leak recipient email into logs or spans.
		if strings.Contains(logBuf.String(), "user@example.com") {
			t.Fatalf("PII leaked into logs: %s", logBuf.String())
		}
	})

	t.Run("untrusted caller opens new linked root trace and refusal logs fixed reason", func(t *testing.T) {
		logBuf.Reset()
		before := len(sr.Ended())

		ts := httptest.NewServer(srv.clientServer.Handler)
		defer ts.Close()
		cc := notifyv1connect.NewNotificationClientServiceClient(ts.Client(), ts.URL)

		req := connect.NewRequest(&notifyv1.GetNotificationsRequest{})
		req.Header().Set("traceparent", tpHeader)
		_, err := cc.GetNotifications(context.Background(), req)
		if connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("code = %v, want unauthenticated", connect.CodeOf(err))
		}

		spans := sr.Ended()[before:]
		if len(spans) == 0 {
			t.Fatal("expected span for refused call")
		}
		sp := spans[len(spans)-1]
		if sp.SpanContext().TraceID() == upstreamTID {
			t.Fatalf("untrusted caller joined upstream trace")
		}
		if len(sp.Links()) != 1 || sp.Links()[0].SpanContext.TraceID() != upstreamTID {
			t.Fatalf("missing trace.Link on untrusted root span: %+v", sp.Links())
		}

		recs := decodeJSONLines(t, logBuf.String())
		if len(recs) != 2 {
			t.Fatalf("expected refusal + request lines, got %d: %s", len(recs), logBuf.String())
		}
		if recs[0]["msg"] != "refusal" || recs[0]["reason_code"] != "unauthenticated" {
			t.Fatalf("unexpected refusal log: %+v", recs[0])
		}
		if recs[1]["msg"] != "request" || recs[1]["caller_trace_id"] != upstreamTID.String() {
			t.Fatalf("unexpected request log: %+v", recs[1])
		}
	})

	t.Run("internal store fault emits request_error with cause and error span", func(t *testing.T) {
		logBuf.Reset()
		before := len(sr.Ended())
		store.failCreate = true
		defer func() { store.failCreate = false }()

		ts := httptest.NewServer(srv.internalSrv.Handler)
		defer ts.Close()
		ic := notifyv1connect.NewNotificationInternalServiceClient(ts.Client(), ts.URL)

		req := connect.NewRequest(&notifyv1.NotifyRequest{
			TenantId:       "acme",
			NotificationId: "notif-fail",
			UserIds:        []string{"user-1"},
			Channels:       []notifyv1.DeliveryChannel{notifyv1.DeliveryChannel_DELIVERY_CHANNEL_EMAIL},
			Title:          "hi",
			Body:           "body",
		})
		req.Header().Set("X-Notify-Internal-Token", "internal-test-secret")
		_, err := ic.Notify(context.Background(), req)
		if connect.CodeOf(err) != connect.CodeInternal {
			t.Fatalf("code = %v, want internal", connect.CodeOf(err))
		}

		spans := sr.Ended()[before:]
		var foundErr bool
		for _, sp := range spans {
			if sp.Status().Code == codes.Error {
				foundErr = true
			}
		}
		if !foundErr {
			t.Fatal("expected error status span")
		}

		recs := decodeJSONLines(t, logBuf.String())
		if len(recs) != 2 {
			t.Fatalf("expected request_error + request lines, got %d: %s", len(recs), logBuf.String())
		}
		if recs[0]["msg"] != "request_error" || !strings.Contains(recs[0]["cause"].(string), "db write timed out") {
			t.Fatalf("unexpected error log: %+v", recs[0])
		}
	})
}
