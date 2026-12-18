package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/elloloop/notify/gen/go/notify/v1/notifyv1connect"
	"github.com/elloloop/notify/internal/observability"
)

const (
	requestIDHeader        = "X-Request-Id"
	maxRequestIDLen        = 128
	maxUserAgentProductLen = 64
)

// RequestTelemetryConfig configures HTTP edge request telemetry for notify.
type RequestTelemetryConfig struct {
	Logger          *slog.Logger
	TracerProvider  trace.TracerProvider
	TrustedCallers  []string
	TrustAllCallers bool
	Clock           func() time.Time
	ResolveCaller   func(r *http.Request) (callingService string, verifiedIDs []string, trustKeys []string)
}

func httpTelemetryMiddleware(cfg RequestTelemetryConfig) func(http.Handler) http.Handler {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	tp := cfg.TracerProvider
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	trusted := trustedCallerSet(cfg.TrustedCallers)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := clock()
			requestID := extractOrNewRequestID(r)
			outcome := &observability.RequestOutcome{}
			ctx := observability.WithRequestOutcome(r.Context(), outcome)

			var callingService string
			var verifiedIDs, trustKeys []string
			if cfg.ResolveCaller != nil {
				callingService, verifiedIDs, trustKeys = cfg.ResolveCaller(r)
				if callingService != "" || len(verifiedIDs) > 0 {
					observability.SetVerifiedCaller(ctx, callingService, verifiedIDs...)
				}
			}
			isTrusted := cfg.TrustAllCallers || isTrustedCaller(trusted, callingService, verifiedIDs, trustKeys)
			ctx, span, callerTraceID := startRequestSpan(ctx, tp, r, callingService, isTrusted, requestID)

			rw := &statusResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}
			defer func() {
				emitRequestTelemetry(ctx, logger, span, r, outcome, requestID, callerTraceID, isTrusted, rw.statusCode, clock().Sub(start))
			}()
			next.ServeHTTP(rw, r.WithContext(ctx))
		})
	}
}

func trustedCallerSet(callers []string) map[string]bool {
	if len(callers) == 0 {
		return nil
	}
	out := make(map[string]bool, len(callers))
	for _, c := range callers {
		if c = strings.TrimSpace(c); c != "" {
			out[c] = true
		}
	}
	return out
}

func isTrustedCaller(trusted map[string]bool, callingService string, verifiedIDs, trustKeys []string) bool {
	if len(trusted) == 0 {
		return false
	}
	if callingService != "" && trusted[callingService] {
		return true
	}
	for _, id := range verifiedIDs {
		if id != "" && trusted[id] {
			return true
		}
	}
	for _, k := range trustKeys {
		if k != "" && trusted[k] {
			return true
		}
	}
	return false
}

func startRequestSpan(
	ctx context.Context,
	tp trace.TracerProvider,
	r *http.Request,
	callingService string,
	trusted bool,
	requestID string,
) (context.Context, trace.Span, string) {
	prop := otel.GetTextMapPropagator()
	extracted := ctx
	if prop != nil {
		extracted = prop.Extract(ctx, propagation.HeaderCarrier(r.Header))
	}
	remoteSC := trace.SpanContextFromContext(extracted)
	if !remoteSC.IsValid() {
		extracted = propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(r.Header))
		remoteSC = trace.SpanContextFromContext(extracted)
	}
	var callerTraceID string
	if remoteSC.IsValid() && remoteSC.HasTraceID() {
		callerTraceID = remoteSC.TraceID().String()
	}

	urlPath := observability.SanitizeLogValue(r.URL.Path)
	attrs := []attribute.KeyValue{
		attribute.String("http.request.method", observability.SanitizeLogValue(r.Method)),
		attribute.String("url.path", urlPath),
		attribute.String("request.id", requestID),
	}
	if callingService != "" {
		attrs = append(attrs, attribute.String("calling.service", observability.SanitizeLogValue(callingService)))
	}
	if callerTraceID != "" {
		attrs = append(attrs,
			attribute.String("caller.trace_id", callerTraceID),
			attribute.Bool("caller.trace_trusted", trusted),
		)
	}

	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attrs...),
	}
	parentCtx := ctx
	switch {
	case remoteSC.IsValid() && trusted:
		parentCtx = extracted
	case remoteSC.IsValid() && !trusted:
		opts = append(opts, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remoteSC}))
	default:
		opts = append(opts, trace.WithNewRoot())
	}

	spanName := urlPath
	if spanName == "" {
		spanName = observability.SanitizeLogValue(r.Method)
	}
	newCtx, span := tp.Tracer(observability.InstrumentationScope).Start(parentCtx, spanName, opts...)
	return newCtx, span, callerTraceID
}

func emitRequestTelemetry(
	ctx context.Context,
	logger *slog.Logger,
	span trace.Span,
	r *http.Request,
	outcome *observability.RequestOutcome,
	requestID, callerTraceID string,
	trusted bool,
	statusCode int,
	duration time.Duration,
) {
	if statusCode == 0 {
		statusCode = http.StatusOK
	}
	snap := outcome.Snapshot()
	resultCode := snap.ResultCode
	if resultCode == "" {
		resultCode = httpStatusToResultCode(statusCode)
	}
	refusalCode := snap.RefusalCode
	faultCause := snap.FaultCause
	if refusalCode == "" && faultCause == "" && !snap.FaultLogged && !snap.RefusalLogged {
		if statusCode >= http.StatusInternalServerError {
			faultCause = httpStatusToFaultCause(statusCode)
		} else if statusCode >= http.StatusBadRequest {
			refusalCode = httpStatusToRefusalCode(statusCode)
		}
	}

	callingService := observability.SanitizeLogValue(snap.CallingService)
	if callingService == "" {
		callingService = userAgentProduct(r.UserAgent())
	}
	method := observability.SanitizeLogValue(r.Method)
	urlPath := observability.SanitizeLogValue(r.URL.Path)
	proc := observability.SanitizeLogValue(snap.Procedure)
	requestID = observability.SanitizeLogValue(requestID)
	callerTraceID = observability.SanitizeLogValue(callerTraceID)
	resultCode = observability.SanitizeLogValue(resultCode)
	refusalCode = observability.SanitizeLogValue(refusalCode)
	faultCause = observability.SanitizeLogValue(faultCause)

	if span != nil {
		span.SetAttributes(
			attribute.Int("http.response.status_code", statusCode),
			attribute.String("rpc.response.status_code", resultCode),
		)
		if proc != "" {
			span.SetName(proc)
			span.SetAttributes(attribute.String("rpc.method", proc))
		}
		if refusalCode != "" {
			span.SetAttributes(attribute.String("refusal.reason_code", refusalCode))
		}
		if faultCause != "" {
			span.SetStatus(codes.Error, faultCause)
		}
		span.End()
	}

	traceID := observability.SanitizeLogValue(observability.TraceIDFromContext(ctx))
	if traceID == "" && trusted && callerTraceID != "" {
		traceID = callerTraceID
	}

	if faultCause != "" && !snap.FaultLogged {
		errArgs := []any{
			"method", method,
			"path", urlPath,
			"result_code", resultCode,
			"request_id", requestID,
			"cause", faultCause,
			"calling_service", callingService,
			"verified_caller_ids", snap.VerifiedCallerIDs,
		}
		if traceID != "" {
			errArgs = append(errArgs, "trace_id", traceID)
		}
		if proc != "" {
			errArgs = append(errArgs, "rpc.method", proc)
		}
		logger.ErrorContext(ctx, "request_error", errArgs...)
	} else if refusalCode != "" && !snap.RefusalLogged {
		refArgs := []any{
			"method", method,
			"path", urlPath,
			"result_code", resultCode,
			"reason_code", refusalCode,
			"request_id", requestID,
			"calling_service", callingService,
			"verified_caller_ids", snap.VerifiedCallerIDs,
		}
		if traceID != "" {
			refArgs = append(refArgs, "trace_id", traceID)
		}
		if proc != "" {
			refArgs = append(refArgs, "rpc.method", proc)
		}
		logger.WarnContext(ctx, "refusal", refArgs...)
	}

	reqArgs := []any{
		"method", method,
		"path", urlPath,
		"result_code", resultCode,
		"duration", duration.Seconds(),
		"duration_ms", duration.Milliseconds(),
		"trace_id", traceID,
		"request_id", requestID,
		"calling_service", callingService,
		"verified_caller_ids", snap.VerifiedCallerIDs,
	}
	if proc != "" {
		reqArgs = append(reqArgs, "rpc.method", proc)
	}
	if callerTraceID != "" && callerTraceID != traceID {
		reqArgs = append(reqArgs, "caller_trace_id", callerTraceID)
	}
	logger.InfoContext(ctx, "request", reqArgs...)
}

type telemetryOutcomeInterceptor struct {
	metrics *ServerMetrics
}

func newTelemetryOutcomeInterceptor(metrics *ServerMetrics) connect.Interceptor {
	return telemetryOutcomeInterceptor{metrics: metrics}
}

func (t telemetryOutcomeInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		proc := req.Spec().Procedure
		observability.SetProcedure(ctx, proc)
		resp, err := next(ctx, req)
		recordConnectOutcome(ctx, err)
		if t.metrics != nil && proc == notifyv1connect.NotificationInternalServiceNotifyProcedure {
			code := "ok"
			if err != nil {
				code = connect.CodeOf(err).String()
			}
			t.metrics.recordNotifyRequest(ctx, code)
		}
		return resp, err
	}
}

func (telemetryOutcomeInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (t telemetryOutcomeInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		observability.SetProcedure(ctx, conn.Spec().Procedure)
		err := next(ctx, conn)
		recordConnectOutcome(ctx, err)
		return err
	}
}

func recordConnectOutcome(ctx context.Context, err error) {
	if err == nil {
		observability.SetResult(ctx, "ok")
		return
	}
	code := connect.CodeOf(err)
	resultCode := code.String()
	switch code {
	case connect.CodeInternal, connect.CodeUnavailable, connect.CodeUnknown, connect.CodeDataLoss:
		observability.SetFault(ctx, resultCode, err)
	case connect.CodeUnimplemented:
		observability.SetRefusal(ctx, resultCode, "feature_disabled")
	default:
		observability.SetRefusal(ctx, resultCode, code.String())
	}
}

func extractOrNewRequestID(r *http.Request) string {
	if r != nil {
		if tok := headerToken(r.Header.Get(requestIDHeader), maxRequestIDLen); tok != "" {
			return tok
		}
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "req-" + strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b[:])
}

func userAgentProduct(ua string) string {
	product, _, _ := strings.Cut(ua, " ")
	return headerToken(product, maxUserAgentProductLen)
}

func headerToken(value string, maxLen int) string {
	if value == "" || len(value) > maxLen {
		return ""
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		ok := ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') || strings.IndexByte("-._:/", c) >= 0
		if !ok {
			return ""
		}
	}
	return value
}

func httpStatusToResultCode(code int) string {
	switch {
	case code >= 200 && code < 300:
		return "ok"
	case code == http.StatusBadRequest:
		return "invalid_argument"
	case code == http.StatusUnauthorized:
		return "unauthenticated"
	case code == http.StatusForbidden:
		return "permission_denied"
	case code == http.StatusNotFound:
		return "not_found"
	case code == http.StatusConflict:
		return "already_exists"
	case code == http.StatusTooManyRequests:
		return "resource_exhausted"
	case code == http.StatusServiceUnavailable:
		return "unavailable"
	case code >= 500:
		return "internal"
	default:
		return strconv.Itoa(code)
	}
}

func httpStatusToRefusalCode(code int) string {
	switch code {
	case http.StatusBadRequest:
		return "invalid_argument"
	case http.StatusUnauthorized:
		return "unauthenticated"
	case http.StatusForbidden:
		return "permission_denied"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusMethodNotAllowed:
		return "method_not_allowed"
	case http.StatusConflict:
		return "already_exists"
	case http.StatusTooManyRequests:
		return "rate_limited"
	default:
		return "request_refused"
	}
}

func httpStatusToFaultCause(code int) string {
	if t := http.StatusText(code); t != "" {
		return strings.ToLower(strings.ReplaceAll(t, " ", "_"))
	}
	return "internal"
}

type statusResponseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *statusResponseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *statusResponseWriter) Write(b []byte) (int, error) {
	if rw.statusCode == 0 {
		rw.statusCode = http.StatusOK
	}
	return rw.ResponseWriter.Write(b)
}

func (rw *statusResponseWriter) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

func (rw *statusResponseWriter) Flush() {
	if f, ok := rw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
