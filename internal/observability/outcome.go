package observability

import (
	"context"
	"slices"
	"strings"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

type outcomeCtxKey struct{}

// RequestOutcome stores per-request RPC outcome details shared between HTTP
// telemetry middleware, Connect interceptors, and auth layers.
type RequestOutcome struct {
	mu                sync.Mutex
	Procedure         string
	ResultCode        string
	RefusalCode       string
	RefusalLogged     bool
	FaultLogged       bool
	FaultCause        string
	CallingService    string
	VerifiedCallerIDs []string
}

// RequestOutcomeSnapshot is a point-in-time copy of RequestOutcome.
type RequestOutcomeSnapshot struct {
	Procedure         string
	ResultCode        string
	RefusalCode       string
	RefusalLogged     bool
	FaultLogged       bool
	FaultCause        string
	CallingService    string
	VerifiedCallerIDs []string
}

// WithRequestOutcome attaches outcome to ctx.
func WithRequestOutcome(ctx context.Context, outcome *RequestOutcome) context.Context {
	if outcome == nil {
		return ctx
	}
	return context.WithValue(ctx, outcomeCtxKey{}, outcome)
}

// OutcomeFromContext retrieves the active RequestOutcome from ctx, or nil.
func OutcomeFromContext(ctx context.Context) *RequestOutcome {
	if ctx == nil {
		return nil
	}
	o, _ := ctx.Value(outcomeCtxKey{}).(*RequestOutcome)
	return o
}

// Snapshot returns a thread-safe immutable copy of RequestOutcome.
func (o *RequestOutcome) Snapshot() RequestOutcomeSnapshot {
	if o == nil {
		return RequestOutcomeSnapshot{}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return RequestOutcomeSnapshot{
		Procedure:         o.Procedure,
		ResultCode:        o.ResultCode,
		RefusalCode:       o.RefusalCode,
		RefusalLogged:     o.RefusalLogged,
		FaultLogged:       o.FaultLogged,
		FaultCause:        o.FaultCause,
		CallingService:    o.CallingService,
		VerifiedCallerIDs: slices.Clone(o.VerifiedCallerIDs),
	}
}

// SetProcedure records the RPC procedure name on the outcome and active span.
func SetProcedure(ctx context.Context, proc string) {
	proc = SanitizeLogValue(proc)
	if proc == "" {
		return
	}
	if o := OutcomeFromContext(ctx); o != nil {
		o.mu.Lock()
		o.Procedure = proc
		o.mu.Unlock()
	}
	if sp := trace.SpanFromContext(ctx); sp.IsRecording() {
		sp.SetName(proc)
		sp.SetAttributes(attribute.String("rpc.method", proc))
	}
}

// SetResult records a non-error RPC result code.
func SetResult(ctx context.Context, resultCode string) {
	if o := OutcomeFromContext(ctx); o != nil && resultCode != "" {
		o.mu.Lock()
		o.ResultCode = SanitizeLogValue(resultCode)
		o.mu.Unlock()
	}
}

// SetRefusal records a fixed refusal reason code and result code.
func SetRefusal(ctx context.Context, resultCode, reasonCode string) {
	resultCode = SanitizeLogValue(resultCode)
	reasonCode = SanitizeLogValue(reasonCode)
	if o := OutcomeFromContext(ctx); o != nil {
		o.mu.Lock()
		if resultCode != "" {
			o.ResultCode = resultCode
		}
		if o.RefusalCode == "" && reasonCode != "" {
			o.RefusalCode = reasonCode
		}
		o.mu.Unlock()
	}
	if reasonCode != "" {
		if sp := trace.SpanFromContext(ctx); sp.IsRecording() {
			sp.SetAttributes(attribute.String("refusal.reason_code", reasonCode))
		}
	}
}

// SetFault records a service-side internal error cause on the request and span.
func SetFault(ctx context.Context, resultCode string, err error) {
	setFault(ctx, resultCode, err, false)
}

// MarkFaultLogged records a service fault after an explicit error line was emitted.
func MarkFaultLogged(ctx context.Context, resultCode string, err error) {
	setFault(ctx, resultCode, err, true)
}

func setFault(ctx context.Context, resultCode string, err error, logged bool) {
	resultCode = SanitizeLogValue(resultCode)
	cause := "internal error"
	if err != nil {
		if s := SanitizeLogValue(err.Error()); s != "" {
			cause = s
		}
	}
	if o := OutcomeFromContext(ctx); o != nil {
		o.mu.Lock()
		if resultCode != "" {
			o.ResultCode = resultCode
		}
		o.FaultCause = cause
		if logged {
			o.FaultLogged = true
		}
		o.mu.Unlock()
	}
	if sp := trace.SpanFromContext(ctx); sp.IsRecording() {
		if err != nil {
			sp.RecordError(err)
		}
		sp.SetStatus(codes.Error, cause)
	}
}

// SetVerifiedCaller records the verified calling service name and non-secret IDs.
func SetVerifiedCaller(ctx context.Context, callingService string, ids ...string) {
	o := OutcomeFromContext(ctx)
	if o == nil {
		return
	}
	callingService = SanitizeLogValue(callingService)
	o.mu.Lock()
	defer o.mu.Unlock()
	if callingService != "" && o.CallingService == "" {
		o.CallingService = callingService
	}
	for _, id := range ids {
		id = SanitizeLogValue(id)
		if id == "" || slices.Contains(o.VerifiedCallerIDs, id) {
			continue
		}
		o.VerifiedCallerIDs = append(o.VerifiedCallerIDs, id)
	}
}

// StartClient starts a SpanKindClient child span using tp and returns a completion helper.
func StartClient(ctx context.Context, tp trace.TracerProvider, name string, attrs ...attribute.KeyValue) (context.Context, func(error)) {
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	ctx, span := tp.Tracer(InstrumentationScope).Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attrs...),
	)
	return ctx, func(err error) {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, SanitizeLogValue(err.Error()))
		}
		span.End()
	}
}

// TraceIDFromContext returns the active trace ID hex string, or "" when unset.
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	sc := trace.SpanFromContext(ctx).SpanContext()
	if !sc.IsValid() || !sc.HasTraceID() {
		return ""
	}
	return sc.TraceID().String()
}

// SanitizeLogValue replaces control characters/newlines and caps length at 256 bytes.
func SanitizeLogValue(s string) string {
	const maxLen = 256
	if len(s) > maxLen {
		s = s[:maxLen]
	}
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return '_'
		}
		return r
	}, s)
	s = strings.ReplaceAll(s, "\r", "_")
	return strings.ReplaceAll(s, "\n", "_")
}
