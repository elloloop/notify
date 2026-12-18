package observability

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

const (
	flushTimeout        = 5 * time.Second
	errorReportInterval = time.Minute
)

// SetupOptions configures OpenTelemetry initialization for the notify server.
type SetupOptions struct {
	Level        slog.Level
	StdoutWriter io.Writer
	LocalLogger  *slog.Logger
}

// Telemetry owns active OpenTelemetry SDK providers and the configured slog.Logger.
type Telemetry struct {
	Config         Config
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Logger         *slog.Logger

	sdkTracer *sdktrace.TracerProvider
	sdkMeter  *sdkmetric.MeterProvider
	sdkLogger *sdklog.LoggerProvider
}

// Setup configures OpenTelemetry traces, metrics, and log export from standard
// OTEL_* environment variables. Invalid settings return an error naming the env
// var; unreachable collectors log at most once per minute without blocking
// startup or failing requests.
func Setup(ctx context.Context, opts SetupOptions) (*Telemetry, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}

	out := opts.StdoutWriter
	if out == nil {
		out = os.Stdout
	}
	localHandler := slog.Handler(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: opts.Level}))
	localLogger := opts.LocalLogger
	if localLogger == nil {
		localLogger = slog.New(localHandler)
	} else {
		localHandler = localLogger.Handler()
	}

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	InstallErrorHandler(localLogger)

	t := &Telemetry{
		Config:         cfg,
		TracerProvider: tracenoop.NewTracerProvider(),
		MeterProvider:  metricnoop.NewMeterProvider(),
		Logger:         localLogger,
	}

	var res *resource.Resource
	if cfg.TracesEnabled() || cfg.MetricsEnabled() || cfg.LogsEnabled() {
		res, err = BuildResource(ctx, cfg.ServiceName)
		if err != nil {
			return nil, fmt.Errorf("observability: build resource: %w", err)
		}
	}

	if cfg.TracesEnabled() {
		tp, err := buildTracerProvider(ctx, cfg, res)
		if err != nil {
			localLogger.Warn("trace_export_failed", "error", err.Error())
		} else {
			t.sdkTracer = tp
			t.TracerProvider = tp
			otel.SetTracerProvider(tp)
		}
	}

	if cfg.MetricsEnabled() {
		mp, err := buildMeterProvider(ctx, cfg, res)
		if err != nil {
			localLogger.Warn("metric_export_failed", "error", err.Error())
		} else {
			t.sdkMeter = mp
			t.MeterProvider = mp
			otel.SetMeterProvider(mp)
		}
	}

	if cfg.LogsEnabled() {
		lp, err := buildLogProvider(ctx, cfg, res)
		if err != nil {
			localLogger.Warn("log_export_failed", "error", err.Error())
		} else {
			t.sdkLogger = lp
			otelHandler := otelslog.NewHandler(InstrumentationScope, otelslog.WithLoggerProvider(lp))
			t.Logger = slog.New(newFanoutHandler(localHandler, otelHandler))
		}
	}

	return t, nil
}

// Shutdown flushes and shuts down active OpenTelemetry providers within the
// bounded shutdown timeout.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if t == nil {
		return nil
	}
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, flushTimeout)
		defer cancel()
	}
	var errs []error
	if t.sdkLogger != nil {
		if err := t.sdkLogger.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("observability: shutdown logs: %w", err))
		}
	}
	if t.sdkTracer != nil {
		if err := t.sdkTracer.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("observability: shutdown traces: %w", err))
		}
	}
	if t.sdkMeter != nil {
		if err := t.sdkMeter.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("observability: shutdown metrics: %w", err))
		}
	}
	return errors.Join(errs...)
}

// BuildResource constructs an OpenTelemetry resource with service.name defaulting
// to serviceName and OTEL_SERVICE_NAME / OTEL_RESOURCE_ATTRIBUTES applied.
func BuildResource(ctx context.Context, serviceName string) (*resource.Resource, error) {
	if serviceName == "" {
		serviceName = DefaultServiceName
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(attribute.String("service.name", serviceName)),
		resource.WithTelemetrySDK(),
		resource.WithFromEnv(),
	)
	if errors.Is(err, resource.ErrPartialResource) {
		otel.Handle(fmt.Errorf("observability: build resource: %w", err))
		return res, nil
	}
	return res, err
}

func buildTracerProvider(ctx context.Context, cfg Config, res *resource.Resource) (*sdktrace.TracerProvider, error) {
	var exp *otlptrace.Exporter
	var err error
	switch cfg.TracesProtocol {
	case ProtocolGRPC:
		exp, err = otlptracegrpc.New(ctx)
	default:
		exp, err = otlptracehttp.New(ctx)
	}
	if err != nil {
		return nil, err
	}
	return sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(cfg.sampler()),
		sdktrace.WithBatcher(exp),
	), nil
}

func buildMeterProvider(ctx context.Context, cfg Config, res *resource.Resource) (*sdkmetric.MeterProvider, error) {
	var exp sdkmetric.Exporter
	var err error
	switch cfg.MetricsProtocol {
	case ProtocolGRPC:
		exp, err = otlpmetricgrpc.New(ctx)
	default:
		exp, err = otlpmetrichttp.New(ctx)
	}
	if err != nil {
		return nil, err
	}
	return sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp)),
	), nil
}

func buildLogProvider(ctx context.Context, cfg Config, res *resource.Resource) (*sdklog.LoggerProvider, error) {
	var exp sdklog.Exporter
	var err error
	switch cfg.LogsProtocol {
	case ProtocolGRPC:
		exp, err = otlploggrpc.New(ctx)
	default:
		exp, err = otlploghttp.New(ctx)
	}
	if err != nil {
		return nil, err
	}
	return sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)),
	), nil
}

// InstallErrorHandler routes OpenTelemetry background export failures to a
// local-only logger, rate-limited to at most once per minute.
func InstallErrorHandler(local *slog.Logger) {
	otel.SetErrorHandler(NewErrorReporter(local, time.Now))
}

// ErrorReporter throttles OTel background export error logs to 1 per minute.
type ErrorReporter struct {
	local *slog.Logger
	now   func() time.Time
	start time.Time
	last  atomic.Int64
}

// NewErrorReporter builds an ErrorReporter writing to local (stdout-only).
func NewErrorReporter(local *slog.Logger, now func() time.Time) *ErrorReporter {
	if local == nil {
		local = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if now == nil {
		now = time.Now
	}
	return &ErrorReporter{local: local, now: now, start: now()}
}

// Handle logs an OTel export error at most once per errorReportInterval.
func (e *ErrorReporter) Handle(err error) {
	if err == nil {
		return
	}
	at := int64(e.now().Sub(e.start)) + 1
	prev := e.last.Load()
	if prev != 0 && time.Duration(at-prev) < errorReportInterval {
		return
	}
	if !e.last.CompareAndSwap(prev, at) {
		return
	}
	e.local.Warn("otel_export_failed", "error", err.Error())
}

type fanoutHandler struct {
	local slog.Handler
	otel  slog.Handler
}

func newFanoutHandler(local, otelHandler slog.Handler) slog.Handler {
	return &fanoutHandler{local: local, otel: otelHandler}
}

func (f *fanoutHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return f.local.Enabled(ctx, level) || f.otel.Enabled(ctx, level)
}

func (f *fanoutHandler) Handle(ctx context.Context, r slog.Record) error {
	var firstErr error
	if f.local.Enabled(ctx, r.Level) {
		if err := f.local.Handle(ctx, r.Clone()); err != nil {
			firstErr = err
		}
	}
	if f.otel.Enabled(ctx, r.Level) {
		if err := f.otel.Handle(ctx, r.Clone()); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (f *fanoutHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &fanoutHandler{
		local: f.local.WithAttrs(attrs),
		otel:  f.otel.WithAttrs(attrs),
	}
}

func (f *fanoutHandler) WithGroup(name string) slog.Handler {
	return &fanoutHandler{
		local: f.local.WithGroup(name),
		otel:  f.otel.WithGroup(name),
	}
}
