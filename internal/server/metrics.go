package server

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"

	"github.com/elloloop/notify/internal/observability"
)

// ServerMetrics holds the Prometheus registry served on /metrics and matching
// OpenTelemetry instruments pushed when OTLP metric export is enabled.
// Labels are strictly low-cardinality (never user_id, tenant_id, or free text).
type ServerMetrics struct {
	registry *prometheus.Registry

	notifyRequests  *prometheus.CounterVec
	sendTotal       *prometheus.CounterVec
	sendDuration    *prometheus.HistogramVec
	storeOpsTotal   *prometheus.CounterVec
	storeOpDuration *prometheus.HistogramVec
	liveConnections *prometheus.GaugeVec
	streamEvents    *prometheus.CounterVec

	otelNotifyRequests  metric.Int64Counter
	otelSendTotal       metric.Int64Counter
	otelSendDuration    metric.Float64Histogram
	otelStoreOpsTotal   metric.Int64Counter
	otelStoreOpDuration metric.Float64Histogram
	otelLiveConnections metric.Int64UpDownCounter
	otelStreamEvents    metric.Int64Counter
}

func newServerMetrics(mp metric.MeterProvider) (*ServerMetrics, error) {
	if mp == nil {
		mp = metricnoop.NewMeterProvider()
	}
	reg := prometheus.NewRegistry()

	notifyRequests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_notify_requests_total",
		Help: "Total NotificationInternalService.Notify requests completed, labelled by Connect status code.",
	}, []string{"code"})
	sendTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_send_total",
		Help: "Total channel provider deliveries attempted, labelled by channel, provider, and status.",
	}, []string{"channel", "provider", "status"})
	sendDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "notify_send_duration_seconds",
		Help:    "Channel provider send duration in seconds, labelled by channel and provider.",
		Buckets: prometheus.DefBuckets,
	}, []string{"channel", "provider"})
	storeOpsTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_store_op_total",
		Help: "Total durable store operations executed, labelled by op and code.",
	}, []string{"op", "code"})
	storeOpDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "notify_store_op_duration_seconds",
		Help:    "Durable store operation duration in seconds, labelled by op.",
		Buckets: prometheus.DefBuckets,
	}, []string{"op"})
	liveConnections := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "notify_live_connections",
		Help: "Current number of active live-event streams, labelled by device_type.",
	}, []string{"device_type"})
	streamEvents := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_stream_events_total",
		Help: "Total live events pushed over streams, labelled by kind.",
	}, []string{"kind"})

	for _, c := range []prometheus.Collector{
		notifyRequests, sendTotal, sendDuration,
		storeOpsTotal, storeOpDuration, liveConnections, streamEvents,
	} {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}

	meter := mp.Meter(observability.InstrumentationScope)
	otelNotifyRequests, err := meter.Int64Counter("notify_notify_requests_total")
	if err != nil {
		return nil, err
	}
	otelSendTotal, err := meter.Int64Counter("notify_send_total")
	if err != nil {
		return nil, err
	}
	otelSendDuration, err := meter.Float64Histogram("notify_send_duration_seconds", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	otelStoreOpsTotal, err := meter.Int64Counter("notify_store_op_total")
	if err != nil {
		return nil, err
	}
	otelStoreOpDuration, err := meter.Float64Histogram("notify_store_op_duration_seconds", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	otelLiveConnections, err := meter.Int64UpDownCounter("notify_live_connections")
	if err != nil {
		return nil, err
	}
	otelStreamEvents, err := meter.Int64Counter("notify_stream_events_total")
	if err != nil {
		return nil, err
	}

	return &ServerMetrics{
		registry:            reg,
		notifyRequests:      notifyRequests,
		sendTotal:           sendTotal,
		sendDuration:        sendDuration,
		storeOpsTotal:       storeOpsTotal,
		storeOpDuration:     storeOpDuration,
		liveConnections:     liveConnections,
		streamEvents:        streamEvents,
		otelNotifyRequests:  otelNotifyRequests,
		otelSendTotal:       otelSendTotal,
		otelSendDuration:    otelSendDuration,
		otelStoreOpsTotal:   otelStoreOpsTotal,
		otelStoreOpDuration: otelStoreOpDuration,
		otelLiveConnections: otelLiveConnections,
		otelStreamEvents:    otelStreamEvents,
	}, nil
}

func (m *ServerMetrics) handler() http.Handler {
	if m == nil || m.registry == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			w.WriteHeader(http.StatusOK)
		})
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *ServerMetrics) recordNotifyRequest(ctx context.Context, code string) {
	if m == nil {
		return
	}
	m.notifyRequests.WithLabelValues(code).Inc()
	m.otelNotifyRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("code", code)))
}

func (m *ServerMetrics) recordSend(ctx context.Context, channel, provider, status string, d time.Duration) {
	if m == nil {
		return
	}
	sec := d.Seconds()
	m.sendTotal.WithLabelValues(channel, provider, status).Inc()
	m.sendDuration.WithLabelValues(channel, provider).Observe(sec)
	m.otelSendTotal.Add(ctx, 1, metric.WithAttributes(
		attribute.String("channel", channel),
		attribute.String("provider", provider),
		attribute.String("status", status),
	))
	m.otelSendDuration.Record(ctx, sec, metric.WithAttributes(
		attribute.String("channel", channel),
		attribute.String("provider", provider),
	))
}

func (m *ServerMetrics) recordStoreOp(ctx context.Context, op, code string, d time.Duration) {
	if m == nil {
		return
	}
	sec := d.Seconds()
	m.storeOpsTotal.WithLabelValues(op, code).Inc()
	m.storeOpDuration.WithLabelValues(op).Observe(sec)
	m.otelStoreOpsTotal.Add(ctx, 1, metric.WithAttributes(
		attribute.String("op", op),
		attribute.String("code", code),
	))
	m.otelStoreOpDuration.Record(ctx, sec, metric.WithAttributes(
		attribute.String("op", op),
	))
}

func (m *ServerMetrics) addLiveConnection(ctx context.Context, deviceType string, delta int64) {
	if m == nil {
		return
	}
	m.liveConnections.WithLabelValues(deviceType).Add(float64(delta))
	m.otelLiveConnections.Add(ctx, delta, metric.WithAttributes(attribute.String("device_type", deviceType)))
}

func (m *ServerMetrics) recordStreamEvent(ctx context.Context, kind string) {
	if m == nil {
		return
	}
	m.streamEvents.WithLabelValues(kind).Inc()
	m.otelStreamEvents.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
}
