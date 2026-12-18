# Upgrade Notes

## v0.2.0

### OpenTelemetry Observability (Opt-In)

`notify` now supports standard OpenTelemetry (`OTEL_*`) configuration for traces,
metrics, and log export, all **disabled by default** when no OTLP endpoint is
configured.

- **Standard `OTEL_*` environment variables:**
  - `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_ENDPOINT` (default empty = off; any configured value must start with `http://` or `https://`).
  - `OTEL_EXPORTER_OTLP_PROTOCOL` / `OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_PROTOCOL` (`http/protobuf` or `grpc`, default `http/protobuf`).
  - `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER`, `OTEL_LOGS_EXPORTER` (`otlp` or `none`).
  - `OTEL_TRACES_SAMPLER` (`parentbased_always_on` default) and `OTEL_TRACES_SAMPLER_ARG` (`1.0` default).
  - `OTEL_SERVICE_NAME` (`notify` default) and `OTEL_SDK_DISABLED` (`false` default).
- **Trace trust boundaries:**
  - `NOTIFY_TRACE_TRUSTED_CALLERS` (comma-separated verified caller IDs/names, default empty)
  - `NOTIFY_TRACE_TRUST_ALL_CALLERS` (`false` default)
  - Callers not trusted for trace joining receive a new root trace linked to their inbound `traceparent` via `trace.Link` and `caller_trace_id`.
- **Logs default to `stdout`:** JSON structured logs now write to `os.Stdout` instead of `os.Stderr`, with canonical `request`, `refusal` (fixed `reason_code`), and `request_error` / `rpc_panic` (`cause`) lines.
- **Prometheus `/metrics` and OTLP metric push:** `/metrics` now serves live Prometheus series replacing the placeholder response (`notify_notify_requests_total`, `notify_send_total`, `notify_send_duration_seconds`, `notify_store_op_total`, `notify_store_op_duration_seconds`, `notify_live_connections`, `notify_stream_events_total`), and pushes the exact same metric names over OTLP when enabled.
