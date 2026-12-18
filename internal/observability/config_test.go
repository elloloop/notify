package observability

import (
	"strings"
	"testing"
)

func TestLoadConfig_DefaultsDisabled(t *testing.T) {
	cfg, err := LoadConfigFrom(func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfigFrom: %v", err)
	}
	if cfg.ServiceName != DefaultServiceName {
		t.Fatalf("ServiceName = %q, want %q", cfg.ServiceName, DefaultServiceName)
	}
	if cfg.TracesEnabled() || cfg.MetricsEnabled() || cfg.LogsEnabled() {
		t.Fatalf("expected all export disabled by default, got traces=%v metrics=%v logs=%v",
			cfg.TracesEnabled(), cfg.MetricsEnabled(), cfg.LogsEnabled())
	}
}

func TestLoadConfig_Validation(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{
			name:    "endpoint without scheme",
			env:     map[string]string{EnvEndpoint: "collector.example.com:4318"},
			wantErr: EnvEndpoint,
		},
		{
			name:    "ftp endpoint rejected",
			env:     map[string]string{EnvTracesEndpoint: "ftp://collector.example.com:4318"},
			wantErr: EnvTracesEndpoint,
		},
		{
			name:    "query string rejected",
			env:     map[string]string{EnvMetricsEndpoint: "https://collector.example.com/v1/metrics?a=1"},
			wantErr: EnvMetricsEndpoint,
		},
		{
			name:    "userinfo rejected",
			env:     map[string]string{EnvLogsEndpoint: "https://user:pass@collector.example.com"},
			wantErr: EnvLogsEndpoint,
		},
		{
			name:    "bad protocol",
			env:     map[string]string{EnvProtocol: "thrift"},
			wantErr: EnvProtocol,
		},
		{
			name:    "bad traces protocol",
			env:     map[string]string{EnvTracesProtocol: "http"},
			wantErr: EnvTracesProtocol,
		},
		{
			name:    "bad exporter",
			env:     map[string]string{EnvLogsExporter: "jaeger"},
			wantErr: EnvLogsExporter,
		},
		{
			name:    "bad sampler",
			env:     map[string]string{EnvTracesSampler: "invalid"},
			wantErr: EnvTracesSampler,
		},
		{
			name:    "bad sampler arg",
			env:     map[string]string{EnvTracesSampler: "traceidratio", EnvTracesSamplerArg: "1.5"},
			wantErr: EnvTracesSamplerArg,
		},
		{
			name:    "bad sdk disabled",
			env:     map[string]string{EnvSDKDisabled: "maybe"},
			wantErr: EnvSDKDisabled,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadConfigFrom(func(k string) string { return tc.env[k] })
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadConfig_HTTPSAndSamplingOverrides(t *testing.T) {
	env := map[string]string{
		EnvEndpoint:         "https://telemetry.example.com",
		EnvServiceName:      "notify-staging",
		EnvProtocol:         ProtocolHTTPProtobuf,
		EnvMetricsProtocol:  ProtocolGRPC,
		EnvTracesExporter:   "otlp",
		EnvLogsExporter:     "none",
		EnvTracesSampler:    "parentbased_traceidratio",
		EnvTracesSamplerArg: "0.25",
	}
	cfg, err := LoadConfigFrom(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("LoadConfigFrom: %v", err)
	}
	if !cfg.TracesEnabled() || !cfg.MetricsEnabled() || cfg.LogsEnabled() {
		t.Fatalf("unexpected enabled state: traces=%v metrics=%v logs=%v",
			cfg.TracesEnabled(), cfg.MetricsEnabled(), cfg.LogsEnabled())
	}
	if cfg.ServiceName != "notify-staging" {
		t.Fatalf("ServiceName = %q", cfg.ServiceName)
	}
	if cfg.MetricsProtocol != ProtocolGRPC || cfg.TracesProtocol != ProtocolHTTPProtobuf {
		t.Fatalf("protocols = (%s,%s)", cfg.TracesProtocol, cfg.MetricsProtocol)
	}
	if cfg.TracesSamplerArg != 0.25 {
		t.Fatalf("TracesSamplerArg = %v", cfg.TracesSamplerArg)
	}
}
