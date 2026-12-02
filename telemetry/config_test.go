package telemetry

import (
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"
)

func validConfig() Config {
	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.ServiceName = "test-service"
	cfg.ServiceVersion = "v1.2.3"
	cfg.Environment = "test"
	cfg.Endpoint = "collector.example:4317"
	cfg.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "collector.example"}
	cfg.OnError = func(ErrorEvent) {}
	return cfg
}

func TestConfigValidation(t *testing.T) {
	if err := (Config{}).Validate(); err != nil {
		t.Fatalf("disabled zero config: %v", err)
	}
	if err := validConfig().ValidateProduction(); err != nil {
		t.Fatalf("valid production config: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"service", func(c *Config) { c.ServiceName = "" }},
		{"endpoint-empty", func(c *Config) { c.Endpoint = "" }},
		{"endpoint-url", func(c *Config) { c.Endpoint = "https://collector.example:4317" }},
		{"endpoint-userinfo", func(c *Config) { c.Endpoint = "user@collector.example:4317" }},
		{"endpoint-port", func(c *Config) { c.Endpoint = "collector.example:99999" }},
		{"protocol-json", func(c *Config) { c.Protocol = "http/json" }},
		{"protocol-unknown", func(c *Config) { c.Protocol = "udp" }},
		{"signals", func(c *Config) { c.TracesEnabled, c.MetricsEnabled = false, false }},
		{"sample-negative", func(c *Config) { c.TraceSampleRatio = -1 }},
		{"sample-large", func(c *Config) { c.TraceSampleRatio = 1.1 }},
		{"export-timeout", func(c *Config) { c.ExportTimeout = -time.Second }},
		{"batch-timeout", func(c *Config) { c.BatchTimeout = -time.Second }},
		{"queue", func(c *Config) { c.MaxQueueSize = -1 }},
		{"batch-size", func(c *Config) { c.MaxExportBatchSize = c.MaxQueueSize + 1 }},
		{"request-size", func(c *Config) { c.MaxRequestBytes = -1 }},
		{"metric-interval", func(c *Config) { c.MetricInterval = -time.Second }},
		{"metric-timeout", func(c *Config) { c.MetricTimeout = -time.Second }},
		{"metric-batch", func(c *Config) { c.MetricMaxBatchSize = -1 }},
		{"retry-initial", func(c *Config) { c.RetryInitial = -time.Second }},
		{"retry-order", func(c *Config) { c.RetryMaxInterval = c.RetryInitial / 2 }},
		{"retry-window", func(c *Config) { c.RetryMaxElapsedTime = c.ExportTimeout + time.Second }},
		{"tls-skip-verify", func(c *Config) { c.TLSConfig.InsecureSkipVerify = true }}, //nolint:gosec -- rejection test
		{"tls-old", func(c *Config) { c.TLSConfig.MinVersion = tls.VersionTLS11 }},
		{"header-key", func(c *Config) { c.Headers = map[string]string{"Authorization": "value"} }},
		{"header-binary", func(c *Config) { c.Headers = map[string]string{"token-bin": "value"} }},
		{"header-empty", func(c *Config) { c.Headers = map[string]string{"authorization": ""} }},
		{"header-newline", func(c *Config) { c.Headers = map[string]string{"authorization": "secret\nvalue"} }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := validConfig()
			test.mutate(&cfg)
			err := cfg.Validate()
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("error = %v, want ErrInvalidConfig", err)
			}
			if strings.Contains(err.Error(), cfg.Endpoint) && cfg.Endpoint != "" {
				t.Fatalf("error leaked endpoint: %v", err)
			}
		})
	}
}

func TestValidateProduction(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"environment", func(c *Config) { c.Environment = "" }},
		{"insecure", func(c *Config) { c.Insecure = true }},
		{"error-handler", func(c *Config) { c.OnError = nil }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := validConfig()
			test.mutate(&cfg)
			if err := cfg.ValidateProduction(); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("error = %v, want ErrInvalidConfig", err)
			}
		})
	}

	disabled := Config{Headers: map[string]string{"Bad": "value"}}
	if err := disabled.ValidateProduction(); err != nil {
		t.Fatalf("disabled config should be a no-op: %v", err)
	}
}

func TestNormalizeClonesSensitiveConfig(t *testing.T) {
	cfg := validConfig()
	cfg.Headers = map[string]string{"authorization": "secret"}
	normalized := cfg.normalized()

	cfg.Headers["authorization"] = "changed"
	cfg.TLSConfig.ServerName = "changed.example"
	if normalized.Headers["authorization"] != "secret" {
		t.Fatal("headers were not cloned")
	}
	if normalized.TLSConfig.ServerName != "collector.example" {
		t.Fatal("TLS config was not cloned")
	}
}

func TestMetadataValidation(t *testing.T) {
	for _, key := range []string{"authorization", "x-api-key", "tenant.id", "x_token"} {
		if !validMetadataKey(key) {
			t.Fatalf("expected valid key %q", key)
		}
	}
	for _, key := range []string{"", "Authorization", "bad key", "token-bin"} {
		if validMetadataKey(key) {
			t.Fatalf("expected invalid key %q", key)
		}
	}
}

func TestProtocolNormalization(t *testing.T) {
	tests := []struct {
		in   Protocol
		want Protocol
	}{
		{"", ProtocolGRPC},
		{"grpc", ProtocolGRPC},
		{" GRPC ", ProtocolGRPC},
		{"http/protobuf", ProtocolHTTPProtobuf},
		{"HTTP/Protobuf", ProtocolHTTPProtobuf},
	}
	for _, test := range tests {
		cfg := validConfig()
		cfg.Protocol = test.in
		if err := cfg.ValidateProduction(); err != nil {
			t.Fatalf("protocol %q: %v", test.in, err)
		}
		if got := cfg.normalized().Protocol; got != test.want {
			t.Fatalf("protocol %q normalized to %q, want %q", test.in, got, test.want)
		}
	}
}
