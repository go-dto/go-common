package telemetry

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	defaultExportTimeout       = 10 * time.Second
	defaultBatchTimeout        = 5 * time.Second
	defaultMaxQueueSize        = 2048
	defaultMaxExportBatchSize  = 512
	defaultMetricInterval      = 60 * time.Second
	defaultMetricTimeout       = 10 * time.Second
	defaultMetricBatchSize     = 512
	defaultMaxRequestBytes     = 4 << 20
	defaultMaxResponseBytes    = 1 << 20
	defaultRetryInitial        = 500 * time.Millisecond
	defaultRetryMaxInterval    = 2 * time.Second
	defaultRetryMaxElapsedTime = 10 * time.Second
)

var (
	// ErrInvalidConfig identifies a telemetry configuration error. Error text
	// never includes endpoints, headers, or credentials.
	ErrInvalidConfig = errors.New("telemetry: invalid configuration")
	// ErrAlreadyInitialized reports a second active global telemetry runtime.
	ErrAlreadyInitialized = errors.New("telemetry: already initialized")
	// ErrExporterInit reports an OTLP exporter initialization failure.
	ErrExporterInit = errors.New("telemetry: exporter initialization failed")
	// ErrFlush reports a failure while flushing buffered telemetry.
	ErrFlush = errors.New("telemetry: flush failed")
	// ErrShutdown reports a failure while shutting down telemetry.
	ErrShutdown = errors.New("telemetry: shutdown failed")
)

// Protocol selects the OTLP transport used to reach the collector.
type Protocol string

const (
	// ProtocolGRPC exports OTLP over gRPC (collector port 4317 by convention).
	// It is the default when Config.Protocol is empty.
	ProtocolGRPC Protocol = "grpc"
	// ProtocolHTTPProtobuf exports OTLP over HTTP with protobuf payloads
	// (collector port 4318 by convention) to the standard /v1/traces and
	// /v1/metrics paths.
	ProtocolHTTPProtobuf Protocol = "http/protobuf"
)

// ErrorKind is a privacy-safe classification of an asynchronous OTel SDK
// error. The original error is deliberately not exposed because it can contain
// a collector endpoint or transport detail.
type ErrorKind string

const (
	ErrorKindCanceled          ErrorKind = "canceled"
	ErrorKindTimeout           ErrorKind = "timeout"
	ErrorKindUnauthenticated   ErrorKind = "unauthenticated"
	ErrorKindPermissionDenied  ErrorKind = "permission_denied"
	ErrorKindUnavailable       ErrorKind = "unavailable"
	ErrorKindResourceExhausted ErrorKind = "resource_exhausted"
	ErrorKindInvalid           ErrorKind = "invalid"
	ErrorKindInternal          ErrorKind = "internal"
)

// ErrorEvent is delivered to Config.OnError. It contains no raw error,
// endpoint, header, telemetry payload, or resource attribute.
type ErrorEvent struct {
	Kind ErrorKind
}

// Config controls the process-wide OTel trace and metric pipeline. Start with
// DefaultConfig so all queues, batches, retry windows, and timeouts are bounded.
type Config struct {
	Enabled        bool
	ServiceName    string
	ServiceVersion string
	Environment    string

	// Protocol selects OTLP over gRPC (default) or HTTP/protobuf. The values
	// match OTEL_EXPORTER_OTLP_PROTOCOL; http/json is not supported.
	Protocol Protocol
	// Endpoint is the collector address in host:port form, without a scheme,
	// path, userinfo, or query, for both protocols. The scheme is derived
	// from Insecure/TLSConfig and the HTTP path uses the OTLP defaults.
	Endpoint string
	// Headers may contain collector authentication material. They are cloned
	// during Init and are never included in returned errors or callbacks.
	Headers map[string]string
	// TLSConfig is cloned during Init. When nil, system roots and TLS 1.2+
	// are used. Insecure is intended only for controlled local development.
	TLSConfig *tls.Config
	Insecure  bool

	TracesEnabled  bool
	MetricsEnabled bool

	// TraceSampleRatio is in (0,1]. Zero selects the safe default of 1.0;
	// disable trace export with TracesEnabled=false instead.
	TraceSampleRatio float64

	ExportTimeout      time.Duration
	BatchTimeout       time.Duration
	MaxQueueSize       int
	MaxExportBatchSize int
	MaxRequestBytes    int

	MetricInterval      time.Duration
	MetricTimeout       time.Duration
	MetricMaxBatchSize  int
	RetryInitial        time.Duration
	RetryMaxInterval    time.Duration
	RetryMaxElapsedTime time.Duration

	// OnError receives sanitized asynchronous SDK failures. It must return
	// quickly and must not panic or emit the original error.
	OnError func(ErrorEvent)
}

// DefaultConfig returns a disabled configuration with production-bounded
// defaults. Set Enabled, ServiceName, Environment, and Endpoint explicitly.
func DefaultConfig() Config {
	return Config{
		TracesEnabled:       true,
		MetricsEnabled:      true,
		TraceSampleRatio:    1,
		ExportTimeout:       defaultExportTimeout,
		BatchTimeout:        defaultBatchTimeout,
		MaxQueueSize:        defaultMaxQueueSize,
		MaxExportBatchSize:  defaultMaxExportBatchSize,
		MaxRequestBytes:     defaultMaxRequestBytes,
		MetricInterval:      defaultMetricInterval,
		MetricTimeout:       defaultMetricTimeout,
		MetricMaxBatchSize:  defaultMetricBatchSize,
		RetryInitial:        defaultRetryInitial,
		RetryMaxInterval:    defaultRetryMaxInterval,
		RetryMaxElapsedTime: defaultRetryMaxElapsedTime,
	}
}

// Validate checks configuration without requiring production-only metadata or
// verified transport. It is used by Init and supports controlled local tests.
func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	c = c.normalized()
	if strings.TrimSpace(c.ServiceName) == "" {
		return configError("ServiceName is required")
	}
	if c.Protocol != ProtocolGRPC && c.Protocol != ProtocolHTTPProtobuf {
		return configError("Protocol must be grpc or http/protobuf")
	}
	if err := validateEndpoint(c.Endpoint); err != nil {
		return err
	}
	if !c.TracesEnabled && !c.MetricsEnabled {
		return configError("at least one signal must be enabled")
	}
	if c.TraceSampleRatio <= 0 || c.TraceSampleRatio > 1 {
		return configError("TraceSampleRatio must be in (0,1]")
	}
	if c.ExportTimeout <= 0 || c.BatchTimeout <= 0 {
		return configError("export and batch timeouts must be positive")
	}
	if c.MaxQueueSize <= 0 || c.MaxExportBatchSize <= 0 || c.MaxExportBatchSize > c.MaxQueueSize {
		return configError("trace batch bounds are invalid")
	}
	if c.MaxRequestBytes <= 0 {
		return configError("MaxRequestBytes must be positive")
	}
	if c.MetricInterval <= 0 || c.MetricTimeout <= 0 || c.MetricMaxBatchSize <= 0 {
		return configError("metric bounds must be positive")
	}
	if c.RetryInitial <= 0 || c.RetryMaxInterval < c.RetryInitial || c.RetryMaxElapsedTime <= 0 {
		return configError("retry bounds are invalid")
	}
	if c.RetryMaxElapsedTime > c.ExportTimeout {
		return configError("retry window must not exceed ExportTimeout")
	}
	if c.TLSConfig != nil {
		if c.TLSConfig.InsecureSkipVerify {
			return configError("TLS certificate verification cannot be disabled")
		}
		if c.TLSConfig.MinVersion != 0 && c.TLSConfig.MinVersion < tls.VersionTLS12 {
			return configError("TLS minimum version must be 1.2 or newer")
		}
	}
	for key, value := range c.Headers {
		if !validMetadataKey(key) || !validMetadataValue(value) {
			return configError("collector header is invalid")
		}
	}
	return nil
}

// ValidateProduction enforces verified TLS, service metadata, and a sanitized
// error callback so exporter outages are observable without raw error leakage.
func (c Config) ValidateProduction() error {
	if err := c.Validate(); err != nil {
		return err
	}
	if !c.Enabled {
		return nil
	}
	if strings.TrimSpace(c.Environment) == "" {
		return configError("Environment is required in production")
	}
	if c.Insecure {
		return configError("insecure OTLP transport is forbidden in production")
	}
	if c.OnError == nil {
		return configError("OnError is required in production")
	}
	return nil
}

func (c Config) normalized() Config {
	d := DefaultConfig()
	c.ServiceName = strings.TrimSpace(c.ServiceName)
	c.ServiceVersion = strings.TrimSpace(c.ServiceVersion)
	c.Environment = strings.TrimSpace(c.Environment)
	c.Endpoint = strings.TrimSpace(c.Endpoint)
	c.Protocol = Protocol(strings.ToLower(strings.TrimSpace(string(c.Protocol))))
	if c.Protocol == "" {
		c.Protocol = ProtocolGRPC
	}
	if c.TraceSampleRatio == 0 {
		c.TraceSampleRatio = d.TraceSampleRatio
	}
	if c.ExportTimeout == 0 {
		c.ExportTimeout = d.ExportTimeout
	}
	if c.BatchTimeout == 0 {
		c.BatchTimeout = d.BatchTimeout
	}
	if c.MaxQueueSize == 0 {
		c.MaxQueueSize = d.MaxQueueSize
	}
	if c.MaxExportBatchSize == 0 {
		c.MaxExportBatchSize = d.MaxExportBatchSize
	}
	if c.MaxRequestBytes == 0 {
		c.MaxRequestBytes = d.MaxRequestBytes
	}
	if c.MetricInterval == 0 {
		c.MetricInterval = d.MetricInterval
	}
	if c.MetricTimeout == 0 {
		c.MetricTimeout = d.MetricTimeout
	}
	if c.MetricMaxBatchSize == 0 {
		c.MetricMaxBatchSize = d.MetricMaxBatchSize
	}
	if c.RetryInitial == 0 {
		c.RetryInitial = d.RetryInitial
	}
	if c.RetryMaxInterval == 0 {
		c.RetryMaxInterval = d.RetryMaxInterval
	}
	if c.RetryMaxElapsedTime == 0 {
		c.RetryMaxElapsedTime = d.RetryMaxElapsedTime
	}
	if c.TLSConfig == nil {
		c.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		c.TLSConfig = c.TLSConfig.Clone()
		if c.TLSConfig.MinVersion == 0 {
			c.TLSConfig.MinVersion = tls.VersionTLS12
		}
	}
	if len(c.Headers) > 0 {
		headers := make(map[string]string, len(c.Headers))
		for key, value := range c.Headers {
			headers[key] = value
		}
		c.Headers = headers
	}
	return c
}

func validateEndpoint(endpoint string) error {
	if endpoint == "" {
		return configError("Endpoint is required")
	}
	if strings.Contains(endpoint, "://") || strings.ContainsAny(endpoint, "/?#@") {
		return configError("Endpoint must use host:port form")
	}
	host, portText, err := net.SplitHostPort(endpoint)
	if err != nil || strings.TrimSpace(host) == "" {
		return configError("Endpoint must use host:port form")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return configError("Endpoint port is invalid")
	}
	return nil
}

func validMetadataKey(key string) bool {
	if key == "" || key != strings.ToLower(key) || strings.HasSuffix(key, "-bin") {
		return false
	}
	for _, r := range key {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func validMetadataValue(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r > 0x7e {
			return false
		}
	}
	return true
}

func configError(message string) error {
	return fmt.Errorf("%w: %s", ErrInvalidConfig, message)
}
