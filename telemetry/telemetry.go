package telemetry

import (
	"context"
	"errors"
	"net"
	"net/url"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const instrumentationName = "github.com/go-dto/go-common/telemetry"

type traceExporterFactory func(context.Context, Config) (sdktrace.SpanExporter, error)
type metricExporterFactory func(context.Context, Config) (sdkmetric.Exporter, error)

var (
	activeMu sync.Mutex
	active   *Runtime
)

// Runtime owns the configured providers. A Runtime is safe for concurrent use.
// Exactly one enabled Runtime may be active because OpenTelemetry providers are
// process-global.
type Runtime struct {
	enabled bool

	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	propagator     propagation.TextMapPropagator

	sdkTracer *sdktrace.TracerProvider
	sdkMeter  *sdkmetric.MeterProvider

	previousErrorHandler  otel.ErrorHandler
	installedErrorHandler otel.ErrorHandler
	shutdownOnce          sync.Once
	shutdownErr           error
}

// Init builds bounded OTLP gRPC or HTTP/protobuf exporters and installs process-global trace,
// metric, TraceContext, and sanitized error handlers. It does not wait for the
// collector to become reachable; telemetry is fail-open by design.
func Init(ctx context.Context, cfg Config) (*Runtime, error) {
	return initWithFactories(ctx, cfg, newTraceExporter, newMetricExporter)
}

func initWithFactories(ctx context.Context, cfg Config, traces traceExporterFactory, metrics metricExporterFactory) (*Runtime, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalized()
	if !cfg.Enabled {
		return disabledRuntime(), nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	activeMu.Lock()
	defer activeMu.Unlock()
	if active != nil {
		return nil, ErrAlreadyInitialized
	}

	r := &Runtime{
		enabled:              true,
		tracerProvider:       tracenoop.NewTracerProvider(),
		meterProvider:        metricnoop.NewMeterProvider(),
		propagator:           propagation.TraceContext{},
		previousErrorHandler: otel.GetErrorHandler(),
	}
	r.installedErrorHandler = &sanitizedErrorHandler{callback: cfg.OnError}
	otel.SetErrorHandler(r.installedErrorHandler)

	res := newResource(cfg)
	if cfg.TracesEnabled {
		exporter, err := traces(ctx, cfg)
		if err != nil {
			r.restoreErrorHandler()
			return nil, ErrExporterInit
		}
		processor := sdktrace.NewBatchSpanProcessor(exporter,
			sdktrace.WithMaxQueueSize(cfg.MaxQueueSize),
			sdktrace.WithMaxExportBatchSize(cfg.MaxExportBatchSize),
			sdktrace.WithBatchTimeout(cfg.BatchTimeout),
			sdktrace.WithExportTimeout(cfg.ExportTimeout),
		)
		r.sdkTracer = sdktrace.NewTracerProvider(
			sdktrace.WithResource(res),
			sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.TraceSampleRatio))),
			sdktrace.WithSpanProcessor(processor),
		)
		r.tracerProvider = r.sdkTracer
	}

	if cfg.MetricsEnabled {
		exporter, err := metrics(ctx, cfg)
		if err != nil {
			cleanupFailed := false
			if r.sdkTracer != nil {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), cfg.ExportTimeout)
				cleanupFailed = r.sdkTracer.Shutdown(cleanupCtx) != nil
				cancel()
			}
			if !cleanupFailed {
				r.restoreErrorHandler()
			}
			return nil, ErrExporterInit
		}
		reader := sdkmetric.NewPeriodicReader(exporter,
			sdkmetric.WithInterval(cfg.MetricInterval),
			sdkmetric.WithTimeout(cfg.MetricTimeout),
			sdkmetric.WithMaxExportBatchSize(cfg.MetricMaxBatchSize),
		)
		r.sdkMeter = sdkmetric.NewMeterProvider(
			sdkmetric.WithResource(res),
			sdkmetric.WithReader(reader),
		)
		r.meterProvider = r.sdkMeter
	}

	if r.sdkTracer != nil {
		otel.SetTracerProvider(r.sdkTracer)
	}
	if r.sdkMeter != nil {
		otel.SetMeterProvider(r.sdkMeter)
	}
	otel.SetTextMapPropagator(r.propagator)
	active = r
	return r, nil
}

// Enabled reports whether this Runtime exports telemetry.
func (r *Runtime) Enabled() bool { return r != nil && r.enabled }

// Tracer returns a tracer from this Runtime. Empty names use the go-common
// instrumentation scope.
func (r *Runtime) Tracer(name string, options ...trace.TracerOption) trace.Tracer {
	if name == "" {
		name = instrumentationName
	}
	if r == nil || r.tracerProvider == nil {
		return tracenoop.NewTracerProvider().Tracer(name, options...)
	}
	return r.tracerProvider.Tracer(name, options...)
}

// Meter returns a meter from this Runtime. Empty names use the go-common
// instrumentation scope.
func (r *Runtime) Meter(name string, options ...metric.MeterOption) metric.Meter {
	if name == "" {
		name = instrumentationName
	}
	if r == nil || r.meterProvider == nil {
		return metricnoop.NewMeterProvider().Meter(name, options...)
	}
	return r.meterProvider.Meter(name, options...)
}

// Propagator returns the W3C TraceContext propagator installed by Init. Baggage
// is intentionally not propagated by default because it can carry sensitive
// or high-cardinality values.
func (r *Runtime) Propagator() propagation.TextMapPropagator {
	if r == nil || r.propagator == nil {
		return propagation.TraceContext{}
	}
	return r.propagator
}

// ForceFlush exports buffered trace and metric data using the caller's
// deadline. Returned errors are sanitized.
func (r *Runtime) ForceFlush(ctx context.Context) error {
	if r == nil || !r.enabled {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var failed bool
	if r.sdkTracer != nil && r.sdkTracer.ForceFlush(ctx) != nil {
		failed = true
	}
	if r.sdkMeter != nil && r.sdkMeter.ForceFlush(ctx) != nil {
		failed = true
	}
	if failed {
		return ErrFlush
	}
	return nil
}

// Shutdown flushes and closes providers once. The caller must supply a bounded
// context during process shutdown. Returned errors contain no exporter detail.
func (r *Runtime) Shutdown(ctx context.Context) error {
	if r == nil || !r.enabled {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.shutdownOnce.Do(func() {
		var failed bool
		if r.sdkMeter != nil && r.sdkMeter.Shutdown(ctx) != nil {
			failed = true
		}
		if r.sdkTracer != nil && r.sdkTracer.Shutdown(ctx) != nil {
			failed = true
		}
		if failed {
			r.shutdownErr = ErrShutdown
		}

		activeMu.Lock()
		if active == r {
			active = nil
		}
		activeMu.Unlock()
		// A timed-out shutdown can leave exporter goroutines alive. Keep the
		// sanitized handler installed in that case so late failures never fall
		// back to raw STDERR output containing collector transport details.
		if !failed {
			r.restoreErrorHandler()
		}
	})
	return r.shutdownErr
}

func disabledRuntime() *Runtime {
	return &Runtime{
		tracerProvider: tracenoop.NewTracerProvider(),
		meterProvider:  metricnoop.NewMeterProvider(),
		propagator:     propagation.TraceContext{},
	}
}

func newResource(cfg Config) *resource.Resource {
	attributes := []attribute.KeyValue{semconv.ServiceName(cfg.ServiceName)}
	if cfg.ServiceVersion != "" {
		attributes = append(attributes, semconv.ServiceVersion(cfg.ServiceVersion))
	}
	if cfg.Environment != "" {
		attributes = append(attributes, semconv.DeploymentEnvironmentName(cfg.Environment))
	}
	return resource.NewWithAttributes(semconv.SchemaURL, attributes...)
}

func newTraceExporter(ctx context.Context, cfg Config) (sdktrace.SpanExporter, error) {
	if cfg.Protocol == ProtocolHTTPProtobuf {
		return newHTTPTraceExporter(ctx, cfg)
	}
	options := []otlptracegrpc.Option{
		otlptracegrpc.WithEndpoint(cfg.Endpoint),
		otlptracegrpc.WithHeaders(cfg.Headers),
		otlptracegrpc.WithTimeout(cfg.ExportTimeout),
		otlptracegrpc.WithMaxRequestSize(cfg.MaxRequestBytes),
		otlptracegrpc.WithRetry(otlptracegrpc.RetryConfig{
			Enabled:         true,
			InitialInterval: cfg.RetryInitial,
			MaxInterval:     cfg.RetryMaxInterval,
			MaxElapsedTime:  cfg.RetryMaxElapsedTime,
		}),
	}
	if cfg.Insecure {
		options = append(options, otlptracegrpc.WithInsecure())
	} else {
		options = append(options, otlptracegrpc.WithTLSCredentials(credentials.NewTLS(cfg.TLSConfig.Clone())))
	}
	return otlptracegrpc.New(ctx, options...)
}

func newMetricExporter(ctx context.Context, cfg Config) (sdkmetric.Exporter, error) {
	if cfg.Protocol == ProtocolHTTPProtobuf {
		return newHTTPMetricExporter(ctx, cfg)
	}
	options := []otlpmetricgrpc.Option{
		otlpmetricgrpc.WithEndpoint(cfg.Endpoint),
		otlpmetricgrpc.WithHeaders(cfg.Headers),
		otlpmetricgrpc.WithTimeout(cfg.ExportTimeout),
		otlpmetricgrpc.WithMaxRequestSize(cfg.MaxRequestBytes),
		otlpmetricgrpc.WithRetry(otlpmetricgrpc.RetryConfig{
			Enabled:         true,
			InitialInterval: cfg.RetryInitial,
			MaxInterval:     cfg.RetryMaxInterval,
			MaxElapsedTime:  cfg.RetryMaxElapsedTime,
		}),
	}
	if cfg.Insecure {
		options = append(options, otlpmetricgrpc.WithInsecure())
	} else {
		options = append(options, otlpmetricgrpc.WithTLSCredentials(credentials.NewTLS(cfg.TLSConfig.Clone())))
	}
	return otlpmetricgrpc.New(ctx, options...)
}

func newHTTPTraceExporter(ctx context.Context, cfg Config) (sdktrace.SpanExporter, error) {
	options := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(cfg.Endpoint),
		otlptracehttp.WithHeaders(cfg.Headers),
		otlptracehttp.WithTimeout(cfg.ExportTimeout),
		otlptracehttp.WithMaxRequestSize(cfg.MaxRequestBytes),
		otlptracehttp.WithMaxResponseSize(defaultMaxResponseBytes),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{
			Enabled:         true,
			InitialInterval: cfg.RetryInitial,
			MaxInterval:     cfg.RetryMaxInterval,
			MaxElapsedTime:  cfg.RetryMaxElapsedTime,
		}),
	}
	if cfg.Insecure {
		options = append(options, otlptracehttp.WithInsecure())
	} else {
		options = append(options, otlptracehttp.WithTLSClientConfig(cfg.TLSConfig.Clone()))
	}
	return otlptracehttp.New(ctx, options...)
}

func newHTTPMetricExporter(ctx context.Context, cfg Config) (sdkmetric.Exporter, error) {
	options := []otlpmetrichttp.Option{
		otlpmetrichttp.WithEndpoint(cfg.Endpoint),
		otlpmetrichttp.WithHeaders(cfg.Headers),
		otlpmetrichttp.WithTimeout(cfg.ExportTimeout),
		otlpmetrichttp.WithMaxRequestSize(cfg.MaxRequestBytes),
		otlpmetrichttp.WithMaxResponseSize(defaultMaxResponseBytes),
		otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{
			Enabled:         true,
			InitialInterval: cfg.RetryInitial,
			MaxInterval:     cfg.RetryMaxInterval,
			MaxElapsedTime:  cfg.RetryMaxElapsedTime,
		}),
	}
	if cfg.Insecure {
		options = append(options, otlpmetrichttp.WithInsecure())
	} else {
		options = append(options, otlpmetrichttp.WithTLSClientConfig(cfg.TLSConfig.Clone()))
	}
	return otlpmetrichttp.New(ctx, options...)
}

// classifyError maps exporter failures to a privacy-safe kind. gRPC failures
// carry a status code. OTLP/HTTP failures expose no typed status, so they are
// classified only by context and transport errors; collector HTTP status
// rejections are reported as ErrorKindInternal.
func classifyError(err error) ErrorKind {
	switch {
	case errors.Is(err, context.Canceled):
		return ErrorKindCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorKindTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return ErrorKindTimeout
	}
	var urlErr *url.Error
	var opErr *net.OpError
	if errors.As(err, &urlErr) || errors.As(err, &opErr) {
		return ErrorKindUnavailable
	}
	switch status.Code(err) {
	case codes.Canceled:
		return ErrorKindCanceled
	case codes.DeadlineExceeded:
		return ErrorKindTimeout
	case codes.Unauthenticated:
		return ErrorKindUnauthenticated
	case codes.PermissionDenied:
		return ErrorKindPermissionDenied
	case codes.Unavailable:
		return ErrorKindUnavailable
	case codes.ResourceExhausted:
		return ErrorKindResourceExhausted
	case codes.InvalidArgument, codes.FailedPrecondition, codes.OutOfRange:
		return ErrorKindInvalid
	default:
		return ErrorKindInternal
	}
}

func notifyError(callback func(ErrorEvent), kind ErrorKind) {
	if callback == nil {
		return
	}
	defer func() { _ = recover() }()
	callback(ErrorEvent{Kind: kind})
}

type sanitizedErrorHandler struct {
	callback func(ErrorEvent)
}

func (h *sanitizedErrorHandler) Handle(err error) {
	notifyError(h.callback, classifyError(err))
}

func (r *Runtime) restoreErrorHandler() {
	if r == nil || r.installedErrorHandler == nil {
		return
	}
	if otel.GetErrorHandler() == r.installedErrorHandler {
		otel.SetErrorHandler(r.previousErrorHandler)
	}
}
