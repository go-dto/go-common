package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testTraceExporter struct {
	mu           sync.Mutex
	exported     int
	shutdowns    atomic.Int64
	shutdownWait bool
}

func (e *testTraceExporter) ExportSpans(_ context.Context, spans []trace.ReadOnlySpan) error {
	e.mu.Lock()
	e.exported += len(spans)
	e.mu.Unlock()
	return nil
}

func (e *testTraceExporter) Shutdown(ctx context.Context) error {
	e.shutdowns.Add(1)
	if e.shutdownWait {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

type testMetricExporter struct {
	exports       atomic.Int64
	shutdowns     atomic.Int64
	forceFlushErr error
	shutdownErr   error
}

func (*testMetricExporter) Temporality(kind metric.InstrumentKind) metricdata.Temporality {
	return metric.DefaultTemporalitySelector(kind)
}
func (*testMetricExporter) Aggregation(kind metric.InstrumentKind) metric.Aggregation {
	return metric.DefaultAggregationSelector(kind)
}
func (e *testMetricExporter) Export(context.Context, *metricdata.ResourceMetrics) error {
	e.exports.Add(1)
	return nil
}
func (e *testMetricExporter) ForceFlush(context.Context) error { return e.forceFlushErr }
func (e *testMetricExporter) Shutdown(context.Context) error {
	e.shutdowns.Add(1)
	return e.shutdownErr
}

func testRuntimeConfig() Config {
	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.ServiceName = "runtime-test"
	cfg.Environment = "test"
	cfg.Endpoint = "127.0.0.1:4317"
	cfg.Insecure = true
	cfg.BatchTimeout = time.Millisecond
	cfg.MetricInterval = time.Hour
	cfg.OnError = func(ErrorEvent) {}
	return cfg
}

func TestInitExportFlushAndShutdown(t *testing.T) {
	traceExporter := &testTraceExporter{}
	metricExporter := &testMetricExporter{}
	runtime, err := initWithFactories(context.Background(), testRuntimeConfig(),
		func(context.Context, Config) (trace.SpanExporter, error) { return traceExporter, nil },
		func(context.Context, Config) (metric.Exporter, error) { return metricExporter, nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	if !runtime.Enabled() {
		t.Fatal("runtime should be enabled")
	}

	_, span := runtime.Tracer("").Start(context.Background(), "test.operation")
	span.End()
	counter, err := runtime.Meter("").Int64Counter("test.counter")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(context.Background(), 1)
	if err := runtime.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}

	traceExporter.mu.Lock()
	exported := traceExporter.exported
	traceExporter.mu.Unlock()
	if exported != 1 || metricExporter.exports.Load() == 0 {
		t.Fatalf("exports: traces=%d metrics=%d", exported, metricExporter.exports.Load())
	}
	if err := runtime.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if traceExporter.shutdowns.Load() != 1 || metricExporter.shutdowns.Load() != 1 {
		t.Fatalf("shutdowns: traces=%d metrics=%d", traceExporter.shutdowns.Load(), metricExporter.shutdowns.Load())
	}
}

func TestDisabledRuntimeIsNoOp(t *testing.T) {
	runtime, err := Init(context.Background(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	if runtime.Enabled() {
		t.Fatal("disabled runtime reported enabled")
	}
	_, span := runtime.Tracer("").Start(context.Background(), "noop")
	span.End()
	if err := runtime.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestFlushAndShutdownErrorsAreSanitized(t *testing.T) {
	original := otel.GetErrorHandler()
	defer otel.SetErrorHandler(original)
	sensitiveDetail := "sensitive transport detail"
	metricExporter := &testMetricExporter{
		forceFlushErr: errors.New(sensitiveDetail),
		shutdownErr:   errors.New(sensitiveDetail),
	}
	runtime, err := initWithFactories(context.Background(), testRuntimeConfig(),
		func(context.Context, Config) (trace.SpanExporter, error) { return &testTraceExporter{}, nil },
		func(context.Context, Config) (metric.Exporter, error) { return metricExporter, nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.ForceFlush(context.Background()); !errors.Is(err, ErrFlush) || strings.Contains(err.Error(), sensitiveDetail) {
		t.Fatalf("flush error was not sanitized: %v", err)
	}
	if err := runtime.Shutdown(context.Background()); !errors.Is(err, ErrShutdown) || strings.Contains(err.Error(), sensitiveDetail) {
		t.Fatalf("shutdown error was not sanitized: %v", err)
	}
}

func TestInitFailuresAreSanitizedAndCleanup(t *testing.T) {
	sensitiveDetail := "sensitive transport detail"
	cfg := testRuntimeConfig()
	_, err := initWithFactories(context.Background(), cfg,
		func(context.Context, Config) (trace.SpanExporter, error) { return nil, errors.New(sensitiveDetail) },
		func(context.Context, Config) (metric.Exporter, error) { return &testMetricExporter{}, nil },
	)
	if !errors.Is(err, ErrExporterInit) || strings.Contains(err.Error(), sensitiveDetail) {
		t.Fatalf("trace init error was not sanitized: %v", err)
	}

	traceExporter := &testTraceExporter{}
	_, err = initWithFactories(context.Background(), cfg,
		func(context.Context, Config) (trace.SpanExporter, error) { return traceExporter, nil },
		func(context.Context, Config) (metric.Exporter, error) { return nil, errors.New(sensitiveDetail) },
	)
	if !errors.Is(err, ErrExporterInit) || strings.Contains(err.Error(), sensitiveDetail) {
		t.Fatalf("metric init error was not sanitized: %v", err)
	}
	if traceExporter.shutdowns.Load() != 1 {
		t.Fatalf("partial trace pipeline was not shut down: %d", traceExporter.shutdowns.Load())
	}
}

func TestSecondActiveRuntimeRejected(t *testing.T) {
	cfg := testRuntimeConfig()
	traceFactory := func(context.Context, Config) (trace.SpanExporter, error) { return &testTraceExporter{}, nil }
	metricFactory := func(context.Context, Config) (metric.Exporter, error) { return &testMetricExporter{}, nil }
	first, err := initWithFactories(context.Background(), cfg, traceFactory, metricFactory)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Shutdown(context.Background())
	if _, err := initWithFactories(context.Background(), cfg, traceFactory, metricFactory); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("error = %v, want ErrAlreadyInitialized", err)
	}
}

func TestShutdownDoesNotOverwriteNewErrorHandler(t *testing.T) {
	original := otel.GetErrorHandler()
	cfg := testRuntimeConfig()
	runtime, err := initWithFactories(context.Background(), cfg,
		func(context.Context, Config) (trace.SpanExporter, error) { return &testTraceExporter{}, nil },
		func(context.Context, Config) (metric.Exporter, error) { return &testMetricExporter{}, nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	replacement := &sanitizedErrorHandler{}
	otel.SetErrorHandler(replacement)
	defer otel.SetErrorHandler(original)

	if err := runtime.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if otel.GetErrorHandler() != replacement {
		t.Fatal("shutdown overwrote a newer global error handler")
	}
}

func TestShutdownCancellation(t *testing.T) {
	original := otel.GetErrorHandler()
	defer otel.SetErrorHandler(original)
	cfg := testRuntimeConfig()
	cfg.MetricsEnabled = false
	traceExporter := &testTraceExporter{shutdownWait: true}
	runtime, err := initWithFactories(context.Background(), cfg,
		func(context.Context, Config) (trace.SpanExporter, error) { return traceExporter, nil },
		func(context.Context, Config) (metric.Exporter, error) { return &testMetricExporter{}, nil },
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runtime.Shutdown(ctx); !errors.Is(err, ErrShutdown) {
		t.Fatalf("shutdown error = %v", err)
	}
}

func TestConcurrentShutdown(t *testing.T) {
	cfg := testRuntimeConfig()
	cfg.MetricsEnabled = false
	traceExporter := &testTraceExporter{}
	runtime, err := initWithFactories(context.Background(), cfg,
		func(context.Context, Config) (trace.SpanExporter, error) { return traceExporter, nil },
		func(context.Context, Config) (metric.Exporter, error) { return &testMetricExporter{}, nil },
	)
	if err != nil {
		t.Fatal(err)
	}

	const callers = 8
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- runtime.Shutdown(context.Background())
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("shutdown error = %v", err)
		}
	}
	if traceExporter.shutdowns.Load() != 1 {
		t.Fatalf("exporter shutdowns = %d, want 1", traceExporter.shutdowns.Load())
	}
}

func TestErrorClassificationAndPanicIsolation(t *testing.T) {
	tests := []struct {
		err  error
		kind ErrorKind
	}{
		{context.Canceled, ErrorKindCanceled},
		{context.DeadlineExceeded, ErrorKindTimeout},
		{status.Error(codes.Unauthenticated, "secret"), ErrorKindUnauthenticated},
		{status.Error(codes.PermissionDenied, "secret"), ErrorKindPermissionDenied},
		{status.Error(codes.Unavailable, "private endpoint"), ErrorKindUnavailable},
		{status.Error(codes.ResourceExhausted, "payload"), ErrorKindResourceExhausted},
		{status.Error(codes.InvalidArgument, "payload"), ErrorKindInvalid},
		{&url.Error{Op: "Post", URL: "https://private.example/v1/traces", Err: errors.New("connection refused")}, ErrorKindUnavailable},
		{&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused")}, ErrorKindUnavailable},
		{&url.Error{Op: "Post", URL: "https://private.example/v1/traces", Err: timeoutError{}}, ErrorKindTimeout},
		{fmt.Errorf("export: %w", &url.Error{Op: "Post", URL: "https://private.example", Err: context.DeadlineExceeded}), ErrorKindTimeout},
		{errors.New("private detail"), ErrorKindInternal},
	}
	for _, test := range tests {
		if got := classifyError(test.err); got != test.kind {
			t.Errorf("classifyError(%T) = %q, want %q", test.err, got, test.kind)
		}
	}

	notifyError(func(ErrorEvent) { panic("callback panic") }, ErrorKindInternal)
	var event ErrorEvent
	notifyError(func(got ErrorEvent) { event = got }, ErrorKindUnavailable)
	if event.Kind != ErrorKindUnavailable {
		t.Fatalf("event = %#v", event)
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }
