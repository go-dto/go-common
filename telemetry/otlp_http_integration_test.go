package telemetry

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metriccollector "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

type httpCollector struct {
	traces        atomic.Int64
	metrics       atomic.Int64
	authorization atomic.Value
	status        int
}

func (c *httpCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/x-protobuf" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	c.authorization.Store(r.Header.Get("Authorization"))
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	if c.status != 0 {
		http.Error(w, "collector rejected private-detail", c.status)
		return
	}
	var response proto.Message
	switch r.URL.Path {
	case "/v1/traces":
		if err := proto.Unmarshal(body, &tracecollector.ExportTraceServiceRequest{}); err != nil {
			http.Error(w, "bad trace payload", http.StatusBadRequest)
			return
		}
		c.traces.Add(1)
		response = &tracecollector.ExportTraceServiceResponse{}
	case "/v1/metrics":
		if err := proto.Unmarshal(body, &metriccollector.ExportMetricsServiceRequest{}); err != nil {
			http.Error(w, "bad metric payload", http.StatusBadRequest)
			return
		}
		c.metrics.Add(1)
		response = &metriccollector.ExportMetricsServiceResponse{}
	default:
		http.NotFound(w, r)
		return
	}
	out, err := proto.Marshal(response)
	if err != nil {
		http.Error(w, "marshal", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(out)
}

func httpTestConfig(endpoint string) Config {
	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.Protocol = ProtocolHTTPProtobuf
	cfg.ServiceName = "otlp-http-integration-test"
	cfg.Environment = "test"
	cfg.Endpoint = endpoint
	cfg.ExportTimeout = 3 * time.Second
	cfg.RetryMaxElapsedTime = 3 * time.Second
	cfg.MetricInterval = time.Hour
	cfg.OnError = func(ErrorEvent) {}
	return cfg
}

func exportOnce(t *testing.T, runtime *Runtime) error {
	t.Helper()
	_, span := runtime.Tracer("integration").Start(context.Background(), "test.operation")
	span.End()
	counter, err := runtime.Meter("integration").Int64Counter("test.requests")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(context.Background(), 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return runtime.ForceFlush(ctx)
}

func shutdownRuntime(t *testing.T, runtime *Runtime) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = runtime.Shutdown(ctx)
}

func TestOTLPHTTPVerifiedTLS(t *testing.T) {
	serverCertificate, roots := localServerCertificate(t)
	collector := &httpCollector{}
	server := httptest.NewUnstartedServer(collector)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCertificate}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()

	cfg := httpTestConfig(strings.TrimPrefix(server.URL, "https://"))
	cfg.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: "localhost"}
	cfg.Headers = map[string]string{"authorization": "Bearer test-token"}
	if err := cfg.ValidateProduction(); err != nil {
		t.Fatal(err)
	}
	runtime, err := Init(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer shutdownRuntime(t, runtime)

	if err := exportOnce(t, runtime); err != nil {
		t.Fatal(err)
	}
	if collector.traces.Load() == 0 || collector.metrics.Load() == 0 {
		t.Fatalf("collector requests: traces=%d metrics=%d", collector.traces.Load(), collector.metrics.Load())
	}
	if got, _ := collector.authorization.Load().(string); got != "Bearer test-token" {
		t.Fatalf("authorization header not forwarded")
	}
}

func TestOTLPHTTPInsecureLocalDevelopment(t *testing.T) {
	collector := &httpCollector{}
	server := httptest.NewServer(collector)
	defer server.Close()

	cfg := httpTestConfig(strings.TrimPrefix(server.URL, "http://"))
	cfg.Insecure = true
	if err := cfg.ValidateProduction(); err == nil {
		t.Fatal("insecure HTTP must be rejected for production")
	}
	runtime, err := Init(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer shutdownRuntime(t, runtime)

	if err := exportOnce(t, runtime); err != nil {
		t.Fatal(err)
	}
	if collector.traces.Load() == 0 || collector.metrics.Load() == 0 {
		t.Fatalf("collector requests: traces=%d metrics=%d", collector.traces.Load(), collector.metrics.Load())
	}
}

func TestOTLPHTTPFailuresAreSanitized(t *testing.T) {
	tests := []struct {
		name     string
		endpoint func(t *testing.T) string
		want     ErrorKind
	}{
		{
			name: "collector-rejects",
			endpoint: func(t *testing.T) string {
				server := httptest.NewServer(&httpCollector{status: http.StatusUnauthorized})
				t.Cleanup(server.Close)
				return strings.TrimPrefix(server.URL, "http://")
			},
			want: ErrorKindInternal,
		},
		{
			name: "collector-unreachable",
			endpoint: func(t *testing.T) string {
				server := httptest.NewServer(http.NotFoundHandler())
				endpoint := strings.TrimPrefix(server.URL, "http://")
				server.Close()
				return endpoint
			},
			want: ErrorKindUnavailable,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var mu sync.Mutex
			var kinds []ErrorKind
			cfg := httpTestConfig(test.endpoint(t))
			cfg.Insecure = true
			cfg.MetricsEnabled = false
			cfg.RetryInitial = 10 * time.Millisecond
			cfg.RetryMaxInterval = 10 * time.Millisecond
			cfg.RetryMaxElapsedTime = 50 * time.Millisecond
			cfg.OnError = func(event ErrorEvent) {
				mu.Lock()
				kinds = append(kinds, event.Kind)
				mu.Unlock()
			}
			cfg.BatchTimeout = 20 * time.Millisecond
			runtime, err := Init(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer shutdownRuntime(t, runtime)

			// Asynchronous batch exports report through OnError.
			_, span := runtime.Tracer("integration").Start(context.Background(), "test.operation")
			span.End()
			deadline := time.Now().Add(5 * time.Second)
			for {
				mu.Lock()
				got := append([]ErrorKind(nil), kinds...)
				mu.Unlock()
				if len(got) > 0 {
					if got[0] != test.want {
						t.Fatalf("error kinds = %v, want %q", got, test.want)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("no OnError event for failed asynchronous export")
				}
				time.Sleep(10 * time.Millisecond)
			}

			// Synchronous flush failures are returned as a sanitized sentinel.
			err = exportOnce(t, runtime)
			if !errors.Is(err, ErrFlush) || strings.Contains(err.Error(), cfg.Endpoint) || strings.Contains(err.Error(), "private-detail") {
				t.Fatalf("flush error = %v, want sanitized ErrFlush", err)
			}
		})
	}
}
