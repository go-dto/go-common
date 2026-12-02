package telemetry

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	metriccollector "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type testTraceCollector struct {
	tracecollector.UnimplementedTraceServiceServer
	requests atomic.Int64
}

func (c *testTraceCollector) Export(context.Context, *tracecollector.ExportTraceServiceRequest) (*tracecollector.ExportTraceServiceResponse, error) {
	c.requests.Add(1)
	return &tracecollector.ExportTraceServiceResponse{}, nil
}

type testMetricCollector struct {
	metriccollector.UnimplementedMetricsServiceServer
	requests atomic.Int64
}

func (c *testMetricCollector) Export(context.Context, *metriccollector.ExportMetricsServiceRequest) (*metriccollector.ExportMetricsServiceResponse, error) {
	c.requests.Add(1)
	return &metriccollector.ExportMetricsServiceResponse{}, nil
}

func TestOTLPGRPCVerifiedTLS(t *testing.T) {
	serverCertificate, roots := localServerCertificate(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCertificate},
		MinVersion:   tls.VersionTLS12,
	})))
	traces := &testTraceCollector{}
	metrics := &testMetricCollector{}
	tracecollector.RegisterTraceServiceServer(server, traces)
	metriccollector.RegisterMetricsServiceServer(server, metrics)
	serveDone := make(chan struct{})
	go func() {
		_ = server.Serve(listener)
		close(serveDone)
	}()
	defer func() {
		server.Stop()
		_ = listener.Close()
		<-serveDone
	}()

	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.ServiceName = "otlp-integration-test"
	cfg.Environment = "test"
	cfg.Endpoint = listener.Addr().String()
	cfg.TLSConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
		ServerName: "localhost",
	}
	cfg.ExportTimeout = 3 * time.Second
	cfg.RetryMaxElapsedTime = 3 * time.Second
	cfg.MetricInterval = time.Hour
	cfg.OnError = func(ErrorEvent) {}
	if err := cfg.ValidateProduction(); err != nil {
		t.Fatal(err)
	}

	runtime, err := Init(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := runtime.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()

	_, span := runtime.Tracer("integration").Start(context.Background(), "test.operation")
	span.End()
	counter, err := runtime.Meter("integration").Int64Counter("test.requests")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(context.Background(), 1)

	flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := runtime.ForceFlush(flushCtx); err != nil {
		t.Fatal(err)
	}
	if traces.requests.Load() == 0 || metrics.requests.Load() == 0 {
		t.Fatalf("collector requests: traces=%d metrics=%d", traces.requests.Load(), metrics.requests.Load())
	}
}

func localServerCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certPEM) {
		t.Fatal("failed to build test root pool")
	}
	return certificate, roots
}
