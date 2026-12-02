package logbridge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-dto/go-common/logger"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func spanContext(t *testing.T) trace.SpanContext {
	t.Helper()
	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatal(err)
	}
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatal(err)
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
}

func TestFieldsAndFromContext(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	defer logger.ReplaceForTest(zap.New(core))()

	ctx := logger.WithFields(context.Background(), zap.String(KeyTraceID, "stale"))
	ctx = trace.ContextWithRemoteSpanContext(ctx, spanContext(t))
	FromContext(ctx).Info("correlated")

	entries := logs.FilterMessage("correlated").All()
	if len(entries) != 1 {
		t.Fatalf("entries = %d", len(entries))
	}
	fields := entries[0].ContextMap()
	if fields[KeyTraceID] != "4bf92f3577b34da6a3ce929d0e0e4736" ||
		fields[KeySpanID] != "00f067aa0ba902b7" ||
		fields[KeyTraceFlags] != "01" || fields[KeyRemote] != true {
		t.Fatalf("unexpected fields: %#v", fields)
	}
}

func TestInvalidOrNilContext(t *testing.T) {
	//lint:ignore SA1012 exercise the documented nil-context fallback
	if fields := Fields(nil); fields != nil {
		t.Fatalf("nil context fields = %#v", fields)
	}
	//lint:ignore SA1012 exercise the documented nil-context fallback
	ctx := WithContext(nil)
	if ctx == nil {
		t.Fatal("WithContext(nil) returned nil")
	}
	if fields := Fields(context.Background()); fields != nil {
		t.Fatalf("background fields = %#v", fields)
	}
}

func TestHTTPMiddleware(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	defer logger.ReplaceForTest(zap.New(core))()

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logger.FromContext(r.Context()).Info("request")
		w.WriteHeader(http.StatusNoContent)
	})
	handler := HTTPMiddleware(next)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(trace.ContextWithRemoteSpanContext(req.Context(), spanContext(t)))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d", response.Code)
	}
	entries := logs.FilterMessage("request").All()
	if len(entries) != 1 || entries[0].ContextMap()[KeySpanID] != "00f067aa0ba902b7" {
		t.Fatalf("middleware did not bridge fields: %#v", entries)
	}
}

func TestHTTPMiddlewareRejectsNilHandler(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	_ = HTTPMiddleware(nil)
}
