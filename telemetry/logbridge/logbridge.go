package logbridge

import (
	"context"
	"fmt"
	"net/http"

	"github.com/go-dto/go-common/logger"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

const (
	KeyTraceID    = "otel_trace_id"
	KeySpanID     = "otel_span_id"
	KeyTraceFlags = "otel_trace_flags"
	KeyRemote     = "otel_trace_remote"
)

// Fields returns privacy-safe OTel correlation fields for the current span.
// It never returns baggage, resource attributes, or span attributes.
func Fields(ctx context.Context) []zap.Field {
	if ctx == nil {
		return nil
	}
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return nil
	}
	return []zap.Field{
		zap.String(KeyTraceID, spanContext.TraceID().String()),
		zap.String(KeySpanID, spanContext.SpanID().String()),
		zap.String(KeyTraceFlags, fmt.Sprintf("%02x", byte(spanContext.TraceFlags()))),
		zap.Bool(KeyRemote, spanContext.IsRemote()),
	}
}

// WithContext snapshots the current OTel correlation into logger context
// fields. Use FromContext for logs inside nested child spans so the newest span
// ID is resolved at the time of logging.
func WithContext(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	fields := Fields(ctx)
	if len(fields) == 0 {
		return ctx
	}
	return logger.WithFields(ctx, fields...)
}

// FromContext returns the go-common logger enriched with current OTel IDs.
// Existing fields with the bridge keys are replaced, preventing duplicate JSON
// keys and stale child-span correlation.
func FromContext(ctx context.Context) *zap.Logger {
	return logger.FromContext(WithContext(ctx))
}

// HTTPMiddleware snapshots an OTel server span into the request's logger
// context. Place it inside otelhttp middleware and outside logger middleware.
func HTTPMiddleware(next http.Handler) http.Handler {
	if next == nil {
		panic("logbridge: nil HTTP handler")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(WithContext(r.Context())))
	})
}
