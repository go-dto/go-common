// Package telemetry configures a bounded OpenTelemetry trace and metric
// pipeline for services using go-common over OTLP gRPC (default) or OTLP/HTTP
// protobuf, selected with Config.Protocol.
//
// Logging remains the responsibility of package logger. Use
// telemetry/logbridge when Zap logs need correlation with the current OTel
// span. The telemetry pipeline intentionally exports no log records, avoiding
// duplicate delivery when stdout is already collected by an agent.
package telemetry
