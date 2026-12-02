# telemetry

Package `github.com/go-dto/go-common/telemetry` mengelola lifecycle
OpenTelemetry trace dan metric melalui OTLP gRPC (default) atau OTLP/HTTP
protobuf. Structured log tetap menjadi
tanggung jawab `logger`; gunakan `telemetry/logbridge` untuk menambahkan korelasi
OTel ke log Zap tanpa mengirim log dua kali.

Package ini belum tersedia dalam tag `v0.2.0`. Service production harus menunggu
tag semver berikutnya yang memuat package ini; jangan memakai branch atau
pseudo-version.

## Jaminan desain

- OTLP menggunakan TLS terverifikasi secara default; plaintext hanya opt-in
  untuk local development dan ditolak `ValidateProduction`.
- Trace memakai parent-based ratio sampling, bounded batch queue, bounded
  request size, export timeout, dan retry window.
- Metric memakai periodic reader dengan interval, timeout, dan batch bound.
- Hanya W3C Trace Context yang dipropagasikan. Baggage tidak aktif secara
  default karena dapat membawa data sensitif atau high-cardinality.
- Kegagalan collector bersifat fail-open terhadap business request. Error SDK
  diklasifikasikan tanpa raw error, endpoint, header, atau payload.
- `Init` tidak melakukan readiness ping ke collector. Telemetry bukan dependency
  bisnis dan tidak boleh menjatuhkan `/livez` atau `/readyz`.
- Tidak ada OTLP log exporter. Log JSON tetap dikirim ke stdout/file lalu
  dikumpulkan satu kali oleh log agent/collector.

## Inisialisasi production

```go
telemetryConfig := telemetry.DefaultConfig()
telemetryConfig.Enabled = true
telemetryConfig.ServiceName = logConfig.ServiceName
telemetryConfig.ServiceVersion = logConfig.Version
telemetryConfig.Environment = logConfig.Environment
// "grpc" (default, port 4317) atau "http/protobuf" (port 4318). http/json
// tidak didukung dan ditolak Validate.
telemetryConfig.Protocol = telemetry.Protocol(os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL"))
telemetryConfig.Endpoint = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") // host:port
telemetryConfig.TLSConfig = &tls.Config{
	MinVersion: tls.VersionTLS12,
	ServerName: os.Getenv("OTEL_EXPORTER_OTLP_SERVER_NAME"),
}
if authorization := os.Getenv("OTEL_EXPORTER_OTLP_AUTHORIZATION"); authorization != "" {
	telemetryConfig.Headers = map[string]string{
		"authorization": authorization,
	}
}
telemetryConfig.TraceSampleRatio = 0.1
telemetryConfig.OnError = func(event telemetry.ErrorEvent) {
	logger.L().Warn("telemetry pipeline error",
		zap.String("error_kind", string(event.Kind)))
}

if err := telemetryConfig.ValidateProduction(); err != nil {
	return err
}
otelRuntime, err := telemetry.Init(ctx, telemetryConfig)
if err != nil {
	return err
}
defer func() {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := otelRuntime.Shutdown(shutdownCtx); err != nil {
		logger.L().Warn("telemetry shutdown failed",
			zap.String("error_kind", "shutdown"))
	}
}()
```

Jangan log `telemetryConfig`, endpoint collector, header, certificate, atau raw
error exporter. Callback `OnError` harus cepat, tidak boleh panic, dan hanya
menggunakan `ErrorEvent.Kind`.

## Protokol OTLP

| `Protocol` | Port konvensional | Path | Catatan |
|---|---|---|---|
| `""` / `ProtocolGRPC` | 4317 | - | Default, backward-compatible |
| `ProtocolHTTPProtobuf` | 4318 | `/v1/traces`, `/v1/metrics` | Untuk collector yang hanya membuka OTLP/HTTP |

- `Endpoint` tetap berbentuk `host:port` untuk kedua protokol. Jangan isi
  `http://` atau `https://`; scheme ditentukan oleh `Insecure`/`TLSConfig`.
  Ini berbeda dari nilai URL lengkap yang dipakai env var standar OTel SDK.
- TLS, header, timeout, retry window, dan `MaxRequestBytes` berlaku sama untuk
  kedua protokol. Response body collector OTLP/HTTP dibatasi 1 MiB.
- Klasifikasi `ErrorEvent.Kind` OTLP/HTTP lebih kasar daripada gRPC: timeout,
  cancel, dan kegagalan koneksi/TLS terklasifikasi (`timeout`, `canceled`,
  `unavailable`), tetapi penolakan status HTTP dari collector (misalnya 401,
  429, 503) dilaporkan sebagai `internal` karena exporter tidak mengekspos
  status code secara typed.
- Exporter OTLP/HTTP mengikuti `HTTPS_PROXY`/`NO_PROXY` dari environment.

## Trace dan metric

Gunakan nama span, instrument, dan attribute yang stabil. Jangan memasukkan URL,
patient ID, payload, token, raw query, atau nilai high-cardinality ke nama span
atau attribute.

```go
ctx, span := otelRuntime.Tracer("order-service").Start(ctx, "order.create")
defer span.End()

counter, err := otelRuntime.Meter("order-service").Int64Counter("orders.created")
if err != nil {
	return err
}
counter.Add(ctx, 1)
```

## Korelasi logger

`logger` mempertahankan kontrak lamanya:

- `trace_id`: correlation ID transport dari `X-Request-ID`;
- `span_id`: operation ID internal dari `logger.StartOp`.

`logbridge` menambahkan field berbeda agar tidak terjadi collision:

- `otel_trace_id`;
- `otel_span_id`;
- `otel_trace_flags`;
- `otel_trace_remote`.

```go
logbridge.FromContext(ctx).Info("order created",
	zap.String("operation", "order.create"))
```

Untuk access log HTTP, OTel server middleware harus membuat span lebih dahulu.
Urutan wrapper dari dalam ke luar:

```go
handler := logger.HTTPMiddleware(logger.HTTPMiddlewareOptions{
	Route: func(r *http.Request) string { return r.Pattern },
})(mux)
handler = logbridge.HTTPMiddleware(handler)
handler = otelhttp.NewHandler(handler, "http.server")
```

Alur request menjadi:

```text
otelhttp (buat server span)
  -> logbridge (salin correlation OTel)
  -> logger middleware (request correlation + access log)
  -> auth/rate-limit/business handler
```

`logbridge.HTTPMiddleware` menangkap server span untuk access log. Di dalam child
span, gunakan `logbridge.FromContext(ctx)` agar `otel_span_id` selalu mengikuti
span terbaru.

## Shutdown

Urutan shutdown yang disarankan:

```text
stop menerima request/work
  -> shutdown HTTP dan consumer
  -> flush/close dependency
  -> telemetry.Shutdown dengan deadline
  -> logger.Close
```

Telemetry ditutup sebelum logger agar kegagalan shutdown yang sudah
diklasifikasikan masih dapat dicatat. `Shutdown` idempotent dan aman dipanggil
dari beberapa goroutine, tetapi normalnya hanya satu shutdown coordinator yang
memanggilnya.

## Development lokal

Plaintext hanya untuk collector lokal yang terkontrol:

```go
cfg := telemetry.DefaultConfig()
cfg.Enabled = true
cfg.ServiceName = "local-service"
cfg.Endpoint = "127.0.0.1:4317"
cfg.Insecure = true

// Collector lokal OTLP/HTTP:
// cfg.Protocol = telemetry.ProtocolHTTPProtobuf
// cfg.Endpoint = "127.0.0.1:4318"
```

Konfigurasi tersebut harus gagal pada `ValidateProduction()`.
