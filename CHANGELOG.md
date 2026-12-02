# Changelog

All notable changes are documented here. This project follows semantic
versioning; unreleased APIs may still change before their first tagged release.

## Unreleased

## v0.3.0 - 2026-12-02

### Added

- Production-bounded OpenTelemetry trace and metric pipeline over OTLP gRPC
  (default) or OTLP/HTTP protobuf via `Config.Protocol`,
  including verified TLS, sampling, retry, batch limits, W3C Trace Context, and
  graceful shutdown.
- Optional `telemetry/logbridge` correlation for Zap logs without changing the
  existing logger field contract or exporting duplicate log records.

### Changed

- Minimum toolchain raised to Go 1.26.11 (fixes GO-2026-6859 in `net/http`)
  and `klauspost/compress` pinned to a fixed release after reachable
  vulnerability findings in the previous versions.

### Fixed

- `broker/redis` no longer writes duplicate dead-letter entries when a
  reclaimed message is settled concurrently by two deliveries. The DLQ script
  now acknowledges first and copies to the DLQ only if the entry was still
  pending.

## v0.2.0 - 2026-10-10

### Added

- Bounded `cache` contract with memory and Redis implementations.
- Redis Streams broker with consumer groups, stale-message reclaim, atomic DLQ
  settlement, reconnect backoff, and consumer-aware readiness.
- Production implementation guide and reusable AI-agent integration rules.
- Plain and verified-TLS/authenticated Redis integration jobs.
- Security reporting policy.

### Changed

- Redis queue production validation can validate `broker.Options`, including a
  positive handler timeout and safe `ClaimMinIdle` relationship.
- Redis deployment guidance now covers `noeviction`, persistence, HA,
  least-privilege ACLs, capacity/retention, backup/restore, and failover tests.

## v0.1.0 - 2026-10-10

### Added

- Initial public release of production-hardened logger, HTTP client, database,
  and broker foundations.
