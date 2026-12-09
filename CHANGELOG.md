# Changelog

## 1.0.0
- Stable local portfolio release scope; aligned build and OpenAPI version.
- Documented architecture, failure modes, security boundaries, demo and interview guide.
- Preserved two measured v0.9 CI benchmark runs.
- Disabled HTTP-client automatic retries for webhooks; bound Retry-After parsing using a single clock instant with regression tests.

## 0.9.0
- Concurrent HTTP idempotency, controlled Kafka-worker outage and API restart verification, reproducible benchmark artifacts.
## 0.8.0
- Local Compose stack, real broker smoke tests, Prometheus, Grafana, collector.
## 0.7.0
- Metrics, traces and k6 harness.
## 0.6.0
- Kafka target delivery and audited replay.
## 0.5.0
- Signed webhooks and encrypted secrets.
## 0.4.0
- HTTP ingestion API and OpenAPI.
## 0.3.0
- PostgreSQL worker leases and fencing.
## 0.2.0
- PostgreSQL transactional outbox.
## 0.1.0
- Dependency-free Java engine and journal.
