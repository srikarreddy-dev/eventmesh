# Observability and performance validation (v0.7)

## Metrics

The API exposes Prometheus text metrics at GET /actuator/prometheus. The endpoint requires the configured bearer token; do not publish it directly to an untrusted network. A sample scrape configuration is in `observability/prometheus.yml`. Supply the token file to Prometheus at `/etc/prometheus/eventmesh-token` and adjust the target for your network.

Metrics include event publish outcomes, replay outcomes, webhook/Kafka delivery attempts and durations, delivery backlog gauges for event/webhook/Kafka queues, and backlog refresh failures. Labels are deliberately low-cardinality: destination, outcome, HTTP status class and accepted/duplicate result. Tenant IDs, event IDs, idempotency keys, URLs and raw errors are never metric labels.

Backlog gauges refresh every 15 seconds by default; override with EVENTMESH_METRICS_BACKLOG_REFRESH_MS. A failed refresh increments `eventmesh_backlog_refresh_failures_total` and leaves the last successful gauge values intact.

## Tracing

Spring Boot HTTP observations and explicit publish/replay/webhook/Kafka delivery observations are exported through Micrometer Tracing with the OpenTelemetry bridge. Set OTEL_EXPORTER_OTLP_ENDPOINT to your collector's OTLP/HTTP traces endpoint (default `http://localhost:4318/v1/traces`) and OTEL_TRACES_SAMPLING_PROBABILITY (default 0.1). Keep trace attributes low-cardinality and never add payloads, tokens, signing secrets, tenant identifiers or full destination URLs.

## Load testing

Run the k6 script in `loadtest/eventmesh.js` against a disposable environment. See [load-test instructions](../loadtest/README.md). It creates persistent load.test events and checks the idempotent publish path and recent-event listing. Thresholds are starting guardrails, not evidence of achieved throughput. Record environment details and commit SHA for reproducible comparisons.

Metrics endpoints require bearer authentication in the API filter. For production scraping, use a dedicated read-only token, TLS, network restrictions and a secret file. Tracing export may contain operational metadata; apply retention and access controls at the collector.

## Compose deployment (v0.8)

The Docker stack uses the Spring Boot OpenTelemetry starter and `management.opentelemetry.tracing.export.otlp.endpoint`. The collector receives OTLP/HTTP and writes basic trace summaries to its logs; it is not a persistent trace backend. Prometheus scrapes the authenticated API, including global backlog gauges. Headless worker-local metrics are not scraped by this configuration. See [deployment](deployment.md).
