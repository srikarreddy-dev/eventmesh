# EventMesh

[Product guide and edition roadmap](docs/product-guide.md) — current features, usage, limits and planned commercial tiers.

> This is an AI-assisted portfolio project. Implemented capabilities and planned work are identified separately below.

**A durable event-ingestion and delivery engine with idempotency, retries, and a dead-letter path.**

EventMesh explores the reliability problems behind asynchronous integrations: duplicate requests, transient failures, retry scheduling, event persistence, and replay-safe processing.

> **Status:** v1.0.0 — first stable portfolio release. The Java core supports local journal storage and a PostgreSQL JDBC event outbox. PostgreSQL workers coordinate using database-backed leases. It is not yet a horizontally scaled broker or a production webhook service.

[![CI](https://github.com/srikarreddy-dev/eventmesh/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/srikarreddy-dev/eventmesh/actions/workflows/ci.yml) [![Compose smoke](https://github.com/srikarreddy-dev/eventmesh/actions/workflows/compose.yml/badge.svg?branch=main)](https://github.com/srikarreddy-dev/eventmesh/actions/workflows/compose.yml)

**Start here:** [Architecture](docs/architecture.md) · [Demonstration](docs/demo.md) · [Measured benchmarks](docs/benchmarks.md) · [Security and limitations](SECURITY.md) · [Interview study guide](docs/interview-guide.md) · [Changelog](CHANGELOG.md)

Version 1.0 stabilizes the documented educational/local interfaces; it does not certify the software for production use.

## Current capabilities

- Tenant-scoped idempotency keys for safe repeated publish requests.
- Append-only event journal with checksums and startup recovery.
- Handler registry by event type.
- Retry scheduling with capped exponential backoff.
- Permanent-failure and exhausted-retry dead-letter state.
- Deterministic tests using an injectable clock and delivery handler.
- Java 17+; local mode has no external runtime dependencies. PostgreSQL mode needs a JDBC driver.
- Database-enforced tenant/key uniqueness and atomic publication across connections.
- Caller-owned business transaction support; rollback or commit business writes and the event together.
- Lease-token fencing rejects stale or expired delivery-state updates.
- Concurrent PostgreSQL workers claim due rows using FOR UPDATE SKIP LOCKED.
- Expired leases can be reclaimed after worker failure.
- HTTPS webhook subscriptions with encrypted signing secrets and transactional fan-out.
- Per-destination delivery leases, HMAC-SHA256 signatures, bounded timeouts and response-aware retries.
- Kafka targets with independent delivery tracking and an auditable, idempotent event replay API.
- Prometheus metrics, delivery backlog gauges, OpenTelemetry traces and a repeatable k6 load-test harness.

## Local integration stack

With Docker Compose v2 and Python 3.9+, run `python scripts/devstack.py up`. The local stack includes PostgreSQL, Kafka, the API, separate webhook/Kafka workers, Prometheus, Grafana and an OTLP collector. Credentials are generated locally and published ports bind to loopback. See [deployment guide](docs/deployment.md) for startup, smoke tests and limitations.

## Reliability evidence

The [reliability and benchmark guide](docs/reliability.md) describes concurrent idempotency, controlled worker outage and API restart checks, plus reproducible HTTP benchmark reports uploaded by CI. The tests do not establish exactly-once external delivery or production capacity.

The v0.9 baseline includes two successful 200-request CI workloads: 377–423 HTTP requests/s, p95 31–34 ms, and zero failed correctness checks. See the linked measurements and limitations in [benchmarks](docs/benchmarks.md). These are historical measurements, not a throughput guarantee for v1.0.

## Quick start

```bash
git clone https://github.com/srikarreddy-dev/eventmesh.git
cd eventmesh
make test
```

Run the demonstration CLI:

```bash
make run
```

Publish a demo event:

```bash
java -cp build/classes dev.srikar.eventmesh.EventMeshCli build/events.journal publish tenant-1 request-001 '{"invoiceId":"INV-100"}'
```

The demo handler writes accepted events to stdout. The journal persists event state between runs.

## PostgreSQL mode

See [PostgreSQL setup and outbox transaction guide](docs/postgresql.md). GitHub CI tests the JDBC adapter against PostgreSQL 16. The existing local CLI remains journal-backed; PostgreSQL integration is available through the Java API. Apply all five migrations and use PostgresWorker for database-backed dispatch. See [worker coordination](docs/workers.md), [Kafka/replay](docs/kafka-replay.md) and [observability](docs/observability.md).

## HTTP API

An optional Spring Boot service provides authenticated event publication, idempotency conflict detection, tenant-scoped status lookup, bounded recent-event lists, health endpoints and an OpenAPI contract. See [HTTP setup](docs/http-api.md). The Java core and local CLI remain dependency-free. Apply all five SQL migrations. HTTP ingestion does not start event, webhook or Kafka delivery workers automatically. See [signed webhook setup](docs/webhooks.md) and [observability](docs/observability.md).

## Core lifecycle

```text
Publish request
     |
     v
Tenant + idempotency lookup
     | duplicate? ---- yes ---> return original event
     |
     no
     v
Append PENDING event to journal
     |
     v
Find due events
     |
     v
Invoke event-type handler
     |
     +---- success ----------------> DELIVERED
     |
     +---- retryable + attempts left -> RETRY_SCHEDULED
     |
     +---- permanent/exhausted ------> DEAD_LETTER
```

## Design decisions

- **Idempotency scope:** `(tenantId, idempotencyKey)` so two tenants can safely use the same request key.
- **Persistence:** every state transition appends a complete snapshot. Recovery replays valid checksummed records and stops at a damaged tail.
- **Retry policy:** exponential backoff begins at the configured base duration and doubles after each retryable failure.
- **Testability:** `Clock`, `EventStore`, and `DeliveryHandler` are injected so behavior is deterministic and transport-independent.

## Roadmap

- [x] Tenant-scoped idempotent publish
- [x] Append-only journal and recovery
- [x] Handler-based delivery engine
- [x] Retry scheduling and dead-letter state
- [x] Deterministic test harness and CI
- [x] PostgreSQL event store with transactional outbox
- [x] Spring Boot REST API and OpenAPI contract
- [x] Webhook subscriptions, signing, timeout and response policy
- [x] Worker leases and multi-process concurrency control
- [x] Kafka adapter and replay tooling
- [x] Metrics, tracing, and load-test harness
- [x] Reproducible local Docker Compose deployment
- [x] End-to-end reliability checks and automated HTTP benchmark report
- [x] v1.0 portfolio release scope (see release and CI status)

## Important limitations

The journal is designed for a single process and local filesystem. It does not provide distributed locks, multi-node ordering, exactly-once delivery, or protection against two independent processes writing the same journal. External side effects are generally at-least-once; consumers must remain idempotent. Those limitations are explicit design constraints for this first milestone.

## License

MIT. See [LICENSE](LICENSE).
