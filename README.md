# EventMesh

> This is an AI-assisted portfolio project. Implemented capabilities and planned work are identified separately below.

**A durable event-ingestion and delivery engine with idempotency, retries, and a dead-letter path.**

EventMesh explores the reliability problems behind asynchronous integrations: duplicate requests, transient failures, retry scheduling, event persistence, and replay-safe processing.

> **Status:** Early alpha / single-process reference implementation. The current release provides a dependency-free Java core and an append-only local journal. It is not yet a horizontally scaled broker or a production webhook service.

## Current capabilities

- Tenant-scoped idempotency keys for safe repeated publish requests.
- Append-only event journal with checksums and startup recovery.
- Handler registry by event type.
- Retry scheduling with capped exponential backoff.
- Permanent-failure and exhausted-retry dead-letter state.
- Deterministic tests using an injectable clock and delivery handler.
- No runtime dependencies; Java 17+.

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
- [ ] PostgreSQL event store with transactional outbox
- [ ] Spring Boot REST API and OpenAPI contract
- [ ] Webhook subscriptions, signing, timeout and response policy
- [ ] Worker leases and multi-process concurrency control
- [ ] Kafka adapter and replay tooling
- [ ] Metrics, tracing, and load-test harness

## Important limitations

The journal is designed for a single process and local filesystem. It does not provide distributed locks, multi-node ordering, exactly-once delivery, or protection against two independent processes writing the same journal. External side effects are generally at-least-once; consumers must remain idempotent. Those limitations are explicit design constraints for this first milestone.

## License

MIT. See [LICENSE](LICENSE).
