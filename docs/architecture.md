# Architecture and delivery semantics

EventMesh separates durable acceptance from external delivery. The dependency-free Java core supports a local journal or JDBC PostgreSQL storage. The optional Spring Boot API exposes ingestion and destination management.

```mermaid
flowchart TD
    Client --> API[Spring Boot API]
    API --> DB[(PostgreSQL events and delivery rows)]
    DB --> K[Kafka worker]
    DB --> W[Webhook worker]
    DB --> H[Application-defined core handler]
    K --> Broker[Kafka broker]
    W --> Endpoint[HTTPS endpoint]
    API --> Metrics[Prometheus]
    Metrics --> Grafana
    API --> Collector[OTLP collector]
    K --> Collector
    W --> Collector
```

## Invariants

- Publication uses tenant/key uniqueness and checks request content on HTTP duplicates. Event and destination fan-out rows are written in one database transaction.
- Claims use row locks with SKIP LOCKED; a unique lease token fences expired workers from recording outcomes. An expired lease allows another worker to claim work.
- External effects and acknowledgement commits are not atomic. A crash after sending but before recording success can lead to a duplicate. Consumers must deduplicate using stable event or delivery identity, as appropriate.
- Core event status and destination delivery status are distinct. A core PENDING event can have DELIVERED destination rows.
- Replay is an explicit, audited operation; consult [Kafka/replay](kafka-replay.md) for its semantics.
- Local journal recovery replays valid checksummed records; it is single-process only. PostgreSQL worker leases are not a distributed consensus mechanism.

## Failure modes

| Failure | Expected behavior | Evidence or gap |
|---|---|---|
| Concurrent identical requests | One event identity | Compose race test |
| Same key, different content | HTTP 409 | Compose race test |
| Worker stopped | Delivery remains queued | Compose recovery test |
| API restart | Persisted event still readable | Compose recovery test |
| Worker lease expires | Reclaim; stale completion rejected | PostgreSQL tests |
| Transient handler error | Backoff and retry | Core and integration tests |
| External send succeeds, acknowledgement lost | Possible duplicate | Design limitation; not exercised by kill-at-send test |
| Database host or disk loss | Availability/data depend on backups and infrastructure | Not tested |
| Malicious webhook endpoint | Restricted URL/DNS policy; outbound controls still required | Unit tests, not an independent penetration test |

See [security policy](../SECURITY.md), [deployment](deployment.md), and [reliability](reliability.md).
