# EventMesh v1.0.0

First stable educational/local portfolio release of the AI-assisted event-ingestion and delivery engine.

- Java journal and PostgreSQL transactional outbox, tenant-scoped idempotency, worker leases, stale-token fencing.
- Spring Boot HTTP API, signed HTTPS webhook and Kafka targets, audited replay.
- Reproducible Compose stack, Grafana, Prometheus and OTLP collector.
- Automated tests for concurrent ingestion, controlled worker outage, API restart and real Kafka delivery.
- Historical v0.9 benchmark evidence, architecture, security boundaries and reproducible demo instructions.
- Webhook HTTP retries centralized in the persisted worker scheduler.

Start with [README](https://github.com/srikarreddy-dev/eventmesh/blob/v1.0.0/README.md) and [demo](https://github.com/srikarreddy-dev/eventmesh/blob/v1.0.0/docs/demo.md). This source release does not publish container images or compiled binaries. Build locally using the documented instructions.

The release is not production-certified: single-node local infrastructure, at-least-once external effects, no production HA or sustained-load evidence. The benchmark is synthetic HTTP ingestion, not end-to-end delivery capacity.
