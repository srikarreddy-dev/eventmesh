# Local deployment (v1.0)

Requires Docker Engine/Desktop with Compose v2, Python 3.9+ and enough local resources for seven containers plus the API (recommend 6 GB available RAM). From the repository root:

    python scripts/devstack.py up

On Linux use python3 if python is not installed. This generates a private .env and a token file for Prometheus, builds a non-root Java runtime image, initializes a fresh PostgreSQL volume using migrations in lexical order, and starts the services. The Kafka broker is a single-node KRaft instance with plaintext internal traffic. No cloud services or paid accounts are required.

| Service | Local address |
|---|---|
| API | http://127.0.0.1:8080 |
| Grafana | http://127.0.0.1:3000 |
| Prometheus | http://127.0.0.1:9090 |

Read the generated API token and Grafana admin password from .env locally. The dashboard EventMesh — local overview is provisioned automatically; publish/replay series appear after traffic. Prometheus scrapes the API only. The OTLP collector accepts traces and logs basic summaries, not a persistent trace store. Kafka and PostgreSQL are not published on host ports. The two headless worker processes handle webhook and Kafka delivery; the general-purpose core handler queue still requires an application-defined PostgresWorker handler. A PENDING core event can have DELIVERED Kafka or webhook records independently.

    python scripts/compose_smoke.py

Use only a disposable local stack: the smoke test creates a new topic, Kafka target and event. It checks HTTP authentication, idempotent publication, actual broker consumption, persisted Kafka acknowledgement, Prometheus scraping and Grafana health. It does not send public webhooks, assert trace export, benchmark throughput or validate TLS/HA.

    python scripts/devstack.py status
    docker compose logs --tail=100 kafka-worker
    docker compose logs --tail=100 collector
    python scripts/devstack.py down

Down preserves named volumes and generated credentials. PostgreSQL's init scripts run only for a new database volume. For an existing deployment, explicitly apply new migrations in order after backing up; this is not an automatic upgrade system. Never remove or regenerate credentials for existing volumes casually. For a deliberate disposable reset, docker compose down -v removes all stack data. The generated .env and .eventmesh-local files are ignored by Git and Docker builds. POSIX directory permissions restrict local access; Windows users should keep the repository in their private profile and rely on filesystem ACLs. Do not share the generated files or publish compose config output.

Security boundary: development-only, localhost host ports, a single configured API tenant, single-node Kafka/Postgres, no TLS or broker authentication on the private Compose network, no dedicated read-only scrape credential. Prometheus uses the API token and Grafana uses a generated admin password. Docker administrators can inspect container environment variables. Outbound webhook delivery still requires controlled egress and endpoint ownership review. No public deployment, production SLA or high availability is implied. Image version tags are pinned where practical, not immutable digests.
