# EventMesh HTTP API (v0.7)

Java 17 and Gradle 8.14.3. Apply db/migrations/001_events.sql, 002_worker_leases.sql, 003_tenant_recent.sql, 004_webhooks.sql and 005_kafka_replay.sql in order. The API is a separate Spring Boot 4.2.0 subproject; `make test` still needs only Java.

Configure EVENTMESH_JDBC_URL, EVENTMESH_DB_USER, EVENTMESH_DB_PASSWORD, EVENTMESH_TENANT, EVENTMESH_API_TOKEN and EVENTMESH_WEBHOOK_ENCRYPTION_KEY. The API token must be a 32–256 character URL-safe secret. The webhook encryption key must be base64 encoding of exactly 32 random bytes. Store both outside source control. See [signed webhooks](webhooks.md) for key handling.

    gradle :api:bootRun

Default bind is 127.0.0.1:8080. EVENTMESH_BIND_ADDRESS and EVENTMESH_PORT override it. Do not expose this demonstration directly to the internet.

Publish an event with POST /v1/events and an Idempotency-Key header. New events return 201; identical retries return 200 and the original ID; a key reused with a different type or payload returns 409. Payload is a string, including serialized JSON if desired.

Manage webhooks with POST/GET /v1/webhook-subscriptions, DELETE /v1/webhook-subscriptions/{id}, and GET /v1/webhook-subscriptions/{id}/deliveries. Manage Kafka targets with POST/GET /v1/kafka-targets, DELETE /v1/kafka-targets/{id}, and GET /v1/kafka-targets/{id}/deliveries. Kafka target records can be created without a broker connection; delivery requires a configured Kafka worker. Webhook creation returns a signing secret once. Webhook delivery is handled by a separate worker process; start it with:

    gradle :api:bootRun --args='--spring.main.web-application-type=none --eventmesh.webhook-worker.enabled=true'

Start the Kafka producer worker separately after configuring EVENTMESH_KAFKA_BOOTSTRAP_SERVERS and EVENTMESH_KAFKA_ENABLED=true:

    gradle :api:bootRun --args='--spring.main.web-application-type=none --eventmesh.kafka.enabled=true'

POST /v1/events/{id}/replay (no request body) republishes the original payload as a new event ID, with a required Idempotency-Key and an audit record. Configure EVENTMESH_KAFKA_ENABLED=true and EVENTMESH_KAFKA_BOOTSTRAP_SERVERS before starting the separate Kafka worker. Repeated requests with the same key return the same replay event; reusing that key for a different source returns 409. GET /v1/events/{id} and GET /v1/events list status for the configured tenant. Event status responses omit payloads, keys, lease tokens and raw delivery errors. A single bearer token maps to one configured tenant per process; this is not a user directory or general-purpose multi-tenant authentication system. Health and OpenAPI are public on the configured listener. Prometheus metrics are available at `/actuator/prometheus` and require the same bearer token. Backlog gauges refresh every 15 seconds by default. HTTP request traces can be exported to an OTLP collector; see [observability](observability.md).

Requests require Content-Length and are capped at one million bytes; event payloads at 65,536 Java characters. Chunked uploads are not supported. No TLS termination, rate limiting, API key rotation or external security audit is provided. Run `gradle :api:test :api:bootJar` against a disposable migrated PostgreSQL database. Never use production databases for tests.
