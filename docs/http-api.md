# EventMesh HTTP API (v0.4)

Java 17 and Gradle 8.14.3. Apply db/migrations/001_events.sql, 002_worker_leases.sql and 003_tenant_recent.sql in order. The API is a separate Spring Boot 4.2.0 subproject; make test still needs only Java.

Configure EVENTMESH_JDBC_URL, EVENTMESH_DB_USER, EVENTMESH_DB_PASSWORD, EVENTMESH_TENANT and EVENTMESH_API_TOKEN. Generate an independent 32–256 character URL-safe secret; do not commit it.

    gradle :api:bootRun

Default bind is 127.0.0.1:8080. EVENTMESH_BIND_ADDRESS and EVENTMESH_PORT override it. Do not expose this demonstration directly to the internet.

    curl -i http://127.0.0.1:8080/v1/events \
      -H "Authorization: Bearer $EVENTMESH_API_TOKEN" \
      -H 'Idempotency-Key: invoice-100' \
      -H 'Content-Type: application/json' \
      --data '{"eventType":"invoice.created","payload":"INV-100"}'

New events return 201; identical retries return 200 and original ID; conflicting payload or type returns 409. The Java core retains its original duplicate semantics. Payload is a string, including serialized JSON if desired.

GET /v1/events/{id} looks up a tenant-qualified event. GET /v1/events returns up to 100 recent events with optional status and limit query parameters. Neither exposes payload, key, lease tokens or raw errors. No cursor pagination. A single token maps to one configured tenant per process. Health and OpenAPI are public on this listener. Readiness checks database/schema reachability, not worker health.

Requests require Content-Length and are capped at one million bytes; payload at 65,536 Java characters. Chunked uploads are not supported. No TLS termination, rate limiting, key rotation or external security audit. Workers are separate Java consumers; the HTTP service only ingests and inspects events.

Run gradle :api:test :api:bootJar against a disposable migrated PostgreSQL database using database environment variables. Never use production databases for tests.
