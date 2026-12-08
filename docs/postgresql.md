# PostgreSQL persistence and transactional outbox

Apply db/migrations/001_events.sql, 002_worker_leases.sql, 003_tenant_recent.sql, 004_webhooks.sql and 005_kafka_replay.sql in order to a dedicated database before constructing PostgresEventStore. Migration 004 creates webhook subscriptions and deliveries; migration 005 creates Kafka targets/deliveries and replay audit records. PostgreSQL publication fans out to matching webhook and Kafka targets in the same transaction. The JDBC driver is a runtime dependency; Java sources use only java.sql. Supply a connection factory returning a fresh, auto-commit connection for each store operation. Configure credentials outside source code; use TLS and least-privilege roles in real deployments.

## Atomic publication

The event table is the transactional outbox. A unique constraint on tenant_id and idempotency_key arbitrates competing publishers. INSERT ON CONFLICT DO NOTHING RETURNING returns the new event; a subsequent SELECT in the same READ COMMITTED transaction returns the canonical existing event after a conflict. Duplicate requests retain the original payload. Reusing a key with a different payload is not currently rejected.

## Business transaction

Use the same database connection for the business mutation and event insertion:

    connection.setAutoCommit(false);
    // Execute business INSERT/UPDATE here, using the same connection.
    PublishResult result = store.publishInTransaction(connection, pendingEvent);
    // Decide how to handle duplicate business requests before committing.
    connection.commit();

The caller must rollback on failure and close its connection. The store does not commit caller-owned transactions. The outbox guarantees atomic database persistence, not atomic external side effects. Business-operation idempotency must be handled independently by the caller.

## Local integration tests

Run against a disposable PostgreSQL database only. Set EVENTMESH_JDBC_URL, EVENTMESH_DB_USER and EVENTMESH_DB_PASSWORD using your local configuration. With the PostgreSQL JDBC jar available:

    make test
    java -cp build/classes:/path/to/postgresql.jar dev.srikar.eventmesh.PostgresEventStoreTest

The test creates schema and test rows in the disposable database. CI uses a fresh PostgreSQL 16 service with test-only credentials.

## Limits

Use PostgresWorker for dispatch; EventMeshEngine rejects PostgreSQL dispatch and PostgresEventStore.save rejects unfenced delivery updates. findDue remains an inspection API, not a claim operation. See [worker coordination](workers.md). A stale state update is rejected only after delivery may have occurred. A crash after an external side effect and before persistence can also cause redelivery. Consumers must be idempotent. No exactly-once guarantee, broker replication or database migration runner is provided. Audited event replay is documented in [Kafka and replay](kafka-replay.md). HTTP webhook delivery is documented in [signed webhooks](webhooks.md).
