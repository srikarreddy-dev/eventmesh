# Distributed worker coordination (v0.3)

Apply 001_events.sql then 002_worker_leases.sql. Stop all v0.2 workers before upgrading; older binaries do not respect leases. Database publication still uses the transactional outbox API.

    var worker = new PostgresWorker(store, "worker-a", Duration.ofSeconds(30),
        5, Duration.ofSeconds(2));
    worker.registerHandler("invoice.created", handler);
    WorkerSummary cycle = worker.dispatchDue(100);

Each worker claims one event per short auto-commit SQL statement. The candidate selection uses FOR UPDATE SKIP LOCKED. The update assigns a fresh random ownership token, an owner label and an expiration timestamp based on PostgreSQL time. The handler runs outside the database transaction. A successful completion must match the current token, owner, attempt counter and an unexpired lease; it atomically stores the result and clears ownership. A lost lease is reported separately and must not be completed again with the same token.

An expired claim can be reclaimed, including after process failure. There is no heartbeat yet: choose a lease longer than the maximum expected handler duration and make handlers idempotent. Slow or crashed workers may execute overlapping external side effects. The fencing mechanism protects the database state, not external services. No exactly-once promise.

Retry delays start at database completion time. The retry budget counts persisted outcomes, not abandoned claims; repeated crashes may cause unbounded reclaims. The worker does not provide a continuous polling service or backpressure yet. Workers sharing a queue must support the same event types and retry policy; an unregistered event type is dead-lettered.

API change from v0.2: EventMeshEngine dispatch and direct save of delivery outcomes are no longer supported for PostgreSQL; use PostgresWorker or claim/complete. Local in-memory and journal mode are unchanged. Never mix pre-lease writers with leased workers.

Tests require a disposable PostgreSQL database. CI runs the existing outbox integration harness followed by the worker harness, with the latter verifying concurrent claims, lease expiration, fencing, retry scheduling and recovery.
