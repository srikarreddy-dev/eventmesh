# Replay preview

`GET /v1/events/{id}/replay-preview` uses the existing authenticated tenant identity. It reports the source event ID/type and counts of currently enabled webhook subscriptions and Kafka targets matching the event type or wildcard. It returns 404 for nonexistent or other-tenant events. No payload, endpoint, credentials or target list is returned.

The read-only query uses a single PostgreSQL statement snapshot and a five-second JDBC query timeout. It does not publish events, create audit rows, enqueue deliveries or reserve targets. Counts are estimates; configuration can change before a subsequent replay. Normal replay retains its existing idempotency and lease behavior. This is a public preview, not a paid entitlement or production certification.
