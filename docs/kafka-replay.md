# Kafka delivery and event replay (v0.6)

Apply migrations 001 through 005 in order. Kafka is an optional worker integration; the HTTP API and local journal mode do not require a running broker. The database target/delivery tables exist independently of the broker connection.

## Configure the producer worker

Set EVENTMESH_KAFKA_ENABLED=true and EVENTMESH_KAFKA_BOOTSTRAP_SERVERS to a reachable cluster. The producer uses String serializers, acks=all, idempotence enabled, bounded request/delivery timeouts and a stable event-ID key. For secured clusters configure EVENTMESH_KAFKA_SECURITY_PROTOCOL and, where required, EVENTMESH_KAFKA_SASL_MECHANISM and EVENTMESH_KAFKA_SASL_JAAS_CONFIG. Keep JAAS credentials in a secret manager; never commit them. The current configuration does not provide a dedicated truststore/keystore management interface; configure JVM Kafka SSL properties through the runtime environment where required.

Create a tenant-scoped target with POST /v1/kafka-targets and a topic plus eventType. Use '*' for all event types. Topics must already exist unless the broker permits auto-creation. Target creation does not contact the broker. New event publication and matching per-target delivery rows are inserted in the same PostgreSQL transaction.

Start the separate producer worker with:

    gradle :api:bootRun --args='--spring.main.web-application-type=none --eventmesh.kafka.enabled=true'

The worker uses a database lease per target delivery, a stable Kafka key equal to the EventMesh event ID, and headers for event ID, tenant, event type and delivery ID. Each claim is fenced by a random lease token and owner; a stale worker cannot overwrite a newer delivery state. Producer-level idempotence reduces duplicates within a producer session, but database retries or a crash after broker acknowledgement can still duplicate a message. Consumers must deduplicate by event/delivery identity. The worker retries failures with capped exponential backoff and dead-letters after eight persisted attempts. It does not create topics or manage consumer groups.

## Replay

POST /v1/events/{id}/replay with an Idempotency-Key re-publishes the source payload and event type as a new PENDING event with a new event ID. The replay request, source ID and new event ID are stored in an audit table. The new event is fanned out to currently enabled webhook and Kafka targets in the same transaction. Repeating the same tenant/key/source returns the same replay event; reusing the key for a different source returns 409. The source must belong to the authenticated tenant. Replay does not rewind or mutate the original event and does not reset its prior delivery history.

Replay is a new publication, not an exactly-once redelivery of an old broker record. The new event ID intentionally distinguishes the replay. The audit row links the source and replay event. There is no bulk replay endpoint, arbitrary time-window replay, offset rewind or replay scheduling in this version.

Kafka target CRUD is available even while Kafka delivery is disabled; deliveries remain pending until a worker with EVENTMESH_KAFKA_ENABLED=true is started. Monitor target delivery history with GET /v1/kafka-targets/{id}/deliveries. Disable a target to stop future claims; already in-flight sends may complete.

Integration tests use PostgreSQL and a fake Kafka transport, so CI verifies transactional fan-out, leases, stable keys, headers, retries and replay idempotency without depending on a public Kafka broker. A live cluster smoke test is still required before production use.
