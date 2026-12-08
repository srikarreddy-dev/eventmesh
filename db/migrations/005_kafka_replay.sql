CREATE TABLE eventmesh_kafka_targets (
    id uuid PRIMARY KEY,
    tenant_id varchar(128) NOT NULL,
    topic varchar(249) NOT NULL,
    event_type varchar(128) NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL,
    CONSTRAINT eventmesh_kafka_target_unique UNIQUE (tenant_id, topic, event_type),
    CONSTRAINT eventmesh_kafka_target_topic CHECK (length(topic) > 0 AND topic NOT IN ('.','..'))
);

CREATE TABLE eventmesh_kafka_deliveries (
    id uuid PRIMARY KEY,
    event_id uuid NOT NULL REFERENCES eventmesh_events(id) ON DELETE CASCADE,
    target_id uuid NOT NULL REFERENCES eventmesh_kafka_targets(id),
    status varchar(32) NOT NULL CHECK (status IN ('PENDING','RETRY_SCHEDULED','DELIVERED','DEAD_LETTER')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL,
    lease_token uuid,
    lease_owner varchar(128),
    lease_expires_at timestamptz,
    last_error varchar(1000),
    created_at timestamptz NOT NULL,
    CONSTRAINT eventmesh_kafka_delivery_unique UNIQUE (event_id, target_id)
);

CREATE INDEX eventmesh_kafka_due_idx
    ON eventmesh_kafka_deliveries (next_attempt_at, created_at, id)
    WHERE status IN ('PENDING','RETRY_SCHEDULED');
CREATE INDEX eventmesh_kafka_target_recent_idx
    ON eventmesh_kafka_deliveries (target_id, created_at DESC, id DESC);

CREATE TABLE eventmesh_replay_requests (
    id uuid PRIMARY KEY,
    tenant_id varchar(128) NOT NULL,
    source_event_id uuid NOT NULL REFERENCES eventmesh_events(id),
    replay_event_id uuid REFERENCES eventmesh_events(id) ON DELETE SET NULL,
    idempotency_key varchar(128) NOT NULL,
    created_at timestamptz NOT NULL,
    completed_at timestamptz,
    CONSTRAINT eventmesh_replay_request_unique UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX eventmesh_replay_source_idx
    ON eventmesh_replay_requests (tenant_id, source_event_id, created_at DESC);
