CREATE TABLE eventmesh_webhook_subscriptions (
    id uuid PRIMARY KEY,
    tenant_id varchar(128) NOT NULL,
    endpoint_url text NOT NULL,
    event_type varchar(128) NOT NULL,
    secret_ciphertext bytea NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL,
    CONSTRAINT eventmesh_webhook_subscription_unique
        UNIQUE (tenant_id, endpoint_url, event_type),
    CONSTRAINT eventmesh_webhook_subscription_type
        CHECK (event_type = '*' OR length(trim(event_type)) > 0)
);

CREATE TABLE eventmesh_webhook_deliveries (
    id uuid PRIMARY KEY,
    event_id uuid NOT NULL REFERENCES eventmesh_events(id) ON DELETE CASCADE,
    subscription_id uuid NOT NULL REFERENCES eventmesh_webhook_subscriptions(id),
    status varchar(32) NOT NULL CHECK (status IN ('PENDING','RETRY_SCHEDULED','DELIVERED','DEAD_LETTER')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL,
    lease_token uuid,
    lease_owner varchar(128),
    lease_expires_at timestamptz,
    last_status_code integer,
    last_error varchar(1000),
    created_at timestamptz NOT NULL,
    CONSTRAINT eventmesh_webhook_delivery_unique UNIQUE (event_id, subscription_id)
);

CREATE INDEX eventmesh_webhook_due_idx
    ON eventmesh_webhook_deliveries (next_attempt_at, created_at, id)
    WHERE status IN ('PENDING','RETRY_SCHEDULED');
CREATE INDEX eventmesh_webhook_subscription_recent_idx
    ON eventmesh_webhook_deliveries (subscription_id, created_at DESC, id DESC);
