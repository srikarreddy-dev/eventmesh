CREATE TABLE IF NOT EXISTS eventmesh_events (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL CHECK (length(btrim(tenant_id)) > 0),
    idempotency_key text NOT NULL CHECK (length(btrim(idempotency_key)) > 0),
    event_type text NOT NULL CHECK (length(btrim(event_type)) > 0),
    payload text NOT NULL,
    status text NOT NULL CHECK (status IN ('PENDING', 'RETRY_SCHEDULED', 'DELIVERED', 'DEAD_LETTER')),
    attempts integer NOT NULL CHECK (attempts >= 0),
    created_at timestamptz NOT NULL,
    next_attempt_at timestamptz NOT NULL,
    last_error text,
    UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS eventmesh_due_idx
    ON eventmesh_events (next_attempt_at, created_at, id)
    WHERE status IN ('PENDING', 'RETRY_SCHEDULED');
