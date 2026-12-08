CREATE INDEX IF NOT EXISTS eventmesh_tenant_recent_idx
    ON eventmesh_events (tenant_id, created_at DESC, id DESC);
