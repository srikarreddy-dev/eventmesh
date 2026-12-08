-- Apply after 001_events.sql with all old workers stopped.
BEGIN;
ALTER TABLE eventmesh_events ADD COLUMN IF NOT EXISTS lease_token uuid;
ALTER TABLE eventmesh_events ADD COLUMN IF NOT EXISTS lease_owner text;
ALTER TABLE eventmesh_events ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz;
COMMIT;
