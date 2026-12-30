BEGIN;

SET LOCAL client_min_messages = warning;

SELECT pg_advisory_xact_lock(hashtext('pgdog.resharding'));

CREATE SCHEMA IF NOT EXISTS pgdog;

CREATE TABLE IF NOT EXISTS pgdog.resharding (
    id UUID PRIMARY KEY,
    source_db TEXT NOT NULL,
    destination_db TEXT NOT NULL,
    publication TEXT NOT NULL,
    command JSONB NOT NULL,
    slot_name TEXT NOT NULL,
    stage TEXT NOT NULL,
    config JSONB NOT NULL,
    instance_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    task_id BIGINT,
    format_version INTEGER NOT NULL,
    started_at TIMESTAMP NOT NULL,
    resumed_at TIMESTAMP,
    UNIQUE (source_db, destination_db, publication)
);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_attribute
        WHERE attrelid = 'pgdog.resharding'::regclass
          AND attname = 'task_id'
          AND attnotnull
    ) THEN
        ALTER TABLE pgdog.resharding ALTER COLUMN task_id DROP NOT NULL;
    END IF;
END
$$;

COMMIT;
