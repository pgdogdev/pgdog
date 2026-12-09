BEGIN;

SET LOCAL client_min_messages = warning;

SELECT pg_advisory_xact_lock(hashtext('pgdog.resharding'));

CREATE SCHEMA IF NOT EXISTS pgdog;

CREATE TABLE IF NOT EXISTS pgdog.resharding_copy (
    resharding_id UUID NOT NULL,
    source_shard INTEGER NOT NULL,
    source_table_oid OID NOT NULL,
    table_schema TEXT NOT NULL,
    table_name TEXT NOT NULL,
    copy_lsn PG_LSN NOT NULL,
    PRIMARY KEY (resharding_id, source_shard, source_table_oid)
);

COMMIT;
