#!/bin/bash
set -e
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
PGDOG_BIN_PATH="${PGDOG_BIN:-${SCRIPT_DIR}/../../target/debug/pgdog}"
pushd ${SCRIPT_DIR}

export PGPASSWORD=pgdog PGUSER=pgdog PGHOST=127.0.0.1 PGPORT=5432

SOURCE_SHARDS=(pgdog1_shard_0 pgdog1_shard_1)
DESTINATION_SHARDS=(pgdog2_shard_0 pgdog2_shard_1 pgdog2_shard_2)
CRASH_SHARD=${DESTINATION_SHARDS[0]}
BUILD="query LIKE 'CREATE INDEX CONCURRENTLY%resume_plain_val_idx%'"
DEFINITIONS="SELECT indexname || ' ' || indexdef FROM pg_indexes WHERE schemaname NOT IN ('pg_catalog', 'pgdog') ORDER BY 1"

SYNC_ARGS=(--from-database source --to-database destination --publication pgdog)

schema_sync() {
    "${PGDOG_BIN_PATH}" schema-sync "${SYNC_ARGS[@]}" "$@"
}

query() {
    psql -v ON_ERROR_STOP=1 -tA -c "$2" "$1"
}

fail() {
    echo "ERROR: $1" >&2
    exit 1
}

check() {
    [ "$(query "$1" "$2")" = "t" ] || fail "$1: $3"
}

wait_for() {
    for _ in $(seq 1 120); do
        [ "$(query "$1" "$2")" = "t" ] && return
        sleep 0.5
    done
    fail "$1: $3"
}

bash ${SCRIPT_DIR}/prepare.sh

for db in "${SOURCE_SHARDS[@]}"; do
    psql -v ON_ERROR_STOP=1 -q "${db}" <<EOF
CREATE TABLE core.resume_plain (id BIGINT PRIMARY KEY, val TEXT);
CREATE INDEX resume_plain_val_idx ON core.resume_plain (val);
CREATE TABLE audit.resume_parted (id BIGINT NOT NULL, val TEXT) PARTITION BY RANGE (id);
CREATE TABLE audit.resume_parted_a PARTITION OF audit.resume_parted FOR VALUES FROM (0) TO (100);
CREATE TABLE audit.resume_parted_b PARTITION OF audit.resume_parted FOR VALUES FROM (100) TO (200);
CREATE INDEX resume_parted_val_idx ON audit.resume_parted (val);
EOF
done

schema_sync

trap 'kill $(jobs -p) 2> /dev/null || true; rm -f "${SCRIPT_DIR}/source_indexes.txt"' EXIT
{ echo "BEGIN; LOCK TABLE core.resume_plain IN ROW EXCLUSIVE MODE;"; while sleep 1; do echo; done; } \
    | PGAPPNAME=resume_blocker psql -q "${CRASH_SHARD}" > /dev/null 2>&1 &
wait_for "${CRASH_SHARD}" \
    "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name = 'resume_blocker' AND state = 'idle in transaction')" \
    "the blocker did not start"

"${PGDOG_BIN_PATH}" schema-sync "${SYNC_ARGS[@]}" --data-sync-complete &
PGDOG_PID=$!
wait_for "${CRASH_SHARD}" \
    "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND ${BUILD})" \
    "the index build did not wait on the blocker"
kill -9 "${PGDOG_PID}"
wait "${PGDOG_PID}" || true

"${PGDOG_BIN_PATH}" schema-sync "${SYNC_ARGS[@]}" --data-sync-complete &
RESUME_PID=$!
wait_for "${CRASH_SHARD}" \
    "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'DO %resume_plain_val_idx%')" \
    "the resume did not reach the INVALID index"
query "${CRASH_SHARD}" "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'resume_blocker'" > /dev/null
wait "${RESUME_PID}" || fail "the resume failed"

query "${SOURCE_SHARDS[0]}" "${DEFINITIONS}" > source_indexes.txt
for shard in "${DESTINATION_SHARDS[@]}"; do
    check "${shard}" "SELECT bool_and(indisvalid) FROM pg_index" "INVALID indexes after resume"
    query "${shard}" "${DEFINITIONS}" | diff source_indexes.txt - \
        || fail "${shard}: indexes differ from the source after resume"
done

popd
echo "schema sync resume: OK"
