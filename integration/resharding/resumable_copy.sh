#!/bin/bash
set -euo pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
source "${SCRIPT_DIR}/shared.sh"

SLOT=resharding_copy_resume
BULK_ROWS=1000000
CONFIG="${TMPDIR:-/tmp}/pgdog-resumable-copy.toml"
awk '{ print } /^\[general\]$/ { print "resharding_parallel_copies = 4" }' \
    "${SCRIPT_DIR}/pgdog.toml" > "${CONFIG}"
PGDOG_ARGS=(--config "${CONFIG}" --users "${SCRIPT_DIR}/users.toml")

task_status() {
    local row
    row=$(admin_task_row "$1") || return 1
    echo "${row%%|*}" | cut -d: -f1
}

create_bulk_table() {
    local port first
    for port in 15432 15433; do
        first=$(( port == 15432 ? 1 : BULK_ROWS + 1 ))
        pg_sql "${port}" "CREATE TABLE copy_bulk (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, payload TEXT NOT NULL)" > /dev/null
        pg_sql "${port}" "INSERT INTO copy_bulk SELECT g, g, repeat(md5(g::text), 4) FROM generate_series(${first}, ${first} + ${BULK_ROWS} - 1) g" > /dev/null
    done
}

markers() {
    local port
    for port in 15434 15435; do
        pg_sql "${port}" "SELECT source_shard, table_name, copy_lsn FROM pgdog.resharding_copy ORDER BY 1, 2" |
            sed "s/^/${port}|/"
    done
}

marker_count() {
    pg_sql "$1" "SELECT count(*) FROM pgdog.resharding_copy${2:+ WHERE table_name = '$2'}"
}

all_markers() {
    echo $(( $(marker_count 15434) + $(marker_count 15435) ))
}

prepared() {
    local port count total=0
    for port in 15434 15435; do
        count=$(pg_sql "${port}" "SELECT count(*) FROM pg_prepared_xacts WHERE starts_with(gid, '__pgdog_rsh_')") || return 1
        total=$((total + count))
    done
    echo "${total}"
}

bulk_copy_running() {
    local port count total=0
    for port in 15432 15433; do
        count=$(pg_sql "${port}" "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE 'COPY %copy_bulk%'") || return 1
        total=$((total + count))
    done
    if [ "${total}" -gt 0 ]; then echo running; else echo idle; fi
}

wait_until() {
    local seconds="$1"
    shift
    local deadline=$((SECONDS + seconds))
    until "$@"; do
        if [ "${SECONDS}" -ge "${deadline}" ]; then
            echo "$* is not true within ${seconds}s"
            psql admin -c 'SHOW TASKS'
            return 1
        fi
        sleep 0.2
    done
}

copy_in_progress() {
    [ "$(bulk_copy_running)" = running ] && [ "$(all_markers)" -gt 0 ]
}

bulk_part_committed_on() {
    [ "$(marker_count "$1" copy_bulk)" -gt "$2" ]
}

markers_kept() {
    local missing
    missing=$(comm -23 <(sort <<< "$1") <(markers | sort))
    if [ -n "${missing}" ]; then
        echo "markers of done parts changed or disappeared:"
        echo "${missing}"
        return 1
    fi
}

wait_paused() {
    wait_for_value "reshard|paused|${SLOT}" resharding
    test "$(source_slots "${SLOT}")" = 2
}

resume_copy() {
    local task_id
    task_id=$(psql admin -tAc 'COPY_DATA source destination pgdog WITH (resume)' | cut -d'|' -f1) || return 1
    wait_for_value "reshard|running|${SLOT}" resharding >&2 || return 1
    echo "${task_id}"
}

task_ended() {
    case "$(task_status "${TASK_ID}")" in
        failed|cancelled) return 0 ;;
    esac
    return 1
}

stop_task() {
    if ! task_ended; then
        psql admin -c "STOP_TASK ${TASK_ID}" || true
    fi
    wait_until 60 task_ended
    wait_paused
}

initialize_resharding
create_bulk_table

echo "=== SIGKILL during the copy, restart, resume ==="
TASK_ID=$(psql admin -tAc "COPY_DATA source destination pgdog ${SLOT} WITH (cleanup_on_cancel false)" | cut -d'|' -f1)
wait_until 120 copy_in_progress
stop_pgbench
kill_pgdog
start_pgdog
wait_for_pgdog_admin
wait_paused
DONE=$(markers)
echo "${DONE}"
test "$(marker_count 15434 copy_bulk)" -lt 2

TASK_ID=$(resume_copy)
start_pgbench

echo "=== STOP_TASK during the copy, resume ==="
wait_until 120 copy_in_progress
psql admin -c "STOP_TASK ${TASK_ID}"
wait_admin_task_status "${TASK_ID}" cancelled
wait_paused
markers_kept "${DONE}"
DONE=$(markers)

echo "=== destination crash right after a part commits ==="
BULK_BEFORE=$(marker_count 15435 copy_bulk)
TASK_ID=$(resume_copy)
wait_until 300 bulk_part_committed_on 15435 "${BULK_BEFORE}"
COMMITTED=$(marker_count 15435 copy_bulk)
(cd "${SCRIPT_DIR}" && docker compose kill destination_1 && docker compose start destination_1)
until pg_isready -h 127.0.0.1 -p 15435 -U pgdog -d postgres; do
    sleep 1
done
test "$(marker_count 15435 copy_bulk)" -ge "${COMMITTED}"
stop_task
TASK_ID=$(resume_copy)
wait_admin_task_inner_status "${TASK_ID}" replicating

markers_kept "${DONE}"
test "$(prepared)" = 0
test "$(source_slots "${SLOT}")" = 2
prepare_resharding_verification
wait_for_replication_catchup
verify_resharding_data
check_row_count_matches copy_bulk
DONE=$(markers)

echo "=== table added to the publication after the copy ==="
psql admin -c "STOP_TASK ${TASK_ID}"
wait_admin_task_status "${TASK_ID}" cancelled
wait_paused
for port in 15432 15433; do
    pg_sql "${port}" "CREATE TABLE copy_added (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL)" > /dev/null
done
REFUSED_ID=$(psql admin -tAc 'COPY_DATA source destination pgdog WITH (resume)' | cut -d'|' -f1)
wait_for_value failed task_status "${REFUSED_ID}"
ROW=$(admin_task_row "${REFUSED_ID}")
if [[ "${ROW}" != *"the publication changed after the copy"*"copy_added"* ]]; then
    echo "resume must be refused for the added table, got: ${ROW}"
    exit 1
fi
wait_paused
markers_kept "${DONE}"

echo "=== abort ==="
ABORT_TASK_ID=$(psql admin -tAc 'COPY_DATA source destination pgdog WITH (abort)')
wait_admin_task_finished "${ABORT_TASK_ID}"
test -z "$(resharding)"
test "$(source_slots "${SLOT}")" = 0
test "$(all_markers)" = 0
test "$(prepared)" = 0

echo "resumable copy: OK"
