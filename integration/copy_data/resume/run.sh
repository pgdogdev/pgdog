#!/bin/bash
set -euo pipefail

source "$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )/../../resharding/shared.sh"

SLOT=copy_data_resume
COPY_ARGS=(--sync-only --skip-schema-sync)

markers() {
    local port
    for port in 15434 15435; do
        pg_sql "${port}" "SELECT source_shard, table_name, copy_lsn FROM pgdog.resharding_copy ORDER BY 1, 2" |
            sed "s/^/${port}|/" || return 1
    done
}

prepared() {
    local port
    for port in 15434 15435; do
        pg_sql "${port}" "SELECT gid FROM pg_prepared_xacts WHERE starts_with(gid, '__pgdog_rsh_')" || return 1
    done
}

copied_rows() {
    pg_sql 15434 "SELECT coalesce(max(tuples_processed), -1) FROM pg_stat_progress_copy
        WHERE relid = 'copy_bulk'::regclass"
}

has_markers() {
    local done
    done=$(markers) && [ -n "${done}" ]
}

copy_reached() {
    local rows
    rows=$(copied_rows) && [ "${rows}" -ge "$1" ] && has_markers
}

run_state() {
    local rows
    rows=$(psql admin -tAc 'SHOW RESHARDING') || return 1
    grep '^source|destination|' <<< "${rows}" | cut -d'|' -f5,6 || true
}

copy_failed() {
    echo "ERROR: $1" >&2
    echo "  resharding (stage|state): ${2:-none}" >&2
    echo "  copy_bulk rows in the running copy on destination 0: $(copied_rows 2>&1)" >&2
}

wait_for_copy() {
    local rows="$1" deadline=$((SECONDS + 120)) state
    until copy_reached "${rows}"; do
        state=$(run_state) || state="SHOW RESHARDING failed"
        if ! kill -0 "${RESHARDING_PID}" 2>/dev/null; then
            copy_failed "data-sync exited before the copy of copy_bulk reached ${rows} rows" "${state}"
            return 1
        fi
        case "${state}" in
        initializing\|running | copy_tables\|running) ;;
        *)
            copy_failed "the run left the copy before the copy of copy_bulk reached ${rows} rows" "${state}"
            return 1
            ;;
        esac
        if [ "${SECONDS}" -ge "${deadline}" ]; then
            copy_failed "the copy of copy_bulk did not reach ${rows} rows within 120s" "${state}"
            return 1
        fi
        sleep 0.1
    done
}

markers_kept() {
    local missing
    missing=$(comm -23 <(sort <<< "$1") <(markers | sort))
    assert_eq "${missing}" "" "markers of done parts after the resume"
}

wait_state() {
    wait_for_value "reshard|$1|${SLOT}" resharding
}

pause() {
    stop_data_sync "$1"
    wait_state paused
    assert_eq "$(resharding_stage)" copy_tables "stage of the paused run"
}

resume() {
    start_data_sync "${COPY_ARGS[@]}" --resume
    wait_state running
    cli_fails_with "${RESHARDING_LOCKED}" data-sync "${COPY_ARGS[@]}" --resume
}

slow_destinations 3000
initialize_resharding
stop_pgbench
create_bulk_table copy_bulk
pgdog_cli schema-sync

cli_fails_with "${NO_RESHARDING}" data-sync "${COPY_ARGS[@]}" --resume
start_data_sync "${COPY_ARGS[@]}" --replication-slot "${SLOT}" --cleanup-on-cancel false
wait_state running
cli_fails_with "${RESHARDING_LOCKED}" data-sync "${COPY_ARGS[@]}" --resume

for event in "KILL 0" "TERM 20000" "KILL 50000"; do
    read -r signal rows <<< "${event}"
    echo "=== copy: SIG${signal} after ${rows} rows of copy_bulk, resume ==="
    wait_for_copy "${rows}"
    echo "stopped at $(copied_rows) rows"
    pause "${signal}"
    DONE=$(markers)
    resume
    markers_kept "${DONE}"
done

echo "=== the run ends ==="
wait "${RESHARDING_PID}"
RESHARDING_PID=""
LEFT_MARKERS=$(markers)
LEFT_PREPARED=$(prepared)
assert_eq "$(resharding)" "" "resharding after the end"
assert_eq "${LEFT_MARKERS}" "" "markers after the end"
assert_eq "${LEFT_PREPARED}" "" "prepared transactions after the end"
cli_fails_with "${NO_RESHARDING}" data-sync "${COPY_ARGS[@]}" --resume
for table in tenants accounts projects tasks task_comments copy_bulk; do
    check_row_count_matches "${table}"
done
check_omni_each_shard settings

echo "copy resume: OK"
