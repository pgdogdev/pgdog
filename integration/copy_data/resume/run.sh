#!/bin/bash
set -euo pipefail

source "$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )/../../resharding/shared.sh"

SLOT=copy_data_resume
COPY_ARGS=(--sync-only --skip-schema-sync)

markers() {
    local port
    for port in 15434 15435; do
        pg_sql "${port}" "SELECT source_shard, table_name, copy_lsn FROM pgdog.resharding_copy ORDER BY 1, 2" |
            sed "s/^/${port}|/"
    done
}

prepared() {
    local port
    for port in 15434 15435; do
        pg_sql "${port}" "SELECT gid FROM pg_prepared_xacts WHERE starts_with(gid, '__pgdog_rsh_')"
    done
}

copy_in_progress() {
    bulk_copy_running copy_bulk && [ -n "$(markers)" ]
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

initialize_resharding
stop_pgbench
create_bulk_table copy_bulk
pgdog_cli schema-sync

cli_fails_with "${NO_RESHARDING}" data-sync "${COPY_ARGS[@]}" --resume
start_data_sync "${COPY_ARGS[@]}" --replication-slot "${SLOT}" --cleanup-on-cancel false
wait_state running
cli_fails_with "${RESHARDING_LOCKED}" data-sync "${COPY_ARGS[@]}" --resume

for signal in KILL TERM; do
    echo "=== copy: SIG${signal}, resume ==="
    wait_until 120 copy_in_progress
    pause "${signal}"
    DONE=$(markers)
    resume
    markers_kept "${DONE}"
done

echo "=== the run ends ==="
wait "${RESHARDING_PID}"
RESHARDING_PID=""
assert_eq "$(resharding)" "" "resharding after the end"
assert_eq "$(markers)" "" "markers after the end"
assert_eq "$(prepared)" "" "prepared transactions after the end"
cli_fails_with "${NO_RESHARDING}" data-sync "${COPY_ARGS[@]}" --resume
for table in tenants accounts projects tasks task_comments copy_bulk; do
    check_row_count_matches "${table}"
done
check_omni_each_shard settings

echo "copy resume: OK"
