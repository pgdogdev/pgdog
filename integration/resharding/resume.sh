#!/bin/bash
set -euo pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
source "${SCRIPT_DIR}/shared.sh"

SLOT=resharding_resume
RESUME='COPY_DATA source destination pgdog WITH (resume)'
LOAD_SECONDS=3

hold_destination() {
    PGAPPNAME=hold_destination pg_sql 15434 "$1; SELECT pg_sleep(120)" > /dev/null 2>&1 &
    wait_for_value 1 pg_sql 15434 "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'hold_destination' AND wait_event = 'PgSleep'"
}

release_destination() {
    pg_sql 15434 "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'hold_destination'" > /dev/null
}

blocked_creates() {
    pg_sql 15434 "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'CREATE TABLE%'"
}

pause() {
    if [ "$1" = sigkill ]; then
        stop_pgbench
        kill_pgdog
        release_destination
        start_pgdog
        wait_for_pgdog_admin
        start_pgbench
    else
        psql admin -c "STOP_TASK ${TASK_ID}" > /dev/null
        release_destination
    fi
    wait_for_value "reshard|paused|${SLOT}" resharding
}

resume() {
    TASK_ID=$(psql admin -tAc "${RESUME}" | cut -d'|' -f1)
    wait_for_value "reshard|running|${SLOT}" resharding
    admin_fails_with "${RESUME}" "${RESHARDING_LOCKED}"
}

stage_is() {
    [ "$(resharding_stage)" = "$1" ]
}

pause_at() {
    echo "=== $2 at stage $1 ==="
    assert_eq "$(resharding_stage)" "$1" "stage before $2"
    pause "$2"
    assert_eq "$(resharding_stage)" "$1" "stage after $2"
}

slow_destinations 3000
initialize_resharding
create_bulk_table copy_bulk 100000

admin_fails_with "${RESUME}" "${NO_RESHARDING}"
hold_destination 'CREATE TABLE public.accounts ()'
TASK_ID=$(psql admin -tAc "COPY_DATA source destination pgdog ${SLOT} WITH (cleanup_on_cancel false)" | cut -d'|' -f1)
wait_for_value "reshard|running|${SLOT}" resharding
wait_for_value 1 blocked_creates
pause_at initializing stop_task

hold_destination 'CREATE TABLE public.tenants ()'
resume
wait_for_value 1 blocked_creates
pause_at initializing sigkill
resume

for stop in sigkill stop_task; do
    wait_until 60 stage_is copy_tables
    sleep 1
    pause_at copy_tables "${stop}"
    resume
done

for stop in stop_task sigkill; do
    wait_until 60 stage_is replication
    sleep 1
    pause_at replication "${stop}"
    resume
done
wait_admin_task_inner_status "${TASK_ID}" replicating

echo "=== all data on the destination ==="
prepare_resharding_verification
wait_for_replication_catchup
verify_resharding_data
check_row_count_matches copy_bulk

second_reverse_slot_created() {
    pg_sql 15435 "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '${SLOT}_rev_1' AND NOT active"
}

stop_in_cutover() {
    echo "=== $1 in the cutover ==="
    hold_destination 'SELECT pg_current_xact_id()'
    wait_until 60 eval '[ "$(psql admin -tAc CUTOVER 2>/dev/null)" = OK ]'
    wait_for_value 1 second_reverse_slot_created
    case "$1" in
    sigkill)
        kill_pgdog
        release_destination
        assert_eq "$(second_reverse_slot_created)" 1 "reverse slot on 15435 after sigkill in the cutover"
        ;;
    sigterm)
        kill -TERM "${PGDOG_PID}"
        sleep 1
        release_destination
        wait "${PGDOG_PID}" || true
        ;;
    stop_task)
        psql admin -c "STOP_TASK ${TASK_ID}" > /dev/null
        release_destination
        ;;
    esac
    assert_eq "$(present_slots "${SLOT}" "${SOURCE_PORTS[@]}")" "$(shard_slots "${SLOT}" "${SOURCE_PORTS[@]}")" "forward slots on the source after $1 in the cutover"
    if [ "$1" != stop_task ]; then
        start_pgdog
        wait_for_pgdog_admin
    fi
    wait_for_value "reshard|paused|${SLOT}" resharding
    resume
    wait_admin_task_inner_status "${TASK_ID}" replicating
    assert_eq "$(present_slots "${SLOT}_rev" "${DESTINATION_PORTS[@]}")" none "reverse slots on the destination after the resume"
    write_replication_sentinel 1
    wait_for_replication_catchup
}

for stop in sigkill sigterm stop_task; do
    stop_in_cutover "${stop}"
done

echo "=== the cutover keeps the run ==="
wait_until 60 eval '[ "$(psql admin -tAc CUTOVER 2>/dev/null)" = OK ]'
wait_admin_task_inner_status "${TASK_ID}" 'reverse replicating'
assert_eq "$(resharding)" "reshard|running|${SLOT}" "SHOW RESHARDING after the cutover"
wait_for_value none present_slots "${SLOT}" "${SOURCE_PORTS[@]}"
assert_eq "$(present_slots "${SLOT}_rev" "${DESTINATION_PORTS[@]}")" "$(shard_slots "${SLOT}_rev" "${DESTINATION_PORTS[@]}")" "reverse slots on the destination after the cutover"
write_replication_sentinel 2
wait_for_replication_catchup
admin_fails_with "${RESUME}" "${RESHARDING_LOCKED}"
admin_fails_with 'COPY_DATA source destination pgdog' "${RESHARDING_LOCKED}"

echo "=== restart with the old config files ==="
kill_pgdog
start_pgdog
wait_for_pgdog_admin
assert_eq "$(present_slots "${SLOT}_rev" "${DESTINATION_PORTS[@]}")" "$(shard_slots "${SLOT}_rev" "${DESTINATION_PORTS[@]}")" "reverse slots on the destination after the restart"
wait_for_value "reshard|config not swapped|${SLOT}" resharding
admin_fails_with "${RESUME}" 'the config is not swapped'

echo "=== abort after the cutover ==="
run_finished_admin_task 'COPY_DATA source destination pgdog WITH (abort)'
for port in 15432 15433 15434 15435; do
    assert_eq "$(resharding_records "${port}")" 0 "rows on ${port} after the abort"
    assert_eq "$(slot_count "${port}" "${SLOT}")" 0 "slots on ${port} after the abort"
    assert_eq "$(origin_count "${port}" "${SLOT}")" 0 "origins on ${port} after the abort"
done

echo "resharding resume: OK"
