#!/bin/bash
set -euo pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
source "${SCRIPT_DIR}/shared.sh"

SLOT=resharding_resume
RESUME='COPY_DATA source destination pgdog WITH (resume)'
STOPS=("sigkill 1" "stop_task 2" "sigkill 3" "stop_task 10" "sigkill 3")

admin_fails_with() {
    local error
    if error=$(psql admin -tAc "$1" 2>&1); then
        echo "$1 must fail, returned: ${error}" >&2
        return 1
    fi
    if [[ "${error}" != *"$2"* ]]; then
        echo "$1 failed with: ${error}, expected: $2" >&2
        return 1
    fi
}

pause() {
    if [ "$1" = sigkill ]; then
        stop_pgbench
        kill_pgdog
        start_pgdog
        wait_for_pgdog_admin
        start_pgbench
    else
        psql admin -c "STOP_TASK ${TASK_ID}" > /dev/null
    fi
    wait_for_value "reshard|paused|${SLOT}" resharding
}

resume() {
    TASK_ID=$(psql admin -tAc "${RESUME}" | cut -d'|' -f1)
    wait_for_value "reshard|running|${SLOT}" resharding
    admin_fails_with "${RESUME}" "${RESHARDING_LOCKED}"
}

run_started() {
    local stage
    stage=$(resharding_stage) && [ -n "${stage}" ] && [ "${stage}" != initializing ]
}

pause_initializing() {
    echo "=== $1 at stage initializing ==="
    assert_eq "$(resharding_stage)" initializing "stage before $1"
    pause "$1"
    assert_eq "$(resharding_stage)" initializing "stage after $1"
    resume
}

destination_latency() {
    local shard
    for shard in 0 1; do
        if [ "$1" = on ]; then
            "${TOXI_CLI}" toxic add --toxicName hold --type latency --attribute latency=300 "destination_${shard}" > /dev/null
        else
            "${TOXI_CLI}" toxic remove --toxicName hold "destination_${shard}" > /dev/null
        fi
    done
}

slow_destinations 3000
initialize_resharding
create_bulk_table copy_bulk

destination_latency on
admin_fails_with "${RESUME}" "${NO_RESHARDING}"
TASK_ID=$(psql admin -tAc "COPY_DATA source destination pgdog ${SLOT} WITH (cleanup_on_cancel false)" | cut -d'|' -f1)
wait_for_value "reshard|running|${SLOT}" resharding
admin_fails_with "${RESUME}" "${RESHARDING_LOCKED}"
pause_initializing stop_task
pause_initializing sigkill
destination_latency off
wait_until 120 run_started

for entry in "${STOPS[@]}"; do
    read -r stop delay <<< "${entry}"
    sleep "${delay}"
    echo "=== ${stop} after ${delay}s, at stage $(resharding_stage) ==="
    pause "${stop}"
    stage=$(resharding_stage)
    case "${stage}" in
    copy_tables | replication) echo "paused at stage ${stage}" ;;
    *)
        echo "ERROR: paused at unexpected stage '${stage}'" >&2
        exit 1
        ;;
    esac
    resume
done
wait_admin_task_inner_status "${TASK_ID}" replicating

echo "=== all data on the destination ==="
prepare_resharding_verification
wait_for_replication_catchup
verify_resharding_data
check_row_count_matches copy_bulk

echo "=== cutover ends the run ==="
wait_until 60 eval '[ "$(psql admin -tAc CUTOVER 2>/dev/null)" = OK ]'
wait_admin_task_inner_status "${TASK_ID}" 'reverse replicating'
admin_fails_with "${RESUME}" "${NO_RESHARDING}"

echo "resharding resume: OK"
