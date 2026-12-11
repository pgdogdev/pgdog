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

slow_destinations 3000
initialize_resharding
create_bulk_table copy_bulk

admin_fails_with "${RESUME}" "${NO_RESHARDING}"
TASK_ID=$(psql admin -tAc "COPY_DATA source destination pgdog ${SLOT} WITH (cleanup_on_cancel false)" | cut -d'|' -f1)
wait_for_value "reshard|running|${SLOT}" resharding
admin_fails_with "${RESUME}" "${RESHARDING_LOCKED}"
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
