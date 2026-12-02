#!/bin/bash
set -euo pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
source "${SCRIPT_DIR}/shared.sh"

SLOT=resharding_resume
RESUME='COPY_DATA source destination pgdog WITH (resume)'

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
    assert_eq "$(resharding_stage)" "$2" "stage of the paused run"
}

resume() {
    TASK_ID=$(psql admin -tAc "${RESUME}" | cut -d'|' -f1)
    wait_for_value "reshard|running|${SLOT}" resharding
    admin_fails_with "${RESUME}" "${RESHARDING_LOCKED}"
}

initialize_resharding
create_bulk_table copy_bulk

admin_fails_with "${RESUME}" "${NO_RESHARDING}"
TASK_ID=$(psql admin -tAc "COPY_DATA source destination pgdog ${SLOT} WITH (cleanup_on_cancel false)" | cut -d'|' -f1)
wait_for_value "reshard|running|${SLOT}" resharding
admin_fails_with "${RESUME}" "${RESHARDING_LOCKED}"

for stop in sigkill stop_task; do
    echo "=== copy: ${stop}, resume ==="
    wait_until 120 bulk_copy_running copy_bulk
    pause "${stop}" copy_tables
    resume
done

for stop in sigkill stop_task; do
    echo "=== replication: ${stop}, resume ==="
    wait_admin_task_inner_status "${TASK_ID}" replicating
    pause "${stop}" replication
    resume
done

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
