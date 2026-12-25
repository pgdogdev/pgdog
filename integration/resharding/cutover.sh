#!/bin/bash
set -euo pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
source "${SCRIPT_DIR}/shared.sh"

initialize_resharding
RESHARD_TASK_ID=$(psql admin -tAc 'RESHARD source destination pgdog WITH (cleanup_on_cancel false)')
# The record is written inside the task.
wait_for_value 1 resharding_records
SLOT=$(pg_sql 15434 'SELECT slot_name FROM pgdog.resharding')
prepare_resharding_verification
wait_for_replication_catchup
verify_resharding_data
wait_admin_task_inner_status "${RESHARD_TASK_ID}" 'reverse replicating'

assert_eq "$(resharding)" "reshard|running|${SLOT}" "SHOW RESHARDING after the cutover"
wait_for_value none present_slots "${SLOT}" "${SOURCE_PORTS[@]}"
assert_eq "$(present_slots "${SLOT}_reverse" "${DESTINATION_PORTS[@]}")" "$(shard_slots "${SLOT}_reverse" "${DESTINATION_PORTS[@]}")" "reverse slots on the destination after the cutover"
wait_for_value 2 origin_count 15432 "${SLOT}_reverse"
wait_for_value 2 origin_count 15433 "${SLOT}_reverse"
wait_for_value 0 origin_count 15434 "${SLOT}"
wait_for_value 0 origin_count 15435 "${SLOT}"

admin_fails_with 'RESHARD source destination pgdog WITH (abort)' "${RESHARDING_LOCKED}"

psql admin -c "STOP_TASK ${RESHARD_TASK_ID}"
wait_admin_task_finished "${RESHARD_TASK_ID}"
wait_for_value none present_slots "${SLOT}_reverse" "${DESTINATION_PORTS[@]}"
wait_for_value 0 origin_count 15432 "${SLOT}_reverse"
wait_for_value 0 origin_count 15433 "${SLOT}_reverse"
assert_eq "$(resharding)" "" "SHOW RESHARDING after STOP_TASK"
admin_fails_with 'RESHARD source destination pgdog WITH (abort)' "${NO_RESHARDING}"
