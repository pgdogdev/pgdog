#!/bin/bash
set -euo pipefail

source "$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )/../../resharding/shared.sh"

SLOT=replication_resume
REPLICATE_ARGS=(--replicate-only --skip-schema-sync)

active_slots() {
    echo "$(pg_sql 15432 "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '${SLOT}_0' AND active")" \
        "$(pg_sql 15433 "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '${SLOT}_1' AND active")"
}

replicating() {
    [ "$(resharding_stage)" = replication ] && [ "$(active_slots)" = "1 1" ]
}

pause() {
    stop_data_sync "$1"
    wait_for_value "reshard|paused|${SLOT}" resharding
    wait_for_value "0 0" active_slots
}

resume() {
    start_data_sync "${REPLICATE_ARGS[@]}" --resume
    wait_until 120 replicating
    cli_fails_with "${RESHARDING_LOCKED}" data-sync "${REPLICATE_ARGS[@]}" --resume
}

initialize_resharding
pgdog_cli schema-sync
pgdog_cli data-sync --sync-only --skip-schema-sync --replication-slot "${SLOT}"
pgdog_cli schema-sync --phase post

cli_fails_with "${NO_RESHARDING}" data-sync "${REPLICATE_ARGS[@]}" --resume
start_data_sync "${REPLICATE_ARGS[@]}" --replication-slot "${SLOT}" --cleanup-on-cancel false
wait_until 120 replicating
cli_fails_with "${RESHARDING_LOCKED}" data-sync "${REPLICATE_ARGS[@]}" --resume

for signal in TERM KILL; do
    echo "=== SIG${signal}, resume ==="
    pause "${signal}"
    resume
done

echo "=== all data on the destination ==="
verify

echo "replication resume: OK"
