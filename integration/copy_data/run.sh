#!/bin/bash
# Runs all copy_data integration tests in sequence.
#
# Tests:
#   data_sync/run.sh  — 0→2 and 2→2 resharding with live write traffic
#                       (uses local postgres from integration/setup.sh)
#   retry_test/run.sh  — data-sync retry loop under mid-copy shard failure
#                        (manages its own docker-compose stack)
#   commit_sync/run.sh — 2PC commit of a table copy: a shard cut before 2PC or in Phase 1
#                        must roll back and retry, and a cut in Phase 2 must commit
#                        without a re-copy (uses local postgres + toxiproxy)
#   resume/run.sh      — stop (SIGKILL and SIGTERM) and resume of the copy
#                        (uses the docker databases of integration/resharding)
set -e

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )

echo "=== [copy_data] data_sync ==="
bash "${SCRIPT_DIR}/data_sync/run.sh"

echo "=== [copy_data] retry_test ==="
bash "${SCRIPT_DIR}/retry_test/run.sh"

echo "=== [copy_data] commit_sync ==="
bash "${SCRIPT_DIR}/commit_sync/run.sh"

echo "=== [copy_data] resume ==="
bash "${SCRIPT_DIR}/resume/run.sh"

echo "=== [copy_data] all tests passed ==="
