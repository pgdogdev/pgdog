#!/bin/bash
set -e

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )

echo "=== [replication] resume ==="
bash "${SCRIPT_DIR}/resume/run.sh"

echo "=== [replication] all tests passed ==="
