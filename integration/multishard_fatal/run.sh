#!/bin/bash
set -e
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
source ${SCRIPT_DIR}/../common.sh

pushd ${SCRIPT_DIR}

export PGUSER=pgdog
export PGHOST=127.0.0.1
export PGPORT=5432
export PGPASSWORD=pgdog

for db in shard_0 shard_1; do
    psql -d ${db} -c "DROP TABLE IF EXISTS multishard_fatal"
    psql -d ${db} -c "CREATE TABLE multishard_fatal (id BIGINT PRIMARY KEY)"
    psql -d ${db} -c "INSERT INTO multishard_fatal SELECT generate_series(1, 100)"
done

run_pgdog ${SCRIPT_DIR}

export PGPORT=6432
while ! pg_isready; do
    sleep 1
done

bash ${SCRIPT_DIR}/../ci/apt.sh python3-virtualenv

virtualenv venv
source venv/bin/activate
pip install -r requirements.txt

pytest -x -v

deactivate

stop_pgdog

popd
