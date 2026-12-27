#!/bin/bash
#
# N.B.: Scripts using this are expected to define $SCRIPT_DIR
#       correctly.
#
export NODE_ID=pgdog-dev-1
# override default 60s timeout in tests
export PGDOG_SHUTDOWN_TIMEOUT=${PGDOG_SHUTDOWN_TIMEOUT:-10000}
COMMON_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
function wait_for_pgdog() {
    echo "Waiting for PgDog"
    local pid_file="${COMMON_DIR}/pgdog.pid"
    local pid=""
    if [ -f "${pid_file}" ]; then
        pid=$(cat "${pid_file}")
    fi
    while ! pg_isready -h 127.0.0.1 -p 6432 -U pgdog -d pgdog > /dev/null; do
        if [ -n "${pid}" ] && ! kill -0 "${pid}" 2> /dev/null; then
            echo "PgDog process (pid ${pid}) exited before becoming ready"
            exit 1
        fi
        sleep 0.1
    done
    echo "PgDog is ready"
}


function run_pgdog() {
    # We expect all test scripts to define $SCRIPT_DIR.
    pushd ${COMMON_DIR}/../
    local config_path=${1:-"integration"}
    local binary="${PGDOG_BIN:-}"
    local pid_file="${COMMON_DIR}/pgdog.pid"
    local config_file="${COMMON_DIR}/pgdog.config"
    if [ -z "${binary}" ]; then
        cargo build
        binary="target/debug/pgdog"
    fi
    if [ -f "${pid_file}" ]; then
        local existing_pid=$(cat "${pid_file}")
        if [ -n "${existing_pid}" ] && kill -0 "${existing_pid}" 2> /dev/null; then
            local existing_config=""
            if [ -f "${config_file}" ]; then
                existing_config=$(cat "${config_file}")
            fi
            if [ "${existing_config}" = "${config_path}" ]; then
                popd
                return
            fi
            stop_pgdog
        fi
    fi
    echo "Launching PgDog binary '${binary}' with config path '${config_path}'"
    if [ "${PGDOG_GDB:-0}" = "1" ]; then
        gdb \
            --batch \
            -ex "set pagination off" \
            -ex "set confirm off" \
            -ex "handle SIGPIPE nostop noprint nopass" \
            -ex "run" \
            -ex "thread apply all bt full" \
            -ex "quit" \
            --args "${binary}" \
                --config ${config_path}/pgdog.toml \
                --users ${config_path}/users.toml \
            > "${COMMON_DIR}/log.txt" 2>&1 &
    else
        "${binary}" \
            --config ${config_path}/pgdog.toml \
            --users ${config_path}/users.toml \
            > "${COMMON_DIR}/log.txt" 2>&1 &
    fi
    echo $! > "${pid_file}"
    printf '%s\n' "${config_path}" > "${config_file}"
    if [ -z "${PGDOG_STOP_TRAP:-}" ]; then
        trap stop_pgdog EXIT
        export PGDOG_STOP_TRAP=1
    fi
    popd
}

function stop_pgdog() {
    if [ "${PGDOG_KEEP_RUNNING:-0}" = "1" ]; then
        return
    fi
    local pid_file="${COMMON_DIR}/pgdog.pid"
    local config_file="${COMMON_DIR}/pgdog.config"
    if [ -f "${pid_file}" ]; then
        local pid=$(cat "${pid_file}")
        if [ -n "${pid}" ] && kill -0 "${pid}" 2> /dev/null; then
            kill -TERM "${pid}" 2> /dev/null || true
            local waited=0
            while kill -0 "${pid}" 2> /dev/null && [ ${waited} -lt 30 ]; do
                sleep 1
                waited=$((waited + 1))
            done
            if kill -0 "${pid}" 2> /dev/null; then
                kill -KILL "${pid}" 2> /dev/null || true
            fi
        fi
        rm -f "${pid_file}"
    else
        killall -TERM pgdog 2> /dev/null || true
        local waited=0
        while pgrep -x pgdog > /dev/null && [ ${waited} -lt 30 ]; do
            sleep 1
            waited=$((waited + 1))
        done
    fi
    sleep 1
    if [ -f "${config_file}" ]; then
        # Keep the config file so we can restart with the same arguments later.
        :
    fi
    if [ -f "${COMMON_DIR}/log.txt" ]; then
        # Keep the full log for tests, but omit INFO entries from text and JSON output.
        sed -E '/^[0-9]{4}-[^ ]+ +INFO( |$)/d; /^\{("timestamp":"[^"]+",)?"level":"INFO"/d' "${COMMON_DIR}/log.txt"
        rm "${COMMON_DIR}/log.txt"
    fi
}

function start_toxi() {
    ./toxiproxy-server > /dev/null &
}

function stop_toxi() {
    killall -TERM toxiproxy-server
}

function active_venv() {
    pushd ${COMMON_DIR}/python
    if [[ ! -f venv/bin/activate ]]; then
        virtualenv venv
        source venv/bin/activate
        pip install -r requirements.txt
    else
        source venv/bin/activate
    fi
    popd
}
