#!/bin/bash

set -euo pipefail

PORT=27017

msg() { echo "[run] $1"; }

require() { command -v "$1" >/dev/null 2>&1 || { echo "Missing dependency: $1"; exit 1; }; }

wait_for_server() {
    for i in $(seq 1 20); do
        python3 - <<'PY' >/dev/null 2>&1 && exit 0 || true
from pymongo import MongoClient
client = MongoClient('mongodb://localhost:27017', serverSelectionTimeoutMS=500)
client.admin.command('ping')
PY
        sleep 0.5
    done
    return 1
}

kill_port() {
    lsof -ti :${PORT} 2>/dev/null | xargs -r kill -9 || true
}

main() {
    require make
    require python3
    require lsof

    msg "Cleaning logs and temp files"
    rm -rf logs *.log release/logs || true

    msg "Creating virtualenv and installing deps"
    python3 -m venv .venv >/dev/null 2>&1 || true
    source .venv/bin/activate
    pip -q install -U pip >/dev/null
    [ -f requirements.txt ] && pip -q install -r requirements.txt >/dev/null || true

    msg "Building (make release)"
    make clean >/dev/null 2>&1 || true
    make release | cat

    msg "Starting server"
    kill_port
    ./release/bin/mongodb_server >/dev/null 2>&1 &
    SERVER_PID=$!
    trap 'kill ${SERVER_PID} 2>/dev/null || true; kill_port' EXIT

    msg "Waiting for server to be ready"
    if ! wait_for_server; then
        echo "Server failed to start"
        exit 1
    fi

    msg "Running tests"
    EXIT_CODE=0
    while IFS= read -r -d '' test_file; do
        echo "-- ${test_file}"
        if ! python3 "${test_file}"; then
            EXIT_CODE=1
        fi
    done < <(find tests -type f -name "*.py" -print0 | sort -z)

    exit ${EXIT_CODE}
}

main "$@"
