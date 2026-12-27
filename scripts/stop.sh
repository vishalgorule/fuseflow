#!/usr/bin/env bash
# Stop the example worker, API, history, matching, internal worker, and Compose services.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
REMOVE_VOLUMES=0

for arg in "$@"; do
    case "$arg" in
        --volumes) REMOVE_VOLUMES=1 ;;
        -h|--help)
            echo "Usage: scripts/stop.sh [--volumes]"
            echo "Stops the workers, API, history, and matching, then runs docker compose down."
            echo "Use --volumes to also delete the local PostgreSQL data."
            exit 0
            ;;
        *)
            echo "Unknown option: $arg" >&2
            exit 2
            ;;
    esac
done

stop_pid() {
    local name="$1"
    local pid_file="$2"
    if [[ ! -f "$pid_file" ]]; then
        return 0
    fi
    local pid
    pid="$(cat "$pid_file")"
    if kill -0 "$pid" 2>/dev/null; then
        echo "==> Stopping $name (pid $pid)"
        kill "$pid" 2>/dev/null || true
        for _ in $(seq 1 20); do
            if ! kill -0 "$pid" 2>/dev/null; then
                break
            fi
            sleep 0.5
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -9 "$pid" 2>/dev/null || true
        fi
    fi
    rm -f "$pid_file"
}

stop_pid "worker" "$RUN_DIR/worker.pid"
stop_pid "internal worker" "$RUN_DIR/internal-worker.pid"
stop_pid "api" "$RUN_DIR/api.pid"
stop_pid "matching" "$RUN_DIR/matching.pid"
stop_pid "history" "$RUN_DIR/history.pid"

cd "$ROOT"
if [[ "$REMOVE_VOLUMES" == "1" ]]; then
    echo "==> Stopping Compose services and removing volumes"
    docker compose down -v
else
    echo "==> Stopping Compose services (data is kept)"
    docker compose down
fi
