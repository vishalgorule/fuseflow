#!/usr/bin/env bash
# Start PostgreSQL, apply migrations, and start history, matching, API, and the internal worker.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
API_JAR="$ROOT/fuseflow-api/target/fuseflow-api-0.0.1-SNAPSHOT-exec.jar"
HISTORY_JAR="$ROOT/fuseflow-history/target/fuseflow-history-0.0.1-SNAPSHOT-exec.jar"
MATCHING_JAR="$ROOT/fuseflow-matching/target/fuseflow-matching-0.0.1-SNAPSHOT-exec.jar"
INTERNAL_WORKER_JAR="$ROOT/fuseflow-internal-worker/target/fuseflow-internal-worker-0.0.1-SNAPSHOT.jar"
API_URL="${FUSEFLOW_API_URL:-http://localhost:8080}"
API_HEALTH_URL="${FUSEFLOW_HEALTH_URL:-http://localhost:8081}"
HISTORY_HEALTH_URL="${FUSEFLOW_HISTORY_HEALTH_URL:-http://localhost:8083}"
MATCHING_HEALTH_URL="${FUSEFLOW_MATCHING_HEALTH_URL:-http://localhost:8084}"
INTERNAL_WORKER_HEALTH_URL="${FUSEFLOW_INTERNAL_WORKER_HEALTH_URL:-http://localhost:8082}"
BUILD=1

for arg in "$@"; do
    case "$arg" in
        --no-build) BUILD=0 ;;
        --rebuild) BUILD=1 ;;
        -h|--help)
            echo "Usage: scripts/start.sh [--no-build]"
            echo "Starts PostgreSQL, runs Flyway migrations, and starts history, matching, API,"
            echo "and the internal worker in the background."
            exit 0
            ;;
        *)
            echo "Unknown option: $arg" >&2
            exit 2
            ;;
    esac
done

if ! docker info >/dev/null 2>&1; then
    echo "Docker is not running. Start Docker, then run this script again." >&2
    exit 1
fi

mkdir -p "$RUN_DIR"
cd "$ROOT"

echo "==> Starting PostgreSQL"
docker compose up -d postgres >/dev/null

POSTGRES_READY=0
for _ in $(seq 1 60); do
    if docker compose exec -T postgres \
        pg_isready -U "${FUSEFLOW_DB_USER:-fuseflow}" -d fuseflow_metadata >/dev/null 2>&1; then
        POSTGRES_READY=1
        break
    fi
    sleep 1
done
if [[ "$POSTGRES_READY" != "1" ]]; then
    echo "PostgreSQL did not become ready. Check: docker compose logs postgres" >&2
    exit 1
fi

echo "==> Applying database migrations"
if ! docker compose run --rm --build migrate > "$RUN_DIR/migrate.log" 2>&1; then
    echo "Migration failed:" >&2
    cat "$RUN_DIR/migrate.log" >&2
    exit 1
fi

component_running() {
    local pid_file="$1"
    local url="$2"
    if [[ ! -f "$pid_file" ]]; then
        return 1
    fi
    local pid
    pid="$(cat "$pid_file")"
    if ! kill -0 "$pid" 2>/dev/null; then
        rm -f "$pid_file"
        return 1
    fi
    curl -fsS "$url" >/dev/null 2>&1
}

check_ports() {
    local name="$1"
    shift
    for port in "$@"; do
        if command -v lsof >/dev/null 2>&1 \
            && lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
            echo "Port $port is already in use ($name). Stop that process or run scripts/stop.sh." >&2
            exit 1
        fi
    done
}

wait_for_ready() {
    local name="$1"
    local pid="$2"
    local url="$3"
    local log="$4"
    for _ in $(seq 1 90); do
        if curl -fsS "$url" >/dev/null 2>&1; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "$name exited before it became ready. Last log lines:" >&2
            tail -n 40 "$log" >&2 || true
            return 1
        fi
        sleep 1
    done
    echo "$name did not become ready. Last log lines:" >&2
    tail -n 40 "$log" >&2 || true
    return 1
}

needs_build=0
if [[ "$BUILD" == "1" || ! -f "$API_JAR" || ! -f "$HISTORY_JAR" || ! -f "$MATCHING_JAR" \
    || ! -f "$INTERNAL_WORKER_JAR" ]]; then
    needs_build=1
fi
if [[ "$needs_build" == "1" ]]; then
    echo "==> Building history, matching, API, and internal worker jars"
    ./mvnw -q -pl fuseflow-history,fuseflow-matching,fuseflow-api,fuseflow-internal-worker \
        -am -DskipTests package
fi

if ! component_running "$RUN_DIR/matching.pid" "$MATCHING_HEALTH_URL/readyz"; then
    check_ports matching 9092 8084
    echo "==> Starting matching"
    (
        cd "$ROOT"
        nohup env \
            FUSEFLOW_GRPC_PORT=9092 \
            FUSEFLOW_MANAGEMENT_PORT=8084 \
            FUSEFLOW_MATCHING_NODE_ID=matching-1 \
            FUSEFLOW_MATCHING_NODE_ADDRESS=localhost:9092 \
            java -jar "$MATCHING_JAR" \
            > "$RUN_DIR/matching.log" 2>&1 &
        echo $! > "$RUN_DIR/matching.pid"
    )
    wait_for_ready "Matching" "$(cat "$RUN_DIR/matching.pid")" \
        "$MATCHING_HEALTH_URL/readyz" "$RUN_DIR/matching.log"
else
    echo "==> Matching already running"
fi

if ! component_running "$RUN_DIR/history.pid" "$HISTORY_HEALTH_URL/readyz"; then
    check_ports history 9091 8083
    echo "==> Starting history"
    (
        cd "$ROOT"
        nohup env \
            FUSEFLOW_GRPC_PORT=9091 \
            FUSEFLOW_MANAGEMENT_PORT=8083 \
            FUSEFLOW_HISTORY_NODE_ID=history-1 \
            FUSEFLOW_HISTORY_NODE_ADDRESS=localhost:9091 \
            FUSEFLOW_MATCHING_ENDPOINT=localhost:9092 \
            java -jar "$HISTORY_JAR" \
            > "$RUN_DIR/history.log" 2>&1 &
        echo $! > "$RUN_DIR/history.pid"
    )
    wait_for_ready "History" "$(cat "$RUN_DIR/history.pid")" \
        "$HISTORY_HEALTH_URL/readyz" "$RUN_DIR/history.log"
else
    echo "==> History already running"
fi

if ! component_running "$RUN_DIR/api.pid" "$API_HEALTH_URL/readyz"; then
    check_ports api 8080 8081 9090
    echo "==> Starting API"
    (
        cd "$ROOT"
        nohup env \
            FUSEFLOW_HISTORY_ENDPOINT=localhost:9091 \
            FUSEFLOW_MATCHING_ENDPOINT=localhost:9092 \
            FUSEFLOW_AUTH_ENABLED=false \
            java -jar "$API_JAR" \
            > "$RUN_DIR/api.log" 2>&1 &
        echo $! > "$RUN_DIR/api.pid"
    )
    wait_for_ready "API" "$(cat "$RUN_DIR/api.pid")" \
        "$API_HEALTH_URL/readyz" "$RUN_DIR/api.log"
else
    echo "==> API already running"
fi

if ! component_running "$RUN_DIR/internal-worker.pid" "$INTERNAL_WORKER_HEALTH_URL/readyz"; then
    check_ports internal-worker 8082
    echo "==> Starting internal worker"
    (
        cd "$ROOT"
        nohup env \
            FUSEFLOW_ENDPOINT=localhost:9090 \
            FUSEFLOW_HISTORY_ENDPOINT=localhost:9091 \
            FUSEFLOW_MATCHING_ENDPOINT=localhost:9092 \
            java -jar "$INTERNAL_WORKER_JAR" \
            > "$RUN_DIR/internal-worker.log" 2>&1 &
        echo $! > "$RUN_DIR/internal-worker.pid"
    )
    wait_for_ready "Internal worker" "$(cat "$RUN_DIR/internal-worker.pid")" \
        "$INTERNAL_WORKER_HEALTH_URL/readyz" "$RUN_DIR/internal-worker.log"
else
    echo "==> Internal worker already running"
fi

echo "==> Services are ready"
echo "    API:             $API_URL"
echo "    API health:      $API_HEALTH_URL/readyz"
echo "    History health:  $HISTORY_HEALTH_URL/readyz"
echo "    Matching health: $MATCHING_HEALTH_URL/readyz"
echo "    Worker health:   $INTERNAL_WORKER_HEALTH_URL/readyz"
echo "    Logs:            $RUN_DIR/"
