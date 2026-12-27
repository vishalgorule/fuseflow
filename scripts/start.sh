#!/usr/bin/env bash
# Start PostgreSQL, apply migrations, and start the dev backend (API, history, matching)
# and the internal worker that runs system schedules and rebalancing.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
API_JAR="$ROOT/fuseflow-api/target/fuseflow-api-0.0.1-SNAPSHOT-exec.jar"
INTERNAL_WORKER_JAR="$ROOT/fuseflow-internal-worker/target/fuseflow-internal-worker-0.0.1-SNAPSHOT.jar"
API_URL="${FUSEFLOW_API_URL:-http://localhost:8080}"
HEALTH_URL="${FUSEFLOW_HEALTH_URL:-http://localhost:8081}"
INTERNAL_WORKER_HEALTH_URL="${FUSEFLOW_INTERNAL_WORKER_HEALTH_URL:-http://localhost:8082}"
BUILD=1

for arg in "$@"; do
    case "$arg" in
        --no-build) BUILD=0 ;;
        --rebuild) BUILD=1 ;;
        -h|--help)
            echo "Usage: scripts/start.sh [--no-build]"
            echo "Starts PostgreSQL, runs Flyway migrations, and starts the backend in dev mode."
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
if ! docker compose run --rm migrate > "$RUN_DIR/migrate.log" 2>&1; then
    echo "Migration failed:" >&2
    cat "$RUN_DIR/migrate.log" >&2
    exit 1
fi

wait_for_backend() {
    local pid="$1"
    for _ in $(seq 1 90); do
        if curl -fsS "$HEALTH_URL/readyz" >/dev/null 2>&1; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            return 1
        fi
        sleep 1
    done
    return 1
}

BACKEND_RUNNING=0
if [[ -f "$RUN_DIR/backend.pid" ]]; then
    PID="$(cat "$RUN_DIR/backend.pid")"
    if kill -0 "$PID" 2>/dev/null; then
        if wait_for_backend "$PID"; then
            echo "==> Backend already running (pid $PID) at $API_URL"
            BACKEND_RUNNING=1
        else
            echo "Backend process $PID is alive but not ready. Last log lines:" >&2
            tail -n 40 "$RUN_DIR/backend.log" >&2 || true
            exit 1
        fi
    else
        rm -f "$RUN_DIR/backend.pid"
    fi
fi

if [[ "$BACKEND_RUNNING" != "1" ]]; then
    for port in 8080 8081 9090; do
        if command -v lsof >/dev/null 2>&1 \
            && lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
            echo "Port $port is already in use. Stop that process or run scripts/stop.sh." >&2
            exit 1
        fi
    done

    if [[ "$BUILD" == "1" || ! -f "$API_JAR" || ! -f "$INTERNAL_WORKER_JAR" ]]; then
        echo "==> Building backend and internal worker jars"
        ./mvnw -q -pl fuseflow-api,fuseflow-internal-worker -am -DskipTests package
    fi

    echo "==> Starting backend (API, history, matching) in dev mode"
    (
        cd "$ROOT"
        nohup java -jar "$API_JAR" --spring.profiles.active=dev \
            > "$RUN_DIR/backend.log" 2>&1 &
        echo $! > "$RUN_DIR/backend.pid"
    )
    PID="$(cat "$RUN_DIR/backend.pid")"

    if ! wait_for_backend "$PID"; then
        echo "Backend did not become ready. Last log lines:" >&2
        tail -n 40 "$RUN_DIR/backend.log" >&2 || true
        exit 1
    fi
fi

if [[ -f "$RUN_DIR/internal-worker.pid" ]]; then
    IW_PID="$(cat "$RUN_DIR/internal-worker.pid")"
    if ! kill -0 "$IW_PID" 2>/dev/null; then
        rm -f "$RUN_DIR/internal-worker.pid"
    fi
fi

if [[ ! -f "$RUN_DIR/internal-worker.pid" ]]; then
    if command -v lsof >/dev/null 2>&1 \
        && lsof -nP -iTCP:8082 -sTCP:LISTEN >/dev/null 2>&1; then
        echo "Port 8082 is already in use. Stop that process or run scripts/stop.sh." >&2
        exit 1
    fi
    echo "==> Starting internal worker"
    (
        cd "$ROOT"
        nohup java -jar "$INTERNAL_WORKER_JAR" \
            > "$RUN_DIR/internal-worker.log" 2>&1 &
        echo $! > "$RUN_DIR/internal-worker.pid"
    )
    IW_PID="$(cat "$RUN_DIR/internal-worker.pid")"
    IW_READY=0
    for _ in $(seq 1 60); do
        if curl -fsS "$INTERNAL_WORKER_HEALTH_URL/readyz" >/dev/null 2>&1; then
            IW_READY=1
            break
        fi
        if ! kill -0 "$IW_PID" 2>/dev/null; then
            break
        fi
        sleep 1
    done
    if [[ "$IW_READY" != "1" ]]; then
        echo "Internal worker did not become ready. Last log lines:" >&2
        tail -n 40 "$RUN_DIR/internal-worker.log" >&2 || true
        exit 1
    fi
fi

echo "==> Backend is ready"
echo "    API:            $API_URL"
echo "    Health:         $HEALTH_URL/readyz"
echo "    Internal worker:$INTERNAL_WORKER_HEALTH_URL/readyz"
echo "    Log:            $RUN_DIR/backend.log"
echo "    Internal log:   $RUN_DIR/internal-worker.log"
