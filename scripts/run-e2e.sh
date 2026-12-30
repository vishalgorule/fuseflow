#!/usr/bin/env bash
# Run the order workflow end to end: start services, start the example worker, start a workflow,
# answer queries, send an approval signal, and check the result.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
WORKER_JAR="$ROOT/fuseflow-example/target/fuseflow-example.jar"
BASE="${FUSEFLOW_API_URL:-http://localhost:8080}"
NS="${FUSEFLOW_NAMESPACE:-orders}"
QUEUE="${FUSEFLOW_TASK_QUEUE:-orders}"
WORKER_ENDPOINT="${FUSEFLOW_ENDPOINT:-localhost:9090}"
IDENTITY="${FUSEFLOW_WORKER_IDENTITY:-order-worker-1}"
WORKFLOW_ID="${FUSEFLOW_WORKFLOW_ID:-order-$(date +%Y%m%d-%H%M%S)}"
BUILD=1
STOP_BACKEND=0
DOCKER=0

for arg in "$@"; do
    case "$arg" in
        --docker) DOCKER=1 ;;
        --no-build) BUILD=0 ;;
        --rebuild|--build) BUILD=1 ;;
        --stop) STOP_BACKEND=1 ;;
        -h|--help)
            echo "Usage: scripts/run-e2e.sh [--docker] [--no-build] [--stop]"
            echo "Starts services, runs the OrderWorkflow end to end, and stops the example worker."
            echo "Use --docker to run the services with Docker Compose instead of local processes."
            echo "Use --stop to also stop the services and Compose containers at the end."
            exit 0
            ;;
        *)
            echo "Unknown option: $arg" >&2
            exit 2
            ;;
    esac
done

if [[ "$DOCKER" == "1" ]] && ! docker info >/dev/null 2>&1; then
    echo "Docker is not running. Start Docker, then run this script again." >&2
    exit 1
fi

mkdir -p "$RUN_DIR"
TMP_BODY="$(mktemp "${TMPDIR:-/tmp}/fuseflow-e2e.XXXXXX")"

cleanup() {
    if [[ -f "$RUN_DIR/worker.pid" ]]; then
        local pid
        pid="$(cat "$RUN_DIR/worker.pid")"
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null || true
            for _ in $(seq 1 20); do
                if ! kill -0 "$pid" 2>/dev/null; then
                    break
                fi
                sleep 0.25
            done
            if kill -0 "$pid" 2>/dev/null; then
                kill -9 "$pid" 2>/dev/null || true
            fi
        fi
        rm -f "$RUN_DIR/worker.pid"
    fi
    rm -f "$TMP_BODY"
    if [[ "$STOP_BACKEND" == "1" ]]; then
        "$ROOT/scripts/stop.sh"
    fi
}
trap cleanup EXIT

http_request() {
    local method="$1"
    local path="$2"
    local body="${3:-}"
    local code
    local auth_header=()
    if [[ -n "${AUTH_TOKEN:-}" ]]; then
        auth_header=(-H "Authorization: Bearer $AUTH_TOKEN")
    fi
    if [[ -n "$body" ]]; then
        code="$(curl -sS -o "$TMP_BODY" -w "%{http_code}" \
            -H "Content-Type: application/json" ${auth_header[@]+"${auth_header[@]}"} \
            -X "$method" -d "$body" "$BASE$path" 2>/dev/null || true)"
    else
        code="$(curl -sS -o "$TMP_BODY" -w "%{http_code}" ${auth_header[@]+"${auth_header[@]}"} \
            -X "$method" "$BASE$path" 2>/dev/null || true)"
    fi
    if [[ -z "$code" ]]; then
        code="000"
    fi
    printf '%s' "$code"
}

http_post() {
    http_request POST "$1" "$2"
}

http_get() {
    http_request GET "$1"
}

wait_for_query() {
    local expected="$1"
    local timeout="$2"
    local deadline=$(( $(date +%s) + timeout ))
    local last="none"
    while [[ $(date +%s) -lt $deadline ]]; do
        local code
        code="$(http_post "/v1/namespaces/$NS/executions/$WORKFLOW_ID/query" \
            '{"queryType":"status","consistency":"STRONG"}')"
        if [[ "$code" == "200" ]]; then
            last="$(cat "$TMP_BODY")"
            if [[ "$last" == *"\"result\":\"$expected\""* ]]; then
                return 0
            fi
        else
            last="($code) $(cat "$TMP_BODY")"
        fi
        sleep 0.5
    done
    echo "Timed out waiting for query status '$expected'. Last response: $last" >&2
    echo "Worker log:" >&2
    tail -n 30 "$RUN_DIR/worker.log" >&2 || true
    return 1
}

if [[ "$DOCKER" == "1" ]]; then
    if [[ "$BUILD" == "1" ]]; then
        echo "==> Starting Docker Compose services with image build"
        docker compose -f "$ROOT/compose.yaml" --profile core up --build -d
    else
        echo "==> Starting Docker Compose services without image build"
        docker compose -f "$ROOT/compose.yaml" --profile core up --no-build -d
    fi
    echo "==> Waiting for Docker API readiness"
    API_READY=0
    for _ in $(seq 1 120); do
        if curl -fsS "http://localhost:8081/readyz" >/dev/null 2>&1; then
            API_READY=1
            break
        fi
        sleep 1
    done
    if [[ "$API_READY" != "1" ]]; then
        echo "Docker API did not become ready. Last Compose logs:" >&2
        docker compose -f "$ROOT/compose.yaml" logs --tail 30 >&2 || true
        exit 1
    fi
else
    if [[ "$BUILD" == "1" ]]; then
        "$ROOT/scripts/start.sh"
    else
        "$ROOT/scripts/start.sh" --no-build
    fi
fi

if [[ "$BUILD" == "1" || ! -f "$WORKER_JAR" ]]; then
    echo "==> Building example worker jar"
    "$ROOT/mvnw" -q -pl fuseflow-example -am -DskipTests package
fi

AUTH_TOKEN=""
ADMIN_USER="${FUSEFLOW_BOOTSTRAP_ADMIN_USERNAME:-admin}"
ADMIN_PASS="${FUSEFLOW_BOOTSTRAP_ADMIN_PASSWORD:-change-me}"
LOGIN_CODE="$(curl -sS -o "$TMP_BODY" -w "%{http_code}" \
    -H "Content-Type: application/json" -X POST \
    -d "{\"username\":\"$ADMIN_USER\",\"password\":\"$ADMIN_PASS\"}" \
    "$BASE/v1/auth/login" 2>/dev/null || true)"
if [[ "$LOGIN_CODE" == "200" ]]; then
    AUTH_TOKEN="$(sed -n 's/.*"accessToken":"\([^"]*\)".*/\1/p' "$TMP_BODY")"
    if [[ -z "$AUTH_TOKEN" ]]; then
        echo "Login succeeded but no access token was returned" >&2
        exit 1
    fi
    echo "==> Logged in as $ADMIN_USER"
elif [[ "$LOGIN_CODE" == "401" ]]; then
    echo "==> API auth is disabled; continuing without a bearer token"
else
    echo "Login failed ($LOGIN_CODE): $(cat "$TMP_BODY")" >&2
    exit 1
fi

echo "==> Preparing namespace '$NS' and search attribute 'OrderStatus'"
code="$(http_post "/v1/admin/namespaces" \
    "{\"name\":\"$NS\",\"description\":\"FuseFlow end-to-end demo\"}")"
if [[ "$code" != "200" && "$code" != "201" && "$code" != "409" ]]; then
    echo "Namespace setup failed ($code): $(cat "$TMP_BODY")" >&2
    exit 1
fi

code="$(http_post "/v1/namespaces/$NS/search-attributes" \
    '{"name":"OrderStatus","type":"keyword"}')"
if [[ "$code" != "200" && "$code" != "201" && "$code" != "409" ]]; then
    echo "Search attribute setup failed ($code): $(cat "$TMP_BODY")" >&2
    exit 1
fi

if [[ "$DOCKER" == "1" ]]; then
    echo "==> Waiting for history and matching through the API"
    BACKENDS_READY=0
    deadline=$(( $(date +%s) + 60 ))
    while [[ $(date +%s) -lt $deadline ]]; do
        history_code="$(http_get "/v1/namespaces/$NS/executions")"
        matching_code="$(http_get "/v1/namespaces/$NS/task-queues")"
        if [[ "$history_code" == "200" && "$matching_code" == "200" ]]; then
            BACKENDS_READY=1
            break
        fi
        sleep 0.5
    done
    if [[ "$BACKENDS_READY" != "1" ]]; then
        echo "History or matching did not become ready. Last Compose logs:" >&2
        docker compose -f "$ROOT/compose.yaml" logs --tail 30 >&2 || true
        exit 1
    fi
fi

if [[ -f "$RUN_DIR/worker.pid" ]]; then
    OLD_WORKER="$(cat "$RUN_DIR/worker.pid")"
    if kill -0 "$OLD_WORKER" 2>/dev/null; then
        echo "==> Stopping old worker (pid $OLD_WORKER)"
        kill "$OLD_WORKER" 2>/dev/null || true
        sleep 1
    fi
    rm -f "$RUN_DIR/worker.pid"
fi

echo "==> Starting example worker"
(
    cd "$ROOT"
    FUSEFLOW_ENDPOINT="$WORKER_ENDPOINT" \
    FUSEFLOW_NAMESPACE="$NS" \
    FUSEFLOW_TASK_QUEUE="$QUEUE" \
    FUSEFLOW_WORKER_IDENTITY="$IDENTITY" \
    FUSEFLOW_API_KEY="${FUSEFLOW_WORKER_API_KEY:-${FUSEFLOW_INTERNAL_API_KEY:-fsk_local_internal_worker_key_change_me}}" \
    nohup java -jar "$WORKER_JAR" > "$RUN_DIR/worker.log" 2>&1 &
    echo $! > "$RUN_DIR/worker.pid"
)
WORKER_READY=0
WORKER_PID="$(cat "$RUN_DIR/worker.pid")"
for _ in $(seq 1 60); do
    if grep -q "FUSEFLOW_WORKER_READY" "$RUN_DIR/worker.log" 2>/dev/null; then
        WORKER_READY=1
        break
    fi
    if ! kill -0 "$WORKER_PID" 2>/dev/null; then
        break
    fi
    sleep 0.5
done
if [[ "$WORKER_READY" != "1" ]]; then
    echo "Example worker did not become ready:" >&2
    tail -n 40 "$RUN_DIR/worker.log" >&2 || true
    exit 1
fi

echo "==> Starting workflow $WORKFLOW_ID"
code="$(http_post "/v1/namespaces/$NS/executions" \
    "{\"workflowId\":\"$WORKFLOW_ID\",\"workflowType\":\"OrderWorkflow\",\"taskQueue\":\"$QUEUE\",\"input\":{\"orderId\":\"order-1\",\"amount\":42}}")"
if [[ "$code" != "200" ]]; then
    echo "Workflow start failed ($code): $(cat "$TMP_BODY")" >&2
    exit 1
fi
START_RESPONSE="$(cat "$TMP_BODY")"
RUN_ID="$(printf '%s' "$START_RESPONSE" | grep -o '"runId":"[^"]*"' | head -n 1 | cut -d'"' -f4)"
echo "    Run ID: $RUN_ID"

echo "==> Waiting for activity completion and approval wait"
wait_for_query "awaiting-approval" 30
code="$(http_post "/v1/namespaces/$NS/executions/$WORKFLOW_ID/query" \
    '{"queryType":"status","consistency":"STRONG"}')"
if [[ "$code" != "200" ]]; then
    echo "Status query failed ($code): $(cat "$TMP_BODY")" >&2
    exit 1
fi
echo "    Query response: $(cat "$TMP_BODY")"

echo "==> Sending approve signal"
code="$(http_post "/v1/namespaces/$NS/executions/$WORKFLOW_ID/signal" \
    '{"signalName":"approve","input":{"approvedBy":"e2e-script"}}')"
if [[ "$code" != "200" ]]; then
    echo "Signal failed ($code): $(cat "$TMP_BODY")" >&2
    exit 1
fi

echo "==> Waiting for workflow completion"
FINAL_STATUS=""
DESCRIBE_BODY=""
deadline=$(( $(date +%s) + 30 ))
while [[ $(date +%s) -lt $deadline ]]; do
    code="$(http_get "/v1/namespaces/$NS/executions/$WORKFLOW_ID")"
    if [[ "$code" == "200" ]]; then
        DESCRIBE_BODY="$(cat "$TMP_BODY")"
        FINAL_STATUS="$(printf '%s' "$DESCRIBE_BODY" \
            | grep -o '"status":"[^"]*"' | head -n 1 | cut -d'"' -f4)"
        if [[ "$FINAL_STATUS" == "COMPLETED" ]]; then
            break
        fi
        if [[ "$FINAL_STATUS" == "FAILED" || "$FINAL_STATUS" == "CANCELED" \
            || "$FINAL_STATUS" == "TERMINATED" || "$FINAL_STATUS" == "TIMED_OUT" ]]; then
            echo "Workflow closed with status $FINAL_STATUS: $DESCRIBE_BODY" >&2
            exit 1
        fi
    fi
    sleep 0.5
done
if [[ "$FINAL_STATUS" != "COMPLETED" ]]; then
    echo "Timed out waiting for completion (status=$FINAL_STATUS)" >&2
    tail -n 30 "$RUN_DIR/worker.log" >&2 || true
    exit 1
fi

echo "==> Reading final summary through a query"
code="$(http_post "/v1/namespaces/$NS/executions/$WORKFLOW_ID/query" \
    '{"queryType":"summary","consistency":"STRONG"}')"
if [[ "$code" != "200" ]]; then
    echo "Summary query failed ($code): $(cat "$TMP_BODY")" >&2
    exit 1
fi
SUMMARY_RESPONSE="$(cat "$TMP_BODY")"
if [[ "$SUMMARY_RESPONSE" != *'"approvedBy":"e2e-script"'* \
    || "$SUMMARY_RESPONSE" != *'"charged":true'* ]]; then
    echo "Unexpected summary query result: $SUMMARY_RESPONSE" >&2
    exit 1
fi

echo "==> Reading workflow history"
code="$(http_get "/v1/namespaces/$NS/executions/$WORKFLOW_ID/history")"
if [[ "$code" != "200" ]]; then
    echo "History request failed ($code): $(cat "$TMP_BODY")" >&2
    exit 1
fi
EVENT_TYPES="$(cat "$TMP_BODY" \
    | grep -o '"eventType":"[^"]*"' \
    | cut -d'"' -f4 \
    | paste -sd ' ' -)"
for expected_event in WorkflowExecutionStarted UpsertWorkflowSearchAttributes \
    ActivityTaskCompleted WorkflowExecutionSignaled WorkflowExecutionCompleted; do
    if [[ " $EVENT_TYPES " != *" $expected_event "* ]]; then
        echo "History is missing event $expected_event: $EVENT_TYPES" >&2
        exit 1
    fi
done

echo "==> Checking visibility query for OrderStatus = 'awaiting-approval'"
VISIBILITY_OK=0
deadline=$(( $(date +%s) + 10 ))
while [[ $(date +%s) -lt $deadline ]]; do
    auth_header=()
    if [[ -n "$AUTH_TOKEN" ]]; then
        auth_header=(-H "Authorization: Bearer $AUTH_TOKEN")
    fi
    code="$(curl -sS -o "$TMP_BODY" -w "%{http_code}" "${auth_header[@]}" -G \
        --data-urlencode "query=OrderStatus = 'awaiting-approval'" \
        "$BASE/v1/namespaces/$NS/executions" 2>/dev/null || true)"
    if [[ "$code" == "200" ]] \
        && grep -q "\"workflowId\":\"$WORKFLOW_ID\"" "$TMP_BODY"; then
        VISIBILITY_OK=1
        break
    fi
    sleep 0.5
done
if [[ "$VISIBILITY_OK" != "1" ]]; then
    echo "Visibility query did not find workflow $WORKFLOW_ID" >&2
    exit 1
fi

echo
echo "============================================================"
echo "FuseFlow end-to-end run passed"
echo "  Workflow ID   : $WORKFLOW_ID"
echo "  Run ID        : $RUN_ID"
echo "  Final status  : $FINAL_STATUS"
echo "  Summary query : $SUMMARY_RESPONSE"
echo "  History       : $EVENT_TYPES"
echo "  Visibility    : OrderStatus = 'awaiting-approval' matched"
echo "  API           : $BASE"
if [[ "$DOCKER" == "1" ]]; then
    echo "  Services      : Docker Compose (logs: docker compose logs api)"
else
    echo "  API log       : $RUN_DIR/api.log"
fi
if [[ "$STOP_BACKEND" == "1" ]]; then
    echo "Services and worker will stop now."
elif [[ "$DOCKER" == "1" ]]; then
    echo "Services are still running in Docker. Stop them with: docker compose down"
else
    echo "Services are still running. Stop them with: scripts/stop.sh"
fi
echo "============================================================"
