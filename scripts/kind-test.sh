#!/usr/bin/env bash
# Runs smoke, mesh, rolling, failure, load, mixed, and HPA checks against the kind cluster.
# Usage: scripts/kind-test.sh [--all|--smoke|--mesh|--rolling|--failure|--load|--mixed|--hpa]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
TLS_DIR="$RUN_DIR/tls"
KIND_CLUSTER="${FUSEFLOW_KIND_CLUSTER:-fuseflow}"
NAMESPACE="${FUSEFLOW_NAMESPACE:-fuseflow}"
API_HOST="${FUSEFLOW_KIND_API_HOST:-console.fuseflow}"
API_PORT="${FUSEFLOW_KIND_HTTPS_PORT:-18443}"
BASE_URL="https://${API_HOST}:${API_PORT}"
HOSTS_FILE="$RUN_DIR/kind-hosts"
TRUSTSTORE="$TLS_DIR/truststore.p12"
TMP_BODY="$(mktemp)"
trap 'if [[ -n "${WORKER_PID:-}" ]]; then kill "$WORKER_PID" 2>/dev/null || true; fi; rm -f "$TMP_BODY"' EXIT

if [[ -f "$ROOT/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source "$ROOT/.env"
    set +a
fi

ADMIN_USER="${FUSEFLOW_BOOTSTRAP_ADMIN_USERNAME:-admin}"
ADMIN_PASS="${FUSEFLOW_BOOTSTRAP_ADMIN_PASSWORD:-change-me}"
INTERNAL_API_KEY="${FUSEFLOW_INTERNAL_API_KEY:-fsk_local_internal_worker_key_change_me}"

MODE="${1:---all}"
if [[ "$MODE" != "--all" && "$MODE" != "--smoke" && "$MODE" != "--mesh" && "$MODE" != "--rolling" \
    && "$MODE" != "--failure" && "$MODE" != "--load" && "$MODE" != "--mixed" \
    && "$MODE" != "--hpa" ]]; then
    echo "Usage: $0 [--all|--smoke|--mesh|--rolling|--failure|--load|--mixed|--hpa]" >&2
    exit 2
fi

for tool in kind kubectl curl openssl keytool; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "Missing required tool: $tool" >&2
        exit 1
    fi
done

if command -v istioctl >/dev/null 2>&1; then
    ISTIOCTL="$(command -v istioctl)"
elif [[ -x "$RUN_DIR/bin/istioctl" ]]; then
    ISTIOCTL="$RUN_DIR/bin/istioctl"
else
    echo "istioctl not found. Run scripts/kind-up.sh first." >&2
    exit 1
fi

if [[ ! -f "$TLS_DIR/tls.crt" ]]; then
    echo "TLS certificate not found. Run scripts/kind-up.sh first." >&2
    exit 1
fi
if [[ ! -f "$TRUSTSTORE" ]]; then
    keytool -importcert -noprompt -alias fuseflow \
        -file "$TLS_DIR/tls.crt" \
        -keystore "$TRUSTSTORE" \
        -storetype PKCS12 \
        -storepass changeit >/dev/null
fi
printf '127.0.0.1 %s api.fuseflow\n' "$API_HOST" > "$HOSTS_FILE"

TOKEN=""
OPEN_WF_ID=""
WORKER_PID=""

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

pass() {
    echo "PASS: $*"
}

# Calls the API through the ingress gateway. Sets HTTP_CODE and TMP_BODY.
curl_api() {
    local method="$1" path="$2" body="${3:-}"
    local args=(-sS -o "$TMP_BODY" -w "%{http_code}"
        --resolve "${API_HOST}:${API_PORT}:127.0.0.1"
        --cacert "$TLS_DIR/tls.crt"
        -X "$method")
    if [[ -n "${TOKEN:-}" ]]; then
        args+=(-H "Authorization: Bearer $TOKEN")
    fi
    if [[ -n "$body" ]]; then
        args+=(-H "Content-Type: application/json" -d "$body")
    fi
    args+=("${BASE_URL}${path}")
    curl "${args[@]}" 2>/dev/null || echo "000"
}

login() {
    TOKEN=""
    HTTP_CODE="$(curl_api POST /v1/auth/login \
        "{\"username\":\"${ADMIN_USER}\",\"password\":\"${ADMIN_PASS}\"}")"
    if [[ "$HTTP_CODE" != "200" ]]; then
        echo "Login failed with HTTP ${HTTP_CODE}: $(cat "$TMP_BODY")" >&2
        exit 1
    fi
    TOKEN="$(sed -n 's/.*"accessToken":"\([^"]*\)".*/\1/p' "$TMP_BODY")"
    if [[ -z "$TOKEN" ]]; then
        fail "Login response has no accessToken"
    fi
}

ensure_namespace() {
    HTTP_CODE="$(curl_api POST /v1/admin/namespaces \
        '{"name":"orders","retentionDays":30,"apiRateLimitRps":100000,"taskQueueRateLimitOps":100000}')"
    if [[ "$HTTP_CODE" != "200" && "$HTTP_CODE" != "201" && "$HTTP_CODE" != "409" ]]; then
        fail "Namespace setup failed with HTTP ${HTTP_CODE}: $(cat "$TMP_BODY")"
    fi
}

start_workflow() {
    local workflow_id="$1"
    HTTP_CODE="$(curl_api POST /v1/namespaces/orders/executions \
        "{\"workflowId\":\"${workflow_id}\",\"workflowType\":\"SmokeWorkflow\",\"taskQueue\":\"orders\",\"requestId\":\"req-${workflow_id}\",\"input\":{\"value\":1}}")"
    if [[ "$HTTP_CODE" != "200" ]]; then
        fail "Start workflow ${workflow_id} failed with HTTP ${HTTP_CODE}: $(cat "$TMP_BODY")"
    fi
}

ensure_open_workflow() {
    if [[ -n "$OPEN_WF_ID" ]]; then
        return
    fi
    OPEN_WF_ID="k8s-open-$(date +%s)-$$"
    start_workflow "$OPEN_WF_ID"
    pass "Started open workflow ${OPEN_WF_ID}"
}

run_smoke() {
    echo "== Smoke through Istio ingress =="
    TOKEN=""
    HTTP_CODE="$(curl_api GET /v1/auth/me)"
    if [[ "$HTTP_CODE" != "401" ]]; then
        fail "Expected 401 for unauthenticated /v1/auth/me, got ${HTTP_CODE}"
    fi
    pass "Unauthenticated request reaches API and is rejected with 401 (not 403)"

    local dash_code
    dash_code="$(curl -sS -o "$TMP_BODY" -w "%{http_code}" \
        --resolve "${API_HOST}:${API_PORT}:127.0.0.1" \
        --cacert "$TLS_DIR/tls.crt" "${BASE_URL}/healthz" 2>/dev/null || true)"
    if [[ "$dash_code" != "200" ]] || ! grep -q "ok" "$TMP_BODY"; then
        fail "Dashboard health check failed: HTTP ${dash_code}"
    fi
    dash_code="$(curl -sS -o "$TMP_BODY" -w "%{http_code}" \
        --resolve "${API_HOST}:${API_PORT}:127.0.0.1" \
        --cacert "$TLS_DIR/tls.crt" "${BASE_URL}/workflows" 2>/dev/null || true)"
    if [[ "$dash_code" != "200" ]] || ! grep -q "FuseFlow Dashboard" "$TMP_BODY"; then
        fail "Dashboard SPA route failed: HTTP ${dash_code}"
    fi
    pass "Dashboard is served through ingress with SPA fallback"

    login
    pass "Admin login through ingress returned a bearer token"

    ensure_namespace
    pass "Namespace orders exists"

    local workflow_id="k8s-smoke-$(date +%s)-$$"
    start_workflow "$workflow_id"
    pass "Started workflow ${workflow_id}"

    HTTP_CODE="$(curl_api GET "/v1/namespaces/orders/executions/${workflow_id}")"
    if [[ "$HTTP_CODE" != "200" ]]; then
        fail "Describe failed with HTTP ${HTTP_CODE}"
    fi
    if ! grep -q '"status"' "$TMP_BODY"; then
        fail "Describe response has no status"
    fi
    pass "Describe returned execution state"

    HTTP_CODE="$(curl_api GET "/v1/namespaces/orders/executions/${workflow_id}/history")"
    if [[ "$HTTP_CODE" != "200" ]] || ! grep -q "WorkflowExecutionStarted" "$TMP_BODY"; then
        fail "History check failed: HTTP ${HTTP_CODE}"
    fi
    pass "History contains WorkflowExecutionStarted"

    HTTP_CODE="$(curl_api POST "/v1/namespaces/orders/executions/${workflow_id}/cancel" \
        '{"reason":"kind smoke"}')"
    if [[ "$HTTP_CODE" != "200" ]]; then
        fail "Cancel failed with HTTP ${HTTP_CODE}: $(cat "$TMP_BODY")"
    fi
    local seen=0
    for _ in 1 2 3 4 5 6 7 8 9 10; do
        HTTP_CODE="$(curl_api GET "/v1/namespaces/orders/executions/${workflow_id}")"
        if [[ "$HTTP_CODE" == "200" ]] && grep -q '"cancelRequested":true' "$TMP_BODY"; then
            seen=1
            break
        fi
        sleep 1
    done
    if [[ "$seen" != "1" ]]; then
        fail "Cancel request was not visible in describe"
    fi
    pass "Cancel request recorded on workflow"

    HTTP_CODE="$(curl_api POST "/v1/namespaces/orders/executions/${workflow_id}/terminate" \
        '{"reason":"kind smoke cleanup"}')"
    if [[ "$HTTP_CODE" != "200" ]]; then
        fail "Terminate failed with HTTP ${HTTP_CODE}: $(cat "$TMP_BODY")"
    fi
    pass "Terminate accepted"
    ensure_open_workflow
}

run_mesh() {
    echo "== Istio mesh policy =="
    local mode
    mode="$(kubectl get peerauthentication fuseflow-strict -n "$NAMESPACE" -o jsonpath='{.spec.mtls.mode}')"
    if [[ "$mode" != "STRICT" ]]; then
        fail "PeerAuthentication mode is ${mode}, expected STRICT"
    fi
    pass "PeerAuthentication is STRICT"

    for policy in default-deny allow-ingress-to-api allow-to-history allow-to-matching; do
        if ! kubectl get authorizationpolicy "$policy" -n "$NAMESPACE" >/dev/null 2>&1; then
            fail "Missing AuthorizationPolicy ${policy}"
        fi
    done
    pass "Default-deny and allow AuthorizationPolicies exist"

    local pod
    for pod in $(kubectl get pods -n "$NAMESPACE" \
        -l app.kubernetes.io/part-of=fuseflow \
        --field-selector=status.phase=Running \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'); do
        local containers
        containers="$(kubectl get pod "$pod" -n "$NAMESPACE" \
            -o jsonpath='{range .spec.containers[*]}{.name}{" "}{end}{range .spec.initContainers[*]}{.name}{" "}{end}')"
        if ! echo "$containers" | grep -q "istio-proxy"; then
            fail "Pod ${pod} has no istio-proxy sidecar: ${containers}"
        fi
    done
    pass "All FuseFlow pods have an istio-proxy sidecar"

    local api_pod
    api_pod="$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=fuseflow-api \
        -o jsonpath='{.items[0].metadata.name}')"
    "$ISTIOCTL" x describe pod "$api_pod" -n "$NAMESPACE" > "$RUN_DIR/istio-describe-api.txt"
    echo "istioctl x describe output saved to $RUN_DIR/istio-describe-api.txt"

    kubectl delete pod mesh-probe -n "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true
    kubectl run mesh-probe -n "$NAMESPACE" \
        --image=fuseflow-api:local \
        --image-pull-policy=IfNotPresent \
        --labels=app=mesh-probe \
        --restart=Never \
        --command -- /bin/bash -c 'sleep 600' >/dev/null
    kubectl wait --for=condition=Ready pod/mesh-probe -n "$NAMESPACE" --timeout=120s >/dev/null
    local containers
    containers="$(kubectl get pod mesh-probe -n "$NAMESPACE" \
        -o jsonpath='{range .spec.containers[*]}{.name}{" "}{end}{range .spec.initContainers[*]}{.name}{" "}{end}')"
    if ! echo "$containers" | grep -q "istio-proxy"; then
        fail "Probe pod has no istio-proxy sidecar: ${containers}"
    fi
    local probe_status
    probe_status="$(kubectl exec -n "$NAMESPACE" mesh-probe -c mesh-probe -- /bin/bash -c \
        'exec 3<>/dev/tcp/fuseflow-api/8080; printf "GET /v1/auth/me HTTP/1.1\r\nHost: fuseflow-api\r\nConnection: close\r\n\r\n" >&3; IFS= read -r line <&3; printf "%s" "$line"' 2>/dev/null || true)"
    echo "Denied probe response: ${probe_status}"
    if [[ "$probe_status" != *"403"* ]]; then
        fail "Default service account probe was not denied with 403: ${probe_status}"
    fi
    pass "Probe pod using service account default is denied with 403"
    kubectl delete pod mesh-probe -n "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true
}

rolling_probe() {
    local output_file="$1" duration_seconds="$2"
    : > "$output_file"
    local end=$(( $(date +%s) + duration_seconds ))
    local code
    while [[ $(date +%s) -lt $end ]]; do
        code="$(curl_api GET "/v1/namespaces/orders/executions/${OPEN_WF_ID}")"
        echo "$code" >> "$output_file"
        sleep 0.1
    done
}

run_rolling() {
    echo "== Rolling deploy =="
    login
    ensure_namespace
    ensure_open_workflow

    local log="$RUN_DIR/kind-rolling-api.log"
    rolling_probe "$log" 35 &
    local probe_pid=$!
    kubectl rollout restart deployment/fuseflow-api -n "$NAMESPACE" >/dev/null
    kubectl rollout status deployment/fuseflow-api -n "$NAMESPACE" --timeout=240s >/dev/null
    wait "$probe_pid"
    local bad
    bad="$( (grep -v '^200$' "$log" || true) | wc -l | tr -d ' ')"
    echo "API rolling requests=$(wc -l < "$log" | tr -d ' ') non_200=${bad}"
    if [[ "$bad" != "0" ]]; then
        sort "$log" | uniq -c | tr '\n' ' '; echo
        fail "API rolling restart produced failed requests"
    fi
    pass "API rolling restart served every probe request with HTTP 200"

    local log_h="$RUN_DIR/kind-rolling-history.log"
    rolling_probe "$log_h" 35 &
    probe_pid=$!
    kubectl rollout restart statefulset/fuseflow-history -n "$NAMESPACE" >/dev/null
    kubectl rollout status statefulset/fuseflow-history -n "$NAMESPACE" --timeout=300s >/dev/null
    wait "$probe_pid"
    bad="$( (grep -v '^200$' "$log_h" || true) | wc -l | tr -d ' ')"
    echo "History rolling requests=$(wc -l < "$log_h" | tr -d ' ') non_200=${bad}"
    if [[ "$bad" != "0" ]]; then
        sort "$log_h" | uniq -c | tr '\n' ' '; echo
        fail "History rolling restart produced failed requests"
    fi
    pass "History rolling restart served every probe request with HTTP 200"

    local log_m="$RUN_DIR/kind-rolling-matching.log"
    rolling_probe "$log_m" 35 &
    probe_pid=$!
    kubectl rollout restart statefulset/fuseflow-matching -n "$NAMESPACE" >/dev/null
    kubectl rollout status statefulset/fuseflow-matching -n "$NAMESPACE" --timeout=300s >/dev/null
    wait "$probe_pid"
    bad="$( (grep -v '^200$' "$log_m" || true) | wc -l | tr -d ' ')"
    echo "Matching rolling requests=$(wc -l < "$log_m" | tr -d ' ') non_200=${bad}"
    if [[ "$bad" != "0" ]]; then
        sort "$log_m" | uniq -c | tr '\n' ' '; echo
        fail "Matching rolling restart produced failed requests"
    fi
    pass "Matching rolling restart served every probe request with HTTP 200"

    kubectl rollout restart deployment/fuseflow-internal-worker -n "$NAMESPACE" >/dev/null
    kubectl rollout status deployment/fuseflow-internal-worker -n "$NAMESPACE" --timeout=240s >/dev/null
    pass "Internal worker rolling restart completed"
}

wait_for_workflow() {
    local workflow_id="$1" attempts="$2"
    local code
    for _ in $(seq 1 "$attempts"); do
        code="$(curl_api GET "/v1/namespaces/orders/executions/${workflow_id}")"
        if [[ "$code" == "200" ]]; then
            return 0
        fi
        sleep 1
    done
    return 1
}

run_failure() {
    echo "== Pod failure recovery =="
    login
    ensure_namespace
    ensure_open_workflow

    local api_pod
    api_pod="$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=fuseflow-api \
        -o jsonpath='{.items[0].metadata.name}')"
    kubectl delete pod "$api_pod" -n "$NAMESPACE" --wait=false >/dev/null
    if ! wait_for_workflow "$OPEN_WF_ID" 60; then
        fail "API did not remain available after deleting ${api_pod}"
    fi
    kubectl rollout status deployment/fuseflow-api -n "$NAMESPACE" --timeout=180s >/dev/null
    pass "API stayed available after deleting pod ${api_pod}"

    local history_before
    history_before="$(curl_api GET "/v1/namespaces/orders/executions/${OPEN_WF_ID}/history")"
    [[ "$history_before" == "200" ]] || fail "History read before history pod delete failed"
    local events_before
    events_before="$(grep -o '"eventType"' "$TMP_BODY" | wc -l | tr -d ' ')"

    local history_pod matching_pod
    history_pod="$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=fuseflow-history \
        -o jsonpath='{.items[0].metadata.name}')"
    matching_pod="$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=fuseflow-matching \
        -o jsonpath='{.items[0].metadata.name}')"
    kubectl delete pod "$history_pod" "$matching_pod" -n "$NAMESPACE" --wait=false >/dev/null
    if ! wait_for_workflow "$OPEN_WF_ID" 60; then
        fail "Workflow did not become readable after deleting history/matching pods"
    fi
    kubectl rollout status statefulset/fuseflow-history -n "$NAMESPACE" --timeout=300s >/dev/null
    kubectl rollout status statefulset/fuseflow-matching -n "$NAMESPACE" --timeout=300s >/dev/null
    local history_after
    history_after="$(curl_api GET "/v1/namespaces/orders/executions/${OPEN_WF_ID}/history")"
    [[ "$history_after" == "200" ]] || fail "History read after pod recovery failed"
    local events_after
    events_after="$(grep -o '"eventType"' "$TMP_BODY" | wc -l | tr -d ' ')"
    if [[ "$events_after" -lt "$events_before" ]]; then
        fail "History event count dropped from ${events_before} to ${events_after}"
    fi
    pass "History and matching recovered after pod deletion with history intact (${events_after} events)"

    kubectl drain fuseflow-worker --ignore-daemonsets --delete-emptydir-data --force --timeout=180s >/dev/null
    kubectl uncordon fuseflow-worker >/dev/null
    kubectl rollout status deployment/fuseflow-api -n "$NAMESPACE" --timeout=240s >/dev/null
    kubectl rollout status statefulset/fuseflow-history -n "$NAMESPACE" --timeout=300s >/dev/null
    kubectl rollout status statefulset/fuseflow-matching -n "$NAMESPACE" --timeout=300s >/dev/null
    kubectl rollout status deployment/fuseflow-internal-worker -n "$NAMESPACE" --timeout=240s >/dev/null
    if ! wait_for_workflow "$OPEN_WF_ID" 60; then
        fail "Workflow not readable after draining fuseflow-worker"
    fi
    pass "Node drain and uncordon recovered all workloads"
}

run_load() {
    echo "== Load smoke through Istio ingress =="
    login
    FUSEFLOW_API_TOKEN="$TOKEN" java \
        -Djdk.net.hosts.file="$HOSTS_FILE" \
        -Djavax.net.ssl.trustStore="$TRUSTSTORE" \
        -Djavax.net.ssl.trustStoreType=PKCS12 \
        -Djavax.net.ssl.trustStorePassword=changeit \
        "$ROOT/scripts/LoadSmoke.java" \
        "$BASE_URL" "k8s-load" 500 32 | tee "$RUN_DIR/kind-load-smoke.txt"
    if ! grep -q "errors=0" "$RUN_DIR/kind-load-smoke.txt"; then
        fail "Kind load smoke reported errors"
    fi
    pass "Kind load smoke had zero errors"
}

run_mixed() {
    echo "== Mixed load through Istio ingress with example worker =="
    login
    local jar="$ROOT/fuseflow-example/target/fuseflow-example.jar"
    if [[ ! -f "$jar" ]]; then
        echo "Building fuseflow-example jar"
        (cd "$ROOT" && ./mvnw -q -pl fuseflow-example -am -DskipTests package)
    fi
    local worker_log="$RUN_DIR/kind-worker.log"
    local mixed_namespace="mixed-load"
    FUSEFLOW_ENDPOINT="https://api.fuseflow:${API_PORT}" \
    FUSEFLOW_API_KEY="$INTERNAL_API_KEY" \
    FUSEFLOW_NAMESPACE="$mixed_namespace" \
    FUSEFLOW_TASK_QUEUE="orders" \
    FUSEFLOW_WORKER_IDENTITY="k8s-example-worker" \
    JAVA_TOOL_OPTIONS="-Djdk.net.hosts.file=${HOSTS_FILE} -Djavax.net.ssl.trustStore=${TRUSTSTORE} -Djavax.net.ssl.trustStoreType=PKCS12 -Djavax.net.ssl.trustStorePassword=changeit" \
        java -jar "$jar" > "$worker_log" 2>&1 &
    WORKER_PID=$!
    sleep 4
    FUSEFLOW_API_TOKEN="$TOKEN" java \
        -Djdk.net.hosts.file="$HOSTS_FILE" \
        -Djavax.net.ssl.trustStore="$TRUSTSTORE" \
        -Djavax.net.ssl.trustStoreType=PKCS12 \
        -Djavax.net.ssl.trustStorePassword=changeit \
        "$ROOT/scripts/MixedLoad.java" \
        "$BASE_URL" "$mixed_namespace" 100 16 3 90 | tee "$RUN_DIR/kind-mixed-load.txt"
    kill "$WORKER_PID" 2>/dev/null || true
    wait "$WORKER_PID" 2>/dev/null || true
    WORKER_PID=""
    if ! grep -q "errors=0" "$RUN_DIR/kind-mixed-load.txt"; then
        echo "Worker log tail:" >&2
        tail -20 "$worker_log" >&2
        fail "Kind mixed load reported errors"
    fi
    pass "Kind mixed load had zero errors"
}

run_hpa() {
    echo "== API HPA scaling with metrics-server =="
    login
    if ! kubectl get apiservice v1beta1.metrics.k8s.io >/dev/null 2>&1; then
        fail "metrics-server is not installed. Run scripts/kind-up.sh first."
    fi
    local metrics_ready=0
    for _ in $(seq 1 45); do
        if kubectl top nodes >/dev/null 2>&1; then
            metrics_ready=1
            break
        fi
        sleep 2
    done
    if [[ "$metrics_ready" != "1" ]]; then
        fail "metrics-server did not return node metrics"
    fi
    pass "metrics-server returns node metrics"

    local min max before desired
    min="$(kubectl get hpa fuseflow-api -n "$NAMESPACE" -o jsonpath='{.spec.minReplicas}')"
    max="$(kubectl get hpa fuseflow-api -n "$NAMESPACE" -o jsonpath='{.spec.maxReplicas}')"
    before="$(kubectl get deployment fuseflow-api -n "$NAMESPACE" -o jsonpath='{.spec.replicas}')"
    if (( before >= max )); then
        echo "API already at max replicas ${before}; waiting for scale down before HPA test"
        for _ in $(seq 1 180); do
            before="$(kubectl get deployment fuseflow-api -n "$NAMESPACE" -o jsonpath='{.spec.replicas}')"
            if (( before < max )); then
                break
            fi
            sleep 2
        done
    fi
    echo "API HPA before load: replicas=${before} min=${min} max=${max}"

    FUSEFLOW_API_TOKEN="$TOKEN" java \
        -Djdk.net.hosts.file="$HOSTS_FILE" \
        -Djavax.net.ssl.trustStore="$TRUSTSTORE" \
        -Djavax.net.ssl.trustStoreType=PKCS12 \
        -Djavax.net.ssl.trustStorePassword=changeit \
        "$ROOT/scripts/LoadSmoke.java" \
        "$BASE_URL" "k8s-hpa" 6000 32 > "$RUN_DIR/kind-hpa-load.txt" 2>&1 &
    local load_pid=$!
    local scaled=0 current
    local deadline=$((SECONDS + 240))
    while (( SECONDS < deadline )); do
        desired="$(kubectl get hpa fuseflow-api -n "$NAMESPACE" -o jsonpath='{.status.desiredReplicas}' 2>/dev/null || echo 0)"
        current="$(kubectl get hpa fuseflow-api -n "$NAMESPACE" -o jsonpath='{.status.currentReplicas}' 2>/dev/null || echo 0)"
        if [[ -n "$desired" ]] && (( desired > before )); then
            scaled=1
            echo "API HPA scaled: desired=${desired} current=${current}"
            break
        fi
        sleep 2
    done
    wait "$load_pid" 2>/dev/null || true
    if [[ "$scaled" != "1" ]]; then
        kubectl get hpa fuseflow-api -n "$NAMESPACE" -o wide || true
        tail -20 "$RUN_DIR/kind-hpa-load.txt" 2>/dev/null || true
        fail "API HPA did not scale above ${before} replicas under load"
    fi
    if ! grep -q "errors=0" "$RUN_DIR/kind-hpa-load.txt"; then
        cat "$RUN_DIR/kind-hpa-load.txt"
        fail "HPA load run reported errors"
    fi
    pass "API HPA scaled above ${before} replicas under load with zero errors"
}

case "$MODE" in
    --smoke) run_smoke ;;
    --mesh) run_mesh ;;
    --rolling) run_rolling ;;
    --failure) run_failure ;;
    --load) run_load ;;
    --mixed) run_mixed ;;
    --hpa) run_hpa ;;
    --all)
        run_smoke
        run_mesh
        run_rolling
        run_failure
        run_load
        run_mixed
        ;;
esac
echo "Kind checks completed for mode ${MODE}."
