#!/usr/bin/env bash
# Creates the local kind cluster with Istio, builds local images, and installs FuseFlow.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
TLS_DIR="$RUN_DIR/tls"
BIN_DIR="$RUN_DIR/bin"
KIND_CLUSTER="${FUSEFLOW_KIND_CLUSTER:-fuseflow}"
ISTIO_VERSION="${ISTIO_VERSION:-1.32.2}"
ISTIO_NAMESPACE="${ISTIO_NAMESPACE:-istio-system}"
RELEASE="${FUSEFLOW_RELEASE:-fuseflow}"
NAMESPACE="${FUSEFLOW_NAMESPACE:-fuseflow}"

if [[ -f "$ROOT/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source "$ROOT/.env"
    set +a
fi

DB_URL="${FUSEFLOW_DB_URL:-jdbc:postgresql://postgres:5432/fuseflow_metadata}"
DB_USER="${FUSEFLOW_DB_USER:-fuseflow}"
DB_PASSWORD="${FUSEFLOW_DB_PASSWORD:-fuseflow}"
JWT_SECRET="${FUSEFLOW_JWT_SECRET:-local-dev-jwt-secret-change-me-0123456789abcdef}"
BOOTSTRAP_ADMIN_USERNAME="${FUSEFLOW_BOOTSTRAP_ADMIN_USERNAME:-admin}"
BOOTSTRAP_ADMIN_PASSWORD="${FUSEFLOW_BOOTSTRAP_ADMIN_PASSWORD:-change-me}"
INTERNAL_API_KEY="${FUSEFLOW_INTERNAL_API_KEY:-fsk_local_internal_worker_key_change_me}"

mkdir -p "$RUN_DIR" "$TLS_DIR" "$BIN_DIR"

for tool in docker kind kubectl helm openssl; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "Missing required tool: $tool" >&2
        exit 1
    fi
done

ensure_istioctl() {
    if command -v istioctl >/dev/null 2>&1; then
        ISTIOCTL="$(command -v istioctl)"
        return
    fi
    ISTIOCTL="$BIN_DIR/istioctl"
    if [[ -x "$ISTIOCTL" ]]; then
        return
    fi
    local os arch asset url tmp
    case "$(uname -s)" in
        Darwin) os=osx ;;
        Linux) os=linux ;;
        *) echo "Unsupported OS for istioctl download" >&2; exit 1 ;;
    esac
    case "$(uname -m)" in
        x86_64|amd64) arch=amd64 ;;
        arm64|aarch64) arch=arm64 ;;
        *) echo "Unsupported architecture for istioctl download" >&2; exit 1 ;;
    esac
    asset="istioctl-${ISTIO_VERSION}-${os}.tar.gz"
    if [[ "$os" == "linux" ]]; then
        asset="istioctl-${ISTIO_VERSION}-linux-${arch}.tar.gz"
    fi
    url="https://github.com/istio/istio/releases/download/${ISTIO_VERSION}/${asset}"
    tmp="$BIN_DIR/istioctl-download.tar.gz"
    echo "Downloading istioctl ${ISTIO_VERSION} from ${url}"
    curl -fsSL -o "$tmp" "$url"
    tar -xzf "$tmp" -C "$BIN_DIR" istioctl
    chmod +x "$ISTIOCTL"
    rm -f "$tmp"
}

ensure_istioctl

if ! kind get clusters | grep -qx "$KIND_CLUSTER"; then
    kind create cluster --config "$ROOT/deploy/kind/cluster.yaml" --name "$KIND_CLUSTER"
fi

echo "Installing Istio ${ISTIO_VERSION}"
"$ISTIOCTL" install -y -f "$ROOT/deploy/istio/istio-operator.yaml"
kubectl -n "$ISTIO_NAMESPACE" rollout status deployment/istiod --timeout=180s
kubectl -n "$ISTIO_NAMESPACE" rollout status deployment/istio-ingressgateway --timeout=180s

echo "Installing metrics-server"
kubectl apply -f "$ROOT/deploy/kind/metrics-server.yaml"
kubectl -n kube-system rollout status deployment/metrics-server --timeout=180s
kubectl wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=180s

GIT_COMMIT="$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo local)"
for service in api history matching internal-worker migrate dashboard; do
    echo "Building fuseflow-${service}:local"
    docker build \
        --build-arg VERSION=local \
        --build-arg GIT_COMMIT="$GIT_COMMIT" \
        -f "$ROOT/Dockerfile.${service}" \
        -t "fuseflow-${service}:local" \
        "$ROOT"
    kind load docker-image "fuseflow-${service}:local" --name "$KIND_CLUSTER"
done

kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
kubectl label namespace "$NAMESPACE" istio-injection=enabled --overwrite

kubectl -n "$NAMESPACE" create secret generic fuseflow-secrets \
    --from-literal=db-username="$DB_USER" \
    --from-literal=db-password="$DB_PASSWORD" \
    --from-literal=jwt-secret="$JWT_SECRET" \
    --from-literal=bootstrap-admin-username="$BOOTSTRAP_ADMIN_USERNAME" \
    --from-literal=bootstrap-admin-password="$BOOTSTRAP_ADMIN_PASSWORD" \
    --from-literal=internal-api-key="$INTERNAL_API_KEY" \
    --dry-run=client -o yaml | kubectl apply -f -

kubectl apply -f "$ROOT/deploy/kind/postgres.yaml"
kubectl -n "$NAMESPACE" rollout status deployment/postgres --timeout=180s

if [[ ! -f "$TLS_DIR/tls.crt" || ! -f "$TLS_DIR/tls.key" ]]; then
    openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
        -keyout "$TLS_DIR/tls.key" \
        -out "$TLS_DIR/tls.crt" \
        -subj "/CN=fuseflow.local" \
        -addext "subjectAltName=DNS:console.fuseflow,DNS:api.fuseflow,DNS:localhost,IP:127.0.0.1"
fi
for ns in "$NAMESPACE" "$ISTIO_NAMESPACE"; do
    kubectl -n "$ns" create secret tls fuseflow-ingress-cert \
        --cert="$TLS_DIR/tls.crt" \
        --key="$TLS_DIR/tls.key" \
        --dry-run=client -o yaml | kubectl apply -f -
done

for file in peer-authentication.yaml authorization-policies.yaml gateway.yaml \
    virtual-services.yaml destination-rules.yaml service-entry-postgres.yaml; do
    kubectl apply -f "$ROOT/deploy/istio/$file"
done

echo "Installing Helm release ${RELEASE}"
existing_release=0
if helm status "$RELEASE" -n "$NAMESPACE" >/dev/null 2>&1; then
    existing_release=1
fi
helm upgrade --install "$RELEASE" "$ROOT/deploy/helm/fuseflow" \
    -n "$NAMESPACE" \
    -f "$ROOT/deploy/values-local-k8s.yaml" \
    --wait \
    --timeout 8m
if [[ "$existing_release" == "1" ]]; then
    kubectl -n "$NAMESPACE" rollout restart \
        deployment/fuseflow-api \
        deployment/fuseflow-internal-worker \
        deployment/fuseflow-dashboard \
        statefulset/fuseflow-history \
        statefulset/fuseflow-matching >/dev/null
fi

kubectl -n "$NAMESPACE" rollout status deployment/fuseflow-api --timeout=300s
kubectl -n "$NAMESPACE" rollout status deployment/fuseflow-internal-worker --timeout=300s
kubectl -n "$NAMESPACE" rollout status statefulset/fuseflow-history --timeout=300s
kubectl -n "$NAMESPACE" rollout status statefulset/fuseflow-matching --timeout=300s
kubectl -n "$NAMESPACE" rollout status deployment/fuseflow-dashboard --timeout=300s

cat <<EOF
Kind cluster is ready.
Add these hosts entries or use scripts/kind-test.sh:
  127.0.0.1 console.fuseflow api.fuseflow
Ingress:
  https://console.fuseflow:18443  (TLS cert: $TLS_DIR/tls.crt)
  http://console.fuseflow:18080   (redirects to HTTPS)
EOF
