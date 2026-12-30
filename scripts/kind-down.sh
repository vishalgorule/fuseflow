#!/usr/bin/env bash
# Deletes the local FuseFlow kind cluster.
set -euo pipefail

KIND_CLUSTER="${FUSEFLOW_KIND_CLUSTER:-fuseflow}"
if kind get clusters | grep -qx "$KIND_CLUSTER"; then
    kind delete cluster --name "$KIND_CLUSTER"
else
    echo "Kind cluster $KIND_CLUSTER does not exist."
fi
