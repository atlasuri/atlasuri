#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${EVENTO_KIND_CLUSTER:-evento-dev}"
IMAGE_TAG="${EVENTO_IMAGE_TAG:-evento:dev}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: Required command '$1' was not found in PATH." >&2
    exit 1
  fi
}

require_cmd podman
require_cmd kind
require_cmd kubectl

ROOTLESS="$(podman info --format '{{.Host.Security.Rootless}}' 2>/dev/null || echo unknown)"
if [ "${ROOTLESS}" = "true" ]; then
  cat >&2 <<'EOF'
ERROR: Active Podman connection is rootless, which cannot run kind multi-node / Port forwarding cleanly.
WARNING: Do NOT convert podman-machine-default to --rootful in place if you have existing containers in it.

Instead, create and switch to a dedicated rootful Podman machine:
  podman machine init evento-k8s --cpus 4 --memory 6144 --rootful
  podman machine stop podman-machine-default
  podman machine start evento-k8s
  podman system connection default evento-k8s-root

Then re-run:
  ./scripts/kind-up.sh
EOF
  exit 1
fi

export KIND_EXPERIMENTAL_PROVIDER=podman

if ! podman ps -a --format '{{.Names}}' | grep -qx "${CLUSTER_NAME}-control-plane"; then
  echo "==> Creating kind cluster '${CLUSTER_NAME}' with Podman provider..."
  kind create cluster --name "${CLUSTER_NAME}"
else
  echo "==> Reusing existing kind cluster '${CLUSTER_NAME}'."
  kubectl config use-context "kind-${CLUSTER_NAME}" >/dev/null
fi

echo "==> Building container image '${IMAGE_TAG}' from ${ROOT_DIR}..."
podman build -t "${IMAGE_TAG}" "${ROOT_DIR}"

EXPORT_TAG="${IMAGE_TAG}"
if [[ "${IMAGE_TAG}" != */* ]]; then
  # Containerd inside kind resolves unqualified 'repo:tag' images as 'docker.io/library/repo:tag',
  # whereas Podman tags short names as 'localhost/repo:tag'. Alias to docker.io/library/ before save.
  EXPORT_TAG="docker.io/library/${IMAGE_TAG}"
  podman tag "${IMAGE_TAG}" "${EXPORT_TAG}"
fi

TMP_ARCHIVE="$(mktemp -t evento-image-XXXXXX.tar)"
cleanup() {
  rm -f "${TMP_ARCHIVE}"
}
trap cleanup EXIT

echo "==> Exporting and loading '${EXPORT_TAG}' into kind cluster '${CLUSTER_NAME}'..."
podman save -o "${TMP_ARCHIVE}" "${EXPORT_TAG}"
kind load image-archive "${TMP_ARCHIVE}" --name "${CLUSTER_NAME}"

echo "==> Applying Kustomize overlay k8s/overlays/kind-local..."
kubectl apply -k "${ROOT_DIR}/k8s/overlays/kind-local"

echo "==> Rolling Evento Manager and Worker pods to pick up rebuilt '${IMAGE_TAG}'..."
kubectl -n evento rollout restart deployment/evento-manager deployment/evento-worker

echo "==> Waiting for deployments to become Ready..."
kubectl -n evento rollout status deployment/evento-postgres --timeout=180s
kubectl -n evento rollout status deployment/evento-sut --timeout=120s
kubectl -n evento rollout status deployment/evento-manager --timeout=180s
kubectl -n evento rollout status deployment/evento-worker --timeout=180s

echo "==> Cluster is Ready! Pods in namespace 'evento':"
kubectl -n evento get pods -o wide

cat <<'EOF'

Next steps:
  1. Run end-to-end verification + chaos drills:
       ./scripts/kind-smoke.sh
  2. Open Admin UI locally:
       kubectl -n evento port-forward svc/evento-manager 8080:8080
     Then visit http://127.0.0.1:8080 and open the Cluster or Data Sources tab.
  3. Optional Grafana observability:
       Import deploy/grafana/evento-dashboard.json and apply deploy/grafana/evento-alerts.yaml.
EOF
