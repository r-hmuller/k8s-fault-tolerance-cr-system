#!/usr/bin/env bash
# Build and push container images (faiss-http:v1, interceptor-grpc:v1) and compile
# k8s-cr-daemon binaries (lvl1: opt/buildah-inplace-config, lvl2: opt/oci-streaming-go).
# Run from a machine with git, go, and buildah/docker access to REGISTRY (10.10.1.20:5000).
set -euo pipefail

REPO_DIR="${REPO_DIR:-/Users/rodrigomuller/Projetos/k8s-fault-tolerance-cr-system}"
PAPER_DIR="${PAPER_DIR:-/Users/rodrigomuller/Projetos/doutorado/artigo-llm}"
REGISTRY="${REGISTRY:-10.10.1.20:5000}"
OUT_BIN_DIR="${OUT_BIN_DIR:-/tmp/cr-binaries}"
mkdir -p "${OUT_BIN_DIR}"

echo "=== [1/4] Compile k8s-cr-daemon Level 1 (branch: opt/buildah-inplace-config) ==="
git -C "${REPO_DIR}" checkout opt/buildah-inplace-config
(cd "${REPO_DIR}/k8s-cr-daemon" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o "${OUT_BIN_DIR}/k8s-cr-daemon-lvl1" .)

echo "=== [2/4] Compile k8s-cr-daemon Level 2 (branch: main, includes oci-streaming-go + ?timeout=300) ==="
git -C "${REPO_DIR}" checkout main
(cd "${REPO_DIR}/k8s-cr-daemon" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o "${OUT_BIN_DIR}/k8s-cr-daemon-lvl2" .)

echo "=== [3/4] Build & push faiss-http:v2 (run on worker1 with buildah) ==="
echo "Run on worker1:"
echo "  buildah bud -t ${REGISTRY}/faiss-http:v2 -f ${PAPER_DIR}/experiments/faiss-http-service/Containerfile ${PAPER_DIR}/experiments/faiss-http-service"
echo "  buildah push --tls-verify=false ${REGISTRY}/faiss-http:v2"

echo "=== [4/4] Build & push interceptor-grpc:v1 (run on worker1 with buildah, repo root context) ==="
echo "Run on worker1:"
echo "  buildah bud -t ${REGISTRY}/interceptor-grpc:v1 -f ${REPO_DIR}/interceptor-grpc/Dockerfile ${REPO_DIR}"
echo "  buildah push --tls-verify=false ${REGISTRY}/interceptor-grpc:v1"

echo "Compiled daemon binaries in ${OUT_BIN_DIR}:"
ls -lh "${OUT_BIN_DIR}"
