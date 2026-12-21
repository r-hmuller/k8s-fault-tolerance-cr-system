#!/usr/bin/env bash
# Usage: bash start_daemon_worker.sh lvl1|lvl2 [tag]
set -euo pipefail

VER="${1:-lvl2}"
TAG="${2:-latest}"
BIN="/usr/local/bin/k8s-cr-daemon-${VER}"
if [ ! -x "${BIN}" ]; then
  echo "Binary not found: ${BIN}" >&2
  exit 1
fi

cat <<EOF | sudo tee /etc/systemd/system/k8s-cr-daemon.service >/dev/null
[Unit]
Description=k8s-cr-daemon (${VER})
After=network-online.target crio.service kubelet.service

[Service]
Type=simple
Environment="CR_DAEMON_KUBECONFIG_PATH=/etc/k8s-cr-daemon/admin.conf"
Environment="CR_DAEMON_KUBELET_API=127.0.0.1:10250"
Environment="CR_DAEMON_KUBELET_CERT=/etc/k8s-cr-daemon/pki/apiserver-kubelet-client.crt"
Environment="CR_DAEMON_KUBELET_KEY=/etc/k8s-cr-daemon/pki/apiserver-kubelet-client.key"
Environment="CR_DAEMON_KUBELET_CA=/etc/k8s-cr-daemon/pki/ca.crt"
Environment="CR_DAEMON_KUBELET_INSECURE_SKIP_VERIFY=true"
Environment="CR_DAEMON_GRPC_PORT=:50051"
Environment="CR_DAEMON_PRIVATE_REGISTRY_URL=10.10.1.20:5000"
Environment="CR_DAEMON_REGISTRY_TLS_VERIFY=false"
Environment="CR_DAEMON_REGISTRY_TAG=${TAG}"
Environment="CR_DAEMON_CHECKPOINT_TIMEOUT=300"
Environment="CR_DAEMON_CONTAINER_NAME=faiss"
Environment="CR_DAEMON_LABEL_SELECTOR=app=faiss-http"
Environment="CR_DAEMON_REPLY_TARGET=10.10.1.10:30051"
ExecStart=${BIN}
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now k8s-cr-daemon
sudo systemctl restart k8s-cr-daemon
sleep 2
sudo systemctl is-active k8s-cr-daemon
sudo journalctl -u k8s-cr-daemon --no-pager -n 10
