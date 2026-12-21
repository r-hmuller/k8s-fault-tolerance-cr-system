#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

K8S_MINOR="v1.37"
WORKER_IP="10.10.1.31"
REG_ADDR="10.10.1.20:5000"

echo "=== [Worker1] 1. OS Prerequisites & Dedicated NVMe Storage ==="
sudo swapoff -a
sudo sed -i.bak '/\bswap\b/s/^/#/' /etc/fstab

cat <<'EOF' | sudo tee /etc/modules-load.d/k8s.conf
overlay
br_netfilter
EOF
sudo modprobe overlay
sudo modprobe br_netfilter

cat <<'EOF' | sudo tee /etc/sysctl.d/99-kubernetes-cri.conf
net.bridge.bridge-nf-call-iptables  = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward                 = 1
EOF
sudo sysctl --system >/dev/null

sudo apt-get update -y
sudo apt-get install -y \
  apt-transport-https ca-certificates curl gnupg lsb-release \
  software-properties-common gdisk jq socat conntrack ebtables ethtool \
  buildah skopeo

# Allocate free ~166 GB NVMe space on /dev/nvme0n1p4 for containers, checkpoints & FAISS datasets
if [ ! -b /dev/nvme0n1p4 ]; then
  sudo sgdisk -n 4:0:0 -t 4:8300 /dev/nvme0n1 || true
  sudo partprobe /dev/nvme0n1 || true
  sleep 2
fi

sudo mkdir -p /mnt/nvme
if [ -b /dev/nvme0n1p4 ] && ! mountpoint -q /mnt/nvme; then
  sudo mkfs.ext4 -F /dev/nvme0n1p4
  sudo mount /dev/nvme0n1p4 /mnt/nvme
  grep -q '/mnt/nvme' /etc/fstab || echo '/dev/nvme0n1p4 /mnt/nvme ext4 defaults,noatime 0 2' | sudo tee -a /etc/fstab
fi

sudo mkdir -p /mnt/nvme/containers /mnt/nvme/checkpoints /mnt/nvme/datasets /var/lib/containers /var/lib/kubelet/checkpoints
sudo chown "$(id -u):$(id -g)" /mnt/nvme/datasets
if ! mountpoint -q /var/lib/containers; then
  sudo mount --bind /mnt/nvme/containers /var/lib/containers
  grep -q '/var/lib/containers' /etc/fstab || echo '/mnt/nvme/containers /var/lib/containers none bind 0 0' | sudo tee -a /etc/fstab
fi
if ! mountpoint -q /var/lib/kubelet/checkpoints; then
  sudo mount --bind /mnt/nvme/checkpoints /var/lib/kubelet/checkpoints
  grep -q '/var/lib/kubelet/checkpoints' /etc/fstab || echo '/mnt/nvme/checkpoints /var/lib/kubelet/checkpoints none bind 0 0' | sudo tee -a /etc/fstab
fi
df -h /mnt/nvme

echo "=== [Worker1] 2. Installing CRIU 4.3 ==="
sudo add-apt-repository -y ppa:criu/ppa
sudo apt-get update -y
sudo apt-get install -y criu
criu --version
sudo criu check

echo "=== [Worker1] 3. Installing CRI-O ${K8S_MINOR} & Kubernetes ${K8S_MINOR} ==="
sudo mkdir -p /etc/apt/keyrings
curl -fsSL "https://download.opensuse.org/repositories/isv:/cri-o:/stable:/${K8S_MINOR}/deb/Release.key" \
  | sudo gpg --batch --yes --dearmor -o /etc/apt/keyrings/cri-o-apt-keyring.gpg
echo "deb [signed-by=/etc/apt/keyrings/cri-o-apt-keyring.gpg] https://download.opensuse.org/repositories/isv:/cri-o:/stable:/${K8S_MINOR}/deb/ /" \
  | sudo tee /etc/apt/sources.list.d/cri-o.list

curl -fsSL "https://pkgs.k8s.io/core:/stable:/${K8S_MINOR}/deb/Release.key" \
  | sudo gpg --batch --yes --dearmor -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/${K8S_MINOR}/deb/ /" \
  | sudo tee /etc/apt/sources.list.d/kubernetes.list

sudo apt-get update -y
sudo apt-get install -y cri-o runc kubelet kubeadm kubectl cri-tools
sudo apt-mark hold kubelet kubeadm kubectl

sudo rm -f /etc/cni/net.d/*crio*.conflist /etc/cni/net.d/*crio*.conf || true

sudo mkdir -p /etc/crio/crio.conf.d /etc/containers/registries.conf.d
cat <<'EOF' | sudo tee /etc/crio/crio.conf.d/99-criu.conf
[crio.image]
signature_policy = ""

[crio.runtime]
default_runtime = "crun"
cgroup_manager = "systemd"
drop_infra_ctr = false

[crio.checkpoint_restore]
container_level_enabled = "checkpoint_restore"

[crio.network]
network_dir = "/etc/cni/net.d/"
plugin_dirs = ["/opt/cni/bin/", "/usr/lib/cni/", "/usr/libexec/cni/", "/usr/libexec/crio/cni/"]
EOF

cat <<EOF | sudo tee /etc/containers/registries.conf.d/10-local-registry.conf
[[registry]]
location = "${REG_ADDR}"
insecure = true
EOF

cat <<'EOF' | sudo tee /etc/crictl.yaml
runtime-endpoint: unix:///var/run/crio/crio.sock
image-endpoint: unix:///var/run/crio/crio.sock
timeout: 10
debug: false
EOF

echo "KUBELET_EXTRA_ARGS=--node-ip=${WORKER_IP}" | sudo tee /etc/default/kubelet

sudo systemctl daemon-reload
sudo systemctl enable --now crio
sudo systemctl restart crio
sudo systemctl enable kubelet

echo "=== [Worker1] Verifying versions ==="
criu --version | head -n 1
crio --version | head -n 1
/usr/libexec/crio/crun --version | head -n 5
kubelet --version
echo "=== [Worker1] Ready for kubeadm join! ==="
