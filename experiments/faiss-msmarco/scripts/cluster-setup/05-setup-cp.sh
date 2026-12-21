#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

K8S_MINOR="v1.37"
CP_IP="10.10.1.10"
REG_ADDR="10.10.1.20:5000"

echo "=== [CP] 1. OS Prerequisites (Swap, Modules, Sysctl) ==="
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

echo "=== [CP] 2. Installing CRI-O ${K8S_MINOR} & Kubernetes ${K8S_MINOR} ==="
sudo apt-get update -y
sudo apt-get install -y apt-transport-https ca-certificates curl gnupg jq socat conntrack ebtables ethtool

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
sudo apt-get install -y cri-o kubelet kubeadm kubectl cri-tools
sudo apt-mark hold kubelet kubeadm kubectl

sudo rm -f /etc/cni/net.d/*crio*.conflist /etc/cni/net.d/*crio*.conf || true

sudo mkdir -p /etc/crio/crio.conf.d /etc/containers/registries.conf.d
sudo cp -f /etc/crio/policy.json /etc/containers/policy.json
cat <<'EOF' | sudo tee /etc/crio/crio.conf.d/99-criu.conf
[crio.image]
signature_policy = ""

[crio.runtime]
default_runtime = "crun"
cgroup_manager = "systemd"
drop_infra_ctr = false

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

echo "KUBELET_EXTRA_ARGS=--node-ip=${CP_IP}" | sudo tee /etc/default/kubelet

sudo systemctl daemon-reload
sudo systemctl enable --now crio
sudo systemctl restart crio
sudo systemctl enable kubelet

echo "=== [CP] 3. Initializing Control Plane on ${CP_IP} ==="
cat <<EOF > /tmp/kubeadm-config.yaml
apiVersion: kubeadm.k8s.io/v1beta4
kind: InitConfiguration
localAPIEndpoint:
  advertiseAddress: "${CP_IP}"
  bindPort: 6443
nodeRegistration:
  criSocket: "unix:///var/run/crio/crio.sock"
  kubeletExtraArgs:
  - name: node-ip
    value: "${CP_IP}"
---
apiVersion: kubeadm.k8s.io/v1beta4
kind: ClusterConfiguration
networking:
  podSubnet: "192.168.0.0/16"
  serviceSubnet: "10.96.0.0/12"
---
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cgroupDriver: systemd
featureGates:
  ContainerCheckpoint: true
EOF

sudo kubeadm init --config /tmp/kubeadm-config.yaml

mkdir -p "$HOME/.kube"
sudo cp -f /etc/kubernetes/admin.conf "$HOME/.kube/config"
sudo chown "$(id -u):$(id -g)" "$HOME/.kube/config"

echo "=== [CP] 4. Installing Calico CNI (bound to 10.10.1.0/24 LAN) ==="
CALICO_VER=$(curl -fsSL https://api.github.com/repos/projectcalico/calico/releases/latest | jq -r '.tag_name // "v3.33.1"')
if ! curl -fsSLI "https://raw.githubusercontent.com/projectcalico/calico/${CALICO_VER}/manifests/calico.yaml" >/dev/null 2>&1; then
  CALICO_VER="v3.33.1"
fi
echo "Applying Calico ${CALICO_VER}..."
curl -fsSL "https://raw.githubusercontent.com/projectcalico/calico/${CALICO_VER}/manifests/calico.yaml" -o /tmp/calico.yaml
kubectl apply -f /tmp/calico.yaml
kubectl -n kube-system set env daemonset/calico-node IP_AUTODETECTION_METHOD=cidr=10.10.1.0/24

echo "=== [CP] 5. Applying KubeletFineGrainedAuthz RBAC for nodes/checkpoint ==="
cat <<'EOF' | kubectl apply -f -
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: kubelet-checkpoint-access
rules:
- apiGroups: [""]
  resources: ["nodes/checkpoint"]
  verbs: ["create"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: kubelet-checkpoint-access-apiserver
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: kubelet-checkpoint-access
subjects:
- apiGroup: rbac.authorization.k8s.io
  kind: User
  name: kube-apiserver-kubelet-client
EOF

kubectl wait --for=condition=Ready nodes --all --timeout=180s

echo "=== [CP] JOIN COMMAND ==="
kubeadm token create --print-join-command | tee /tmp/join_cmd.txt
echo "=== [CP] Ready! ==="
