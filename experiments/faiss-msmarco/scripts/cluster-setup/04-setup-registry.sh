#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

echo "=== [Registry] 1. Allocating free NVMe space to /var/lib/registry ==="
sudo apt-get update -y
sudo apt-get install -y gdisk docker.io curl jq

if [ ! -b /dev/nvme0n1p4 ]; then
  sudo sgdisk -n 4:0:0 -t 4:8300 /dev/nvme0n1 || true
  sudo partprobe /dev/nvme0n1 || true
  sleep 2
fi

sudo mkdir -p /var/lib/registry
if [ -b /dev/nvme0n1p4 ] && ! mountpoint -q /var/lib/registry; then
  sudo mkfs.ext4 -F /dev/nvme0n1p4
  sudo mount /dev/nvme0n1p4 /var/lib/registry
  grep -q '/var/lib/registry' /etc/fstab || echo '/dev/nvme0n1p4 /var/lib/registry ext4 defaults,noatime 0 2' | sudo tee -a /etc/fstab
fi
df -h /var/lib/registry

echo "=== [Registry] 2. Starting Docker & OCI Registry on 10.10.1.20:5000 ==="
sudo systemctl enable --now docker
sudo docker rm -f oci-registry >/dev/null 2>&1 || true
sudo docker run -d \
  --name oci-registry \
  --restart=always \
  -p 10.10.1.20:5000:5000 \
  -v /var/lib/registry:/var/lib/registry \
  -e REGISTRY_STORAGE_DELETE_ENABLED=true \
  registry:2

sleep 3
echo "=== [Registry] 3. Verifying Registry API ==="
curl -fsS http://10.10.1.20:5000/v2/_catalog
echo ""
echo "=== [Registry] Ready! ==="
