# FAISS + MS MARCO Passage (8.84M) Stateful C/R Benchmark

Reproducibility package for the stateful **FAISS (`IndexHNSWFlat`, `M=32, efC=64`)** vector ingestion benchmark over **MS MARCO Passage (`8,841,823` passages, `intfloat/e5-large-v2` `1024d`, `36.61 GiB` peak RSS)** running on vanilla **Kubernetes v1.37.4 + CRI-O v1.37.5 + CRIU v4.3** with `interceptor-grpc` (`K8sPodDetector`) and `k8s-cr-daemon` (`oci-streaming-go`).

---

## Directory Layout

- [`app/`](./app/) — Generic HTTP vector search microservice (`server.py`, `Containerfile`), standalone HTTP ingestion/verification client (`client.py`), and Kubernetes deployment manifest with `RECOVERY_DETECTOR_MODE=k8s` + RBAC (`deploy_option2_full_k8s.yaml`).
- [`configs/`](./configs/) — CloudLab 3-node bare-metal profile (`cloudlab-profile-3nodes.py`), CRI-O 1.37 C/R config (`99-criu.conf`), `kubeadm-config.yaml`, and `kubelet-checkpoint-rbac.yaml`.
- [`scripts/cluster-setup/`](./scripts/cluster-setup/) — Provisioning scripts for the 3-node cluster (`registry`, `cp`, `worker1`).
- [`scripts/reproducibility/`](./scripts/reproducibility/) — Dataset preparation, build/deploy, campaign runners (`S1`–`S4` across failure points), and figure generation (`generate_plots.py`, `generate_single_plots.py`).

---

## Quick Reproduction Steps

1. **Provision 3-node cluster** (CloudLab Utah: `cp`, `registry`, `worker1` bare-metal `m510` on 10GbE LAN) using `configs/cloudlab-profile-3nodes.py` and `scripts/cluster-setup/04..06*.sh`.
2. **Prepare MS MARCO `e5-large-v2` embeddings** (`33.73 GiB`, downloaded from `AbedGarra/msmarco-indexes` on Hugging Face) on `worker1`:
   ```bash
   ./scripts/reproducibility/01-prepare-dataset.sh
   ```
3. **Build and deploy `k8s-cr-daemon`, `interceptor-grpc`, and `faiss-http:v2`**:
   ```bash
   ./scripts/reproducibility/02-build-and-deploy-components.sh
   ```
4. **Start `k8s-cr-daemon` on `worker1`** (with Young's optimal interval `I = 778 s` for $M = 1\text{ h}$ and `?timeout=300`):
   ```bash
   ./scripts/reproducibility/start_daemon_worker.sh
   ```
5. **Run the evaluation campaigns (`S1`, `S2`, `S3`, `S4` at `30.5%`, `50.9%`, `80.3%`)**:
   ```bash
   ./scripts/reproducibility/run_v2_k8s_campaign.sh
   ./scripts/reproducibility/run_v2_fail_points.sh
   ```
   Every run verifies bit-exact state integrity externally via `POST /search` (`100` queries, `k = 10`, `top_k_ids_sha256`).
