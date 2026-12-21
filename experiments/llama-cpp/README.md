# llama.cpp (Qwen2.5-14B-Instruct Q8_0) Stateful KV-Cache C/R Benchmark

Reproducibility package for the unmodified **`llama.cpp` (`ghcr.io/ggml-org/llama.cpp:server`)** multi-turn long-context LLM serving benchmark (`12` turns, `12,393` cached tokens inside a `16,384`-token context window, `17.8 GiB` RSS, `--load-mode none`) running on vanilla **Kubernetes v1.37.4 + CRI-O v1.37.5 + CRIU v4.3** with `interceptor-grpc` (`K8sPodDetector`) and `k8s-cr-daemon` (`oci-streaming-go`).

## Files

- [`deploy_llama_k8s.yaml`](./deploy_llama_k8s.yaml) — Kubernetes Services, RBAC, and `interceptor-grpc` pod manifest (`RECOVERY_DETECTOR_MODE=k8s`, `CHECKPOINT_INTERVAL=749`).
- [`llama_client.py`](./llama_client.py) — Deterministic multi-turn HTTP client (`temperature=0.0`, `seed=42`, `cache_prompt=true`, `Connection: close`) computing `session_sha256` across all 12 responses.
- [`run_llama_campaign.sh`](./run_llama_campaign.sh) — End-to-end runner for `S1`, `S2`, and `S3`/`S4` at `33.3%`, `58.3%`, and `83.3%` immediate failure (`0.0 s` wait).
- [`run_llama_resume.sh`](./run_llama_resume.sh) — Resumable campaign wrapper skipping completed scenarios.
- [`generate_llama_plots.py`](./generate_llama_plots.py) — Generates publication-grade PDF/PNG figures from campaign JSON outputs.

## Quick Start

1. Download `Qwen2.5-14B-Instruct-Q8_0.gguf` (`bartowski/Qwen2.5-14B-Instruct-GGUF`) into `/mnt/nvme/models/` on the worker node.
2. Start `k8s-cr-daemon` on the worker node with `CR_DAEMON_REGISTRY_TAG=llama-q8-y749` and `CR_DAEMON_CHECKPOINT_TIMEOUT=300`.
3. Run the campaign from the control plane:
   ```bash
   bash run_llama_campaign.sh 749
   ```
