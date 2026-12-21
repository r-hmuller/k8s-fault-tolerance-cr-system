#!/usr/bin/env bash
# Prepare MS MARCO Passage (8,841,823 passages) dataset on worker1 (/mnt/nvme/datasets)
# Usage:
#   bash 01-prepare-dataset.sh e5-base    # 768d (25.3 GiB raw float32)
#   bash 01-prepare-dataset.sh e5-large   # 1024d (33.7 GiB raw float32)
set -euo pipefail

MODEL="${1:-e5-large}"
DATA_DIR="${DATA_DIR:-/mnt/nvme/datasets}"
mkdir -p "${DATA_DIR}"

if [[ "${MODEL}" == "e5-base" ]]; then
  INDEX_NAME="intfloat_e5-base-v2.index"
  OUT_NAME="msmarco_e5_base_8.8m.f32"
  HF_MODEL="intfloat/e5-base-v2"
  DIM=768
elif [[ "${MODEL}" == "e5-large" ]]; then
  INDEX_NAME="intfloat_e5-large-v2.index"
  OUT_NAME="msmarco_e5_large_8.8m.f32"
  HF_MODEL="intfloat/e5-large-v2"
  DIM=1024
else
  echo "Usage: $0 <e5-base|e5-large>"
  exit 1
fi

URL="https://huggingface.co/datasets/AbedGarra/msmarco-indexes/resolve/main/indexes/${INDEX_NAME}"
echo "=== [1/3] Downloading ${INDEX_NAME} via aria2c ==="
aria2c -x 8 -s 8 -d "${DATA_DIR}" -o "${INDEX_NAME}" "${URL}"

echo "=== [2/3] Extracting float32 vectors + queries_100.npy + metadata.json ==="
# Run inside the faiss-http container image (or any Python 3 environment with faiss-cpu + numpy)
python3 - <<PY
import json, os, time, faiss, numpy as np

data_dir = "${DATA_DIR}"
idx_path = os.path.join(data_dir, "${INDEX_NAME}")
out_path = os.path.join(data_dir, "${OUT_NAME}")
t0 = time.monotonic()

idx = faiss.read_index(idx_path)
ntotal, dim = int(idx.ntotal), int(idx.d)
assert dim == ${DIM}, f"Expected dim=${DIM}, got {dim}"
print(f"Loaded {idx_path}: ntotal={ntotal}, dim={dim} in {time.monotonic()-t0:.1f}s")

chunk = 200000
with open(out_path, "wb") as f:
    for start in range(0, ntotal, chunk):
        cnt = min(chunk, ntotal - start)
        vecs = idx.reconstruct_n(start, cnt).astype(np.float32, copy=False)
        f.write(vecs.tobytes())

file_bytes = os.path.getsize(out_path)
assert file_bytes == ntotal * dim * 4

# Generate deterministic 100 validation queries (seed=42) via memmap
mm = np.memmap(out_path, dtype=np.float32, mode="r", shape=(ntotal, dim))
rng = np.random.default_rng(42)
q_ids = np.linspace(0, ntotal - 1, 100, dtype=np.int64)
queries = np.array(mm[q_ids], dtype=np.float32)
queries = queries + rng.normal(0.0, 0.02, size=queries.shape).astype(np.float32)
queries = queries / np.maximum(np.linalg.norm(queries, axis=1, keepdims=True), 1e-12)
np.save(os.path.join(data_dir, "queries_100.npy"), queries)

meta = {
    "dataset": "MS MARCO Passage (v1, complete)",
    "embedding_model": "${HF_MODEL}",
    "source": "https://huggingface.co/datasets/AbedGarra/msmarco-indexes",
    "ntotal": ntotal,
    "dim": dim,
    "dtype": "float32",
    "file_bytes": file_bytes,
}
with open(os.path.join(data_dir, "metadata.json"), "w") as f:
    json.dump(meta, f, indent=2)

# Symlink canonical path expected by faiss-http/server.py
link_path = os.path.join(data_dir, "msmarco_e5_base_8.8m.f32")
if "${OUT_NAME}" != "msmarco_e5_base_8.8m.f32":
    if os.path.lexists(link_path):
        os.remove(link_path)
    os.symlink("${OUT_NAME}", link_path)

os.remove(idx_path)
print("Dataset ready:", json.dumps(meta))
PY

echo "=== [3/3] Done ==="
ls -lh "${DATA_DIR}"
