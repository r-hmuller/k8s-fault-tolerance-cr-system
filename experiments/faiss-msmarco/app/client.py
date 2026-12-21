#!/usr/bin/env python3
"""Standalone HTTP Client for the generic FAISS Vector Search Service.

Handles batch ingestion (POST /add_batch) and external client-side deterministic
verification via standard POST /search (computing top-k SHA-256 on the client).
Uses only Python standard library + numpy (no faiss dependency required).

Examples:
  # Ingest 5 batches (500k vectors) and verify via POST /search:
  python3 client.py --url http://10.10.1.10:30080 --batches 1..5 --batch-size 100000 \
      --queries /mnt/nvme/datasets/queries_100.npy --verify

  # Only run external verification against an already-populated server:
  python3 client.py --url http://10.10.1.10:30080 --queries /mnt/nvme/datasets/queries_100.npy --verify-only
"""

import argparse
import hashlib
import json
import sys
import time
import urllib.request

import numpy as np


def http_json(url: str, payload: dict | None = None, timeout: int = 300) -> dict:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method="POST" if data is not None else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def parse_range(spec: str) -> tuple[int, int]:
    if ".." in spec:
        a, b = spec.split("..", 1)
        return int(a), int(b)
    v = int(spec)
    return 1, v


def run_verify(base_url: str, queries_path: str, k: int, timeout: int) -> dict:
    queries = np.load(queries_path).astype(np.float32)
    t0 = time.monotonic()
    res = http_json(f"{base_url}/search", {"queries": queries.tolist(), "k": k}, timeout=timeout)
    client_ms = round((time.monotonic() - t0) * 1000.0, 2)

    ids_arr = np.asarray(res["ids"], dtype=np.int64)
    sha = hashlib.sha256(ids_arr.tobytes()).hexdigest()
    status = http_json(f"{base_url}/status", timeout=30)

    return {
        "ntotal": int(res["ntotal"]),
        "dim": int(status.get("dim", queries.shape[1])),
        "apply_order": int(status.get("apply_order", 0)),
        "batches_applied": int(status.get("batches_applied", 0)),
        "rss_mb": float(status.get("rss_mb", 0.0)),
        "k": k,
        "num_queries": int(queries.shape[0]),
        "server_search_ms": float(res["search_ms"]),
        "client_roundtrip_ms": client_ms,
        "mean_query_ms": float(res["mean_query_ms"]),
        "top_k_ids_sha256": sha,
    }


def main():
    p = argparse.ArgumentParser(description="Standalone HTTP client for faiss-http")
    p.add_argument("--url", required=True, help="Base URL (e.g. http://10.10.1.10:30080)")
    p.add_argument("--batches", default="", help="Batch range 1..89 or count (e.g. 5)")
    p.add_argument("--batch-size", type=int, default=100000)
    p.add_argument("--total-vecs", type=int, default=8841823)
    p.add_argument("--queries", default="", help="Path to queries_100.npy for client-side verification")
    p.add_argument("--k", type=int, default=10)
    p.add_argument("--verify", action="store_true", help="Run POST /search verification after ingestion")
    p.add_argument("--verify-only", action="store_true", help="Skip ingestion and only run POST /search verification")
    p.add_argument("--timeout", type=int, default=300)
    args = p.parse_args()

    base = args.url.rstrip("/")
    latencies = []
    t_start = time.monotonic()

    if not args.verify_only and args.batches:
        b_start, b_end = parse_range(args.batches)
        for b in range(b_start, b_end + 1):
            start = (b - 1) * args.batch_size
            count = min(args.batch_size, args.total_vecs - start)
            if count <= 0:
                break
            tb0 = time.monotonic()
            resp = http_json(f"{base}/add_batch", {"start": start, "count": count}, timeout=args.timeout)
            dt = round(time.monotonic() - tb0, 2)
            latencies.append(dt)
            print(
                f"  [client] batch {b}/{b_end} | dt={dt}s | ntotal={resp['ntotal']} | "
                f"order={resp['apply_order']} | rss={resp['rss_mb']} MiB",
                file=sys.stderr,
                flush=True,
            )

    out = {
        "url": base,
        "elapsed_sec": round(time.monotonic() - t_start, 2),
        "batches_sent": len(latencies),
    }
    if latencies:
        arr = np.asarray(latencies, dtype=np.float64)
        out["latency_sec"] = {
            "p50": round(float(np.percentile(arr, 50)), 2),
            "p95": round(float(np.percentile(arr, 95)), 2),
            "max": round(float(np.max(arr)), 2),
        }

    if (args.verify or args.verify_only) and args.queries:
        out["verify"] = run_verify(base, args.queries, args.k, args.timeout)

    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
