#!/usr/bin/env python3
"""Generic Stateful HTTP FAISS Vector Search Service (no test/canary coupling).

Standard HTTP API:
- GET  /health     -> 200 OK (Kubernetes liveness/readiness probe)
- GET  /status     -> JSON operational stats (ntotal, dim, rss_mb)
- POST /add_batch  -> Ingests vectors into the in-memory HNSW index.
                      Accepts either:
                        {"vectors": [[float, ...], ...], "batch_id": optional_str}
                      or shard-offset ingestion from a mounted dataset volume:
                        {"start": int, "count": int}
                      Returns JSON + monotonic header X-Apply-Order.
- POST /search     -> Standard top-k vector search:
                      Request:  {"queries": [[float, ...], ...], "k": 10}
                      Response: {"ids": [[int, ...]], "scores": [[float, ...]], "search_ms": float, "ntotal": int}
"""

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import faiss
import numpy as np

DATA_DIR = os.environ.get("DATA_DIR", "/data")
DATA_PATH = os.path.join(DATA_DIR, "msmarco_e5_base_8.8m.f32")
META_PATH = os.path.join(DATA_DIR, "metadata.json")

HNSW_M = int(os.environ.get("HNSW_M", "16"))
HNSW_EFC = int(os.environ.get("HNSW_EFC", "16"))
FAISS_THREADS = int(os.environ.get("FAISS_THREADS", str(os.cpu_count() or 16)))
PORT = int(os.environ.get("PORT", "8080"))

faiss.omp_set_num_threads(FAISS_THREADS)
if os.path.exists(META_PATH):
    with open(META_PATH, "r") as f:
        META = json.load(f)
    DIM = int(os.environ.get("VECTOR_DIM", META["dim"]))
else:
    DIM = int(os.environ.get("VECTOR_DIM", "768"))

STATE_LOCK = threading.Lock()
INDEX = faiss.IndexHNSWFlat(DIM, HNSW_M, faiss.METRIC_INNER_PRODUCT)
INDEX.hnsw.efConstruction = HNSW_EFC
APPLY_ORDER = 0
APPLIED_KEYS = set()


def get_rss_mb() -> float:
    with open("/proc/self/status", "r") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return round(int(line.split()[1]) / 1024.0, 1)
    return 0.0


def read_shard_batch(start: int, count: int) -> np.ndarray:
    offset = start * DIM * 4
    nbytes = count * DIM * 4
    with open(DATA_PATH, "rb") as f:
        f.seek(offset)
        buf = f.read(nbytes)
    return np.frombuffer(buf, dtype=np.float32).reshape(count, DIM).copy()


class FaissHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        return

    def _send(self, code: int, body: bytes, content_type: str = "application/json", extra_headers=None):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        # Close TCP connections cleanly so no established sockets linger during CRIU dump
        self.send_header("Connection", "close")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/health":
            self._send(200, b"ok", "text/plain")
            return

        if parsed.path == "/status":
            with STATE_LOCK:
                payload = {
                    "ntotal": int(INDEX.ntotal),
                    "dim": DIM,
                    "apply_order": APPLY_ORDER,
                    "batches_applied": len(APPLIED_KEYS),
                    "rss_mb": get_rss_mb(),
                }
            self._send(200, json.dumps(payload).encode("utf-8"))
            return

        self._send(404, b'{"error":"not found"}')

    def do_POST(self):
        global APPLY_ORDER
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b""

        if parsed.path == "/add_batch":
            req = json.loads(raw.decode("utf-8"))
            t0 = time.monotonic()

            if "vectors" in req:
                vecs = np.asarray(req["vectors"], dtype=np.float32)
                if vecs.ndim != 2 or vecs.shape[1] != DIM:
                    self._send(400, json.dumps({"error": f"expected shape (N, {DIM})"}).encode("utf-8"))
                    return
                count = int(vecs.shape[0])
                idem_key = req.get("batch_id")
            else:
                start = int(req["start"])
                count = int(req["count"])
                vecs = read_shard_batch(start, count)
                idem_key = f"shard:{start}:{count}"

            with STATE_LOCK:
                skipped = idem_key is not None and idem_key in APPLIED_KEYS
                if not skipped:
                    INDEX.add(vecs)
                    if idem_key is not None:
                        APPLIED_KEYS.add(idem_key)
                APPLY_ORDER += 1
                order = APPLY_ORDER
                ntotal = int(INDEX.ntotal)
            del vecs

            dt_ms = round((time.monotonic() - t0) * 1000.0, 1)
            resp = {
                "count": count,
                "skipped_duplicate": skipped,
                "ntotal": ntotal,
                "apply_order": order,
                "batch_ms": dt_ms,
                "rss_mb": get_rss_mb(),
            }
            self._send(200, json.dumps(resp).encode("utf-8"), extra_headers={"X-Apply-Order": str(order)})
            return

        if parsed.path == "/search":
            req = json.loads(raw.decode("utf-8"))
            k = int(req.get("k", 10))
            queries = np.asarray(req["queries"], dtype=np.float32)
            if queries.ndim == 1:
                queries = queries.reshape(1, -1)
            if queries.shape[1] != DIM:
                self._send(400, json.dumps({"error": f"expected query dim {DIM}"}).encode("utf-8"))
                return

            with STATE_LOCK:
                ntotal = int(INDEX.ntotal)
                t0 = time.monotonic()
                D, I = INDEX.search(queries, k)
                search_ms = round((time.monotonic() - t0) * 1000.0, 2)

            resp = {
                "ntotal": ntotal,
                "k": k,
                "search_ms": search_ms,
                "mean_query_ms": round(search_ms / max(len(queries), 1), 3),
                "ids": I.tolist(),
                "scores": D.tolist(),
            }
            self._send(200, json.dumps(resp).encode("utf-8"))
            return

        self._send(404, b'{"error":"not found"}')


def main():
    print(f"[FAISS-HTTP v2] Starting on 0.0.0.0:{PORT} | dim={DIM} HNSW(M={HNSW_M},efC={HNSW_EFC}) threads={FAISS_THREADS}", flush=True)
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), FaissHandler)
    srv.serve_forever()


if __name__ == "__main__":
    main()
