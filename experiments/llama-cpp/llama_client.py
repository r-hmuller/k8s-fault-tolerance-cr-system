#!/usr/bin/env python3
"""Deterministic Multi-Turn Long-Context HTTP Client for llama.cpp (llama-server).

Simulates a stateful multi-turn document-analysis session of 12 turns (~12k tokens total
inside a 16,384-token context window) using Qwen2.5-14B-Instruct Q8_0.
Uses temperature=0.0, seed=42, cache_prompt=True, and Connection: close for 100%
bit-exact reproducibility and clean CRIU checkpointing.
"""

import argparse
import hashlib
import json
import os
import sys
import time
import urllib.request

TOPICS = [
    ("Distributed Consensus", "Raft and Paxos coordinate state machine replication across unreliable nodes using leader election, replicated logs, and quorum acknowledgments."),
    ("Container Checkpointing", "CRIU freezes Linux process trees in userspace, serializing memory pages, file descriptors, and namespaces into portable checkpoint archives."),
    ("OCI Image Streaming", "Streaming uncompressed checkpoint tar layers directly to an OCI Distribution v2 registry avoids intermediate overlay extractions and cuts daemon memory usage."),
    ("Vector Similarity Search", "Hierarchical Navigable Small World graphs organize high-dimensional dense embeddings into multi-layer proximity structures for sub-millisecond retrieval."),
    ("KV-Cache Management", "Transformer decoders cache key and value projection tensors from prior tokens in RAM so multi-turn inference avoids quadratic prefill recomputation."),
    ("Rollback Recovery", "Coordinated checkpointing combined with pessimistic message logging bounds the amount of lost computation after fail-stop node crashes."),
    ("Optimal Checkpoint Intervals", "Young and Daly derive analytical checkpoint periods balancing periodic freeze overhead against expected rework under a given mean time between failures."),
    ("Kubernetes Scheduling", "Kubelet manages pod lifecycles via the Container Runtime Interface while probes and Pod UIDs signal container restarts to external controllers."),
    ("NVMe Storage Characteristics", "Modern solid-state drives expose fast pseudo-SLC write caches followed by lower sustained TLC throughput when sequential writes exceed buffer capacity."),
    ("Preemptible Cloud Instances", "Spot virtual machines offer steep cost reductions for AI workloads at the expense of frequent reclamation events requiring rapid state recovery."),
    ("Retrieval-Augmented Generation", "Combining parametric language models with non-parametric external vector stores reduces factual hallucinations on knowledge-intensive queries."),
    ("Deterministic Verification", "Evaluating fixed prompts under greedy decoding and hashing the resulting token sequences provides external black-box proof of state equivalence."),
]


def make_turn_block(turn_idx: int) -> str:
    title, desc = TOPICS[(turn_idx - 1) % len(TOPICS)]
    paragraphs = " ".join([
        f"[Section {turn_idx}.{p} - {title}] {desc} In production cloud clusters (batch {turn_idx}, item {p}), "
        f"engineers monitor tail latency, memory footprint, and recovery time objectives to ensure reliable stateful execution."
        for p in range(1, 15)
    ])
    return (
        f"<|im_start|>user\nDocument {turn_idx} ({title}):\n{paragraphs}\n\n"
        f"Question {turn_idx}: Summarize the main engineering goal of Document {turn_idx} in one concise sentence.<|im_end|>\n"
        "<|im_start|>assistant\n"
    )


def call_completion(url: str, prompt: str, n_predict: int, timeout: int) -> dict:
    payload = {
        "prompt": prompt,
        "n_predict": n_predict,
        "temperature": 0.0,
        "seed": 42,
        "cache_prompt": True,
    }
    t0 = time.monotonic()
    req = urllib.request.Request(
        f"{url.rstrip('/')}/completion",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "Connection": "close"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        res = json.loads(r.read().decode("utf-8"))
    dt = round(time.monotonic() - t0, 2)
    content = res.get("content", "")
    timings = res.get("timings", {})
    return {
        "wall_s": dt,
        "tokens_cached": int(res.get("tokens_cached", 0)),
        "tokens_evaluated": int(res.get("tokens_evaluated", 0)),
        "tokens_predicted": int(res.get("tokens_predicted", 0)),
        "cache_n": int(timings.get("cache_n", 0)),
        "prompt_n": int(timings.get("prompt_n", 0)),
        "prompt_ms": round(float(timings.get("prompt_ms", 0.0)), 1),
        "predicted_ms": round(float(timings.get("predicted_ms", 0.0)), 1),
        "content": content,
        "sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
    }


def main():
    p = argparse.ArgumentParser(description="Multi-turn long-context client for llama-server")
    p.add_argument("--url", required=True)
    p.add_argument("--start-turn", type=int, default=1)
    p.add_argument("--end-turn", type=int, default=12)
    p.add_argument("--n-predict", type=int, default=24)
    p.add_argument("--timeout", type=int, default=1800)
    p.add_argument("--state-file", default="/tmp/llama_session_state.json")
    args = p.parse_args()

    if args.start_turn == 1 or not os.path.exists(args.state_file):
        state = {
            "prompt": "<|im_start|>system\nYou are a concise, deterministic systems engineering assistant.<|im_end|>\n",
            "turns": [],
        }
    else:
        with open(args.state_file, "r") as f:
            state = json.load(f)

    t_run0 = time.monotonic()
    for t in range(args.start_turn, args.end_turn + 1):
        turn_prompt = state["prompt"] + make_turn_block(t)
        res = call_completion(args.url, turn_prompt, args.n_predict, args.timeout)
        res["turn"] = t
        state["prompt"] = turn_prompt + res["content"] + "<|im_end|>\n"
        state["turns"].append(res)
        with open(args.state_file, "w") as f:
            json.dump(state, f, indent=2)
        print(
            f"  [llama-client] turn {t}/{args.end_turn} | wall={res['wall_s']}s | "
            f"cache_n={res['cache_n']} prompt_n={res['prompt_n']} | "
            f"prompt_ms={res['prompt_ms']} pred_ms={res['predicted_ms']} | sha={res['sha256'][:12]}",
            file=sys.stderr,
            flush=True,
        )

    concat_answers = "\n".join(x["content"] for x in state["turns"])
    session_sha = hashlib.sha256(concat_answers.encode("utf-8")).hexdigest()
    turn_walls = [x["wall_s"] for x in state["turns"]]
    out = {
        "elapsed_sec": round(time.monotonic() - t_run0, 2),
        "turns_completed": len(state["turns"]),
        "total_tokens_cached": state["turns"][-1]["tokens_cached"] if state["turns"] else 0,
        "session_sha256": session_sha,
        "turns": state["turns"],
        "turn_wall_max_sec": max(turn_walls) if turn_walls else 0.0,
    }
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
