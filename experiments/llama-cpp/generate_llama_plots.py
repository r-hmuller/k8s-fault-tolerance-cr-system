#!/usr/bin/env python3
"""Generate publication-quality single-panel figures (PNG 300 DPI + PDF) for the
llama.cpp (Qwen2.5-14B-Instruct Q8_0, 16k ctx, I=749s) benchmark into ../figures/."""

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "raw-data"
OUT = ROOT / "figures"
OUT.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10.0,
    "axes.titlesize": 11.2,
    "axes.titleweight": "bold",
    "axes.labelsize": 10.0,
    "legend.fontsize": 8.6,
    "xtick.labelsize": 9.2,
    "ytick.labelsize": 9.2,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.alpha": 0.28,
    "grid.linestyle": "--",
})


def load(name: str) -> dict:
    with open(RAW / name) as f:
        return json.load(f)


def save(fig, stem: str):
    fig.savefig(OUT / f"{stem}.png", dpi=300, bbox_inches="tight")
    fig.savefig(OUT / f"{stem}.pdf", bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {OUT / (stem + '.pdf')}")


def fig01_all_scenarios():
    s1 = load("res_llama_s1.json")["total_wall_sec"]
    s2 = load("res_llama_s2.json")["total_wall_sec"]
    s3 = [load(f"res_llama_s3_{p}.json")["total_wall_sec"] for p in ("33pct", "58pct", "83pct")]
    s4 = [load(f"res_llama_s4_{p}.json")["total_wall_sec"] for p in ("33pct", "58pct", "83pct")]

    fig, ax = plt.subplots(figsize=(8.6, 4.5))
    w = 0.34
    ax.bar(0 - w / 2, s1, w, color="#56b4e9", edgecolor="black", linewidth=0.6, label="S1: No Failure, No C/R")
    ax.bar(0 + w / 2, s2, w, color="#0072b2", edgecolor="black", linewidth=0.6, label="S2: No Failure, With C/R (I=749s)")
    ax.text(0 - w / 2, s1 + 45, f"{s1:.0f}s", ha="center", va="bottom", fontsize=8.6, fontweight="bold")
    ax.text(0 + w / 2, s2 + 45, f"{s2:.0f}s\n(+{(s2-s1)/s1*100:.1f}%)", ha="center", va="bottom", fontsize=8.4, fontweight="bold", color="#004c77")

    ax.axvline(0.58, color="#888888", linestyle=":", linewidth=1.3)

    xs = np.array([1.15, 2.15, 3.15])
    ax.bar(xs - w / 2, s3, w, color="#d55e00", edgecolor="black", linewidth=0.6, label="S3: Failure, No C/R (Restart)")
    ax.bar(xs + w / 2, s4, w, color="#009e73", edgecolor="black", linewidth=0.6, label="S4: Failure, With C/R (I=749s)")

    for i in range(3):
        d = s4[i] - s3[i]
        pct = d / s3[i] * 100.0
        sign = "+" if d > 0 else ""
        col = "#006b4f" if d < 0 else "#a63603"
        ax.text(xs[i] - w / 2, s3[i] + 45, f"{s3[i]:.0f}s", ha="center", va="bottom", fontsize=8.4)
        ax.text(xs[i] + w / 2, s4[i] + 45, f"{s4[i]:.0f}s\n({sign}{pct:.1f}%)", ha="center", va="bottom", fontsize=8.4, fontweight="bold", color=col)

    ax.set_xticks([0, 1.15, 2.15, 3.15])
    ax.set_xticklabels(["No Failure\n(S1 vs. S2)", "Fail @ 33.3%\n(Turn 4, pre-Gen1)", "Fail @ 58.3%\n(Turn 7, wm=6)", "Fail @ 83.3%\n(Turn 10, wm=9)"])
    ax.set_ylabel("Total Wall-Clock Time (seconds)")
    ax.set_title("llama.cpp (Qwen2.5-14B Q8_0, 16k ctx): S1, S2, S3 vs. S4 (I=749s)")
    ax.set_ylim(0, 4250)
    ax.legend(loc="upper left", ncol=2, fontsize=8.3)
    fig.tight_layout()
    save(fig, "01_llama_all_scenarios_s1_s2_s3_s4")


def fig02_post_failure_recovery():
    s3 = [load(f"res_llama_s3_{p}.json")["post_failure_to_100pct_sec"] for p in ("33pct", "58pct", "83pct")]
    s4 = [load(f"res_llama_s4_{p}.json")["post_failure_to_100pct_sec"] for p in ("33pct", "58pct", "83pct")]

    fig, ax = plt.subplots(figsize=(6.8, 4.3))
    x = np.arange(3)
    w = 0.34
    ax.bar(x - w / 2, s3, w, color="#d55e00", edgecolor="black", linewidth=0.6, label="S3: Restart from Scratch (Cold KV)")
    ax.bar(x + w / 2, s4, w, color="#009e73", edgecolor="black", linewidth=0.6, label="S4: Ours (Warm KV Restore + Replay)")
    for i in range(3):
        pct = (s4[i] - s3[i]) / s3[i] * 100.0
        sign = "+" if pct > 0 else ""
        col = "#006b4f" if pct < 0 else "#a63603"
        ax.text(x[i] - w / 2, s3[i] + 35, f"{s3[i]:.0f}s", ha="center", va="bottom", fontsize=8.6)
        ax.text(x[i] + w / 2, s4[i] + 35, f"{s4[i]:.0f}s\n({sign}{pct:.1f}%)", ha="center", va="bottom", fontsize=8.6, fontweight="bold", color=col)

    ax.set_xticks(x)
    ax.set_xticklabels(["Fail @ 33.3%\n(pre-Gen1)", "Fail @ 58.3%\n(1 turn replay)", "Fail @ 83.3%\n(1 turn replay)"])
    ax.set_ylabel("Post-Failure Time to 100% Completion (s)")
    ax.set_title("llama.cpp Post-Failure Recovery Time (I=749s, 17.8 GiB)")
    ax.set_ylim(0, 2700)
    ax.legend(loc="upper right")
    fig.tight_layout()
    save(fig, "02_llama_post_failure_recovery")


def fig03_turn_latency_83pct():
    s1 = load("res_llama_s1.json")["client"]["turns"]
    s3 = load("res_llama_s3_83pct.json")["client"]["turns"]
    s4 = load("res_llama_s4_83pct.json")["client"]["turns"]
    turns = np.arange(1, 13)

    fig, ax = plt.subplots(figsize=(7.6, 4.3))
    ax.plot(turns, [t["wall_s"] for t in s1], "o-", color="#56b4e9", linewidth=1.8, label="S1: No Failure (Baseline)")
    ax.plot(turns, [t["wall_s"] for t in s3], "s--", color="#d55e00", linewidth=1.8, label="S3 @ 83.3%: Cold KV Recompute")
    ax.plot(turns, [t["wall_s"] for t in s4], "^-", color="#009e73", linewidth=1.8, label="S4 @ 83.3%: Warm KV Restore (Ours)")

    ax.axvline(10.5, color="#888888", linestyle=":", linewidth=1.3)
    ax.text(10.42, 1450, "Hard Failure\n(after Turn 10)", ha="right", va="top", fontsize=8.4, color="#444444")
    ax.annotate("Cold Prefill (11,357 tok)\n1,638 s", xy=(11, 1638.1), xytext=(6.6, 1420),
                arrowprops=dict(arrowstyle="->", color="#d55e00", lw=1.4), fontsize=8.5, fontweight="bold", color="#a63603")
    ax.annotate("Warm KV Hit (10,336 tok)\n214 s", xy=(11, 213.7), xytext=(5.7, 520),
                arrowprops=dict(arrowstyle="->", color="#006b4f", lw=1.4), fontsize=8.5, fontweight="bold", color="#006b4f")

    ax.set_xticks(turns)
    ax.set_xlabel("Conversation Turn (cumulative context 1k → 12.4k tokens)")
    ax.set_ylabel("Per-Turn Wall-Clock Latency (seconds)")
    ax.set_title("Per-Turn Latency & KV-Cache Preservation (Fail @ 83.3%)")
    ax.set_ylim(0, 1820)
    ax.legend(loc="upper left")
    fig.tight_layout()
    save(fig, "03_llama_turn_latency_kv_preservation")


if __name__ == "__main__":
    fig01_all_scenarios()
    fig02_post_failure_recovery()
    fig03_turn_latency_83pct()
    print("All llama.cpp figures generated successfully.")
