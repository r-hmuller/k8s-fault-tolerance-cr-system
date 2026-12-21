#!/usr/bin/env python3
"""Generate clean, single-panel publication-quality figures (PNG 300 DPI + PDF)
into ../figures/single/ for flexible LaTeX single-column or subcaption layouts.

Unified scenario naming:
  S1: No Failure, No C/R (Baseline)
  S2: No Failure, With C/R (Failure-Free Overhead, I=778s)
  S3: Failure, No C/R (Restart from Scratch)
  S4: Failure, With C/R (Ours: K8sPodDetector + OCI Streaming)
"""

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

_HERE = Path(__file__).resolve().parent
ROOT = _HERE.parent if (_HERE.parent / "raw-data").is_dir() else _HERE.parent.parent
RAW = ROOT / "raw-data"
OUT = ROOT / "figures" / "single"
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


def load_json(name: str) -> dict:
    with open(RAW / name, "r") as f:
        return json.load(f)


def save(fig, stem: str):
    fig.savefig(OUT / f"{stem}.png", dpi=300, bbox_inches="tight")
    fig.savefig(OUT / f"{stem}.pdf", bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {OUT / (stem + '.pdf')}")


def fig01_ablation_throughput():
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    labels = ["Baseline\n(buildah, 11.2 GiB)", "Level 1\n(in-place, 3.08 GiB)", "Level 2\n(oci-stream, 3.08 GiB)"]
    vals = [15.5, 23.2, 79.0]
    colors = ["#8c8c8c", "#e69f00", "#0072b2"]
    bars = ax.bar(labels, vals, color=colors, width=0.52, edgecolor="black", linewidth=0.7)
    for bar, v, sp in zip(bars, vals, ["1.0× base", "1.5× base", "3.4× L1 / 5.1× base"]):
        ax.text(bar.get_x() + bar.get_width() / 2, v + 2.2, f"{v:.1f} MiB/s\n({sp})",
                ha="center", va="bottom", fontsize=8.5, fontweight="bold")
    ax.set_ylabel("Effective Publish Throughput (MiB/s)")
    ax.set_title("OCI Checkpoint Publish Throughput (Buildah vs. OCI Stream)")
    ax.set_ylim(0, 104)
    fig.tight_layout()
    save(fig, "01_ablation_throughput")


def fig02_ablation_daemon_ram():
    fig, ax = plt.subplots(figsize=(6.2, 4.1))
    labels = ["Level 1\n(buildah, 8.84M)", "Level 2\n(oci-stream, 768d)", "Level 2\n(oci-stream, 1024d)"]
    vals = [28672.0, 27.6, 21.89]
    colors = ["#d55e00", "#0072b2", "#009e73"]
    bars = ax.bar(labels, vals, color=colors, width=0.52, edgecolor="black", linewidth=0.7)
    ax.set_yscale("log")
    annots = ["28.0 GiB\n(collapse)", "27.6 MiB\n(1,038× less)", "21.9 MiB\n(1,310× less)"]
    for bar, v, txt in zip(bars, vals, annots):
        ax.text(bar.get_x() + bar.get_width() / 2, v * 1.38, txt,
                ha="center", va="bottom", fontsize=8.8, fontweight="bold")
    ax.set_ylabel("Daemon Peak Memory (MiB, log scale)")
    ax.set_title("k8s-cr-daemon Peak RAM on Full 8.84M")
    ax.set_ylim(5, 130000)
    fig.tight_layout()
    save(fig, "02_ablation_daemon_ram")


def fig03_all_scenarios_s1_s2_s3_s4():
    s1 = load_json("res_optb-v2-k8s_s1.json")["total_wall_sec"]
    s2 = load_json("res_optb-v2-ffo_s1_cr.json")["total_wall_sec"]
    f30_s3 = load_json("res_optb-v2-f30-80_30pct_s2.json")["total_wall_sec"]
    f30_s4 = load_json("res_optb-v2-y778_s4_30pct_778s.json")["total_wall_sec"]
    f50_s3 = load_json("res_optb-v2-k8s_s2.json")["total_wall_sec"]
    f50_s4 = load_json("res_optb-v2-y778-50-imm.json")["total_wall_sec"]
    f80_s3 = load_json("res_optb-v2-f30-80_80pct_s2.json")["total_wall_sec"]
    f80_s4 = load_json("res_optb-v2-f30-80_80pct_s3.json")["total_wall_sec"]

    fig, ax = plt.subplots(figsize=(8.6, 4.5))
    w = 0.34

    # Group 0: No-Failure (S1 vs S2)
    ax.bar(0 - w / 2, s1, w, color="#56b4e9", edgecolor="black", linewidth=0.6, label="S1: No Failure, No C/R")
    ax.bar(0 + w / 2, s2, w, color="#0072b2", edgecolor="black", linewidth=0.6, label="S2: No Failure, With C/R (I=778s)")
    ax.text(0 - w / 2, s1 + 40, f"{s1:.0f}s", ha="center", va="bottom", fontsize=8.6, fontweight="bold")
    ax.text(0 + w / 2, s2 + 40, f"{s2:.0f}s\n(+16.4%)", ha="center", va="bottom", fontsize=8.4, fontweight="bold", color="#004c77")

    # Visual separator between No-Failure and Failure scenarios
    ax.axvline(0.58, color="#888888", linestyle=":", linewidth=1.3)

    # Groups 1, 2, 3: Failure at 30.5%, 50.9%, 80.3% (S3 vs S4)
    xs = np.array([1.15, 2.15, 3.15])
    s3_vals = [f30_s3, f50_s3, f80_s3]
    s4_vals = [f30_s4, f50_s4, f80_s4]

    ax.bar(xs - w / 2, s3_vals, w, color="#d55e00", edgecolor="black", linewidth=0.6, label="S3: Failure, No C/R (Restart)")
    ax.bar(xs + w / 2, s4_vals, w, color="#009e73", edgecolor="black", linewidth=0.6, label="S4: Failure, With C/R (I=778s)")

    for i in range(3):
        d = s4_vals[i] - s3_vals[i]
        sign = "+" if d > 0 else ""
        col = "#006b4f" if d < 0 else "#a63603"
        ax.text(xs[i] - w / 2, s3_vals[i] + 40, f"{s3_vals[i]:.0f}s", ha="center", va="bottom", fontsize=8.5)
        ax.text(xs[i] + w / 2, s4_vals[i] + 40, f"{s4_vals[i]:.0f}s\n({sign}{d:.0f}s)",
                ha="center", va="bottom", fontsize=8.5, fontweight="bold", color=col)

    ax.set_xticks([0, 1.15, 2.15, 3.15])
    ax.set_xticklabels([
        "No Failure\n(S1 vs. S2)",
        "Fail @ 30.5%\n(538s, 27 replayed)",
        "Fail @ 50.9%\n(988s, during publish)",
        "Fail @ 80.3%\n(1433s, 32 replayed)",
    ])
    ax.set_ylabel("Total Wall-Clock Time (seconds)")
    ax.set_title("End-to-End Execution Time: S1, S2, S3, and S4 (1024d, 36.6 GiB, I=778s)")
    ax.set_ylim(0, 3750)
    ax.legend(loc="upper left", ncol=2, fontsize=8.3)
    fig.tight_layout()
    save(fig, "03_all_scenarios_s1_s2_s3_s4")


def fig04_post_failure_recovery():
    f30_s3 = load_json("res_optb-v2-f30-80_30pct_s2.json")["recovery_to_completion_sec"]
    f30_s4 = load_json("res_optb-v2-y778_s4_30pct_778s.json")["post_failure_to_100pct_sec"]
    f50_s3 = load_json("res_optb-v2-k8s_s2.json")["recovery_to_completion_sec"]
    f50_s4 = load_json("res_optb-v2-y778-50-imm.json")["post_failure_to_100pct_sec"]
    f80_s3 = load_json("res_optb-v2-f30-80_80pct_s2.json")["recovery_to_completion_sec"]
    f80_s4 = load_json("res_optb-v2-f30-80_80pct_s3.json")["post_failure_to_100pct_sec"]

    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    labels = ["Fail @ 30.5%\n(pre-Gen1, 27 replayed)", "Fail @ 50.9%\n(during publish, 45 replayed)", "Fail @ 80.3%\n(32 replayed)"]
    s3 = [f30_s3, f50_s3, f80_s3]
    s4 = [f30_s4, f50_s4, f80_s4]
    x = np.arange(len(labels))
    w = 0.34

    ax.bar(x - w / 2, s3, w, color="#d55e00", edgecolor="black", linewidth=0.6, label="S3: Restart from Scratch")
    ax.bar(x + w / 2, s4, w, color="#009e73", edgecolor="black", linewidth=0.6, label="S4: Ours (Restore + Replay)")
    for i in range(len(labels)):
        pct = (s4[i] - s3[i]) / s3[i] * 100.0
        sign = "+" if pct > 0 else ""
        col = "#006b4f" if pct < 0 else "#a63603"
        ax.text(x[i] - w / 2, s3[i] + 30, f"{s3[i]:.0f}s", ha="center", va="bottom", fontsize=8.6)
        ax.text(x[i] + w / 2, s4[i] + 30, f"{s4[i]:.0f}s\n({sign}{pct:.1f}%)",
                ha="center", va="bottom", fontsize=8.6, fontweight="bold", color=col)

    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Post-Failure Time to 100% Completion (s)")
    ax.set_title("Post-Failure Recovery Time (I=778s, 36.6 GiB)")
    ax.set_ylim(0, 2650)
    ax.legend(loc="upper right")
    fig.tight_layout()
    save(fig, "04_post_failure_recovery_30_50_80")


def fig05_failure_free_breakdown():
    s1 = load_json("res_optb-v2-k8s_s1.json")
    s2 = load_json("res_optb-v2-ffo_s1_cr.json")
    t_base = s1["total_wall_sec"]
    t_ffo = s2["total_wall_sec"]
    t_f1, t_f2 = 70.87, 189.96
    t_proxy = t_ffo - t_base - t_f1 - t_f2

    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    x = np.array([0, 1])
    w = 0.46
    ax.bar(x[0], t_base, w, color="#56b4e9", edgecolor="black", linewidth=0.6, label="Base Compute (FAISS HNSW)")
    ax.bar(x[1], t_base, w, color="#56b4e9", edgecolor="black", linewidth=0.6)
    ax.bar(x[1], t_proxy, w, bottom=t_base, color="#009e73", edgecolor="black", linewidth=0.6, label=f"Residual: Proxy + Async OCI + Var. (+{t_proxy:.1f}s / +1.8%)")
    ax.bar(x[1], t_f1, w, bottom=t_base + t_proxy, color="#e69f00", edgecolor="black", linewidth=0.6, label=f"CRIU Freeze Gen 1 (17.4 GB: {t_f1:.1f}s)")
    ax.bar(x[1], t_f2, w, bottom=t_base + t_proxy + t_f1, color="#d55e00", edgecolor="black", linewidth=0.6, label=f"CRIU Freeze Gen 2 (32.9 GB: {t_f2:.1f}s)")

    ax.text(x[0], t_base + 35, f"{t_base:.0f}s\n(Baseline)", ha="center", va="bottom", fontsize=9.0, fontweight="bold")
    ax.text(x[1], t_ffo + 35, f"{t_ffo:.0f}s\n(+16.4%)", ha="center", va="bottom", fontsize=9.0, fontweight="bold", color="#a63603")

    ax.set_xticks(x)
    ax.set_xticklabels(["S1: Direct\n(No C/R)", "S2: With C/R\n(I=778s, No Failure)"])
    ax.set_ylabel("Total Wall-Clock Time (seconds)")
    ax.set_title("Failure-Free Overhead Breakdown (50.3 GB streamed)")
    ax.set_xlim(-0.55, 1.55)
    ax.set_ylim(0, 2450)
    ax.legend(loc="lower left", fontsize=8.0, framealpha=0.95)
    fig.tight_layout()
    save(fig, "05_failure_free_breakdown")


def fig06_failure_free_latency():
    s1 = load_json("res_optb-v2-k8s_s1.json")
    s2 = load_json("res_optb-v2-ffo_s1_cr.json")
    metrics = ["Median (p50)", "95th Percentile (p95)"]
    s1_lat = [s1["latency_sec"]["p50"], s1["latency_sec"]["p95"]]
    s2_lat = [s2["latency_sec"]["p50"], s2["latency_sec"]["p95"]]

    fig, ax = plt.subplots(figsize=(5.8, 4.2))
    xm = np.arange(len(metrics))
    w = 0.34
    ax.bar(xm - w / 2, s1_lat, w, color="#56b4e9", edgecolor="black", linewidth=0.6, label="S1: Direct (No C/R)")
    ax.bar(xm + w / 2, s2_lat, w, color="#0072b2", edgecolor="black", linewidth=0.6, label="S2: With C/R (Async OCI)")
    for i in range(len(metrics)):
        pct = (s2_lat[i] - s1_lat[i]) / s1_lat[i] * 100.0
        ax.text(xm[i] - w / 2, s1_lat[i] + 0.45, f"{s1_lat[i]:.2f}s", ha="center", va="bottom", fontsize=8.8)
        ax.text(xm[i] + w / 2, s2_lat[i] + 0.45, f"{s2_lat[i]:.2f}s\n(+{pct:.1f}%)",
                ha="center", va="bottom", fontsize=8.8, fontweight="bold", color="#004c77")

    ax.set_xticks(xm)
    ax.set_xticklabels(metrics)
    ax.set_ylabel("Per-Batch Latency (seconds, 100k vecs)")
    ax.set_title("Per-Batch Latency Impact (S1 vs. S2)")
    ax.set_ylim(0, 29)
    ax.legend(loc="upper left")
    fig.tight_layout()
    save(fig, "06_failure_free_latency")


def fig07_criu_freeze_profile():
    prof_rows = [json.loads(line) for line in open(RAW / "freeze_profile_1024d.jsonl") if line.strip()]
    gib = np.array([r["artifact_gib"] for r in prof_rows])
    sec = np.array([r["freeze_sec"] for r in prof_rows])

    fig, ax = plt.subplots(figsize=(6.4, 4.3))
    ax.scatter(gib[gib <= 20], sec[gib <= 20], color="#0072b2", s=58, zorder=4, label="NVMe write-buffer (≤19 GiB: ~4.44 s/GiB)")
    ax.scatter(gib[gib >= 24], sec[gib >= 24], color="#d55e00", s=58, zorder=4, label="Sustained TLC (≥25 GiB: ~6.17 s/GiB)")
    ax.plot(gib, sec, color="#444444", linewidth=1.3, alpha=0.75, zorder=3)
    ax.axhline(120.0, color="#b2182b", linestyle="--", linewidth=1.7, label="Default Kubelet CRI Timeout (120 s)")
    ax.annotate("Unlocked up to 36.6 GiB\nwith ?timeout=300", xy=(31.07, 190.0), xytext=(28.5, 68),
                arrowprops=dict(arrowstyle="->", color="#d55e00", lw=1.4), fontsize=8.4, fontweight="bold", color="#a63603", ha="center")
    for g, s in zip(gib, sec):
        ax.text(g, s + 6.5, f"{s:.0f}s", ha="center", va="bottom", fontsize=8.0)

    ax.set_xlabel("Checkpoint Artifact Size (GiB)")
    ax.set_ylabel("CRIU Stop-the-World Freeze (seconds)")
    ax.set_title("Dedicated CRIU Freeze Profile (4.1 – 36.6 GiB)")
    ax.set_xlim(0, 40)
    ax.set_ylim(0, 260)
    ax.legend(loc="upper left", fontsize=8.0)
    fig.tight_layout()
    save(fig, "07_criu_freeze_profile")


def fig08_oci_streaming_publish():
    pts = np.array([
        [3.08, 39.90], [8.32, 108.86], [9.31, 118.94], [10.13, 120.04],
        [14.09, 167.91], [14.57, 190.22], [16.20, 207.19], [17.27, 219.90],
        [18.30, 192.56], [18.71, 241.51], [22.02, 281.09], [27.74, 409.14],
        [28.20, 364.57], [30.64, 408.58],
    ])
    fig, ax = plt.subplots(figsize=(6.2, 4.3))
    ax.scatter(pts[:, 0], pts[:, 1], color="#009e73", s=55, zorder=4, label="Measured OCI Stream Publish")
    slope, inter = np.polyfit(pts[:, 0], pts[:, 1], 1)
    xs = np.linspace(0, 32, 100)
    ax.plot(xs, slope * xs + inter, color="#009e73", linewidth=1.6, label=f"Linear fit ({1024.0 / slope:.1f} MiB/s)")
    ax.set_xlabel("Checkpoint Artifact Size (GiB)")
    ax.set_ylabel("Async OCI Streaming Publish Time (s)")
    ax.set_title("Zero-Buildah OCI Streaming Publish (3.1 – 30.6 GiB)")
    ax.set_xlim(0, 33)
    ax.set_ylim(0, 460)
    ax.legend(loc="upper left")
    fig.tight_layout()
    save(fig, "08_oci_streaming_publish")


def fig09_breakeven_3regimes():
    opta_s1 = load_json("res_opta-lvl2_s1.json")["total_wall_sec"]
    opta_s3 = load_json("res_opta-lvl2_s2.json")["total_wall_sec"]
    opta_s4 = load_json("res_opta-lvl2_s4.json")["total_wall_sec"]
    optb_s1 = load_json("res_optb-e5large_s1.json")["total_wall_sec"]
    optb_s3 = load_json("res_optb-e5large_s2.json")["total_wall_sec"]
    optb_s4 = load_json("res_optb-e5large_s4.json")["total_wall_sec"]

    regimes = ["Light\n768d, M=16, efC=16\n(26.7 GiB)", "Option A\n768d, M=32, efC=64\n(28.2 GiB)", "Option B\n1024d, M=32, efC=64\n(36.6 GiB)"]
    s1 = [594.82, opta_s1, optb_s1]
    s3 = [888.58, opta_s3, optb_s3]
    s4 = [1096.22, opta_s4, optb_s4]

    fig, ax = plt.subplots(figsize=(7.2, 4.4))
    x = np.arange(len(regimes))
    w = 0.25
    ax.bar(x - w, s1, w, color="#56b4e9", edgecolor="black", linewidth=0.6, label="S1: No Failure, No C/R")
    ax.bar(x, s3, w, color="#d55e00", edgecolor="black", linewidth=0.6, label="S3: Fail 50.9%, No C/R")
    ax.bar(x + w, s4, w, color="#009e73", edgecolor="black", linewidth=0.6, label="S4: Fail 50.9%, With C/R")

    for i in range(len(regimes)):
        d = s4[i] - s3[i]
        sign = "+" if d > 0 else ""
        col = "#006b4f" if d < 0 else "#a63603"
        ax.text(x[i] - w, s1[i] + 35, f"{s1[i]:.0f}s", ha="center", va="bottom", fontsize=8.2)
        ax.text(x[i], s3[i] + 35, f"{s3[i]:.0f}s", ha="center", va="bottom", fontsize=8.2)
        ax.text(x[i] + w, s4[i] + 35, f"{s4[i]:.0f}s\n({sign}{d:.0f}s)", ha="center", va="bottom", fontsize=8.2, fontweight="bold", color=col)

    ax.set_xticks(x)
    ax.set_xticklabels(regimes)
    ax.set_ylabel("Total Wall-Clock Time (seconds)")
    ax.set_title("Workload Scale Break-Even Across Regimes (8.84M)")
    ax.set_ylim(0, 3250)
    ax.legend(loc="upper left")
    fig.tight_layout()
    save(fig, "09_breakeven_3regimes")


if __name__ == "__main__":
    fig01_ablation_throughput()
    fig02_ablation_daemon_ram()
    fig03_all_scenarios_s1_s2_s3_s4()
    fig04_post_failure_recovery()
    fig05_failure_free_breakdown()
    fig06_failure_free_latency()
    fig07_criu_freeze_profile()
    fig08_oci_streaming_publish()
    fig09_breakeven_3regimes()
    print("All 9 single-panel figures generated successfully.")
