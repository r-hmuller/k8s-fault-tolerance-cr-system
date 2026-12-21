#!/usr/bin/env python3
"""Generate publication-quality figures (PNG 300 DPI + PDF) for the PhD paper.

Reads raw experimental JSONs from ../raw-data/ and consolidated ablation/scaling
telemetry, writing outputs to ../figures/.
"""

import json
import os
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

_HERE = Path(__file__).resolve().parent
ROOT = _HERE.parent if (_HERE.parent / "raw-data").is_dir() else _HERE.parent.parent
RAW = ROOT / "raw-data"
FIG = ROOT / "figures" / "combined" if (ROOT / "figures" / "combined").is_dir() else ROOT / "figures"
FIG.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10.5,
    "axes.titlesize": 12,
    "axes.titleweight": "bold",
    "axes.labelsize": 10.5,
    "legend.fontsize": 9.2,
    "xtick.labelsize": 9.5,
    "ytick.labelsize": 9.5,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.alpha": 0.28,
    "grid.linestyle": "--",
})


def load_json(name: str) -> dict:
    with open(RAW / name, "r") as f:
        return json.load(f)


def save_fig(fig, stem: str):
    fig.savefig(FIG / f"{stem}.png", dpi=300, bbox_inches="tight")
    fig.savefig(FIG / f"{stem}.pdf", bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {FIG / (stem + '.png')} and .pdf")


# ---------------------------------------------------------------------------
# Figure 1: k8s-cr-daemon Ablation (Publish Throughput & Daemon Memory Peak)
# ---------------------------------------------------------------------------
def plot_fig1_ablation():
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.4))

    # Left panel: Publish time & effective throughput on 3.08 GiB (1M) & 10+ GiB (8.84M)
    labels = [
        "Baseline\n(buildah, 11.2 GiB)",
        "Level 1\n(in-place, 3.08 GiB)",
        "Level 2\n(oci-stream, 3.08 GiB)",
    ]
    throughputs_1m = [15.5, 23.2, 79.0]
    colors = ["#8c8c8c", "#e69f00", "#0072b2"]

    bars = ax1.bar(labels, throughputs_1m, color=colors, width=0.55, edgecolor="black", linewidth=0.7)
    ax1.set_ylabel("Effective Publish Throughput (MiB/s)")
    ax1.set_title("(a) OCI Checkpoint Publish Throughput")
    ax1.set_ylim(0, 104)
    for bar, val, speedup in zip(bars, throughputs_1m, ["1.0× base", "1.5× base", "3.4× L1 / 5.1× base"]):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val + 2.2,
            f"{val:.1f} MiB/s\n({speedup})",
            ha="center",
            va="bottom",
            fontsize=9.2,
            fontweight="bold",
        )

    # Right panel: Daemon RAM Peak on Full MS MARCO 8.84M (log scale!)
    labels_ram = [
        "Level 1 Branch\n(buildah in-place,\nfull 8.84M)",
        "Level 2 Branch\n(oci-streaming-go,\nfull 8.84M M=16)",
        "Level 2 Branch\n(oci-streaming-go,\nfull 8.84M M=32)",
    ]
    ram_mib = [28672.0, 27.6, 22.25]  # 28.0 GiB vs 27.6 MiB vs 22.25 MiB
    colors_ram = ["#d55e00", "#0072b2", "#009e73"]

    bars2 = ax2.bar(labels_ram, ram_mib, color=colors_ram, width=0.55, edgecolor="black", linewidth=0.7)
    ax2.set_yscale("log")
    ax2.set_ylabel("Daemon Peak Memory (MiB, log scale)")
    ax2.set_title("(b) k8s-cr-daemon Peak RAM on Full 8.84M")
    ax2.set_ylim(5, 120000)
    annots = ["28.0 GiB\n(OOM/timeout collapse)", "27.6 MiB\n(1,038× less RAM)", "22.25 MiB\n(1,288× less RAM)"]
    for bar, val, txt in zip(bars2, ram_mib, annots):
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.35,
            txt,
            ha="center",
            va="bottom",
            fontsize=8.8,
            fontweight="bold",
        )

    fig.suptitle("k8s-cr-daemon Optimization Ablation: Buildah vs. Zero-Buildah OCI Streaming", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    save_fig(fig, "fig1_ablation_publish_ram")


# ---------------------------------------------------------------------------
# Figure 2: Break-Even Analysis across the 3 Workload Regimes (S1 vs S2 vs S4)
# ---------------------------------------------------------------------------
def plot_fig2_breakeven():
    opta_s1 = load_json("res_opta-lvl2_s1.json")
    opta_s2 = load_json("res_opta-lvl2_s2.json")
    opta_s4 = load_json("res_opta-lvl2_s4.json")

    optb_s1 = load_json("res_optb-e5large_s1.json")
    optb_s2 = load_json("res_optb-e5large_s2.json")
    optb_s4 = load_json("res_optb-e5large_s4.json")

    regimes = [
        "Light\n768d, M=16, efC=16\n(26.7 GiB RSS)",
        "Option A (Heavy HNSW)\n768d, M=32, efC=64\n(28.2 GiB RSS)",
        "Option B (e5-large-v2)\n1024d, M=32, efC=64\n(36.6 GiB RSS)",
    ]

    s1_tot = [594.82, opta_s1["total_wall_sec"], optb_s1["total_wall_sec"]]
    s2_tot = [888.58, opta_s2["total_wall_sec"], optb_s2["total_wall_sec"]]
    s4_tot = [1096.22, opta_s4["total_wall_sec"], optb_s4["total_wall_sec"]]

    s2_post = [597.47, opta_s2["recovery_to_completion_sec"], optb_s2["recovery_to_completion_sec"]]
    s4_post = [706.74, opta_s4["post_failure_to_100pct_sec"], optb_s4["post_failure_to_100pct_sec"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.7))
    x = np.arange(len(regimes))
    w = 0.25

    b1 = ax1.bar(x - w, s1_tot, w, label="S1: No Failure (Baseline)", color="#56b4e9", edgecolor="black", linewidth=0.6)
    b2 = ax1.bar(x, s2_tot, w, label="S3: Fail 50.9%, No C/R", color="#d55e00", edgecolor="black", linewidth=0.6)
    b3 = ax1.bar(x + w, s4_tot, w, label="S4: Fail 50.9%, Ours (OCI Stream)", color="#009e73", edgecolor="black", linewidth=0.6)

    ax1.set_xticks(x)
    ax1.set_xticklabels(regimes)
    ax1.set_ylabel("Total Wall-Clock Time (seconds)")
    ax1.set_title("(a) End-to-End Execution Time (S1 vs. S3 vs. S4)")
    ax1.set_ylim(0, 3250)
    ax1.legend(loc="upper left")

    for bars in (b1, b2, b3):
        for bar in bars:
            h = bar.get_height()
            ax1.text(bar.get_x() + bar.get_width() / 2, h + 35, f"{h:.0f}s", ha="center", va="bottom", fontsize=8.3)

    # Annotate S4 vs S2 deltas
    deltas = [s4 - s2 for s4, s2 in zip(s4_tot, s2_tot)]
    for i, d in enumerate(deltas):
        color = "#006b4f" if d < 0 else "#a63603"
        sign = "" if d < 0 else "+"
        ax1.annotate(
            f"{sign}{d:.1f}s",
            xy=(x[i] + w, s4_tot[i] + 180),
            ha="center",
            fontsize=9,
            fontweight="bold",
            color=color,
        )

    # Right panel: Post-failure recovery to 100% completion
    w2 = 0.32
    p2 = ax2.bar(x - w2 / 2, s2_post, w2, label="S2: Restart from Scratch", color="#d55e00", edgecolor="black", linewidth=0.6)
    p4 = ax2.bar(x + w2 / 2, s4_post, w2, label="S3: Ours (Restore + Replay)", color="#009e73", edgecolor="black", linewidth=0.6)

    ax2.set_xticks(x)
    ax2.set_xticklabels(regimes)
    ax2.set_ylabel("Post-Failure Time to 100% Completion (seconds)")
    ax2.set_title("(b) Post-Failure Recovery to Completion (MTTR-to-Done)")
    ax2.set_ylim(0, 2180)
    ax2.legend(loc="upper left")

    for i in range(len(regimes)):
        pct = (s4_post[i] - s2_post[i]) / s2_post[i] * 100.0
        ax2.text(x[i] - w2 / 2, s2_post[i] + 25, f"{s2_post[i]:.0f}s", ha="center", va="bottom", fontsize=8.5)
        ax2.text(x[i] + w2 / 2, s4_post[i] + 25, f"{s4_post[i]:.0f}s\n({pct:.1f}%)", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color="#006b4f")

    fig.suptitle("MS MARCO Passage (8.84M) Fault-Tolerance Break-Even Across Workload Regimes", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    save_fig(fig, "fig2_breakeven_3regimes")


# ---------------------------------------------------------------------------
# Figure 3: Stacked Time Breakdown of S4 across the 3 Regimes
# ---------------------------------------------------------------------------
def plot_fig3_s4_breakdown():
    opta_s4 = load_json("res_opta-lvl2_s4.json")
    optb_s4 = load_json("res_optb-e5large_s4.json")

    regimes = [
        "Light\n(768d, M=16)",
        "Option A\n(768d, M=32, efC=64)",
        "Option B\n(1024d, M=32, efC=64)",
    ]

    # Components (seconds)
    pre_fail_compute = [302.5, opta_s4["wall_to_50pct_sec"] - 39.11, optb_s4["wall_to_50pct_sec"] - 114.37]
    pre_fail_freeze = [44.48, 39.11, 114.37]
    extra_publish_wait = [29.8, opta_s4["extra_wait_for_publish_sec"], optb_s4["extra_wait_for_publish_sec"]]
    pull_restore = [229.5, opta_s4["pull_and_restore_sec"], optb_s4["pull_and_restore_sec"]]
    canary_replay = [82.0, opta_s4["canary_and_replay_sec"], optb_s4["canary_and_replay_sec"]]
    post_fail_freeze = [62.04, 78.32 + 110.42, 99.77]
    post_fail_compute = [
        946.27 - (302.5 + 44.48 + 29.8 + 229.5 + 82.0 + 62.04),
        opta_s4["remaining_50_to_100_sec"] - (78.32 + 110.42),
        optb_s4["remaining_50_to_100_sec"] - 99.77,
    ]

    components = [
        ("Compute 0% → 50.9%", pre_fail_compute, "#56b4e9"),
        ("CRIU Freeze (Pre-Fail)", pre_fail_freeze, "#e69f00"),
        ("Extra Wait for Publish", extra_publish_wait, "#f0e442"),
        ("Pull + CRI-O/CRIU Restore", pull_restore, "#d55e00"),
        ("Canary + Ordered Replay", canary_replay, "#cc79a7"),
        ("Compute 50.9% → 100%", post_fail_compute, "#0072b2"),
        ("CRIU Freeze (Post-Fail)", post_fail_freeze, "#a65628"),
    ]

    fig, ax = plt.subplots(figsize=(9.5, 4.8))
    x = np.arange(len(regimes))
    bottom = np.zeros(len(regimes))

    for label, vals, color in components:
        vals_arr = np.array(vals)
        ax.bar(x, vals_arr, width=0.48, bottom=bottom, label=label, color=color, edgecolor="black", linewidth=0.5)
        bottom += vals_arr

    # Plot S2 total reference markers
    s2_refs = [888.58, 2387.98, 2729.61]
    for i, ref in enumerate(s2_refs):
        ax.hlines(ref, x[i] - 0.32, x[i] + 0.32, colors="black", linestyles="--", linewidth=1.8, label="S2 Total (No C/R)" if i == 0 else None)
        ax.text(x[i] + 0.34, ref, f"S2: {ref:.0f}s", va="center", fontsize=8.8, fontweight="bold")

    for i, tot in enumerate(bottom):
        y_pos = max(tot, s2_refs[i]) + 55
        ax.text(x[i], y_pos, f"S3: {tot:.0f}s", ha="center", va="bottom", fontsize=9.2, fontweight="bold", color="#006b4f")

    ax.set_xticks(x)
    ax.set_xticklabels(regimes)
    ax.set_ylabel("Wall-Clock Time (seconds)")
    ax.set_title("S3 End-to-End Time Breakdown vs. S2 Reference (Dashed Line)")
    ax.set_xlim(-0.5, 2.85)
    ax.set_ylim(0, 3150)
    ax.legend(bbox_to_anchor=(1.02, 1), loc="upper left", frameon=True)

    fig.tight_layout()
    save_fig(fig, "fig3_s4_time_breakdown")


# ---------------------------------------------------------------------------
# Figure 4: Dedicated 7-Point CRIU Freeze Profile (4.1–36.6 GiB) & OCI Publish
# ---------------------------------------------------------------------------
def plot_fig4_scaling():
    # Load dedicated 7-point freeze profile from raw-data/freeze_profile_1024d.jsonl
    prof_rows = []
    with open(RAW / "freeze_profile_1024d.jsonl", "r") as f:
        for line in f:
            if line.strip():
                prof_rows.append(json.loads(line))
    prof_gib = np.array([r["artifact_gib"] for r in prof_rows])
    prof_sec = np.array([r["freeze_sec"] for r in prof_rows])

    publish_pts = np.array([
        [3.08, 39.90],
        [8.32, 108.86],
        [9.31, 118.94],
        [10.13, 120.04],
        [14.09, 167.91],
        [14.57, 190.22],
        [16.20, 207.19],
        [17.27, 219.90],
        [18.30, 192.56],
        [18.71, 241.51],
        [22.02, 281.09],
        [27.74, 409.14],
        [28.20, 364.57],
    ])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.6))

    # Left: Dedicated 7-point CRIU Freeze Profile showing 2 NVMe regimes + 120s Kubelet ceiling
    low_mask = prof_gib <= 20.0
    high_mask = prof_gib >= 24.0
    ax1.scatter(prof_gib[low_mask], prof_sec[low_mask], color="#0072b2", s=60, zorder=4, label="NVMe write-buffer regime (≤19 GiB: ~4.44 s/GiB)")
    ax1.scatter(prof_gib[high_mask], prof_sec[high_mask], color="#d55e00", s=60, zorder=4, label="Sustained TLC regime (≥25 GiB: ~6.17 s/GiB)")
    ax1.plot(prof_gib, prof_sec, color="#444444", linestyle="-", linewidth=1.3, alpha=0.75, zorder=3)

    ax1.axhline(120.0, color="#b2182b", linestyle="--", linewidth=1.8, label="Default Kubelet CRI Timeout (120 s)")
    ax1.annotate("Unlocked up to 36.6 GiB\nwith ?timeout=300", xy=(31.07, 190.0), xytext=(28.5, 72),
                 arrowprops=dict(arrowstyle="->", color="#d55e00", lw=1.4), fontsize=8.6, fontweight="bold", color="#a63603", ha="center")

    for g, s in zip(prof_gib, prof_sec):
        ax1.text(g, s + 6.5, f"{s:.0f}s", ha="center", va="bottom", fontsize=8.0)

    ax1.set_xlabel("Checkpoint Artifact Size (GiB)")
    ax1.set_ylabel("CRIU Stop-the-World Freeze (seconds)")
    ax1.set_title("(a) Dedicated CRIU Freeze Profile (4.1 – 36.6 GiB)")
    ax1.set_xlim(0, 40)
    ax1.set_ylim(0, 260)
    ax1.legend(loc="upper left", fontsize=8.0)

    # Right: OCI Streaming Publish vs Snapshot Size (up to 28.2 GiB / 30.3 GB)
    ax2.scatter(publish_pts[:, 0], publish_pts[:, 1], color="#009e73", s=55, zorder=4, label="Measured OCI Stream Publish")
    slope_p, inter_p = np.polyfit(publish_pts[:, 0], publish_pts[:, 1], 1)
    xs2 = np.linspace(0, 30, 100)
    eff_mibs = 1024.0 / slope_p
    ax2.plot(xs2, slope_p * xs2 + inter_p, color="#009e73", linestyle="-", linewidth=1.6, label=f"Linear fit ({eff_mibs:.1f} MiB/s)")

    ax2.set_xlabel("Checkpoint Artifact Size (GiB)")
    ax2.set_ylabel("Async OCI Streaming Publish Time (seconds)")
    ax2.set_title("(b) Zero-Buildah OCI Streaming Publish (3.1 – 28.2 GiB)")
    ax2.set_xlim(0, 31)
    ax2.set_ylim(0, 450)
    ax2.legend(loc="upper left", fontsize=8.8)

    fig.suptitle("Checkpoint Cost Scaling Across 3.1 GiB – 36.6 GiB Stateful FAISS Processes", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    save_fig(fig, "fig4_freeze_publish_scaling")


# ---------------------------------------------------------------------------
# Figure 5: Controlled Failure-Point Sweep (30.5%, 50.9%, 80.3%) at I = 778s
# ---------------------------------------------------------------------------
def plot_fig5_failpoint_sweep():
    s1_v2 = load_json("res_optb-v2-k8s_s1.json")["total_wall_sec"]
    f30_s2 = load_json("res_optb-v2-f30-80_30pct_s2.json")
    f30_s3 = load_json("res_optb-v2-y778_s4_30pct_778s.json")
    f50_s2 = load_json("res_optb-v2-k8s_s2.json")
    f50_s3 = load_json("res_optb-v2-y778-50-imm.json")
    f80_s2 = load_json("res_optb-v2-f30-80_80pct_s2.json")
    f80_s3 = load_json("res_optb-v2-f30-80_80pct_s3.json")

    labels = [
        "30.5% Fail (538s)\n(pre-Gen1, 27 replayed)",
        "50.9% Fail (988s)\n(during publish, 45 replayed)",
        "80.3% Fail (1433s)\n(32 batches replayed)",
    ]

    s2_tot = [f30_s2["total_wall_sec"], f50_s2["total_wall_sec"], f80_s2["total_wall_sec"]]
    s3_tot = [f30_s3["total_wall_sec"], f50_s3["total_wall_sec"], f80_s3["total_wall_sec"]]

    s2_post = [f30_s2["recovery_to_completion_sec"], f50_s2["recovery_to_completion_sec"], f80_s2["recovery_to_completion_sec"]]
    s3_post = [f30_s3["post_failure_to_100pct_sec"], f50_s3["post_failure_to_100pct_sec"], f80_s3["post_failure_to_100pct_sec"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.7))
    x = np.arange(len(labels))
    w = 0.32

    ax1.bar(x - w / 2, s2_tot, w, label="S3: Fail, No C/R (Restart)", color="#d55e00", edgecolor="black", linewidth=0.6)
    ax1.bar(x + w / 2, s3_tot, w, label="S4: Fail, Ours (I=778s, K8sPodDetector)", color="#009e73", edgecolor="black", linewidth=0.6)
    ax1.axhline(s1_v2, color="#0072b2", linestyle="--", linewidth=1.7, label=f"S1: No Failure Baseline ({s1_v2:.0f}s)")

    for i in range(len(labels)):
        d = s3_tot[i] - s2_tot[i]
        sign = "+" if d > 0 else ""
        col = "#006b4f" if d <= 0 else "#a63603"
        ax1.text(x[i] - w / 2, s2_tot[i] + 40, f"{s2_tot[i]:.0f}s", ha="center", va="bottom", fontsize=8.5)
        ax1.text(x[i] + w / 2, s3_tot[i] + 40, f"{s3_tot[i]:.0f}s\n({sign}{d:.0f}s)", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color=col)

    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Total Wall-Clock Time (seconds)")
    ax1.set_title("(a) End-to-End Time (Fixed Young M=1h, I=778s)")
    ax1.set_ylim(0, 3750)
    ax1.legend(loc="upper left", fontsize=8.4)

    ax2.bar(x - w / 2, s2_post, w, label="S3: Restart from Scratch", color="#d55e00", edgecolor="black", linewidth=0.6)
    ax2.bar(x + w / 2, s3_post, w, label="S4: Ours (Restore + Replay)", color="#009e73", edgecolor="black", linewidth=0.6)

    for i in range(len(labels)):
        pct = (s3_post[i] - s2_post[i]) / s2_post[i] * 100.0
        sign = "+" if pct > 0 else ""
        col = "#006b4f" if pct <= 0 else "#a63603"
        ax2.text(x[i] - w / 2, s2_post[i] + 30, f"{s2_post[i]:.0f}s", ha="center", va="bottom", fontsize=8.5)
        ax2.text(x[i] + w / 2, s3_post[i] + 30, f"{s3_post[i]:.0f}s\n({sign}{pct:.1f}%)", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color=col)

    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylabel("Post-Failure Time to 100% Completion (seconds)")
    ax2.set_title("(b) Post-Failure Recovery to Completion")
    ax2.set_ylim(0, 2320)
    ax2.legend(loc="upper right", fontsize=8.5)

    fig.suptitle("Controlled Failure-Point Sweep (I=778s) on Decoupled v2 Stack (1024d, 36.6 GiB)", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    save_fig(fig, "fig5_failpoint_sweep_30_50_80")


# ---------------------------------------------------------------------------
# Figure 6: Failure-Free Overhead Decomposition & Per-Batch Latency (S1 vs S1-CR)
# ---------------------------------------------------------------------------
def plot_fig6_failure_free_overhead():
    s1 = load_json("res_optb-v2-k8s_s1.json")
    ffo = load_json("res_optb-v2-ffo_s1_cr.json")

    t_base = s1["total_wall_sec"]            # 1783.95
    t_ffo = ffo["total_wall_sec"]            # 2076.22
    t_f1 = 70.87                             # Gen 1 freeze (17.40 GB)
    t_f2 = 189.96                            # Gen 2 freeze (32.90 GB)
    t_proxy = t_ffo - t_base - t_f1 - t_f2   # 31.44s (+1.76%)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.8, 4.6))

    # Left panel: Stacked breakdown of S1 vs S1-CR
    x = np.array([0, 1])
    w = 0.48
    ax1.bar(x[0], t_base, w, color="#56b4e9", edgecolor="black", linewidth=0.6, label="Base Compute (FAISS HNSW)")
    ax1.bar(x[1], t_base, w, color="#56b4e9", edgecolor="black", linewidth=0.6)
    ax1.bar(x[1], t_proxy, w, bottom=t_base, color="#009e73", edgecolor="black", linewidth=0.6, label=f"Residual: Proxy + Async OCI + Var. (+{t_proxy:.1f}s / +1.8%)")
    ax1.bar(x[1], t_f1, w, bottom=t_base + t_proxy, color="#e69f00", edgecolor="black", linewidth=0.6, label=f"CRIU Freeze Gen 1 (17.4 GB: {t_f1:.1f}s)")
    ax1.bar(x[1], t_f2, w, bottom=t_base + t_proxy + t_f1, color="#d55e00", edgecolor="black", linewidth=0.6, label=f"CRIU Freeze Gen 2 (32.9 GB: {t_f2:.1f}s)")

    ax1.text(x[0], t_base + 35, f"{t_base:.0f}s\n(Baseline)", ha="center", va="bottom", fontsize=9.2, fontweight="bold")
    ax1.text(x[1], t_ffo + 35, f"{t_ffo:.0f}s\n(+16.4% total)", ha="center", va="bottom", fontsize=9.2, fontweight="bold", color="#a63603")

    ax1.set_xticks(x)
    ax1.set_xticklabels(["S1: Direct\n(No C/R)", "S2: With C/R\n(I=778s, No Failure)"])
    ax1.set_ylabel("Total Wall-Clock Time (seconds)")
    ax1.set_title("(a) Failure-Free Time Breakdown (50.3 GB streamed)")
    ax1.set_xlim(-0.55, 1.55)
    ax1.set_ylim(0, 2450)
    ax1.legend(loc="lower left", fontsize=8.0, framealpha=0.94)

    # Right panel: Per-batch latency (p50 and p95)
    metrics = ["Median (p50)", "95th Percentile (p95)"]
    s1_lat = [s1["latency_sec"]["p50"], s1["latency_sec"]["p95"]]
    ffo_lat = [ffo["latency_sec"]["p50"], ffo["latency_sec"]["p95"]]

    xm = np.arange(len(metrics))
    w2 = 0.32
    ax2.bar(xm - w2 / 2, s1_lat, w2, label="S1: Direct (No C/R)", color="#56b4e9", edgecolor="black", linewidth=0.6)
    ax2.bar(xm + w2 / 2, ffo_lat, w2, label="S2: With C/R (Async OCI)", color="#009e73", edgecolor="black", linewidth=0.6)

    for i in range(len(metrics)):
        pct = (ffo_lat[i] - s1_lat[i]) / s1_lat[i] * 100.0
        ax2.text(xm[i] - w2 / 2, s1_lat[i] + 0.45, f"{s1_lat[i]:.2f}s", ha="center", va="bottom", fontsize=9.0)
        ax2.text(xm[i] + w2 / 2, ffo_lat[i] + 0.45, f"{ffo_lat[i]:.2f}s\n(+{pct:.1f}%)", ha="center", va="bottom", fontsize=9.0, fontweight="bold", color="#006b4f")

    ax2.set_xticks(xm)
    ax2.set_xticklabels(metrics)
    ax2.set_ylabel("Per-Batch Latency (seconds, 100k vecs)")
    ax2.set_title("(b) Per-Batch Latency Impact (Non-Freeze Batches)")
    ax2.set_ylim(0, 29)
    ax2.legend(loc="upper left", fontsize=8.6)

    fig.suptitle("Failure-Free Overhead Analysis (e5-large-v2 1024d, 36.6 GiB RSS, I=778s)", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    save_fig(fig, "fig6_failure_free_overhead")


if __name__ == "__main__":
    plot_fig1_ablation()
    plot_fig2_breakeven()
    plot_fig3_s4_breakdown()
    plot_fig4_scaling()
    plot_fig5_failpoint_sweep()
    plot_fig6_failure_free_overhead()
    print("All 6 figures generated successfully.")
