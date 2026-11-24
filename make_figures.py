"""make_figures.py - figures for the paper from results_new/*.json (run experiments_w3c.py first)."""
import json
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

R = json.load(open("results_new/w3c_results.json"))
OUT = sys.argv[1] if len(sys.argv) > 1 else "results_new"
NAVY, TEAL, BLUE, LIGHT, GREY = "#1c355e", "#6a9e98", "#5b84b1", "#a9bcd6", "#bdbdbd"


def fig3():
    sc = ["clean", "clock_skew", "concurrent", "slow_cascade"]
    series = [("Proposed v6 (template-aware MAD)", [95, 93, 95, 95], NAVY, ""),
              ("-template (v5 service-level MAD)", [96, 94, 93, 92], TEAL, ""),
              ("-MAD (static detector)", [98, 97, 96, 94], BLUE, "//"),
              ("-trace (no DSU merge)", [95, 93, 95, 1], LIGHT, ".."),
              ("-topology (earliest sort)", [83, 0, 29, 89], "#e3e3e3", "xx"),
              ("alertmanager_like (baseline)", [98, 97, 96, 1], "#ffffff", "--")]
    fig = plt.figure(figsize=(15.9, 4.99), dpi=300)
    gs = fig.add_gridspec(1, 2, width_ratios=[3.3, 1], wspace=0.15)
    ax, bx = fig.add_subplot(gs[0]), fig.add_subplot(gs[1])
    x, w = np.arange(4), 0.135
    for k, (n, v, c, h) in enumerate(series):
        xs = x + (k - 2.5) * w
        ax.bar(xs, v, w, label=n, color=c, edgecolor="black", linewidth=0.7, hatch=h)
        for xx, vv in zip(xs, v):
            ax.text(xx, vv + 1.2, f"{vv}%", ha="center", va="bottom", fontsize=6.5)
    ax.set_xticks(x); ax.set_xticklabels(sc, fontsize=11); ax.set_ylim(0, 112); ax.set_yticks(range(0, 101, 20))
    ax.set_ylabel("Exact-set ESR@1 (%)", fontsize=11)
    ax.set_title("(a) Exact-set ESR@1 by failure scenario (100 trials each)", fontsize=12)
    ax.grid(axis="y", ls="--", alpha=.4); ax.set_axisbelow(True)
    ax.legend(ncol=3, fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.09), frameon=False)
    names = ["raw_static", "-MAD\n(static)", "-template\n(v5 MAD)", "Proposed\n(v6 MAD)"]
    vals = [35.32, 12.07, 9.28, 9.41]
    bx.bar(range(4), vals, 0.62, color=[GREY, BLUE, TEAL, NAVY], edgecolor="black", linewidth=0.7)
    for i, v in enumerate(vals):
        bx.text(i, v + 0.6, f"{v:.2f}", ha="center", fontsize=10, fontweight="bold")
    bx.set_xticks(range(4)); bx.set_xticklabels(names, fontsize=9); bx.set_ylim(0, 40)
    bx.set_ylabel("False incidents / trial", fontsize=11)
    bx.set_title("(b) False incidents under no_fault_drift", fontsize=12)
    bx.grid(axis="y", ls="--", alpha=.4); bx.set_axisbelow(True)
    fig.suptitle("Component Ablation and Detector-Granularity Trade-offs", fontsize=14, fontweight="bold",
                 color=NAVY, y=0.99)
    fig.subplots_adjust(left=0.05, right=0.99, top=0.86, bottom=0.22)
    fig.savefig(f"{OUT}/fig3.png", dpi=300)


def fig4():
    e1 = [c for c in R["E1"] if "sampling" not in c]
    covs = [1.0, 0.8, 0.5, 0.2, 0.0]
    fig, ax = plt.subplots(figsize=(8.0, 4.2), dpi=300)
    for drop, col, mk in ((0.0, NAVY, "o"), (0.25, BLUE, "s"), (0.5, TEAL, "^")):
        ys = [next(c for c in e1 if c["edge_drop_p"] == drop and c["log_ctx_p"] == cv)["methods"]["v6 (DSU on)"]["loc"] * 100
              for cv in covs]
        ax.plot([c * 100 for c in covs], ys, marker=mk, color=col, lw=2, label=f"DSU on, edge drop p = {drop:.2f}")
    ys = [next(c for c in e1 if c["edge_drop_p"] == 0.0 and c["log_ctx_p"] == cv)["methods"]["v6 -trace (DSU off)"]["loc"] * 100
          for cv in covs]
    ax.plot([c * 100 for c in covs], ys, marker="x", color="grey", lw=1.5, ls="--", label="DSU off (-trace), p = 0")
    ax.set_xlabel("ERROR log lines carrying trace context (%)", fontsize=10)
    ax.set_ylabel("Exact-set ESR@1 (%)", fontsize=10)
    ax.set_xlim(102, -2); ax.set_ylim(-3, 103)
    ax.set_title("slow_cascade: trace-context coverage and propagation loss (100 trials per point)", fontsize=10.5)
    ax.grid(ls="--", alpha=.4); ax.legend(fontsize=8.5, loc="center left")
    fig.tight_layout(); fig.savefig(f"{OUT}/fig4.png", dpi=300)


def fig5():
    fig, axes = plt.subplots(1, 2, figsize=(12.0, 4.3), dpi=300)
    styles = {"v6, static graph": (GREY, "o", "-"), "v6, trace-derived graph": (NAVY, "s", "-"),
              "v6, call-chain ranking": (TEAL, "^", "--"), "v6, earliest ranking": ("#c0504d", "x", ":")}
    ax = axes[0]
    for topo, alpha in (("9-service", 1.0), ("40-service", 0.55)):
        cells = [c for c in R["E2"] if c["topology"] == topo]
        xs = [c["stale_missing"] * 100 for c in cells]
        for m, (col, mk, ls) in styles.items():
            ax.plot(xs, [c["methods"][m]["loc"] * 100 for c in cells], marker=mk, color=col, ls=ls, alpha=alpha,
                    lw=2, label=f"{m.replace('v6, ', '')} ({topo})")
    ax.set_xlabel("Edges missing from the static service catalogue (%)"); ax.set_ylabel("Exact-set ESR@1 (%)")
    ax.set_title("(a) Outdated catalogue, clock skew 80–250 ms", fontsize=10.5)
    ax.set_ylim(-3, 103); ax.grid(ls="--", alpha=.4); ax.legend(fontsize=6.8, ncol=2, loc="lower left")
    ax = axes[1]
    for topo, alpha in (("9-service", 1.0), ("40-service", 0.55)):
        cells = [c for c in R["E3"] if c["topology"] == topo]
        xs = [c["sampling"] for c in cells]
        for m in ("v6, static graph", "v6, trace-derived graph", "v6, call-chain ranking"):
            col, mk, ls = styles[m]
            ax.plot(xs, [c["methods"][m]["loc"] * 100 for c in cells], marker=mk, color=col, ls=ls, alpha=alpha,
                    lw=2, label=f"{m.replace('v6, ', '')} ({topo})")
    ax.set_xscale("log"); ax.invert_xaxis()
    ax.set_xlabel("Head-based sampling rate (log scale)"); ax.set_ylabel("Exact-set ESR@1 (%)")
    ax.set_title("(b) Sampling rate, 30% of catalogue edges missing", fontsize=10.5)
    ax.set_ylim(-3, 103); ax.grid(ls="--", alpha=.4); ax.legend(fontsize=6.8, loc="lower left")
    fig.tight_layout(); fig.savefig(f"{OUT}/fig5.png", dpi=300)


if __name__ == "__main__":
    fig3(); fig4(); fig5()
    print("ok")
