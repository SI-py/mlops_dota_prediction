"""Plot aggregate temporal coverage and matched development evaluation."""

import argparse
import json
import os
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/dotapulse-matplotlib")
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--collection", type=Path, required=True)
    parser.add_argument("--evaluation", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    old = json.loads(args.previous.read_text())
    manifest = json.loads((args.collection / "manifest.json").read_text())
    sampled = [
        row
        for entry in manifest
        if entry.get("success")
        for row in json.loads((args.collection / entry["raw_file"]).read_text())["rows"]
    ]
    first = int(datetime(2026, 11, 16, tzinfo=UTC).timestamp()) // 3600
    last = int(datetime(2026, 12, 10, tzinfo=UTC).timestamp()) // 3600
    days = [datetime.fromtimestamp(i * 3600, UTC).strftime("%b %d") for i in range(first, last, 24)]
    fig, axes = plt.subplots(3, 1, figsize=(11, 8.6), gridspec_kw={"height_ratios": [1, 1, 2.7]})
    fig.set_facecolor("#f8fafc")
    for ax, rows, title in zip(
        axes[:2],
        [old, sampled],
        [
            "Original data: 6,493 matches in 11 UTC-hour buckets",
            "Fixed hourly sample: 38,315 matches in all 480 planned hours",
        ],
        strict=True,
    ):
        counts = Counter(int(row["start_time"]) // 3600 for row in rows)
        scale = max(counts.values())
        matrix = np.array([counts.get(hour, 0) for hour in range(first, last)]).reshape(-1, 24).T
        im = ax.imshow(matrix, aspect="auto", origin="lower", vmin=0, vmax=scale, cmap="Blues")
        ax.set_title(title, loc="left", fontsize=12, weight="bold")
        ax.set_yticks([0, 6, 12, 18, 23], ["00", "06", "12", "18", "23"])
        ax.set_ylabel("UTC hour")
        ax.set_xticks(range(len(days)), days, rotation=45, ha="right", fontsize=8)
        colorbar = fig.colorbar(im, ax=ax, label="Matches / hour", fraction=0.025, pad=0.02)
        colorbar.set_ticks([0, scale / 2, scale])
    report = json.loads(args.evaluation.read_text())["research"]
    values = report["final_development_validation"]["metrics"]
    keys = [
        "previous_draft",
        "causal_side_prior",
        "clock_only",
        "causal_hero_meta",
        report["exported_linear_candidate"],
    ]
    labels = [
        "Previous draft model",
        "Causal side prior",
        "Clock only",
        "Hero-meta baseline",
        "New roster candidate",
    ]
    ax = axes[2]
    colors = ["#94a3b8", "#64748b", "#64748b", "#b45309", "#0f766e"]
    for i, (key, color) in enumerate(zip(keys, colors, strict=True)):
        loss = values[key]["logloss"]
        ax.hlines(i, 0.680, loss, color=color, linewidth=4)
        ax.plot(loss, i, "o", color=color, markersize=8)
        ax.text(loss + 0.0004, i, f"{loss:.4f}", va="center", fontsize=10)
    ax.set_yticks(range(len(labels)), labels)
    ax.invert_yaxis()
    ax.set_xlim(0.680, 0.7015)
    ax.set_xlabel("Match-balanced log loss (lower is better)")
    ax.set_title(
        "Dec 7–8 development confirmation · 3,838 common matches",
        loc="left",
        fontsize=12,
        weight="bold",
    )
    ax.grid(axis="x", color="#e2e8f0")
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    fig.text(
        0.03,
        0.018,
        "Development evidence only. Candidate superiority over hero-meta is unproven; "
        "paired match interval includes zero.\nFuture holdout: Dec 10–12 UTC. "
        "Hourly quotas describe this sampled source, not all Dota matches.",
        fontsize=9,
        color="#475569",
    )
    fig.tight_layout(rect=(0.01, 0.075, 0.99, 0.995), h_pad=1.5)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output.with_suffix(".png"), dpi=170)
    fig.savefig(args.output.with_suffix(".svg"))
    print(args.output.with_suffix(".png"))


if __name__ == "__main__":
    main()
