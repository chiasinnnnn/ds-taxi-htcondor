#!/usr/bin/env python3
"""MERGE job. Run with python3 merge.py after all 30 Stage 2 jobs succeed.

Each observed zone gets one vote. The input effect is the change in mean
daily drop-offs from 2024 to 2025. Outside counts require both endpoints
outside. The difference in these changes is a descriptive comparison.

Inputs under DS_ROOT: stage2/batch_NN.csv and raw/taxi_zone_lookup.csv.
HTCondor also sends crz_zones.csv alongside this script.
Outputs under results/: did_summary.csv, did_comparison.png, zone_changes.png.
"""

import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import matplotlib

matplotlib.use("Agg")  # Execute nodes have no graphical desktop.
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import MaxNLocator, StrMethodFormatter


BATCHES = 30
DRAWS = 1000
SEED = 3204
COLUMNS = ["zone_id", "class", "effect", "ci_low", "ci_high"]
INK, MUTED = "#152F45", "#496176"
COLOURS = {"inside": "#00756D", "outside": "#B54B18", "gap": INK}


def read_batches(root):
    """Validate each CSV before allowing any result to reach UPLOAD."""
    lookup = Path("crz_zones.csv")
    if not lookup.is_file():
        lookup = Path(__file__).with_name("crz_zones.csv")
    zones = pd.read_csv(lookup, usecols=["zone_id", "class"])
    if sorted(zones.zone_id) != list(range(1, 264)):
        raise ValueError("crz_zones.csv must contain IDs 1 to 263 exactly once")
    if not zones["class"].isin(["inside", "outside", "boundary"]).all():
        raise ValueError("Invalid class in crz_zones.csv")
    classes = zones.set_index("zone_id")["class"]

    directory = root / "stage2"
    files = [directory / f"batch_{b:02d}.csv" for b in range(BATCHES)]
    found = set(directory.glob("batch_*.csv"))
    if set(files) != found:
        missing = sorted(p.name for p in set(files) - found)
        extra = sorted(p.name for p in found - set(files))
        raise ValueError(f"Expected batches 00-29. Missing {missing}, unexpected {extra}")

    frames = []
    for b, path in enumerate(files):
        frame = pd.read_csv(path)
        if frame.empty or list(frame.columns) != COLUMNS:
            raise ValueError(f"{path.name}: empty batch or unexpected columns")
        ids = frame.zone_id
        if not ids.isin(classes.index).all() or not (ids % BATCHES == b).all():
            raise ValueError(f"{path.name}: invalid zone or wrong batch")
        if not frame["class"].isin(["inside", "outside"]).all():
            raise ValueError(f"{path.name}: boundary zone or unknown class")
        if not frame["class"].eq(ids.map(classes)).all():
            raise ValueError(f"{path.name}: class disagrees with crz_zones.csv")
        for col in ("effect", "ci_low", "ci_high"):
            frame[col] = pd.to_numeric(frame[col], errors="raise")
            if not np.isfinite(frame[col]).all():
                raise ValueError(f"{path.name}: missing or infinite {col}")
        if (frame.ci_low > frame.ci_high).any():
            raise ValueError(f"{path.name}: reversed interval")
        frames.append(frame)

    data = pd.concat(frames, ignore_index=True).sort_values("zone_id")
    if data.zone_id.duplicated().any():
        raise ValueError("Duplicate zone ID in Stage 2 results")
    eligible = classes[classes != "boundary"].index
    absent = eligible.difference(data.zone_id)
    if len(absent):
        # Stage 2 omits zones with no records on any eligible date.
        print(f"WARNING: omitted eligible zone IDs {absent.tolist()}", file=sys.stderr)

    names = pd.read_csv(root / "raw" / "taxi_zone_lookup.csv",
                        usecols=["LocationID", "Zone"], encoding="utf-8-sig")
    if names.LocationID.duplicated().any():
        raise ValueError("Duplicate LocationID in raw/taxi_zone_lookup.csv")
    names = names.set_index("LocationID")["Zone"]
    data["zone_name"] = data.zone_id.map(names).str.strip()
    if data.zone_name.fillna("").eq("").any():
        raise ValueError("Missing zone name in raw/taxi_zone_lookup.csv")
    return data, absent


def compare(data, absent):
    """Subtract the outside mean change from the inside mean change.

    Resample zones within each group. This explores sensitivity to zone
    composition, assuming independent zones. It does not model shared shocks
    or replace a check of parallel trends. Stage 2 intervals are per zone.
    """
    rng = np.random.default_rng(SEED)
    stats = {}
    draws = {}
    summary = {}
    for group in ("inside", "outside"):
        values = data.loc[data["class"] == group, "effect"].to_numpy(dtype=float)
        n = len(values)
        if n < 2:
            raise ValueError(f"Need at least two observed {group} zones for resampling")
        draws[group] = rng.choice(values, size=(DRAWS, n), replace=True).mean(axis=1)
        low, high = np.percentile(draws[group], [2.5, 97.5])
        stats[group] = (values.mean(), low, high)
        summary[group + "_zones"] = n
        summary[group + "_mean_change"] = values.mean()
        summary[group + "_ci_low"] = low
        summary[group + "_ci_high"] = high

    did = stats["inside"][0] - stats["outside"][0]
    low, high = np.percentile(draws["inside"] - draws["outside"], [2.5, 97.5])
    stats["gap"] = (did, low, high)
    summary.update(did_effect=did, ci_low=low, ci_high=high,
                   unit="drop-offs per zone per day", comparison="2025 minus 2024",
                   weighting="equal per observed zone", interval="95% within-group zone bootstrap",
                   resamples=DRAWS, seed=SEED, omitted_zones=len(absent),
                   omitted_zone_ids=" ".join(map(str, absent)))
    return pd.DataFrame([summary]), stats


def chart(path, title, subtitle, labels, groups, values, footnote):
    """Draw changes as points and intervals on a scale that includes zero."""
    count = len(labels)
    short = count == 3
    fig = plt.figure(figsize=(13, 5.3 if short else 8.2), facecolor="white")
    left = 0.28 if short else 0.37
    ax = fig.add_axes([left, 0.26 if short else 0.18, 0.87 - left, 0.47 if short else 0.63])
    fig.text(0.045, 0.91, title, fontsize=21, weight="bold", color=INK)
    fig.text(0.045, 0.842 if short else 0.86, subtitle, fontsize=12, color=MUTED)
    y = np.arange(count)
    ax.set_ylim(count - 0.45, -0.55)
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=12 if short else 10.5)
    ax.tick_params(axis="y", length=0, pad=12)
    ax.tick_params(axis="x", length=0, pad=7, labelsize=10, colors=MUTED)
    ax.xaxis.set_major_locator(MaxNLocator(nbins=6))
    ax.xaxis.set_major_formatter(StrMethodFormatter("{x:,.4g}"))
    ax.set_xlabel("Change in daily drop-offs per zone", fontsize=11, labelpad=9, color=INK)
    ax.grid(axis="x", color="#E0E8ED", linewidth=0.8)
    ax.axvline(0, color="#758A9B", lw=1.3)
    for spine in ax.spines.values():
        spine.set_visible(False)
    left_edge = min(0, float(np.min(values)))
    right_edge = max(0, float(np.max(values)))
    margin = 0.08 * (right_edge - left_edge) if right_edge > left_edge else 1
    ax.set_xlim(left_edge - margin, right_edge + margin)
    for i, (group, (mean, low, high)) in enumerate(zip(groups, values)):
        colour = COLOURS[group]
        label = ax.get_yticklabels()[i]
        label.set_color(colour)
        if group == "gap":
            label.set_weight("bold")
        if i and groups[i-1] != group and (not short or group == "gap"):
            ax.axhline(i - 0.5, color="#D5E0E6", lw=1)
        ax.hlines(i, low, high, color=colour, lw=3)
        marker = {"inside": "o", "outside": "s", "gap": "D"}[group]
        ax.scatter(mean, i, s=95 if short else 60, marker=marker,
                   color=colour, edgecolor="white", zorder=3)
        text = f"{mean:+,.2f}" if abs(mean) >= 0.005 else f"{mean:,.3g}"
        ax.text(1.03, i, text, transform=ax.get_yaxis_transform(), va="center",
                color=colour, weight="bold", fontsize=12 if short else 10.5)
    fig.text(0.045, 0.038, footnote, fontsize=10, color=MUTED)
    fig.savefig(path, dpi=160, bbox_inches="tight", pad_inches=0.25)
    plt.close(fig)


def run(root):
    data, absent = read_batches(root)
    summary, stats = compare(data, absent)
    counts = data["class"].value_counts()
    # Show up to five zones per group. The sorted IDs break ties.
    top = []
    for group in ("inside", "outside"):
        part = data[data["class"] == group]
        top.append(part.loc[part.effect.abs().nlargest(5).index])
    selected = pd.concat(top)
    out = root / "results"
    out.mkdir(parents=True, exist_ok=True)
    # Finish rendering both charts before publishing the summary.
    with TemporaryDirectory(dir=out) as folder:
        temp = Path(folder)
        chart(temp / "did_comparison.png", "Daily drop-offs inside and outside the charging zone",
              "Change from 2024 to 2025, with equal weight for each observed taxi zone.",
              [f"Inside ({counts['inside']} zones)", f"Outside ({counts['outside']} zones)",
               "Inside minus outside"],
              ["inside", "outside", "gap"], [stats[k] for k in ("inside", "outside", "gap")],
              "Lines show 95% zone bootstrap intervals. Outside trips start and end outside the charging zone.")
        chart(temp / "zone_changes.png", "Taxi zones with the largest changes in daily drop-offs",
              "Up to five zones per group, ranked by the size of the change from 2024 to 2025 in either direction.",
              [f"{name} ({int(zid)})" for name, zid in zip(selected.zone_name, selected.zone_id)],
              selected["class"].tolist(), selected[["effect", "ci_low", "ci_high"]].to_numpy(),
              "Circles mark inside zones and squares mark outside zones. Lines show 95% intervals from resampling blocks of days.")
        summary.to_csv(temp / "did_summary.csv", index=False, float_format="%.10f")
        for name in ("did_comparison.png", "zone_changes.png", "did_summary.csv"):
            os.replace(temp / name, out / name)

    did, low, high = stats["gap"]
    print(f"MERGE: {BATCHES} batches, {counts['inside']} inside and {counts['outside']} outside zones")
    print(f"Mean change: inside {stats['inside'][0]:+.4f}, outside {stats['outside'][0]:+.4f}")
    print(f"DiD: {did:+.4f} drop-offs per zone per day (95% zone bootstrap: {low:+.4f} to {high:+.4f})")
    print(f"PASS: wrote did_summary.csv, did_comparison.png and zone_changes.png to {out}")


if __name__ == "__main__":
    if len(sys.argv) != 1:
        sys.exit("Usage: python3 merge.py")
    try:
        run(Path(os.environ.get("DS_ROOT", "/mnt/gluster/ds")))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        sys.exit(f"merge: ERROR {exc}")
