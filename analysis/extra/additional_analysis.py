#!/usr/bin/env python3
# NET3204, YJ. AI-assisted by OpenAI ChatGPT (implementation and local tests).
# Adapted from this team's analysis/stage2.py and analysis/merge.py at 99282c5:
# eligibility, paired dates, equal zone weights, zone bootstrap and plot colours.
# The percentage-point comparison and monthly series are additional analyses.
"""Run python3 additional_analysis.py on a free exec node after notifying the team.

Read only the preserved gluster-2n-r2 snapshot. Ignore DS_ROOT so a benchmark's
working directory cannot be selected by accident. Requires pandas, NumPy,
PyArrow and Matplotlib, as used in the main workflow.

The level DiD compares changes in group means. The percentage-point DiD
compares each group's growth from its own 2024 mean. Neither establishes
causation. Only the 2024 portion of the chart checks pre-policy trends.
Method background (no external code copied):
https://blogs.worldbank.org/en/impactevaluations/what-are-we-estimating-when-we-estimate-difference-differences
https://blogs.worldbank.org/en/impactevaluations/revisiting-difference-differences-parallel-trends-assumption-part-i-pre-trend
Policy date: https://www.mta.info/document/131571 (p. 1).
"""

import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd


SNAPSHOT = Path("/mnt/gluster/ds/dev/full_13dec")
GROUPS = ("inside", "outside")
FLEETS = {"yellow", "green", "fhvhv"}
KEYS = ["fleet", "date", "hour", "zone_id"]
COUNTS = ["trips_to", "trips_to_out"]
BATCHES, DRAWS, SEED = 30, 1000, 3204


def read_panel(root):
    """Reduce one partition at a time to daily totals, retaining a fixed zone set."""
    zones = pd.read_csv(root / "crz_zones.csv", usecols=["zone_id", "class"])
    if sorted(zones.zone_id) != list(range(1, 264)):
        raise ValueError("Expected taxi zone IDs 1 to 263 exactly once")
    classes = zones.set_index("zone_id")["class"].sort_index()
    if not classes.isin(["inside", "outside", "boundary"]).all():
        raise ValueError("Invalid or missing zone class")

    directory = root / "combined"
    files = [directory / f"batch_{b:02d}.parquet" for b in range(BATCHES)]
    found = set(directory.glob("batch_*.parquet"))
    if found != set(files):
        bad = sorted(p.name for p in found.symmetric_difference(files))
        raise ValueError(f"Expected batches 00-29. Missing or unexpected: {bad}")

    # Tolling started 5 Jan 2025. Match the two January windows and omit leap day.
    dates = pd.date_range("2024-01-05", "2025-12-31")
    md = dates.month * 100 + dates.day
    dates = dates[(md >= 105) & (md != 229)]
    parts = []
    coverage = {fleet: set() for fleet in FLEETS}
    for batch, path in enumerate(files):
        frame = pd.read_parquet(path, columns=KEYS + COUNTS, engine="pyarrow")
        if frame.empty or frame.isna().any().any():
            raise ValueError(f"{path.name}: empty file or missing value")
        frame["date"] = pd.to_datetime(frame.date).dt.normalize()
        if not frame.date.dt.year.isin([2024, 2025]).all() or not frame.fleet.isin(FLEETS).all():
            raise ValueError(f"{path.name}: unexpected year or fleet")
        if not frame.hour.between(0, 23).all() or frame.duplicated(KEYS).any():
            raise ValueError(f"{path.name}: invalid hour or duplicate zone-hour")
        if not frame.zone_id.isin(classes.index).all() or not (frame.zone_id % BATCHES == batch).all():
            raise ValueError(f"{path.name}: invalid zone or wrong partition")

        group = frame.zone_id.map(classes)
        outside = group.eq("outside")
        if (not np.isfinite(frame[COUNTS].to_numpy(dtype=float)).all()
                or (frame.trips_to_out < 0).any()
                or (frame.trips_to_out > frame.trips_to).any()
                or (frame.trips_to_out[~outside] != 0).any()):
            raise ValueError(f"{path.name}: inconsistent drop-off counts")
        # Outside comparisons require BOTH endpoints outside, as in Stage 2.
        frame["eligible"] = frame.trips_to.where(~outside, frame.trips_to_out)
        keep = frame.date.isin(dates)
        if frame.loc[keep, "date"].nunique() != len(dates):
            raise ValueError(f"{path.name}: incomplete set of matched dates")
        for fleet, rows in frame.loc[keep, ["fleet", "date"]].groupby("fleet", observed=True):
            coverage[fleet].update(pd.DatetimeIndex(rows.date.unique()))

        selected = frame.loc[keep & group.ne("boundary"), ["date", "zone_id", "eligible"]]
        daily = selected.groupby(["date", "zone_id"], observed=True).eligible.sum()
        # Missing day or year for an otherwise observed zone contributes zero.
        parts.append(daily.unstack("zone_id", fill_value=0).reindex(dates, fill_value=0))
        del frame, selected, group, outside, keep

    for fleet, seen in coverage.items():
        missing = dates.difference(pd.DatetimeIndex(list(seen)))
        if len(missing):
            raise ValueError(f"{fleet}: missing {len(missing)} dates, starting {missing[0].date()}")
    panel = pd.concat(parts, axis=1, verify_integrity=True).sort_index(axis=1)
    absent = classes[classes != "boundary"].index.difference(panel.columns).tolist()
    return panel, classes.loc[panel.columns], absent


def calculate(panel, classes, absent):
    """Calculate annual rates over matched days, never averaging zone percentages."""
    years = panel.groupby(panel.index.year).mean().T
    monthly = pd.DataFrame(index=panel.index.to_period("M").unique())
    monthly.index.name = "month"
    monthly["days"] = panel.groupby(panel.index.to_period("M")).size()
    summary = dict(days_per_year=len(panel) // 2, omitted_zone_ids=" ".join(map(str, absent)),
                   bootstrap_draws=DRAWS, seed=SEED)
    rng = np.random.default_rng(SEED)
    boot = {}
    for group in GROUPS:
        ids = classes[classes == group].index
        if len(ids) < 2:
            raise ValueError(f"Need at least two observed {group} zones")
        paired = years.loc[ids, [2024, 2025]].to_numpy(dtype=float)
        before, after = paired.mean(axis=0)
        if before <= 0:
            raise ValueError(f"{group}: percentage undefined for a zero 2024 mean")
        summary[group + "_zones"] = len(ids)
        summary[group + "_2024"] = before
        summary[group + "_2025"] = after
        summary[group + "_change"] = after - before
        summary[group + "_pct"] = 100 * (after / before - 1)
        per_day = panel[ids].mean(axis=1)
        monthly[group] = per_day.groupby(panel.index.to_period("M")).mean()
        monthly[group + "_index"] = 100 * monthly[group] / before

        # Sample both years together for each zone. Recompute both denominators.
        samples = rng.choice(len(ids), size=(DRAWS, len(ids)), replace=True)
        base, follow = paired[samples].mean(axis=1).T
        if (base <= 0).any():
            raise ValueError(f"{group}: a resample has a zero baseline")
        boot[group] = 100 * (follow / base - 1)

    summary["did_dropoffs_per_zone_day"] = summary["inside_change"] - summary["outside_change"]
    summary["did_pp"] = summary["inside_pct"] - summary["outside_pct"]
    summary["ci_low_pp"], summary["ci_high_pp"] = np.percentile(
        boot["inside"] - boot["outside"], [2.5, 97.5])
    return summary, monthly


def plot_months(monthly, path):
    """Show both the original scale and relative paths on a common time axis."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator, StrMethodFormatter

    ink, muted = "#152F45", "#496176"
    fig, axes = plt.subplots(2, 1, figsize=(12.4, 8))
    fig.subplots_adjust(left=.095, right=.97, top=.784, bottom=.155, hspace=.72)
    fig.text(.04, .932, "Daily drop-offs inside and outside the charging zone",
             fontsize=21, weight="bold", color=ink)
    fig.text(.04, .885, "Monthly averages per observed taxi zone across all three fleets",
             fontsize=12, color=muted)
    x = np.arange(len(monthly))
    months = [p.strftime("%b") for p in monthly.index]
    for ax, suffix, title in zip(axes, ("", "_index"),
                                 ("Drop-offs per zone per day", "Relative to each group’s 2024 average (100)")):
        ax.set_title(title, loc="left", fontsize=12, color=ink, weight="bold", pad=12)
        ax.axvspan(11.5, 23.5, color="#F0F5F9", zorder=0)
        ax.axvline(11.5, color="#798C9D", lw=1.1, ls="--")
        if suffix:
            ax.axhline(100, color="#98A7B5", lw=1, ls=":")
        for group, colour, marker, style in (("inside", "#00756D", "o", "-"),
                                              ("outside", "#B54B18", "s", "--")):
            ax.plot(x, monthly[group + suffix], label=group.capitalize(), color=colour,
                    lw=2.2, ls=style, marker=marker, ms=5, markeredgecolor="white", markeredgewidth=.6)
        if not suffix:
            ax.set_ylim(bottom=0)
        ax.set_xlim(-.5, 23.5)
        ax.set_xticks(x)
        ax.set_xticklabels(months)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5))
        ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.5g}"))
        ax.tick_params(length=0, pad=6, colors=muted, labelsize=9)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#DDE5EC", linewidth=.8)
        for spine in ax.spines.values():
            spine.set_visible(False)
        for pos, label in ((.25, "2024   /   Before pricing"), (.75, "2025   /   Pricing from 5 January")):
            ax.text(pos, -.235, label, transform=ax.transAxes, color=muted,
                    fontsize=10, weight="bold", ha="center")
    axes[0].legend(loc="lower right", bbox_to_anchor=(1, 1.012), ncol=2, frameon=False,
                   fontsize=11, labelcolor=ink, borderaxespad=0)
    fig.text(.04, .032, "Both years exclude 1–4 January and leap day. Outside trips start and end outside the zone.",
             fontsize=10, color=muted)
    fig.savefig(path, dpi=180, facecolor="white")
    plt.close(fig)


def run(root):
    panel, classes, absent = read_panel(root)
    result, monthly = calculate(panel, classes, absent)
    dest = root / "extra_results"
    dest.mkdir(exist_ok=True)
    names = ["monthly_trends.png", "monthly_trends.csv", "percentage_did.csv"]
    with TemporaryDirectory(dir=dest) as scratch:
        temp = Path(scratch)
        plot_months(monthly, temp / names[0])
        monthly.to_csv(temp / names[1], float_format="%.10f")
        pd.DataFrame([result]).to_csv(temp / names[2], index=False, float_format="%.10f")
        for name in names:
            os.replace(temp / name, dest / name)
    print(f"{BATCHES} batches, {len(monthly)} months, {result['days_per_year']} days per year")
    print(f"Omitted non-boundary zones with no rows: {absent}")
    for g in GROUPS:
        print(f"{g.capitalize()} ({result[g + '_zones']} zones): "
              f"{result[g + '_2024']:.4f} -> {result[g + '_2025']:.4f} "
              f"({result[g + '_change']:+.4f} per zone/day, {result[g + '_pct']:+.3f}%)")
    print(f"Level DiD: {result['did_dropoffs_per_zone_day']:+.4f} drop-offs per zone per day")
    print(f"Growth gap: {result['did_pp']:+.3f} percentage points "
          f"(95% zone bootstrap: {result['ci_low_pp']:+.3f} to {result['ci_high_pp']:+.3f})")
    print(f"Wrote {', '.join(names)} to {dest}")
    return result


if __name__ == "__main__":
    try:
        run(SNAPSHOT)
    except (OSError, ValueError, KeyError, ImportError, TypeError) as exc:
        sys.exit(f"additional_analysis: ERROR: {exc}")
