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


def read_panel(root, calendar=False):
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

    # The calendar placebo needs the five early-2024 dates excluded by Stage 2.
    dates = pd.date_range("2024-01-01", "2025-12-31")
    if not calendar:
        dates = dates[matched(dates)]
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
            raise ValueError(f"{path.name}: incomplete set of required dates")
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


def matched(index):
    md = index.month * 100 + index.day
    return (md >= 105) & (md != 229)


def compare(before_days, after_days, classes):
    """Compare paired zone means. Ratios use group means, not mean zone growth."""
    paired_means = pd.concat([before_days.mean(), after_days.mean()], axis=1)
    rng = np.random.default_rng(SEED)
    summary = dict(bootstrap_draws=DRAWS, seed=SEED)
    boot = {}
    for group in GROUPS:
        ids = classes[classes == group].index
        if len(ids) < 2:
            raise ValueError(f"Need at least two observed {group} zones")
        paired = paired_means.loc[ids].to_numpy(dtype=float)
        before, after = paired.mean(axis=0)
        if before <= 0 or not np.isfinite(paired).all():
            raise ValueError(f"{group}: zero 2024 baseline or invalid period mean")
        summary[group + "_zones"] = len(ids)
        summary[group + "_before"] = before
        summary[group + "_after"] = after
        summary[group + "_change"] = after - before
        summary[group + "_pct"] = 100 * (after / before - 1)
        # Draw whole zones within each class and keep each zone's two periods together.
        samples = rng.choice(len(ids), size=(DRAWS, len(ids)), replace=True)
        base, follow = paired[samples].mean(axis=1).T
        if (base <= 0).any():
            raise ValueError(f"{group}: a resample has a zero baseline")
        boot[group] = 100 * (follow / base - 1)

    summary["did_dropoffs_per_zone_day"] = summary["inside_change"] - summary["outside_change"]
    summary["did_pp"] = summary["inside_pct"] - summary["outside_pct"]
    summary["ci_low_pp"], summary["ci_high_pp"] = np.percentile(
        boot["inside"] - boot["outside"], [2.5, 97.5])
    return summary


def calculate(panel, classes, absent):
    """Keep the original annual estimates and rebase only the monthly chart."""
    panel = panel.loc[matched(panel.index)]
    values = compare(panel.loc["2024"], panel.loc["2025"], classes)
    summary = dict(days_per_year=len(panel) // 2, omitted_zone_ids=" ".join(map(str, absent)))
    for key, value in values.items():
        summary[key.replace("_before", "_2024").replace("_after", "_2025")] = value
    periods = panel.index.to_period("M")
    monthly = panel.groupby(periods).size().to_frame("days")
    monthly.index.name = "month"
    for group in GROUPS:
        ids = classes[classes == group].index
        monthly[group] = panel[ids].mean(axis=1).groupby(periods).mean()
        jan = monthly.loc["2024-01", group]
        if jan <= 0:
            raise ValueError(f"{group}: cannot index a zero January baseline")
        monthly[group + "_index"] = 100 * monthly[group] / jan
    return summary, monthly


def placebo(panel, classes):
    """Use daily means to account for unequal half-year lengths. No 2025 data."""
    year = panel.loc["2024"]
    rows = []
    for name, data in (("calendar", year), ("matched", year.loc[matched(year.index)])):
        pre, post = data.loc[:"2024-06-30"], data.loc["2024-07-01":]
        if (len(pre), len(post)) != (182 if name == "calendar" else 177, 184):
            raise ValueError("Incomplete 2024 placebo sample")
        rows.append(dict(sample=name, cutoff="2024-07-01", days_before=len(pre),
                         days_after=len(post), **compare(pre, post, classes)))
    return pd.DataFrame(rows)


def plot_months(monthly, path):
    """Plot monthly averages at mid-month, with the true intervention date."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ink, muted = "#142F43", "#435D70"
    fig, ax = plt.subplots(figsize=(11, 5.8))
    fig.subplots_adjust(left=.085, right=.96, top=.75, bottom=.255)
    fig.text(.034, .91, "Daily drop-offs per taxi zone", fontsize=21, weight="bold", color=ink)
    fig.text(.035, .85, "Monthly averages across three fleets   /   January 2024 = 100 for each group",
             fontsize=12, color=muted)
    x = monthly.index.to_timestamp() + pd.Timedelta(days=14)
    policy = pd.Timestamp("2025-01-05")
    ax.axvline(policy, color=ink, lw=1.4, ls="--")
    ax.text(policy, 1.045, "  5 Jan 2025  ·  Pricing begins", transform=ax.get_xaxis_transform(),
            fontsize=10, color=ink, weight="bold")
    ax.axhline(100, color="#98A7B5", lw=1.1)
    for group, colour, marker, label in [
            ("inside", "#005E87", "o", "Inside"),
            ("outside", "#BA4919", "s", "Outside")]:
        ax.plot(x, monthly[group + "_index"], marker=marker, color=colour, lw=2.1,
                ms=5, label=label, markeredgecolor="white", markeredgewidth=.65)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.005), frameon=False, ncol=2,
              fontsize=11, borderaxespad=0)
    ax.set_xticks(x[::2], [p.strftime("%b\n%Y") if p.month == 1 else p.strftime("%b")
                           for p in monthly.index[::2]])
    ax.set_xlim(pd.Timestamp("2024-01-01"), pd.Timestamp("2026-01-01"))
    ax.margins(y=.09)
    ax.set_axisbelow(True)
    ax.grid(axis="y", color="#E0E7EC")
    ax.tick_params(length=0, pad=7, labelsize=10, colors=muted)
    for spine in ax.spines.values():
        spine.set_visible(False)
    fig.text(.035, .085, "Inside counts all eligible drop-offs. Outside requires both ends outside. Boundary zones are excluded.",
             fontsize=10.3, color=ink)
    fig.text(.035, .035, "Source: NYC TLC trip records, 2024–25. Both January samples begin on 5 January. Leap day is excluded.",
             fontsize=9.6, color=muted)
    fig.savefig(path, dpi=280, facecolor="white")
    plt.close(fig)


def run(root):
    panel, classes, absent = read_panel(root, calendar=True)
    checks = placebo(panel, classes)
    result, monthly = calculate(panel, classes, absent)
    dest = root / "extra"
    dest.mkdir(exist_ok=True)
    names = ["monthly_trends.png", "monthly_trends.csv", "percentage_did.csv", "placebo_did.csv"]
    with TemporaryDirectory(dir=dest) as scratch:
        temp = Path(scratch)
        plot_months(monthly, temp / names[0])
        monthly.to_csv(temp / names[1], float_format="%.10f")
        pd.DataFrame([result]).to_csv(temp / names[2], index=False, float_format="%.10f")
        checks.to_csv(temp / names[3], index=False, float_format="%.10f")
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
    for check in checks.itertuples():
        print(f"1 Jul 2024 placebo ({check.sample}, {check.days_before} vs {check.days_after} days): "
              f"{check.did_pp:+.3f} pp (95% CI {check.ci_low_pp:+.3f} to {check.ci_high_pp:+.3f})")
    print(f"Wrote {', '.join(names)} to {dest}")
    return result


if __name__ == "__main__":
    try:
        run(SNAPSHOT)
    except (OSError, ValueError, KeyError, ImportError, TypeError) as exc:
        sys.exit(f"additional_analysis: ERROR: {exc}")
