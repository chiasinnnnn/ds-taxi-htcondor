#!/usr/bin/env python3
"""Stage 2, one HTCondor job per batch. Example: python3 stage2.py 11 30

Read $DS_ROOT/combined/batch_NN.parquet and the transferred crz_zones.csv.
Write $DS_ROOT/stage2/batch_NN.csv. The effect is the change in mean daily
drop-offs per zone (2025 minus 2024), in trips/day. MERGE compares groups.
Pickup changes are a separate diagnostic in the job log. The intervals
describe variation in daily counts. They cannot establish causality.
"""

import argparse
import os
import sys
import time
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np
import pandas as pd


KEYS = ["fleet", "date", "hour", "zone_id"]
COUNTS = ["trips_to", "trips_to_out", "trips_from", "trips_from_out"]
OUTPUT = ["zone_id", "class", "effect", "ci_low", "ci_high"]
RESAMPLES = 1000
BLOCK_DAYS = 7
SEED = 3204


def load_zones():
    """HTCondor transfers both files to the job's working directory."""
    path = Path("crz_zones.csv")
    if not path.is_file():
        path = Path(__file__).with_name("crz_zones.csv")
    zones = pd.read_csv(path, usecols=["zone_id", "class"])
    if sorted(zones["zone_id"]) != list(range(1, 264)):
        raise ValueError("crz_zones.csv must list each zone ID from 1 to 263 once")
    if not zones["class"].isin(["inside", "outside", "boundary"]).all():
        raise ValueError("Unknown or missing class in crz_zones.csv")
    return zones.set_index("zone_id")["class"]


def daily_changes(rows, zones, batch, n_batches):
    """Build paired daily changes for each observed, non-boundary zone."""
    if rows.empty or rows.isna().any().any():
        raise ValueError("Empty partition or missing key/count")
    valid = rows["zone_id"].isin(zones.index)
    assigned = rows["zone_id"] % n_batches == batch
    if not (valid & assigned).all():
        raise ValueError("Invalid zone ID or wrong batch partition")
    if not rows["hour"].between(0, 23).all() or rows.duplicated(KEYS).any():
        raise ValueError("Invalid pickup hour or duplicate fleet/date/hour/zone")
    if (rows[COUNTS] < 0).any().any():
        raise ValueError("Negative trip count")

    dates = pd.to_datetime(rows["date"])
    if not dates.dt.year.isin([2024, 2025]).all():
        raise ValueError("Expected pickup dates in 2024 and 2025 only")
    outside = rows["zone_id"].map(zones).eq("outside")
    daily = pd.DataFrame({"date": dates, "zone_id": rows["zone_id"]})
    for count in ("trips_to", "trips_from"):
        clean = rows[count + "_out"]
        if (clean > rows[count]).any() or (clean[~outside] != 0).any():
            raise ValueError(f"Inconsistent {count}_out for the zone lookup")
        # For outside zones, only count trips with both endpoints outside.
        daily[count] = rows[count].where(~outside, clean)

    # Tolling began on 5 Jan 2025 (MTA, A New Congestion Relief Zone for New
    # York, p. 1, https://www.mta.info/document/131571).
    # Compare like dates, excluding Jan 1-4 and leap day.
    month_day = dates.dt.month * 100 + dates.dt.day
    use = (month_day >= 105) & (month_day != 229)
    coverage = pd.DataFrame({
        "fleet": rows["fleet"], "month": dates.dt.month, "year": dates.dt.year
    }).loc[use]
    if coverage.empty or (coverage.groupby(["fleet", "month"])["year"].nunique() != 2).any():
        raise ValueError("Need the same fleet-months for both years")

    # Sum hours and fleets. A zone with no record on an otherwise covered
    # date contributes zero. A whole missing comparison date is an error.
    totals = daily.loc[use].groupby(["date", "zone_id"])[["trips_to", "trips_from"]].sum()
    panel = totals.unstack("zone_id", fill_value=0).sort_index()
    before = panel.loc[panel.index.year == 2024].copy()
    after = panel.loc[panel.index.year == 2025]
    before.index = before.index + pd.DateOffset(years=1)
    if not before.index.equals(after.index):
        raise ValueError("Mismatched pickup dates between years, check the combined batch")
    change = after - before
    ids = change["trips_to"].columns
    ids = ids[zones.loc[ids].ne("boundary").to_numpy()]
    return change["trips_to"][ids], change["trips_from"][ids]


def bootstrap_ci(changes):
    """Approximate 95% percentile intervals from paired daily differences.

    Resample circular seven-day blocks within each month to keep neighbouring
    days together. Use the same date draws across zones and batch retries.
    """
    draws = np.zeros((RESAMPLES, len(changes.columns)))
    for month, group in changes.groupby(changes.index.month):
        values = group.to_numpy(dtype=float)
        days = len(values)
        rng = np.random.default_rng(SEED + int(month))
        width = min(BLOCK_DAYS, days)
        blocks = (days + width - 1) // width
        starts = rng.integers(0, days, size=(RESAMPLES, blocks, 1))
        idx = (starts + np.arange(width)) % days
        idx = idx.reshape(RESAMPLES, -1)[:, :days]
        draws += values[idx].sum(axis=1)
    return np.percentile(draws / len(changes), [2.5, 97.5], axis=0)


def run(root, batch, n_batches):
    start = time.perf_counter()
    name = f"batch_{batch:02d}"
    zones = load_zones()
    source = root / "combined" / f"{name}.parquet"
    rows = pd.read_parquet(source, engine="pyarrow", columns=KEYS + COUNTS)
    dropoffs, pickups = daily_changes(rows, zones, batch, n_batches)
    if dropoffs.shape[1] == 0:
        raise ValueError("No eligible zones in this batch")
    low, high = bootstrap_ci(dropoffs)
    ids = dropoffs.columns
    expected = zones.index[(zones.index % n_batches == batch) & zones.ne("boundary")]
    absent = expected.difference(ids)
    if len(absent):
        print(f"WARNING: no records on eligible dates for zones {absent.tolist()}. "
              "These zones were omitted.", file=sys.stderr)
    result = pd.DataFrame({
        "zone_id": ids,
        "class": zones.loc[ids].to_numpy(),
        "effect": dropoffs.mean().to_numpy(),
        "ci_low": low,
        "ci_high": high,
    }, columns=OUTPUT)

    # Publish a complete file only. A failed job must not feed a partial CSV to MERGE.
    out = root / "stage2" / f"{name}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = NamedTemporaryFile(dir=out.parent, prefix=name, suffix=".tmp",
                             mode="w", newline="", encoding="utf-8", delete=False)
    try:
        with tmp:
            result.to_csv(tmp, index=False, float_format="%.10f")
        os.replace(tmp.name, out)
    finally:
        Path(tmp.name).unlink(missing_ok=True)

    print(f"{name}: {len(rows):,} input rows, {len(dropoffs)} paired days, "
          f"fleets={','.join(sorted(rows['fleet'].unique()))}")
    print("Change in daily trips (2025 minus 2024), drop-offs are the main outcome")
    for zone, to_change, from_change in zip(ids, result["effect"], pickups.mean()):
        print(f"zone {zone}: drop-offs={to_change:+.3f}, pickups={from_change:+.3f}")
    print(f"PASS: {len(result)} zones, {RESAMPLES} bootstrap draws, "
          f"{time.perf_counter() - start:.2f}s -> {out}")


def main():
    parser = argparse.ArgumentParser(description="Analyse one combined taxi-zone batch")
    parser.add_argument("batch", type=int)
    parser.add_argument("n_batches", type=int)
    args = parser.parse_args()
    if not 0 <= args.batch < args.n_batches:
        parser.error("batch must be between 0 and n_batches - 1")
    root = Path(os.environ.get("DS_ROOT", "/mnt/gluster/ds"))
    run(root, args.batch, args.n_batches)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, ImportError, KeyError) as exc:
        sys.exit(f"stage2: ERROR {exc}")
