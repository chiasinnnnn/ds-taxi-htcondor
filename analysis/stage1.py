#!/usr/bin/env python3
"""stage1.py <fleet> <YYYY-MM> - DAG node S1_* (M3: ks)

Reads  $DS_ROOT/raw/<fleet>_tripdata_<YYYY-MM>.parquet  (+ crz_zones.csv from the working folder)
Writes $DS_ROOT/stage1/<fleet>_<YYYY-MM>.parquet         one row per fleet, pickup date, pickup hour, zone_id
       $DS_ROOT/stage1/dropped/<fleet>_<YYYY-MM>.csv     one row of data-quality counts (also printed to the log)

Rules: Workflow skeleton tab, "Stage 1 rules" (cs, 11-12 Dec 2026).
  - Date and hour come from the PICKUP time.
  - trips_to   = trips whose drop-off zone (DOLocationID) is zone_id  (needs a valid drop-off zone)
  - trips_from = trips whose pickup zone  (PULocationID) is zone_id   (needs a valid pickup zone)
  - *_out      = only trips whose pickup AND drop-off zones are both class "outside"
  - fare_to, cbd_fee_to = sums over the trips_to trips (missing values are skipped, not counted as 0)
  - Valid zone = 1..263. Invalid zones only leave the row out of the affected count.
  - Whole-row drops, first failure only: (1) pickup missing or outside the file's month, (2) negative fare.
The file is read in batches (pyarrow iter_batches) so memory stays low even for fhvhv (~20M rows/month).
"""
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(os.environ.get("DS_ROOT", "/mnt/gluster/ds"))
BATCH_ROWS = 1_000_000          # rows per batch; keeps peak memory well under the 1,800 MB request

# Column names per fleet (checked with pq.read_schema on exec1, 12 Dec)
PICKUP_COL = {"yellow": "tpep_pickup_datetime", "green": "lpep_pickup_datetime", "fhvhv": "pickup_datetime"}
FARE_COL = {"yellow": "fare_amount", "green": "fare_amount", "fhvhv": "base_passenger_fare"}
CBD_COL = "cbd_congestion_fee"  # only in 2025 files
MAX_ZONE = 263                  # valid zone IDs are 1..263; 264/265 and missing are invalid

KEYS = ["date", "hour", "zone_id"]
OUT_COLS = ["fleet", "date", "hour", "zone_id", "trips_to", "trips_to_out",
            "trips_from", "trips_from_out", "fare_to", "cbd_fee_to"]
DROP_COLS = ["fleet", "month", "rows_in", "dropped_bad_date", "dropped_bad_fare", "rows_kept",
             "excluded_from_to", "excluded_from_from", "missing_fare", "missing_cbd_fee"]


def load_outside_mask():
    """Boolean array indexed by zone_id: True if crz_zones.csv says the zone is 'outside'."""
    path = Path("crz_zones.csv")                      # job.sub sends it into the working folder
    if not path.exists():
        path = Path(__file__).resolve().parent / "crz_zones.csv"   # fallback for manual tests
    zones = pd.read_csv(path)
    outside = np.zeros(MAX_ZONE + 1, dtype=bool)
    ids = zones.loc[zones["class"].str.strip().str.lower() == "outside", "zone_id"].astype(int)
    outside[ids.to_numpy()] = True
    return outside, len(zones)


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in PICKUP_COL:
        sys.exit("usage: stage1.py <yellow|green|fhvhv> <YYYY-MM>")
    fleet, month = sys.argv[1], sys.argv[2]
    start = pd.Timestamp(f"{month}-01")               # raises if month is not YYYY-MM
    end = start + pd.offsets.MonthBegin(1)

    src = ROOT / "raw" / f"{fleet}_tripdata_{month}.parquet"
    out_dir = ROOT / "stage1"
    drop_dir = out_dir / "dropped"
    os.makedirs(drop_dir, exist_ok=True)              # cleaning between runs deletes these folders

    outside, n_zones = load_outside_mask()
    t0 = time.time()
    print(f"stage1: {fleet} {month} from {src} (crz_zones.csv: {n_zones} zones, "
          f"{int(outside.sum())} outside)", flush=True)

    pf = pq.ParquetFile(src)
    has_cbd = CBD_COL in pf.schema_arrow.names
    pick_col, fare_col = PICKUP_COL[fleet], FARE_COL[fleet]
    cols = [pick_col, "PULocationID", "DOLocationID", fare_col] + ([CBD_COL] if has_cbd else [])

    c = dict.fromkeys(DROP_COLS[2:], 0)               # running data-quality counts
    to_parts, from_parts = [], []

    for batch in pf.iter_batches(batch_size=BATCH_ROWS, columns=cols):
        df = batch.to_pandas()
        c["rows_in"] += len(df)

        pick = df[pick_col]
        fare = pd.to_numeric(df[fare_col], errors="coerce").astype("float64")   # missing -> NaN

        # Whole-row drops, in order; each row counted under its first failure only
        bad_date = pick.isna() | (pick < start) | (pick >= end)
        bad_fare = ~bad_date & (fare < 0)             # missing fare is NOT negative -> kept
        keep = ~(bad_date | bad_fare)
        c["dropped_bad_date"] += int(bad_date.sum())
        c["dropped_bad_fare"] += int(bad_fare.sum())
        c["rows_kept"] += int(keep.sum())

        pick, fare = pick[keep], fare[keep]
        pu = pd.to_numeric(df.loc[keep, "PULocationID"], errors="coerce").astype("float64")
        do = pd.to_numeric(df.loc[keep, "DOLocationID"], errors="coerce").astype("float64")
        cbd = (pd.to_numeric(df.loc[keep, CBD_COL], errors="coerce").astype("float64") if has_cbd
               else pd.Series(0.0, index=pick.index))
        c["missing_fare"] += int(fare.isna().sum())
        if has_cbd:
            c["missing_cbd_fee"] += int(cbd.isna().sum())

        pu_ok = pu.between(1, MAX_ZONE).to_numpy(dtype=bool)   # missing (NaN) -> invalid
        do_ok = do.between(1, MAX_ZONE).to_numpy(dtype=bool)
        c["excluded_from_to"] += int((~do_ok).sum())
        c["excluded_from_from"] += int((~pu_ok).sum())

        pu_i = np.where(pu_ok, pu.fillna(0).to_numpy(), 0).astype(np.int16)
        do_i = np.where(do_ok, do.fillna(0).to_numpy(), 0).astype(np.int16)
        both_out = pu_ok & do_ok & outside[pu_i] & outside[do_i]

        base = pd.DataFrame({
            "date": pick.dt.normalize().to_numpy(),
            "hour": pick.dt.hour.to_numpy().astype(np.int8),
            "both_out": both_out.astype(np.int32),
            "fare": fare.to_numpy(),
            "cbd": cbd.to_numpy(),
        })

        # trips_to: grouped by drop-off zone (valid drop-off only)
        t = base[do_ok].assign(zone_id=do_i[do_ok])
        to_parts.append(t.groupby(KEYS, sort=False).agg(
            trips_to=("hour", "size"), trips_to_out=("both_out", "sum"),
            fare_to=("fare", "sum"), cbd_fee_to=("cbd", "sum")))   # sum() skips missing values

        # trips_from: grouped by pickup zone (valid pickup only)
        f = base[pu_ok].assign(zone_id=pu_i[pu_ok])
        from_parts.append(f.groupby(KEYS, sort=False).agg(
            trips_from=("hour", "size"), trips_from_out=("both_out", "sum")))

    # Combine the per-batch partial sums
    to_df = pd.concat(to_parts).groupby(level=KEYS).sum() if to_parts else pd.DataFrame()
    from_df = pd.concat(from_parts).groupby(level=KEYS).sum() if from_parts else pd.DataFrame()
    res = to_df.join(from_df, how="outer").fillna(0).reset_index()
    for col in ["trips_to", "trips_to_out", "trips_from", "trips_from_out"]:
        res[col] = res[col].astype(np.int64)
    res["zone_id"] = res["zone_id"].astype(np.int16)
    res["hour"] = res["hour"].astype(np.int8)
    res["date"] = pd.to_datetime(res["date"]).dt.date
    res.insert(0, "fleet", fleet)
    res = res[OUT_COLS].sort_values(KEYS, ignore_index=True)

    # Write via a temporary file, then rename, so a retried job never leaves half a file
    out = out_dir / f"{fleet}_{month}.parquet"
    tmp = out.with_suffix(".parquet.tmp")
    res.to_parquet(tmp, index=False)
    os.replace(tmp, out)

    drop = pd.DataFrame([{"fleet": fleet, "month": month, **c}])[DROP_COLS]
    drop.to_csv(drop_dir / f"{fleet}_{month}.csv", index=False)

    # Same numbers to the job log, plus this file's own consistency checks (COMBINE re-checks them)
    print("stage1: " + ", ".join(f"{k}={v}" for k, v in c.items()))
    checks = {
        "trips_to + excluded_from_to = rows_kept":
            int(res["trips_to"].sum()) + c["excluded_from_to"] == c["rows_kept"],
        "trips_from + excluded_from_from = rows_kept":
            int(res["trips_from"].sum()) + c["excluded_from_from"] == c["rows_kept"],
        "trips_to_out = trips_from_out":
            int(res["trips_to_out"].sum()) == int(res["trips_from_out"].sum()),
        "rows_in - rows_kept = dropped_bad_date + dropped_bad_fare":
            c["rows_in"] - c["rows_kept"] == c["dropped_bad_date"] + c["dropped_bad_fare"],
    }
    for name, ok in checks.items():
        print(f"stage1 check: {'PASS' if ok else 'FAIL'}  {name}")
    print(f"stage1: wrote {len(res):,} rows to {out} in {time.time() - t0:.1f} s", flush=True)


if __name__ == "__main__":
    main()
