#!/usr/bin/env python3
"""combine.py <n_batches> - DAG node COMBINE (M3: ks)

Reads  $DS_ROOT/stage1/*.parquet and $DS_ROOT/stage1/dropped/*.csv   (written by the S1_* jobs)
Writes $DS_ROOT/combined/batch_<NN>.parquet   NN = 00..n-1, rows where zone_id % n == NN (one per S2_* job)
       $DS_ROOT/combined/dropped_summary.csv  all dropped-count rows in one table
Prints the combined row count and PASS/FAIL for the 4 consistency checks, for every file and in total:
  1. sum(trips_to)   + excluded_from_to   = rows_kept
  2. sum(trips_from) + excluded_from_from = rows_kept
  3. sum(trips_to_out) = sum(trips_from_out)
  4. rows_in - rows_kept = dropped_bad_date + dropped_bad_fare
Any FAIL: the outputs are removed and the job exits with code 1, so wrong numbers never reach Stage 2.
Stage 1 files are read one at a time and appended to the batch files, so memory stays low.
"""
import glob
import os
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(os.environ.get("DS_ROOT", "/mnt/gluster/ds"))
EXPECTED_FILES = 72             # 3 fleets x 24 months in a full run

# Fixed column types, so all 72 files append into the same batch files
SCHEMA = pa.schema([
    ("fleet", pa.string()), ("date", pa.date32()), ("hour", pa.int8()), ("zone_id", pa.int16()),
    ("trips_to", pa.int64()), ("trips_to_out", pa.int64()),
    ("trips_from", pa.int64()), ("trips_from_out", pa.int64()),
    ("fare_to", pa.float64()), ("cbd_fee_to", pa.float64()),
])
SUM_COLS = ["trips_to", "trips_to_out", "trips_from", "trips_from_out"]


def run_checks(name, s, d):
    """The 4 checks for one file (or the total). s = column sums, d = dropped counts. Returns list of failed checks."""
    results = [
        ("trips_to + excluded_from_to = rows_kept",
         s["trips_to"] + d["excluded_from_to"], d["rows_kept"]),
        ("trips_from + excluded_from_from = rows_kept",
         s["trips_from"] + d["excluded_from_from"], d["rows_kept"]),
        ("trips_to_out = trips_from_out",
         s["trips_to_out"], s["trips_from_out"]),
        ("rows_in - rows_kept = dropped_bad_date + dropped_bad_fare",
         d["rows_in"] - d["rows_kept"], d["dropped_bad_date"] + d["dropped_bad_fare"]),
    ]
    return [f"{name}: {label} ({left:,} vs {right:,})" for label, left, right in results if left != right]


def main():
    if len(sys.argv) != 2 or not sys.argv[1].isdigit() or int(sys.argv[1]) < 1:
        sys.exit("usage: combine.py <n_batches>   (e.g. combine.py 30)")
    n = int(sys.argv[1])
    in_dir, out_dir = ROOT / "stage1", ROOT / "combined"
    os.makedirs(out_dir, exist_ok=True)

    files = sorted(glob.glob(str(in_dir / "*.parquet")))
    drop_files = sorted(glob.glob(str(in_dir / "dropped" / "*.csv")))
    print(f"combine: {len(files)} Stage 1 files, {len(drop_files)} dropped files in {in_dir} "
          f"({EXPECTED_FILES} expected in a full run); {n} batches -> {out_dir}", flush=True)
    if not files:
        sys.exit("combine: ERROR no Stage 1 files found")

    dropped = pd.concat([pd.read_csv(f) for f in drop_files], ignore_index=True) if drop_files else pd.DataFrame()
    drop_by_file = {f"{r.fleet}_{r.month}": r._asdict() for r in dropped.itertuples(index=False)}

    # Write each batch to a temporary file first; rename only if every check passes
    tmp = {nn: out_dir / f"batch_{nn:02d}.parquet.tmp" for nn in range(n)}
    writers = {nn: pq.ParquetWriter(tmp[nn], SCHEMA) for nn in range(n)}
    failures, sums, total_rows = [], {}, 0
    try:
        for f in files:
            name = Path(f).stem                                   # e.g. yellow_2024-03
            t = pq.read_table(f).select(SCHEMA.names).cast(SCHEMA)
            total_rows += t.num_rows
            sums[name] = {c: int(pa.compute.sum(t[c]).as_py() or 0) for c in SUM_COLS}

            key = pa.compute.remainder(t["zone_id"], n).to_numpy()
            for nn in range(n):
                part = t.filter(pa.array(key == nn))
                if part.num_rows:
                    writers[nn].write_table(part)

            if name not in drop_by_file:
                failures.append(f"{name}: no dropped file stage1/dropped/{name}.csv")
            else:
                failures += run_checks(name, sums[name], drop_by_file[name])
    finally:
        for w in writers.values():
            w.close()

    for name in drop_by_file:
        if name not in sums:
            failures.append(f"{name}: dropped file has no matching Stage 1 parquet")

    # Totals over all files
    tot_s = {c: sum(s[c] for s in sums.values()) for c in SUM_COLS}
    count_cols = [c for c in dropped.columns if c not in ("fleet", "month")]
    tot_d = {c: int(dropped[c].sum()) for c in count_cols}
    total_fail = run_checks("TOTAL", tot_s, tot_d)

    per_file_fail = {msg.split(":")[0] for msg in failures}
    print(f"combine check: {len(sums) - len(per_file_fail & set(sums))} of {len(sums)} files PASS all 4 checks")
    for msg in failures:
        print(f"combine check: FAIL  {msg}")
    labels = ["trips_to + excluded_from_to = rows_kept", "trips_from + excluded_from_from = rows_kept",
              "trips_to_out = trips_from_out", "rows_in - rows_kept = dropped_bad_date + dropped_bad_fare"]
    for label in labels:
        bad = any(label in msg for msg in total_fail)
        print(f"combine check: {'FAIL' if bad else 'PASS'}  TOTAL  {label}")
    print("combine: totals " + ", ".join(f"{k}={v:,}" for k, v in {**tot_d, **tot_s}.items()))

    if failures or total_fail:
        for p in tmp.values():
            p.unlink(missing_ok=True)
        print("combine: ERROR consistency checks failed; no batch files written", file=sys.stderr)
        sys.exit(1)

    for nn, p in tmp.items():
        os.replace(p, out_dir / f"batch_{nn:02d}.parquet")
    dropped.sort_values(["fleet", "month"]).to_csv(out_dir / "dropped_summary.csv", index=False)
    print(f"combine: combined table has {total_rows:,} rows in {n} batch files")
    print("combine: OK", flush=True)


if __name__ == "__main__":
    main()
