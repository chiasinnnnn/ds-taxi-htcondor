#!/bin/bash
# download.sh <bucket> - DAG node DOWNLOAD (M3: ks)
# Copies the raw NYC TLC files (72 Parquet + taxi_zone_lookup.csv) from
# s3://<bucket>/raw/ to $DS_ROOT/raw/ so the Stage 1 jobs can read them.
# DS_ROOT: /mnt/gluster/ds (default) or /mnt/nfs for the NFS benchmark.
# S3 access uses the Learner Lab instance role; no access keys are stored.
set -euo pipefail

BUCKET=${1:?usage: download.sh <bucket>}
ROOT=${DS_ROOT:-/mnt/gluster/ds}

mkdir -p "$ROOT/raw"
echo "download: s3://$BUCKET/raw/ -> $ROOT/raw/ on $(hostname) at $(date -u +%FT%TZ)"
aws s3 sync "s3://$BUCKET/raw/" "$ROOT/raw/" --region us-east-1 --only-show-errors

# Check: 72 Parquet files + the zone lookup must be present
n=$(ls "$ROOT"/raw/*_tripdata_*.parquet 2>/dev/null | wc -l)
echo "download: $n Parquet files in $ROOT/raw (expect 72)"
[ "$n" -eq 72 ] || { echo "download: ERROR expected 72 files, found $n" >&2; exit 1; }
[ -s "$ROOT/raw/taxi_zone_lookup.csv" ] || { echo "download: ERROR taxi_zone_lookup.csv missing" >&2; exit 1; }
echo "download: OK"
