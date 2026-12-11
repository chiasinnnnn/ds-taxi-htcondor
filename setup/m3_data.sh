#!/bin/bash
# setup/m3_data.sh - NET3204 raw data load (M3: ks)
# Downloads NYC TLC trip records (yellow, green, fhvhv; 2024-01 to 2025-12 = 72 Parquet files)
# plus taxi_zone_lookup.csv to ~/raw on submit, then uploads them to s3://ds-taxi-htcondor-2026/raw/.
# The DAG's DOWNLOAD job (analysis/download.sh) later copies them from S3 to /mnt/gluster/ds/raw/.
# Run on: submit (S3 access through the Learner Lab instance role; no access keys stored).
# Run as: bash ~/upload_raw.sh 2>&1 | tee ~/upload_raw.log   (inside tmux, so it survives disconnects)
# Source of URLs: NYC TLC Trip Record Data page
#   (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
# Run 10 Dec 2026: 72 files downloaded, 73 objects in S3 raw/, 12.4 GiB, no failures.
# Re-running only fetches files that are missing ("skip" lines).
set -u
BUCKET=ds-taxi-htcondor-2026
BASE=https://d37ci6vzurychx.cloudfront.net
DIR=~/raw
mkdir -p "$DIR"

for fleet in yellow green fhvhv; do
  for y in 2024 2025; do
    for m in 01 02 03 04 05 06 07 08 09 10 11 12; do
      f="${fleet}_tripdata_${y}-${m}.parquet"
      if [ -s "$DIR/$f" ]; then echo "skip $f (already here)"; continue; fi
      echo "get  $f"
      curl -fsS --retry 3 -o "$DIR/$f" "$BASE/trip-data/$f" || { echo "FAILED $f"; rm -f "$DIR/$f"; }
    done
  done
done

curl -fsS --retry 3 -o "$DIR/taxi_zone_lookup.csv" "$BASE/misc/taxi_zone_lookup.csv"

echo "Parquet files downloaded: $(ls "$DIR"/*.parquet | wc -l)   (expect 72)"
du -sh "$DIR"
aws s3 sync "$DIR" "s3://$BUCKET/raw/" --region us-east-1
echo "Objects in S3 raw/: $(aws s3 ls "s3://$BUCKET/raw/" | wc -l)   (expect 73)"

## Measurements (run on submit after the upload)
# du -ch ~/raw/yellow_tripdata_2024-* | tail -1                                     -> 661M
# aws s3 ls s3://ds-taxi-htcondor-2026/raw/ --summarize --human-readable | tail -2  -> 73 objects, 12.4 GiB

## Issues fixed
# Script pasted via cat <<'EOF' came out empty (0 bytes) -> pasted into nano instead.
# tmux screen cleared mid-run -> output recovered from ~/upload_raw.log (tail, grep FAILED).
