#!/bin/bash
# upload.sh <bucket> - copy final results to S3 (results/gluster/ or results/nfs/)
set -e
ROOT=${DS_ROOT:-/mnt/gluster/ds}
case "$ROOT" in *gluster*) LABEL=gluster ;; *) LABEL=nfs ;; esac
aws s3 sync "$ROOT/results" "s3://$1/results/$LABEL/" --region us-east-1
