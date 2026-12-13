#!/usr/bin/env python3
# make_dag.py <bucket> [root] - writes taxi.dag in the current folder
#   root: /mnt/gluster/ds (default) or /mnt/nfs for the NFS benchmark
# Adapted from: NET3204 "How DAGMan Runs a Workflow"; HTCondor DAGMan docs; AI-assisted
import sys

BUCKET = sys.argv[1]
ROOT = sys.argv[2] if len(sys.argv) > 2 else "/mnt/gluster/ds"
FLEETS = ["yellow", "green", "fhvhv"]
MONTHS = [f"{y}-{m:02d}" for y in (2024, 2025) for m in range(1, 13)]
N_BATCHES = 30
PY, SH = "/usr/bin/python3", "/bin/bash"
lines = []

def node(name, interp, script, args, mem):
    lines.append(f"JOB {name} job.sub")
    lines.append(f'VARS {name} name="{name}" interp="{interp}" script="{script}" '
                 f'args="{args}" mem="{mem}" root="{ROOT}"')
    lines.append(f"RETRY {name} 2")

node("DOWNLOAD", SH, "download.sh", BUCKET, "512MB")
s1 = []
for f in FLEETS:
    for m in MONTHS:
        n = f"S1_{f}_{m.replace('-', '_')}"
        node(n, PY, "stage1.py", f"{f} {m}", "1500MB")
        if f == "fhvhv":                 # largest jobs (~20M rows) start first
            lines.append(f"PRIORITY {n} 10")
        s1.append(n)
node("COMBINE", PY, "combine.py", str(N_BATCHES), "512MB")
s2 = [f"S2_{b:02d}" for b in range(N_BATCHES)]
for b, n in enumerate(s2):
    node(n, PY, "stage2.py", f"{b} {N_BATCHES}", "512MB")
node("MERGE", PY, "merge.py", "", "512MB")
node("UPLOAD", SH, "upload.sh", BUCKET, "512MB")

lines.append("PARENT DOWNLOAD CHILD " + " ".join(s1))
lines.append("PARENT " + " ".join(s1) + " CHILD COMBINE")
lines.append("PARENT COMBINE CHILD " + " ".join(s2))
lines.append("PARENT " + " ".join(s2) + " CHILD MERGE")
lines.append("PARENT MERGE CHILD UPLOAD")
lines.append("DOT taxi.dot")   # full graph of the DAG (report appendix)

with open("taxi.dag", "w") as fh:
    fh.write("\n".join(lines) + "\n")
print(f"taxi.dag ({ROOT}): 1 download, {len(s1)} stage-1, 1 combine, "
      f"{len(s2)} stage-2, 1 merge, 1 upload")
