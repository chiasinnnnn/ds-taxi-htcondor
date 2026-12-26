# NYC Congestion Pricing Analysis on an HTCondor Cluster

NET3204 Distributed Systems, Final Project (Sunway University, September 2026 semester)

New York City began charging vehicles to enter Manhattan's Congestion Relief Zone on 5 January 2025. This project tests whether the charge is **associated with** a change in taxi and ride-hail drop-offs. It compares 2024 with 2025, inside and outside the zone, using difference-in-differences (DiD).

The analysis processes 574 million trips as a 106-job HTCondor DAGMan workflow on a five-node AWS cluster with replicated GlusterFS storage.

## Team

| Member | Main responsibility |
|---|---|
| Chia Sin (M1) | Cluster, DAGMan workflow, benchmark runs, crash test |
| Jeremy (M2) | Storage: GlusterFS, NFS, S3 |
| Khai Shuen (M3) | Data, Stage 1, COMBINE, scaling analysis |
| Yi Jong (M4) | Stage 2, MERGE, DiD analysis, charts |

## Architecture

| Node | Role |
|---|---|
| cm | Central manager: collector and negotiator |
| submit | Job queue, DAGMan, NFS server |
| exec1, exec2, exec3 | Run jobs; each holds one GlusterFS brick |

- **Instances:** 5 × t3.medium (2 vCPU, 4 GB), Ubuntu 24.04, us-east-1, AWS Academy Learner Lab
- **Scheduler:** HTCondor 26.1.0. Jobs run only on nodes that advertise `HasGluster = True`.
- **Shared storage:** GlusterFS 11.1, replica 3. NFS is used as a comparison.
- **Durable storage:** Amazon S3, for raw data and results
- **Software:** Python 3.12.3, pandas 3.1.2, pyarrow 26.0.1, AWS CLI 2.35.21

## Workflow

```
DOWNLOAD (1) -> STAGE 1 (72) -> COMBINE (1) -> STAGE 2 (30) -> MERGE (1) -> UPLOAD (1)
```

| Step | What it does | Memory request |
|---|---|---|
| DOWNLOAD | Syncs raw files from S3 to shared storage | 512 MB |
| STAGE 1 | One job per fleet and month: cleans trips and counts them by zone and hour | 1500 MB |
| COMBINE | Joins the 72 outputs (8,630,124 rows), checks totals, splits by zone into 30 batches | 512 MB |
| STAGE 2 | One job per batch (about nine zones): effects with bootstrapped confidence intervals | 512 MB |
| MERGE | Compares inside with outside zones; writes `did_summary.csv` and charts | 512 MB |
| UPLOAD | Copies results to S3 | 512 MB |

DAGMan retries a failed job up to twice.

## Repository layout

```
ds-taxi-htcondor/
├── README.md
├── .gitignore
├── setup/                          Build the cluster and load the data
│   ├── README.md
│   ├── m1_cluster.sh               HTCondor cluster setup
│   ├── m2_storage.sh               Storage setup (GlusterFS, NFS, S3)
│   └── m3_data.sh                  Raw TLC data preparation
├── workflow/                       Define the 106-job DAG
│   ├── README.md
│   ├── make_dag.py                 Writes taxi.dag (jobs, order, retries, priorities)
│   ├── job.sub                     HTCondor submit file shared by every job
│   └── stats.sh                    Calculates a run's timings from its HTCondor history
├── analysis/                       Code that the jobs run
│   ├── README.md
│   ├── download.sh                 DOWNLOAD: syncs raw files from S3 to shared storage
│   ├── stage1.py                   STAGE 1: cleans one monthly file, counts trips by zone and hour
│   ├── combine.py                  COMBINE: joins and checks the counts, splits them into 30 batches
│   ├── stage2.py                   STAGE 2: estimates effects for one batch of zones
│   ├── merge.py                    MERGE: final DiD results and charts
│   ├── upload.sh                   UPLOAD: copies results to S3
│   ├── crz_zones.csv               Class of each taxi zone: inside, outside or boundary
│   └── extra/
│       └── additional_analysis.py  Follow-up analysis, run outside the DAG
└── results/
    ├── README.md                   Notes on the results
    ├── did_summary.csv             Final DiD estimates
    ├── did_comparison.png          Chart: change inside vs outside the zone
    └── zone_changes.png            Chart: change for each taxi zone
```

## How to run

**Before you start**

- The pool is running and `/mnt/gluster` is mounted.
- The execute nodes have pandas, pyarrow, scikit-learn and matplotlib.
- The repository is cloned to `~/ds` on submit.
- The raw TLC files and `taxi_zone_lookup.csv` are in `s3://<bucket>/raw/`.

**1. Check the cluster**

```bash
condor_status                        # on submit: exec1-3 are listed
sudo gluster volume status gv0       # on an execute node: every brick shows Online = Y
```

**2. Clear old outputs.** Never do this while a workflow is running.

```bash
rm -rf /mnt/gluster/ds/{stage1,combined,stage2,results}/*
```

**3. Submit from a new folder.** Reusing a folder can make DAGMan resume an old run.

```bash
mkdir -p ~/runs/<run-name>/out && cd ~/runs/<run-name>
python3 ~/ds/workflow/make_dag.py <bucket>
cp ~/ds/workflow/job.sub .
condor_submit_dag taxi.dag
```

For NFS, clear the same four folders under `/srv/nfs/ds/` instead, and add `/mnt/nfs` after `<bucket>`.

**4. Watch and check**

```bash
condor_q -dag -nobatch
tail -f taxi.dag.dagman.out          # success: EXITING WITH STATUS 0
cat /mnt/gluster/ds/results/did_summary.csv
```

## Results

| Measure | Estimate | 95% CI |
|---|---|---|
| DiD, drop-offs per zone per day | −122.2 | −161.4 to −79.0 |
| DiD, percentage points | −6.106 | −6.963 to −5.156 |

Drop-offs fell inside the zone relative to outside. Placebo tests within 2024 also gave non-zero results (−1.535 and −1.869 percentage points), which mix trend with seasonality. We therefore report an association of uncertain size, not a proven causal effect.

**Data quality:** 570,587,759 of 574,204,047 trips were kept (99.37%). 3,615,242 were dropped for a negative fare and 1,046 for a bad date.

## Performance

Active phase time in seconds, mean of two runs. It leaves out DOWNLOAD, UPLOAD and the waits between phases.

| Storage | 1 execute node | 2 execute nodes | 3 execute nodes | Speed-up, 2 to 3 nodes |
|---|---|---|---|---|
| GlusterFS, replica 3 | 400.5 | 197.5 | 140 | 1.41× |
| NFS | not run | 185 | 119.5 | 1.55× |

On GlusterFS, active phase time was 2.86× faster with three nodes than with one.

Total workflow time, which includes the waits, fell from 965 s with one node to 643-644 s with two on GlusterFS. A third node did not improve it: it stayed at 643-644 s on GlusterFS and 624 s on NFS, because most of that time is waiting between phases. NFS was faster, but GlusterFS was chosen because it survives the loss of a node.

For the one-node runs, HTCondor job execution was turned off on exec2 and exec3, while their GlusterFS bricks stayed online.

## Fault-tolerance test

On 21 December, exec2 was force-stopped during Stage 1.

- Its two running jobs were evicted and rerun on exec1 and exec3.
- GlusterFS kept working from the other two copies, then healed exec2's copy after it restarted.
- All 106 jobs finished, and `did_summary.csv` was identical to the reference run.

## Known limitations

- Finished jobs' slots stay claimed for a while and hold CPUs, which causes most of the waiting between phases. Setting `CLAIM_WORKLIFE = 0` cut workflow time from 644 s to 564 s but raised active phase time from 196 s to 510 s, so the default was kept.
- Each benchmark setup was run only twice, and the one-node setup was run on GlusterFS only.
- Automatic Ubuntu updates can restart HTCondor and bring back nodes that were turned off. This spoiled one benchmark run, which was excluded and repeated. Check the job counts per node after every run.
- GlusterFS and NFS traffic inside the cluster is not encrypted. The data is public.

## Security

- No AWS keys, SSH keys or pool passwords are stored in this repository.
- Nodes reach S3 through the Learner Lab instance role.
- The S3 bucket blocks all public access.

## Data and acknowledgements

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page): public data with no passenger names. We count trips by zone and hour and make no attempt to identify anyone.
- Workflow files are adapted from the NET3204 DAGMan material and the HTCondor documentation.

## AI Usage Acknowledgement

- **Yi Jong (M4):** OpenAI ChatGPT was used to assist with
  the implementation and local testing of the supplementary
  analysis script (`analysis/extra/additional_analysis.py`).
- **Jeremy (M2):** Claude was used to assist with 
  troubleshooting and correcting commands in the storage setup
  script (`setup/m2_storage.sh`).
- **Chia Sin (M1):** Claude was used to explain settings and help fix errors
  (`workflow/job.sub`, `workflow/make_dag.py`).
- **Khai Shuen (M3):** Claude was used to assist with planning the overall repository structure (`README.md`), explaining programming concepts, reviewing execution outputs and identifying potential errors (`setup/m3_data.sh`, `analysis/download.sh`, `analysis/stage1.py` and
  `analysis/combine.py`)
