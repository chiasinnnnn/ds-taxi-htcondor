# NYC Congestion Pricing Analysis on an HTCondor Cluster

NET3204 Distributed Systems, Final Project (Sunway University, September 2026 semester)

This project measures whether NYC's congestion pricing (started 5 January 2025 in the Manhattan Congestion Relief Zone) is **associated with** a change in taxi and ride-hail trips. It compares 2024 and 2025 using a difference-in-differences (DiD) design: zones inside the charging zone versus zones outside it.

The analysis runs as a 106-job HTCondor DAGMan workflow on a 5-node AWS cluster with GlusterFS replicated storage.

## Team

| Member | Role |
|---|---|
| Chia Sin (M1) | Cluster lead: HTCondor pool, DAGMan workflow, benchmarks, fault-tolerance test |
| Jeremy (M2) | Storage: GlusterFS, NFS, S3 |
| Khai Shuen (M3) | Data preparation, Stage 1, COMBINE, scaling analysis (group leader) |
| Yi Jong (M4) | Stage 2, MERGE, DiD analysis, charts |

## Architecture

| Node | Role |
|---|---|
| cm | Central manager (collector and negotiator) |
| submit | Submits the DAG, runs DAGMan |
| exec1, exec2, exec3 | Execute nodes, each holding one GlusterFS brick |

- **Instances:** 5 × t3.medium, Ubuntu 24.04, AWS Academy Learner Lab
- **Scheduler:** HTCondor 26.1.0 with partitionable slots, pool-password and IDTOKENS authentication, and a custom `HasGluster` ClassAd so jobs only land on nodes with the shared volume mounted
- **Storage:** GlusterFS 11.1, volume `gv0`, replica 3 (one brick per execute node). NFS was tested as an alternative.
- **Input and output:** raw TLC Parquet files and final results are kept in the S3 bucket `ds-taxi-htcondor-2026` (all public access blocked)
- **Software:** Python 3.12.3, pandas 3.1.2, pyarrow 26.0.1, AWS CLI 2.35.21

## Workflow (106 jobs)

```
DOWNLOAD -> STAGE 1 (x[N] in parallel) -> COMBINE -> STAGE 2 (x[N] in parallel) -> MERGE -> UPLOAD
```

| Step | What it does | Memory request |
|---|---|---|
| DOWNLOAD | Copies the raw TLC files from S3 to the Gluster volume | 512 MB |
| STAGE 1 | Cleans one month and service of trips, aggregates them to zone-hour counts | 1500 MB |
| COMBINE | Joins all Stage 1 outputs (8,630,124 zone-hour rows) | 512 MB |
| STAGE 2 | Computes per-group daily counts for the DiD | 512 MB |
| MERGE | Produces `did_summary.csv` with estimates and confidence intervals | 512 MB |
| UPLOAD | Copies results back to S3 | 512 MB |

Every job has `RETRY 2` in DAGMan, so a failed job is rerun automatically. If the DAG is interrupted, DAGMan writes a rescue file and resumes from it.

## Repository layout

```
[job.sub]          HTCondor submit description shared by all jobs
[make_dag.py]      Generates taxi.dag (106 nodes and dependencies)
[stage1.py]        Stage 1 cleaning and aggregation
[combine.py]       COMBINE step
[stage2.py]        Stage 2
[merge.py]         MERGE and DiD estimates
[upload.sh]        UPLOAD to S3
[config/]          HTCondor config snippets (e.g. 96-tuning.conf, 97-storage.conf)
[stats.sh]         Extracts timings from a run's HTCondor history
```

## How to run

Run this on the **submit** node, once the pool and the Gluster volume are up.

1. Check that the pool is healthy:
   ```bash
   condor_status            # all 3 execute nodes should be listed
   sudo gluster volume status gv0   # all bricks Online = Y
   ```
2. Create a **new, empty** run folder. Reusing an old folder makes DAGMan resume from a rescue file.
   ```bash
   mkdir -p ~/runs/<run-name> && cd ~/runs/<run-name>
   python3 [path/to/make_dag.py] [arguments]
   ```
3. Submit and watch:
   ```bash
   condor_submit_dag taxi.dag
   condor_q -dag -nobatch
   tail -f taxi.dag.dagman.out
   ```
4. The run is finished when `taxi.dag.dagman.out` shows `EXITING WITH STATUS 0`. Then:
   ```bash
   [path/to/stats.sh] .
   ```

## Results

**Analysis** (2024 vs 2025, yellow, green and FHVHV trips):

| Measure | Estimate | 95% CI |
|---|---|---|
| Absolute DiD | −122.2 trips per zone per day | −161.4 to −79.0 |
| Percentage DiD | −6.106 percentage points | −6.963 to −5.156 |

Placebo tests within 2024 gave −1.535 and −1.869 pp. Inside and outside zones were already drifting apart before the policy, so we report the result as an association, not a proven causal effect.

**Data volume:** 570,587,759 trips kept (99.37%). 3,615,242 trips were dropped for invalid fares and 1,046 for invalid dates.

**Benchmarks** (active phase time = Stage 1 span + COMBINE + Stage 2 span + MERGE; mean of repeated runs, in seconds):

| Storage | 2 execute nodes | 3 execute nodes | Speed-up |
|---|---|---|---|
| GlusterFS replica 3 | 197.5 | 140 | 1.41× |
| NFS | 185 | 119.5 | 1.55× |

End-to-end workflow time stayed about the same (643–644 s on GlusterFS, 624 s on NFS), because most of it is scheduling waits between phases, not computing. Every run produced an identical `did_summary.csv`.

## Fault-tolerance test

During a full run (21 December), exec2 was force-stopped in the middle of Stage 1.

- HTCondor detected the lost jobs and reran the 2 affected jobs on exec1 and exec3.
- GlusterFS kept serving the data from the other two bricks.
- After exec2 was restarted, Gluster self-heal restored its brick (77 heal operations).
- The run finished with `STATUS 0`, all 106 jobs complete, and a result identical to every other run.

## Known issues and lessons

- **Idle claims:** after a job finishes, its slot stays claimed for a while and holds a CPU. This is why end-to-end time doesn't fall when nodes are added. `CLAIM_WORKLIFE = 0` reduced the workflow time (644 → 564 s) but distorted the per-phase measurements, so the default was kept for benchmarking.
- **Memory requests** were set from measured peaks, because HTCondor under-reports memory for short jobs.
- The full issue log is in Appendix B of the report.

## Security

- No AWS keys, SSH keys or pool password are stored in this repository. Nodes use the Learner Lab IAM role (`LabRole`).
- The S3 bucket blocks all public access.
- Public IPs change on every lab restart and are not recorded here.

## Data source and acknowledgements

- NYC Taxi & Limousine Commission (TLC) Trip Record Data: public, with no personal information. We aggregated it to zone-hour level.
- [AI tools used and what for, matching the report's AI acknowledgement]
