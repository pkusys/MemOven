# MemOven

*MemOven: Utility-Driven Cold Start Mitigation for Serverless Clusters* · NSDI '27

MemOven allocates cluster memory between keep-alive and prewarmed instances to minimize the highest cold start ratio among users. This artifact includes the [system implementation](SYSTEM.md), [Azure and Huawei R1 replay workloads](WORKLOAD.md), and [experiments for Figures 7–10 and 12](EVALUATION_GUIDE.md).

## Getting Started Instructions

**Kick-the-tires:** The basic functionality check is designed to take approximately 30 minutes, including CloudLab setup, assuming node availability. Deployment and replay took about 7 minutes in our test. The check deploys one controller and four workers, runs MemOven on a short Azure trace, and audits the collected results.

**1. Verify the package.** Run all commands from the repository root on a separate x86-64 Linux coordinator with Python 3.11 or 3.12, `g++` with C++17 support, OpenSSH, and GNU tar. For a Git checkout, install Git LFS and run `git lfs pull` first.

```bash
python3 -BS ae.py verify-package
python3 -BS ae.py selftest
python3 -BS ae.py check 3h4 azure-oven-32 --seconds 60
```

Expected status: `VERIFIED` for package checksums, `OK` for local tests, and `PASSED` for the replay input and memory checks.

**2. Deploy the cluster.** Follow the [five-node CloudLab instructions](cloudlab/README.md#environment) through `DEPLOYED 4 workers`. Use dedicated nodes with outbound HTTPS. Deployment requires noninteractive sudo on workers for temporary runtime helpers.

**3. Run the live check.** The driver replays two minutes of warm-up followed by one minute of measured traffic. Keep the coordinator connected through result collection.

```bash
python3 -BS ae.py run 3h4 azure-oven-32 --seconds 60 --diagnostics
python3 -BS ae.py runs
python3 -BS ae.py audit latest
```

**Pass criteria:** the run status is `complete` and the audit prints `VERIFIED` and `WORKERS DRAINED 4`. The [diagnostic files](SYSTEM.md#runtime-evidence) record the controller's estimates, allocation decisions, and request completions.

This completes kick-the-tires. Keep the deployment for the full evaluation or [remove it and release the reservation](cloudlab/README.md#troubleshooting-and-cleanup).

## Detailed Instructions

For Figures 7–10 and 12, we recommend **three hours of trace replay per case on four workers** (`3h4`). This configuration reuses the kick-the-tires cluster: one controller and four workers. For each trace, all policies use the same three-hour window and the same subset of functions.

Each case includes two minutes of warm-up before measurement. Running all ten cases sequentially requires **30 h 20 min of replay**, plus setup, drain, and collection. Check [disk requirements](cloudlab/README.md#environment) before starting.

```bash
python3 -BS ae.py plan 3h4 all --remaining
python3 -BS ae.py run 3h4 all --full
python3 -BS ae.py figures 3h4 --out results/3h4-plots
```

The driver audits completed cases and writes SVG plots and CSV tables to `results/3h4-plots/`. The one-minute check is separate from the full measurements.

| Figures | Comparison | Results |
|---|---|---|
| 7–10 | MemOven, FaaSCache, and RainbowCake on Azure and Huawei R1 at 32 GB per worker | Mean and p90 latency, latency CDF, overall and worst-user cold start ratios |
| 12 | MemOven and FaaSCache on Azure at 28, 30, and 32 GB per worker | Cold start ratio as a function of memory budget |

Compare policies within each trace. The reduced configuration tests the trends reported in the paper. [`3h16` and `24h16`](WORKLOAD.md#replay-presets) provide the full function rosters for the same windows and for a full day, respectively.

[Run experiments separately](EVALUATION_GUIDE.md) · [System components](SYSTEM.md) · [Data and configuration](WORKLOAD.md#data-and-configuration) · [Notices](NOTICE.md)
