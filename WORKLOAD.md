# Workloads

We provide the workloads that support the main experiments of the MemOven paper. The `data/` directory contains two 24-hour replay traces derived from Azure Functions 2019 and Huawei Public 2025 Region 1 (R1). Each trace has a function roster and a time-ordered request archive. All replay configurations use these same files.

## Sampling a workload

**Select functions.** Start with a continuous day from a production trace. Group functions by invocation frequency, burstiness, duration and memory demand. Sample across groups to include frequent calls that can reuse instances, bursts that create contention and sparse calls separated by long idle periods. Keep distinct function identities even when they share a name.

**Shape request rates.** Align the request rate with the corresponding node and resource configuration, controlling the rate so that the experiment runs with adequate memory headroom. We uniformly downsample the function requests so that the overall request rate stays at an appropriate level.

**Assign arrival times and resource demands.** For Azure Functions 2019, distribute each minute’s sampled calls across seconds using activity patterns from Huawei Private 2023. Each function can have a fixed offset within the minute. We account for each function’s memory usage and execution time based on the records in the trace.

[Data sources and attribution](NOTICE.md#trace-data)

## Data and configuration

Each replay combines a [preset](#replay-presets) with a [case](config/cases.csv). The preset specifies the worker count and selects a time window and a set of functions from each trace in `data/`. The case specifies the trace, scheduling policy, and memory budget per worker.

For each trace, `24h16` uses the full day and the full function roster. `3h16` restricts the replay to a three-hour measurement window plus warm-up. `3h4` uses the same window and retains only requests for a subset of those functions.

To compare policies, keep the preset, trace, and budget fixed. For example, `3h4 azure-oven-32` and `3h4 azure-fc-32` replay the same Azure requests with MemOven and FaaSCache, respectively, at 32 GB per worker.

## Replay presets

| Preset | Workers | Function selection | Warm-up | Measurement per case |
|---|---:|---|---:|---:|
| [`3h4`](config/3h4/config.json) (recommended) | 4 | Subset | 2 min | 3 h |
| [`3h16`](config/3h16/config.json) | 16 | Full roster | 2 min | 3 h |
| [`24h16`](config/24h16/config.json) | 16 | Full roster | None | 24 h |

Each deployment also requires one controller.

## Custom configurations

Use `python3 -BS ae.py create <name>` to save a new configuration under `custom/<name>/`. Specify the following parameters:

- **Cluster size:** set `--workers` to the number of workers in the deployment (1–16).
- **Time windows:** set `--minutes` and `--warmup` for both traces. Warm-up immediately precedes measurement. Both intervals must fit within the day.
- **Function selection:** set `--azure-functions` and `--r1-functions` to the number of functions to select from each full roster. The optional `--selection-seed` controls which functions are selected. All replays using this configuration reuse the saved selection for each trace.

For example, the following commands prepare a ten-minute measurement with two minutes of warm-up on four workers:

```bash
python3 -BS ae.py create trial --workers 4 --minutes 10 --warmup 2 \
  --azure-start 104 --azure-functions 800 --r1-start 473 --r1-functions 600 --selection-seed 27
python3 -BS ae.py expand trial both
python3 -BS ae.py check trial main
```

To run a custom configuration, replace `3h4` with its name in the [experiment commands](EVALUATION_GUIDE.md#figures-710-main-comparison) and use a new plot directory.
