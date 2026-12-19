# Workloads

We provide the workloads that support the main experiments of the MemOven paper. The `data/` directory ships the two 24-hour replay traces used in our evaluation — Azure Functions 2019 and Huawei Public 2025 Region 1 (R1) — in the exact form consumed by the replay harness. The sections below describe how each workload was sampled and reconstructed from its source trace.

## Sampling a workload

**Select functions.** Start with a continuous day from a production trace. Group functions by invocation frequency, burstiness, duration and memory demand. Sample across groups to include frequent calls that can reuse instances, bursts that create contention and sparse calls separated by long idle periods. Keep distinct function identities even when they share a name.

**Shape request rates.** Align the request rate with the corresponding node and resource configuration, controlling the rate so that the experiment runs with adequate memory headroom. We uniformly downsample the function requests so that the overall request rate stays at an appropriate level.

**Assign arrival times and resource demands.** For Azure Functions 2019, distribute each minute’s sampled calls across seconds using activity patterns from Huawei Private 2023. Each function can have a fixed offset within the minute. We account for each function’s memory usage and execution time based on the records in the trace.

[Data sources and attribution](NOTICE.md#trace-data)
