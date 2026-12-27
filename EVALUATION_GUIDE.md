# Run the experiments

Run commands from the repository root on the Linux coordinator after [CloudLab deployment](cloudlab/README.md#environment). Use one batch at a time per deployment. Keep the coordinator online through collection.

The [README](README.md#detailed-instructions) runs all five figures in one batch. The two command groups below run the same experiments in stages, with separate plot directories. Each `3h4` case includes two minutes of warm-up and three hours of measurement.

| Experiment | Cases on a fresh deployment | Replay time | After the main comparison |
|---|---:|---:|---:|
| Figures 7–10 | 6 | 18 h 12 min | — |
| Figure 12 | 6 | 18 h 12 min | 4 additional cases, 12 h 8 min |
| All five figures | 10 distinct | 30 h 20 min | — |

Times exclude setup, drain, and collection. `plan --remaining` lists the cases still required. `run --full` executes the configured measurement window and reuses compatible completed cases. `figures` checks the results and writes plots to a new output directory.

## Figures 7–10: Main comparison

The six cases use a 32 GB budget per worker. Each policy replays the same input for a given trace.

| Policy | Azure Functions | Huawei R1 |
|---|---|---|
| [MemOven](config/oven.cfg) | `azure-oven-32` | `r1-oven-32` |
| [FaaSCache](config/fc.cfg) | `azure-fc-32` | `r1-fc-32` |
| [RainbowCake](config/rc.cfg) | `azure-rc-32` | `r1-rc-32` |

```bash
python3 -BS ae.py plan 3h4 main --remaining
python3 -BS ae.py run 3h4 main --full
python3 -BS ae.py figures 3h4 --figure 7 8 9 10 --out results/3h4-main
```

`results/3h4-main/` contains `fig7.svg` through `fig10.svg` and matching CSV tables.

Measurements exclude warm-up requests and include all requests scheduled within the measurement window, even if they complete later.

| Figure | Measurement |
|---|---|
| 7 | Mean and p90 end-to-end latency, overall and by program. |
| 8 | Latency CDF for each policy and trace. |
| 9 | Cold starts as a percentage of measured calls. |
| 10 | Highest smoothed cold start ratio among active users, computed separately for each policy and trace. |

## Figure 12: Memory budgets

This experiment compares MemOven and FaaSCache on Azure at 28, 30, and 32 GB per worker. Keep the two 32 GB Azure runs from the main comparison in the same results directory for reuse.

```bash
python3 -BS ae.py plan 3h4 fig12 --remaining
python3 -BS ae.py run 3h4 fig12 --full
python3 -BS ae.py figures 3h4 --figure 12 --out results/3h4-memory
```

`results/3h4-memory/fig12.svg` and `fig12.csv` report the overall cold start ratio for each policy and budget.

## Other configurations

For [16 workers](cloudlab/README.md#optional-configurations), use the corresponding [replay preset](WORKLOAD.md#replay-presets) and inventory:

```bash
python3 -BS ae.py plan 3h16 all --remaining --cluster large.local.json
python3 -BS ae.py run 3h16 all --full --cluster large.local.json
python3 -BS ae.py figures 3h16 --out results/3h16-plots
```

The `3h16` batch requires 30 h 20 min of replay. For the full-day inputs, replace `3h16` with `24h16` throughout. All ten full-day cases require 240 h of sequential replay.

## Local plotting example

To check the plotting tools without a cluster, use the separate [30-minute sample](examples/plotting-30min/summary.json.gz):

```bash
python3 -BS ae.py example --out example-figures/preview
```

The sample uses a different input and generates all five figures as SVG plots and CSV tables. The experiment plots above use measurements collected under `results/`.
