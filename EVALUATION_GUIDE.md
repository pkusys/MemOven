# Run MemOven

## Build and distribute

On the [prepared controller](cloudlab/README.md), run these commands from the repository root. Skip the first command if you already have both replay files.

```bash
git lfs pull
bash build.sh
cp cloudlab/nodes.yaml nodes.local.json
```

Check host addresses and CPU assignments in `nodes.local.json`. Copy `src/`, `build/bin/` and `build/runtime/python/` to the same relative paths on each worker. Keep the replay files on the controller. Run all commands below from the repository root on the indicated host.

## Try a short replay

1. **Controller.** Initialize a run with a fresh ID. This example uses `smoke01`.

```bash
python3.11 -BS src/role.py init smoke01 nodes.local.json
```

2. **Controller.** Send each worker only its own credential directory. For example, copy `runs/smoke01/worker1/` to `private/smoke01/worker1/` on `worker01`. Start Kafka and wait for `ready`.

```bash
python3.11 -BS src/role.py start smoke01
```

3. **Each worker.** Start the Invoker. Replace both occurrences of the worker index with the host’s number from 1 to 16, without leading zeros. Keep the session open.

```bash
python3.11 -BS src/role.py worker smoke01 1 private/smoke01/worker1
```

4. **Controller.** Wait for all 16 workers to print `MEMOVEN_READY`. Replay the first two seconds of Azure traffic.

```bash
python3.11 -BS src/role.py controller smoke01 azure-oven-32 --seconds 2
```

5. **Controller.** After `DRAINED smoke01` and worker exit, stop Kafka. Expect 208 responses in `runs/smoke01/output/responses.csv`, excluding the header.

```bash
python3.11 -BS src/role.py stop smoke01
```

## Full experiments

Repeat steps 1–5 with a fresh run ID throughout, including credential paths. In step 4, use one case from [config/cases.csv](config/cases.csv) and omit `--seconds 2` for the default 24-hour replay. Each worker has a 32 GB logical budget.

| Policy | Azure Functions | Huawei R1 |
| --- | --- | --- |
| MemOven | `azure-oven-32` | `r1-oven-32` |
| FaaSCache | `azure-fc-32` | `r1-fc-32` |
| RainbowCake | `azure-rc-32` | `r1-rc-32` |

Allow six days of replay if running sequentially. Save `runs/<id>/output/` and each worker’s `runs/<id>/work<N>/` logs before releasing the machines.

## Measurements

Use the completed requests in `responses.csv`. Timestamps are in microseconds.

| Figure | Measurement from the completed responses |
| --- | --- |
| 7 | Compute `(response - scheduled) / 1000` in milliseconds. Report mean and nearest-rank p90 overall and for each of the nine programs, grouped by `kind`. |
| 8 | Form the empirical CDF of the same end-to-end latencies for each policy. |
| 9 | Count rows with `layer < 3`, including partial starts, and divide by all responses. |
| 10 | Group those counts by `owner`. |

[Workload construction](WORKLOAD.md)
