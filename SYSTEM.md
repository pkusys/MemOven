# MemOven system components

MemOven consists of a C++ controller and a Python invoker on each worker. The controller estimates the utility of alternative memory allocations, assigns a policy and instance quota to each function, and updates those decisions as requests arrive. The invokers execute requests and manage instances.

## Controller

### Exploration-based cold start estimator (Section 4.4)

[`Shadow`](src/estimate.hpp) tracks two ordered sets of shadow instances per function: keep-alive (K) and prewarm (P). A shadow instance records when a slot would next be available. A K slot becomes available on completion; a P slot becomes available when its replacement finishes preparing.

The first ready slot at rank `r` represents a hit for every quota of at least `r`. This inclusion property lets the estimator evaluate multiple quotas from one arrival. [`Planner`](src/planner.hpp) combines these observations into per-function utility forecasts for K and P. Each curve estimates the number of cold starts avoided at each quota.

### Hierarchical cold start optimizer (Section 4.5)

**Periodic allocation.** Once per minute, [`optimize`](src/plan.cpp) uses dynamic programming to determine each user's achievable utility at different memory budgets. It selects the highest feasible common warm start target across users and reconstructs each function's mode and instance quota.

**Per-invocation adjustment.** Between plans, the [controller](src/controller.cpp) uses [marginal utility per unit of memory](src/indices.hpp) to add, exchange, or release slots. The [slot manager](src/slots.hpp) tracks the instances assigned to each quota. A slot allocated for prewarming can still be in preparation when a request arrives.

## Request execution

The controller dispatches requests and issues prewarm, keep-alive, and eviction commands through the [Kafka bridge](src/bridge.py). Each [worker](src/worker.py) passes commands to the [invoker](src/invoker.py), which manages instances through [containerd](src/helper.go). The [guest](src/guest.cpp) executes the assigned [benchmark program](src/workload.cpp). Completion messages update the controller's instance state and the estimator.

## Runtime evidence

The [kick-the-tires run](README.md#getting-started-instructions) uses `--diagnostics` to collect MemOven's estimator and optimizer logs alongside the standard execution logs. These records show how the controller translates estimated utility into instance quotas and adjusts them between planning rounds.

Use `python3 -BS ae.py runs` to find the run ID. The following files are in `results/<run-id>/controller/output/` on the coordinator.

| MemOven component | Diagnostic files | Evidence |
|---|---|---|
| Cold start estimator | `shadow.csv` | For each request, `kr` and `pr` give the first ready shadow slot for K and P, respectively. Zero means no slot was ready in that mode. |
| Periodic optimizer | `plans.csv`, `dp.csv` | Each round's memory budget and target, plus each function's utility curves (`k`, `p`), selected mode (`chosen`), and quota (`n`). |
| Per-invocation adjustment | `quotas.csv` | Changes to each function's mode and quota. The `cause` field distinguishes periodic updates (`dp`) from online adjustments such as `exchange` and `pressure`. |
