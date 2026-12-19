# MemOven

*MemOven: Utility-Driven Cold Start Mitigation for Serverless Clusters* · NSDI ’27

MemOven estimates how many cold starts each additional unit of memory can prevent by keeping instances alive or prewarming them. It allocates memory across functions to minimize the highest cold start ratio among users. The controller revises the allocation periodically and adjusts it as requests arrive.

## Evaluation

Compare MemOven with FaaSCache and RainbowCake on [Azure Functions and Huawei R1](WORKLOAD.md). Figures 7–10 cover request latency and cold start ratios across requests and users.

1. [Prepare the cluster](cloudlab/README.md). Use one controller and 16 workers, each with eight physical cores and 64 GB of RAM.
2. [Build and run the example](EVALUATION_GUIDE.md). Replay two seconds of Azure traffic to check the setup.
3. [Run the six experiments](EVALUATION_GUIDE.md#full-experiments). Each policy replays the same 24-hour input for each workload.

[System source](src/) · [Data and software notices](NOTICE.md)
