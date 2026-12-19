# MemOven

*MemOven: Utility-Driven Cold Start Mitigation for Serverless Clusters* · NSDI ’27

MemOven estimates how many cold starts each additional unit of memory can prevent by keeping instances alive or prewarming them. It allocates memory across functions to minimize the highest cold start ratio among users. The controller revises the allocation periodically and adjusts it as requests arrive.

