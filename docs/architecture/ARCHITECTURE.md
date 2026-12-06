# Working architecture — D01 pending
```text
Live WSS ─┐                    ┌─ Live WSS
Replay ───┼─ NiFi (A)          ├─ Replay
Manual ───┘       │            └─ Manual → Python (B)
                  └──────┬─────────────────┘
                         v
             Kafka / bluesky-languages
                         v
             Shared Spark Structured Streaming
                    console + checkpoint
```
All-new runtime in Ubuntu WSL2 proposed; Windows host retains legacy environment. A and B are independently runnable and share broker and Spark logic; one live producer at a time. Manual A uses a trusted ready-file adapter, replay A uses GetFile + controlled replay; B uses Python adapters. No raw personal identifiers persist. Offline replay, NiFi handover and broker outage are separate scenarios. See handbook pp.3, 10–14, 19 and pending D01–D09. Do not treat this diagram as a completed deployment.
