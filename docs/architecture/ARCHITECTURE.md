# Merged architecture and working contracts

```mermaid
flowchart LR
    W["WebSocket (loopback for synthetic tests)"] --> A
    W --> B
    J["Approved Jetstream · bounded genuine pilot"] --> B
    J -.-> G["G01 · HAProxy TLS relay<br/>Selected design, live acceptance open"]
    G -.-> A
    M["I02 manual ready file"] --> A
    M --> B
    R["I03 minimized JSONL replay and manifest"] --> A
    R --> B
    A["Mode A · NiFi<br/>Validate, normalize, DetectDuplicate"] --> K
    B["Mode B · Python<br/>Validate, normalize, bounded dedup"] --> K
    K["Local Kafka · C01 v1, null key<br/>One partition, replication factor 1"] --> S
    S["Spark · strict validation<br/>UTC event-time windows and per-post shares"] --> O["Console and local aggregate/progress evidence"]
    O -.-> D["Optional loopback dashboard<br/>Read-only aggregate files"]
    S -.-> C["Local checkpoint · offsets and state"]
```

Mode A uses `ConnectWebSocket` with Jetty, `GetFile` for manual/replay input and `ControlRate` for replay. It validates and normalizes before the standard `DetectDuplicate` processor checks a bounded mutual TLS cache. `PublishKafka_2_6` publishes accepted records. Mode B uses the Python WebSocket client or offline replay reader, polls the same I02 file interface, and uses its own bounded in-process deduplication cache and delivery callbacks. Both keep retry of admitted work downstream of deduplication. Cache admission, Kafka acknowledgement and manual file cleanup are separate events. [NiFi flow guide](../../nifi/documentation/README.md) · [Python operation](../../producer/README.md)

There is one active publisher and inbox reader for the live lane. The adapters share the C01 wire contract and live topic. Kafka carries exactly `schema_version`, `event_time_us`, `languages` and `source_mode`. Private identities stay at ingress. Spark has no identity-based deduplication. Synthetic and replay topics, inboxes and checkpoints are isolated from live state. A planned live handover can reuse the running Spark consumer or its compatible checkpoint after draining and stopping the first publisher. The ingress caches are independent and cache loss can allow residual repeats. [C01–C06](../integration/INTEGRATION_CONTRACT.md) · [I02/I03](../integration/FILE_INTERFACE.md)

The merged Spark application uses a single aggregation per running profile. Complete prints preliminary per-window counts and per-post shares. Append is a separate isolated test for watermark finalization and late data. Resume using identical compatible settings. Use fresh state for a fresh run. [Spark operation](../../spark/README.md)

Ubuntu WSL2 hosts the tested synthetic paths, the verified genuine Mode B pilot and both historical genuine recorded replays. The Mode B pilot reconciled timed manual input and Spark checkpoint recovery on the shared Kafka pipeline. The selected Mode A design adds HAProxy between the public endpoint and stock NiFi. The loopback leg uses pinned mutual TLS. HAProxy checks the public chain and hostname on the upstream leg. Its live evidence and academic approval remain open. Future genuine activity is separately authorized. [Phase 1 results](../progress/PROJECT_STATUS.md#phase-1--bounded-genuine-mode-b-pilot) · [G01 design](../../nifi/relay/README.md)
