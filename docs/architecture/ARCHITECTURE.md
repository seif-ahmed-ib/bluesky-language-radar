# M02 working architecture

```text
Live WSS / genuine replay / manual ready file
  A: NiFi   → validate/normalize → private DetectDuplicate ─┐
  B: Python → validate/normalize → private bounded dedup ────┤
                                                             v
             Single local Kafka broker / one partition / four-field v1
                                                             |
                                                             v
             Shared Spark validation and window aggregation → console
```

One active live producer and inbox reader. Admitted publish retries remain downstream of the dedup gate. Cache retention and broker acknowledgement are separate. No identity on Kafka, no Spark dedup, and no shared cache service across producers. Genuine live identity and capture depend on D08/D12 approval and runtime evidence. See [file interface](../integration/FILE_INTERFACE.md).

A/B share the live topic and same compatible Spark checkpoint for handover. Replay and tests use isolated profiles. One bounded Complete demo query shows per-post preliminary shares. The same aggregation runs separately in Append to test watermark/late handling. Same-state restart and fresh isolated reset are distinct; offline replay, source disconnect, NiFi handover and broker outage are also distinct.

All-new runtime in Ubuntu WSL2 remains a D01 candidate. Preserve the Windows legacy environment. See [contracts](../integration/INTEGRATION_CONTRACT.md) and [pending D01–D14](../decisions/DECISION_LOG.md).
