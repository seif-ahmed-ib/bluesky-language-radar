# Test plan — Handbook v1.2 p.18
All project tests NOT RUN. The three historical legacy smoke results are not new project test passes. T01–T06 are official checklist mapping. Historical master count 42 core/support + 8 optional remains to reconcile; do not invent IDs.

| ID | Owner | Action / evidence | Status |
|---|---|---|---|
| T01 | N/P | 10-minute real NiFi source; first queue and sanitized provenance, shape/rate/reconnect | NOT RUN |
| T02 | N/P | Known input; kept/rejected by reason including create-only | NOT RUN |
| T03 | K/N | Isolated topic; exact NiFi-to-consumer count after drain | NOT RUN |
| T04 | N/S/L | Genuine minimized NiFi replay; independent expected windows/shares | NOT RUN |
| T05 | K/N/S | Restart NiFi and Spark same profile/checkpoint; resumed offsets/state | NOT RUN |
| T06 | N/L | Small queue threshold; stop downstream, start upstream, resume/drain | NOT RUN |
| T07 | N/K/S | A live end-to-end | NOT RUN |
| T08 | P/K/S | B live end-to-end | NOT RUN |
| T09 | P/L | NiFi stopped, B active, Kafka/Spark retained | NOT RUN |
| T10 | N/P/L | Same fixture on isolated topics; semantic parity | NOT RUN |
| T11 | N/P/S | Strict schema negatives | NOT RUN |
| T12 | P/N/S | Manual A during live, timed | NOT RUN |
| T13 | P/S | Manual B during live, timed | NOT RUN |
| T14 | S/L | Approved expected counts/shares | NOT RUN |
| T15 | S/N/P | Distinct multi-tag counts | NOT RUN |
| T16 | N/P | Missing/empty/invalid langs | NOT RUN |
| T17 | N/P/S | Malformed JSON and independent mutants | NOT RUN |
| T18 | S | Watermark closure/late event | NOT RUN |
| T19 | N/P/S | Offline genuine replay both paths | NOT RUN |
| T20 | S/K | Checkpoint resume | NOT RUN |
| T21 | L/N/P | Handover, no dual live, gap log | NOT RUN |
| T22 | N/P/S | Boundary duplicates documented | NOT RUN |
| T23 | L/all | Privacy and secrets scan | NOT RUN |
| T24 | K | Exact versions and second setup | NOT RUN |
| T25 | L/all | Legacy and pipeline regression | NOT RUN |
| S01 | N/P | API disconnect/retry or replay | NOT RUN |
| S02 | K/N/P | Broker stop/resume without format | NOT RUN |
| S03 | K/S | Cached connector actual offline consume | NOT RUN |
| S04 | L/K/all | Soak: memory, lag, queue, disk | NOT RUN |
| S05 | K | WSL storage persistence | NOT RUN |
| S06 | K/L | Before/after legacy regression | NOT RUN |

Each run: UTC, owner, tested SHA, versions, profile/topic, fixture/provenance, steps, expected, actual, status, sanitized evidence, retest. O01 Broadcast/O02 dedup deferred. L owns plan and evidence acceptance.

## Additional acceptance criteria

- T05: Send additional events after restart. Verify resumed offsets and state using the same checkpoint. Explain duplicates and console reprints.
- T06: Verify queue growth, backpressure, downstream recovery and controlled drain. Distinguish queued records from possible live-source losses.
- S04: Proposed 60-minute continuous run. Monitor memory, CPU, Kafka lag, NiFi queues and disk usage. Acceptance thresholds remain pending D09 approval.

All runtime tests remain NOT RUN until actual execution and evidence collection.
