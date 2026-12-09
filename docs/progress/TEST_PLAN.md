# Test plan — preserved IDs with M02 acceptance extensions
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

Each run: UTC, owner, tested SHA, versions, profile/topic, fixture/provenance, steps, expected, actual, status, sanitized evidence, retest. O01 Broadcast remains deferred. O02 is a historical optional-dedup entry, superseded for planning by required ingress dedup under T02/T10/T22/T23. No downstream Spark dedup in the MVP and no double-counting O02. L owns plan and evidence acceptance.

## Additional acceptance criteria

- T05: Send additional events after restart. Verify resumed offsets and state using the same checkpoint. Explain duplicates and console reprints.
- T06: Verify queue growth, backpressure, downstream recovery and controlled drain. Distinguish queued records from possible live-source losses.
- S04: Proposed 60-minute continuous run. Monitor memory, CPU, Kafka lag, NiFi queues and disk usage. Acceptance thresholds remain pending D09 approval.

All runtime tests remain NOT RUN until actual execution and evidence collection.

## M02 working acceptance extensions

The six official actions above remain in force. These additional cases use the same IDs. The [C01 vectors](../../tests/integration/c01_vectors.json) and [integration vectors](../../tests/integration/m02_integration_vectors.json) are synthetic oracles. Structural and reference checks cannot satisfy runtime evidence.

| Existing ID | Additional evidence to collect |
|---|---|
| T01, T02 | Ten-minute genuine source smoke after privacy/source gates. Separately, feed controlled matches/nonmatches, then eligible repeated identities. Show validation precedes cache insertion and record disjoint disposition and diagnostic counts. |
| T03, T10 | Separate A/B parity topics. Compare four-field records and exact acknowledgements after drain, Kafka records within each partition's [start,end) offset interval and independent Spark window counts. Record pending/failure/uncertain outcomes separately. |
| T04, T19 | Approved minimized genuine replay with preserved time, known counts, isolated profile and explicit replay dedup limits. Synthetic files cannot replace genuine fallback evidence. |
| T05, T20 | Resume compatible checkpoint with an additional event. As separate cases, show graceful last-record accounting, abrupt stop around admission/acknowledgement and a fresh disposable reset with new topic, cache and paths. Preserve live state. |
| T07–T09, T21 | Both live paths, no overlapping producer or inbox reader, A stop/drain, B launch, same live Kafka/Spark state. Report observed gaps and duplicates. Outage interval is chosen and recorded per exercise. |
| T11, T17 | Independent raw lexical, duplicate-key, invalid UTF-8 and clock cases. Verify source drift and invalid input fail before cache insertion/watermark, and accepted C01 records remain strict. |
| T12, T13 | Shared manual inbox during concurrent live ingestion. Exercise regional/mixed-case/many tags, partial acceptance, blank/all-invalid input, malformed ready files, same-UUID retry and distinct identical submissions. Verify live continues, mixed output is labelled and record submission-to-observation latency. |
| T14, T15, T18 | Check per-post denominator with multilingual fixture. Bounded Complete preliminary output, with separate Append profile/checkpoint for event-time advancement, closed-window denominator and late-record evidence. Explain open replay tail. |
| T22, T23 | Independent HMAC parity, private lane namespaces, cache hits/expiry/capacity/error, process restart limits, pre-publish crash and admitted retry bypass. Verify no private IDs/secret in Kafka keys, headers, values, logs or evidence. Show residual repeats still count downstream. |
| T25, S02, S04 | Validate local output/state paths and sanitized evidence (including proposed backup video as approved), separate broker outage, bounded pending and measured cache/queue/memory/lag. |

Record exact steps and installed versions per run. Runtime status for all cases above is NOT RUN.
