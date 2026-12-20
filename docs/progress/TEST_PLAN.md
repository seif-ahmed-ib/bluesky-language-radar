# Test plan — preserved IDs with M02 acceptance extensions
This table preserves the original planning baseline and records scoped phase results. Earlier synthetic evidence is indexed in the [project status](PROJECT_STATUS.md). T01–T06 map to the official checklist. Historical test-count reconciliation remains open.

| ID | Owner | Action / evidence | Status |
|---|---|---|---|
| T01 | N/P | 10-minute genuine source through NiFi; first queue and sanitized provenance, shape/rate/reconnect | TECHNICAL PASS · December 20, 2026 genuine Mode A at `dc9f5cb067211ab7c7860376516644794ec1ab66` recorded 600.017 monotonic seconds and passed the final health checks. The UTC receipt-to-closure bracket was 624.479 seconds. The exact Kafka cut `[25032,40619)` reconciled 15,587 ACKs after independent review found double-counting of counter scopes. The original audit failed and is retained. Formal academic approval remains pending. [Acceptance runbook](../team/LIVE_ACCEPTANCE.md) |
| T02 | N/P | Known input; kept/rejected by reason including create-only | PASS · scoped synthetic evidence at `ddd3d4090c249e4aa2ec99cbc34c8523c62c6ef9` and in the Phase 5 rehearsal. Genuine source verification stays under T01. |
| T03 | K/N | Isolated topic; exact NiFi-to-consumer count after drain | PASS · Phase 2 recorded replay, 1,000 acknowledged and independently read at `[0, 1000)` |
| T04 | N/S/L | Genuine minimized NiFi replay; independent expected windows/shares | PASS · 1,000 genuine recorded values and 25 Complete-mode rows matched the oracle at `750e7eced7c8282f21013f1d1544a42d0c070ab8` |
| T05 | K/N/S | Restart NiFi and Spark same profile/checkpoint; resumed offsets/state | PASS · Phase 5 synthetic NiFi and Spark restarted on the same repositories and checkpoint. An additional manual event advanced Kafka and Spark from 4 to 5 with the same Spark query ID. Phase 2 separately verified genuine recorded checkpoint continuity. |
| T06 | N/L | Small queue threshold; stop downstream, start upstream, resume/drain | PASS · prior synthetic evidence. Mohamed reported this case at `9cba1f34d7f93d0cc166cf2e2bb9262161fab9bc` in [PR #12](https://github.com/seif-ahmed-ib/bluesky-language-radar/pull/12), merged to his verification branch. Separately, [PR #13](https://github.com/seif-ahmed-ib/bluesky-language-radar/pull/13) verified the Funnel cleanup stall and queue drain. |
| T07 | N/K/S | A live end-to-end | PASS · genuine Mode A delivered 15,586 live records and one manual record. Final Spark end was 40,619 with lag zero. All 333 aggregate rows independently matched. |
| T08 | P/K/S | B live end-to-end | PASS · bounded genuine B at `ca61611ccc6aac74615e4df7a8d9c68ddcd90c15` |
| T09 | P/L | NiFi stopped, B active, Kafka/Spark retained | PARTIAL · genuine B with NiFi off verified; genuine handover open |
| T10 | N/P/L | Same fixture on isolated topics; semantic parity | PASS · synthetic scoped A/B Kafka and Spark comparison in PR #13 at `ddd3d4090c249e4aa2ec99cbc34c8523c62c6ef9`; genuine recorded parity is under T19 |
| T11 | N/P/S | Strict schema negatives | NOT RUN |
| T12 | P/N/S | Manual A during live, timed | PASS · one genuine-run en/ar manual marker at Kafka offset 28,299, consumed in Spark batch 28. |
| T13 | P/S | Manual B during live, timed | PASS · both Phase 1 markers matched their Kafka offsets and Spark batches |
| T14 | S/L | Approved expected counts/shares | PARTIAL · genuine B Complete output matched the bounded-cut oracle |
| T15 | S/N/P | Distinct multi-tag counts | PARTIAL · genuine B Complete denominator and tag contributions verified |
| T16 | N/P | Missing/empty/invalid langs | NOT RUN |
| T17 | N/P/S | Malformed JSON and independent mutants | NOT RUN |
| T18 | S | Watermark closure/late event | PASS · isolated synthetic Append watermark and late-event case in merged WP06 at `9cba1f34d7f93d0cc166cf2e2bb9262161fab9bc`; the genuine replay evidence used Complete mode |
| T19 | N/P/S | Offline genuine replay both paths | PASS · Phase 2 replayed the same sealed artifact through NiFi and Python; ordered C01 cuts and independent Spark counts and shares matched |
| T20 | S/K | Checkpoint resume | PASS · Phase 1 Spark resumed at 10,865; Phase 2 cold-resumed at 1,000 and reached 2,000 with the same query identity |
| T21 | L/N/P | Handover, no dual live, gap log | NOT RUN |
| T22 | N/P/S | Boundary duplicates documented | NOT RUN |
| T23 | L/all | Privacy and secrets scan | PARTIAL · genuine live B and recorded fallback C01 cuts, private capture/receipt access and retention review verified; full provenance and fault-matrix coverage remains open |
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

Record a pass only for executed cases with retained evidence at the tested SHA.

## M02 working acceptance extensions

The six official actions above remain in force. These additional cases use the same IDs. The [C01 vectors](../../tests/integration/c01_vectors.json) and [integration vectors](../../tests/integration/m02_integration_vectors.json) are synthetic oracles. Structural and reference checks cannot satisfy runtime evidence.

| Existing ID | Additional evidence to collect |
|---|---|
| T01, T02 | Ten-minute genuine source smoke after privacy/source gates. Separately, feed controlled matches/nonmatches, then eligible repeated identities. Show validation precedes cache insertion and record disjoint disposition and diagnostic counts. |
| T03, T10 | Separate A/B parity topics. Compare four-field records and exact acknowledgements after drain, Kafka records within each partition's [start,end) offset interval and independent Spark window counts. Record pending/failure/uncertain outcomes separately. |
| T04, T19 | Approved minimized genuine replay with preserved time, known counts, isolated profile and explicit replay dedup limits. Synthetic files cannot replace genuine fallback evidence. |
| T05, T20 | Resume compatible checkpoint with an additional event. As separate cases, show graceful last-record accounting, abrupt stop around admission/acknowledgement and a fresh disposable reset with new topic, cache and paths. Preserve live state. |
| T07–T09, T21 | Both live paths, no overlapping producer or inbox reader, A stop/drain, B launch, same live Kafka/Spark state. Report observed gaps and duplicates. Outage interval is chosen and recorded per exercise. |
| T11, T17 | Independent raw lexical, duplicate-key, invalid UTF-8 and clock cases. Exercise the distinct boundary outcomes below, with strict wire validation before Spark event-time/watermark handling. |
| T12, T13 | Shared manual inbox during concurrent live ingestion. Exercise regional/mixed-case/many tags, partial acceptance, blank/all-invalid input, malformed ready files, same-UUID retry and distinct identical submissions. Apply the [C06 manual observation oracle](../integration/C02_C06_CONTRACTS.md#manual-observation-oracle-t12t13) in each mode. |
| T14, T15, T18 | Check per-post denominator with multilingual fixture. Bounded Complete preliminary output, with separate Append profile/checkpoint for event-time advancement, closed-window denominator and late-record evidence. Explain open replay tail. |
| T22, T23 | Independent HMAC parity, private lane namespaces, cache hits/expiry/capacity/error, process restart limits, pre-publish crash and admitted retry bypass. Verify no private IDs/secret in Kafka keys, headers, values, logs or evidence. Show residual repeats still count downstream. |
| T25, S02, S04 | Validate local output/state paths and sanitized evidence (including proposed backup video as approved), separate broker outage, bounded pending and measured cache/queue/memory/lag. |

Record exact steps and installed versions per run. Use the status table and linked evidence for the executed scope.

## Explicit boundary acceptance

Use the existing IDs below. Each owner records input/setup, expected and actual outcome, exact SHA/profile, UTC, sanitized reason/counter or output and PASS/FAIL/NOT RUN/BLOCKED. Check both adapters where applicable.

| Existing ID / accountable owner | Case | Expected outcome and evidence |
|---|---|---|
| T11/T17 · N/P | Harmless additive provider field | Same disposition and four-field wire as the valid control; extra field absent from wire. Use a fresh synthetic identity or cache for each control. |
| T11/T17 · N/P | Required source routing/time/identity field omitted or renamed | INVALID when the field is required at that step. Identify reason; no cache insertion or Kafka publish. An earlier out-of-scope discriminator may FILTER without later fields. M04 supplies observed field paths. |
| T11/T17 · N/P | Wrong required type, including non-array language value | INVALID before cache/publish; sanitized type reason. |
| T02/T16 · N/P | Missing/empty tags or no usable members | FILTERED with no-tags reason and no cache insertion or publish. Mixed input with survivors uses C01 normalization. |
| T11/T17 · S | Invalid normalized Kafka record | Reject with sanitized reason before conversion/watermark; valid neighbors still process. Test unknown/missing keys, types, malformed/duplicate keys, invalid UTF-8 and clock separately. |
| T22 · N/P | Unresolved cache failure | Pending classification, bounded handling and visible uncertainty. No ordinary duplicate or cache-miss admission on unresolved outcome. Show retry/failure cut and Kafka evidence. |
| T12/T13 · P, N for A, K/S for evidence | Manual while live | UTC submission, sanitized manual Kafka offset and matching Spark batch/window delta as specified in C06. Keep live intake active. Inconclusive attribution is BLOCKED for retest, never PASS. |
| T25 · S preflight, K paths/permissions | Existing allowed writable directory | Accept; record resolved path/root and successful preflight using disposable evidence. |
| T25 · S/K | Permitted missing directory below approved writable root | Create safely, verify resolved directory and record creation and successful preflight. |
| T25 · S/K | File/wrong type, unwritable target/parent, or outside root including resolved symlink/traversal escape | Refuse with a case-specific sanitized reason before query start or evidence writes. Verify no artifact or checkpoint was written to the rejected target and no state was reset. Confirm actual permissions under the runtime identity. |
| T25/D11 · L | Backup evidence | If required by confirmed acceptance, verify playable/readable sanitized backup and artifact links. Retain separate live demo evidence. |

## Quality gates A–F

These checks supplement [M00–M14](PROJECT_STATUS.md#execution-overlay-m00m14). Gate A remains open. Gate B has a verified bounded Mode B run; direct genuine Mode A remains blocked. Every future genuine operation requires approval. [Phase 1 evidence](PROJECT_STATUS.md#phase-1--bounded-genuine-mode-b-pilot)

| Gate | Milestones | Acceptance |
|---|---|---|
| A · Requirements and contracts | M00–M03 | Scope, approved contracts/affected owners and compatible installed stack evidenced; unresolved academic or technical items block their affected uses. |
| B · Genuine Live Pilot | M04, M05–M07 | Permitted ten-minute genuine source observation, then genuine ingestion through Kafka and Spark to visible output in both modes. Record sanitized observed shape, UTC, commands, counts, offsets, output and issues. Source-only is partial; synthetic and recorded inputs do not satisfy B. |
| C · Minimum end to end | M05–M07 | Shared Kafka→Spark→output slice and both thin A/B paths execute with isolated known fixtures and recorded oracle; extend with permitted genuine runs. |
| D · Advanced academic features | M06–M12 | Required dedup, provenance, watermark, checkpoints, backpressure, drift, fallback, restart/reset, last-record and failure subcases evidenced. |
| E · Full integration | M09–M13 | Live manual both modes, correct reconciliation and full launch from the actual merged checkout (record its SHA); required regressions and no unresolved critical integration defect. Attempt clean clone or second compatible machine where practical. |
| F · Delivery and viva | M14 | Verified launch commands, five CMD, full demo, approved backup/artifacts and member-led teach-back. |

Verify actual launch entrypoints, NiFi connections and every mandatory stage. Repeat affected component, interface and A/B end-to-end checks after each feature group on the consolidated candidate, and recheck the merged checkout for M13. Resolve failed integrated smoke before adding more features. For a minimum synthetic slice, one valid record with ar/en yields one post and one contribution per tag (100% each under D06); verify Kafka offsets and visible Spark output. Cite actual evidence separately for **Code Written**, **Code Reviewed**, **Component Tested**, **Integration Tested**, **End-to-End Verified** and **Ready for Discussion**.
