# Project status


## December 20 genuine Mode A closeout

The genuine run tested merge `dc9f5cb067211ab7c7860376516644794ec1ab66`. After 600.017 seconds on the monotonic clock and final health checks, Kafka and Spark reconciled `[25032,40619)` with 15,587 valid C01 records and zero lag. One en/ar marker at offset 28,299 was consumed in Spark batch 28. The independent oracle matched 333 rows across 11 windows and 53 languages. The original audit reported 31,174 ACKs because it summed the processor and global NiFi scopes. Processor-scope accounting reconciled 15,587. The 624.479-second UTC receipt-to-closure bracket differs from the monotonic duration and remains unexplained. The run shut down safely. Technical T01 review passed. Formal academic approval remains pending.

The following phase entries preserve historical status at each milestone.

## Final closure review

Merged baseline `fb6cde82746daebdf9ee5ea5af3706bdb5211c96` includes PRs #16–#22. HAProxy is the selected technical design for genuine Mode A. Offline provisioning verified the local identity stores, exact pins, certificate validity, and rendered HAProxy syntax using an isolated address. Existing tests support the TLS and dashboard behavior. T01 and G01 live and academic acceptance remain open. The operator still needs to confirm the dedicated private runtime, live approvals and acceptance evidence. [Six-CMD plan](../team/LIVE_ACCEPTANCE.md) · [Submission matrix](../team/FINAL_DELIVERY.md)

The dedicated stock NiFi 1.28.1 runtime completed a partial genuine Mode A cut at `7253c7a436a8576add28e6fccc4b92b7b4a95cdc` (PR #23 merge). NiFi counted 1,552 received, 671 filtered and 881 acknowledged. Kafka partition 0 advanced from 24151 to 25032, and Spark reached 25032 with lag zero. The first continuous interval from confirmed receipt was at most 20.498 seconds. The attempt was interrupted and consumed, and the manual marker did not run. The team leader reported academic clearance for the attempt. T01 remains open and any further live attempt requires separate authorization.

## Phase 6 — Delivery documentation

The submission manifest, five-CMD handoff, owner presentation order and official-test evidence index are documented against merged Phase 5 baseline `a4aca0632752420c4eb3f7144328efe138e2962a`. The delivery checklist keeps T01/G01 direct genuine NiFi verification and academic acceptance open. Team rehearsal, final artifact review and Seif's submission sign-off remain pending. [Final delivery package](../team/FINAL_DELIVERY.md)

## Phase 5 — Five-CMD synthetic rehearsal

The Windows CMD/WSL launcher exercises the existing synthetic routes with a fresh test topic, private Kafka store and Spark checkpoint per run. It uses stock NiFi 1.28.1, Kafka 4.2.2 and Spark 4.2.1. The optional sixth CMD reads the same Spark output in Streamlit.

| Check | Sanitized result |
|---|---|
| Mode B | Four acknowledgements and an exact Kafka/Spark cut `[0,4)`, including one normalized manual event. Four language-window rows matched the independent cut oracle. The fixture produced one duplicate and two filtered attempts. |
| Mode A | Initial cut `[0,4)` matched across NiFi acknowledgements, Kafka and Spark. One repeated identity was suppressed and two attempts were filtered. NiFi and Spark stopped at the cut. After they restarted against the same state, a new manual event advanced both Kafka and Spark from 4 to 5. Spark kept the same query ID and generated a new run ID. The final cut matched five language-window rows with zero lag. |
| Operator checks | Invalid manual tags, an invalid run ID and a repeated initialization were rejected. The optional Streamlit CMD opened the synthetic output on loopback. |

T02 and the synthetic restart exercise for T05 have local evidence. T03, T04 and T06 reuse the earlier verified cuts and backpressure evidence. T01 direct genuine NiFi source observation remains open under G01 and the separate genuine-activation and academic gates. [Five-CMD commands](../team/DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration) · [Official test evidence index](TEST_PLAN.md)

## Phase 4 — Local language dashboard

The Streamlit dashboard reads the same sanitized Complete and Append aggregate snapshots used by Spark's console. It provides bounded window history, verified per-post shares, scope-aware filters, provenance labels, and an aggregate-only CSV. Optional Spark offsets appear when they are available in a matching progress sample. The dashboard runs independently of the five-CMD pipeline. [Dashboard and synthetic verification](../../dashboard/README.md)

## Phase 3 — G01 relay candidate

The isolated WSL TLS checks passed with the Ubuntu HAProxy 2.8.30 package, stock NiFi 1.28.1 and Java 11. Stock `ConnectWebSocket` delivered one exact synthetic text FlowFile through the mTLS loopback relay. A CA-trusted upstream certificate for the wrong hostname produced no HTTP upgrade and no text FlowFile. The focused local checks also passed. NiFi refused a replacement relay leaf with the same subject and IP SAN, and HAProxy refused a client certificate with the expected subject and an unauthorized key. G01, academic acceptance of the TLS boundary, and genuine activation remain open. [Relay evidence and offline preflight](../../nifi/relay/README.md)

## Phase 2 — Genuine minimized capture and recorded replay

On 2026-12-17 to 2026-12-18 the operator completed one bounded minimized capture and sequential recorded replay through NiFi 1.28.1 and Python at tested implementation `750e7eced7c8282f21013f1d1544a42d0c070ab8`. The capture used verified TLS 1.3 for 23.310 seconds and sealed 1,000 eligible records from 1,791 received frames. Both adapter approvals were bound to the same sealed JSONL and manifest and were consumed. The private retention review was recorded before its 24-hour deadline.

| Check | Sanitized result |
|---|---|
| NiFi replay | 1,000 Kafka acknowledgements in 131.984 seconds, with no pending FlowFiles at the cut. Exact partition 0 cut `[0, 1000)` passed the independent C01 and Spark audit. |
| Closure and restart | NiFi intake and cache stopped, the genuine replay gate was restored to false, and the dedicated instance shut down. Spark cold-resumed on the same checkpoint at offset 1,000 with the same query ID, a new run ID, and effective `local[*]`. |
| Python replay | 1,000 Kafka acknowledgements in 99.311 seconds through the wrapper, with zero pending, ambiguous or failed deliveries. The 100-entry replay cache recorded 900 capacity evictions. Exact cut `[1000, 2000)` passed the independent audit. |
| Parity and shutdown | Each cut produced the same 25 language-window rows and percentages in one Complete-mode window. Final Kafka and Spark end offsets were 2,000 with zero lag. Spark logged its graceful stop at that cut. Monitor and Kafka shutdown were independently verified. |

The operator recovered from a pre-dispatch NiFi policy failure and a separate offline sequencing failure. Neither consumed a replay approval. The successful session retained the A audit and checkpoint across a stopped interval before the separately approved cold resume. Historical failure evidence and all private artifacts remain outside Git.

This closes the executed genuine recorded-replay scope for T04 and T19. Direct genuine NiFi WSS (G01), a live A/B handover, the full restart fault matrix, Append final-window evidence and academic acceptance remain open. [Test evidence](TEST_PLAN.md) · [Decisions](../decisions/DECISION_LOG.md#phase-2--bounded-genuine-recorded-fallback)

## Phase 1 — Bounded genuine Mode B pilot

On 2026-12-17 the operator used the five Windows CMD/WSL2 windows to run Python → Kafka → Spark → console at tested commit `ca61611ccc6aac74615e4df7a8d9c68ddcd90c15`. The 600-second intake deadline triggered a controlled drain. TLS negotiated 1.3, and Spark reported `local[*]` for both launches.

| Check | Sanitized result |
|---|---|
| Producer dispositions | 44,640 received, 20,488 filtered, 1 duplicate, 24,151 acknowledged and zero pending, ambiguous or definite failures. |
| Kafka and Spark | Partition 0 `[0,24151)` held 24,149 genuine live and two manual records. Spark processed the same cut with zero invalid wire records and final lag zero. The bounded oracle matched 319 language-window rows across ten windows. |
| Manual input and restart | The first manual contribution was visible in 3.571 seconds and the second in 4.477 seconds. Spark resumed at offset 10,865 with the same query ID and a new run ID. Both markers were attributed to their Kafka offsets and Spark batches. |
| Cache and shutdown | At 8,000 entries and 120 seconds, 120 samples showed peak recent occupancy of 5,069 and peak pending occupancy of 11. The producer recorded 19,391 expirations and zero capacity evictions. Spark and Kafka shut down cleanly. |

The retained evidence supports the cache, delivery and final-lag results. It contains no continuous RSS, free-memory, free-disk or lag trace, so the telemetry thresholds cannot be independently assessed for the entire run. Kafka retained only C01 on the existing loopback broker with owner-only storage and effective 168-hour delete retention. Private evidence, state and key stay outside Git.

This is a pass for the approved Mode B pilot. Full D09 acceptance, Gate B for both paths, direct genuine Mode A (G01) and TA acceptance remain open. Phase 2 records the separately approved minimized capture and recorded replay results. [Decisions](../decisions/DECISION_LOG.md#phase-1--bounded-mode-b-pilot-evidence) · [Test gates](TEST_PLAN.md#quality-gates-af)

## Merged synthetic WP06 evidence — 2026-12-14

At `9cba1f34d7f93d0cc166cf2e2bb9262161fab9bc`, the isolated synthetic WP06 campaign passed both end-to-end paths, Kafka readback parity, concurrent manual attribution, cross-adapter replay, the Append watermark case and selected checkpoint and ingress recovery cases. This entry records the synthetic evidence available at that SHA. [Operator runbook](../team/DEMO_RUNBOOK.md) · [Open decisions](../../README.md#genuine-data-and-academic-acceptance)

## Initial setup (historical snapshot)

As reported by Seif in the conversation: legacy Spark startup, DataFrame count=10 and RDD collect=[2,4,6,8,10] passed. WSL2 Ubuntu 24.04 installed and launched. Git and gh installed and authenticated. Private repo created, cloned, feat/integration created, directory scaffold and three ignore-pattern checks succeeded. Starter committed at 7323b18, pushed to feat/integration and opened as PR #1. Initial independent repository audit completed; corrections and final review remain pending. GitHub visibility and owner permissions verified; branch protection unavailable; collaborator onboarding pending.

M00 planning reports Gemini, Claude, ChatGPT and Codex handbook audit received. Retrospective repository audit performed; full source audit, corrections and final approval remain open. No new project runtime tests have been run. M01 is in progress; no milestone is certified closed.

M00 Requirements & Compatibility; M01 GitHub Setup; M02 Architecture & Integration Contract; M03 Environment Setup; M04 Bluesky Source; M05 Kafka; M06 NiFi; M07 Python; M08 Spark; M09 Manual Input; M10 Mode A integration; M11 Mode B integration; M12 Fallback/Recovery; M13 Final Testing; M14 Delivery/Viva.

Gate: owner tests + full repository Codex audit + Seif approval before closure. M02 governs shared interface freeze, M03 the approved environment, M04 observed source extraction, and M05 broker-dependent integration. Run isolated synthetic work under its own applicable gates. Start reversible scaffolds in parallel. Keep test evidence linked to commit SHA. Update this file only from evidence.

## M01 progress update - 2026-12-06 (historical snapshot)
- Private repository and owner ADMIN permission verified.
- Pull request 1 remains open.
- Server-side branch protection unavailable: HTTP 403.
- Additional ignore rules: five targeted path checks passed.
- Draft JSON Schema: 13 language-tag cases passed.
- Academic traceability matrix expanded; full source reconciliation remains open.
- Test acceptance criteria, branch governance and config ownership updated.
- Final independent review and leader approval remain pending.
- Collaborator onboarding intentionally deferred until foundation preparation is complete.
- All project runtime tests remain NOT RUN.

## Foundation merge and team preparation (historical snapshot)
- PR 1 merged successfully at a70ff01 following independent review and leader approval.
- Five proposed work packages prepared for four members.
- Team assignments, component branches and invitations remain pending.
- M00 and M01 remain open. All runtime tests remain NOT RUN.

## M02 contract reconciliation — 2026-12-09 (historical snapshot)

The reconciled planning baseline at `eaf7c7d18e0b92ebd0e35fbd1103a7a5e0f00aef` received independent review. Final documentation corrections and engineering policy are prepared locally for focused delta review. The [contract index](../integration/INTEGRATION_CONTRACT.md) links the selected working design and [open D01–D14 decisions](../decisions/DECISION_LOG.md). The PDF handbook was retained and its older technical guidance is marked superseded for M02 planning in README. M00/M01 open items remain open.

Four-field v1, private required ingress dedup and one Spark aggregation per profile are working selections. TA privacy/capture, Java exception, percentage and output decisions are open. Synthetic fixture calculations and structural checks are documentation validation only. All project runtime tests remain NOT RUN. Obtain affected-owner review, independent full-repository audit at the final review SHA and Seif approval before closure. Onboarding and access remain separately gated.

## Execution overlay M00–M14

This is the controlling roadmap for execution. It supersedes the older handbook sequence. See [acceptance gates A–F](TEST_PLAN.md#quality-gates-af). Use thin slices through the eventual shared entrypoints and keep one active live producer. Repeat affected A/B end-to-end checks after each feature group. Repair a failing integrated smoke before adding features.

| Milestone | Immediate evidence or acceptance | Owner |
|---|---|---|
| M00/M01 | Preserve historical source audit, repository review, approval and onboarding obligations. | L |
| M02 | Affected-owner review of contracts/vectors and exact-SHA audit; distinguish planning freeze, TA decisions and later runtime gates. | L/all |
| M03 | Verify approved isolated environment, dependency consistency, effective Java/ports, artifacts and legacy comparison. | K/L, N/P/S |
| M04 | Earliest permitted genuine Live Pilot source step and official ten-minute smoke. Observe actual shape/time/identity/tag extraction; mark affected genuine work BLOCKED if privacy/source approvals are unavailable. Continue reversible synthetic work. | N/P/L |
| M05 | Persistent broker and minimum shared Kafka→Spark→visible output on isolated C01 fixtures; prove actual connector and offline consume. Pull forward only the required M08 slice. | K/S/L |
| M06 | Early minimum NiFi path through shared Kafka/Spark/output. Synthetic smoke, then extend the genuine pilot through A once authorized and controls are verified. | N/K/S/L |
| M07 | Early minimum Python path through the same Kafka/Spark/output. Synthetic smoke, then extend the genuine pilot through B under the same gates. | P/K/S/L |
| M08/M09 | Add strict Spark processing and watermark/checkpoint features incrementally, then prove attributable live manual input in both modes. | S/P/N/K/L |
| M10/M11 | Full acceptance of A and B, parity and required integration tests. Initial connection evidence belongs to M05–M07. | L/all |
| M12/M13 | Approved genuine fallback, recovery/reset, last record and failure evidence; then full regression from merged checkout, resource/evidence review and clean-clone or second-machine attempt when practical. | L/all |
| M14 | Full execution rehearsal, submission materials, five CMD, backup evidence where agreed, and member-led explanation/demonstration. | L/all |

The genuine Live Pilot is required. At M04 start with source evidence and extend it through both pipelines at the earliest authorized point. Synthetic/replay runs provide integration evidence only. Use the [shared Definition of Done](../team/work-packages/README.md#shared-definition-of-done) and actual evidence before reporting completion.

## Compact risk register

These are projected project risks, not demonstrated code defects. Probability H/M is qualitative planning judgment. Review at milestones or when meaningful evidence changes; keep Critical/High risks visible.

| Risk | Severity / probability | Component · owner · due | Prevention or mitigation | Detection / evidence | Status |
|---|---|---|---|---|---|
| Integration failure or disconnected stages | Critical / H | All · L/all · M05–M07/M13 | Thin A/B and complete entrypoints, fix first failing interface | Actual offsets→output, full launch from merged checkout | Synthetic A/B, genuine B and both genuine recorded cuts verified. Live A and the final operator rehearsal remain open. |
| Late pilot or source/API interruption | High / H | Source · N/P/L · M04/M06–M07/M12 | Bound and monitor an approved pilot | T01 genuine 10 min, S01, genuine A/B and fallback evidence | Python observation and bounded B pilot passed. Phase 2 recorded fallback passed. T01 through NiFi remains open. |
| Identifier exposure | High / M | Ingress/cache/evidence · L/N/P · before genuine use | Private token, minimal local capture, control provenance and retention | D08 approval, T23 export/log/Kafka/provenance checks | Exact live B and recorded C01 cuts and minimized capture verified. Genuine live NiFi provenance and academic acceptance remain open. |
| Contract mismatch | High / M | N/P/K/S · L/all · M02–M07 | Shared C01–C06/vectors with affected-owner review | T10/T11 parity and strict validation | Synthetic A/B and recorded C01 agreement verified for audited cuts. Live A evidence remains open. |
| Versions or configuration drift | High / H | Stack/config · K/L · M03/M05 | Verify exact builds, compare effective native settings, preserve legacy | T24/S03 evidence and local parity checks | Offline relay dependencies, stock NARs and cached connector checked. Final private runtime configuration and course version decisions remain open. |
| Cache loss or residual duplicates | High / M | Ingress/publish · N/P/L · M06/M07/M12 | Bounded cache, retry downstream of dedup; expose uncertainty | T22 cache/ack failure and controlled cuts | Synthetic duplicate suppression verified. A cache restart or handover can re-admit identities. The full optional recovery fault matrix remains open. |
| Wrong shares or checkpoint behavior | High / M | Spark/state · S/K/L · M08/M12 | Approved denominator; profile isolation, compatible restart | T14/T15/T18/T20 expected/actual and offsets | Genuine B Complete counts and restart verified; Append evidence remains synthetic and TA acceptance open |
| Missing evidence or demo failure | High / M | Integration/delivery · L/all · M13/M14 | Save sanitized evidence by SHA, rehearse complete launch and fallback | Traceable tests, live five CMD and approved backup | Phase 5 synthetic rehearsal passed both modes. Genuine Mode A acceptance and final team rehearsal remain open. |
| Knowledge or onboarding gap | High / M | Team · L/all · onboarding/M14 | Teach-back during feature delivery, authorized access and setup support | Member demonstrations and accepted access | Open, teach-back not tested |
| Overengineering | Medium / M | Scope · L/all · each PR | Apply eight questions and defer extras | Exact PR complexity/dependency review | Watch |
