# M02 decision and acceptance addendum — proposed, not approved

Date 2026-12-09. L owns; N/P/K/S review. Reference checkout d6b27fa79185b5a0a4fe0067ab84c9c67dd06aca as reported. See DECISION_LOG.md for the controlling approval status of D01–D14. Existing requirements/test IDs are preserved. Merge requires owner approval. AI reports remain private.

| Decision | Proposed selection / unresolved gate |
|---|---|
| D01 | WSL2 Ubuntu 24.04 candidate; preserve legacy Windows environment; M03 actual networking/resources; Windows NiFi fallback only if needed. |
| D02 | Java 11 NiFi, Java 21 Kafka/Spark candidate. Academic exception still open, not approved by silence. |
| D03 | NiFi 1.28.1, Kafka 4.2.2, Spark/PySpark 4.2.1, Python 3.12, matching Scala connector candidate. Exact builds/checksums/clients and offline resolution M03. |
| D04 | Verify actual Jetstream route/envelope/reconnect, source policy and ten-minute genuine smoke M04. No automatic cursor promise. |
| D05 | C01 four fields v1; preserve microseconds, static/time-reference bounds, create-only and tag normalization; privacy precision open. |
| D06 | Per-post denominator, shares may exceed 100% in sum, label clearly; TA acceptance open. |
| D07 | Single Complete query for bounded live console via foreachBatch; separate Append watermark test, independent checkpoint; literal console/output artifact requirement open. |
| D08 | Manual flexible tags and shared ready-file grammar, UUID per submission; ID-free minimized genuine capture proposed, local replay-only line identity. Genuine HMAC/cache/capture and transient raw NiFi privacy approval open. |
| D09 | Persistent broker/checkpoint local roots, separate profiles, restricted access, retention and measured cap/queue/memory/timeouts M03/M05. |
| D10 | Four roles as assigned; ingress DetectDuplicate now required working scope per Week 12, superseding optional-dedup interpretation when approved; downstream dedup and optional broadcast deferred. Onboarding/access not yet evidenced. |
| D11 | Five CMD, manual live, backup screenshots/video, exact checkpoint packaging, submission channel/date and role mapping open. |
| D12 (OPEN proposal) | Bounded independent ingress caches, retry admitted records downstream of dedup, last-record evidence, graceful restart same state, isolated safe reset, no universal loss-free claim. |
| D13 (OPEN proposal) | Evidence counters/offset cuts and visible input/output/checkpoint paths; sanitized aggregate evidence, no raw identities or AI reports. |
| D14 (OPEN technical approval) | Follow Seif's adopted engineering policy in DECISION_LOG.md. No unnecessary infrastructure or downstream ID in the working MVP; technical freeze remains pending. |

## Acceptance changes for existing traceability and test plan

Official announcement T01–T06 unchanged. Week 12 ASR anchors are provisional, not original audio verification. Team leader's report that manual input may be any kind of data is interpreted as flexible input with clear validation; no written TA clarification of privacy/denominator/version yet. These are proposed amendments, not completed requirements or newly numbered official tests. Keep existing IDs, review their actual definitions before folding in changes. W12-01–22 refer to Week 12 change mapping, not existing W01–W12 identifiers.

| Scope | Source / mapping | Required evidence / owner |
|---|---|---|
| Dedup & identity | W12-01/02/21; T02/T10/T22/T23; revise old optional O02 scope | N/P repeat same synthetic identity vs distinct identical values; expiry/cap, cache failure, restart, HMAC parity, safe provenance. |
| Provenance/reconciliation | W12-03/04/20; T03/T10/T23 | L/N/K/P/S isolated offset cuts, counts by disjoint reasons, no identifiers; clean fixture exact. |
| Input/output/checkpoints | W12-05/15/17; T12/T13/T20 | P/N/S arbitrary tag inputs/invalid handling while live, real-time output, path preflight and visible dirs. |
| Restart/reset/last record | W12-06/07/08/09; T05/T20, recovery exercises | L/N/K/P/S same compatible state, separate safe reset, before/after ack evidence; no destructive reset, no fixed outage duration. |
| Backpressure/offsets/keys | W12-10/11/12; T06/T03 | N/K/S small queue controlled stop/drain and progress lag, one partition/null key rationale. |
| Watermark/schema drift | W12-13/14; T11/T17/T18 | N/P source drift dispositions and S raw negatives before watermark; Append later events and late row; explain Complete state and replay tail. See TEST_PLAN.md boundary acceptance. |
| Genuine fallback | W12-16; T04/T19 | N/P/L genuine minimized approved capture, independent oracle; synthetic fixtures never substitute. |
| Two paths and demo evidence | W12-18/19/22; T07/T08/T12/T13; D11 | L/all live A/B, same Kafka/Spark, five CMD, sanitized screenshots and short backup recording after integration. |

Consider separate local test IDs for safe reset, last-record, schema drift, output-path and backup demo only if existing test IDs cannot cover distinct outcomes; no numbering change in this draft. All actual component tests NOT RUN. No guarantee of grade, source continuity or exactly-once delivery.

## Closure checklist

1. Review the reconciled C01–C06, index, file interface, decision log, requirements/traceability, test plan, config and project status together. Owner and affected reviewers sign off the exact draft before freeze.
2. Explicitly record D02/D06/D07/D08 academic uncertainties; synthetic work can proceed once owner approves draft. Do not interpret unavailable TA as approval for privacy-sensitive genuine use.
3. Obtain exact-SHA independent repository audit under milestone policy; no private reports in Git; no merge without leader approval. Runtime/source gates remain M03/M04 and later stages, no test pass implied.
4. Then environment verification and shared fixture execution; individual task files/onboarding only after the agreed prerequisites. Preserve M00/M01 open items and private visibility.

Use the [quality gates and explicit acceptance cases](../progress/TEST_PLAN.md#quality-gates-af), including the shared live manual oracle and separate output-path cases. The engineering policy is in the decision log; this draft preserves independent technical and academic approval gates.
