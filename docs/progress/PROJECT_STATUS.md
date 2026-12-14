# Project status

## Merged synthetic WP06 evidence — 2026-12-14

At `9cba1f34d7f93d0cc166cf2e2bb9262161fab9bc`, the isolated synthetic WP06 campaign passed both end-to-end paths, Kafka readback parity, concurrent manual attribution, cross-adapter replay, the Append watermark case and selected checkpoint and ingress recovery cases. Genuine source and fallback acceptance remain blocked by D04/D08. Independent setup, the full regression and owner evidence remain open. This entry records runtime evidence without closing any milestone. See the [operator runbook](../team/DEMO_RUNBOOK.md) and [open decisions](../../README.md#genuine-data-and-academic-acceptance).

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
| Integration failure or disconnected stages | Critical / H | All · L/all · M05–M07/M13 | Thin A/B and complete entrypoints, fix first failing interface | Actual offsets→output, full launch from merged checkout | Synthetic WP06 passed; genuine and independent setup open |
| Late pilot or source/API interruption | High / H | Source · N/P/L · M04/M06–M07/M12 | Earliest approved pilot; bounded reconnect and approved capture | T01 genuine 10 min, S01, genuine A/B and fallback evidence | NOT RUN, genuine use gated |
| Identifier exposure | High / M | Ingress/cache/evidence · L/N/P · before genuine use | Private token, minimal local capture, control provenance and retention | D08 approval, T23 export/log/Kafka/provenance checks | Open |
| Contract mismatch | High / M | N/P/K/S · L/all · M02–M07 | Shared C01–C06/vectors with affected-owner review | T10/T11 parity and strict validation | Open |
| Versions or configuration drift | High / H | Stack/config · K/L · M03/M05 | Verify exact builds, compare effective native settings, preserve legacy | T24/S03 evidence and local parity checks | Open |
| Cache loss or residual duplicates | High / M | Ingress/publish · N/P/L · M06/M07/M12 | Bounded cache, retry downstream of dedup; expose uncertainty | T22 cache/ack failure and controlled cuts | Open |
| Wrong shares or checkpoint behavior | High / M | Spark/state · S/K/L · M08/M12 | Approved denominator; profile isolation, compatible restart | T14/T15/T18/T20 expected/actual and offsets | Exercised synthetic cases passed; full acceptance open |
| Missing evidence or demo failure | High / M | Integration/delivery · L/all · M13/M14 | Save sanitized evidence by SHA, rehearse complete launch and fallback | Traceable tests, live five CMD and approved backup | NOT RUN |
| Knowledge or onboarding gap | High / M | Team · L/all · onboarding/M14 | Teach-back during feature delivery, authorized access and setup support | Member demonstrations and accepted access | Open, teach-back not tested |
| Overengineering | Medium / M | Scope · L/all · each PR | Apply eight questions and defer extras | Exact PR complexity/dependency review | Watch |
