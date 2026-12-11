# WP02 — Apache NiFi engineer (N)

Owner: member 2, identity pending. Branch: `feat/nifi-flow`. Status: proposed work package; no implemented flow certified. Owned paths: `nifi/flows/`, `nifi/documentation/`. Review file interface with P and L; do not edit shared schema or Kafka settings unilaterally.

## Goal

Build Mode A: genuine Bluesky Jetstream, manual input and genuine replay converge on equivalent filtering, normalization and required private DetectDuplicate before Kafka. Deliver one UTF-8 JSON object per message, with approved C01 fields only, and readable classification/delivery evidence.

## Start before runtime approval

1. Study FlowFiles, Controller Services, relationships, JSONPath, queues, provenance and backpressure. Draw process group and three ingress lanes, including explicit success, failure and unmatched routes. Document what each proposed processor does.
2. Review C01/C03, D04/D05/D08/D12 and the file interface with L/P. Plan shared synthetic vectors for missing/empty/invalid language arrays, valid multi-tags, non-post/non-create events and malformed data. These are test fixtures, not the real source.
3. Prepare a flow documentation and export/privacy checklist; request broker/profile details from K. Do not install or connect until the relevant environment/source gates permit it.

## Implementation sequence

| Gate | Task | Deliverable |
|---|---|---|
| M03/M04 | Use approved NiFi 1.28.1 and runtime; configure `JettyWebSocketClient` and `ConnectWebSocket`; verify genuine Jetstream `app.bsky.feed.post` over the 10-minute smoke test with P. Confirm actual envelope before fixing JSONPaths. | Sanitized source proof and observed field shape; no identifiers/text in recorded evidence |
| M02/M04 | Plan typed extraction, routing and normalization with the controlling [C01/C03/C06 working rules](../../integration/C02_C06_CONTRACTS.md). Include create-only eligibility, distinct invalid/filtered outcomes and private dedup after validation. Use the observed source paths only after M04 and retain D05/D08 approval gates. | Processor map, configured routing, rejection categories and synthetic fixture checks |
| M05/M06 | Run the minimum A path with K/S through Kafka to actual Spark output. Start with an isolated synthetic smoke; extend the genuine pilot under approved source/privacy controls. Preserve one normalized JSON value and disjoint outcome evidence. | Sanitized flow export, service/processor configuration notes, consumer reconciliation |
| M06/M09 | Add manual `GetFile` ready-file adapter and genuine replay `GetFile` plus controlled replay/rate. Use the trusted adapter to set source_mode; same approved normalization and output as live. | P/N interface parity and timed manual input evidence |
| M10/M12 | Complete full live A acceptance; verify genuine offline replay, queue recovery, stop/resume and separate broker outage with K/L. NiFi-to-Python handover only after A stops. | End-to-end and recovery evidence; explain possible gaps/duplicates |

## Test obligations and acceptance

Participate in T01/T02/T03/T04/T05/T06/T07/T10/T11/T12/T15/T16/T17/T19/T21/T22/T23/T25 and S01/S02/S04 as assigned in TEST_PLAN.md. For T01 show first processor/queue counts and sanitized provenance. T02 checks known matches/nonmatches and counts. T03 compares exact published messages with console consumer after drain. T06 uses small threshold, stops downstream, observes queue/scheduling and demonstrates controlled recovery; do not infer lossless WebSocket behavior. A genuine fallback is not generated data; capture only minimized approved fields after D08/TA handling is resolved.

## Deliverables and DoD

- Sanitized importable flow export and instructions for approved versions, controller services, attributes, relationships and parameter setup; no local credential/config repositories in Git.
- Running canvas and controller-service screenshots, counters, fixture routing outcomes and actual Kafka/console evidence.
- Live, manual and replay A work with approved contract; successful controlled fixture deliveries reconcile after drain; rejected records have explicit non-identifying outcomes; shared parity evidence with P; PR accepted by L. All runtime items remain NOT RUN until evidenced.

Handoff: give P observed non-sensitive source shape and confirm file grammar; take K's bootstrap/topic and give S only approved normalized messages via Kafka; send L sanitized flow and tests. No raw archival, identifying logs, dual live publishing, or silent routing failures.

Viva: FlowFile vs processor vs controller service; purpose of WebSocket, JSONPath, routing, normalization, Kafka publish, backpressure and fallback.

For the selected M02 design, add the private cache gate after validation, prove synthetic HMAC/expiry/failure behavior and test publish retries after admission. Use the shared ready-file interface and gated genuine replay. See [C03 and C06](../../integration/C02_C06_CONTRACTS.md).

Use the [shared DoD](README.md#shared-definition-of-done), [source/path test outcomes](../../progress/TEST_PLAN.md#explicit-boundary-acceptance) and the C06 manual oracle.
