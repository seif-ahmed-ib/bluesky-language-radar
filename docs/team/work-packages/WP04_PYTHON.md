# WP04 — Python producer and manual input (P)

Owner: member 3, same person as WP03; identity pending. Branch: `feat/python-producer`. Status: proposed work package. Own `producer/src/`, `tests/producer/`, `tests/manual_input/`, `requirements.txt` (pins after approval), and edit `docs/integration/FILE_INTERFACE.md` with N/L review. K retains Kafka/launcher ownership. Do not independently change shared schema/topic.

## Goal

Mode B replaces only NiFi: Python ingests genuine Jetstream, filters/normalizes to the same contract, publishes to the shared Kafka/Spark path, and supports genuine replay. Provide a human manual CLI for both modes. The CLI writes the same ready file in both modes. NiFi reads it in A and Python reads and publishes it in B. Required private dedup is bounded and local. Manual data is explicitly manual, never a substitute for the live source.

## Start now without broker or installations

1. Learn Python JSON, WebSocket/asyncio, Kafka delivery callbacks, retry/flush and unit testing. Sketch pure parsing/filter/normalization functions and test harness, with candidate cases clearly marked draft. Reuse L's reviewed fixtures when available; do not freeze extraction paths before source verification.
2. With N/L, review the current I02 manual-ready-file and I03 genuine replay grammar/paths, rejection and recoverable intake handoff, source provenance/retention, and timestamp semantics. Proposed temp-to-ready same-filesystem atomic rename must not expose partial files.
3. Coordinate WP03 workload: prioritize runtime and broker preparation; reversible pure-function preparation may proceed as capacity allows. No dependency installs or global Python changes before M03.

## Implementation sequence

| Gate | Task | Deliverable |
|---|---|---|
| M02/M04 | Approve C01/C04 with L/N/S and verify real Jetstream envelope/10-minute source with N. Parse/validate, filter and normalize consistently with NiFi; trusted ingress supplies source_mode. | Shared positive/negative vectors and real shape evidence without raw IDs/text |
| M03/M04 | Use approved venv and pinned dependencies. Implement verified TLS WebSocket, timeouts, bounded retry/backoff with jitter, reconnect and cursor only if supported by observed source protocol. | Source adapter and disconnect/reconnect tests; no unsupported zero-loss claim |
| M05/M07 | Prove the early minimum B path through shared Kafka/Spark/output, synthetic first and genuine after approvals. Publish one UTF-8 JSON object per Kafka message via K's approved config; bounded retry/poll/flush, acks/delivery callbacks and idempotence only if supported/tested. Distinguish enqueue from ack and classify received/kept/rejected vs delivered/terminal failures. | Producer and isolated-topic evidence, handled timeout/BufferError paths |
| M07/M09 | Implement genuine minimized replay reader and safe capture recipe under approved D08; manual CLI records flexible human tags, UUID and time, atomically writes a shared ready file, and reports invalid input without interrupting live ingestion. Only the active reader publishes. | I02/I03 and executable CLI modes with explicit source classification |
| M11/M12 | Run B while NiFi stopped, keep same live broker/Spark when handing over, compare with A on isolated fixture lanes, demonstrate offline replay and timed manual B during live. Record gaps/duplicates. | B end-to-end, A/B parity, replay/manual and recovery evidence |

## Tests and acceptance

P participates in T01/T02/T08/T09/T10/T11/T12/T13/T15/T16/T17/T19/T21/T22/T23/T25 and S01/S02/S04 per TEST_PLAN.md. Verify identical normalized semantics across A/B, boundary outcomes separately (harmless source additions, missing/renamed required source fields, raw duplicate keys, wrong types, no usable tags and invalid C01 fields/times under approved D05), safe atomic file visibility and same-UUID suppression within retained cache scope, delivery callback counts and bounded retry. Manual input tested alongside live in both modes; measure agreed latency, distinguish preliminary vs final Spark output. Replay genuine data only, original event time preserved per approved contract. All runtime cases NOT RUN until evidenced.

## Deliverables and DoD

- Python source, approved dependency pins and unit/integration tests; file interface reviewed with N/L; documented live/replay/manual commands and sanitized output.
- Mode B works without NiFi; the shared CLI interoperates with both readers and the controlled same-UUID retry does not publish twice while cache state is retained; N/P parity passes; callback/error paths and reconnect/replay limitations evidenced; PR accepted by L.
- No generator labelled live, no raw identifying captures/logs, no secrets in files, no unbounded buffering/retry, no simultaneous A/B live.

Handoff: N gets manual/replay file grammar and shared vectors; K provides broker/config; S receives normalized data on approved topics; L receives evidence, observed limitations and actual commands.

Viva: WebSocket vs Kafka, producer queue vs delivery callback, bounded retries, reconnect vs replay, why real/manual/synthetic data differ and atomic ready-file input.

Use the [shared DoD](README.md#shared-definition-of-done) and [C06 manual oracle](../../integration/C02_C06_CONTRACTS.md#manual-observation-oracle-t12t13). Review N's ready-file intake and K/S delivery-to-output interfaces.
