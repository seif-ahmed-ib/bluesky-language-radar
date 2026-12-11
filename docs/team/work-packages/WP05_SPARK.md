# WP05 — Spark Structured Streaming (S)

Owner: member 4, identity pending. Branch: `feat/spark-streaming`. Status: proposed work package. Own `spark/src/`, `tests/spark/`. L owns schema/contract/fixtures; K owns launchers/runtime config. One processing implementation for both modes.

## Goal

Read approved Kafka JSON and produce correct windowed counts of posts per language and percentages on a readable console, with intentional event-time and checkpoint recovery behavior. The academic output is language-tag analytics, not language detection from post text.

## Start before broker approval

1. Study PySpark DataFrames/SQL, explicit schemas, event time vs processing time, windows, watermarks, output modes, offsets and checkpoints. Prepare a reversible batch fixture harness with synthetic data, not a live source generator.
2. Review D05/D06/D07 with L/N/P/K. Prepare independent expected results for single/multiple tags, repeated language tags, boundary timestamps and negatives. Do not pick a denominator unilaterally: posts-with-tag share can sum above 100% for multi-language posts; tag-occurrence share has different semantics. Confirm labels and meaning before implementation freeze.
3. Use the versioned corrected draft schema; don't copy the older handbook regex. Plan raw lexical/duplicate-key/type validation before projection and event-time conversion. `from_json` alone does not enforce every rule. Distinguish invalid record rejection from watermark-based late-event handling.

## Implementation sequence

| Gate | Task | Deliverable |
|---|---|---|
| M02 | Review approved C01/C05 vectors, time bounds, language normalization/denominator, window/watermark/trigger, console sink/stages, mixed manual output and latency definition. | Reviewed expected-count/share vectors and approved choices |
| M03/M05 | Work with K on the matched Spark/Scala Kafka connector and local[*] runtime. At M05 prove minimum Kafka→shared Spark→visible output and actual offline read. Support both early A/B runs at M06/M07. | Exact launch evidence, versions and connector proof |
| M08 | `readStream.format("kafka")`, approved bootstrap/subscription/profile, explicit parse and strict raw checks; UTC event time conversion, approved windows/counts/shares. The 60s window, 120s watermark, 5s trigger and sentinel __ALL__ are only candidates until D05–D07 approval. | Shared Spark script and independent fixture comparisons |
| M08/M09 | Apply approved output strategy; use one bounded Complete demo profile and separately run Append for watermark evidence, with distinct checkpoints and labelled outputs. No downstream dedup in the MVP. Prove the manual record's batch/output change in the [C06 oracle](../../integration/C02_C06_CONTRACTS.md#manual-observation-oracle-t12t13) and own output-path preflight with K. | Readable console, mixed input proof and latency measurements |
| M10–M12 | Verify same code on A and B, genuine replay, finalization/late events and compatible same-profile restart with additional events. Test replay-tail watermark limitation without inventing fake live data. | Counts/shares, actual offsets/state recovery, parity and known limitations |

## Tests and acceptance

S participates in T04/T05/T07/T08/T10/T11/T12/T13/T14/T15/T17/T18/T19/T20/T22/T23/T25 and S03/S04 per TEST_PLAN.md. T14/T15 compare independent expected counts and shares (including distinct language logic). T18 tests watermark/late arrival with advancing event time. T05/T20 use same compatible checkpoint, send extra events and document reprints/duplicates; no casual reset. T04 uses genuine saved response through NiFi and the Kafka pipeline, not a synthetic substitute. T10 parity compares approved semantics on isolated lanes. All runtime tests NOT RUN until demonstrated.

## Deliverables and DoD

- Spark streaming script, explicit schema/validation code and fixture tests; documented exact spark-submit command including approved `--packages`, profile and checkpoint selection; actual console screenshots/recording.
- Counts/percentages match independent expected results and both modes. Approved window/late behavior and compatible restart evidenced; checkpoint files kept local with submission handling agreed separately. Preliminary state growth/replay tail and console duplicates explained, not hidden. PR accepted by L.
- Do not claim exactly-once for console output, state eviction in Complete mode, final results without watermark closure, or percentages from incomplete update-only rows. Do not change checkpoint state schema/shuffle incompatibly or delete checkpoints to make tests pass.

Handoff: N/P supply approved normalized fixture events, K supplies actual broker/profile/connector, L supplies accepted denominator/vectors and receives test evidence. All paths share one Spark codebase.

Viva: driver/executors, lazy evaluation, schema, event time vs processing time, watermark, window counts and shares, output modes, offsets/state/checkpoint recovery.

Use the [shared DoD](README.md#shared-definition-of-done). Verify adjacent topic/profile contracts and rerun affected A/B output checks after feature groups.
