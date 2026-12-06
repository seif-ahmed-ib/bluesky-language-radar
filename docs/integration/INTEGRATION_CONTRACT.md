# C01–C06 — DRAFT; not an approved contract
Source: Handbook v1.2 pp.10–14. L owns, N/P/S/K review. Freeze at M02 with remaining source/runtime gates. No implementation should rely on unresolved semantics.

C01 candidate: exactly four required fields, schema_version integer 1, event_time_us positive UTC epoch microseconds, languages array of 1–3 distinct lower-case ASCII primary tags (2–3 letters, excluding und/zxx), source_mode live/recorded/manual assigned by trusted adapter. No event ID or identifiers. One UTF-8 JSON object per Kafka message. Reject missing/null/unknown/duplicate keys and wrong token types proposed; exact time bounds, rounding, mixed tags/cap and reject taxonomy D05. JSON Schema alone cannot enforce all token-level or time rules. Example synthetic, not genuine data:
```json
{"schema_version":1,"event_time_us":1796374800000000,"languages":["ar","en"],"source_mode":"manual"}
```
C02 candidate: localhost:9092, one local KRaft broker, null key, 1 partition/1 replica, acks=all, bounded retries and delivery evidence. Live bluesky-languages (latest), replay bluesky-languages-replay (earliest), test bluesky-languages-test (earliest), isolated parity lanes bluesky-languages-test-a / -b (earliest). Separate profile/checkpoint stages; same-profile resume uses checkpoint not startingOffsets. failOnDataLoss=true. Persistent storage, no reformat on restart. D07/D09 pending.

C03 NiFi: live ConnectWebSocket/JettyWebSocketClient, file adapters, EvaluateJsonPath, RouteOnAttribute, UpdateAttribute, valid JSON array normalization, PublishKafka_2_6. Explicit success/failure/unmatched relationships; separate classify vs deliver counters; bounded backpressure and observed loss risk. No raw archival/identifying logs. D04/D05/D08.

C04 Python: same trusted adapters and C01 semantics; TLS, bounded timeout/retry, poll/flush and delivery callbacks; no zero-loss/exactly-once promise. P owns file interface and replay timing; test equivalent output with N. D04/D05/D08.

C05 Spark: explicit schema and strict raw validation before event-time/watermark; UTC timestamp_micros, proposed 1-minute tumbling [start,end), 2-minute watermark, 5-second trigger. Counts per distinct language; denominator D06, sentinel __ALL__ candidate (exclude from output), dual preliminary Complete/FINAL Append proposal D07 (bounded demo, final closure depends on later event time). Checkpoint per profile and stage, no incompatible reuse. Mixed manual output labelled. Keep console primary. Broadcast join deferred.

C06 handoffs: N/P verify source shape M04; P→N manual/replay file grammar D08; N/P→K normalized C01; K→S approved topics/offset/profile; S→L expected window counts and shares; K/L→all approved version and launchers. L approval before any contract change; affected owners review and update vectors/docs/tests.
