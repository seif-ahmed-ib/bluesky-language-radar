# Mohamed - Mode A test results (synthetic data only)

Tested commit: `9cba1f34d7f93d0cc166cf2e2bb9262161fab9bc` | Dates (UTC): 2026-12-15 to 2026-12-16
Environment (T24 — second machine): WSL2 Ubuntu 24.04 (`Linux 6.18.58.1`), NiFi `1.28.1` (`openjdk 11.0.33.1`), Kafka `2.13-4.2.2` & Spark `4.2.1-bin-hadoop3` (`openjdk 21.0.13.1`), Python `3.12.3` (all tool archives SHA-512 verified).

## Completed (Synthetic)

- **Baseline NiFi -> Kafka -> Spark (T03/T10/T15):** PASS on second machine (`received=6`, `admitted=3`, `duplicate=1`, `filtered=2`, `acknowledged=3`; offsets `[0,3)`; `ar=2/3`, `en=2/3`). Cross-mode parity with Mode B pending Seif.
- **T06 Backpressure:** PASS (queue 2 + 1 upstream; after restart `acknowledged=6`, offsets `[0,6)`).
- **T05 Restart NiFi and Spark:** PASS (offsets `6 -> 9` from same checkpoint; `ar=6/9`, `en=6/9`; dedup cache cleared on restart).
- **S02 Broker outage / T22 (PARTIAL):** PASS for S02; 3 failed messages (`284 bytes`, `publish_failed=3`) retained safely in Hold queue without purging, awaiting Seif's reconciliation decision.
- **T02 / T11 / T16 / T17 Invalid and filtered input:** PASS (`mock_server_t11.py`, 11 events on `bluesky-languages-test-mohamed01`). Counters: `received 26->37 (+11)`, `invalid 0->7 (+7)`, `filtered 10->13 (+3)`, `admitted 13->14 (+1)`, `acknowledged 10->11 (+1)`, `duplicate=3`, `publish_failed=3`. Kafka offsets `[19,20)`: 1 record `["en"]` (`event_time_us=1796774401000000`, `source_mode=live`), `extra_field` not forwarded. Note: raw invalid UTF-8 bytes not yet tested; `create`-only approval pending Seif.
- **T12 Manual input during continuous Mode A:** PASS (synthetic). Topic `bluesky-languages-test-t12`, cache profile `t12`, inbox `runtime/inbox/t12/ready`, continuous mock (`["fr"]` every 5s) + WP04 `manual_input.py --run-id t12` + 2 direct inbox edge cases:
  - Case 1 (`"AR_EG, en-US, ja, de"`): CLI normalized to `["ar","en","ja"]` (1 capped) -> Kafka Offset `142` (`event_time_us=1797447391762448`, `source_mode=manual`).
  - Case 2 (`"es, 123bad, und, ko"`): 2 invalid ignored -> Kafka Offset `140` (`["es","ko"]`, `event_time_us=1797447391799334`).
  - Case 3 (`"123bad, und"`): rejected locally by CLI (`exit_code=1`), no file written.
  - Case 4 (two identical `"pt"` runs, distinct UUIDv4s): both admitted -> Kafka Offsets `139` and `141`.
  - Case 5 (malformed JSON dropped in `ready/`): claimed and rejected (`invalid 7->8`), not published.
  - Case 6 (same UUIDv4 submitted twice for `["it"]`): published once at Kafka Offset `483`; second blocked (`duplicate 3->4`).
  - `ready/` and `pending/` drained empty after ACK. Balanced NiFi counters: `received 545 = invalid 8 + filtered 13 + duplicate 4 + admitted 520` (`acknowledged 517 + publish_failed 3`).
- **Synthetic Replay (I03 + SHA-256 manifest + Spark):** PASS (synthetic). 5-line minimized I03 JSONL (`session-synth-01.jsonl`, SHA-256 `ca4fecb3df9f90b80408e35c66cd925ad96f3011205a0bc2a7d4a6526448b970`) on `bluesky-languages-test-a-replay`, cache profile `replay01`:
  - 1st stage: 3 valid records at offsets `[0,3)` (`source_mode=recorded`, `EN_US->en`, original timestamps `1796774400000000`, `1796774405000000`, `1796774410000000`), 2 lines filtered (empty `langs` and `delete`).
  - 2nd stage after 4 min (> `Cache TTL 120s`): re-admitted at offsets `[3,6)`, empirically confirming TTL expiry.
  - Spark `--available-now` (`--profile test --run-id a-replay --reference-us 1796775000000000`): processed `[0,6)` (`invalid=0`, `valid=6`), window `2026-12-09 00:00:00..00:01:00 UTC` -> `ar 4/6 (66.67%)`, `en 4/6 (66.67%)`, `fr 2/6 (33.33%)`.
  - Synthetic replay is not an academic substitute for genuine T04/T19 fallback.
- **T23 Wire privacy and secrets scan:** PASS (synthetic). Audited 1,160 Kafka records across all 3 test topics (`bluesky-languages-test-mohamed01`: 20, `bluesky-languages-test-t12`: 1134, `bluesky-languages-test-a-replay`: 6) -> `0` violations (all `null` key and exact 4 C01 keys only). Private HMAC/mTLS directory is owner-only (`0700`) outside Git; NiFi (`127.0.0.1:8443`) and Kafka (`127.0.0.1:9092`) are loopback-bound.
- **T24 Exact versions and second-machine setup:** PASS.

## Blocked / Not Run Yet

- **T01 / T07 (Genuine live Mode A)** and **T04 / T19 (Genuine fallback capture & offline replay):** BLOCKED pending D04/D08 & Seif authorization (`Genuine WebSocket`, `Allow genuine capture`, and `Allow genuine replay` remain disabled).
- **T09 / T21 (Handover Mode A -> Mode B), T10 parity, T25, S01, S04:** NOT RUN, pending coordination with Seif.

## Notes

- Screenshots are kept in a separate Evidence folder outside this Git repository.
- Local mock servers and test-certificate scripts are kept outside this repository.
- `nftables` guard on port 14559 was applied on my WSL before enabling the cache.
