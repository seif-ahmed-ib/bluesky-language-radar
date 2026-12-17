# WP04 Python Producer and shared manual input

Mode B replaces NiFi with Python and keeps the same Kafka/Spark interface. The [C01/C02/C04/C06 contracts](../docs/integration/INTEGRATION_CONTRACT.md), [file grammars](../docs/integration/FILE_INTERFACE.md) and [central project settings](../config/project.example.json) govern both modes.

Use Python 3.12 in Ubuntu WSL2 with the pins in [requirements.txt](../requirements.txt). Run the examples in Bash at the root of your checkout. Set `BLR_PY` to your Linux venv's Python as shown in the [setup runbook](../docs/team/DEMO_RUNBOOK.md#1-prepare-the-wsl-checkout-and-tools). Start Kafka first. For a manual launch, explicitly create each disposable topic with one partition and replication factor 1. The producer checks the topic and disables automatic topic creation.

## Shared manual command

Start exactly one reader for each inbox. In Mode A set NiFi's `Manual ready` parameter to the checkout's absolute ready path. Mode B locates the inbox relative to its checkout. Use matching `--run-id` values on the manual CLI and mock reader for tests. Omit the ID only for the authorized shared live inbox.

```bash
"$BLR_PY" producer/src/manual_input.py "EN_us, ar, en-GB" --run-id example
```

Omit the quoted argument for a prompt. The utility accepts space- or comma-separated language tags, explains rejected or capped tags and leaves blank or unusable submissions out of the inbox. It generates one private UUIDv4 and UTC timestamp and writes the three I02 fields to a private file under `tmp`. It atomically publishes the closed file into `ready`. On Linux filesystems this uses a no-overwrite rename. A WSL Windows mount that rejects that rename uses a same-filesystem hard link to expose the file atomically, then removes the temporary name. It prints normalized tags and the submission time for observing the result in Spark. The same CLI works against a disposable inbox with `--run-id <id>`.

Python claims each ready file into the same inbox's private `pending` directory. It removes acknowledged or terminally rejected files and preserves unresolved claims. A nonempty pending directory at restart pauses that reader. Reconcile the previous offset and acknowledgement cut before taking recovery action. Only deliberately resubmit a claimed file when authorized, preserving its UUID and timestamp. A crash between broker acknowledgment and cleanup can leave a claim with uncertain delivery. NiFi has an equivalent handoff with a private hold queue and its own [claim reconciliation procedure](../nifi/documentation/README.md#manual-claim-reconciliation). Stop the former reader before handing the live inbox to the other mode.

## Mode B synthetic WebSocket session

Use a literal loopback WebSocket endpoint and a fresh topic under `bluesky-languages-test-<run_id>`. The mock adapter applies the live-lane C01 mapping for parity testing. The CLI profile, isolated topic and provenance are synthetic even though the Kafka lane label is `live`. The following example assumes your loopback fixture server is running and the disposable topic exists. For a bundled fixture server, use the integration check below.

```bash
"$BLR_PY" producer/src/producer.py mock --endpoint ws://127.0.0.1:8765 --topic bluesky-languages-test-example --run-id example
"$BLR_PY" producer/src/manual_input.py "ar pt-BR" --run-id example
```

For a reproducible local WebSocket server, broker integration and concurrent manual submission, run the integration test below. Stop a running foreground Python session with Ctrl+C. It stops intake, drains callbacks and prints one sanitized JSON counter summary. A nonzero exit indicates an operational error or unresolved publication. Received attempts and admitted-delivery counts are separate denominators.

## Genuine Mode B gates

The `live` entrypoint is gated by D04 and D08. Before activation, Seif must approve the pilot, the exact Jetstream endpoint and handling of the owner-only 32-byte live HMAC key outside the checkout. The pilot verifies the certificate chain and hostname using system trust, rejects redirects, stops on source closure, provider errors or throttle signals, and bounds intake to 600 seconds before the existing delivery drain. The mock profile retains its bounded reconnect behavior. Restarting the Python process clears its in-memory deduplication cache.

`BLR_PILOT_TLS` reports the negotiated TLS protocol. `BLR_PILOT` reports aggregate receive, ACK, pending and cache counters every five seconds. A capacity eviction stops the pilot. Reconcile the terminal summary and broker offsets before classifying a deadline or operator stop as a successful drain. Keep evidence private and aggregate-only.

Seif approved 8,000 recent-result entries with a 120-second TTL for the bounded genuine Mode B pilot. This D09 approval covers cache configuration only. Pilot execution still requires separate approval, and full D09 acceptance remains open. The existing Windows CMD and WSL2 launch workflow uses the same commands and arguments.

## I03 capture and replay

The `capture` command accepts a synthetic loopback source. It writes a private minimized JSONL and a separate `.manifest.json` under the ignored `data/fallback` tree. The sidecar records session, provenance, endpoint, start/end UTC microseconds, count, observed rate, minimization, SHA-256 and access/retention. Keep these local. A staged mock capture cannot satisfy academic fallback evidence.

`capture-live` requires its own D08 approval and `BLR_GENUINE_CAPTURE_APPROVED=1`. Use a fresh, owner-only output directory on the Linux filesystem. The command enforces the approved endpoint and verified TLS, refuses redirects, opens one connection and accepts at most 1,000 eligible records in 30 seconds, including handshake time. It keeps eligible post-create routing fields, source time and normalized languages only, without a publisher or HMAC key. Provider errors, source closure, an operator stop, or no eligible records prevent sealing. The JSONL and sidecar are created exclusively with mode `0600`, with the manifest written last. Review retention within 24 hours under D08. Only an intact pair with approved provenance, count and SHA-256 qualifies for separate replay approval.

With a running loopback fixture server, choose a fresh run ID. Create the replay topic first with one partition and replication factor 1.

```bash
RUN_ID="replay-$(date -u +%Y%m%d%H%M%S)"
CAPTURE="data/fallback/$RUN_ID/session.jsonl"
TOPIC="bluesky-languages-test-$RUN_ID"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 \
  --create --topic "$TOPIC" --partitions 1 --replication-factor 1
"$BLR_PY" producer/src/producer.py capture --endpoint ws://127.0.0.1:8765 \
  --output "$CAPTURE" --frames 2 --seconds 10
"$BLR_PY" producer/src/producer.py replay --input "$CAPTURE" --topic "$TOPIC" --rate 10
```

Replay verifies capture bytes and physical line count against the sidecar before publishing. It uses the capture-end clock and preserves original event microseconds. Invalid lines count as rejects. The digest plus 1-based physical line number identifies a replay record only within the retained cache scope. Identical lines at different positions are distinct. Genuine replay is gated by explicit D08 approval of the artifact and `BLR_GENUINE_REPLAY_APPROVED=1` in WSL. In that case omit `--topic` to use `bluesky-languages-replay`. Replay uses no WebSocket connection. For the synthetic topic above, run [Spark](../spark/README.md) with `--profile test --run-id "$RUN_ID" --reference-us <capture_end_us> --available-now`, using the fixed reference printed by replay. Use `--profile replay` and a separate replay checkpoint only for the approved genuine replay topic.

## Delivery and repeatable checks

The producer uses null keys, Kafka acknowledgements from the delivery callback, and broker idempotence with bounded native retries. A full local producer queue triggers at most three enqueue attempts for the already-admitted normalized record. Callback errors are treated as ambiguous persistence and counted without a blind resend. The recent-result cache keeps 100 entries for `mock` and for either replay provenance, with the same 120-second TTL and oldest-result-first eviction as `live`. The separate 32-entry pending bound protects records until a terminal callback or shutdown. These caches are local to one process/profile and separate the live, manual and recorded lanes. Application confirmation comes from the delivery callback. Exactly-once and loss-free recovery require stronger guarantees than this component provides.

```bash
"$BLR_PY" -m unittest discover -s tests/producer -p test_wp04.py -v
WP04_RUN="wp04-$(date -u +%Y%m%d%H%M%S)"
"$BLR_PY" tests/producer/integration_wp04.py --run-id "$WP04_RUN"
```

The integration script creates and measures two fresh disposable Kafka topics and writes private synthetic fixtures in the ignored runtime trees. It starts its own mock WebSocket endpoint. It expects the existing local broker to be ready. Stop that broker gracefully before running the separate `--outage` check with the same run ID. Expect isolated Mode B publication and manual attribution at partition 0 `[0,4)`, plus synthetic replay at `[0,2)`. To read that Mode B topic through Spark, follow the [Spark launch](../spark/README.md#profiles-and-launch) with `RUN_ID="b-$WP04_RUN"` and a fixed UTC reference at or just after the manual submission (for example, `REFERENCE_US=$("$BLR_PY" -c 'import time; print(time.time_ns() // 1000)')` after the verifier finishes). Expect Spark's processed end offset 4. The [Spark integration check](../spark/README.md#component-and-integration-checks) exercises replay through the real Spark application. Keep genuine acceptance evidence separate.

[websockets asyncio client](https://websockets.readthedocs.io/en/15.0.1/reference/asyncio/client.html) · [librdkafka delivery configuration](https://github.com/confluentinc/librdkafka/blob/v2.12.1/CONFIGURATION.md)
