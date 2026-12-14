# WP04 Python Producer and shared manual input

Mode B replaces NiFi with Python and keeps the same Kafka/Spark interface. The [C01/C02/C04/C06 contracts](../docs/integration/INTEGRATION_CONTRACT.md), [file grammars](../docs/integration/FILE_INTERFACE.md) and [central project settings](../config/project.example.json) govern both modes.

The WSL2 runtime uses the existing Python 3.12 virtual environment and the pins in [requirements.txt](../requirements.txt). Run the commands below from the repository root in Windows CMD. Start the approved local Kafka broker first and explicitly create the selected C02 topic with one partition and replication factor 1. The Python app checks the topic and disables automatic creation in its client. It is independent of the pending Kafka and integration-checker branches.

## Shared manual command

Start exactly one live reader. In Mode A configure NiFi to consume `runtime/inbox/ready` according to I02. In Mode B the Python process consumes the same folder. Use the same manual command in both modes:

```cmd
wsl.exe -d Ubuntu-24.04 -u seif --exec /home/seif/blr-runtime/venv/bin/python producer/src/manual_input.py "EN_us, ar, en-GB"
```

Omit the quoted argument for a prompt. The utility accepts space- or comma-separated language tags, explains rejected or capped tags and leaves blank or unusable submissions out of the inbox. It generates one private UUIDv4 and UTC timestamp and writes the three I02 fields to a private file under `tmp`. It atomically publishes the closed file into `ready`. On Linux filesystems this uses a no-overwrite rename. A WSL Windows mount that rejects that rename uses a same-filesystem hard link to expose the file atomically, then removes the temporary name. It prints normalized tags and the submission time for observing the result in Spark. The same CLI works against a disposable inbox with `--run-id <id>`.

Python claims each ready file into the same inbox's private `pending` directory. It removes acknowledged or terminally rejected files and preserves unresolved claims. A nonempty pending directory at restart pauses that reader. Reconcile the previous offset and acknowledgement cut before taking recovery action. Only deliberately resubmit a claimed file when authorized, preserving its UUID and timestamp. A crash between broker acknowledgment and cleanup can leave a claim with uncertain delivery. NiFi owns its equivalent handoff and needs independent verification. Stop the former reader before handing the live inbox to the other mode.

## Mode B synthetic WebSocket session

Use a literal loopback WebSocket endpoint and a fresh topic under `bluesky-languages-test-<run_id>`. The mock adapter applies the live-lane C01 mapping for parity testing. The CLI profile, isolated topic and provenance are synthetic. Keep this traffic out of the live topic.

```cmd
wsl.exe -d Ubuntu-24.04 -u seif --exec /home/seif/blr-runtime/venv/bin/python producer/src/producer.py mock --endpoint ws://127.0.0.1:8765 --topic bluesky-languages-test-example --run-id example
wsl.exe -d Ubuntu-24.04 -u seif --exec /home/seif/blr-runtime/venv/bin/python producer/src/manual_input.py "ar pt-BR" --run-id example
```

For a reproducible local WebSocket server, broker integration and concurrent manual submission, run the integration test below. Stop a running foreground Python session with Ctrl+C. It stops intake, drains callbacks and prints one sanitized JSON counter summary. A nonzero exit indicates an operational error or unresolved publication. Received attempts and admitted-delivery counts are separate denominators.

## Genuine Mode B activation

D04 and D08 source/privacy approvals govern genuine intake. The command stays gated until Seif authorizes genuine use. After approval, with Mode A stopped, set the variables for one WSL Bash process and start the reader. The default endpoint is the C03 working candidate. Supply the verified, owner-approved URL if it differs. Keep the raw 32-byte HMAC key outside the checkout in a regular file readable only by its owner.

```bash
export BLR_GENUINE_SOURCE_APPROVED=1
export BLR_HMAC_KEY_FILE=/home/seif/private/blr-hmac.key
export BLR_JETSTREAM_ENDPOINT='wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post'
/home/seif/blr-runtime/venv/bin/python producer/src/producer.py live
```

The source adapter requires TLS with system trust for genuine intake. It applies connection/read timeouts, bounded reconnect with backoff and jitter, and sanitized source-gap counters. Cursor resumption remains gated pending D04 provider evidence. Restarting the process loses the in-memory deduplication cache. Only the selected active mode publishes to `bluesky-languages`.

## I03 capture and replay

The capture command accepts only a synthetic loopback source. It writes a private minimized JSONL and a separate `.manifest.json` under the ignored `data/fallback` tree. The sidecar records session, provenance, endpoint, start/end UTC microseconds, count, observed rate, minimization, SHA-256 and access/retention. Keep these local. Genuine capture still requires the D08 privacy policy, operational procedure and verified source behavior. A staged mock capture cannot satisfy academic fallback evidence.

```cmd
wsl.exe -d Ubuntu-24.04 -u seif --exec /home/seif/blr-runtime/venv/bin/python producer/src/producer.py capture --endpoint ws://127.0.0.1:8765 --output data/fallback/example/session.jsonl --frames 2 --seconds 10
wsl.exe -d Ubuntu-24.04 -u seif --exec /home/seif/blr-runtime/venv/bin/python producer/src/producer.py replay --input data/fallback/example/session.jsonl --topic bluesky-languages-test-example-replay --rate 10
```

Replay verifies capture bytes and physical line count against the sidecar before publishing. It uses the capture-end clock and preserves original event microseconds. Invalid lines count as rejects. The digest plus 1-based physical line number identifies a replay record only within the retained cache scope. Identical lines at different positions are distinct. Genuine replay is gated by explicit D08 approval of the artifact and `BLR_GENUINE_REPLAY_APPROVED=1` in WSL. In that case omit `--topic` to use `bluesky-languages-replay`. Replay uses no WebSocket connection. Give Spark a separate replay checkpoint and the same fixed clock when running the full application.

## Delivery and repeatable checks

The producer uses null keys, Kafka acknowledgements from the delivery callback, and broker idempotence with bounded native retries. A full local producer queue triggers at most three enqueue attempts for the already-admitted normalized record. Callback errors are treated as ambiguous persistence and counted without a blind resend. Pending records stay protected from eviction until a terminal callback or shutdown. A 100-entry, 120-second recent-result cache and the 32-entry pending bound are controlled trial values pending D09 sizing. They are local to one process/profile and separate the live, manual and recorded lanes. Application confirmation comes from the delivery callback. Exactly-once and loss-free recovery require stronger guarantees than this component provides.

```cmd
wsl.exe -d Ubuntu-24.04 -u seif --exec /home/seif/blr-runtime/venv/bin/python -m unittest discover -s tests/producer -p test_wp04.py -v
wsl.exe -d Ubuntu-24.04 -u seif --exec /home/seif/blr-runtime/venv/bin/python tests/producer/integration_wp04.py --run-id your-fresh-test-id
```

The integration script creates and measures two fresh disposable Kafka topics and writes private synthetic fixtures in the ignored runtime trees. It starts its own mock WebSocket endpoint. It expects the existing local broker to be ready. Stop that broker gracefully before running the separate `--outage` check with the same run ID. The existing shared test IDs still require NiFi, the final Spark application or genuine source/replay evidence where specified.

[websockets asyncio client](https://websockets.readthedocs.io/en/15.0.1/reference/asyncio/client.html) · [librdkafka delivery configuration](https://github.com/confluentinc/librdkafka/blob/v2.12.1/CONFIGURATION.md)
