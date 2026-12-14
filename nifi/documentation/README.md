# WP02 Mode A backup

This is Seif's contingency implementation. The original Mode A branch stays with Mohamed. The backup uses NiFi 1.28.1 on the existing Java 11 runtime and the [shared contracts](../../docs/integration/C02_C06_CONTRACTS.md). The [course requirement mapping](../../docs/requirements/TRACEABILITY_MATRIX.md) controls the academic demonstrations.

```mermaid
flowchart LR
    W[ConnectWebSocket and Jetty client] --> U[UpdateAttribute: live lane]
    M[GetFile: manual ready] --> A[UpdateAttribute: manual lane]
    R[GetFile: replay copy] --> S[Verify manifest and split]
    S --> C[ControlRate]
    U --> N[Validate and normalize C01]
    A --> N
    C --> N
    N --> T[Count and RouteOnAttribute]
    T -->|valid| D[Bounded private duplicate gate]
    T -->|invalid or filtered| X[Count and release terminal claim]
    D -->|duplicate| X
    D -->|admitted| J[EvaluateJsonPath: safe normalized fields]
    J --> K[UpdateAttribute: topic and metadata cleanup]
    K --> P[PublishKafka 2.6]
    P -->|broker acknowledged| X
    P -->|publish failure| B[RetryFlowFile]
    B -->|retry same admitted file| P
    B -->|exhausted| H[Hold for reconciliation]
    D -->|cache uncertain| H
```

## Import and configure

From repository root in Windows CMD, enter WSL with `wsl.exe -d Ubuntu-24.04 -u seif`. Start the installed secure NiFi instance from a dedicated Bash terminal when needed:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
"$HOME/blr-runtime/tools/nifi-1.28.1/bin/nifi.sh" run
```

Sign in to the existing [local NiFi UI](https://localhost:8443/nifi/) with Seif's configured credentials. Drag a Process Group to an open area of the root canvas, choose the upload option, and select `nifi/flows/mode-a-backup.json`. Keep the imported group stopped while configuring it. `build_flow.py` can also create a stopped group using the local API. On HTTPS the script uses the existing trust and a short-lived `NIFI_ACCESS_TOKEN` only when supplied in the environment. It never requests or prints a password.

| Parameter | Configuration |
|---|---|
| Kafka brokers, Normal topic, Replay topic | `localhost:9092`; explicitly create separate single-partition RF1 topics for synthetic tests. For approved deployment use the C02 live and replay topics. |
| Synthetic socket | A local mock at `ws://127.0.0.1:<port>`. Enable the synthetic Jetty service. |
| Genuine socket | The C03 collection-filtered WSS candidate. Keep the genuine processor disabled and its service stopped until D04/D08 clearance. Verify certificate checks and configure a trusted restricted SSL context before the approved pilot. |
| Script directory | Absolute path to this checkout's `nifi/flows`, readable by the NiFi runtime user. |
| Jackson directory | Installed NiFi 1.28.1 `work/nar/extensions/nifi-kafka-2-6-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies`. The script uses NiFi's existing Jackson JARs. |
| HMAC file | Regular owner-only file with exactly 32 bytes on the Linux filesystem, outside Git. Use a synthetic key for tests. |
| Manual ready | Active I02 inbox `ready` directory. The sibling `pending` folder is local and private. Use the actual WP04 CLI and ensure no other reader watches that inbox. |
| Replay inbox and manifest | Stage a closed copy of a private I03 JSONL capture in the replay inbox and point at its existing `.manifest.json`. Keep the verified source artifact outside the watched directory. |
| Fixed live fixture clock and Allow genuine replay | Use the documented fixture reference in microseconds for a synthetic socket. Leave the clock unset for a real session. Keep genuine replay disabled until D08 approves the artifact and handling. |
| Cache profile, entries and TTL | Separate profile namespace per test or live lane. Trial defaults are 100 recent identities and 120 seconds. D09 owns production limits. |

Start the broker before the publisher. Start the counters, routing, scripts, publisher and desired approved adapter. Leave the hold port stopped. Kafka failure retries re-enter the publisher directly and keep the normalized FlowFile. Exhausted and uncertain work remain on visible hold connections. Stop inputs first, observe the queue and acknowledgement cut, then stop processors and services. Existing state is operator-managed. Do not drop queues or format Kafka as recovery.

## Processing and evidence

`ingress.groovy` enforces lexical JSON and UTF-8, C06 routing precedence, timestamps, normalized language caps, the approved private HMAC, manual claims, and immutable I03 line coordinates. Standard JSONPath reads safe fields after strict validation; NiFi's stock JSONPath cannot enforce duplicate keys or lexical integers. `deduplicate.groovy` is a bounded JVM-local cache. NiFi's bundled network cache server offers a port but no bind-address setting. The backup therefore uses no cache listener. A detection result records admission, while only Kafka's success relationship records acknowledgement. Scripts run with the bundled Groovy engine and the existing NiFi/JDK libraries.

Manual GetFile keeps the ready file until the script claims it using a same-filesystem link and removal of the ready name. Terminal validation or duplicate outcomes and successful Kafka acknowledgements release the claim. Ambiguous/manual I/O outcomes retain local pending work. For replay, GetFile removes only the staged copy. The script verifies SHA-256 and physical line count against the sidecar, numbers each line first, then ControlRate paces them. One staged capture is capped at 1,000 lines and 16 MiB. Original event time is preserved. Distinct physical lines can carry identical values.

The broker value has only `schema_version`, `event_time_us`, `languages` and `source_mode`. No key or headers are assigned. Counters separate received, invalid, filtered, duplicate, admitted, acknowledged, pending and exhausted work. NiFi's repositories can retain raw pre-normalization content and private attributes. Genuine deployment requires a separate D08 provenance/access review. Cache insertion, NiFi commit, Kafka acknowledgement and manual claim cleanup are separate operations. The cache is cleared on an instance restart, and a Kafka retry can have an ambiguous outcome.

The opt-in `verify_mode_a.py` driver targets a separate loopback-only disposable NiFi instance, a ready local Kafka broker and the verified detached WP04 checkout. It creates fresh synthetic topics and a uniquely named backup group. It never relies on the original secure canvas. The installed original process group and credentials are unchanged.

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
/home/seif/blr-runtime/venv/bin/python nifi/documentation/verify_mode_a.py \
  --api http://127.0.0.1:18082/nifi-api \
  --nifi-runtime "$HOME/blr-runtime/wp02-nifi-backup-runtime" \
  --python-tree /mnt/c/Users/Seif/.codex/worktrees/blr-wp05-python/bluesky-language-radar
```

After a complete Mode A test, stop its broker gracefully and use the printed run ID for the separate outage/restart test. This command restarts only the designated disposable NiFi instance and the existing test broker. It requires the installed runtime to be ready for the first outage and the two reviewed detached checkouts.

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
/home/seif/blr-runtime/venv/bin/python nifi/documentation/verify_recovery.py \
  --run wp02-PASTE_TEST_ID \
  --nifi-runtime "$HOME/blr-runtime/wp02-nifi-backup-runtime" \
  --python-tree /mnt/c/Users/Seif/.codex/worktrees/blr-wp05-python/bluesky-language-radar \
  --kafka-tree /mnt/c/Users/Seif/.codex/worktrees/blr-wp05-kafka/bluesky-language-radar
```

The outage test leaves one deliberately exhausted FlowFile and one unresolved manual claim in the synthetic group. That evidence stays private and available for reconciliation.

[NiFi 1.28 REST API](https://nifi.apache.org/docs/nifi-docs/rest-api/index.html) · [ConnectWebSocket](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-websocket-processors-nar/1.28.0/org.apache.nifi.processors.websocket.ConnectWebSocket/index.html) · [PublishKafka_2_6](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-kafka-2-6-nar/1.28.0/org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6/index.html)
