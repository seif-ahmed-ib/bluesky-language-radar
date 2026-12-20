# WP02 Mode A operation

This is the merged Mode A flow, shipped as `nifi/flows/mode-a-backup.json`. It uses NiFi 1.28.1 on the existing Java 11 runtime and the [shared contracts](../../docs/integration/C02_C06_CONTRACTS.md). The [course requirement mapping](../../docs/requirements/TRACEABILITY_MATRIX.md) controls the academic demonstrations.

```mermaid
flowchart LR
    W[ConnectWebSocket and Jetty client] --> U[Set live lane]
    M[GetFile manual ready] --> A[Set manual lane]
    R[GetFile replay copy] --> S[Verify manifest and split]
    S --> C[ControlRate]
    U --> N[Strict parse and typed fields]
    A --> N
    C --> N
    N --> J[EvaluateJsonPath extracts routing fields and tags]
    J --> T[RouteOnAttribute checks eligibility and tags]
    T -->|publish| L[UpdateAttribute normalizes primary codes]
    L --> F[Distinct tags, cap and private HMAC]
    F --> D[DetectDuplicate with mutual TLS cache]
    T -->|capture| Q[Minimize, merge and seal I03]
    Q --> I[PutFile writes data, then manifest]
    T -->|invalid or filtered| X[Count and release terminal claim]
    T -->|unmatched routing| H[Hold for reconciliation]
    D -->|duplicate| X
    D -->|non-duplicate| K[Select topic and strip routing attributes]
    K --> P[PublishKafka 2.6]
    P -->|broker acknowledged| X
    P -->|publish failure| B[RetryFlowFile]
    B -->|retry same admitted file| P
    B -->|exhausted| H
    D -->|cache uncertain| H
```

## Import and configure

Work in Ubuntu WSL Bash from the repository root. Check the [cache preflight](#cache-network-guard-and-mutual-tls) before starting the group. For a manual synthetic check, use your own secure NiFi installation in a dedicated terminal. Set `NIFI_HOME` and Java 11 to your actual installation paths.

```bash
export NIFI_HOME="$HOME/blr-runtime/tools/nifi-1.28.1"
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
"$NIFI_HOME/bin/nifi.sh" run
```

Open the local HTTPS NiFi UI (commonly [https://localhost:8443/nifi/](https://localhost:8443/nifi/)) and sign in with credentials for your own installation. Drag a Process Group onto the root canvas and upload `nifi/flows/mode-a-backup.json`. Keep it stopped while setting the group's own parameter context. Use a fresh test topic, cache namespace and I02 inbox. The [repeatable synthetic check](#repeatable-synthetic-check) supplies a loopback fixture server and API-driven setup if you want automated verification.

| Parameter | Configuration |
|---|---|
| Kafka brokers, Normal topic, Replay topic | Use `localhost:9092` and explicitly create separate single-partition RF1 topics for synthetic tests. Follow C02 topic selection after deployment approval. |
| Synthetic socket | A local mock at `ws://127.0.0.1:<port>`. Enable the synthetic Jetty service. |
| Genuine socket | Leave the genuine WebSocket processor and its Jetty client service disabled. D04/D08 govern the endpoint and trusted TLS configuration for the approved pilot. |
| Allow genuine publication | Defaults to `false`. Eligible genuine-labelled live records require literal `true` here and literal `false` in Capture mode to enter the standard deduplication and Kafka path. Genuine operation requires Seif’s recorded D04/D08 approval and verified WSS certificate and hostname checks. |
| Script directory | Absolute path to this checkout's `nifi/flows`, readable by the NiFi runtime user. |
| Jackson directory | Under the running NiFi 1.28.1 installation, use `work/nar/extensions/nifi-kafka-2-6-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies`. The script uses NiFi's existing Jackson JARs. |
| HMAC file | Regular owner-only file with exactly 32 bytes on the Linux filesystem, outside Git. Use a synthetic key for tests. |
| Manual ready | Absolute I02 directory such as `<checkout>/runtime/inbox/<run-id>/ready` for tests. Create it before starting GetFile and use the same run ID in the manual CLI. The sibling `pending` folder is local and private. Use the actual WP04 CLI and ensure no other reader watches that inbox. |
| Replay inbox and manifest | Stage a closed copy of a private I03 JSONL capture in the replay inbox and point at its existing `.manifest.json`. Keep the verified source artifact outside the watched directory. |
| Fixed live fixture clock and Allow genuine replay | Use the documented fixture reference in microseconds for a synthetic socket. Keep `Allow genuine replay` false until D08 approves the artifact and handling. |
| Cache profile, entries and TTL | Use a separate namespace per synthetic run. Trial defaults are 100 recent identities and 120 seconds. D09 owns production limits. |
| Cache server/client keystore, truststore and store password | Four private PKCS#12 files. Each truststore contains only the other side's certificate. Set each role's password as a sensitive NiFi parameter. Default-export passwords are empty. |
| Capture mode, Capture directory and Allow genuine capture | Use a stopped, separate capture group. Set Capture mode to `true` and use an owner-only `data/fallback` directory on the ignored local path. Start the synthetic source and capture lane only. Keep Allow genuine capture `false` until D04/D08 and Seif approve the source and handling. |

Start the broker before the publisher. Enable the verified cache services, then the synthetic Jetty service when you have a running loopback fixture. Start downstream counters, routing, scripts and the publisher before Mock WebSocket or Manual GetFile. Keep the replay and capture lanes stopped unless testing them. Keep the hold port stopped. Kafka failure retries re-enter the publisher with the already-normalized FlowFile. Exhausted and uncertain work remain on visible hold connections. Stop inputs first, observe the queue and acknowledgement cut, then stop processors and services. Preserve queues and storage for reconciliation.

### Cache network guard and mutual TLS

NiFi 1.28.1 binds the bundled cache server to a wildcard. Before enabling it, verify the approved dedicated Ubuntu WSL guard. The guard must drop TCP 14559 on non-loopback interfaces and for destinations outside IPv4 `127.0.0.1` and IPv6 `::1`, including the guest's own Ethernet address. The approved setup uses the dedicated service below with the generic Ubuntu `nftables.service` inactive. If it is missing, keep Mode A stopped and arrange provisioning with the environment owner. Use these definitions to compare the installed guard.

```nft
destroy table inet blr_nifi_cache_guard
table inet blr_nifi_cache_guard {
    chain input {
        type filter hook input priority -10; policy accept;
        iifname != "lo" tcp dport 14559 counter drop
        ip daddr != 127.0.0.1 tcp dport 14559 counter drop
        ip6 daddr != ::1 tcp dport 14559 counter drop
    }
}
```

The dedicated `/etc/systemd/system/blr-nifi-cache-guard.service` restores the table on Ubuntu startup.

```ini
[Unit]
Description=Bluesky Language Radar NiFi cache port guard
DefaultDependencies=no
After=local-fs.target
Wants=network-pre.target
Before=network-pre.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/nft -f /etc/blr-nifi-cache-guard.nft

[Install]
WantedBy=multi-user.target
```

The rule definition belongs at `/etc/blr-nifi-cache-guard.nft`. Provisioning or changes belong to the approved environment setup.

Check the service and loaded rules before starting the group or re-enabling the cache after a restart. These commands only inspect state. Leave the server disabled if the dedicated service is inactive or disabled, the generic service is active, the table differs, or another server is already listening on TCP 14559.

```bash
systemctl is-enabled blr-nifi-cache-guard.service
systemctl is-active blr-nifi-cache-guard.service
systemctl is-active nftables.service
sudo nft list table inet blr_nifi_cache_guard
ss -ltn 'sport = :14559'
```

Use dedicated server and client certificates with the appropriate server/client authentication usage. The client connects to `127.0.0.1`, which must be an IP SAN on the server certificate. Store keys and passwords outside Git with owner-only access. Once the guard and TLS settings are verified, enable the two restricted TLS contexts, then the cache server, then the cache client. Enable only one cache server on TCP 14559 at a time. Disable the client, server, then TLS contexts on controlled shutdown.

## Processing and evidence

`EvaluateJsonPath` extracts kind, collection, operation and the vetted tag array. The first `RouteOnAttribute` implements eligibility and preserves precedence for recognized out-of-scope events. The second filters empty arrays and selects the publish or capture lane. `UpdateAttribute` lowercases ASCII tags, converts underscores to hyphens and strips subtags. Groovy handles strict UTF-8, duplicate JSON keys, typed and lexical integer validation, safe token vetting, distinct first-seen order and the cap of three. It also handles private HMAC and filesystem operations. Scripts use the bundled Groovy engine, NiFi's Jackson libraries and the JDK.

The G02 publication gate applies to the genuine live lane. An eligible genuine-labelled record without an enabled route follows the existing pending-classification connection to the reconciliation hold. With Capture mode `true`, genuine-labelled records require Allow genuine capture `true` to enter I03 capture. Synthetic live, I02 manual and I03 replay use their existing routes. Capture mode still suppresses publication across all lanes. The exported genuine WebSocket processor and Jetty client remain disabled.

The native terminal Funnel joins the successful outputs of Count filtered, Count invalid, Count duplicate and Count acknowledged. Its single outlet feeds Release terminal manual claim. All five connections use 100 objects, 8 MB and no expiry. The outlet adds one bounded queue where completed dispositions can wait during cleanup. The publish queue, retry loop, capture branch and Hold paths stay separate.

DetectDuplicate uses the private identity prefixed by profile and lane. Its duplicate description is the constant `BLR event`. Non-duplicates take the publication path. Cache failures enter pending classification for reconciliation because a cache error can leave admission uncertain. Kafka retries stay downstream of the detector. The server uses bounded FIFO storage in memory and DetectDuplicate checks age-off when an identity is encountered. Restarting the server clears it. Kafka acknowledgement and cache admission are separate events.

Manual GetFile retains the ready file until the script creates a same-filesystem pending link, verifies it refers to the same file and compares its bytes to the queued FlowFile. Only a matching claim permits removal of the ready name. Terminal validation or duplicate outcomes and successful Kafka acknowledgements release the claim. I/O ambiguity or unequal bytes go to the private hold.

### Manual claim reconciliation

1. Stop that lane's input and publisher. Preserve the ready and pending names, private provenance, queues and Kafka offset interval.
2. If only ready exists and no work was admitted, resume GetFile. If both names exist, compare the inode and bytes and inspect the processor and hold queues. A retained pending claim suppresses the ready name, including after restart.
3. If pending exists with no corresponding FlowFile, reconcile it against I02 intake evidence, the NiFi provenance and the exact Kafka acknowledgement cut. A four-field Kafka value carries no submission ID. Matching tags and time alone cannot establish admission or acknowledgement.
4. Resume an already admitted retry from its queue without reinserting it into deduplication. If the successful acknowledgement is queued for cleanup, resume cleanup only. Leave ambiguous work on hold. An owner may restore the original ready submission only after establishing it was never admitted or published.

### Capture and replay

The capture lane only accepts eligible source records with vetted language candidates. It writes their original event times and the I03 allowlist. `MergeContent` closes a bounded JSONL batch. Groovy computes the physical line count and SHA-256, then the two `PutFile` processors write the data and write its manifest last, with mode 0600 and conflict handling set to fail. Treat the pair as closed once its manifest exists. A data-only artifact means capture was interrupted and requires reconciliation. Use a private directory that exists before capture starts. Keep the manual and replay readers stopped in a capture-only group.

For replay, GetFile removes only the staged copy. Groovy verifies SHA-256 and the physical line count, numbers each line, then `ControlRate` paces it. A capture is capped at 1,000 lines and 16 MiB. Original times are preserved. Identical values on different physical lines have distinct replay identities.

The broker value has only `schema_version`, `event_time_us`, `languages` and `source_mode`. No key or headers are assigned. Counters separate received, invalid, filtered, duplicate, admitted, acknowledged, pending and exhausted work. NiFi's repositories can retain raw pre-normalization content and private attributes. Genuine deployment requires a separate D08 provenance/access review. Cache insertion, NiFi commit, Kafka acknowledgement and manual claim cleanup are separate operations. The cache is cleared on an instance restart, and a Kafka retry can have an ambiguous outcome.

## Repeatable synthetic check

Use a separate NiFi 1.28.1 runtime with fresh repositories, a blank flow and an HTTP API bound to `127.0.0.1:18082` inside WSL. The API driver assumes that disposable loopback endpoint. Keep the secure daily-use instance and its configuration separate. In the disposable instance's own `conf/nifi.properties`, set `nifi.web.http.host=127.0.0.1` and `nifi.web.http.port=18082`, leave `nifi.web.https.host` and `nifi.web.https.port` empty, and set `nifi.remote.input.secure=false` there for HTTP fixture use. Use a local sensitive-properties key for this instance. Keep the instance private to the test WSL environment. Confirm the listener from WSL with `ss -ltn 'sport = :18082'`. Run it in a dedicated terminal as shown above with Java 11 and `NIFI_HOME` pointing to that instance.

The verifier expects Kafka CLI binaries and NiFi's unpacked Jackson dependencies at the standard paths beneath `~/blr-runtime/tools/kafka_2.13-4.2.2` and `~/blr-runtime/tools/nifi-1.28.1`. For a fresh machine, the disposable instance can use that standard NiFi path so its first startup unpacks the NAR there. If the standard path already holds a secure installation, keep it separate and use that same-version installation's already-unpacked Jackson dependencies. With custom tool paths, you can instead import the checked-in flow manually and set the matching path parameters. The API scripts also require `curl`.

Prepare a private synthetic PKCS#12 server keystore, client keystore and one truststore for each role. Each truststore holds only the certificate of the other role. You can use Java `keytool` to generate two self-signed test key pairs with `-genkeypair -storetype PKCS12 -keyalg RSA -keysize 2048`. Use `-ext SAN=ip:127.0.0.1 -ext EKU=serverAuth` on the server and `-ext EKU=clientAuth` on the client. Export each public certificate with `-exportcert -rfc` and import it into the opposite truststore with `-importcert -storetype PKCS12`. Set the same owner-chosen store password for each role's keystore and truststore, using prompts. Put the stores in an owner-only WSL directory and restrict files to mode 0600. Keep the test certificates separate from the NiFi UI certificate.

Use a private mode-0600 JSON object for the API driver, with these exact string keys. Set the four file values to your absolute WSL paths and the two password values to the matching local role passwords. Keep the file outside the checkout.

- `Cache server keystore`, `Cache server truststore`, `Cache server store password`
- `Cache client keystore`, `Cache client truststore`, `Cache client store password`

Verify the [guest guard](#cache-network-guard-and-mutual-tls) and the certificate pairing. Start the isolated NiFi instance and the prepared test broker. In the verifier terminal, use Java 21 for the Kafka CLI and your Python venv.

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
NIFI_TEST_HOME="$HOME/blr-runtime/tools/nifi-1.28.1"
CACHE_PARAMETERS="$HOME/blr-runtime/private/synthetic-cache-parameters.json"
"$BLR_PY" nifi/documentation/verify_mode_a.py \
  --api http://127.0.0.1:18082/nifi-api \
  --nifi-runtime "$NIFI_TEST_HOME" --cache-parameters "$CACHE_PARAMETERS" \
  --python-tree "$PWD"
```

Set `NIFI_TEST_HOME` to your disposable instance. The driver generates and imports a sanitized flow defined by the tracked builder, fills in a dedicated context and stages a synthetic HMAC key. It starts its own loopback fixtures. Expect three matching C01 records in A and B at `[0,3)`, two extra A records (a manual submission and a socket marker) for `[0,5)`, and two replay records at `[0,2)`. The output also records backpressure and replay retry suppression. The merged WP06 baseline exercised the checked-in export directly. To inspect the tracked export yourself, follow the manual import steps above.

Use the run ID and `fixture_reference_us` printed by the driver to check the two ingest topics in Spark. In [the Spark launch](../../spark/README.md#profiles-and-launch) set `RUN_ID` to `a-<printed-run-id>` and then to `b-<printed-run-id>` in separate launches. Set `REFERENCE_US` to the printed clock for both. Use `--available-now`. Expect progress through end offset 5 in A and 3 in B. In the clean fixture's 00:00–00:01 UTC window on 2026-12-09, expect three posts and two contributions each for `ar` and `en`. A also has a later fixture window and a manual submission window.

### Focused G02 routing check

From the checkout root, use Java 11 and the libraries from an already unpacked NiFi 1.28.1 installation. This offline check uses NiFi’s Expression Language engine with synthetic FlowFile attributes. It checks default denial, explicit authorization, capture separation, and the existing synthetic live, I02 manual and I03 replay routes and topic selection. A builder-generated export can be supplied as an argument to run the same checks on it. Genuine-source and Kafka runtime evidence are outside this check.

```bash
NAR_DEPS="$NIFI_HOME/work/nar/extensions"
STANDARD="$NAR_DEPS/nifi-standard-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies"
GROOVY="$NAR_DEPS/nifi-groovyx-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies"
"$JAVA_HOME/bin/java" -cp "$NIFI_HOME/lib/*:$STANDARD/*:$GROOVY/*" groovy.ui.GroovyMain \
  nifi/documentation/test_publication_routing.groovy
```

### Optional isolated fault checks

Run `verify_f02.py` only with an isolated API and a test broker which the launcher can stop and start. Pass the current checkout as both legacy tree arguments and keep its generated export outside Git. Start with that broker stopped. The test launches and interrupts the broker and cache to exercise recovery.

```bash
umask 077
scratch=$(mktemp -d)
"$BLR_PY" nifi/documentation/verify_f02.py \
  --cache-parameters "$CACHE_PARAMETERS" --kafka-tree "$PWD" --python-tree "$PWD" \
  --stage "$scratch" --export "$scratch/mode-a-backup.json"
```

The separate `verify_recovery.py` driver requires a completed Mode A run with the NiFi runtime at `~/blr-runtime/wp02-nifi-backup-runtime`, API on loopback port 18082, and instance PID/log directories at `run/` and `logs/` under that runtime. Set `NIFI_PID_DIR` and `NIFI_LOG_DIR` accordingly when launching that instance. With that same run and its test broker stopped gracefully before the drill, invoke `"$BLR_PY" nifi/documentation/verify_recovery.py` with `--run <printed-run-id> --nifi-runtime "$NIFI_TEST_HOME" --python-tree "$PWD" --kafka-tree "$PWD"`. It restarts the designated disposable NiFi instance and broker, and leaves deliberately exhausted or unresolved work for private reconciliation. Prefer completing the regular synthetic verification before attempting either fault drill.

[NiFi 1.28 REST API](https://nifi.apache.org/docs/nifi-docs/rest-api/index.html) · [ConnectWebSocket](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-websocket-processors-nar/1.28.0/org.apache.nifi.processors.websocket.ConnectWebSocket/index.html) · [PublishKafka_2_6](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-kafka-2-6-nar/1.28.0/org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6/index.html)

## Canvas presentation

The sanitized flow and its builder share seven visual stage labels and connection bends. In stock NiFi, fit the graph for the overview, then pan and zoom to show the ingress, filters, Kafka ACK and manual-cleanup Funnel in detail. The I03 capture and recorded replay lanes have separate visual areas. The export contains 37 processors, six controller services, 59 connections, 27 parameters, one Funnel and one Hold output port. The dedicated live runtime additionally uses the approved pinned relay TLS service. The presentation update changes positions and bends and adds stage labels. It preserves the executable graph and existing component identities.
