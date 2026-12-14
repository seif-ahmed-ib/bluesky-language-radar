# WP02 Mode A backup

This is Seif's contingency implementation. The original Mode A branch stays with Mohamed. The backup uses NiFi 1.28.1 on the existing Java 11 runtime and the [shared contracts](../../docs/integration/C02_C06_CONTRACTS.md). The [course requirement mapping](../../docs/requirements/TRACEABILITY_MATRIX.md) controls the academic demonstrations.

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
    D -->|duplicate| X
    D -->|non-duplicate| K[Select topic and strip routing attributes]
    K --> P[PublishKafka 2.6]
    P -->|broker acknowledged| X
    P -->|publish failure| B[RetryFlowFile]
    B -->|retry same admitted file| P
    B -->|exhausted| H[Hold for reconciliation]
    D -->|cache uncertain| H
```

## Import and configure

From repository root in Windows CMD, enter WSL with `wsl.exe -d Ubuntu-24.04 -u seif`. Before starting NiFi with this group, verify the dedicated guest rules described below. Start the installed secure NiFi instance from a dedicated Bash terminal:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
"$HOME/blr-runtime/tools/nifi-1.28.1/bin/nifi.sh" run
```

Sign in to the existing [local NiFi UI](https://localhost:8443/nifi/) with Seif's configured credentials. Drag a Process Group to an open area of the root canvas, choose the upload option, and select `nifi/flows/mode-a-backup.json`. Keep the imported group stopped while configuring it. `build_flow.py` can also create a stopped group using the local API. On HTTPS the script uses the existing trust and a short-lived `NIFI_ACCESS_TOKEN` only when supplied in the environment. It never requests or prints a password.

| Parameter | Configuration |
|---|---|
| Kafka brokers, Normal topic, Replay topic | Use `localhost:9092` and explicitly create separate single-partition RF1 topics for synthetic tests. Follow C02 topic selection after deployment approval. |
| Synthetic socket | A local mock at `ws://127.0.0.1:<port>`. Enable the synthetic Jetty service. |
| Genuine socket | The C03 collection-filtered WSS candidate. Keep the genuine processor disabled and its service stopped until D04/D08 clearance. Verify certificate checks and configure a trusted restricted SSL context before the approved pilot. |
| Script directory | Absolute path to this checkout's `nifi/flows`, readable by the NiFi runtime user. |
| Jackson directory | Installed NiFi 1.28.1 `work/nar/extensions/nifi-kafka-2-6-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies`. The script uses NiFi's existing Jackson JARs. |
| HMAC file | Regular owner-only file with exactly 32 bytes on the Linux filesystem, outside Git. Use a synthetic key for tests. |
| Manual ready | Active I02 inbox `ready` directory. The sibling `pending` folder is local and private. Use the actual WP04 CLI and ensure no other reader watches that inbox. |
| Replay inbox and manifest | Stage a closed copy of a private I03 JSONL capture in the replay inbox and point at its existing `.manifest.json`. Keep the verified source artifact outside the watched directory. |
| Fixed live fixture clock and Allow genuine replay | Use the documented fixture reference in microseconds for a synthetic socket. Leave the clock unset for a real session. Keep genuine replay disabled until D08 approves the artifact and handling. |
| Cache profile, entries and TTL | Use a separate namespace per synthetic run. Trial defaults are 100 recent identities and 120 seconds. D09 owns production limits. |
| Cache server/client keystore, truststore and store password | Four private PKCS#12 files. Each truststore contains only the other side's certificate. Set each role's password as a sensitive NiFi parameter. Default-export passwords are empty. |
| Capture mode, Capture directory and Allow genuine capture | Use a stopped, separate capture group. Set Capture mode to `true` and use an owner-only `data/fallback` directory on the ignored local path. Start the synthetic source and capture lane only. Keep Allow genuine capture `false` until D04/D08 and Seif approve the source and handling. |

Start the broker before the publisher. Start the counters, routing, scripts, publisher and desired approved adapter. Leave the hold port stopped. Kafka failure retries re-enter the publisher directly and keep the normalized FlowFile. Exhausted and uncertain work remain on visible hold connections. Stop inputs first, observe the queue and acknowledgement cut, then stop processors and services. Existing state is operator-managed. Do not drop queues or format Kafka as recovery.

### Cache network guard and mutual TLS

NiFi 1.28.1 binds the bundled cache server to a wildcard. The approved Ubuntu WSL guard restores only TCP 14559 rules, including destination checks for the guest's own Ethernet address. Keep the default Ubuntu `nftables.service` inactive. The dedicated rule file at `/etc/blr-nifi-cache-guard.nft` contains:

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

The dedicated `/etc/systemd/system/blr-nifi-cache-guard.service` restores the table on Ubuntu startup:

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

On the approved Ubuntu environment, place those two files at the paths above and load the guard:

```bash
sudo apt-get install --no-install-recommends nftables=1.0.9-1ubuntu0.2
sudo nft --check --file /etc/blr-nifi-cache-guard.nft
sudo systemctl daemon-reload
sudo systemctl enable --now blr-nifi-cache-guard.service
```

Check both commands below before starting the group or re-enabling the cache after a restart. Leave the server disabled if either check fails or the loaded table differs.

```bash
systemctl is-active --quiet blr-nifi-cache-guard.service
sudo nft list table inet blr_nifi_cache_guard
```

Use dedicated server and client certificates with the appropriate server/client authentication usage. The client connects to `127.0.0.1`, which must be an IP SAN on the server certificate. Store keys and passwords outside Git with owner-only access. Once the guard and TLS settings are verified, enable the two restricted TLS contexts, then the cache server, then the cache client. Enable only one cache server on TCP 14559 at a time. Disable the client, server, then TLS contexts on controlled shutdown. To roll back the Linux table, stop the cache first, disable the dedicated service, and use `sudo nft destroy table inet blr_nifi_cache_guard`.

## Processing and evidence

`EvaluateJsonPath` extracts kind, collection, operation and the vetted tag array. The first `RouteOnAttribute` implements eligibility and preserves precedence for recognized out-of-scope events. The second filters empty arrays and selects the publish or capture lane. `UpdateAttribute` lowercases ASCII tags, converts underscores to hyphens and strips subtags. Groovy handles strict UTF-8, duplicate JSON keys, typed and lexical integer validation, safe token vetting, distinct first-seen order and the cap of three. It also handles private HMAC and filesystem operations. Scripts use the bundled Groovy engine, NiFi's Jackson libraries and the JDK.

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

The opt-in `verify_mode_a.py` driver targets a separate loopback-only disposable NiFi instance, a ready local Kafka broker and the verified detached WP04 checkout. It creates fresh synthetic topics, imports the sanitized export into a stopped group, applies isolated parameters and exercises the imported group. It also checks a native synthetic capture with WP04's replay reader.

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
/home/seif/blr-runtime/venv/bin/python nifi/documentation/verify_mode_a.py \
  --api http://127.0.0.1:18082/nifi-api \
  --nifi-runtime "$HOME/blr-runtime/wp02-nifi-backup-runtime" \
  --cache-parameters "$HOME/blr-runtime/private/synthetic-cache-parameters.json" \
  --python-tree /mnt/c/Users/Seif/.codex/worktrees/blr-wp05-python/bluesky-language-radar
```

For F02 alone, use `verify_f02.py` with a disposable loopback NiFi API, the two detached checkouts, a private stage directory and private TLS parameter JSON. The JSON contains the six cache keystore, truststore and password parameters named in `nifi/flows/build_flow.py`. Restrict it to mode 0600 and use synthetic certs. The tool creates fresh Kafka test topics and reconciles exact Kafka offset intervals. Use a temporary export path unless intentionally regenerating the sanitized repository export.

```bash
worktrees=/mnt/c/Users/Seif/.codex/worktrees
scratch=$(mktemp -d)
"$HOME/blr-runtime/venv/bin/python" nifi/documentation/verify_f02.py \
  --cache-parameters "$HOME/blr-runtime/private/synthetic-cache-parameters.json" \
  --kafka-tree "$worktrees/blr-wp05-kafka/bluesky-language-radar" \
  --python-tree "$worktrees/blr-wp05-python/bluesky-language-radar" \
  --stage "$scratch" --export "$scratch/mode-a-backup.json"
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
