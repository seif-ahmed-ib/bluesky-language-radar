# G01 loopback TLS relay candidate

## Design and scope

Keep stock NiFi 1.28.1, Java 11, `ConnectWebSocket`, `JettyWebSocketClient` and `PublishKafka_2_6`. The candidate adds one foreground HAProxy process. It accepts WSS from NiFi on IPv4 loopback and opens a separately verified WSS connection to the fixed upstream. The builder, sanitized flow and default-disabled genuine lane stay unchanged. The approved recorded fallback remains available.

Stock NiFi 1.28.1 disables Jetty's endpoint-name check when its SSL Context Service is supplied. On the loopback leg, use a private truststore containing only the exact relay leaf and a separate client credential. Give the relay leaf the `127.0.0.1` IP SAN and verify it at provisioning. HAProxy pins the one directly trusted client certificate and requires it during TLS. Replace both a rotated certificate and its corresponding pin together while stopped. Endpoint authentication on this leg relies on the exact leaf pin. Live public-server identity is verified by HAProxy through a trusted CA chain and the fixed DNS name. [NiFi client documentation](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-websocket-services-jetty-nar/1.28.0/org.apache.nifi.websocket.jetty.JettyWebSocketClient/index.html) · [HAProxy TLS verification](https://docs.haproxy.org/2.8/configuration.html#5.2-verify)

Both legs use TLS 1.2 or later with HTTP/1.1. The relay admits only the exact `GET` WebSocket upgrade for the approved collection query. It sets the upstream `Host` and SNI to the same fixed name, drops inbound authorization and cookie headers, and blocks redirects. Run it unprivileged in WSL with no port forwarding, public listener, admin socket or request logging. The relay can see decrypted frames in memory during transport. Keep certificates, rendered configuration and operational evidence owner-only and outside Git. [HAProxy WebSocket operation](https://www.haproxy.com/documentation/haproxy-configuration-tutorials/protocol-support/websocket/)

## Isolated verification

The tested HAProxy package is Ubuntu Noble `2.8.30-0ubuntu0.24.04.2` with OpenSSL. The binary and its missing Lua library were extracted into a private test directory from configured Ubuntu packages. No package installation or global settings change is required for the isolated probe. Select an existing executable and expose any privately extracted dependencies to that process only.

```bash
python3 -B tests/nifi/verify_g01_relay.py --haproxy "$HAPROXY_BIN"
```

The harness creates owner-only ephemeral credentials, validates the rendered configuration with `haproxy -c`, starts only a loopback relay and a synthetic loopback upstream, and stops both. All test addresses are loopback. The synthetic DNS identity is used solely as SNI, `Host` and the hostname to verify. Checks cover TLS 1.3 and TLS 1.2, a replacement leaf under the same CA, a trusted wrong hostname, an untrusted chain, missing client credentials, an untrusted relay leaf, invalid request shape, and redirect refusal.

For the native smoke test, prepare an **empty disposable** NiFi 1.28.1 instance under Java 11 with owner-only repositories and a verified loopback HTTPS admin API. Use its own admin CA and client certificate. The harness creates a temporary `StandardRestrictedSSLContextService`, stock `JettyWebSocketClient`, stock `ConnectWebSocket`, and `PutFile` for synthetic counting. Run it against that empty instance only. Stop the instance after the test and preserve or dispose of its private evidence under the approved test policy.

```bash
python3 -B tests/nifi/verify_g01_nifi.py \
  --haproxy "$HAPROXY_BIN" --keytool "$JAVA11_HOME/bin/keytool" \
  --api https://127.0.0.1:18446/nifi-api \
  --admin-ca "$ADMIN_CA" --admin-cert "$ADMIN_CERT" --admin-key "$ADMIN_KEY"
```

The WSL smoke test passed with the packaged HAProxy candidate, stock NiFi 1.28.1 and Java 11. One exact synthetic text FlowFile reached `PutFile`. The trusted wrong-hostname case reached upstream TLS and produced no upgrade request or text FlowFile. The disposable NiFi and relay were stopped. No Kafka broker or Spark process was needed. The installed `PublishKafka_2_6` NAR and tracked routing stay unchanged.

The focused local authentication checks also passed. Stock NiFi rejected a replacement relay certificate with the same subject and loopback IP SAN because the new key was outside its truststore. NiFi logged a PKIX trust-anchor failure, and no upstream connection or text FlowFile followed. HAProxy rejected a different client key with the same client subject using `unknown_ca`, with no upstream TLS or HTTP request. To reproduce just these checks, add `--unpinned-relay-log "$NIFI_HOME/logs/nifi-app.log"` to the native test in a fresh disposable instance and `--unauthorized-client-only` to the relay test.

## Acceptance and approval gates

1. **Independent technical review.** Check the PR at its exact SHA, the upstream chain and hostname negatives, the relay pin and client-only truststore, the absence of non-loopback listeners and the untouched flow export. Keep earlier Phase 1 and Phase 2 evidence in place.
2. **Academic decision.** Obtain TA acceptance of the extra loopback process and the TLS termination boundary for direct-source credit. The standard processors and pinned NiFi version are preserved. The course's Java 21 guidance and any required adjustment to the demonstrated Java 11 NiFi runtime remain an academic decision. If the TA requires public TLS to terminate inside NiFi, retain the verified recorded fallback pending a separate architecture decision.
3. **Separate genuine activation authorization.** After technical review and academic clearance, obtain explicit leader authorization for the exact upstream, run duration, privacy limits and stop rules. Until then leave both the genuine WebSocket processor and its service disabled, with G02 authorization false. No stronger claim about the public provider handshake follows from the synthetic test.

### Five-CMD activation plan for the future approved run

Enter WSL from each CMD with `wsl -d Ubuntu-24.04`. Load the existing [runtime variables](../../docs/team/DEMO_RUNBOOK.md#1-prepare-the-wsl-checkout-and-tools) and use the reviewed checkout. Set `$NIFI_HOME` to the dedicated runtime, `$LIVE_SPARK_ROOT` to the approved Spark workspace and `$SPARK_KAFKA_JARS` to the [cached connector list](../../spark/README.md#cached-connector-and-offline-runs). Record the NiFi cache bounds, wall-clock duration, resource/lag stop thresholds and manual-input window together. Use the existing initialized Kafka store and agreed Spark checkpoint policy. Keep Mode B and any other reader of the same manual inbox stopped.

Before starting, check that port `18444` is free in WSL and Windows and has no Windows port proxy. Render the template privately with `RELAY_PORT=18444`, the relay certificate-and-key PEM, the pinned NiFi client public certificate and the approved upstream CA bundle. Use the same approved hostname for `UPSTREAM_NAME` and the host in `UPSTREAM_ADDRESS`, with the approved upstream port. Set `$G01_CFG` to that rendered file, `$HAPROXY_BIN` to the approved binary, and `$G01_SECONDS` to the approved wall-clock limit. Verify with `"$HAPROXY_BIN" -c -f "$G01_CFG"`. Confirm the [cache firewall and mTLS guard](../documentation/README.md#cache-network-guard-and-mutual-tls). In the private NiFi group, attach the relay-only pinned truststore and client keystore and set the URI to `wss://127.0.0.1:18444/subscribe?wantedCollections=app.bsky.feed.post`. Leave the genuine processor and service disabled during preflight. Keep `Capture mode`, `Allow genuine capture` and `Allow genuine replay` false throughout.

| Order | CMD | Operator action |
| --- | --- | --- |
| 1 | 1 · Kafka | `python3 kafka/scripts/local_kafka.py validate && python3 kafka/scripts/local_kafka.py start` |
| 2 | 2 · Control | `python3 kafka/scripts/local_kafka.py wait-ready`. Check the live topic's partition, ISR and approved retention, then record the starting log-end offset with `"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server 127.0.0.1:9092 --topic bluesky-languages --time -1`. Start monitoring before activation. |
| 3 | 3 · Spark | `"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --driver-memory 1024m --jars "$SPARK_KAFKA_JARS" spark/src/main.py --profile live --runtime-root "$LIVE_SPARK_ROOT"`. Confirm effective master and matching starting progress before ingress. |
| 4 | 5 · NiFi and relay | `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 "$NIFI_HOME/bin/nifi.sh" start`. With genuine intake disabled, apply `Allow genuine publication=true` for the approved group and start its verified cache and downstream processors. Start the sole manual reader during the approved window. Enter `timeout --signal=TERM --kill-after=5s "$G01_SECONDS" "$HAPROXY_BIN" -db -f "$G01_CFG"`. Confirm the relay listens only on `127.0.0.1:18444`, then enable the genuine service and processor through the NiFi UI. The relay timer includes the time spent enabling ingestion. |
| 5 | 4 · Manual | During the approved interval submit the authorized example via `"$BLR_PY" producer/src/manual_input.py "en, ar"`. Record its aggregate contribution through the sole NiFi reader. |

In CMD 2 monitor NiFi acknowledgements, retries, queues and cache, Kafka offsets and Spark lag. Stop input immediately on TLS failure, loss of monitoring, a threshold breach or relay deadline. Through the NiFi UI stop genuine and manual intake first, then drain. Reconcile the ACK cut with Kafka and Spark, set `Allow genuine publication=false`, and disable the genuine processor and service. Stop NiFi and its cache, stop the relay if it is still running, then stop Spark. Keep Kafka available until Spark reports `BLR_STOP`, then run `python3 kafka/scripts/local_kafka.py stop`. Record only sanitized evidence. G01 stays open until the academic decision and genuine evidence are recorded.
