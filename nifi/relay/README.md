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

## Acceptance and approval gates

1. **Independent technical review.** Check the PR at its exact SHA, the upstream chain and hostname negatives, the relay pin and client-only truststore, the absence of non-loopback listeners and the untouched flow export. Keep earlier Phase 1 and Phase 2 evidence in place.
2. **Academic decision.** Obtain TA acceptance of the extra loopback process and the TLS termination boundary for direct-source credit. The standard processors and pinned NiFi version are preserved. The course's Java 21 guidance and any required adjustment to the demonstrated Java 11 NiFi runtime remain an academic decision. If the TA requires public TLS to terminate inside NiFi, retain the verified recorded fallback pending a separate architecture decision.
3. **Separate genuine activation authorization.** After technical review and academic clearance, obtain explicit leader authorization for the exact upstream, run duration, privacy limits and stop rules. Until then leave both the genuine WebSocket processor and its service disabled, with G02 authorization false. No stronger claim about the public provider handshake follows from the synthetic test.
4. **Operator preflight after authorization.** Use `127.0.0.1:18444` only if free in WSL and Windows, with no port proxy for it. Render `RELAY_PORT` as `18444`, `RELAY_CERT` as the private relay certificate-and-key PEM, `NIFI_CLIENT_CERT` as the pinned client public certificate, and `UPSTREAM_CA` as the approved system CA bundle. Set `UPSTREAM_ADDRESS` to the exact approved host and port and `UPSTREAM_NAME` to that host. Run `haproxy -c` on the private rendered file. In the authorized isolated NiFi group supply the relay-only truststore and the client keystore, and use `wss://127.0.0.1:18444/subscribe?wantedCollections=app.bsky.feed.post`. Confirm the one listener and effective TLS controls before enabling intake. Keep public trust material out of NiFi's relay-only store. For a publication pilot, keep `Capture mode` and `Allow genuine capture` false so the local relay address never enters a capture manifest.
5. **Bounded genuine acceptance.** Start the relay in the foreground only for the approved session. Enforce the operator-approved wall-clock deadline separately from HAProxy's inactivity timeout. Confirm provider TLS, shape and configured footprint without raw records in evidence. Use exact Kafka ACKs, offsets and Spark windows for live acceptance. Stop on TLS failure, resource or lag thresholds, loss of monitoring or the deadline. Stop the input first, reconcile and drain, then stop the relay and task-owned services. The existing G01 status remains open until this evidence and approvals are recorded.
