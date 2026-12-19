# G01 loopback TLS relay

## Design and scope

The team leader selected the PR #19 HAProxy relay as the intended technical design. It keeps stock NiFi 1.28.1, Java 11, `ConnectWebSocket`, `JettyWebSocketClient` and `PublishKafka_2_6`. It accepts WSS from NiFi on IPv4 loopback and opens a separately verified WSS connection to the fixed upstream. The builder, sanitized flow and default-disabled genuine lane stay unchanged. Academic acceptance and the genuine NiFi test are open.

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

### Offline provisioning and verification

Use the installed HAProxy binary approved for this checkout. For the previously extracted Ubuntu package, set `LD_LIBRARY_PATH` only for the commands using that private binary. Set `HAPROXY_BIN` to its full Linux path.

```bash
G01_HOME="$HOME/blr-runtime/g01-live-preflight"
python3 -B nifi/relay/prepare.py init "$G01_HOME" --haproxy "$HAPROXY_BIN"
python3 -B nifi/relay/prepare.py check "$G01_HOME" --haproxy "$HAPROXY_BIN"
```

Use `init` once for a new owner-only directory. It issues distinct 30-day relay and NiFi leaves, generates a private store password, pins only the relay leaf in `relay-pin.p12`, and writes the NiFi client identity to `nifi.p12`. HAProxy trusts only `nifi.pem` for client authentication. `check` compares the pins and rendered config, validates the certificates and loopback IP SAN, and asks HAProxy to parse the configuration with a loopback-only backend address substituted for the public address. The draft starts no listener and performs no public lookup. On a failed check, preserve the files and resolve the discrepancy before activation. Replace both stores and peer pins together while stopped when rotating credentials.

The effective NiFi configuration, cache guard, genuine capture/replay settings, public configuration validation and bounded operator start belong to the [six-CMD acceptance procedure](../../docs/team/LIVE_ACCEPTANCE.md). Keep the stock export unchanged. Check T01 and G01 acceptance separately from relay configuration results.
