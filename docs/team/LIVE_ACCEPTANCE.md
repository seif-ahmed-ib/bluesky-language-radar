# Six-CMD operator acceptance

The final viva uses genuine data only after the applicable approval. Choose exactly one adapter. Mode A uses the team-selected HAProxy design from PR #19 and remains gated by T01/G01. Mode B uses the separately authorized bounded Python route. The historical genuine recorded fallback can be cited now. Any new fallback run needs valid retention and fresh artifact-specific authorization for the exact JSONL, manifest and adapter. The two earlier replay approvals were consumed. [Evidence and approval status](FINAL_DELIVERY.md)

## Offline preparation and release gates

1. Record the checked-out SHA and get academic clearance for the HAProxy termination boundary and the Java 11 NiFi runtime. Obtain Seif's separate approval for the exact live source, window, privacy restrictions, stop thresholds, manual markers and checkpoint policy. Agree the acceptable first-frame startup allowance and hard wall-clock limit for T01. A 600-second total timer including startup does not establish 600 seconds of connected observation. If the approved timing cannot cover the ten-minute observation, leave T01 open and report the measured interval.
2. Use a dedicated owner-only NiFi runtime with authenticated loopback HTTPS. Keep all raw transient content and provenance within the approved private policy. Do not inspect or export payloads, FlowFile attributes containing identifiers, UI credentials or keys during the viva. Verify repositories, file permissions, privacy settings, and operator access while the instance is stopped wherever possible. Keep the historical runtimes and Hold queues separate. The synthetic demo HTTP runtime is reserved for its synthetic workflow.
3. Verify stock NiFi 1.28.1 NARs, Java 11, Java 21, Kafka, the cached Spark connector and the Streamlit environment before opening the demo. In WSL run `ss -Hltn` and inspect the NiFi admin port, `9092`, `9093`, `14559`, `18444` and `8501`. In Windows CMD run `netsh interface portproxy show all` and `netstat -an -p tcp`. Stop at an unexpected listener or port forwarding. Verify the existing [loaded cache firewall and mutual-TLS prerequisites](../../nifi/documentation/README.md#cache-network-guard-and-mutual-tls) before enabling cache services. Confirm effective Mode A cache capacity and TTL under the run approval. Phase 1's approved 8,000-entry setting applies to its bounded Mode B pilot. The relay credential stores and the cache credential stores have separate roles.
4. For Mode A, prepare and verify the private relay bundle using the exact [`init` and `check` commands](../../nifi/relay/README.md#offline-provisioning-and-verification). With the genuine processor and Jetty service disabled, configure `Genuine socket` to `wss://127.0.0.1:18444/subscribe?wantedCollections=app.bsky.feed.post` and set the genuine Jetty service's SSL Context Service to a dedicated `StandardRestrictedSSLContextService`. Use `nifi.p12` as the PKCS12 keystore and `relay-pin.p12` as the PKCS12 truststore. Supply their stored password through the private NiFi administration session. Keep these stores and `store-password` owner-only and off the projector. Point `HMAC file` at the approved owner-only live identity key outside Git. Verify the shared Kafka topic, sole manual inbox reader, downstream routes, queue limits, and `Capture mode`, `Allow genuine capture`, `Allow genuine replay` and `Allow genuine publication` all false at entry. Genuine source startup still requires explicit approval.

## Commands and terminal order

Open each Windows CMD in the reviewed checkout. Enter WSL with the same working directory.

```cmd
cd /d C:\Workspace\03_Projects\bluesky-language-radar
wsl -d Ubuntu-24.04 --cd "%CD%" -- bash
```

In each WSL shell use the existing installed paths below. Set `LIVE_SPARK_ROOT` to the **same approved absolute path** in CMD 2, CMD 3 and CMD 6. Use a fresh approved workspace or an explicitly compatible existing checkpoint. Set `NIFI_HOME`, `G01_TOTAL_SECONDS` and `BLR_HMAC_KEY_FILE` privately for the lane where they apply. The exact live NiFi runtime, HMAC key path and time budget come from the applicable approval.

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export KAFKA_HOME="$HOME/blr-runtime/tools/kafka_2.13-4.2.2"
export SPARK_HOME="$HOME/blr-runtime/tools/spark-4.2.1-bin-hadoop3"
export BLR_PY="$HOME/blr-runtime/venv/bin/python"
export PYSPARK_PYTHON="$BLR_PY" SPARK_LOCAL_IP=127.0.0.1
export BLR_KAFKA_CONFIG="$HOME/blr-runtime/kafka-server.properties"
LIVE_SPARK_ROOT="$HOME/blr-runtime/spark-wp05/final-live-viva"
ivy="${BLR_IVY_JARS:-$HOME/.ivy2.5.2/jars}"
jars="$ivy/org.apache.spark_spark-sql-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.kafka_kafka-clients-3.9.2.jar,$ivy/org.apache.commons_commons-pool2-2.13.1.jar"
```

For the previously verified extract on this WSL host, in the Mode A CMD 5 use:

```bash
G01_HOME="$HOME/blr-runtime/g01-live-preflight"
HAPROXY_BIN="$HOME/blr-runtime/g01-tools-001/staged/usr/sbin/haproxy"
G01_LIB="$HOME/blr-runtime/g01-tools-001/staged/usr/lib/x86_64-linux-gnu"
```

**CMD 1 · Kafka.** Use the approved initialized KRaft store. Keep it running through audit and Spark shutdown.

```bash
python3 kafka/scripts/local_kafka.py validate && python3 kafka/scripts/local_kafka.py start
```

**CMD 2 · Observe and audit.** Confirm the expected topic, one in-sync partition and agreed retention. Record the starting partition-0 log end. Repeat the offset/progress checks during the run and after drain. Display sanitized offsets and aggregates only.

```bash
python3 kafka/scripts/local_kafka.py wait-ready
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --describe --topic bluesky-languages
"$KAFKA_HOME/bin/kafka-configs.sh" --bootstrap-server localhost:9092 --describe --all --entity-type topics --entity-name bluesky-languages
"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server localhost:9092 --topic bluesky-languages --time -1
cat "$LIVE_SPARK_ROOT/output/live/progress.json"
```

The progress file is expected only after Spark starts. Require stable starting offsets and a healthy advancing Spark progress timestamp even when input is idle. Track latest Kafka end minus Spark processed end. Use the approved resource, queue, cache, lag and progress-freshness monitoring before starting ingress. Stop if monitoring is lost or any approved threshold is breached. Compare final adapter ACKs to the Kafka delta and Spark consumption. Spark windows additionally depend on record validity, event time and tag contributions.

**CMD 3 · Spark.** Wait for `BLR_START` and matching starting offsets in `BLR_PROGRESS` before intake.

```bash
"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --driver-memory 1024m --jars "$jars" \
  --conf spark.ui.enabled=false spark/src/main.py --profile live \
  --runtime-root "$LIVE_SPARK_ROOT" --dashboard-metrics
```

**CMD 6 · Dashboard.** Run while the selected adapter is active. For Mode B set `DASH_SOURCE=live-b`. Open [the loopback dashboard](http://127.0.0.1:8501/). Match the active window and percentages with CMD 3. A stale progress sample or missing sidecar can leave lag unavailable. CMD 2 remains the offset evidence.

```bash
DASH_SOURCE=live-a
bash dashboard/run.sh --output "$LIVE_SPARK_ROOT/output/live" --mode complete --source "$DASH_SOURCE"
```

**CMD 5 · Mode A only, after clearance.** After configuration and safety checks, validate the exact rendered file and start NiFi. Use its private administrator session to verify the configuration and run state. Arm cache services and downstream processors while genuine intake remains disabled. Keep synthetic and replay intake stopped. Gate publication only in the approved group, enable only the authorized manual reader, and start the timed relay in this shell. Once the loopback listener is verified in CMD 2, enable the genuine Jetty service and WebSocket processor in the private NiFi session and start timing confirmed ingress. Record the first source receipt, any gap or reconnect and the last source receipt using aggregate counters. An interruption or short interval is reported as partial. Neither `timeout tunnel` nor the launch timer measures the connected observation interval.

```bash
: "${NIFI_HOME:?set the approved private NiFi runtime}" "${G01_HOME:?set the checked relay bundle}" \
  "${HAPROXY_BIN:?set the approved binary}" "${G01_TOTAL_SECONDS:?set the approved hard limit}"
LD_LIBRARY_PATH="${G01_LIB:-}" python3 -B nifi/relay/prepare.py check "$G01_HOME" --haproxy "$HAPROXY_BIN" &&
  LD_LIBRARY_PATH="${G01_LIB:-}" "$HAPROXY_BIN" -c -f "$G01_HOME/haproxy.cfg" &&
  JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 "$NIFI_HOME/bin/nifi.sh" start
```

The next command is the activation step, after the approved group is armed and monitoring is ready. Stop the relay and genuine inlet when the observed interval reaches 600 seconds or the approved hard stop triggers, whichever comes first. Abort earlier on TLS/hostname failure, reconnect or gap that invalidates the interval, privacy violation, provider throttling, unexpected Hold/pending state or monitoring failure. Preserve the evidence on failure.

```bash
LD_LIBRARY_PATH="${G01_LIB:-}" timeout --signal=KILL \
  "$G01_TOTAL_SECONDS" "$HAPROXY_BIN" -db -f "$G01_HOME/haproxy.cfg"
```

**CMD 5 · Mode B only, after separate approval.** Keep NiFi and HAProxy stopped. Use the approved owner-only HMAC key outside Git. The Python application enforces a 600-second intake deadline and drains acknowledgements. This run does not satisfy T01 through NiFi.

```bash
: "${BLR_HMAC_KEY_FILE:?set the approved private key path}"
BLR_GENUINE_SOURCE_APPROVED=1 BLR_HMAC_KEY_FILE="$BLR_HMAC_KEY_FILE" \
  "$BLR_PY" producer/src/producer.py live \
  --endpoint 'wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post'
```

**CMD 4 · Manual and monitoring.** Submit only the agreed examples while intake is active. Record submission UTC and, through the C06 oracle, its Kafka offset and matching Spark batch/window. The manual contribution can share a window with genuine input. [Manual observation oracle](../integration/C02_C06_CONTRACTS.md#manual-observation-oracle-t12t13)

```bash
"$BLR_PY" producer/src/manual_input.py 'en, ar'
```

## Drain, compatible restart and close

1. Stop new manual input and source intake. For A, stop the genuine and manual processors, then let queues and publication drain. Reconcile ACKs and pending states before restoring publication authorization to false and disabling the genuine processor and service. Stop the dedicated NiFi instance and cache in the documented dependency order. In CMD 5 use `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 "$NIFI_HOME/bin/nifi.sh" stop`; confirm NiFi and relay listeners have stopped. For B, use Ctrl+C or the deadline and reconcile the final producer summary. Keep genuine capture and replay disabled.
2. In CMD 2 record a stable Kafka log end, then wait for Spark to match it. Record the difference from the starting end, ACKs, wire rejections and aggregate windows separately. Preserve unexplained offsets, faults and Hold records for review. Stop Spark in CMD 3 and wait for `BLR_STOP`. Stop the dashboard with Ctrl+C in CMD 6.
3. If the approved rehearsal includes a compatible restart, leave Kafka running and repeat the exact CMD 3 command. Confirm the retained query ID, a new run ID and unchanged checkpoint. Observe any additional separately authorized input before final drain. No second genuine activation follows automatically. If no new input is authorized, use the retained restart proof. A reset uses a new test topic and workspace, with past checkpoint and runtime preserved.
4. After Spark stops, run `python3 kafka/scripts/local_kafka.py stop` in CMD 2. Verify termination and save a sanitized evidence record containing versions, SHA, provenance, connection duration, operator gates and offset cut. Mark T01 only from the actual observed interval and approval outcome. Use the [historical Phase 2 audits](../progress/PROJECT_STATUS.md#phase-2--genuine-minimized-capture-and-recorded-replay) to present recorded fallback without dispatching it again.
