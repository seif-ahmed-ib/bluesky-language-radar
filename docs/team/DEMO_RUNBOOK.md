# Setup and demo runbook

## 1. Prepare the WSL checkout and tools

From Windows PowerShell or CMD, run `wsl --list --verbose`. Use an Ubuntu 24.04 LTS distribution listed as version 2. Enter it with `wsl -d Ubuntu-24.04`, substituting the name shown on your machine. Run the remaining commands in WSL Bash from the root of your checkout. Prefer a checkout on the Linux filesystem under your WSL home for private manual inboxes and atomic file handoff. Keep Kafka data, NiFi repositories, TLS material and Spark state on the Linux filesystem. Keep the existing Windows Java, Python and Spark setup separate. [Microsoft WSL commands](https://learn.microsoft.com/en-us/windows/wsl/basic-commands)

Get the project versions in the [compatibility matrix](../environment/COMPATIBILITY_MATRIX.md) through the team-approved setup. Use Java 21 for Kafka and Spark, Java 11 for NiFi, Ubuntu Python 3.12 and its `venv` module, one local Kafka 4.2.2 KRaft broker, Spark 4.2.1 for Scala 2.13 and NiFi 1.28.1. Set `JAVA_HOME` in each Bash terminal or per command. Check the actual JDK via `"$JAVA_HOME/bin/java" -version`. Paths below are examples under your own WSL home. Set the variables again in each new terminal, adjusting them to the directories you use.

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export KAFKA_HOME="$HOME/blr-runtime/tools/kafka_2.13-4.2.2"
export BLR_KAFKA_CONFIG="$HOME/blr-runtime/kafka-server.properties"
export SPARK_HOME="$HOME/blr-runtime/tools/spark-4.2.1-bin-hadoop3"
export BLR_PY="$HOME/blr-runtime/venv/bin/python"
export PYSPARK_PYTHON="$BLR_PY" SPARK_LOCAL_IP=127.0.0.1
```

For a new Python environment, run the following once. Use the existing approved venv on later runs.

```bash
python3 --version
python3 -m venv "$HOME/blr-runtime/venv"
"$BLR_PY" -m pip install -r requirements.txt
"$BLR_PY" -m pip check
```

Spark's distribution supplies PySpark. Resolve its matching Kafka connector with `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1` when Maven access is available. For offline operation, obtain the full [cached JAR list](../../spark/README.md#cached-connector-and-offline-runs) and prove actual consumption with it in step 3. Mode A needs NiFi and its cache preflight. The Python integration drivers for both modes need the pinned Python dependencies. [Spark Kafka integration guide](https://spark.apache.org/docs/4.2.1/streaming/structured-streaming-kafka-integration.html)

## 2. Start Kafka

For an independent setup, follow [first-time KRaft initialization](../environment/KAFKA_LOCAL.md#first-time-setup-on-a-new-machine) on a newly created empty Linux directory. If you have your own initialized test broker, reuse its existing config and storage. In the broker terminal, validate and start it in the foreground.

```bash
python3 kafka/scripts/local_kafka.py validate
python3 kafka/scripts/local_kafka.py start
```

In a second WSL terminal, set the same environment variables from step 1 and wait for Kafka metadata. If a listener is occupied, identify the existing service before proceeding. Use `localhost:9092` from WSL. Port `9093` belongs to KRaft.

```bash
python3 kafka/scripts/local_kafka.py wait-ready
```

The checks below create disposable single-partition, replication-factor-one topics explicitly. Production profile setup and restart checks are in the [Kafka operator guide](../environment/KAFKA_LOCAL.md). Leave the genuine publishers disabled.

## 3. Prove Kafka to Spark

```bash
python3 kafka/scripts/local_kafka.py smoke-publish
```

Expect two exact C01 values in Kafka partition 0 at `[0,2)`. Set `SMOKE_TOPIC` below to the printed `SMOKE_TOPIC` value. Run the real Spark application on that populated test topic. Its test run ID is the topic suffix after `bluesky-languages-test-`.

```bash
SMOKE_TOPIC='paste-the-printed-topic-here'
RUN_ID="${SMOKE_TOPIC#bluesky-languages-test-}"
"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --driver-memory 1024m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 \
  spark/src/main.py --profile test --run-id "$RUN_ID" \
  --reference-us 1796775000000000 --available-now
```

Expect preliminary rows for the 00:00–00:01 UTC window on 2026-12-09. With two accepted posts, `ar` has count 2 (100%) and `en` has count 1 (50%). Verify progress reaches end offset 2 and that the test profile has local output and a checkpoint. `--available-now` exits after it processes the available cut. Use `--jars` in place of `--packages` for the offline check. See [Spark profiles and checkpoints](../../spark/README.md).

## 4. Verify the two ingestion modes

1. **Mode B (Python).** Run the [WP04 integration command](../../producer/README.md#delivery-and-repeatable-checks). It creates its own loopback WebSocket sessions and disposable topics, submits manual tags through the shared CLI while the mock is running, and checks Kafka offsets and synthetic capture/replay. Read its Mode B topic through Spark as described in the WP04 check. Then run the [WP05 integration command](../../spark/README.md#component-and-integration-checks) for Spark Complete, Append and same-checkpoint recovery, including Python-to-Spark synthetic replay.
2. **Mode A (NiFi).** On your isolated test instance, verify the [cache guard and mutual TLS](../../nifi/documentation/README.md#cache-network-guard-and-mutual-tls) before enabling the cache. Run the [merged-checkout verifier](../../nifi/documentation/README.md#repeatable-synthetic-check) for NiFi mock intake, manual input, backpressure, replay and Python readback parity. Then read its A and B topics through Spark using the same guide. If the cache guard or TLS preflight fails, leave Mode A stopped and record the blocker.
3. **Record your evidence.** Mohamed can follow these steps from his own checkout with his own WSL paths. Record the tested SHA, effective versions, expected and actual outcomes, Kafka topic shape and offset cuts, Spark progress and aggregate window totals. Record blocked checks and ask each component owner to explain their handoff. Share sanitized evidence only. Keep raw events, the NiFi provenance repository, credentials, private file contents and private reports local.

The [test plan](../progress/TEST_PLAN.md) governs the complete acceptance matrix. The baseline's reported synthetic campaign establishes evidence for the cases it ran. An independent setup is a separate check.

## 5. Drain, stop or switch modes

1. Pause new socket intake and manual submissions. Stop the active inbox/replay reader, then let already-admitted work drain. For foreground Python, press Ctrl+C and check its final delivery summary. In NiFi, stop the input processors first, let publication and acknowledgement cleanup finish, and record pending or exhausted work on the hold queue. Preserve unresolved claims for [reconciliation](../../nifi/documentation/README.md#manual-claim-reconciliation).
2. Record the partition's Kafka log-end offset and wait for Spark's processed end offset to reach the agreed cut. Stop a continuous Spark query with Ctrl+C after drain. Stop any running console consumer. Preserve the checkpoint and aggregate output.
3. For handover, verify the old publisher and inbox reader are stopped before the replacement starts. On a controlled, approved live handover, keep the same Kafka topic and compatible Spark query/checkpoint. In a synthetic handover use an isolated topic and inbox. The independent ingress caches do not transfer state. Record gaps, repeats or uncertain outcomes. Resume a compatible query with identical profile, mode, clock and checkpoint settings. For a fresh run, allocate a new topic, run ID and state instead of clearing the previous ones.
4. For full shutdown, after stopping NiFi processors disable the cache client, server and TLS contexts in that order. Stop foreground NiFi with Ctrl+C or use `nifi.sh stop` for the test instance started with `nifi.sh start`. Finally stop Kafka from the matching config and confirm it is down.

```bash
python3 kafka/scripts/local_kafka.py stop
python3 kafka/scripts/local_kafka.py status
```

A stopped broker makes `status` exit 1. An ordinary restart uses the initialized Kafka store. Preserve the previous Kafka data, checkpoints and pending work for evidence.

## Academic rehearsal (pending acceptance)

The verified Phase 1 Mode B arrangement used five Windows CMD windows with WSL Bash. CMD 1 ran the broker, CMD 2 checked Kafka and displayed offsets only, CMD 3 ran Spark with `local[*]`, CMD 4 submitted manual input, and CMD 5 ran the approved bounded Python producer. NiFi remained stopped. Restart only Spark for the compatible-checkpoint demonstration. After the producer stops and drains, reconcile the Kafka and Spark cuts while the broker is still running, then stop Spark and Kafka. Preserve private state and record aggregate evidence. [Phase 1 results](../progress/PROJECT_STATUS.md#phase-1--bounded-genuine-mode-b-pilot) · [Manual observation oracle](../integration/C02_C06_CONTRACTS.md#manual-observation-oracle-t12t13)

D11 covers the final roles, timings and submission package. Mode A retains the NiFi operator window. Phase 2 verified genuine minimized fallback with an approved capture, cached connector, and an isolated replay topic and checkpoint. Treat the recorded cuts and the cold resume as evidence for that run. A new demonstration using genuine recorded data needs separate artifact-specific approval. Keep Append watermark, broker outage and checkpoint recovery evidence separately attributable. Each member explains their stage and adjacent interfaces. [Phase 2 evidence](../progress/PROJECT_STATUS.md#phase-2--genuine-minimized-capture-and-recorded-replay) · [Open decisions](../../README.md#genuine-data-and-academic-acceptance)
