# WP03 Kafka on WSL2

Use one local Kafka 4.2.2 KRaft broker with Java 21. The [central project example](../../config/project.example.json) supplies the bootstrap address, base topic and partition count. [C01 and C02](../integration/INTEGRATION_CONTRACT.md) define the record and profile contract. The [broker example](../../kafka/config/kraft-server.properties.example) is a native Kafka file for new installations.

## Start an initialized local broker

Run all commands from the checkout root in Ubuntu WSL Bash. Follow the [runbook](../team/DEMO_RUNBOOK.md#1-prepare-the-wsl-checkout-and-tools) for the per-terminal environment. The launcher defaults to `$HOME/blr-runtime/tools/kafka_2.13-4.2.2`, `$HOME/blr-runtime/kafka-server.properties` and `JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64`. The active config points to `$HOME/blr-runtime/kafka-data`. The broker binds only to `127.0.0.1:9092` and the controller to `127.0.0.1:9093` inside WSL. Clients in WSL use the advertised broker `localhost:9092`. Keep the plaintext listeners local.

**Broker terminal** starts the broker in the foreground. Keep this window open. Kafka diagnostics are written privately under `~/blr-runtime/blr-kafka-logs/`.

```bash
python3 kafka/scripts/local_kafka.py validate
python3 kafka/scripts/local_kafka.py start
```

`start` requires an existing ext4 data directory under the WSL home and validates the loopback listeners and the stored KRaft node ID. The launcher supplies `auto.create.topics.enable=false` to the process so topics require explicit creation, including on the existing config where the setting is absent. The active file and storage identity stay in place. `KAFKA_HOME`, `JAVA_HOME` and `BLR_KAFKA_CONFIG` can be set per Linux session for another machine with the same contract.

**Client terminal** waits for a Kafka metadata response, then creates and describes the five baseline topics. `status` performs one bounded broker check. `wait-ready` retries during startup. Both return nonzero on failure. Before writing topics, the launcher checks that the managed broker for this config owns the broker port. `create-topics` creates any missing baseline topic and checks its shape. Existing incompatible topics result in a nonzero exit and require owner review.

```bash
python3 kafka/scripts/local_kafka.py wait-ready
python3 kafka/scripts/local_kafka.py status
python3 kafka/scripts/local_kafka.py create-topics
python3 kafka/scripts/local_kafka.py verify-topics
```

For the academic hand-in, the Bash topic commands used by the launcher are equivalent to the following. Use the launcher for broker ownership and shape checks. These values and the profile table come from C02. Disposable fixture topics use separate run IDs.

```bash
(
  set -e
  KAFKA_HOME="$HOME/blr-runtime/tools/kafka_2.13-4.2.2"
  export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
  for topic in bluesky-languages bluesky-languages-replay bluesky-languages-test bluesky-languages-test-a bluesky-languages-test-b; do
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --create --if-not-exists \
      --topic "$topic" --partitions 1 --replication-factor 1
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --describe --topic "$topic"
  done
)
```

## First-time setup on a new machine

Set your Kafka and Java paths before running the block. It initializes the default config and data paths. To use other paths, set `config` and `storage` together, using the generated `log.dirs` entry for the same absolute `storage` path. Keep the broker and controller listeners on loopback and export the matching `BLR_KAFKA_CONFIG` in later sessions. Skip this block when an active config or Kafka storage already exists. Run it in WSL Bash from the repository root. These commands create a separate native config and format a newly created empty directory once. Any failure stops the block. Keep the generated KRaft identity private. If setup stops partway, inspect what was created before retrying.

```bash
(
  set -euo pipefail
  umask 077
  runtime="$HOME/blr-runtime"
  config="$runtime/kafka-server.properties"
  storage="$runtime/kafka-data"
  export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
  export KAFKA_HOME="${KAFKA_HOME:-$runtime/tools/kafka_2.13-4.2.2}"
  test -x "$JAVA_HOME/bin/java"
  test -x "$KAFKA_HOME/bin/kafka-storage.sh"
  test ! -e "$config" && test ! -L "$config" || exit 1
  mkdir -p -- "$runtime"
  mkdir -- "$storage"
  (set -o noclobber; sed "s|^log\.dirs=.*|log.dirs=$storage|" kafka/config/kraft-server.properties.example > "$config")
  export BLR_KAFKA_CONFIG="$config"
  python3 kafka/scripts/local_kafka.py validate-new
  cluster_id=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)
  "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone --cluster-id "$cluster_id" --config "$config"
  python3 kafka/scripts/local_kafka.py validate
)
```

On ordinary starts and restarts, use only the existing-runtime lifecycle commands. Kafka records and KRaft metadata persist under `log.dirs`. A broker restart keeps them available, subject to the effective Kafka retention policy. Keep the Kafka store and Spark checkpoints in their respective local directories.

## Synthetic publication and restart

Run `smoke-publish` from the client terminal while the broker is ready. The script verifies an empty run-specific topic, sends two synthetic C01 values synchronously with `acks=all`, and uses the console consumer to compare exact values. The earliest/latest offsets establish the complete `[0,2)` cut before and after consumption. The consumer's two-message limit bounds the read, while the offset checks detect excess writes. No payload is printed. Keep the `SMOKE_TOPIC` from the output for the Spark and restart checks.

```bash
python3 kafka/scripts/local_kafka.py smoke-publish
SMOKE_TOPIC='paste-the-printed-topic-here'
python3 kafka/scripts/local_kafka.py stop
python3 kafka/scripts/local_kafka.py status
echo $?
```

Stop ingestion, drain producer acknowledgements, record the agreed Spark progress cut and stop Spark before broker shutdown if those clients are running. `stop` sends SIGTERM to the broker for this config and waits for exit. A stopped broker yields exit `1` from `status`. The broker terminal may show a signal-related exit code. Relaunch `start` in the broker terminal, then run from the client terminal:

```bash
python3 kafka/scripts/local_kafka.py wait-ready
python3 kafka/scripts/local_kafka.py smoke-check "$SMOKE_TOPIC"
```

Expected result is the same two values and `[0,2)` after restart. To exercise input validation with the existing formatted runtime, `validate-new` and `smoke-check bluesky-languages` should both exit `1`. An invalid subcommand exits `2`. End the session with `stop`. Keep run topics and checkpoints private for evidence and coordinate retention under D09.

## Client handoff

| Profile | Topic | Spark startingOffsets on a new query |
|---|---|---|
| Live A or B and active manual input | `bluesky-languages` | `latest` |
| Genuine minimized replay | `bluesky-languages-replay` | `earliest` |
| Test | `bluesky-languages-test` | `earliest` |
| NiFi parity A | `bluesky-languages-test-a` | `earliest` |
| Python parity B | `bluesky-languages-test-b` | `earliest` |
| Isolated test run | `bluesky-languages-test-<run_id>` | `earliest` |

- **NiFi** uses `PublishKafka_2_6` with Kafka Brokers `localhost:9092` and the matching Topic Name. Send one filtered C01 UTF-8 JSON object per message with a null key. Compare effective acknowledgements, bounded delivery and failure routing to C02. For T03, capture NiFi success totals and match the exact console-consumer records within measured offsets before starting Spark.
- **Python** uses the same bootstrap address, topic selection, key and wire format. Check effective `acks=all`, bounded retries and delivery timeout in the actual producer, and count successful delivery callbacks after drain. Use one active publisher for the live topic.
- **Spark** uses `kafka.bootstrap.servers=localhost:9092`, the matching `subscribe` topic and `failOnDataLoss=true`. Use the same compatible checkpoint on normal resume and a fresh checkpoint for a disposable run. For live lag compare each partition's Kafka log-end offset with Spark's processed end offset. The controller port is for KRaft.

### Spark fixture check

After the console-consumer check, open WSL Bash from the repository root, set `SMOKE_TOPIC` to the printed topic and run the matched Spark distribution. The fixture uses a fresh local checkpoint, explicit C01 structure and a UTC window. Expected console output for the two posts is `ar` count 2 and 100%, and `en` count 1 and 50%. Each percentage uses the two-post denominator. This is the M05 connector slice using a known fixture. The project Spark application owns general input validation, recovery and final-output tests.

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=/usr/bin/python3
SPARK_HOME="$HOME/blr-runtime/tools/spark-4.2.1-bin-hadoop3"
"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --conf spark.ui.enabled=false \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 \
  kafka/scripts/spark_smoke.py "$SMOKE_TOPIC"
```

For offline consumption, replace the package resolver with the complete [locally cached connector set](../../spark/README.md#cached-connector-and-offline-runs). This launch reads all four JARs locally.

```bash
ivy="${BLR_IVY_JARS:-$HOME/.ivy2.5.2/jars}"
jars="$ivy/org.apache.spark_spark-sql-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.kafka_kafka-clients-3.9.2.jar,$ivy/org.apache.commons_commons-pool2-2.13.1.jar"
"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --conf spark.ui.enabled=false \
  --jars "$jars" kafka/scripts/spark_smoke.py "$SMOKE_TOPIC"
```

Record the tested commit, actual commands, UTC times, versions, topic shape, exact offset cuts, output totals and failed or pending checks. Keep runtime files, cluster IDs and any source or personal data out of shared evidence. Use the existing T03, T24, S02, S03 and S05 IDs from the [test plan](../progress/TEST_PLAN.md). WSL-distro persistence, same-checkpoint Spark restart, NiFi provenance and fallback, and both publisher paths have separate evidence requirements.

[Apache Kafka 4.2 KRaft setup](https://kafka.apache.org/42/operations/kraft/) · [Kafka 4.2 broker configs](https://kafka.apache.org/42/configuration/broker-configs/) · [Spark 4.2.1 Kafka integration](https://spark.apache.org/docs/4.2.1/streaming/structured-streaming-kafka-integration.html)
