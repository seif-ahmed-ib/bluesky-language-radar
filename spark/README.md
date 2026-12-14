# WP05 Spark Structured Streaming

One Spark application reads the shared C01 Kafka values for Mode A and Mode B. Use the installed Spark 4.2.1 binary with Scala 2.13, Java 21, Python 3.12 and one ready local Kafka broker. The [project configuration](../config/project.example.json) supplies the endpoint, topic base, schema version, window, watermark and trigger. [C02 and C05](../docs/integration/C02_C06_CONTRACTS.md) govern profile and output behavior.

## Profiles and launch

From Windows CMD at the repository root, enter WSL with `wsl.exe -d Ubuntu-24.04 -u seif`. In that Bash session run:

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export PYSPARK_PYTHON=/usr/bin/python3 SPARK_LOCAL_IP=127.0.0.1
SPARK_HOME="$HOME/blr-runtime/tools/spark-4.2.1-bin-hadoop3"
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory 1024m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 \
  spark/src/main.py --profile live
```

Use the live path for approved live ingestion only. Keep one active live publisher, start Spark before test markers and check its source progress. Normal shutdown stops the publisher first, waits for Spark to reach the agreed Kafka end offsets, then stops Spark with Ctrl+C. Keep the checkpoint for compatible resume. The application reports its last observed processed offsets. An interruption during a batch can cause a console reprint on recovery.

| Profile option | Topic | Fresh starting offsets |
|---|---|---|
| `--profile live` | `bluesky-languages` | `latest` |
| `--profile replay` | `bluesky-languages-replay` | `earliest` |
| `--profile parity-a` or `--profile parity-b` | `bluesky-languages-test-a` or `bluesky-languages-test-b` | `earliest` |
| `--profile test` | `bluesky-languages-test` | `earliest` |
| `--profile test --run-id <id>` | `bluesky-languages-test-<id>` | `earliest` |

Explicitly create the C02 topic first. Kafka offsets are half-open at each batch's end. Compare Kafka's log-end offset against the last Spark processed end for that partition. Replay and tests require `--reference-us <utc_microseconds>` from the capture-end manifest or the known fixture clock. Use `--available-now` to process the currently available cut of a replay or test. The original microsecond timestamp controls grouping. A fixed reference validates plausibility without changing event time.

For Seif's existing local cache, use the following equivalent connector launch in Bash. Select an already populated disposable test topic and set its fixture clock.

```bash
ivy="$HOME/.ivy2.5.2/jars"
jars="$ivy/org.apache.spark_spark-sql-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.kafka_kafka-clients-3.9.2.jar,$ivy/org.apache.commons_commons-pool2-2.13.1.jar"
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory 1024m --jars "$jars" \
  spark/src/main.py --profile test --run-id YOUR_RUN_ID --reference-us 1796775000000000 --available-now
```

## Results, checkpoints and controlled finalization

Complete mode prints a **preliminary** snapshot of window counts and percentages with the same window's total accepted posts. The shared live profile labels its output as live plus manual. Each multilingual post counts once as a post and once for each language it contains. Complete mode retains aggregation history. Use it for bounded demonstrations.

Append mode is a separate invocation for a new disposable topic. Use `--profile test --run-id <different-id> --mode append --reference-us <fixture-clock>` and stage later event times in separate micro-batches. It prints **final** rows when the watermark closes a window. Advancing processing time alone does not close the replay tail. The last windows can remain open. Spark reports late contributions at the state operator, where a post can produce a denominator row and one or more tag rows. Input and strict validation counts are measured before that operator.

By default, checkpoints and sanitized aggregate/progress JSON are in `~/blr-runtime/spark-wp05/checkpoints/<profile>` and `~/blr-runtime/spark-wp05/output/<profile>`. The runtime root can be overridden within `~/blr-runtime/spark-wp05` for a dedicated test campaign. Output stays on the console with a local evidence copy. Complete keeps the latest snapshot. Append retains finalized batches by batch ID. Never share a checkpoint across incompatible query modes or profiles. A compatible restart repeats the same launch and resumes from Spark's state and offset logs. A fresh reset allocates a new disposable topic, run ID and checkpoint. Existing paths are preserved.

Run unit tests from Windows CMD:

```cmd
wsl.exe -d Ubuntu-24.04 -u seif --exec /usr/bin/python3 -m unittest discover -s tests/spark -p test_wp05.py -v
```

With the existing broker started and the reviewed WP04 detached checkout available, run the opt-in tests from WSL:

```bash
/home/seif/blr-runtime/venv/bin/python tests/spark/integration_wp05.py \
  --python-tree /mnt/c/Users/Seif/.codex/worktrees/blr-wp05-python/bluesky-language-radar
```

The integration utility creates only disposable synthetic topics and checkpoints. It exercises the actual Spark process, including a separate process for recovery, and sends the recorded fixture through WP04. It expects an available existing broker and does not stop it. Keep the test runtime and fixture artifacts private. Genuine input approvals and final academic acceptance of the output and packaging remain with the relevant owners.

[Spark 4.2.1 Kafka source options](https://spark.apache.org/docs/4.2.1/structured-streaming-kafka-integration.html) · [Structured Streaming checkpoint and output model](https://spark.apache.org/docs/4.2.1/streaming/additional-information.html)
