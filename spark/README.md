# WP05 Spark Structured Streaming

One Spark application reads the shared C01 Kafka values for Mode A and Mode B. Use the installed Spark 4.2.1 binary with Scala 2.13, Java 21, Python 3.12 and one ready local Kafka broker. The [project configuration](../config/project.example.json) supplies the endpoint, topic base, schema version, window, watermark and trigger. [C02 and C05](../docs/integration/C02_C06_CONTRACTS.md) govern profile and output behavior.

## Profiles and launch

Use WSL Bash from the checkout root. Set your Java 21, Spark and Python paths as in the [setup runbook](../docs/team/DEMO_RUNBOOK.md#1-prepare-the-wsl-checkout-and-tools). Set `RUN_ID` to the suffix after `bluesky-languages-test-` for an existing disposable topic and `REFERENCE_US` to its fixture clock or synthetic capture end.

```bash
"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --driver-memory 1024m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 \
  spark/src/main.py --profile test --run-id "$RUN_ID" \
  --reference-us "$REFERENCE_US" --available-now
```

For approved live ingestion, substitute `--profile live` for the test application arguments. The live profile uses the current UTC clock and a continuous trigger. Keep one active live publisher, start Spark before test markers and check its source progress. Normal shutdown stops the publisher first, waits for Spark to reach the agreed Kafka end offsets, then stops Spark with Ctrl+C. Keep the checkpoint for compatible resume. The application reports its last observed processed offsets. An interruption during a batch can cause a console reprint on recovery.

| Profile option | Topic | Fresh starting offsets |
|---|---|---|
| `--profile live` | `bluesky-languages` | `latest` |
| `--profile replay` | `bluesky-languages-replay` | `earliest` |
| `--profile parity-a` or `--profile parity-b` | `bluesky-languages-test-a` or `bluesky-languages-test-b` | `earliest` |
| `--profile test` | `bluesky-languages-test` | `earliest` |
| `--profile test --run-id <id>` | `bluesky-languages-test-<id>` | `earliest` |

Explicitly create the C02 topic first. Kafka offsets are half-open at each batch's end. Compare Kafka's log-end offset against the last Spark processed end for that partition. Replay and tests require `--reference-us <utc_microseconds>` from the capture-end manifest or the known fixture clock. Use `--available-now` to process the currently available cut of a replay or test. The original microsecond timestamp controls grouping. A fixed reference validates plausibility without changing event time.

## Cached connector and offline runs

For an offline run, use `--jars` with the complete resolved connector set instead of `--packages`. The following paths describe the tested default Ivy cache layout. Set `BLR_IVY_JARS` if you store the jars elsewhere and verify all four files exist before running. Keep the matched Spark and Scala versions.

```bash
ivy="${BLR_IVY_JARS:-$HOME/.ivy2.5.2/jars}"
jars="$ivy/org.apache.spark_spark-sql-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.2.1.jar"
jars="$jars,$ivy/org.apache.kafka_kafka-clients-3.9.2.jar,$ivy/org.apache.commons_commons-pool2-2.13.1.jar"
"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --driver-memory 1024m --jars "$jars" \
  spark/src/main.py --profile test --run-id "$RUN_ID" \
  --reference-us "$REFERENCE_US" --available-now
```

## Results, checkpoints and controlled finalization

Complete mode prints a **preliminary** snapshot of window counts and percentages with the same window's total accepted posts. The shared live profile labels its output as live plus manual. Each multilingual post counts once as a post and once for each language it contains. Complete mode retains aggregation history. Use it for bounded demonstrations.

Append mode is a separate invocation for a new disposable topic. Use `--profile test --run-id <different-id> --mode append --reference-us <fixture-clock>` and stage later event times in separate micro-batches. It prints **final** rows when the watermark closes a window. Advancing processing time alone does not close the replay tail. The last windows can remain open. Spark reports late contributions at the state operator, where a post can produce a denominator row and one or more tag rows. Input and strict validation counts are measured before that operator.

By default, checkpoints and sanitized aggregate/progress JSON are in `~/blr-runtime/spark-wp05/checkpoints/<profile>` and `~/blr-runtime/spark-wp05/output/<profile>`. For a dedicated test campaign, pass `--runtime-root "$HOME/blr-runtime/spark-wp05/<subdirectory>"` using a real absolute Linux path under that root. Output stays on the console with a local evidence copy. Complete keeps the latest snapshot. Append retains finalized batches by batch ID. Never share a checkpoint across incompatible query modes or profiles. A compatible restart repeats the same launch and resumes from Spark's state and offset logs. A fresh reset allocates a new disposable topic, run ID and checkpoint. Existing paths are preserved.

## Component and integration checks

Run the unit tests in Bash:

```bash
"$BLR_PY" -m unittest discover -s tests/spark -p test_wp05.py -v
```

With the broker ready, run the opt-in verifier from the merged checkout. The verifier expects the standard WSL Java 21 and Python paths, Spark under `~/blr-runtime/tools/spark-4.2.1-bin-hadoop3`, and the connector under `~/.ivy2.5.2/jars`. If your Spark and connector are elsewhere, use the application launch above with your own paths for manual verification.

```bash
"$BLR_PY" tests/spark/integration_wp05.py --python-tree "$PWD"
```

The integration utility creates only disposable synthetic topics and checkpoints. The Complete and checkpoint-resume runs use the academic `local[*]` master. The fresh-checkpoint, Append and replay checks use `local[2]` to bound their worker threads. The verifier checks the effective master in Spark's runtime event log. It expects an available existing broker and does not stop it. Keep the test runtime and fixture artifacts private. Genuine input approvals and final academic acceptance of the output and packaging remain with the relevant owners.

[Spark 4.2.1 Kafka source options](https://spark.apache.org/docs/4.2.1/streaming/structured-streaming-kafka-integration.html) · [Structured Streaming checkpoint and output model](https://spark.apache.org/docs/4.2.1/streaming/additional-information.html)
