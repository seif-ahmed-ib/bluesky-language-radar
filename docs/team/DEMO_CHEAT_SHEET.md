# Bluesky Language Radar viva cheat sheet

**Select one lane.** Use [six-CMD live acceptance](LIVE_ACCEPTANCE.md) only after academic and operator approval. T01/G01 genuine NiFi remains open. Use the [synthetic five-CMD runbook](DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration) for isolated rehearsal when approved. An offline dashboard can show the labeled synthetic fixture without starting a pipeline.

Open each Windows CMD in the reviewed checkout and enter WSL for live work.

```cmd
cd /d C:\Workspace\03_Projects\bluesky-language-radar
wsl -d Ubuntu-24.04 --cd "%CD%" -- bash
```

Load the [shared WSL variables](LIVE_ACCEPTANCE.md#commands-and-terminal-order) in each shell. In order, wait for the indicated signal before moving on.

| Order | CMD | Command or action | Expected signal |
|---|---|---|---|
| 1 | 1 · Kafka | `python3 kafka/scripts/local_kafka.py validate && python3 kafka/scripts/local_kafka.py start` | Foreground broker startup. |
| 2 | 2 · Control | `python3 kafka/scripts/local_kafka.py wait-ready`, then `"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server localhost:9092 --topic bluesky-languages --time -1` | Topic metadata succeeds. Save the partition-0 starting end. Check topic configuration and start monitoring. |
| 3 | 3 · Spark | `"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --driver-memory 1024m --jars "$jars" --conf spark.ui.enabled=false spark/src/main.py --profile live --runtime-root "$LIVE_SPARK_ROOT" --dashboard-metrics` | `BLR_START`, then fresh `BLR_PROGRESS` at the correct starting offset. |
| 4 | 6 · Dashboard | `bash dashboard/run.sh --output "$LIVE_SPARK_ROOT/output/live" --mode complete --source live-a` (use `live-b` for Mode B) | [127.0.0.1:8501](http://127.0.0.1:8501/) and the same Spark window output as CMD 3. |
| 5 | 5 · Selected adapter | **A:** [prepare the guarded NiFi group, then run the bounded relay](LIVE_ACCEPTANCE.md#commands-and-terminal-order). **B:** `BLR_GENUINE_SOURCE_APPROVED=1 BLR_HMAC_KEY_FILE="$BLR_HMAC_KEY_FILE" "$BLR_PY" producer/src/producer.py live --endpoint 'wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post'` | A: loopback relay, then confirmed source receipt with the approved timebox. B: `BLR_PILOT_TLS` and `BLR_PILOT`. |
| 6 | 4 · Manual | `"$BLR_PY" producer/src/manual_input.py 'en, ar'` | Ready message and UTC. Match its Kafka offset to a Spark batch and show the corresponding window. |

For the approved A relay, the bounded foreground command is:

```bash
LD_LIBRARY_PATH="${G01_LIB:-}" timeout --signal=KILL \
  "$G01_TOTAL_SECONDS" "$HAPROXY_BIN" -db -f "$G01_HOME/haproxy.cfg"
```

**Explain the counts.** Adapter ACKs and the Kafka cut give the admitted delivery count. Spark progress gives the consumed end. Window counts use event time and one denominator contribution per accepted post. A multilingual post can contribute to several languages, so shares can sum above 100%.

**Restart and stop.** Stop source and manual intake, drain, and compare a stable Kafka end with Spark. Stop the adapter and dashboard, keep Kafka running through Spark's `BLR_STOP`, and rerun the exact Spark command only for the approved same-checkpoint demonstration. Expect the same query ID and a new run ID. After the final `BLR_STOP`, run `python3 kafka/scripts/local_kafka.py stop`. If a gate fails, stop intake, retain Hold and checkpoint state, and use the [controlled recovery steps](LIVE_ACCEPTANCE.md#drain-compatible-restart-and-close). Keep services stopped until the failure is understood.

**Historical results.** Phase 2 genuine recorded replay acknowledged **1,000 per adapter** with Kafka cuts `[0,1000)` and `[1000,2000)`, 25 matched language-window rows per cut and final lag zero. Phase 1 genuine Mode B acknowledged **24,151** on its bounded pilot. These results describe completed runs. Read new live results from the current cut and dashboard. [Evidence and acceptance matrix](FINAL_DELIVERY.md#official-test-evidence) · [Phase 1 and Phase 2 record](../progress/PROJECT_STATUS.md)
