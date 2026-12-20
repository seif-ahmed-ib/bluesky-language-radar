# Project 2 final delivery and handover

**Reviewed baseline** `fb6cde82746daebdf9ee5ea5af3706bdb5211c96` (merge of PR #22). The selected G01 design has isolated relay evidence and offline preflight checks. The [six-CMD viva](LIVE_ACCEPTANCE.md) keeps genuine Mode A and Mode B operator activation gated. Technical T01 evidence is complete for the December 20 genuine Mode A run. Formal academic approval remains pending.

## Submission manifest

| Item | Source | Release check |
|---|---|---|
| DLV01 · NiFi | [Sanitized flow export](../../nifi/flows/mode-a-backup.json), [NiFi setup](../../nifi/documentation/README.md), private canvas and controller-service evidence | Use the export from the submission SHA. Label visuals with their actual tested SHA and identify the older independent verification separately. Review approved visuals for sensitive properties, identities and private paths. |
| DLV02 · Kafka | [Topic command below](#kafka-topic-and-spark-command), [Kafka operator guide](../environment/KAFKA_LOCAL.md) | Include the command, effective topic and partition, and exact acknowledged offset range. |
| DLV03 · Spark | [Spark application](../../spark/src/main.py), [exact launch below](#kafka-topic-and-spark-command), [Spark setup](../../spark/README.md), sanitized console proof | Attach one approved screenshot or recording that shows the window, output and checkpoint boundary. Confirm any requested checkpoint contents before exporting files. |
| DLV04 · Tests and presentation | [T01–T06 evidence](#official-test-evidence), [presentation handoff](#presentation-handoff) | Include the actual scope and SHA for each result, and keep technical evidence distinct from formal academic approval. Review presentation and evidence with the four owners. |
| DLV05 · Cover sheet | Official Selected Topics cover sheet, retained privately | Seif checks the assigned scenario, Team ID and four member entries against the course records, then includes the verified sheet in the private submission. |
| Dashboard | [Local launcher and dependencies](../../dashboard/README.md), existing compact and desktop synthetic visuals | Include it as the optional sixth window. Label the fixture and scope, and show that the five-CMD pipeline works independently. |

Keep the submission materials separate from the working runtime. Use the committed flow export and aggregate-only screenshots or excerpts. Keep credentials, raw events, personal identifiers, capture files, receipts, live Kafka storage and working checkpoints private. Package an approved checkpoint artifact only after the course specifies what to include.

## Rehearsal and command record

Use the [six-CMD cheat sheet](DEMO_CHEAT_SHEET.md) and [approval-gated live commands](LIVE_ACCEPTANCE.md) for the final operator sequence. For the isolated synthetic rehearsal, use the [five-CMD sequence](DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration) with a fresh `demo-a-*` or `demo-b-*` ID. For synthetic Mode A, run `init`, `cache-init` and `cache-check` before starting Kafka. Mode B needs only `init` before starting the broker.

| Window | Operator action | What the audience should see |
|---|---|---|
| 1 | Start the isolated Kafka broker. | One broker and one partition for the run. |
| 2 | Prepare the topic and watch the synthetic cut. | Three fixture records, followed by the normalized manual record at offset 3. |
| 3 | Start Spark with `local[*]`. | UTC windows, counts and per-post percentages. `BLR_PROGRESS` reports the processed end. |
| 4 | Enter `123 ???`, then `JA, pt_BR, ja-JP`. | The first input is rejected. The second adds `ja` and `pt` through the shared inbox. |
| 5 | Start either adapter and drain it before auditing. | A duplicate identity is suppressed. Two distinct `en` post identities remain separate. |
| 6 · optional | Start Streamlit after Spark. | The same aggregate rows, with the source labeled synthetic. |

On the approved synthetic Mode A restart exercise, reconcile the first cut at 4, stop NiFi and Spark, and keep Kafka running. Start Spark with the same command and confirm the same query ID with a new run ID. Run `resume-a`, submit `es`, and reconcile the final cut at 5. Stop Spark before Kafka. Keep the run directory and checkpoint. If a gate fails, stop and retain the evidence. [Restart and shutdown commands](DEMO_RUNBOOK.md#drain-or-demonstrate-a-compatible-restart)

### Kafka topic and Spark command

The following Bash examples use the established tools from the repository root. The Kafka command is the topic creation action run by `prepare`. Use it as the command record for the submission and use `prepare` for the rehearsed sequence.

```bash
RUN_ID=demo-b-class-01
STATE="$HOME/blr-runtime/spark-wp05/$RUN_ID"
TOPIC="bluesky-languages-test-$RUN_ID"
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
KAFKA_HOME="$HOME/blr-runtime/tools/kafka_2.13-4.2.2"
SPARK_HOME="$HOME/blr-runtime/tools/spark-4.2.1-bin-hadoop3"
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$HOME/blr-runtime/venv/bin/python"

"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 \
  --create --topic "$TOPIC" --partitions 1 --replication-factor 1

"$SPARK_HOME/bin/spark-submit" --master 'local[*]' --driver-memory 1024m \
  --conf spark.ui.enabled=false --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 \
  spark/src/main.py --profile test --run-id "$RUN_ID" \
  --reference-us "$(cat "$STATE/reference-us")" --runtime-root "$STATE" --dashboard-metrics
```

Use the `--packages` form in the submission command record. The tested five-CMD launcher uses the same connector through the cached `--jars` set, so the demo can run offline. [Connector and cache setup](../../spark/README.md#cached-connector-and-offline-runs)

## Official test evidence

| Test | Evidence to include | Status and scope |
|---|---|---|
| T01 · Source | December 20 genuine Mode A on `dc9f5cb067211ab7c7860376516644794ec1ab66` | **Technical pass.** 600.017 monotonic seconds, Kafka `[25032,40619)`, 15,587 reconciled ACKs, final Spark lag zero. The initial automated audit double-counted NiFi counter scopes. The raw failure and independent reconciliation remain separate evidence. |
| T02 · Filter | Phase 5 verdicts and earlier NiFi/Funnel checks | **Synthetic pass.** A repeat identity and two ineligible cases are accounted for. Normalized language tags, manual rejection and exact accepted values are demonstrated. |
| T03 · Publish | Phase 2 NiFi acknowledgement cut `[0,1000)` and Phase 5 synthetic cuts | **Pass for the exercised paths.** The genuine cut used approved recorded replay. |
| T04 · Fallback | Phase 2 matched 1,000 genuine recorded items and 25 Spark rows independently for each adapter | **Genuine recorded pass.** Academic acceptance of the minimized format stays open. |
| T05 · Restart | Phase 5 NiFi and Spark restart with an additional manual event and the same query ID, plus Phase 2 cold resume | **Synthetic restart pass.** Phase 2 adds scoped genuine recorded checkpoint continuity. |
| T06 · Backpressure | Mohamed's independent synthetic results and the verified Funnel cleanup stall and drain | **Synthetic pass.** Retain the tested SHAs and distinguish publish backpressure from the terminal cleanup stall. |

Use the [test plan](../progress/TEST_PLAN.md) for scoped verdicts, the [project status](../progress/PROJECT_STATUS.md) for exact evidence attribution, and the [decision log](../decisions/DECISION_LOG.md) for unresolved academic choices.

## Presentation handoff

| Owner | Present | Hand off by showing |
|---|---|---|
| L · leader | Diagram, privacy boundary and verified-versus-open results | The same C01 record crosses both ingestion modes. The handover goes to the NiFi owner at the ingress boundary. |
| N · NiFi | The canvas, filter and cleanup Funnel, cache mTLS, and monitored drain | A synthetic record is shaped and acknowledged by `PublishKafka_2_6`, then accounted for on the Kafka partition. |
| K/P · Kafka and Python | Topic creation, C01 value and ACK, I02 entry, Python adapter and replay routing | The manual `ja`/`pt` record has a specific Kafka offset. Its C01 value has four fields and carries no person-level identity. |
| S · Spark | `local[*]`, offset progression, windows, percentages, restart and optional dashboard | Two or more languages may contribute to one post. Show the denominator, retained query ID and the same Spark result in both views. |

Close with problems actually solved. Explain the Funnel's cleanup separation, credential reissuance and restart recovery, then present the recorded fallback and the open direct genuine NiFi test. Each member demonstrates the adjacent handoff and answers questions beyond their own component. [Assignments](TEAM_ASSIGNMENTS.md) · [Viva practice](VIVA_GUIDE.md)

## Final acceptance checklist

- [x] Preserve the tested software stack, contracts and Phase 1–6 evidence. Closure checks cover the relay bundle and operator documentation.
- [x] Prepare the six-CMD operator sequence, existing synthetic rehearsal, fallback evidence mapping and dashboard handoff.
- [ ] TA and Seif confirm formal academic acceptance of the technically verified T01 run and the G01 deployment. Before any direct genuine run, obtain separate approval for that specific operation and retain the authorized aggregate-only evidence.
- [ ] Seif confirms the course rulings still open in D02, D08, D11 and D13, including Java 11 for NiFi, the minimized fallback, final CMD roles, checkpoint contents, evidence format, delivery channel and deadline.
- [ ] Each owner verifies their submission artifact and completes a team rehearsal and individual teach-back. Seif signs off the final evidence set, presentation and private cover sheet before sending it.
