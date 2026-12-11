# Requirements baseline — Project 2 (draft source reconciliation)
Academic baseline: project announcement pp. 1–4 and Week 11 instructions. See [traceability](TRACEABILITY_MATRIX.md) for source scope and proposed Week 12 additions. Full source audit is open. Course source material stays outside Git.

Academic: genuine public Bluesky Jetstream app.bsky.feed.post; ConnectWebSocket + JettyWebSocketClient, EvaluateJsonPath, RouteOnAttribute, UpdateAttribute and PublishKafka_2_6, no-language filter and normalization; additional explainable create-only rule proposed; counts kept/dropped; one JSON per message on bluesky-languages; Spark Kafka streaming explicit schema, windowed counts/shares, offsets, watermark where needed, checkpoint, console; genuine saved fallback; no generator masquerading as live; privacy and six official tests. Week 11 adds two paths (with and without NiFi), interactive manual input alongside live, five CMD (2 Kafka, 2 Spark, 1 NiFi), and local credentials/checkpoint demonstration. Approximately one minute demo target; exact window roles pending. Both paths share Kafka/Spark.

Rubric: ingestion 4, publication 3, processing 3, tests 2, running 3, individual questions 5 = 20. Submission: exported NiFi flow, canvas/services screenshots, Kafka topic and creation commands, Spark script/exact --packages launch and console evidence, evidence per official test, presentation (architecture/results/problems solved), Selected Topics cover sheet with team ID and members. TA confirmation of checkpoint packaging, delivery channel and deadline pending.

## Week 12 working scope

Use NiFi DetectDuplicate and equivalent bounded Python dedup after typed extraction and eligibility. Identity stays private at ingress. C01 remains four fields and Spark performs no dedup. This supersedes the older O02 interpretation for M02 planning. O01 and downstream dedup remain deferred.

Both modes support genuine live, approved genuine recorded and flexible manual input. Invalid manual submissions receive a clear outcome while live intake continues. Preserve the official ten-minute genuine source check. Choose and record an appropriate outage interval for each controlled recovery exercise. Show stage reconciliation, compatible checkpoint restart, safe isolated reset and last-record outcome. Demonstrate one preliminary Complete aggregation and prove late handling separately in Append, with the per-post denominator clearly labelled.

Seif's final approval and affected-owner review remain pending. Ask the TA about private identity, raw NiFi retention/minimized capture, the Java exception, percentage interpretation, console/output and backup evidence. The current TA unavailability does not resolve any of these questions. See [decision log](../decisions/DECISION_LOG.md).
