# Working compatibility matrix
| Component | Working target | Gate |
|---|---|---|
| Ubuntu WSL2 | 24.04 LTS (synthetic WP06 ran on 24.04.5) | other machines unverified |
| JDK | 21 Kafka/Spark; 11 NiFi, leader-approved for technical execution | D02 TA exception and D03 builds |
| NiFi | 1.28.1 (academic) | D02 and runtime |
| Kafka | 4.2.2 KRaft / Scala 2.13 distribution | verify artifact + interoperability |
| Spark/PySpark | 4.2.1 / Scala 2.13 | verify artifact and bundled JARs |
| Hadoop | bundled client JARs; target Hadoop 3.5; no Winutils in Linux | inspect actual jars |
| Python | Ubuntu distro 3.12, project venv | exact apt build pending |
| Dependencies | `websockets==15.0.1` and `confluent-kafka==2.12.2` in [requirements.txt](../../requirements.txt) | exact wheels and artifact evidence pending |
| Connector | org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 | cached consumption passed at the merged synthetic baseline; independent check pending |

Project endpoints are Kafka 9092 and KRaft controller 9093 on loopback. NiFi uses the local secure UI (commonly HTTPS 8443), or HTTP 18082 on the disposable loopback-only test instance. Before enabling the NiFi cache on TCP 14559, verify the [guest isolation guard and mutual TLS](../../nifi/documentation/README.md#cache-network-guard-and-mutual-tls). Spark may start a local UI on 4040. Outbound WSS on 443 is for approved genuine intake. Verify effective ports, paths, checksums, Java per process, venv and Scala/Hadoop JARs on each machine. Keep the legacy Windows environment separate. The Linux Spark distribution uses its bundled Hadoop client JARs.

At `9cba1f34d7f93d0cc166cf2e2bb9262161fab9bc` the synthetic campaign verified Kafka and Spark together, both ingestion paths, guarded NiFi `DetectDuplicate` and cached connector consumption. The Windows/WSL second setup and the full compatibility and resource evidence remain open. Run the [setup steps](../team/DEMO_RUNBOOK.md#1-prepare-the-wsl-checkout-and-tools) with the same distribution and tool versions. [Apache Kafka quick start](https://kafka.apache.org/42/getting-started/quickstart/) · [Spark Kafka integration guide](https://spark.apache.org/docs/4.2.1/streaming/structured-streaming-kafka-integration.html) · [NiFi 1.28.1 administration guide](https://github.com/apache/nifi/blob/rel/nifi-1.28.1/nifi-docs/src/main/asciidoc/administration-guide.adoc)

## Shared configuration and dependency evidence

K owns the effective configuration check, with L and N/P/S reviewing affected values. Use [example config](../../config/project.example.json), [contracts and file paths](../integration/INTEGRATION_CONTRACT.md), and the [decision log](../decisions/DECISION_LOG.md) as the shared reference. Map equivalent native NiFi settings and compare them with Python, Kafka and Spark at launch. Keep credentials and machine-local settings local. Use this matrix for approved exact versions, checksums, required ports and dependency records. No separate manifest framework is needed.

D03/K/L resolves exact build and dependency pins at M03. D04/N/P/L resolves endpoint, filter, replay clock and pace at source/file verification. D05–D08/L and affected owners resolve wire/time, windows/output and input boundaries at M02/M04 as applicable. D09/K/L resolves ports, retention, cache/queue/timeout and storage measurement at M03/M05 and component trials. D12/D13/L and affected owners resolve isolated state, retry/evidence cuts and output path acceptance before the affected tests. Record the actual effective values and SHA with evidence.
