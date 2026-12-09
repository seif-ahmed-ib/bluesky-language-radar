# Working compatibility matrix — NOT FROZEN
| Component | Working target | Gate |
|---|---|---|
| Ubuntu WSL2 | 24.04 LTS (Seif WSL 3.0.5 observed) | other machines unverified |
| JDK | 21 Kafka/Spark; 11 NiFi proposed exception | D02/D03 |
| NiFi | 1.28.1 (academic) | D02 and runtime |
| Kafka | 4.2.2 KRaft / Scala 2.13 distribution | verify artifact + interoperability |
| Spark/PySpark | 4.2.1 / Scala 2.13 | verify artifact and bundled JARs |
| Hadoop | bundled client JARs; target Hadoop 3.5; no Winutils in Linux | inspect actual jars |
| Python | Ubuntu distro 3.12, project venv | exact apt build pending |
| Dependencies | websockets 15.0.1; confluent-kafka 2.12.2 or 2.16.2 candidate | wheel and pin pending |
| Connector | org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 | resolve and actual offline consume |

Loopback ports proposed: Kafka 9092, controller 9093, NiFi HTTPS 8443, Spark UI 4040; outbound WSS 443. Verify paths per machine, checksums, actual Java per process, venv, Scala/Hadoop JARs and legacy before/after. Do not change Windows global environment or reuse unverified Winutils. No new runtime test performed.

M02 adds verification of the bundled NiFi DetectDuplicate/cache services and possible bundled HMAC scripting path, actual service bind and safe key handling, and effective retry/idempotence behavior with both Kafka clients. Keep D02 open until the TA confirms the Java exception. Verify Spark Complete demo and separate Append test on the exact approved build. These are verification targets and introduce no version or dependency changes.
