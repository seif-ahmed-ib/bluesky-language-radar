<h1 align="center">Bluesky Language Radar</h1>

<p align="center">
  <strong>Real-time language analytics from Bluesky Jetstream</strong>
</p>
<p align="center">
  Two ingestion modes · One shared streaming pipeline · Event-time language statistics
</p>
<p align="center">
  <sub>ACADEMIC BIG DATA &nbsp; / &nbsp; PROJECT 2 &nbsp; / &nbsp; IN DEVELOPMENT</sub>
</p>

<table align="center">
  <thead>
    <tr>
      <th align="center">Apache NiFi</th>
      <th align="center">Apache Kafka</th>
      <th align="center">Apache Spark</th>
      <th align="center">Python</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td align="center"><code>1.28.1</code></td>
      <td align="center"><code>4.2.2</code></td>
      <td align="center"><code>4.2.1</code></td>
      <td align="center"><code>3.12.3</code></td>
    </tr>
    <tr>
      <td align="center">Ingestion A</td>
      <td align="center">Message bus</td>
      <td align="center">Stream processing</td>
      <td align="center">Ingestion B</td>
    </tr>
  </tbody>
</table>

<p align="center">
  <a href="#overview">Overview</a> &nbsp;·&nbsp;
  <a href="#architecture">Architecture</a> &nbsp;·&nbsp;
  <a href="#wire-contract">Data Contract</a> &nbsp;·&nbsp;
  <a href="#quick-start">Quick Start</a> &nbsp;·&nbsp;
  <a href="#team">Team</a> &nbsp;·&nbsp;
  <a href="#documentation">Docs</a>
</p>

---

## Overview

Bluesky Language Radar is a streaming data engineering project that measures the language tags declared on Bluesky posts. Its goal is to turn eligible Jetstream events into readable per-language counts and percentages by event-time window.

The planned design pairs two interchangeable ingestion paths with a shared downstream contract. Each path is intended to validate input, normalize tags and keep duplicate-detection identity private at ingress. Spark's aggregation counts one contribution per distinct language tag on each accepted post under the working design. See the implementation status and pending acceptance below.

## Architecture

```mermaid
flowchart TB
    Input["INPUT SOURCES<br/>Bluesky Jetstream · live<br/>Recorded replay · manual input file"]
    A["MODE A · APACHE NiFi<br/>Validate and normalize<br/>DetectDuplicate"]
    B["MODE B · PYTHON PRODUCER<br/>Validate and normalize<br/>Bounded deduplication"]
    K["SHARED APACHE KAFKA<br/>Four-field JSON v1 · null key<br/>One local broker · one partition"]
    S["SHARED SPARK STRUCTURED STREAMING<br/>Parse and validate · event-time windows<br/>Language counts and per-post shares"]
    O["CONSOLE OUTPUT<br/>Counts and percentages"]
    C["LOCAL CHECKPOINT<br/>Offsets and processing state"]

    Input --> A
    Input --> B
    A --> K
    B --> K
    K --> S
    S --> O
    S -.-> C

    classDef source fill:#17365b,stroke:#60a5fa,stroke-width:2px,color:#ffffff;
    classDef nifi fill:#103b3e,stroke:#2dd4bf,stroke-width:2px,color:#ffffff;
    classDef python fill:#493917,stroke:#facc15,stroke-width:2px,color:#ffffff;
    classDef kafka fill:#342552,stroke:#c4b5fd,stroke-width:2px,color:#ffffff;
    classDef spark fill:#512e1d,stroke:#fb923c,stroke-width:2px,color:#ffffff;
    classDef output fill:#164333,stroke:#4ade80,stroke-width:2px,color:#ffffff;
    classDef state fill:#334155,stroke:#94a3b8,stroke-width:2px,color:#ffffff;
    class Input source;
    class A nifi;
    class B python;
    class K kafka;
    class S spark;
    class O output;
    class C state;
```

**Reading the diagram:** Mode A and Mode B are alternatives, not two simultaneous live producers. Both publish the same wire contract to Kafka. Spark maintains its local checkpoint separately from the visible console output.

The diagram shows the target architecture and working contract draft, not an assertion that both ingestion paths have been implemented or accepted. One live producer and one manual inbox reader run at a time. Live mode uses the shared `bluesky-languages` topic and a compatible checkpoint across a controlled handover. Replay and tests use isolated profiles and state. Spark uses one aggregation per running profile and leaves identity-based deduplication to the ingestion paths. The demo uses preliminary Complete output and a separate Append watermark test. Genuine handling requires privacy and source clearance. [Architecture details](docs/architecture/ARCHITECTURE.md) · [C01–C06 contracts](docs/integration/INTEGRATION_CONTRACT.md)

## Features and implementation status

| Capability | Current evidence |
|---|---|
| Local Kafka broker and topic | Seif reported successful startup, topic creation, synthetic publication and consumption. |
| Kafka → Spark Structured Streaming | Seif reported a passing synthetic smoke test with one input record, two language contributions, correct per-post percentages and checkpoint creation. |
| NiFi service | Seif reported successful NiFi startup and authenticated UI access. The full NiFi ingestion path remains unverified. |
| Python alternative | The shared contract and ownership are documented. Full Python ingestion remains unverified. |
| Manual input and genuine replay | Shared ready-file and replay contracts, synthetic vectors and acceptance criteria are documented. Live manual input and end-to-end genuine replay remain unverified. |
| Genuine Bluesky pilot and recovery | The genuine Live Pilot, same-checkpoint recovery and combined academic demonstration remain pending. |

## Integration milestones with evidence

These checkpoints summarize **leader-supplied runtime evidence**. Codex did not execute or independently reproduce these tests. The evidence does not establish formal milestone closure.

| Roadmap checkpoint | Evidence confirmed by the project leader |
|---|---|
| M03 · Local environment | Ubuntu 24.04.5 LTS on WSL2, the versions listed below, and local NiFi service/UI access. |
| M05 · Synthetic integration slice | Kafka startup and test topic publish/consume, then one synthetic Kafka record through Spark to counts and percentages with a local checkpoint. |

M04 still requires the ten-minute genuine source smoke and the first authorized Live Pilot evidence. M06/M07 extend the shared slice through NiFi and Python. M10/M11 are full-path acceptance. Formal status and acceptance criteria live in the [execution overlay](docs/progress/PROJECT_STATUS.md#execution-overlay-m00m14) and [test gates](docs/progress/TEST_PLAN.md#quality-gates-af).

## Wire contract

One UTF-8 JSON object per Kafka message with a null key under the working C02 design. This synthetic example shows all four required fields.

```json
{
  "schema_version": 1,
  "event_time_us": 1796774400000000,
  "languages": ["ar", "en"],
  "source_mode": "manual"
}
```

`event_time_us` is UTC epoch microseconds. `languages` contains one to three distinct normalized primary tags. The adapter assigns `source_mode` as `live`, `recorded`, or `manual`. Kafka messages carry no post identity or text. With the working per-post denominator, this record contributes one count and 100% to each language in its window when it is the only accepted post. Multilingual shares can sum above 100%. [Data contract](docs/integration/C01_DATA_CONTRACT.md) · [JSON Schema](docs/integration/data.schema.json)

## Repository structure

```text
.
├── config/                 # Shared example configuration
├── data/samples/           # Sample-data directory
├── docs/                   # Architecture, decisions, contracts, evidence plans, team docs
├── kafka/                  # Broker configuration and script directories
├── nifi/                   # Flow and documentation directories
├── producer/src/           # Python producer source directory
├── spark/src/              # Spark application source directory
├── scripts/                # Linux and Windows launcher directories
├── tests/                  # C01/integration fixtures and component test directories
├── screenshots/            # Sanitized evidence directory
├── presentation/           # Presentation directory
├── submission/             # Submission directory
└── reviews/                # Privacy policy for external review reports
```

The tracked checkout contains planning documents, configuration examples, synthetic vectors and implementation scaffolding. The NiFi flow, Python/Spark applications and project launchers are not shipped in this checkout.

## Environment prerequisites

The following versions describe Seif's local verification environment. Use the [compatibility matrix](docs/environment/COMPATIBILITY_MATRIX.md) and [decision log](docs/decisions/DECISION_LOG.md) for approved setup and open gates.

| Component | Leader-reported version or configuration |
|---|---|
| Host | Ubuntu 24.04.5 LTS under WSL2 |
| Kafka and Spark Java | OpenJDK 21.0.13.1 |
| NiFi compatibility test | Apache NiFi 1.28.1 with OpenJDK 11.0.33.1. The course exception remains open. |
| Broker | Apache Kafka 4.2.2, local KRaft setup |
| Streaming | Apache Spark 4.2.1, Scala 2.13.18, bundled Hadoop Client 3.5.0 |
| Python | 3.12.3 |

Use the approved per-process Java and local configuration. Preserve the existing Windows Java, Python and Spark setup. Kafka CLI examples assume a configured loopback broker at `localhost:9092`, the matching Linux distribution tools, and an approved isolated test profile. The Spark package coordinate is `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1`.

## Quick start

### Run the synthetic Kafka smoke check

Use your approved local Kafka 4.2.2 installation. The commands below use the documented Kafka CLI for the capabilities reported above. They are an isolated smoke example. Use initialized KRaft storage and the owner-approved broker configuration. Never format storage as part of startup or restart. [Apache Kafka 4.2 quick start](https://kafka.apache.org/42/getting-started/quickstart/)

The following Bash examples run inside Ubuntu, not directly at the Windows CMD prompt. Open Ubuntu from CMD using `wsl -d Ubuntu-24.04` (or the documented distribution name on your machine). Use Java 21 for Kafka and Spark, and the local Java 11 compatibility-test setting for NiFi; the latter remains subject to course acceptance.

If your local broker is stopped, run this from the Kafka installation directory in that Ubuntu shell. Set `JAVA_HOME` to your verified Java 21 installation and `KAFKA_CONFIG` to the approved local properties file first. These examples are reference commands, not a separately verified setup script.

```bash
bin/kafka-server-start.sh "${KAFKA_CONFIG:?Set KAFKA_CONFIG to the approved local properties file}"
```

From a second CMD window, enter Ubuntu in the same way, set `JAVA_HOME` to your verified Java 21 installation, and navigate to the Kafka installation directory. Create a fresh test topic, publish one synthetic record using the C01 example below, and observe it in the console consumer. This checks Kafka transport, not complete C01 semantic validation. Stop the consumer with Ctrl+C.

```bash
bootstrap=localhost:9092
topic="bluesky-languages-test-$(date -u +%Y%m%dT%H%M%S%N)"
bin/kafka-topics.sh --bootstrap-server "$bootstrap" --create \
  --topic "$topic" --partitions 1 --replication-factor 1
bin/kafka-topics.sh --bootstrap-server "$bootstrap" --describe --topic "$topic"

printf '%s\n' \
  '{"schema_version":1,"event_time_us":1796774400000000,"languages":["ar","en"],"source_mode":"manual"}' |
  bin/kafka-console-producer.sh --bootstrap-server "$bootstrap" --topic "$topic"

bin/kafka-console-consumer.sh --bootstrap-server "$bootstrap" \
  --topic "$topic" --from-beginning
```

### Continue with the local Spark and NiFi checks

- **Spark** · Reproduce the leader's local smoke experiment with the exact connector listed above, the isolated test topic, and a fresh local test checkpoint. The reported experiment used an interactive PySpark shell; the reproducible project smoke job still needs to be added by the team. Set `startingOffsets=earliest` for a new query reading the published fixture. The expected result is one post, one contribution each for `ar` and `en`, and a checkpoint. The smoke job and its exact invocation are not tracked here. [Spark 4.2.1 Kafka integration guide](https://spark.apache.org/docs/4.2.1/streaming/structured-streaming-kafka-integration.html)
- **NiFi** · Use the locally configured NiFi installation with the approved per-process Java setting for the UI check. Run `bin/nifi.sh status` from the installation directory to check an existing local instance. Service startup and login are the extent of the reported NiFi evidence. [NiFi 1.28.1 administration guide](https://github.com/apache/nifi/blob/rel/nifi-1.28.1/nifi-docs/src/main/asciidoc/administration-guide.adoc) · [Demo runbook](docs/team/DEMO_RUNBOOK.md)

## Team

| Member | GitHub | Responsibility |
|---|---|---|
| Seif | [@seif-ahmed-ib](https://github.com/seif-ahmed-ib) | Team lead and sole final approver; shared contracts, integration, QA and setup support |
| Mohamed | [@Eng-mohamed33](https://github.com/Eng-mohamed33) | NiFi flow, source validation, private dedup and publication evidence |
| Omar | [@OmarTechExplorer](https://github.com/OmarTechExplorer) | Kafka and infrastructure, Python ingestion, shared manual input and launchers |
| Mostafa | [@mostafaelzoghby130-bit](https://github.com/mostafaelzoghby130-bit) | Spark parsing, windows and percentages, checkpoint and output evidence |

Omar covers both Kafka/infrastructure and Python/manual input within the four-person team. GitHub invitations have been sent to all three collaborators; acceptance and actual access were not yet confirmed at the time of this update (2026-12-11). [Team assignments](docs/team/TEAM_ASSIGNMENTS.md) · [Work packages](docs/team/work-packages/README.md)

## Documentation

| Topic | Reference |
|---|---|
| Scope and acceptance | [Requirements](docs/requirements/MASTER_REQUIREMENTS.md) · [Traceability](docs/requirements/TRACEABILITY_MATRIX.md) · [Test plan](docs/progress/TEST_PLAN.md) |
| Architecture and interfaces | [Architecture](docs/architecture/ARCHITECTURE.md) · [Integration index](docs/integration/INTEGRATION_CONTRACT.md) · [Manual and replay inputs](docs/integration/FILE_INTERFACE.md) |
| Runtime and decisions | [Compatibility matrix](docs/environment/COMPATIBILITY_MATRIX.md) · [Example config](config/project.example.json) · [Decision log](docs/decisions/DECISION_LOG.md) |
| Roadmap and risk | [Project status](docs/progress/PROJECT_STATUS.md) · [Execution overlay and risk register](docs/progress/PROJECT_STATUS.md#execution-overlay-m00m14) |
| Team and demo | [Work packages](docs/team/work-packages/README.md) · [Demo runbook](docs/team/DEMO_RUNBOOK.md) · [Viva guide](docs/team/VIVA_GUIDE.md) |

### Document authority

1. Official course requirements and confirmed TA clarifications govern academic acceptance.
2. Seif's recorded approvals and approved C01–C06 contracts govern engineering decisions. Use the decision log for pending items and the integration index to locate the current specs.
3. The [execution overlay](docs/progress/PROJECT_STATUS.md#execution-overlay-m00m14), [gates A–F](docs/progress/TEST_PLAN.md#quality-gates-af), and [shared Definition of Done](docs/team/work-packages/README.md#shared-definition-of-done) form the controlling execution addendum to the [four-member Handbook v1.2](docs/team/Bluesky_Language_Radar_Team_Handbook_Compact_v1.2_4_Members.pdf). The PDF retains role and course context. Its older technical instructions are historical.

## Engineering execution

### Contributing and engineering guardrails

- Work on assigned feature branches and open PRs against the accepted base. Record the tested SHA, affected interfaces, expected and actual results, and sanitized evidence. Seif reviews the exact head and alone approves merges. Direct pushes to `main` and force pushes are prohibited.
- Keep the implementation simple. Verify adjacent interfaces, integrate both paths early and rerun affected end-to-end checks after each feature group. Resolve a failed integrated smoke before expanding scope.
- Prioritize academic requirements. Use affected-owner review for contract changes and defer optional enhancements until core acceptance and Seif's approval.
- Keep the repository private. Keep credentials, personal identifiers, raw posts, captures, local state and private AI reports out of Git. Review staged changes and exports for exposure. Keep original course material local unless sharing is approved. Preserve the full-repository audit requirement at each milestone.

[Contribution workflow](CONTRIBUTING.md) · [Agent instructions](AGENTS.md) · [Engineering policy and complexity filter](docs/decisions/DECISION_LOG.md#engineering-policy--approved)

## Limitations and pending acceptance

- Both full ingestion paths, the genuine Live Pilot and ten-minute source smoke, live manual attribution, and genuine offline replay still need evidence.
- Checkpoint creation was reported. Same-checkpoint restart, isolated reset, handover, failure recovery and watermark acceptance still need dedicated tests. Independent ingress caches can leave residual repeats during handover.
- Privacy and source-use clearance, the NiFi Java exception, the per-post percentage interpretation, output acceptance, and final TA submission requirements remain open.
- Participant access, M00 source reconciliation and formal M00/M01 closure remain open in the project status. This README records a reported local smoke test while the full project remains in development.
