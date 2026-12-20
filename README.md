<p align="center">
  <sub>BIG DATA &nbsp;·&nbsp; PROJECT 02 &nbsp;·&nbsp; SYNTHETIC E2E VERIFIED</sub>
</p>

<h1 align="center">Bluesky Language Radar</h1>

For the viva, use the [five-CMD rehearsal](docs/team/ACADEMIC_DEMO.md). The [input](input/README.md), [output](output/README.md) and [checkpoint](checkpoints/README.md) guides show how to inspect the real run directories.

<p align="center">
  <strong>Real-time language analytics from Bluesky Jetstream</strong><br />
  Two ingestion modes. One shared streaming pipeline.
</p>

<p align="center">
  <img alt="Apache NiFi 1.28.1" src="https://img.shields.io/badge/NiFi-1.28.1-287F92?style=for-the-badge&amp;logo=apachenifi&amp;logoColor=white" />
  <img alt="Python 3.12.3" src="https://img.shields.io/badge/Python-3.12.3-3776AB?style=for-the-badge&amp;logo=python&amp;logoColor=white" />
  <img alt="Apache Kafka 4.2.2" src="https://img.shields.io/badge/Kafka-4.2.2-414A59?style=for-the-badge&amp;logo=apachekafka&amp;logoColor=white" />
  <img alt="Apache Spark 4.2.1" src="https://img.shields.io/badge/Spark-4.2.1-B94A16?style=for-the-badge&amp;logo=apachespark&amp;logoColor=white" />
</p>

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

Both ingestion paths validate and normalize language tags, then deduplicate with private identities at ingress. Spark computes one contribution per distinct language tag on each accepted post.

The optional local dashboard displays Spark’s existing aggregates and includes an offline synthetic demo. [Dashboard setup and CMD launch](dashboard/README.md)

## Architecture

```mermaid
flowchart TB
    Input["Loopback WebSocket · synthetic I03 replay · I02 manual input"]
    Live["Approved public Jetstream · bounded Mode B pilot"]
    A["MODE A · APACHE NiFi<br/>Validate and normalize<br/>DetectDuplicate"]
    B["MODE B · PYTHON PRODUCER<br/>Validate and normalize<br/>Bounded deduplication"]
    K["SHARED APACHE KAFKA<br/>Four-field JSON v1 · null key<br/>One local broker · one partition"]
    S["SHARED SPARK STRUCTURED STREAMING<br/>Parse and validate · event-time windows<br/>Language counts and per-post shares"]
    O["CONSOLE OUTPUT<br/>Counts and percentages"]
    C["LOCAL CHECKPOINT<br/>Offsets and processing state"]

    Input --> A
    Input --> B
    Live --> B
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
    class Live source;
    class A nifi;
    class B python;
    class K kafka;
    class S spark;
    class O output;
    class C state;
```

Run one publisher and one manual inbox reader per lane. Mode A uses the merged NiFi flow with `DetectDuplicate` behind a guarded mutual TLS cache. Mode B uses the Python producer and its own bounded cache. Both publish C01 JSON to Kafka. Spark validates the wire records and uses 60-second UTC event-time windows, a 120-second watermark and a 5-second processing trigger. Complete output shows preliminary counts and per-post shares. A separate Append test verifies watermark finalization. [Architecture details](docs/architecture/ARCHITECTURE.md) · [C01–C06 contracts](docs/integration/INTEGRATION_CONTRACT.md)

## Implementation status

The merged synthetic integration campaign passed at commit `9cba1f34d7f93d0cc166cf2e2bb9262161fab9bc` on Ubuntu 24.04 under WSL2.

| Capability | Verified synthetic evidence |
|---|---|
| Kafka and Spark | Kafka readback and partition offsets matched the fixture. Spark used the cached Kafka connector and produced the expected UTC counts and shares. |
| Mode A and Mode B | The imported NiFi flow and Python mock session both ran through Kafka and Spark. Each accepted three posts in the clean fixture, with two contributions each for `ar` and `en` (66.67% each). |
| Manual input and replay | The shared CLI produced attributable manual records during synthetic intake. Each adapter replayed the other's minimized synthetic capture. |
| Watermark and recovery | The campaign exercised Append finalization and late-data dropping, a compatible checkpoint restart, a controlled handover, backpressure and selected failure and retry cases. |

The bounded genuine Mode B pilot passed on `ca61611ccc6aac74615e4df7a8d9c68ddcd90c15`, with 24,151 Kafka acknowledgements and the same Spark end offset. Both manual submissions and a same-checkpoint Spark restart were verified. Phase 2 verified genuine minimized recorded fallback through NiFi and Python at `750e7eced7c8282f21013f1d1544a42d0c070ab8`. Each adapter acknowledged 1,000 records, and both cuts matched the independent Spark counts and percentages. The December 20 genuine Mode A run recorded 600.017 monotonic seconds and reconciled 15,587 records at Kafka `[25032,40619)`. Formal academic approval remains pending. [Phase 1 results](docs/progress/PROJECT_STATUS.md#phase-1--bounded-genuine-mode-b-pilot) · [Phase 2 results](docs/progress/PROJECT_STATUS.md#phase-2--genuine-minimized-capture-and-recorded-replay) · [Test gates](docs/progress/TEST_PLAN.md#quality-gates-af)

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

## Tracked entrypoints

| Stage | Start here |
|---|---|
| Kafka | [Local KRaft launcher](kafka/scripts/local_kafka.py) and [Kafka setup](docs/environment/KAFKA_LOCAL.md) |
| Mode A | [NiFi flow export](nifi/flows/mode-a-backup.json) and [NiFi operator guide](nifi/documentation/README.md) |
| Mode B and manual input | [Python producer](producer/src/producer.py), [manual CLI](producer/src/manual_input.py) and [Python operator guide](producer/README.md) |
| Spark | [Structured Streaming application](spark/src/main.py) and [Spark operator guide](spark/README.md) |

## Quick start

Use the [Windows CMD quick start](docs/team/QUICK_START.md) for the separately authorized genuine Mode A demonstration. Use the [five-CMD synthetic demonstration](docs/team/DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration) to rehearse either mode with fresh synthetic topics, inboxes and checkpoints. The [compatibility matrix](docs/environment/COMPATIBILITY_MATRIX.md) lists the tested stack and open version gates. Mode A also requires the [NiFi cache security preflight](nifi/documentation/README.md#cache-network-guard-and-mutual-tls).

## Team

| Member | GitHub | Responsibility |
|---|---|---|
| Seif | [@seif-ahmed-ib](https://github.com/seif-ahmed-ib) | Team lead and sole final approver; shared contracts, integration, QA and setup support |
| Mohamed | [@Eng-mohamed33](https://github.com/Eng-mohamed33) | NiFi flow, source validation, private dedup and publication evidence |
| Omar | [@OmarTechExplorer](https://github.com/OmarTechExplorer) | Kafka and infrastructure, Python ingestion, shared manual input and launchers |
| Mostafa | [@mostafaelzoghby130-bit](https://github.com/mostafaelzoghby130-bit) | Spark parsing, windows and percentages, checkpoint and output evidence |

Omar covers both Kafka/infrastructure and Python/manual input within the four-person team. [Team assignments](docs/team/TEAM_ASSIGNMENTS.md) · [Work packages](docs/team/work-packages/README.md)

## Documentation

| Topic | Reference |
|---|---|
| Scope and acceptance | [Requirements](docs/requirements/MASTER_REQUIREMENTS.md) · [Traceability](docs/requirements/TRACEABILITY_MATRIX.md) · [Test plan](docs/progress/TEST_PLAN.md) |
| Architecture and interfaces | [Architecture](docs/architecture/ARCHITECTURE.md) · [Integration index](docs/integration/INTEGRATION_CONTRACT.md) · [Manual and replay inputs](docs/integration/FILE_INTERFACE.md) |
| Runtime and decisions | [Compatibility matrix](docs/environment/COMPATIBILITY_MATRIX.md) · [Example config](config/project.example.json) · [Decision log](docs/decisions/DECISION_LOG.md) |
| Roadmap and risk | [Project status](docs/progress/PROJECT_STATUS.md) · [Execution overlay and risk register](docs/progress/PROJECT_STATUS.md#execution-overlay-m00m14) |
| Team and demo | [Final delivery and handover](docs/team/FINAL_DELIVERY.md) · [Viva cheat sheet](docs/team/DEMO_CHEAT_SHEET.md) · [Six-CMD live acceptance](docs/team/LIVE_ACCEPTANCE.md) · [Synthetic runbook](docs/team/DEMO_RUNBOOK.md) · [Work packages](docs/team/work-packages/README.md) · [Viva guide](docs/team/VIVA_GUIDE.md) |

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

## Genuine-data and academic acceptance

The completed Mode B approval covered one bounded session. Keep genuine ingestion, capture and replay disabled until Seif records the relevant approval for the next operation. [Decision log](docs/decisions/DECISION_LOG.md#open-decisions--m02-working-design)

| Decision | Remaining approval or evidence |
|---|---|
| D04 | Python receive-only source observation and the bounded Mode B publishing pilot passed. Direct verified NiFi WSS remains blocked. Genuine reconnect and source-gap recovery were outside the one-connection pilot. |
| D08 | The Mode B pilot used an owner-only HMAC key, restricted Kafka storage and the approved retention for that session. Genuine capture, artifact approval and each genuine replay require separate decisions. NiFi repository and provenance exposure remain to be assessed for genuine Mode A. |
| D05, D12, D13 | The Mode B run reconciled the Kafka/Spark cut, concurrent manual inputs, compatible Spark restart and graceful drain. Remaining work includes owner sign-off, genuine A/B evidence, unresolved failure cases and submission packaging. |
| D01, D03, D09 | Complete independent Windows/WSL setup, legacy comparison, exact artifact and offline connector verification, and resource, cache, retention and soak evidence. |
| D02 | Confirm the TA's Java 11 exception for NiFi. Seif approved Java 11 for NiFi and Java 21 for Kafka/Spark for technical execution. |
| D06, D07 | Confirm the per-post percentage interpretation, console and output acceptance, preliminary Complete demonstration and separate Append evidence. |
| D10, D11, D14 | Confirm Week 12 ingress dedup scope and team owner verification, five-CMD roles, submission channel/date, checkpoint and cover-sheet contents, backup evidence and the working MVP design. Complete the rehearsal and member-led viva. |

See the [requirements and rubric](docs/requirements/MASTER_REQUIREMENTS.md), including genuine fallback and the six official tests. Formal milestone closure and submission require owner evidence and Seif's approval.
