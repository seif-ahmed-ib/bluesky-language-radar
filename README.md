# Bluesky Language Radar
University Project 2 — real-time language analytics on genuine Bluesky Jetstream post events.

## Start here
Start with the [M02 contract index](docs/integration/INTEGRATION_CONTRACT.md), [decision log](docs/decisions/DECISION_LOG.md), [team assignments](docs/team/TEAM_ASSIGNMENTS.md) and [project status](docs/progress/PROJECT_STATUS.md). M02 documentation is in review. The foundation was merged through PR #1, and M00 source reconciliation and M00/M01 closure remain open.

## Document authority

1. The official course requirements and confirmed TA clarifications govern academic acceptance. The [traceability matrix](docs/requirements/TRACEABILITY_MATRIX.md) distinguishes confirmed requirements from working interpretations.
2. Seif's recorded approvals and approved contracts govern team decisions. Follow the decision log for status. M02 working selections guide review and reversible preparation while affected-owner review and Seif's approval remain pending.
3. Use the linked C01–C06 details, schema and file interface for M02 technical review. The [four-member Handbook v1.2](docs/team/Bluesky_Language_Radar_Team_Handbook_Compact_v1.2_4_Members.pdf) continues to cover general roles and course context. Its older contract, dedup, manual-interface, Spark query and test guidance is superseded for M02 planning only. The PDF remains a historical snapshot of those sections.
4. Work packages and demo notes summarize the contracts. Older proposals and private reviews provide background evidence.

## Architecture
A: Jetstream / genuine recorded / manual → NiFi with private DetectDuplicate → Kafka → Spark → console.
B: Jetstream / genuine recorded / manual → Python with equivalent private dedup → same Kafka/Spark → console. One live producer at a time. Kafka carries four-field v1 records without identity or post text. Manual submissions use the shared ready-file interface. Genuine capture and live identity processing require privacy clearance. Spark has one aggregation per running profile and no identity-based dedup.

## Working targets (not frozen)
Ubuntu 24.04 WSL2; JDK 21 for Kafka/Spark; JDK 11 for NiFi pending TA exception; NiFi 1.28.1; Kafka 4.2.2 KRaft; Spark/PySpark 4.2.1, Scala 2.13; distro Python 3.12. See [compatibility](docs/environment/COMPATIBILITY_MATRIX.md). M03 must verify exact builds, dependencies and runtime. Keep existing Windows Java/Python/Spark unchanged. No new runtime install is certified by this repository.

## Work now
Use feature branches and PRs. Only Seif approves and merges. Reversible scaffolding may start; freeze interfaces at M02, runtime at M03, source extraction at M04, broker-dependent integration at M05. See [draft contracts](docs/integration/INTEGRATION_CONTRACT.md) and [tests](docs/progress/TEST_PLAN.md). Setup/startup commands and five-window runbook will be implemented by owners at the relevant gates; do not assume launchers exist.

## Security and submission
Public repository planned, pending release clearance and final verification. No tokens, credentials, raw stream captures, personal identifiers, binaries, runtime checkpoints or logs in Git. Review staged content and exported flows/screenshots. See CONTRIBUTING.md and AGENTS.md. Academic source files stay local unless sharing permission is confirmed.

## Team work packages
See [Team Work Packages v1.0](docs/team/work-packages/README.md) for role responsibilities, implementation gates, tests and acceptance criteria.

## Engineering execution

Use [the execution overlay and risk register](docs/progress/PROJECT_STATUS.md#execution-overlay-m00m14), [quality gates and acceptance](docs/progress/TEST_PLAN.md#quality-gates-af), and [shared Definition of Done](docs/team/work-packages/README.md#shared-definition-of-done) as the controlling text addendum to Handbook v1.2. Prove a thin shared Kafka/Spark slice and both ingestion modes early. A genuine Live Pilot is mandatory under the approved privacy/source boundary, with full acceptance later. The original handbook PDF remains available. Use the existing configuration, compatibility matrix and decision log. Academic work and required regression precede optional features.
