# Bluesky Language Radar
University Project 2 — real-time language analytics on genuine Bluesky Jetstream post events.

## Start here
Read [the four-member handbook v1.2](docs/team/Bluesky_Language_Radar_Team_Handbook_Compact_v1.2_4_Members.pdf), [team assignments](docs/team/TEAM_ASSIGNMENTS.md), [decisions](docs/decisions/DECISION_LOG.md), and [status](docs/progress/PROJECT_STATUS.md). The handbook is the working baseline, not a runtime certification. Current milestone: M01. Retrospective repository review completed. Foundation merged through PR #1. M00 source reconciliation and M00/M01 closure remain open.

## Architecture
A: Jetstream / recorded / manual → NiFi → Kafka → Spark Structured Streaming → console.
B: Jetstream / recorded / manual → Python → same Kafka/Spark → console. Only one live producer at a time. Real recorded data must be minimized and local; manual fixtures are explicitly labelled. Never publish identifiers or text.

## Working targets (not frozen)
Ubuntu 24.04 WSL2; JDK 21 for Kafka/Spark; JDK 11 for NiFi pending TA exception; NiFi 1.28.1; Kafka 4.2.2 KRaft; Spark/PySpark 4.2.1, Scala 2.13; distro Python 3.12. See [compatibility](docs/environment/COMPATIBILITY_MATRIX.md). M03 must verify exact builds, dependencies and runtime. Keep existing Windows Java/Python/Spark unchanged. No new runtime install is certified by this repository.

## Work now
Use feature branches and PRs. Only Seif approves and merges. Reversible scaffolding may start; freeze interfaces at M02, runtime at M03, source extraction at M04, broker-dependent integration at M05. See [draft contracts](docs/integration/INTEGRATION_CONTRACT.md) and [tests](docs/progress/TEST_PLAN.md). Setup/startup commands and five-window runbook will be implemented by owners at the relevant gates; do not assume launchers exist.

## Security and submission
Public repository planned, pending release clearance and final verification. No tokens, credentials, raw stream captures, personal identifiers, binaries, runtime checkpoints or logs in Git. Review staged content and exported flows/screenshots. See CONTRIBUTING.md and AGENTS.md. Academic source files stay local unless sharing permission is confirmed.

## Team work packages
See [Team Work Packages v1.0](docs/team/work-packages/README.md) for role responsibilities, implementation gates, tests and acceptance criteria.
