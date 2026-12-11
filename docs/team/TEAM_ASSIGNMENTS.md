# Four-member assignments — Handbook v1.2
Confirmed team size: four including Seif. Actual collaborator usernames pending. K/P are two roles of ONE member, not separate people.

| Member | Role | Branch | Owned paths |
|---|---|---|---|
| 1 Seif (L) | Leader, integration, QA | feat/integration | README, AGENTS, config, shared docs/contracts/vectors, integration/fallback tests, reviews, presentation/submission |
| 2 (N) | NiFi | feat/nifi-flow | nifi/flows, nifi/documentation |
| 3 (K/P) | Kafka/infrastructure and Python/manual input | feat/kafka-setup; feat/python-producer | kafka/, scripts/, docs/environment/, producer/, requirements.txt, tests/producer/, tests/manual_input/, FILE_INTERFACE.md |
| 4 (S) | Spark | feat/spark-streaming | spark/src, tests/spark |

L supports K/P on environment setup and integration/QA. L owns shared contract/schema and vectors; N/P/S review, K reviews config. P edits file interface with N/L review. K edits launchers and runtime config. Each owner tests their own component and supplies evidence. See the [work packages](work-packages/README.md) and [M02 contracts](../integration/INTEGRATION_CONTRACT.md) for current tasks, tests and acceptance. Handbook pp. 5–9 retain general role context. Work may start on reversible scaffolds now; no interface freeze or actual integration before the gates. Every member learns the entire pipeline for viva.

## Configuration ownership
L owns the shared configuration example, schema and integration contracts.
K reviews shared configuration and owns runtime configuration and launchers.
N, P and S review settings affecting their components.
Effective machine-specific paths and secrets remain local.
Live, replay and test profiles require distinct approved settings and checkpoint paths.
The current example configuration is a draft, not a universal launcher configuration.
