# C01–C06 — M02 contract index

Status: selected working design for review. Seif owns the shared contract and approves the freeze after N/P/K/S review. See the [decision log](../decisions/DECISION_LOG.md) for approval status and [README authority rules](../../README.md#document-authority) for precedence.

| Contract | Working specification | Summary |
|---|---|---|
| C01 Data | [Wire contract](C01_DATA_CONTRACT.md) · [JSON Schema](data.schema.json) | Exactly four Kafka fields, version 1. Strict lexical and clock validation in addition to structural validation. |
| C02 Kafka | [C02](C02_C06_CONTRACTS.md#c02--kafka-kl-nps-review) | One local broker, one partition, null key, shared live topic, separate replay/test state and bounded publishing. |
| C03 NiFi | [C03](C02_C06_CONTRACTS.md#c03--nifi-n-pkl-review) | Eligible records pass private DetectDuplicate before publishing. Failures after admission retry downstream of dedup. |
| C04 Python | [C04](C02_C06_CONTRACTS.md#c04--python-manual-input-genuine-replay-p-nkl-review) · [File interface](FILE_INTERFACE.md) | Equivalent bounded private dedup, common manual ready-file handoff, live and genuine replay. |
| C05 Spark | [C05](C02_C06_CONTRACTS.md#c05--spark-s-lknp-review) | Shared aggregate, per-post shares, no downstream identity or dedup, bounded Complete demo and separate Append test. |
| C06 Integration | [C06](C02_C06_CONTRACTS.md#c06--handoffs-reconciliation-and-recovery-l-all-review) | Owners, evidence cuts, compatible restart, isolated reset and explicit delivery uncertainty. |

I01 is the N/P-to-Kafka wire handoff. I02 and I03 are the manual and recorded input interfaces. Keep the schema, contract text and [test plan](../progress/TEST_PLAN.md) in sync through affected-owner review. D01–D14 remain open where approval or evidence is missing. Runtime and genuine-source gates remain in force.
