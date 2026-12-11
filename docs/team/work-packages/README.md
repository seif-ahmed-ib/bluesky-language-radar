# Team work packages — v1.0 (planning baseline)

Date: 2026-12-06. Project 2 — Bluesky Language Radar. Foundation merged by PR #1 at `a70ff01e75aab38e171a0d77a1e1bc085d88c6a7` (reviewed head `fa53c9764860deaebaa90594ca8415e945bbf5ab`). This is a proposed execution handoff, not proof of an installed or working pipeline. Names, invitations and final task acceptance are pending. No project runtime tests have been run. M00 and M01 remain open.

## Four people, five packages

| Person / role | Package | Branch | First safe work |
|---|---|---|---|
| 1 — Seif (L) | [WP01 — Integration and QA](WP01_LEADER.md) | `feat/integration` | Resolve decisions and prepare shared fixtures, handoffs and review workflow |
| 2 — N | [WP02 — NiFi](WP02_NIFI.md) | `feat/nifi-flow` | Flow design, learning and test checklist |
| 3 — K/P (one person) | [WP03 — Kafka and infrastructure](WP03_KAFKA.md) | `feat/kafka-setup` | Environment inventory, setup plan and storage checklist |
| Same person 3 — K/P | [WP04 — Python and manual input](WP04_PYTHON.md) | `feat/python-producer` | Adapter design and reversible pure-function test harness |
| 4 — S | [WP05 — Spark](WP05_SPARK.md) | `feat/spark-streaming` | Batch fixture harness, schema and aggregation design |

These are role placeholders, not named assignments. Do not invite anyone or assume the component branches exist until the leader confirms. K/P prioritizes the shared runtime and Kafka; L assists on the integration machine. WP03 and WP04 are not two people or two full-time parallel workloads.

## Read before coding

- [Team assignments](../TEAM_ASSIGNMENTS.md), [handbook v1.2](../Bluesky_Language_Radar_Team_Handbook_Compact_v1.2_4_Members.pdf) pp. 5–9, 17–20.
- [Requirements and source mapping](../../requirements/TRACEABILITY_MATRIX.md), [requirements baseline](../../requirements/MASTER_REQUIREMENTS.md).
- [Decision log](../../decisions/DECISION_LOG.md), [integration contract](../../integration/INTEGRATION_CONTRACT.md), [file interface](../../integration/FILE_INTERFACE.md), [versioned schema](../../integration/data.schema.json).
- [Compatibility matrix](../../environment/COMPATIBILITY_MATRIX.md), [test plan](../../progress/TEST_PLAN.md), [demo runbook](../DEMO_RUNBOOK.md).
- [Contribution policy](../../../CONTRIBUTING.md), [agent instructions](../../../AGENTS.md).

Use the [controlling execution addendum](../../../README.md#engineering-execution) and [M02 contracts](../../integration/INTEGRATION_CONTRACT.md). The PDF provides historical technical guidance and current role context. All target versions, proposed limits, runtime paths and output modes remain gated. Private reviews stay outside Git.

## Execution gates and handoffs

| Gate | Required result | Owners / dependencies |
|---|---|---|
| M00 | Source mapping accepted, historical test-count disposition, remaining TA/runtime questions recorded | L; no invented requirements |
| M01 | Foundation merged, role/branch/access handoff and final owner acceptance | L; invitations last |
| M02 | C01–C06, file interfaces, fixtures and independent expected outputs reviewed/approved | L with N/K/P/S; TA where needed |
| M03 | Isolated runtime recipe, actual versions, paths, Java per process, legacy comparison | K/L; N/S/P verify clients; broker/connector proof at M05 |
| M04 | Genuine source shape and safe capture approach verified; 10-minute source evidence | N/P/L; no raw identifying archives |
| M05 | Minimum Kafka/Spark/output proof and compatible connector | K/S with L |
| M06/M07 | Minimum integrated A/B on shared output; synthetic then permitted genuine pilot extensions | N/P/K/S/L |
| M08/M09 | Incremental Spark and manual-input work; rerun affected integrated paths | S/P/N/K/L |
| M10/M11 | Full acceptance of live paths A and B | L with all owners |
| M12 | Offline replay, NiFi handover, broker failure and checkpoint recovery | All; isolate scenarios |
| M13/M14 | Evidence for all required tests, submission, demo and viva | L/all |

Before the appropriate gate: learn, draft designs, write reversible scaffolds and explicitly labelled synthetic fixtures only; no final interface implementation or integration claims. Gates are dependency checks, not deadlines. The leader may schedule preparation concurrently but approves contract/runtime changes before dependent work.

## Common delivery rules

- Work from the accepted `main` base on assigned feature branches only, through PRs. No direct push to `main`, no force-push, no cross-owner edits without coordination. Server-side branch protection is unavailable; this policy is procedural, not a technical prevention.
- Keep actual credentials, personal identifiers, raw source events, checkpoints, downloaded tools, real replay, logs and private AI reports out of Git. Review staged files and exported artifacts. Any leaked credential must be revoked/rotated and reported to L.
- Do not modify existing Windows Java/Python/Spark or global variables. New installations and exact version choices require M03 approval; work from Windows CMD, invoking WSL for Linux steps where approved.
- Each PR records goal, milestone, issue if applicable, base/head SHA, changed paths, contract impact, expected/actual results, sanitized evidence, risks and remaining NOT RUN tests. L alone approves and merges. A changed reviewed head requires another review.
- Use the existing test identifiers; a package's test list indicates participation, not new test IDs or passing results. Every owner tests their own component. L coordinates shared fixtures and independent expected values.
- After each milestone, request a read-only Codex full-repository audit with a downloadable English Markdown report stored privately outside Git. L accepts or rejects the milestone based on actual evidence. No AI tool has automatic authority to modify or merge.

## Test evidence template (copy into the component PR or an approved sanitized test record)

```text
Test ID / case name:
Milestone / owner / UTC date:
Tested commit SHA:
Environment + exact tool/validator versions:
Profile / topic / checkpoint (sanitized):
Input or fixture ID + source classification (synthetic/manual/genuine):
Steps and actual commands (redacted):
Expected result:
Actual result:
Status: NOT RUN / PASS / FAIL / BLOCKED
Sanitized evidence path or reference:
Limitations / follow-up / retest SHA:
```

For kickoff, each role acknowledges its scope, dependencies and DoD. Actual usernames and accepted access are recorded only after the leader sends the assignments. Final submission packaging, checkpoint contents, exact versions, output semantics and the historical 42+8 test target remain open until their stated decisions are accepted.

Use the [M02 contract index](../../integration/INTEGRATION_CONTRACT.md) for current working semantics, including ingress dedup and shared manual input. Handbook technical sections are retained for historical reference. All M02 decisions and runtime results follow their recorded gates.

## Shared Definition of Done

Each owner verifies the adjacent producer/consumer interface, knows the upstream inputs, downstream outputs, failure behavior and evidence, and demonstrates the actual path. Done requires implementation, contract compliance, component tests, adjacent integration tests, relevant end-to-end regression, current documentation, exact-SHA code review, a member-led explanation and linked sanitized evidence. A blocked dependency leaves integration pending even if component evidence is complete.

Each member walks through their own input, logic, output, alternatives, failure and tests, and demonstrates a real or fixture run. Keep functions purposeful, data flow clear and comments for non-obvious choices. Use the [test plan status and evidence rules](../../progress/TEST_PLAN.md#quality-gates-af).
