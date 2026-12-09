# Project status
As reported by Seif in the conversation: legacy Spark startup, DataFrame count=10 and RDD collect=[2,4,6,8,10] passed. WSL2 Ubuntu 24.04 installed and launched. Git and gh installed and authenticated. Private repo created, cloned, feat/integration created, directory scaffold and three ignore-pattern checks succeeded. Starter committed at 7323b18, pushed to feat/integration and opened as PR #1. Initial independent repository audit completed; corrections and final review remain pending. GitHub visibility and owner permissions verified; branch protection unavailable; collaborator onboarding pending.

M00 planning reports Gemini, Claude, ChatGPT and Codex handbook audit received. Retrospective repository audit performed; full source audit, corrections and final approval remain open. No new project runtime tests have been run. M01 is in progress; no milestone is certified closed.

M00 Requirements & Compatibility; M01 GitHub Setup; M02 Architecture & Integration Contract; M03 Environment Setup; M04 Bluesky Source; M05 Kafka; M06 NiFi; M07 Python; M08 Spark; M09 Manual Input; M10 Mode A integration; M11 Mode B integration; M12 Fallback/Recovery; M13 Final Testing; M14 Delivery/Viva.

Gate: owner tests + full repository Codex audit + Seif approval before closure. M02 freezes shared interfaces, M03 runtime, M04 extraction, M05 broker-dependent integration. Start reversible scaffolds in parallel. Keep test evidence linked to commit SHA. Update this file only from evidence.

## M01 progress update - 2026-12-06 (historical snapshot)
- Private repository and owner ADMIN permission verified.
- Pull request 1 remains open.
- Server-side branch protection unavailable: HTTP 403.
- Additional ignore rules: five targeted path checks passed.
- Draft JSON Schema: 13 language-tag cases passed.
- Academic traceability matrix expanded; full source reconciliation remains open.
- Test acceptance criteria, branch governance and config ownership updated.
- Final independent review and leader approval remain pending.
- Collaborator onboarding intentionally deferred until foundation preparation is complete.
- All project runtime tests remain NOT RUN.

## Foundation merge and team preparation
- PR 1 merged successfully at a70ff01 following independent review and leader approval.
- Five proposed work packages prepared for four members.
- Team assignments, component branches and invitations remain pending.
- M00 and M01 remain open. All runtime tests remain NOT RUN.

## M02 contract reconciliation — 2026-12-09

M02 documentation is in review at baseline `d6b27fa79185b5a0a4fe0067ab84c9c67dd06aca` plus local changes. The [contract index](../integration/INTEGRATION_CONTRACT.md) links the selected working design and [open D01–D14 decisions](../decisions/DECISION_LOG.md). The PDF handbook was retained and its older technical guidance is marked superseded for M02 planning in README. M00/M01 open items remain open.

Four-field v1, private required ingress dedup and one Spark aggregation per profile are working selections. TA privacy/capture, Java exception, percentage and output decisions are open. Synthetic fixture calculations and structural checks are documentation validation only. All project runtime tests remain NOT RUN. Obtain affected-owner review, independent full-repository audit at the final review SHA and Seif approval before closure. Onboarding and access remain separately gated.
