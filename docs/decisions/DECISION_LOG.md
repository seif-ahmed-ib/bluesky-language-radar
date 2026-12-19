# Decision log — working baseline
Human-approved policies: four members including Seif; one private repo, three collaborators, feature branches and PRs, sole leader approval; preserve legacy environment; Markdown AI reports; full repository Codex audit per milestone. No optional enhancement may delay required scope.

## Open decisions — M02 working design
All rows below remain OPEN. Selected working design is documented in the [M02 acceptance draft](M02_DECISIONS_AND_ACCEPTANCE_DRAFT.md) and [contract index](../integration/INTEGRATION_CONTRACT.md). This section updates the earlier Handbook v1.2 p.20 summary for planning. Seif's approval and runtime evidence are separate. The TA is unavailable and silence gives no approval.

| ID | Decision/evidence needed | Owner / gate |
|---|---|---|
| D01 | All-WSL target; NiFi UI/memory proof, Windows NiFi fallback | L/K M02/M03 |
| D02 | JDK 11 NiFi exception; TA response; JDK21 effective for Spark/Kafka | L/TA M02/M03 |
| D03 | Exact builds, checksums, wheels, JARs and legacy comparison | K/L M03 |
| D04 | Real Jetstream endpoint/envelope/reconnect proof | N/P/L M04 |
| D05 | Four-field wire v1, strict lexical validation, microsecond precision/privacy, bounds/clock, create-only and normalized tags; approve vectors | L/N/P/S M02 |
| D06 | Per-post denominator selected for planning; label multilingual shares and confirm with TA | L/S/TA M02 |
| D07 | One Complete demo query and separate Append test selected for planning; console/sink acceptance, mixed manual evidence and profile CLI remain open | L/S/TA M02 |
| D08 | Shared manual inbox with UUID; private live HMAC and minimized genuine replay boundaries, transient NiFi storage and capture permission remain open; no ID on Kafka | L/N/P/TA M02/M04 |
| D09 | Paths, ports, persistent storage, retention, memory/soak thresholds | K/L M03/M05 |
| D10 | Four confirmed; names/branches/access assignments pending; Week 12 ingress dedup required in working scope; earlier O02 deferral retained as history (downstream remains deferred) | L/all M01/M02 |
| D11 | CMD4/5 roles, submission channel/date, checkpoint contents and cover sheet, demo evidence | L/TA before demo |
| D12 | **OPEN proposal:** independent bounded ingress caches, retry of admitted work, graceful/abrupt last-record evidence, compatible restart and isolated reset | L/N/P/K/S · M02, M06–M12 proof |
| D13 | **OPEN proposal:** stage/offset reconciliation and visible input, aggregate-evidence output and checkpoint paths; confirm output packaging | L/all · M02, M08–M13 proof |
| D14 | **OPEN technical approval:** smallest viable stack; no extra infrastructure, fifth field or downstream dedup in MVP. Engineering policy adopted below; this does not freeze the technical design. | L/all · M02 |

Record approval date, decision text, evidence, affected owners and SHA here. No silent changes.

## AI Review Privacy Policy - Approved
All AI review reports are private to the Team Leader and must not be committed to GitHub.
This decision supersedes earlier instructions about importing review reports.
Mandatory milestone audits remain unchanged.

## Repository visibility decision - 2026-12-07
- Seif approved the planned public visibility and exposure of his historical commit email.
- Preserve all branches, commits, attribution and required AI provenance.
- Public release remains subject to academic clearance and final verification.
- All AI reports, credentials, raw captures and runtime artifacts remain private.
- Configure and verify branch protection after publication.
- Seif remains the sole authorized merge approver under team policy.
- This decision supersedes earlier private-only guidance in the handbook and decision log upon authorized publication. Until then, the repository remains private.

## Engineering policy — approved

Seif mandated the engineering guardrails on 2026-12-09 for M00–M14. Record technical decisions, affected owner sign-off, TA acceptance and runtime evidence separately under D01–D14. The planning baseline does not grant new access or installation permissions.

Classify proposals as **Mandatory Academic Requirement**, **Necessary Engineering Requirement**, **Useful Optional Enhancement** or **Unnecessary Complexity**. Meet applicable academic outcomes first. Defer optional enhancements until clean core regression and explicit Seif approval. Work with the simplest design that proves correctness and can be explained by its owner.

Before a change adds material complexity, answer eight questions:

1. Is it academically required?
2. Is it necessary for correctness?
3. What simpler solution meets the need?
4. What does it cost to integrate and operate?
5. Can the owning member explain and demonstrate it?
6. Can the team verify it with actual evidence?
7. Will it delay required core work?
8. Is its benefit worth the added complexity?

Defer or reject unjustified work. Record material decisions here. Use the [execution overlay](../progress/PROJECT_STATUS.md#execution-overlay-m00m14), [test gates](../progress/TEST_PLAN.md#quality-gates-af) and [review policy](../../CONTRIBUTING.md).

## Leader execution approval - 2026-12-11
- Seif authorizes merging PR 4 as the working planning baseline before member sign-off. Affected-owner review continues during implementation.
- D02: Java 11 for NiFi and Java 21 for Kafka and Spark are leader-approved for technical execution. Academic acceptance remains open.
- Synthetic implementation may proceed. Formal M02 closure, academic approvals and genuine-data clearance remain pending.

## D09 bounded Mode B pilot configuration — leader approval

- Seif approved an 8,000-entry recent-result cache and the existing 120-second TTL for the bounded genuine Mode B pilot. Synthetic and replay capacities remain 100 entries. This decision authorizes implementation and synthetic verification of the cache setting. Pilot execution, genuine capture and genuine replay require separate approval. Full D09 acceptance remains open.

## Phase 1 — Bounded Mode B pilot evidence

- D04/D08. Seif separately authorized one 600-second Mode B session with the exact Jetstream endpoint, verified TLS, owner-only Kafka storage, a private HMAC key, two human inputs and one Spark restart. The session completed at `ca61611ccc6aac74615e4df7a8d9c68ddcd90c15`. The approval applied only to that session. Genuine capture and each replay require separate authorization. Direct NiFi WSS and any academic fallback ruling remain open under G01.
- D09/D12/D13. The pilot verified 8,000 recent entries with 120-second TTL, an exact ACK cut, bounded drain and a compatible Spark restart. Continuous resource and lag threshold evidence was unavailable for retrospective verification. Full D09 acceptance and the remaining recovery cases stay open. [Verified pilot results](../progress/PROJECT_STATUS.md#phase-1--bounded-genuine-mode-b-pilot)

## Phase 2 — Bounded genuine recorded fallback

- D04/D08. Separate leader approvals covered one bounded verified-TLS capture of minimized post creates, followed by one digest-bound replay through each adapter at tested implementation `750e7eced7c8282f21013f1d1544a42d0c070ab8`. The operator completed both 1,000-record cuts. Both approvals are consumed, and the private retention review was recorded before deadline.
- The separately authorized cold resume preserved the Kafka data, A audit and Spark checkpoint at offset 1,000. NiFi replay was closed and the dedicated NiFi instance was stopped before Python replay. The cold resume policy applies to this executed recovery. Future capture, replay or direct live NiFi operation requires its own approval. G01 and academic acceptance remain open. [Phase 2 evidence](../progress/PROJECT_STATUS.md#phase-2--genuine-minimized-capture-and-recorded-replay)

## G01 — Technical design selected, acceptance open

Seif selected the stock NiFi 1.28.1 and HAProxy loopback design from PR #19. Keep `ConnectWebSocket`, `JettyWebSocketClient`, `PublishKafka_2_6`, upstream chain and hostname verification and pinned loopback mutual TLS. This selection authorizes technical preparation. TA acceptance of the TLS termination boundary and Java 11 remains pending. Obtain separate authorization and actual ten-minute NiFi observation evidence for T01. The genuine publication gate stays false outside that approved run. [Preflight](../../nifi/relay/README.md) · [Operator acceptance](../team/LIVE_ACCEPTANCE.md)
