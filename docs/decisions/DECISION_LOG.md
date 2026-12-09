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
| D14 | **OPEN proposal:** smallest viable stack; no extra infrastructure, fifth field or downstream dedup in MVP | L/all · M02 |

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
