# Decision log — working baseline
Human-approved policies: four members including Seif; one private repo, three collaborators, feature branches and PRs, sole leader approval; preserve legacy environment; Markdown AI reports; full repository Codex audit per milestone. No optional enhancement may delay required scope.

## Open decisions (Handbook v1.2 p.20)
All rows below are OPEN unless approved in a later recorded decision. Targets are not certified.

| ID | Decision/evidence needed | Owner / gate |
|---|---|---|
| D01 | All-WSL target; NiFi UI/memory proof, Windows NiFi fallback | L/K M02/M03 |
| D02 | JDK 11 NiFi exception; TA response; JDK21 effective for Spark/Kafka | L/TA M02/M03 |
| D03 | Exact builds, checksums, wheels, JARs and legacy comparison | K/L M03 |
| D04 | Real Jetstream endpoint/envelope/reconnect proof | N/P/L M04 |
| D05 | Timestamp bounds/rounding, tag cap/mixed tags, strict validation, rejection codes and vectors | L/N/P/S M02 |
| D06 | Posts vs occurrence percentage denominator and label | L/S/TA M02 |
| D07 | Query/sink, mixed manual evidence, profile/stage CLI | L/S/TA M02 |
| D08 | Manual/replay grammar and paths; minimized capture TA confirmation; no ID MVP proposal | L/N/P/TA M02/M04 |
| D09 | Paths, ports, persistent storage, retention, memory/soak thresholds | K/L M03/M05 |
| D10 | Four confirmed; names/branches/access assignments pending; optional join/dedup deferred | L/all M01/M02 |
| D11 | CMD4/5 roles, submission channel/date, checkpoint contents and cover sheet | L/TA before demo |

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
