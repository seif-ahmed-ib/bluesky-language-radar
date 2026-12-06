# WP01 — Team leader, integration and QA (L)

Owner: Seif, member 1. Branch: `feat/integration`. Status: proposed work package; foundation merged, milestone closure pending.

## Goal and scope

Coordinate the four-person team, approve shared contracts, verify academic compliance and integrate both paths. L owns `README.md`, `AGENTS.md`, shared `config/`, requirements/architecture/decisions/progress/team documentation, shared vectors, `tests/integration/`, `tests/fallback/`, presentation and submission planning. K owns runtime launchers/config; P edits the file interface with N/L review; component owners keep their own code. The review policy README may be tracked; actual AI reports remain outside Git.

## Start now

1. Confirm the merged base and update the integration branch from it with fast-forward only. Record the scaffold approval and distinguish it from M00/M01 closure. Correct stale README/status on a subsequent documentation PR.
2. Reconcile the official project announcement and Week 11 instructions with the requirements matrix. Identify missing source evidence, unclear TA instructions and exact test inventory disposition; do not invent the 11 core/support or six optional historical entries. Obtain acceptance before retiring an old count.
3. Distribute the role packages privately for acknowledgement before invitations. Keep K/P as one member; prioritize K tasks, assist K with environment execution and test coordination, and confirm each owner accepts scope. Establish assigned branches from the accepted base, then invite only the three approved identities at the end of onboarding. Check actual accepted permissions. No claim of enforced branch protection.
4. Prepare an M02 decision agenda covering D01–D11. Draft shared positive/negative JSON vectors, known manual/replay inputs and independent expected aggregation cases. Do not finalize semantics without N/P/S/K review. Use the corrected versioned schema instead of the older handbook regex; record static case inputs, outcomes and validator version for reproducibility.

## Execute after gates

- M02: approve C01–C06, file grammar, trusted source mode, tag/timestamp rules, denominator, output/profile design and acceptance vectors; explicitly retain unresolved source/runtime proofs for M03–M05. Confirm applicable TA requirements, including the JDK exception and submission details.
- M03–M05: assist K on the integration machine; preserve legacy baseline; verify actual runtime and capture/privacy constraints, check broker and connector evidence. Do not install or freeze versions without approval.
- M06–M09: review owner PRs and component results against shared contracts; schedule N/P/S handoffs and help K/P with workload. No direct writes to another owner's files without agreement.
- M10–M12: integrate A then B, run human manual input alongside live, verify parity with isolated fixtures, genuine replay and NiFi handover with one live producer. Test broker outage separately and restart Spark with the same compatible checkpoint.
- M13–M14: coordinate all six official tests, sanitize evidence, prepare architecture/results/problems slides, five-CMD runbook, cover sheet and agreed checkpoint packaging. Rehearse each member on the full pipeline.

## Evidence and acceptance

L coordinates T01–T25 and S01–S06; particularly T04, T06, T09, T10, T14, T21, T23, T25, S04 and S06. See TEST_PLAN.md for the actual owner assignments. Require exact tested SHA, independent expected counts, actual output, limitations and privacy checks. Store private AI audit reports outside Git; record only approved decisions and sanitized evidence. Before every merge verify exact head, diff, relevant evidence and no sensitive files. Compare main history to PRs.

## Definition of done

- M01: merged baseline, accepted branch/access/role handoff, actual static evidence and owner approval; M00 closure considered separately.
- M02: reviewed decision record, versioned contracts and vectors, explicit unresolved downstream gates.
- Delivery: all mandatory tests evidenced, both modes and recovery demonstrated, submission checklist accepted and members ready for questions. A scaffold or AI score alone is not success.

Handoff: N/P get agreed normalization and input vectors; K gets approved environment/topic/profile constraints; S gets agreed schema, denominator and independent expected windows; all send L sanitized PR and test evidence.

Viva: explain why two modes exist, Kafka's decoupling, contract ownership, offsets/checkpoints, loss/duplicate limits, official grading and the actual demonstrated results.
