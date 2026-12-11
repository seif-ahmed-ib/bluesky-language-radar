# WP03 — Kafka and isolated infrastructure (K)

Owner: member 3, same person as WP04; identity pending. Branch: `feat/kafka-setup`. Status: proposed work package. Own `kafka/config/`, `kafka/scripts/`, `scripts/windows/`, `scripts/linux/`, `docs/environment/` and effective runtime configuration/launchers. L owns shared `config/project.example.json`; K reviews it. Do not edit shared schema or another owner's code without coordination.

## Goal

Provide a reproducible, persistent, single local Kafka KRaft broker and verified runtime for NiFi, Python and Spark. K is the sole editor of Kafka configuration; L assists setup on the integration machine. Prioritize this package before WP04 broker-dependent implementation.

## Start now (no installations)

1. Inventory each machine's existing OS/WSL, Java, Python and Spark, paths, free memory/disk and relevant ports. Record actual commands/results without secrets. Preserve existing Windows environment and compare before/after; do not treat L's legacy results as another machine's evidence.
2. Prepare D01–D03/D09 decision checklist: approved runtime topology, NiFi Java 11 exception versus TA Java 21 baseline, exact artifacts and checksums, Python/venv/wheels, matching Scala/Spark Kafka connector, paths, memory budget and loopback ports. Handbook/compatibility matrix values are candidates; confirm official compatibility and exact builds before installing.
3. Draft startup/shutdown order, persistent Linux storage layout and proposed topic/profile map. Avoid `/tmp` for persistent broker data, mixed checkpoints, or opening services to LAN. Review storage/ignore paths with L before creating runtime state.

## Implementation sequence

| Gate | Task | Deliverable |
|---|---|---|
| M03 approval | Verify WSL2/Ubuntu and approved exact versions; use per-session JAVA_HOME and venv. Download official artifacts, verify checksums/signatures as available, record actual versions, JARs and effective paths. Keep legacy Windows setup unchanged. | Reproducible setup recipe and evidence; second-machine verification with L |
| M05 | Configure approved single-node KRaft listeners/controller, loopback networking and persistent log.dirs. Initialize only confirmed new empty storage once; keep cluster identity locally. Provide start/stop/status launchers; never reformat ordinary restarts. | Sanitized config example, runtime recipe, observed startup/status |
| M05 | Create and describe approved live/replay/test/parity topics; confirm partitions/replication. Use console producer/consumer on isolated fixtures; reconcile exact messages and offsets. | Actual topic commands and evidence for T03; share bootstrap/topic mapping with N/P/S |
| M05 | Verify the minimum Kafka→shared Spark→visible output slice with S. Resolve/cache the exact compatible connector and verify actual offline read. Verify actual NiFi and Python publish as the minimum A/B paths land at M06/M07. | Actual interoperability, cached offline consume evidence |
| M12/M13 | Restart broker/WSL preserving storage; simulate broker outage independently of source/NiFi; verify bounded producer recovery. Monitor resource usage/lag/queues/disk and legacy regression. | Recovery results, proposed 60-minute soak measured against approved D09 thresholds |

## Tests and acceptance

K participates in T03/T05/T07/T08/T20/T23/T24/T25 and S02/S03/S04/S05/S06. Use the current test plan for scope; no new test IDs. T24 records exact versions and reproducible setup. T03 demonstrates isolated consumer reconciliation with N. S02 checks restart without format, S03 actual cached offline consume with S, S05 WSL persistence, S06 legacy before/after. Record commands, actual artifacts, timestamps, expected/actual results and limitations. All runtime tests NOT RUN until executed.

## Deliverables and DoD

- Approved setup docs and version matrix with actual evidence; safe environment activation and start/stop/status/topic creation commands.
- Persistent broker and correct topics; producer/consumer and all three clients verified, cached offline read demonstrated, restart without reformat, resources and second-machine recipe documented, legacy regression checked.
- No downloaded binaries, tokens, broker data, actual machine secrets or checkpoint files in Git. PR with sanitized evidence accepted by L.

Handoff: provide exact bootstrap/topic/profile mapping to N/P/S; connector and launch prerequisites to S; verified environment and resource evidence to L. L assists environment tests while K keeps configuration ownership. Do not run two live producers during demonstrations.

Viva: KRaft, broker/listeners, topics/partitions/offsets, persistence, matching connector, separation of local runtime from Git and why restarting must not format storage.

Use the [shared DoD](README.md#shared-definition-of-done). Verify the upstream publisher and downstream Spark cuts, compare effective native configuration and assist S with output-path preflight.
