# Requirements traceability — M00–M02 working baseline

The working requirements baseline dates to 2026-12-06, with M02 reconciliation on 2026-12-09. The mappings below retain the original source references. Use the [test plan](../progress/TEST_PLAN.md) and [Phase 1 evidence](../progress/PROJECT_STATUS.md#phase-1--bounded-genuine-mode-b-pilot) for current runtime status. Academic acceptance remains open. Full course source files and private review reports stay outside Git.

## Source keys and scope

- **A** — `NiFi_Project_Ideas_Announcement_v4(2).pdf`, physical pages 1–4 (general rules, grading, tests, Project 2 and the referenced Project 1 ingestion/fallback). Both page text and rendered pages were inspected.
- **W** — `Week 11 Ta.Toqa(1).txt`, original transcript line numbers (including blank lines). Speech-to-text is noisy; unclear version numbers and example-specific instructions are not silently treated as definitive requirements.
- **H** — `Bluesky_Language_Radar_Team_Handbook_Compact_v1.2_4_Members.pdf`, p.18 for current test identifiers; earlier full Handbook v1.0, p.32 for the historical test-count warning.
- Reviewed scope: the applicable official announcement and Week 11 project instructions. Earlier teaching sections, any subsequently issued TA commands, and any new submission instructions are not certified reconciled by this document.

The requirement IDs below are local tracking labels. L owns the leader work, N owns NiFi, K/P owns Kafka and Python, and S owns Spark. Planned deliverables and evidence references are listed in the matrix. Phase 1 verified the genuine Python source path, topic, C01, Spark counts and shares, checkpoint restart, and timed manual input under R02, the Mode B portions of R08–R17, and W01/W02/W04/W06. Phase 2 supports R19 and T04/T19 with a bounded genuine minimized capture and two independently audited replay cuts at the same tested implementation. Phase 5 adds synthetic T02/T05 and the demonstrated five-CMD workflow. The selected HAProxy design is supported by isolated TLS evidence. December 20 genuine Mode A provides technical T01/R01, T07 and T12 evidence. Formal TA decisions remain open. [Official acceptance matrix](../team/FINAL_DELIVERY.md#official-test-evidence) · [Phase 2 evidence](../progress/PROJECT_STATUS.md#phase-2--genuine-minimized-capture-and-recorded-replay)

## A. Official functional and environment requirements

| ID | Source | Requirement | Owner | Verification / deliverable |
|---|---|---|---|---|
| R01 | A p.1 About / p.3 rules | Genuine public source → NiFi → Kafka → Spark Structured Streaming → readable real-time console; all three tools in Mode A. | L/N/K/S | T07; architecture and live console evidence |
| R02 | A p.4 Projects 1–2 | Measure current posting languages, e.g. Arabic/English; use genuine Bluesky Jetstream WebSocket and request `app.bsky.feed.post`. | N/P | T01; real source shape and counts; D04 |
| R03 | A pp.3–4 | `ConnectWebSocket` with enabled `JettyWebSocketClient` for ingestion. | N | T01; controller-service and canvas screenshots |
| R04 | A p.4 Project 2 | `EvaluateJsonPath` reads language tags (`$.commit.record.langs`). No requirement to analyze post text for Project 2. | N/P | T02/T16; known sample and field extraction |
| R05 | A p.4 Project 2 | `RouteOnAttribute` drops posts without a language tag. | N/P | T02/T16; kept/rejected counters |
| R06 | A p.4 Project 2 | `UpdateAttribute` normalizes language code; exact normalization is a team contract. | N/P | T02/T10/T16; D05 vectors |
| R07 | A p.1 ingestion grading | Add at least one team-chosen filtering rule, explain why, and show kept/dropped counts. Create-only is proposed, not yet approved. | L/N/P | T02; rule justification and counters; D05 |
| R08 | A pp.1–3 | Filter before Kafka; use `PublishKafka_2_6`, configured broker and topic; one JSON record per Kafka message. | N/K | T03; topic/consumer reconciliation |
| R09 | A pp.2,4 | Project topic `bluesky-languages`; create before running the flow; retain actual topic-creation command. | K | T03; topic describe and commands |
| R10 | A p.2 Kafka | Check Kafka using the console consumer before connecting Spark. Split records if needed, not a mandatory extra processor for one-object WebSocket frames. | K/N | T03; isolated count and message proof |
| R11 | A pp.1–2 | Spark reads Kafka with `readStream.format("kafka")`, bootstrap and subscription options; cast value to string, parse with `from_json` and explicit schema. | S | T04/T11/T17; script and console |
| R12 | A pp.1,4 | Windowed aggregation counts posts per language and displays each language's percentage. Project 2 specifies no exact window length or multi-language denominator. | S/L | T14/T15; independent expected counts; D05–D07 |
| R13 | A p.2 Spark | Set starting offsets deliberately, persist `checkpointLocation`, and reuse the same checkpoint for restart. | S/K | T05/T20; offset/state evidence |
| R14 | A pp.1–2 | Choose output mode deliberately; watermark where needed; append results appear after watermark closure; keep console readable (`truncate=false`). | S | T18/T14; D07; output and closure proof |
| R15 | A p.2 environment | JDK 21 with `JAVA_HOME` is the stated academic baseline. JDK 11 for NiFi is an unapproved compatibility exception requiring TA confirmation. | K/L | T24; D02/D03; per-process Java evidence |
| R16 | A pp.2–3 | Standard NiFi 1.28.1, one local Kafka broker, Spark in `local[*]` mode. Kafka/Spark exact version fields are unspecified in the PDF. | K/L | T24; D03/D09; installed versions and launch evidence |
| R17 | A p.2 environment | Python 3 for PySpark; exact Spark and Scala-matched Kafka connector; include `spark-submit --packages` command. | K/S | T24/S03; exact artifact and actual consumer proof |
| R18 | A pp.2–3 | WSL2 is suggested for Windows Kafka, not mandatory for every component. Free public source, no account/API key or paid service; no generated data as the project source. | L/K/N/P | T01/T24; D01/D04; source and environment proof |
| R19 | A pp.3–4 | Save genuine source data for offline/API-change fallback. Project 2 references Project 1's recorded stream, with GetFile and controlled replay; preserve downstream Kafka pipeline. | N/P/L | T04/T19; capture provenance, D08; genuine replay evidence |
| R20 | A p.3 smoke test | Confirm the genuine source returns data over a 10-minute smoke test; for Jetstream use appropriate WebSocket ingestion. | N/P | T01; time interval and sanitized provenance |
| R21 | A p.3 ethics | No stored/printed handles, DIDs or personal identifiers; public fields only; aggregate user-facing output. | L/all | T23; staged/export/log/sample and console review |
| R22 | A p.3 ethics | Respect provider terms, applicable attribution, User-Agent and rate limits where required. | N/P/L | T01/T23; provider-policy verification at M04 |

## B. Six official tests — exact checklist mapping

| ID | Source | Required action | Owner | Acceptance evidence |
|---|---|---|---|---|
| T01 | A p.3 Source test; R02/R03/R20 | First ingestion processor shows real data over the ten-minute source test. | N/P | On December 20 the genuine NiFi run at `dc9f5cb067211ab7c7860376516644794ec1ab66` recorded 600.017 monotonic seconds, valid Kafka delivery and lag zero. Independent technical review reconciled the original automated audit failure. Formal academic approval remains pending. [Test plan](../progress/TEST_PLAN.md) |
| T02 | A p.3 Filter test; R04–R07 | Feed known matching and nonmatching records. | N/P | Expected versus observed routing and count by reason |
| T03 | A p.3 Kafka test; R08–R10 | Compare messages NiFi publishes with console-consumer messages on isolated topic. | K/N | Exact reconciliation after drain, no unrelated traffic |
| T04 | A p.3 End-to-end; R11/R12/R19 | Feed genuine saved response of known size through NiFi/Kafka/Spark. | N/S/L | Independently calculated counts/shares versus actual output; explain final window closure |
| T05 | A p.3 Restart; R13 | Stop and restart NiFi and Spark using same checkpoint; send additional events. | K/N/S | Resume offsets/state; explain duplicates/reprints; do not reset checkpoint |
| T06 | A p.3 Back-pressure | Set small queue threshold, stop downstream processor and start source. | N/L | Observe queue/scheduling, resume/drain; distinguish controlled test from live WebSocket loss risk |

All six are mandatory. Supporting acceptance details are engineering proposals where not explicit in A. Use the [test plan](../progress/TEST_PLAN.md) for current evidence status.

## C. Week 11 additions and interpretation

| ID | Source | Requirement / interpretation | Owner | Verification / deliverable |
|---|---|---|---|---|
| W01 | W lines 95–134 | Submit both NiFi path and Python implementation of equivalent processing/publishing without NiFi. | N/P/L | T07/T08/T09/T10; both demos and Python code |
| W02 | W lines 187–191 | Same Spark processing for both modes. | S | T10/T14; common code and parity evidence |
| W03 | W lines 137–171 | TA explicitly says Java 21, not 25, and Kafka binary distribution. Exact Kafka/Spark patch numbers in transcript are unclear; obtain issued commands. | K/L | D02/D03; T24; written TA clarification |
| W04 | W lines 303–329 | Five demo command-line sessions: two Kafka, two Spark, one NiFi. | L/K/S | D11; approved runbook and actual demo |
| W05 | W lines 399–415 | NiFi running and login available; generated local credentials used for demo, never published. | N/L | T07; sanitized running evidence |
| W06 | W lines 429–477 | Separate manual-input command session while live source is also being consumed; output shown in real time; approximately one-minute response target. | P/N/S | T12/T13; timestamped mixed-live input and output; D07/D11 define latency and command roles |
| W07 | W lines 509–531 | Save manually entered data where NiFi can read it via GetFile. | P/N | T12; D08 file interface; atomic ready-file implementation proposed |
| W08 | W lines 539–555, 695–705, 747–751 | Agree on shared fields/schema and Kafka topic across stages; handle unmatched/failure relationships; readable Spark console. | L/N/K/P/S | T10/T11/T17; D05/D07; approved contract |
| W09 | W lines 677–687 | TA demonstrates alternative routing, Funnel and ReplaceText in an example. The leader-approved native Funnel is implemented at the terminal cleanup join. Academic acceptance of example-specific processors remains open. | N/L | T06/T19/T21 and the [NiFi terminal join](../../nifi/documentation/README.md#processing-and-evidence) |
| W10 | W lines 730–751 | Checkpoint folder in submitted project; demonstrate recovery and output screenshots. Transcript's conceptual description is not a formal definition of Spark checkpoint contents. | S/L | T05/T20; checkpoint evidence, D11 packaging confirmation |
| W11 | W lines 751, 795–819 | Show fallback and provenance evidence; watermark discussed. Broadcast join is described as possible, not a mandatory Project 2 feature. | N/P/S/L | T04/T18/T19; sanitized provenance; O01 deferred |
| W12 | W lines 539–555, 757–793 | Fulfill the assigned scenario. The original Week 11 mapping treated the examples as outside assigned scope. The later Week 12 working interpretation adds ingress DetectDuplicate, pending academic reconciliation and D10 approval. | L/all | R02/R12; T02/T22/T23; see Week 12 map below |

## D. Submission and marks

| ID | Source | Deliverable / requirement | Owner | Evidence |
|---|---|---|---|---|
| DLV01 | A p.1 hand-in | Exported NiFi definition/template and running canvas/controller-service screenshots. | N | Sanitized flow and screenshots |
| DLV02 | A p.1 hand-in | Kafka topic names and commands actually used to create them. | K | Command log and topic evidence |
| DLV03 | A p.1 hand-in | Spark script, exact `spark-submit --packages` command, recording or screenshots of console. | S | Reproducible launch and console output |
| DLV04 | A p.1 hand-in / p.3 tests | At least one evidence item for each official test and presentation. | L/all | T01–T06 evidence index and slides |
| DLV05 | A p.1 hand-in | Completed Selected Topics cover sheet, Team ID and members. | L | Completed sheet; private handling of personal details |
| DLV06 | W lines 95–134, 303–329, 730–751 | Both modes, Python code, five command sessions and checkpoint folder; confirm exact package contents. | L/all | A/B demos, runbook and checkpoint evidence |
| DLV07 | A pp.1–2 grading | Architecture, live or recorded demo, results, problems solved; each member explains every stage. | L/all | Presentation, demo and individual viva preparation |

| Official grading area | Marks | Relevant mapping |
|---|---:|---|
| Ingestion and filtering | 4 | R02–R07; T01/T02 |
| Publish | 3 | R08–R10; T03 |
| Process | 3 | R11–R14; T04/T14/T18/T20 |
| Testing | 2 | T01–T06 |
| Running | 3 | R01/R19; W01/W04/W06; DLV07 |
| Individual questions | 5 | DLV07 |
| **Total** | **20** | No additional marks assigned to engineering extras |

## E. Test inventory reconciliation (not an invented test list)

- Current `docs/progress/TEST_PLAN.md` contains T01–T25 (25 tests, including the six official tests), S01–S06 (6 supporting tests), and O01/O02 (O01 deferred; O02 historical). Total active named tests: 31 core/support, with O01 still optional and O02 retained as a historical ID.
- Historical planning target: 42 core/support + 8 optional (H p.18; full v1.0 p.32 explicitly says its list is partial). In the historical baseline, 11 core/support and 6 optional entries lacked an item-level mapping. The historical count is not an academic requirement. No missing IDs or passes are invented.
- L must reconcile an original itemized master list if available, or formally supersede the historical target with an evidence-driven plan after affected-owner review. Current mandatory T01–T06 remain unchanged. Expand supporting coverage only where justified by the contracts and recovery gates.
- Additional engineering test links: T07/T08 (A/B live); T09/T21 (NiFi failure handover); T10 (parity); T11/T17 (schema/raw negatives); T12/T13 (manual); T14/T15 (counts and multi-tags); T16 (language filter); T18 (watermark); T19 (offline replay); T20/T22 (resume and duplicates); T23 (privacy); T24/T25/S06 (setup and legacy); S01/S02 (source/broker outage); S03 (offline connector); S04 (soak); S05 (persistent storage).

## F. Open decisions, authority and limitations

- D01–D14 in `docs/decisions/DECISION_LOG.md` remain open where evidence or approval is missing. The source documents govern academic requirements; draft engineering choices are not TA requirements.
- D02/D03: TA JDK 21 baseline versus candidate NiFi Java 11 exception; exact Spark/Kafka versions and artifacts, supported runtime, connector, second-machine reproduction. The PDF's Spark 3.5.1 example is not a required version.
- D04/D05: real Jetstream endpoint/envelope; exact normalization, create-only rule, allowed timestamps and language caps, raw lexical integer/duplicate-key validation. The draft JSON Schema alone is insufficient.
- D06/D07: multi-language denominator, window duration, watermark and output stages, mixed manual attribution, console sink interpretation and latency start/end. One-minute window is proposed, not inherited automatically from Project 1.
- D08: the leader-approved minimized capture, replay grammar, access controls and artifact retention review were exercised in Phase 2. TA acceptance of the minimized fallback for submission remains open. Keep raw identifying payloads out of fallback artifacts.
- D09/D11: actual storage paths, resource thresholds, five-window command allocation, credential demonstration, required checkpoint files, delivery channel/deadline and cover-sheet details. Confirm any newer TA handout/commands; sample Funnel/ReplaceText usage if needed.
- The leader-approved dashboard is delivered as an optional local Streamlit app. It reuses Spark window counts and shares (R11–R14), leaves the five-CMD demonstration independently runnable, and exports aggregate columns only. The dashboard verification uses synthetic data and does not extend genuine source acceptance. [Dashboard evidence and setup](../../dashboard/README.md)
- D10: four members confirmed; names, accepted permissions and assignments pending. O01 broadcast join is deferred. O02 is historical; ingress dedup is required in the working scope and covered by existing tests. Downstream dedup is outside the MVP.
- D12–D14: bounded ingress cache and recovery/reset, sanitized evidence and paths, and minimum infrastructure are proposals pending Seif/owner review and the specified academic/runtime gates.
- A source mapping is not source connectivity evidence, runtime compatibility proof, contract freeze, or milestone closure. Leader acceptance and remaining evidence gates still apply.

## G. Week 12 working-scope map

W12-xx labels reference the Week 12 change register summarized in the [M02 acceptance draft](../decisions/M02_DECISIONS_AND_ACCEPTANCE_DRAFT.md). They are separate from the existing W01–W12 requirements. The transcript is provisional evidence. No new official grades or tests are implied. See the [test plan](../progress/TEST_PLAN.md) for acceptance actions.

| Week 12 references | Working scope / pending interpretation | Existing evidence |
|---|---|---|
| W12-01/02/21 | Required NiFi DetectDuplicate and equivalent bounded Python handling with private identity after extraction and eligibility. Confirm private processing, transient NiFi state and optional persistence with TA. | T02, T10, T22, T23; D08/D10/D12 |
| W12-03/04/20 | Sanitized provenance, disjoint stage counts and broker offset cuts; disclose uncertainty. | T01, T03, T10, T23; D13 |
| W12-05/15/17 | Shared manual ready-file input during live, visible local output and checkpoints; path preflight and exact output artifact pending. | T12, T13, T20, T25; D07/D08/D13 |
| W12-06/07/08/09 | Demonstrate same-checkpoint restart, isolated fresh reset, last-record outcome and bounded NiFi-to-Python handover. No fixed NiFi outage. | T05, T09, T20, T21, S02; D12 |
| W12-10/11/12 | Controlled backpressure; measure lag by bounded offsets and Spark progress; one partition and null key working choice. | T03, T06, S04; D09/D13 |
| W12-13/14 | Strict JSON and source drift checks, separate Append test with event-time advancement and late record. | T11, T17, T18; D05/D07 |
| W12-16/18 | Approved genuine fallback, both live modes and equivalent processing. Preserve T04 genuine Part A end-to-end demonstration. | T04, T07–T10, T19; D08 |
| W12-19/22 | Five CMD, sanitized screenshots and proposed backup video. Confirm submission artifacts and command mapping. | T07, T08, T12, T13, T25; D11/D13 |

The official T01 ten-minute source test remains distinct from controlled interruption scenarios.

### Reproducible source anchors and evidence classes

- **Written requirement:** announcement v4, physical pp. 1–4 (local copy name can vary). P. 1 permits recording or screenshots. P. 3 defines the six official tests and ten-minute genuine source check. P. 4 identifies Project 2 and its fallback. The approved delivery format remains a D11/D13 question.
- **Week 11 transcript evidence:** manual/live and output are supported by physical lines 429–477 and GetFile by 509–531 in the 827-line Week 11 copy. The five-CMD mapping comes from 303–329. Use the spoken context, with TA clarification for ambiguity.
- **Week 12 provisional transcript evidence:** use segment IDs in the local `Week_12_Raw_Transcript.txt` copy rather than conflating physical line numbers, cleaned-text line numbers and segment IDs. S0062–S0074 supports post-extraction duplicate detection by identity. S0247–S0258 is an interruption/last-record example, not a fixed outage duration. S0775–S0784 covers reconciliation/provenance and S0785–S0794 covers rerun/checkpoint and backup-media discussion. S0826–S0839 motivates schema-drift handling, with no requirement to copy example ID types. S0900–S0912 discusses output location handling. S0932–S0946 and S0951–S0963 support visible folders and manual input/output, with flexible input reinforced at S0970–S0974.
- **Engineering acceptance:** the bounded Kafka/Spark manual oracle, exact drift/path test outcomes, safe reset, private identity and profile controls are team design/verification choices. The remaining grouped Week 12 entries are a working interpretation unless confirmed by the written baseline or TA; L reconciles unavailable audio/slides and source details at applicable gates. Keep original sources and private reviews outside Git. No transcript segment establishes a passing runtime result. The historical 42+8 count remains unresolved.
