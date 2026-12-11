# C01 — Data Contract (M02 review draft)

Status: DRAFT — not frozen. Owner: Seif (L). Reviewers: Mohamed (N), Omar (P/K), Mostafa (S).
Reference baseline: d6b27fa79185b5a0a4fe0067ab84c9c67dd06aca (user CMD and independent local review). Date: 2026-12-09.
This is a proposed technical update, not an AI audit report. It is the detailed C01 working draft linked from INTEGRATION_CONTRACT.md. D05/D08/D12/D14 still need approval. No live-data approval or runtime acceptance is implied.

## 1. Wire format (I01)

One UTF-8 JSON object per Kafka message. Exactly four required keys, irrespective of ingress mode:

```json
{"schema_version":1,"event_time_us":1796774400000000,"languages":["ar","en"],"source_mode":"manual"}
```

Synthetic example only. `schema_version` is wire version 1, not the document revision. `event_time_us` is UTC epoch microseconds; `languages` is an array of 1–3 distinct normalized primary tags; `source_mode` is `live`, `recorded` or `manual`, assigned by the trusted adapter, never copied from an untrusted payload. Key order is immaterial. No ID, text, DID, handle, record key, source cursor or secret in Kafka values or keys. Preserve the existing null-key candidate in C02. Kafka and Spark cannot identify residual duplicates by this wire format. Never deduplicate on identical time/tags or identical JSON.

## 2. Timestamp policy (D05 candidate)

- Positive lexical integer microseconds; no strings, floats, exponent notation, booleans or null. Static upper bound 4102444799999999 (last microsecond before 2100 UTC); chosen engineering guard, not an academic requirement.
- Before any watermark or cache insertion, reject timestamps more than 60 seconds ahead of the validation reference UTC clock. Use one fixed reference clock for a controlled fixture; capture reference is not the event timestamp. Record clock policy for each run. Apply the plausibility rule at both ingress and Spark, with a reliable synchronized clock for live/manual and a documented reference for replay/test. Do not silently substitute arrival time for source event time.
- Preserve source microseconds for replay and use the verified source time field for live (M04). No arbitrary minimum calendar year; old genuine replay is allowed. The timestamp is not necessarily the post's `createdAt`. Do not round by default; privacy approval of precision is open. If coarsening is required, decide before freezing and update all vectors.
- Manual CLI stamps the current UTC time once at submission; retries preserve the original time. Test-only overrides use isolated fixtures. See [the proposed D08 file grammar](FILE_INTERFACE.md#i02-manual-ready-file).
- Spark converts validated integers with timestamp_micros and uses UTC; no invalid or far-future input may affect the watermark.

## 3. Language normalization (D05 candidate)

At source ingress only: accept a JSON array of candidate tags. For each string trim surrounding ASCII whitespace (space, tab, CR, LF), replace `_` with `-`, lowercase ASCII letters, and validate the whole simplified tag shape `[a-z]{2,3}(?:-[a-z0-9]{1,8})*` using a full-string match. Reject that member if malformed, non-ASCII, or its primary tag is `und` or `zxx`. Retain primary subtags only. Preserve first-seen order, remove repeated primary tags, retain at most the first three distinct valid primary tags. This is a deliberately limited normalization policy, not a complete BCP 47 registry validator. Non-string members and malformed members are skipped; count partial normalization and cap truncation as separate diagnostic counters, not terminal dispositions. Missing/empty array or no surviving tag is filtered; non-array language value is invalid. Keep create-only collection filtering as a separate explainable rule. Kafka/Spark consumers validate the normalized output strictly; they must not silently normalize malformed wire records.

## 4. Validation boundary

- Source envelope: verify necessary fields and types, allow unrelated provider fields without propagating them; reject malformed JSON, duplicate keys and invalid UTF-8. Apply C06 precedence for routing discriminators, required identity inputs and time, then usable tags. Compute the private token and consult the cache only for eligible valid records.
- Wire: reject extra/missing/null fields, duplicate JSON keys, wrong raw token types, non-finite numbers, malformed JSON, invalid UTF-8 and trailing non-whitespace. JSON Schema checks structure and integer mathematical values; it cannot reliably distinguish lexical 1 from 1.0 or 1e0, duplicate raw keys, or enforce a reference clock. Strict parsing and plausibility validation are separate required application checks. Do not rely solely on Spark from_json.
- Terminal classifications are mutually exclusive: INVALID (malformed/type/time), FILTERED (ineligible/no usable tags), DUPLICATE (eligible token already seen within scope), ADMITTED. Cache failure/pending and publish outcomes are separate; no silent drops. Detailed shared reason codes and counter cuts belong to C06.

## 5. Internal identity — D08/D12 open

Retain Week 12 DetectDuplicate after extraction and eligibility/validation in NiFi, and equivalent bounded duplicate handling in Python. A stable keyed HMAC-SHA-256 over unambiguous length-prefixed UTF-8 domain + repository DID + collection + record key + create is a candidate, not approved for genuine data. Manual ID is minted once per independent submission, reused only on retry; replay identity policy remains open. No raw or derived post IDs on Kafka or in console evidence. Synthetic identity vectors and no real secrets for development. Exact NiFi scripting feasibility, privacy of transient raw FlowFiles/provenance and allowed cache/capture persistence are gates before using real posts with this design. A token is pseudonymous, not guaranteed anonymous. Keep accepted normalized failed messages retryable downstream of dedup; a cache hit alone does not prove delivery. No exactly-once or complete source recovery claim. D12/C03/C04 specify actual state, retries and tests.

## 6. Acceptance and handoff

`data.schema.json` is the structural draft. `tests/integration/c01_vectors.json` contains synthetic expected cases for schema, raw validation, timestamp and normalization. The owner checks structural cases using Draft 2020-12; raw/clock/normalization cases are specifications for later N/P/S implementations, not passed runtime tests. Linked existing tests T02/T11/T15/T16/T17/T23 and Week 12 schema drift and dedup scope remain open. No new runtime dependency or service. D05 freeze requires owner and affected-owner review, explicit privacy/time policy and independent vectors. Do not mix wire versions or implement optional downstream identity until evidence justifies it and the owner approves.
