# I02/I03 — local ingress interfaces (working draft)

P edits with N/L review. D08, D12 and D13 are pending. See [C01](C01_DATA_CONTRACT.md) and [C03–C06](C02_C06_CONTRACTS.md) for validation, cache and evidence semantics.

## I02 Manual ready file

One shared CLI accepts whitespace/comma-separated tags in both modes. It supports regional and mixed-case tags, repeats and mixed valid/invalid input. Show a sanitized reason when no tag survives, and show a diagnostic for partial acceptance or truncation. Blank or wholly unusable CLI input does not create a file or interrupt live ingestion. Apply the same eligibility rules when consuming a ready file; invalid JSON or fields are INVALID, and an empty or wholly unusable tag array is FILTERED.

For each submission, mint one canonical lowercase UUIDv4 and stamp UTC microseconds once. Retries of that submission use the same ID and time. Example local envelope:

```json
{"submission_id":"00000000-0000-4000-8000-000000000001","time_us":1796774400000000,"langs":["ar","en"]}
```

Use exactly these keys. Write one UTF-8 object to a temp file under `runtime/inbox/tmp/`, close the file, then atomically publish it as `runtime/inbox/ready/<submission_id>.json` on the same filesystem without silently overwriting an existing submission. Use one active reader per inbox. NiFi reads in A and Python reads in B, both while live ingestion continues. Only ready files are visible to the reader. Check the filename against the envelope and separate live from disposable inboxes. A controlled handover stops the old reader before the replacement starts.

Taking ownership of a file and acknowledging a Kafka publish are separate. The adapter must either retain the source file until a recoverable handoff or use a recoverable intake queue. Test the exact GetFile consumption point and crash behavior. Consume terminal rejects with sanitized evidence and retain no raw quarantine. Retry admitted normalized records downstream of dedup, with pending or uncertain outcomes visible. The local UUID is private, and repeated UUIDs are suppressed only while the applicable cache entry is retained. Distinct UUIDs remain distinct even with identical tags/time.

## I03 Genuine replay

Use an approved, ignored, local minimized UTF-8 JSONL capture, e.g. `data/fallback/session.jsonl`. One provider record per physical line, retaining only `kind`, `time_us`, `commit.collection`, `commit.operation` and `commit.record.langs` as applicable. Preserve original microseconds. For the candidate replay policy, use the documented capture-end UTC time as a fixed validation reference at both ingress and Spark. Record the same reference for the full replay profile. Keep a private manifest recording session, endpoint, UTC range, count, rate, minimization, digest and retention. No raw identity, text, handles or cursor.

A uses controlled file replay in NiFi and B uses a paced Python reader. Both use the isolated replay topic/profile. The ID-free candidate keys replay dedup by digest of the immutable capture bytes plus its 1-based physical line number, attached before filtering or reordering. This detects the same file record on retry. Original repeated posts on separate lines cannot be recognized by that key. A precomputed private token would require explicit TA/Seif approval and a revised grammar. Defer genuine capture or replay under this policy until privacy and capture handling are approved. Synthetic cases only validate engineering behavior and cannot fulfill T04.

## I01 source adapter cross-reference

The candidate Jetstream endpoint, TLS/envelope check and recovery limits are in C03/C04. M04 verifies source details and preserves the ten-minute genuine source smoke test.

The [synthetic integration fixture](../../tests/integration/m02_integration_vectors.json) describes I03 bytes with two identical physical lines. With a retained replay cache, retrying line 1 is a duplicate and line 2 admits independently. This proves the expected local coordinate rule only. N/P verify actual provider discriminators and prepare any exact synthetic source mutations after M04 observation and L review. Genuine T04/T19 evidence is separate.
