# I02/I03 — DRAFT (P editor, N/L review)
Proposed manual A: runtime/inbox/tmp/ → same-filesystem atomic rename to runtime/inbox/ready/, one UTF-8 JSON object per unique .json file. Human tags and UTC typing timestamp, e.g. {"time_us":1796374800123456,"langs":["ar","en"]}. NiFi reads only ready files; consumption/quarantine policy and rejection handling to be approved. B submits the same semantics directly.

Proposed genuine replay: data/fallback/session.jsonl (ignored, local); one minimized source event per line, original time_us preserved before C01 transform. Keep only kind, time_us, commit.collection, commit.operation, commit.record.langs; no IDs/text. Capture metadata (UTC session, endpoint, count, rate), retention/access/cleanup and TA acceptance required. NiFi GetFile + controlled rate, Python line reader; isolated replay profile. Do not present synthetic examples as real capture.

Candidate live endpoint (verify M04): wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post. Verify v1 envelope and rejected non-commit shape; v2 differs. D04/D08 open; file grammar and path not frozen.
