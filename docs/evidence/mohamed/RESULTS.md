# Mohamed - Mode A test results (synthetic data only)

Tested commit: 9cba1f3 | Date (UTC): 2026-12-15
NiFi 1.28.1 (Java 11), Kafka 4.2.2, Spark 4.2.1 (Java 21), Python 3.12.3

- Baseline NiFi -> Kafka -> Spark: PASS (received=6, admitted=3, duplicate=1, filtered=2, acknowledged=3; offsets [0,3); ar=2/3, en=2/3)
- T06 Backpressure: PASS (queue 2 + 1 upstream; after restart acknowledged=6, offsets [0,6))
- T05 Restart NiFi and Spark: PASS (offsets 6 -> 9 from same checkpoint; ar=6/9, en=6/9; dedup cache cleared on restart)
- T22: PARTIAL (restart boundary only)
- Not run yet: S02, T02, T11, T12, T16, T17, Replay, T23, T24, T25, S01, S04

Notes:
- Screenshots are not included in this commit.
- mock_server.py and the test-certificate script are not part of this repo.
- nftables guard on port 14559 was applied on my WSL before enabling the cache.
