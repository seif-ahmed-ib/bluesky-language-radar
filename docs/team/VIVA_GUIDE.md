# Viva preparation
Every member must explain the full pipeline, not only their component. L: tradeoffs, contracts, integration, failure and rubric. N: processors/services, filtering, normalization, queue backpressure, Kafka publish. K/P: KRaft, topics/partitions/offsets, isolation, delivery callbacks, reconnect and manual/replay. S: explicit schema, event time, windows, denominator, watermark, output modes and checkpoint recovery. Prepare actual evidence and explanations of limitations; no invented results.

## Teach-back with existing evidence

Every member should point to one record crossing the interfaces from ingress to console, and explain what is known at each step.

| Prompt | Evidence to show |
|---|---|
| Why can two English posts be accepted while a repeated event is suppressed? | The Phase 5 fixture uses different source identities for the two accepted English posts. Identity deduplication is applied before publication. The two Kafka values can carry identical tags. |
| Where are the routing decisions, and what does the Funnel do? | Show the NiFi routes for invalid, filtered, duplicate and acknowledged work. The Funnel collects terminal cleanup paths. The Hold path and retry routing are separate. |
| How do we know Kafka accepted the record and Spark processed it? | Read the successful acknowledgement count, the half-open Kafka partition range and Spark's processed end. For the manual marker, show the exact Kafka offset and the matching Spark batch. |
| What changes when Spark restarts? | Show the same checkpoint and query ID, a new run ID and a new event advancing the retained offset. Complete-mode counts can reappear as the window snapshot is printed again. |
| Why can language shares sum above 100 percent? | A post contributes once to its window denominator and once per distinct language tag it contains. The dashboard reads Spark's existing aggregate and applies the same scope. |
| Which evidence supports the genuine source and fallback? | Distinguish the genuine Python receive-only observation, the bounded live Python pilot, the genuine recorded replay cuts and the synthetic NiFi relay evidence. T01/G01 direct genuine NiFi and formal academic acceptance are open. |
| Where does each TLS check happen? | Show the two legs of the selected Mode A design. NiFi authenticates the exact relay leaf. HAProxy verifies the pinned NiFi client locally and the verified chain and hostname upstream. The genuine processor remains disabled outside an approved run. |
| How do we recover from a failed check? | Stop intake, retain Hold and checkpoint state, and compare ACKs and offsets. A compatible restart keeps the existing scope and checkpoint. A reset uses fresh isolated state. |

[Presentation order and submission evidence](FINAL_DELIVERY.md) · [Viva cheat sheet](DEMO_CHEAT_SHEET.md)
