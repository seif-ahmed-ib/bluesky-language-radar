# Course questions and provider review

The assignment and cover sheet are the written baseline. Week 11 discusses both adapters (95–134), the Java/Kafka environment (137–171), shared Spark (187–191), five CMD roles (303–329), input and output (429–477), a NiFi-readable file (509–531) and checkpoint evidence (730–751). Week 12 lines 925–975 discuss schema, duplicates, watermark, visible directories and interactive testing. The supplied Spark section examples are lecture material. A separate TA reference repository for Project 2 was not located.

| Verified implementation | Question for TA Toqa |
| --- | --- |
| Kafka 4.2.2 and Spark 4.2.1 run on Java 21. Stock NiFi 1.28.1 uses Java 11. Spark uses Scala 2.13 and the matching Kafka connector. | Is Java 11 accepted specifically for stock NiFi? |
| Stock ConnectWebSocket and PublishKafka_2_6 remain. The local relay verifies the upstream chain and hostname and uses pinned mutual TLS locally. | Is this loopback relay boundary accepted for Mode A? |
| Minimized genuine capture and both recorded replays were independently reconciled. | Is the minimized source capture accepted as the recorded fallback? |
| Five CMD roles are preserved. The six-tab workflow adds a dashboard. The input, output and checkpoint guides point to the actual runtime. | Does directory inspection satisfy the course, or should an isolated synthetic checkpoint sample also be handed in? |
| Spark emits readable console output from its batch callback. The NiFi graph uses a native Funnel. | Is this console output accepted, and was ReplaceText illustrative or required for Project 2? |
| Historical genuine visuals show running NiFi. Data-free inspection shows Controller Services separately. | Does this combination satisfy the screenshot requirement? |
| T01's controller measured 600.017 monotonic seconds. Its UTC timestamp bracket is 624.479 seconds. | Is the preserved technically reconciled evidence sufficient for formal T01 acceptance? |

Bluesky documents the project endpoint as a public legacy Jetstream instance and specifies its JSON subscription and collection filter. Its published API limits describe other API surfaces. The reviewed sources do not specify a numeric legacy WebSocket quota, a required legacy WebSocket User-Agent or a mandatory attribution format. Credit Bluesky Jetstream (AT Protocol) in the report and recheck provider instructions before a separately approved live operation. [Public instances](https://bsky.network/docs/jetstream/) · [Legacy subscription options](https://github.com/bluesky-social/jetstream-legacy#consuming-jetstream) · [Rate limits](https://bsky.network/docs/rate-limits/)

Bluesky's terms describe user ownership of content. Its network notice distinguishes provider and downstream developer practices. The project's aggregate evidence and minimized capture have separate retention controls. Public availability does not establish a blanket right to redistribute source records. [Terms of Service](https://support.bsky.social/about/support/tos) · [Network Services Privacy Notice](https://support.bsky.social/about/support/network-services-privacy-policy)
