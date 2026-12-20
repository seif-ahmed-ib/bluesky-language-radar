# Bluesky Language Radar viva cheat sheet

Use the [Windows CMD quick start](QUICK_START.md) for the prepared Mode A launcher. Use the stock NiFi canvas as the primary view. Streamlit shows the same Spark results on [127.0.0.1:8501](http://127.0.0.1:8501/). [Live acceptance](LIVE_ACCEPTANCE.md) · [Isolated synthetic rehearsal](DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration) · [Submission evidence](FINAL_DELIVERY.md#official-test-evidence)

## Mode A from six Windows CMD windows

Start with `blr prepare` from the reviewed checkout. The [quick start](QUICK_START.md#start-in-this-order) lists all six commands, the single activation confirmation, the manual marker, reconciliation and shutdown.

On the canvas, fit the graph to show the stages, then zoom into validation, the Kafka ACK counter and the manual-cleanup Funnel. Show Hold, capture and replay as separate routes. If asked about recovery, explain that the Spark query ID is retained with a compatible checkpoint, while the run ID changes.

**Historical results.** The interrupted Mode A cut `[24151,25032)` delivered 881 genuine records and ended at lag zero. The December 20 run supplies technical T01 evidence with 600.017 monotonic seconds and 15,587 reconciled ACKs. Formal academic approval remains pending. Phase 1 Mode B acknowledged 24,151. Phase 2 recorded replay acknowledged 1,000 per adapter with 25 matched language-window rows per cut. New live counts come from the current run. Percentages use accepted posts as the denominator. One multilingual post contributes to each of its normalized languages.
