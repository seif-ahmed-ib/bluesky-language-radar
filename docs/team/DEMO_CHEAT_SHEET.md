# Bluesky Language Radar viva cheat sheet

Use the stock NiFi canvas as the primary view. Streamlit shows the same Spark results on [127.0.0.1:8501](http://127.0.0.1:8501/). [Live acceptance and private setup](LIVE_ACCEPTANCE.md) · [Isolated synthetic rehearsal](DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration) · [Submission evidence](FINAL_DELIVERY.md#official-test-evidence)

## Mode A from six Windows CMD windows

Open each CMD in the reviewed repository. Use the same fresh `mode-a-viva-02` session name throughout. Prepare it once with `scripts\live.cmd mode-a-viva-02 init`. Use `check` if the session directory was already provisioned.

| CMD | Copyable command | Continue when |
| --- | --- | --- |
| 1 · Kafka | `scripts\live.cmd mode-a-viva-02 kafka` | Broker starts in the foreground. |
| 2 · Monitor and reconciliation | `scripts\live.cmd mode-a-viva-02 monitor` | Kafka retention and the fresh stable baseline are printed. Leave the monitor running. |
| 3 · Spark | `scripts\live.cmd mode-a-viva-02 spark` | `BLR_START` reports `local[*]`, then CMD 2 reports the same Kafka and Spark offset, lag 0. |
| 6 · Streamlit | `scripts\live.cmd mode-a-viva-02 dashboard` | The loopback dashboard opens. Wait for an actual aggregate update to present it. |
| 5 · NiFi and HAProxy | `scripts\live.cmd mode-a-viva-02 nifi` | The new authorization is installed. Wait for admin mTLS, review the canvas, then type `ACTIVATE mode-a-viva-02` in this CMD only. Wait for T0. |
| 4 · Manual input only | `scripts\live.cmd mode-a-viva-02 manual` | CMD 5 prints `MANUAL NOW`. The command submits the single approved `en, ar` marker. |

While CMD 5 is waiting, use `scripts\live.cmd mode-a-viva-02 chrome` from CMD 4. Select the existing BLR administrator certificate in the isolated Chrome window. Open the canvas and Counters tabs. Fit the canvas to introduce the stages, then zoom into validation, Kafka ACKs and the Funnel. Hold and the I03 capture and replay lanes are separate.

## Stop and reconcile

1. CMD 5 stops automatically after the observed 600 seconds. For an earlier stop, press **Ctrl+C in CMD 5** and wait for closure. If closure fails, preserve Hold and queues, keep Kafka and Spark running, and follow the [failure steps](LIVE_ACCEPTANCE.md#drain-compatible-restart-and-close).
2. Once CMD 5 confirms closure, press Ctrl+C in CMD 2 and run `scripts\live.cmd mode-a-viva-02 audit`. It checks the stable partition-0 cut, ACK delta, exact C01 values and Spark end.
3. In CMD 5 run `scripts\live.cmd mode-a-viva-02 nifi-stop`. Press Ctrl+C in CMD 6. Press Ctrl+C in CMD 3 and wait for `BLR_STOP`. Then run `scripts\live.cmd mode-a-viva-02 kafka-stop` in CMD 2.
4. If the approved session includes Spark recovery, stop intake first. Keep Kafka running and rerun CMD 3 with the same session. Wait for fresh `BLR_PROGRESS` before restarting the CMD 2 monitor. Check the retained query ID, new run ID and matching offsets. Preserve the checkpoint and require separate authorization for any new genuine intake.

**Historical results.** The interrupted Mode A cut `[24151,25032)` delivered 881 genuine records and ended at lag zero. T01 remains open. Phase 1 Mode B acknowledged 24,151. Phase 2 recorded replay acknowledged 1,000 per adapter with 25 matched language-window rows per cut. New live counts come from the current run. Percentages use accepted posts as the denominator. One multilingual post contributes to each of its normalized languages.
