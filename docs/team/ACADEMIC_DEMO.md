# Five-CMD academic demonstration

Open five Windows CMD windows at the repository root. In each window set the same fresh run ID using `set "RUN=demo-a-viva-01"` for NiFi or `set "RUN=demo-b-viva-01"` for Python. Use a new suffix for each new rehearsal.

| Order | Role | Commands and readiness |
| --- | --- | --- |
| 1 | CMD 1 · Kafka broker | `scripts\demo.cmd %RUN% init`. For NiFi also run `scripts\demo.cmd %RUN% cache-init` then `scripts\demo.cmd %RUN% cache-check`. Run `scripts\demo.cmd %RUN% broker`. |
| 2 | CMD 2 · Kafka admin and observation | `scripts\demo.cmd %RUN% prepare`, then `scripts\demo.cmd %RUN% watch`. The isolated topic starts empty. |
| 3 | CMD 3 · Spark output | `scripts\demo.cmd %RUN% spark`. Wait for `BLR_START` and verify `local[*]`. |
| 4 | CMD 5 · NiFi or Python adapter | `scripts\demo.cmd %RUN% adapter`. Wait for its readiness message and the three fixture values in CMD 2. For NiFi open the [loopback canvas](http://127.0.0.1:18082/nifi/). |
| 5 | CMD 4 · Input for Spark | `scripts\demo.cmd %RUN% paths` shows actual input, output and checkpoint paths. Paste an existing Explorer path into its address bar. Run `scripts\demo.cmd %RUN% manual` and type tags at the prompt. Repeat for each input. |
| 6 | CMD 2 · Supplementary dashboard | After showing the Kafka values, stop only its watcher with Ctrl+C. Run `scripts\demo.cmd %RUN% dashboard` and open [the dashboard](http://127.0.0.1:8501/). Use an optional sixth CMD for the dashboard if Kafka observation should remain visible. |

`paths` reports whether each directory exists. It starts no service. The live input file is consumed by the chosen adapter, so the ready directory can be empty after delivery. The observer shows the synthetic or manual C01 value. Neither adapter uses the genuine topic or checkpoint.

| Examiner input | Expected result |
| --- | --- |
| `ja` | One post with Japanese |
| `en ar` | One post containing both tags |
| `pt-BR` | One post with Portuguese |
| `fR fr-FR` | One post with French once |
| Empty input or `123 ???` | Rejection with no new artifact or Kafka offset |

Those four valid inputs give cut `[0,7)`: three fixture values and four manual values. The fixture suppresses one repeated identity and retains two distinct identities with matching tags. Distinct examiner submissions get distinct identities. A multilingual post contributes once to the denominator and to each of its languages. UTC event time determines the window. The audit calculates counts and shares independently from the exact Kafka cut.

## Reconcile and stop

1. Finish input, press Ctrl+C in CMD 5, and wait for the adapter to drain. Stop the dashboard or watcher with Ctrl+C in CMD 2.
2. In CMD 2 run `scripts\demo.cmd %RUN% status` until Spark reaches Kafka's end. Run `scripts\demo.cmd %RUN% audit`. Preserve evidence on any failure.
3. Press Ctrl+C in CMD 3 and wait for `BLR_STOP`. For a [compatible restart](DEMO_RUNBOOK.md#drain-or-demonstrate-a-compatible-restart) keep Kafka available and reuse the same run ID. Use a fresh ID for a new checkpoint.
4. From CMD 2 run `scripts\demo.cmd %RUN% stop-broker`. Allow CMD 1 to return and retain the isolated Kafka store and checkpoint.

The separately governed [six-tab genuine procedure](QUICK_START.md) supports one examiner-selected marker only under a fresh authorization explicitly covering that policy. Historical approvals retain the fixed `en/ar` scope. Synthetic rehearsals are not evidence of examiner-chosen input during genuine intake. [Setup and prerequisites](DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration) · [Course decisions](ACADEMIC_DECISIONS.md)
