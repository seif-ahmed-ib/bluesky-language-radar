# Bluesky Language Radar quick start

## Open the six CMD tabs

Open **Windows Command Prompt** in the reviewed repository folder. In Explorer, type `cmd` in the folder's address bar. Run:

```cmd
blr prepare
```

BLR verifies the installed tools, private NiFi and relay configuration, certificates, Chrome pin, and available ports. It creates a fresh private workspace and opens one Windows Terminal window with six numbered CMD tabs in the repository folder. Use tab 2 for monitoring. Preparation creates no genuine authorization. The launcher uses the approved, already provisioned WSL2 environment.

## Start in this order

| Order | CMD tab | Type | Wait for |
| --- | --- | --- | --- |
| 1 | 1 · Kafka | `blr kafka` | Kafka starts in the foreground. |
| 2 | 2 · Monitoring | `blr monitor` | `PASS Kafka retention` and a recorded starting offset. |
| 3 | 3 · Spark | `blr spark` | `BLR_START` reports `local[*]`. CMD 2 shows matching Kafka and Spark offsets with lag zero. |
| 4 | 6 · Streamlit | `blr dashboard` | [The local dashboard](http://127.0.0.1:8501/) opens. Present current results after the first aggregate update. |
| 5 | 5 · NiFi and HAProxy | `blr nifi` | NiFi admin mTLS and the loaded firewall check pass. The relay and genuine input remain closed until confirmation. |
| 6 | 4 · Browser and manual input | `blr chrome` | The isolated Chrome profile opens the NiFi Canvas and Counters. Select the existing administrator certificate if Chrome asks. CMD 4 remains available. |

The firewall read may need your existing WSL sudo password. The launcher performs the check, so you can stay in Windows CMD.

## Activate and demonstrate

After checking the canvas, type **`ACTIVATE`** in CMD 5 only if the leader approved this specific run and its academic clearance applies. This single confirmation creates the owner-only, one-shot authorization for the current commit and discovered baseline, including exactly one examiner-selected manual marker. The launcher applies the approved cache settings and connects the genuine input. Wait for `T0`, the first confirmed genuine receipt. The 600-second observation begins at T0.

When CMD 5 prints **`MANUAL NOW`**, type `blr manual` in CMD 4. Let the examiner type one to three language tags at the prompt (for example, `ja ar` or `pt-BR`). The CLI normalizes and deduplicates them and rejects empty, invalid or over-limit input without writing a file. The single authorized submission goes through the existing private NiFi inbox while genuine intake is active. Submit promptly after the window opens; do not wait until closure. A historical authorization without the new manual policy retains its fixed `en, ar` behavior. Show the NiFi ACK counter, Kafka/Spark reconciliation and matching live Spark/Streamlit window. Language percentages use posts as the denominator, so one multilingual post can contribute to several percentages.

## Reconcile and stop

1. Wait for CMD 5 to confirm closure. For an early stop, press **Ctrl+C in CMD 5**. Keep the window open for automated cleanup. Genuine capture and replay stay disabled.
2. In the free CMD 4 or CMD 5, run `blr audit`. It compares NiFi acknowledgements, the exact Kafka offset cut and Spark's processed end, and reports the manual marker offset and its normalized languages when present. New examiner-scoped runs require exactly one matching marker. Capture the prompt, NiFi read and ACK, and Spark/dashboard update (measure elapsed time; aim for one minute).
3. In the same CMD, run `blr stop`. It stops only this session's services, verifies Spark's graceful stop, and stops Kafka last. It preserves logs, offsets and checkpoints. Close Chrome when you are done.
4. On any failed gate, use `blr stop` and retain the evidence. If it reports that intake or Spark has not stopped, leave Kafka available while resolving the issue. Treat an interrupted observation as partial. A new genuine attempt requires a fresh approved session.

[Acceptance limits and evidence](LIVE_ACCEPTANCE.md) · [Isolated synthetic demonstration](DEMO_RUNBOOK.md#five-cmd-synthetic-demonstration)
