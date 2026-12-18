# Bluesky Language Radar dashboard

Local, read-only Streamlit views of the aggregates Spark already writes for the console. The dashboard can be used independently of the five-CMD pipeline.

## Windows CMD startup and shutdown

In CMD, open WSL.

```cmd
wsl -d Ubuntu-24.04
```

In WSL Bash, from the checkout, prepare a dedicated Python 3.12 environment once.

```bash
cd /mnt/c/Workspace/03_Projects/bluesky-language-radar
DASH="$HOME/blr-runtime/phase4-dashboard"
python3 -m venv "$DASH/venv"
"$DASH/venv/bin/python" -m pip install -r dashboard/requirements.txt
```

For offline setup on a compatible WSL/Python version, cache the pinned wheels once while online. Use the second command for an offline installation.

```bash
"$DASH/venv/bin/python" -m pip download --only-binary=:all: -r dashboard/requirements.txt -d "$DASH/wheels"
"$DASH/venv/bin/python" -m pip install --no-index --find-links "$DASH/wheels" -r dashboard/requirements.txt
```

Start the synthetic demo directly from Windows CMD and open **http://127.0.0.1:8501**.

```cmd
wsl -d Ubuntu-24.04 -- bash /mnt/c/Workspace/03_Projects/bluesky-language-radar/dashboard/run.sh --demo
```

Press **Ctrl+C** in the dashboard CMD to stop that foreground process. The broker, adapters and Spark have their own shutdown sequence. The launcher binds IPv4 loopback and disables Streamlit usage collection. Keep Windows port forwarding disabled for this port.

## Read Spark output

From the checkout in WSL, point the dashboard at the existing profile output directory under `~/blr-runtime`. For example, to view already-authorized recorded output:

```bash
bash dashboard/run.sh --output "$HOME/blr-runtime/spark-wp05/output/replay" --mode complete --source recorded
```

Use `--source auto` if provenance or the live adapter is unknown, `--source synthetic` for a synthetic run including synthetic replay, and `--source live-a` or `live-b` only for a separately authorized genuine run. Source labels are operator declarations checked against Spark's profile. They grant no ingestion permission. Use `--mode append` only for an Append output directory.

## Architecture and data contract

- **Spark → files → dashboard.** Complete mode reads the existing atomic `preliminary.json`. Append reads recent existing `final-<batch>.json` files. Data comes from the same rows Spark prints to the console. The dashboard starts no pipeline services and opens no Kafka or Bluesky connection.
- **Offset monitoring.** Existing `progress.json` supplies Spark's processed end and progress timestamp. For a future Spark launch add `--dashboard-metrics` to the existing Spark application arguments to write the optional atomic `dashboard-progress.json` sidecar. If Spark reports a Kafka latest offset for partition zero, the dashboard displays it and the difference from the processed end. The sidecar must match the progress batch, timestamp and end offset. Otherwise Kafka end and lag are unavailable. The flag leaves console output and checkpoint settings intact.
- **Counts and shares.** Processed-post totals count each distinct retained window denominator once. The ranking uses Spark's per-window percentages and defaults to the latest window in the selected scope. Trends and the CSV show the existing per-window measurements. A multilingual post can appear in multiple language counts. Manual input shares the same denominator and cannot be split out from these aggregates.
- **Status and bounds.** Data and Spark progress freshness are shown separately. Thirty seconds is the display staleness threshold. Ingress health is unavailable from these files. The reader uses at most 48 disjoint windows, 20,000 rows, 4 MiB per file and 4,096 directory entries for Append discovery. Oversized or malformed data is rejected with a generic message. Pause retains the current view in memory. Refresh replaces it rather than appending duplicates. Runtime outputs and credentials stay outside Git.

See [Spark operator commands](../spark/README.md) and the [five-CMD runbook](../docs/team/DEMO_RUNBOOK.md). From the checkout, run the synthetic contract and Streamlit tests with:

```bash
"$HOME/blr-runtime/phase4-dashboard/venv/bin/python" -B tests/test_dashboard.py
```

Run the isolated Spark writer smoke test with the installed Spark 4.2.1 distribution and Java 21. The output directory is a new temporary directory for synthetic results. The bounded test master is independent of the academic `local[*]` launch.

```bash
env JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 \
  "$HOME/blr-runtime/tools/spark-4.2.1-bin-hadoop3/bin/spark-submit" \
  --master 'local[2]' --driver-memory 768m tests/spark/dashboard_smoke.py \
  --output "$(mktemp -d)/output"
```

Phase 4 verification covered eight automated tests, the existing Spark writer and console for two synthetic windows, and Edge layouts at 1440×1200 and 1024×900. A browser session observed an atomic update from fixture batch 37 to 38 without reloading or double-counting posts. The validation used synthetic data throughout.
