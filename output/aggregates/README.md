# Aggregates

The isolated Complete-mode output is in `~/blr-runtime/spark-wp05/<run>/output/test-<run>/`. After the first processed batch, inspect `preliminary.json` for language counts and shares and `progress.json` for Spark's end offset. Use the dashboard to export the current aggregate CSV.

All generated output stays outside the tracked source. Open the run-specific location printed by `scripts\demo.cmd %RUN% paths`.
