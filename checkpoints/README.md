# Checkpoints

The isolated Spark query uses `~/blr-runtime/spark-wp05/<run>/checkpoints/test-<run>/`. After Spark starts, inspect its directory listing using the path printed by `scripts\demo.cmd %RUN% paths`.

Restart with the same run ID and settings to continue the query. Choose a new ID, topic and state for a fresh rehearsal. Preserve existing checkpoints, including all genuine ones. [Restart procedure](../docs/team/DEMO_RUNBOOK.md#drain-or-demonstrate-a-compatible-restart)
