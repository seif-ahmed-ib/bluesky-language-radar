"""Write a bounded synthetic Spark batch and read it through the dashboard contract."""
import argparse
from contextlib import redirect_stdout
from datetime import datetime, timezone
import importlib.util
import io
from pathlib import Path
import sys

from pyspark.sql import Row, SparkSession

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "dashboard"))
from reader import aggregates

parser = argparse.ArgumentParser()
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
args.output.mkdir(mode=0o700, exist_ok=False, parents=False)
spec = importlib.util.spec_from_file_location("spark_main", ROOT / "spark/src/main.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
spark = (SparkSession.builder.appName("BLR dashboard synthetic smoke")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.warehouse.dir", str(args.output / "warehouse")).getOrCreate())
try:
    first = Row(start=datetime(2026, 12, 18, 14, 10, tzinfo=timezone.utc),
                end=datetime(2026, 12, 18, 14, 11, tzinfo=timezone.utc))
    second = Row(start=datetime(2026, 12, 18, 14, 11, tzinfo=timezone.utc),
                 end=datetime(2026, 12, 18, 14, 12, tzinfo=timezone.utc))
    table = spark.createDataFrame([
        (first, "__ALL__", 3), (first, "en", 3), (first, "ar", 2),
        (second, "__ALL__", 4), (second, "en", 2), (second, "ja", 3),
    ], ["window", "language", "count"])
    stdout = io.StringIO()
    with redirect_stdout(stdout):
        module.output_batch(table, 37, args.output, "test-dashboard", "complete")
    assert "PRELIMINARY | test-dashboard | batch 37" in stdout.getvalue()
    assert "ar | 2/3 posts | 66.67%" in stdout.getvalue()
    result = aggregates(args.output, "complete")
    assert {(r["start_utc"][11:16], r["language"], r["count"], r["posts"], r["share_percent"])
            for r in result["rows"]} == {
        ("14:10", "en", 3, 3, 100.0), ("14:10", "ar", 2, 3, 66.67),
        ("14:11", "en", 2, 4, 50.0), ("14:11", "ja", 3, 4, 75.0),
    }
    print("PASS real Spark foreachBatch aggregate and console, two synthetic windows")
finally:
    spark.stop()
