"""Read the two-record WP04 synthetic replay cut with the cached Spark connector."""

import json
from pathlib import Path
import re
import sys

from pyspark.sql import SparkSession, functions as F


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    config = json.loads((root / "config/project.example.json").read_text())
    topic = sys.argv[1]
    if not re.fullmatch(re.escape(config["topic"]) + r"-test-replay-[a-z0-9-]+", topic):
        sys.exit("Use the fresh WP04 integration replay topic.")
    spark = (SparkSession.builder.appName("WP04 synthetic replay readback")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        source = (spark.read.format("kafka").option("kafka.bootstrap.servers", config["bootstrap_servers"])
                  .option("assign", json.dumps({topic: [0]}))
                  .option("startingOffsets", json.dumps({topic: {"0": 0}}))
                  .option("endingOffsets", json.dumps({topic: {"0": 2}}))
                  .option("failOnDataLoss", "true").load())
        schema = "schema_version INT, event_time_us LONG, languages ARRAY<STRING>, source_mode STRING"
        posts = source.select(F.from_json(F.col("value").cast("string"), schema).alias("post")).select("post.*")
        records = posts.collect()
        assert len(records) == 2
        assert all(tuple(row) == (1, 1796774401000000, ["ar", "en"], "recorded") for row in records)
        by_language = (posts.select(F.timestamp_micros("event_time_us").alias("event_time"),
                                    F.explode("languages").alias("language"))
                       .groupBy(F.window("event_time", f"{config['window_seconds']} seconds"), "language").count())
        pattern = "yyyy-MM-dd HH:mm:ss"
        output = (by_language.select(F.date_format("window.start", pattern).alias("start_utc"),
                                     F.date_format("window.end", pattern).alias("end_utc"), "language", "count",
                                     F.round(100 * F.col("count") / len(records), 2).alias("share"))
                  .orderBy("language").collect())
        expected = [("2026-12-09 00:00:00", "2026-12-09 00:01:00", lang, 2, 100.0) for lang in ("ar", "en")]
        assert [tuple(row) for row in output] == expected
        for row in output:
            print(f"WP04 SPARK {row.start_utc} to {row.end_utc} UTC {row.language} "
                  f"count={row['count']} posts={len(records)} share={row.share:.2f}%", flush=True)
    finally:
        spark.stop()
