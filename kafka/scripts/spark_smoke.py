"""Read the disposable WP03 fixture with the matching Spark Kafka connector."""

import argparse
import json
from pathlib import Path
import re
from uuid import uuid4

from pyspark.sql import SparkSession, Window, functions as F, types as T


def show_fixture(batch, _batch_id):
    by_window = Window.partitionBy("window")
    window_format = "yyyy-MM-dd HH:mm:ss"
    result = (
        batch.withColumn("posts", F.max(F.when(F.col("language") == "__ALL__", F.col("count"))).over(by_window))
        .where(F.col("language") != "__ALL__")
        .select(F.date_format("window.start", window_format).alias("window_start_utc"),
                F.date_format("window.end", window_format).alias("window_end_utc"),
                "language", "count", "posts", F.round(100 * F.col("count") / F.col("posts"), 2).alias("share_pct"))
        .orderBy("window_start_utc", "language")
    )
    expected_window = ("2026-12-09 00:00:00", "2026-12-09 00:01:00")
    expected = [(*expected_window, "ar", 2, 2, 100.0), (*expected_window, "en", 1, 2, 50.0)]
    records = result.collect()
    actual = [tuple(row) for row in records]
    if actual != expected:
        raise ValueError(f"Synthetic UTC window/count/share oracle mismatch. Expected {expected}, got {actual}.")
    print("WP03 synthetic test, preliminary window totals", flush=True)
    for row in records:
        print(f"{row.window_start_utc} to {row.window_end_utc} UTC  "
              f"{row.language} count={row['count']} posts={row.posts} share={row.share_pct:.2f}%")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topic", help="SMOKE_TOPIC from local_kafka.py smoke-publish")
    args = parser.parse_args()
    config_path = Path(__file__).resolve().parents[2] / "config/project.example.json"
    config = json.loads(config_path.read_text(encoding="utf-8"))
    prefix = f"{config['topic']}-test-wp03-"
    if not re.fullmatch(re.escape(prefix) + r"[0-9a-f]{32}", args.topic):
        parser.error("use a disposable WP03 fixture topic")

    checkpoint = Path.home() / "blr-runtime" / "wp03-spark-checkpoints" / uuid4().hex
    schema = T.StructType([
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("event_time_us", T.LongType()),
        T.StructField("languages", T.ArrayType(T.StringType())),
        T.StructField("source_mode", T.StringType()),
    ])
    spark = (SparkSession.builder.appName("BLR WP03 synthetic smoke")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    try:
        source = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", config["bootstrap_servers"])
                  .option("subscribe", args.topic).option("startingOffsets", "earliest")
                  .option("failOnDataLoss", "true").load())
        posts = source.select(F.from_json(F.col("value").cast("string"), schema).alias("record")).select("record.*")
        event_time = F.timestamp_micros("event_time_us")
        languages = F.concat(F.array(F.lit("__ALL__")), "languages")
        rows = posts.select(event_time.alias("event_time"), F.explode(languages).alias("language"))
        rows = rows.withWatermark("event_time", f"{config['watermark_seconds']} seconds")
        grouped = rows.groupBy(F.window("event_time", f"{config['window_seconds']} seconds"), "language").count()
        query = (grouped.writeStream.outputMode("complete").option("checkpointLocation", str(checkpoint))
                 .trigger(availableNow=True).foreachBatch(show_fixture).start())
        if not query.awaitTermination(90):
            query.stop()
            raise TimeoutError("Spark fixture did not finish in 90 seconds.")
        counts = [batch["numInputRows"] for batch in query.recentProgress]
        if sum(counts) != 2:
            raise ValueError(f"Spark consumed {sum(counts)} rows, expected 2.")
        print("Spark read 2 input rows and matched the window count/share oracle.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
