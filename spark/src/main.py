"""BLR WP05. Read the shared C01 topic and print per-post language shares."""

import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[2]
PROJECT = json.loads((ROOT / "config/project.example.json").read_text(encoding="utf-8"))
LOCAL_ROOT = Path.home() / "blr-runtime"
SPARK_ROOT = LOCAL_ROOT / "spark-wp05"
MAX_TIME_US = 4102444799999999
WIRE_FIELDS = {"schema_version", "event_time_us", "languages", "source_mode"}
PRIMARY_TAG = re.compile(r"[a-z]{2,3}", re.ASCII)
DENOMINATOR = "__ALL__"
SHUFFLE_PARTITIONS = 2


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def reject_constant(_value):
    raise ValueError("nonfinite number")


def wire_error(raw, reference_us, key=None, headers=None):
    """Return a fixed reason code, or None. Never retain a rejected value."""
    if key is not None or headers:
        return "kafka_envelope"
    if raw is None:
        return "invalid_json"
    try:
        value = json.loads(bytes(raw).decode("utf-8", errors="strict"), object_pairs_hook=unique_object,
                           parse_constant=reject_constant)
    except (ValueError, RecursionError):
        return "invalid_json"
    if not isinstance(value, dict) or value.keys() != WIRE_FIELDS:
        return "invalid_fields"
    version = value["schema_version"]
    if type(version) is not int or version != PROJECT["schema_version"]:
        return "schema_version"
    timestamp = value["event_time_us"]
    if type(timestamp) is not int or not 0 < timestamp <= min(MAX_TIME_US, reference_us + 60_000_000):
        return "event_time"
    tags = value["languages"]
    if not isinstance(tags, list) or not 1 <= len(tags) <= 3:
        return "languages"
    if any(not isinstance(tag, str) or not PRIMARY_TAG.fullmatch(tag) or tag in ("und", "zxx") for tag in tags):
        return "languages"
    if len(set(tags)) != len(tags):
        return "languages"
    if value["source_mode"] not in ("live", "recorded", "manual"):
        return "source_mode"
    return None


def select_profile(profile, run_id, mode, reference_us, available_now):
    base = PROJECT["topic"]
    suffixes = {"live": "", "replay": "-replay", "test": "-test", "parity-a": "-test-a", "parity-b": "-test-b"}
    if run_id is not None and (profile != "test" or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", run_id)
                               or run_id in ("a", "b")):
        raise ValueError("Choose a distinct lowercase run ID for the disposable test profile.")
    if mode == "append" and run_id is None:
        raise ValueError("Append requires its own disposable test topic and run ID.")
    if profile == "live":
        if reference_us is not None or available_now:
            raise ValueError("Live uses the current UTC clock and a continuous trigger.")
    elif reference_us is None or not 0 < reference_us <= MAX_TIME_US:
        raise ValueError("Replay and test profiles require a valid fixed UTC reference in microseconds.")
    suffix = suffixes[profile] + (f"-{run_id}" if run_id else "")
    name = f"test-{run_id}" if run_id else profile
    return name, base + suffix, "latest" if profile == "live" else "earliest"


def private_directory(path, root):
    if not path.is_absolute() or ".." in path.parts or not path.is_relative_to(root):
        raise ValueError("Spark paths must stay under the local runtime root.")
    if root.is_symlink() or root.resolve() != root:
        raise ValueError("Spark runtime root must not be a symlink.")
    current = root
    for part in (".", *path.relative_to(root).parts):
        current = current / part
        if current.is_symlink():
            raise ValueError("Spark paths must not traverse symlinks.")
        if current.exists() and not current.is_dir():
            raise ValueError("Spark output or checkpoint path is not a directory.")
        try:
            current.mkdir(mode=0o700, exist_ok=True)
        except OSError:
            raise ValueError("Spark output or checkpoint path is not writable.") from None
    try:
        with tempfile.TemporaryFile(dir=path):
            pass
    except OSError:
        raise ValueError("Spark output or checkpoint path is not writable.") from None
    return path


def write_json(path, value):
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(value, stream, ensure_ascii=True, allow_nan=False, indent=2)
            stream.write("\n")
            stream.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def verify_checkpoint(checkpoint, settings):
    metadata = checkpoint / "blr-profile.json"
    if metadata.is_symlink():
        raise ValueError("Spark checkpoint contract must be a local regular file.")
    if metadata.exists():
        if not metadata.is_file() or json.loads(metadata.read_text(encoding="utf-8")) != settings:
            raise ValueError("Existing Spark checkpoint has incompatible settings. Use a fresh approved run.")
    elif any(checkpoint.iterdir()):
        raise ValueError("Existing Spark checkpoint has no WP05 contract record. Preserve it and use a fresh run.")
    else:
        write_json(metadata, settings)


def emit(kind, values):
    print(f"BLR_{kind} {json.dumps(values, ensure_ascii=True, separators=(',', ':'))}", flush=True)


def output_batch(batch, batch_id, output, profile, mode):
    from pyspark.sql import Window, functions as F

    # Associate each language with its denominator in one pass over the static batch.
    by_window = Window.partitionBy("window")
    posts = F.max(F.when(F.col("language") == DENOMINATOR, F.col("count"))).over(by_window)
    pattern = "yyyy-MM-dd HH:mm:ss"
    rows = (batch.withColumn("posts", posts).where(F.col("language") != DENOMINATOR)
            .select(F.date_format("window.start", pattern).alias("start_utc"),
                    F.date_format("window.end", pattern).alias("end_utc"), "language", "count", "posts",
                    F.round(100.0 * F.col("count") / F.col("posts"), 2).alias("share_percent"))
            .orderBy("start_utc", "language").collect())
    if any(row.posts is None or row.posts <= 0 or row["count"] > row.posts for row in rows):
        raise ValueError("A language window has a missing or inconsistent post denominator.")
    if not rows:
        return
    stage = "final" if mode == "append" else "preliminary"
    snapshot = {"batch": batch_id, "profile": profile, "stage": stage,
                "time_utc": datetime.now(timezone.utc).isoformat(), "rows": [row.asDict() for row in rows]}
    filename = f"final-{batch_id}.json" if mode == "append" else "preliminary.json"
    write_json(output / filename, snapshot)
    emit("OUTPUT", snapshot)
    label = " (live + manual)" if profile == "live" else ""
    print(f"{stage.upper()} | {profile}{label} | batch {batch_id}", flush=True)
    for row in rows:
        print(f"{row.start_utc} to {row.end_utc} UTC | {row.language} | "
              f"{row['count']}/{row.posts} posts | {row.share_percent:.2f}%", flush=True)


def report_progress(query, output, previous, dashboard_metrics=False):
    for item in query.recentProgress:
        progress = json.loads(item.json)
        batch = progress["batchId"]
        position = batch, progress["timestamp"]
        if position <= previous:
            continue
        source = progress["sources"][0]
        def offsets(name):
            value = source.get(name)
            return json.loads(value) if isinstance(value, str) else value

        state = progress.get("stateOperators", [])
        processed_end = offsets("endOffset")
        if processed_end is None:
            continue  # Idle polling before Kafka has resolved source offsets.
        summary = {"batch": batch, "time_utc": progress["timestamp"], "start": offsets("startOffset"),
                   "end": processed_end, "input": source["numInputRows"],
                   "wire": progress.get("observedMetrics", {}).get("wire", {}),
                   "watermark": progress.get("eventTime", {}).get("watermark"),
                   "late_contributions": sum(row["numRowsDroppedByWatermark"] for row in state),
                   "removed_state_rows": sum(row["numRowsRemoved"] for row in state)}
        write_json(output / "progress.json", summary)
        emit("PROGRESS", summary)
        if dashboard_metrics:
            write_json(output / "dashboard-progress.json", {
                "batch": batch, "time_utc": progress["timestamp"], "end": processed_end,
                "latest": offsets("latestOffset"),
            })
        previous = position
    return previous


def run(args, profile, topic, offsets, checkpoint, output):
    from pyspark.sql import SparkSession, functions as F, types as T

    # 1. Open a local Spark session with stable UTC and state partition settings.
    spark = (SparkSession.builder.appName("Bluesky Language Radar")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    stop_requested = False

    def request_stop(_signum, _frame):
        nonlocal stop_requested
        stop_requested = True

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)

    query = None
    previous = (-1, "")
    try:
        # 2. Read the selected C02 Kafka topic. Checkpoints own resumed offsets.
        kafka = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", PROJECT["bootstrap_servers"])
                 .option("subscribe", topic).option("startingOffsets", offsets)
                 .option("failOnDataLoss", "true").option("includeHeaders", "true")
                 .option("kafka.allow.auto.create.topics", "false").load())

        # 3. Check the original bytes, count rejections, and parse valid C01 JSON.
        schema = T.StructType([T.StructField("schema_version", T.IntegerType()),
                               T.StructField("event_time_us", T.LongType()),
                               T.StructField("languages", T.ArrayType(T.StringType())),
                               T.StructField("source_mode", T.StringType())])
        reference = (F.unix_micros(F.current_timestamp()) if args.reference_us is None else F.lit(args.reference_us))
        validate = F.udf(wire_error, T.StringType())
        checked = kafka.withColumn("rejection", validate("value", reference, "key", "headers"))
        measured = checked.observe("wire", F.count("*").alias("received"),
                                  F.count("rejection").alias("invalid"),
                                  F.count(F.when(F.col("rejection").isNull(), 1)).alias("valid"))
        posts = (measured.where(F.col("rejection").isNull())
                 .select(F.from_json(F.col("value").cast("string"), schema).alias("post")).select("post.*"))

        # 4. Apply the event-time watermark before counting one post and its tags.
        timed = (posts.withColumn("event_time", F.timestamp_micros("event_time_us"))
                 .withWatermark("event_time", f"{PROJECT['watermark_seconds']} seconds"))
        contributions = timed.select("event_time", F.explode(F.concat(F.array(F.lit(DENOMINATOR)),
                                                                         "languages")).alias("language"))
        grouped = contributions.groupBy(F.window("event_time", f"{PROJECT['window_seconds']} seconds"),
                                         "language").count()

        # 5. Start one query and wait for progress or orderly shutdown.
        writer = (grouped.writeStream.outputMode(args.mode).option("checkpointLocation", str(checkpoint))
                  .foreachBatch(lambda batch, number: output_batch(batch, number, output, profile, args.mode)))
        writer = (writer.trigger(availableNow=True) if args.available_now else
                  writer.trigger(processingTime=f"{PROJECT['trigger_seconds']} seconds"))
        query = writer.start()
        emit("START", {"profile": profile, "topic": topic, "mode": args.mode, "reference_us": args.reference_us,
                       "query_id": query.id, "run_id": query.runId, "master": spark.sparkContext.master})
        while query.isActive and not stop_requested:
            query.awaitTermination(0.25)
            previous = report_progress(query, output, previous, args.dashboard_metrics)
        if stop_requested and query.isActive:
            deadline = time.monotonic() + 30
            while query.isActive and query.status["isTriggerActive"] and time.monotonic() < deadline:
                query.awaitTermination(0.25)
            query.stop()
        query.awaitTermination(0.25)
        report_progress(query, output, previous, args.dashboard_metrics)
        progress_file = output / "progress.json"
        last = json.loads(progress_file.read_text()) if progress_file.exists() else {}
        emit("STOP", {"profile": profile, "batch": last.get("batch"), "processed_end": last.get("end")})
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--profile", required=True, choices=("live", "replay", "test", "parity-a", "parity-b"))
    cli.add_argument("--run-id", help="disposable test topic suffix and state namespace")
    cli.add_argument("--mode", choices=("complete", "append"), default="complete")
    cli.add_argument("--reference-us", type=int, help="fixed UTC reference for replay and test profiles")
    cli.add_argument("--available-now", action="store_true", help="process the currently available finite cut")
    cli.add_argument("--dashboard-metrics", action="store_true", help="write an optional aggregate-only offset sidecar")
    cli.add_argument("--runtime-root", type=Path, default=SPARK_ROOT)
    args = cli.parse_args()
    os.umask(0o077)
    try:
        profile, topic, offsets = select_profile(args.profile, args.run_id, args.mode, args.reference_us,
                                                 args.available_now)
        if not args.runtime_root.is_relative_to(SPARK_ROOT):
            raise ValueError("Select a Spark workspace under ~/blr-runtime/spark-wp05.")
        output = private_directory(args.runtime_root / "output" / profile, LOCAL_ROOT)
        checkpoint = private_directory(args.runtime_root / "checkpoints" / profile, LOCAL_ROOT)
        lock = os.open(output / ".query.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            settings = {"plan_version": 1, "bootstrap": PROJECT["bootstrap_servers"], "topic": topic,
                        "mode": args.mode, "reference_us": args.reference_us, "schema": PROJECT["schema_version"],
                        "window_seconds": PROJECT["window_seconds"], "watermark_seconds": PROJECT["watermark_seconds"],
                        "shuffle_partitions": SHUFFLE_PARTITIONS}
            verify_checkpoint(checkpoint, settings)
            run(args, profile, topic, offsets, checkpoint, output)
        finally:
            os.close(lock)
    except BlockingIOError:
        print("A Spark query already owns this profile.", file=sys.stderr)
        return 1
    except (OSError, ValueError) as error:
        print(f"WP05 could not start or complete: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
