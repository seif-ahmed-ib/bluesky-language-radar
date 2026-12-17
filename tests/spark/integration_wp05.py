"""Opt-in WP05 runtime drive using only disposable topics and state."""

import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


ROOT = Path(__file__).resolve().parents[2]
RUNTIME = Path.home() / "blr-runtime"
PROJECT = json.loads((ROOT / "config/project.example.json").read_text())
VECTORS = json.loads((ROOT / "tests/integration/m02_integration_vectors.json").read_text())
C01 = json.loads((ROOT / "tests/integration/c01_vectors.json").read_text())
BOOTSTRAP = PROJECT["bootstrap_servers"]
SPARK = RUNTIME / "tools/spark-4.2.1-bin-hadoop3/bin/spark-submit"
APP = ROOT / "spark/src/main.py"
REFERENCE = VECTORS["reference_clock_us"]
UTC1 = "2026-12-09 00:00:00", "2026-12-09 00:01:00"
UTC2 = "2026-12-09 00:01:00", "2026-12-09 00:02:00"
START = VECTORS["clean_ingress"]["window_start_us"]


def cached_jars():
    cache = Path.home() / ".ivy2.5.2/jars"
    names = ["org.apache.spark_spark-sql-kafka-0-10_2.13-4.2.1.jar",
             "org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.2.1.jar",
             "org.apache.kafka_kafka-clients-3.9.2.jar", "org.apache.commons_commons-pool2-2.13.1.jar"]
    jars = [cache / name for name in names]
    assert all(path.is_file() for path in jars)
    return ",".join(map(str, jars))


def consumer():
    return closing(Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"wp05-{uuid4().hex}",
                             "enable.auto.commit": False, "allow.auto.create.topics": False, "log_level": 0}))


def bounds(reader, topic, partition=0):
    until = time.monotonic() + 10
    while True:
        try:
            return reader.get_watermark_offsets(TopicPartition(topic, partition), timeout=2)
        except KafkaException:
            if time.monotonic() >= until:
                raise
            time.sleep(0.25)


def topic_for(run):
    return f"{PROJECT['topic']}-test-{run}"


def create(run):
    topic = topic_for(run)
    client = AdminClient({"bootstrap.servers": BOOTSTRAP})
    client.create_topics([NewTopic(topic, 1, 1)], operation_timeout=6)[topic].result(10)
    with consumer() as reader:
        assert bounds(reader, topic) == (0, 0)


def wire(timestamp, *languages):
    return {"schema_version": PROJECT["schema_version"], "event_time_us": timestamp,
            "languages": list(languages), "source_mode": "live"}


def publish(run, start, values):
    topic = topic_for(run)
    done = []
    client = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "delivery.timeout.ms": 6000,
                       "enable.idempotence": True, "allow.auto.create.topics": False})
    for value in values:
        raw = value if isinstance(value, bytes) else json.dumps(value).encode()
        client.produce(topic, raw, on_delivery=lambda error, msg: done.append((error, msg.offset())))
    end = start + len(values)
    assert client.flush(8) == 0 and done == [(None, i) for i in range(start, end)]
    with consumer() as reader:
        assert bounds(reader, topic) == (0, end)
    return end


def messages(log, kind):
    prefix = f"BLR_{kind} "
    return [json.loads(line[len(prefix):]) for line in log.read_text(errors="replace").splitlines()
            if line.startswith(prefix)]


def wait_progress(process, log, topic, end, timeout=85):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        for row in messages(log, "PROGRESS"):
            if row["input"] and row["end"].get(topic, {}).get("0") == end:
                return row
        if process.poll() is not None:
            break
        time.sleep(0.25)
    lines = log.read_text(errors="replace").splitlines()
    raise AssertionError(f"Missing committed offset {end}. Spark exit {process.poll()}.\n" + "\n".join(lines[-25:]))


@contextmanager
def application(run, state, log, *, mode="complete", bounded=False, master="local[2]"):
    # Keep routine fixture launches bounded and verify the running SparkContext's configuration.
    events = log.with_suffix(".events")
    events.mkdir()
    command = [SPARK, "--master", master, "--driver-memory", "1024m", "--jars", cached_jars(),
               "--conf", "spark.eventLog.enabled=true", "--conf", f"spark.eventLog.dir={events.as_uri()}",
               "--conf", "spark.eventLog.rolling.enabled=false", "--conf", "spark.eventLog.compress=false", APP,
               "--profile", "test", "--run-id", run, "--reference-us", str(REFERENCE), "--runtime-root", state,
               "--mode", mode]
    if bounded:
        command.append("--available-now")
    with log.open("w", encoding="utf-8") as stream:
        process = subprocess.Popen(command, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            yield process
        finally:
            if process.poll() is None:
                if not bounded:
                    # The Spark JVM is the launcher PID. Signal its Python driver for app-level drain.
                    candidates = []
                    for path in Path(f"/proc/{process.pid}/task").glob("*/children"):
                        try:
                            candidates.extend(int(pid) for pid in path.read_text().split())
                        except FileNotFoundError:
                            continue
                    for pid in set(candidates):
                        try:
                            if os.fsencode(APP) in Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0"):
                                os.kill(pid, 15)
                                break
                        except ProcessLookupError:
                            continue
                    else:
                        process.terminate()
                try:
                    process.wait(timeout=55)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    process.wait(timeout=15)
                    raise
    if process.returncode != 0:
        raise AssertionError(f"Spark exit {process.returncode}.\n" + "\n".join(log.read_text(errors="replace").splitlines()[-30:]))
    [event_log] = [path for path in events.iterdir() if path.is_file() and not path.name.startswith(".")]
    with event_log.open(encoding="utf-8") as stream:
        environment = next(event for event in map(json.loads, stream)
                           if event["Event"] == "SparkListenerEnvironmentUpdate")
    effective_master = environment["Spark Properties"]["spark.master"]
    assert effective_master == master, (run, master, effective_master)
    print(f"PASS effective Spark master for {run}: {effective_master}", flush=True)


def rows(snapshot):
    return [(row["start_utc"], row["end_utc"], row["language"], row["count"], row["posts"], row["share_percent"])
            for row in snapshot["rows"]]


def cut(progress, topic, start, end, invalid=0):
    assert progress["input"] == end - start
    # Spark uses a null start offset on the first batch and reads the recorded initial offset.
    if start:
        assert progress["start"] == {topic: {"0": start}}, progress
    assert progress["end"] == {topic: {"0": end}}, progress
    assert progress["wire"] == {"received": end - start, "invalid": invalid, "valid": end - start - invalid}, progress


def complete_recovery(suffix, state, logs):
    run, log = f"wp05-main-{suffix}", logs / "complete.log"
    topic = topic_for(run)
    create(run)
    fixture = VECTORS["clean_ingress"]["expected_wire_values"]
    failures = [row["raw"].encode() for row in C01["raw_cases"] if not row["expected_accept"]]
    failures += [b"\xff", json.dumps(wire(REFERENCE + 60_000_001, "it")).encode()]
    # Send the second UTC window in descending event-time order, including its exact start.
    end = publish(run, 0, [*fixture, *failures, wire(START + 70_000_000, "fr"),
                           wire(START + 60_000_000, "en", "fr")])
    expected_second = [(*UTC2, "en", 1, 2, 50.0), (*UTC2, "fr", 2, 2, 100.0)]
    with application(run, state, log, master="local[*]") as process:
        first = wait_progress(process, log, topic, end)
        cut(first, topic, 0, end, len(failures))
        snapshot = messages(log, "OUTPUT")[-1]
        assert snapshot["stage"] == "preliminary"
        assert rows(snapshot) == [(*UTC1, "ar", 2, 3, 66.67), (*UTC1, "en", 2, 3, 66.67), *expected_second]
    identity, = messages(log, "START")
    assert messages(log, "STOP")[-1]["processed_end"] == {topic: {"0": end}}
    print(f"PASS Complete [0,{end}): {first['wire']}; rows={rows(snapshot)}; graceful processed end={end}", flush=True)

    prior = end
    end = publish(run, prior, [fixture[2]])  # A byte-equivalent delivered record counts again under C01.
    restart = logs / "restart.log"
    with application(run, state, restart, bounded=True, master="local[*]") as process:
        after = wait_progress(process, restart, topic, end)
        cut(after, topic, prior, end)
    second, = messages(restart, "START")
    assert second["query_id"] == identity["query_id"] and second["run_id"] != identity["run_id"]
    snapshot = messages(restart, "OUTPUT")[-1]
    assert rows(snapshot) == [(*UTC1, "ar", 3, 4, 75.0), (*UTC1, "en", 2, 4, 50.0), *expected_second]
    print(f"PASS restarted app [{prior},{end}): same query ID, new run ID; rows={rows(snapshot)}", flush=True)

    reset, reset_log = f"wp05-reset-{suffix}", logs / "reset.log"
    create(reset)
    end = publish(reset, 0, [wire(START, "it")])
    with application(reset, state, reset_log, bounded=True) as process:
        cut(wait_progress(process, reset_log, topic_for(reset), end), topic_for(reset), 0, end)
    assert messages(reset_log, "START")[0]["query_id"] != identity["query_id"]
    assert rows(messages(reset_log, "OUTPUT")[-1]) == [(*UTC1, "it", 1, 1, 100.0)]
    assert (state / "checkpoints" / f"test-{run}" / "metadata").exists()
    print("PASS isolated reset [0,1): new topic, query and checkpoint. Prior checkpoint still exists.", flush=True)


def append_late(suffix, state, logs):
    run, log = f"wp05-append-{suffix}", logs / "append.log"
    topic = topic_for(run)
    create(run)
    batches = VECTORS["append_watermark"]["batches"]
    end = publish(run, 0, batches[0]["records"])
    sequence = []
    with application(run, state, log, mode="append") as process:
        first = wait_progress(process, log, topic, end)
        cut(first, topic, 0, end)
        sequence.append(first)
        assert not messages(log, "OUTPUT")
        for source in batches[1:]:
            start = end
            end = publish(run, start, source["records"])
            item = wait_progress(process, log, topic, end)
            cut(item, topic, start, end)
            sequence.append(item)
    outputs = [entry for entry in messages(log, "OUTPUT") if entry["rows"]]
    final_rows = [row for snapshot in outputs for row in rows(snapshot)]
    assert all(entry["stage"] == "final" for entry in outputs)
    assert final_rows == [(*UTC1, "ar", 2, 3, 66.67), (*UTC1, "en", 2, 3, 66.67)]
    assert sequence[-1]["late_contributions"] == 2, sequence[-1]  # Late it tag plus the denominator row.
    progress = messages(log, "PROGRESS")
    finalized_batches = {row["batch"] for row in outputs}
    removed = sum(row["removed_state_rows"] for row in progress if row["batch"] in finalized_batches)
    assert removed == 3, progress  # Two language keys and the post denominator were finalized.
    assert messages(log, "STOP")[-1]["processed_end"] == {topic: {"0": 6}}
    print(f"PASS Append [0,3),[3,4),[4,5),[5,6): finalized={final_rows}; "
          f"watermark/late={[(row['batch'], row['watermark'], row['late_contributions']) for row in sequence]}; "
          f"removed={removed}", flush=True)


def wp04_replay(python_tree, suffix, state, logs):
    run, log = f"wp05-replay-{suffix}", logs / "replay.log"
    topic = topic_for(run)
    create(run)
    data = ("\n".join(VECTORS["replay_file_reference"]["physical_lines"]) + "\n").encode()
    capture = python_tree / f"data/fallback/{run}/session.jsonl"
    capture.parent.mkdir(parents=True)
    capture.write_bytes(data)
    manifest = {"session": run, "provenance": "synthetic", "endpoint": "synthetic fixture",
                "capture_start_us": REFERENCE - 1_000_000, "capture_end_us": REFERENCE, "record_count": 2,
                "records_per_second": 2, "minimization": "I03", "sha256": hashlib.sha256(data).hexdigest(),
                "access_and_retention": "private test fixture"}
    capture.with_suffix(".manifest.json").write_text(json.dumps(manifest))
    producer = subprocess.run([sys.executable, python_tree / "producer/src/producer.py", "replay", "--input", capture,
                               "--topic", topic], cwd=python_tree, capture_output=True, text=True, timeout=25)
    assert producer.returncode == 0, producer.stderr
    counts = json.loads(producer.stdout.splitlines()[-1])["counts"]
    assert counts["acknowledged"] == 2 and counts["pending_delivery"] == 0
    with consumer() as reader:
        assert bounds(reader, topic) == (0, 2)
        reader.assign([TopicPartition(topic, 0, 0)])
        for offset, expected in enumerate(VECTORS["replay_file_reference"]["expected_wire_values"]):
            item = reader.poll(3)
            assert item and not item.error() and item.offset() == offset
            assert item.key() is None and not item.headers() and json.loads(item.value()) == expected
    with application(run, state, log, bounded=True) as process:
        cut(wait_progress(process, log, topic, 2), topic, 0, 2)
    output = rows(messages(log, "OUTPUT")[-1])
    assert output == [(*UTC1, "ar", 2, 2, 100.0), (*UTC1, "en", 2, 2, 100.0)]
    print(f"PASS WP04 actual producer to WP05 streaming [0,2), two broker ACKs, recorded times preserved: {output}", flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--python-tree", required=True, type=Path, help="detached checkout of reviewed WP04")
    cli.add_argument("--only", choices=("complete", "append", "replay"))
    args = cli.parse_args()
    os.environ.update(JAVA_HOME="/usr/lib/jvm/java-21-openjdk-amd64", PYSPARK_PYTHON="/usr/bin/python3",
                      SPARK_LOCAL_IP="127.0.0.1", TZ="Africa/Cairo")
    os.umask(0o077)
    suffix = uuid4().hex[:10]
    state = RUNTIME / "spark-wp05" / f"tests-{suffix}"
    print(f"Synthetic run suffix {suffix}. Private Spark state stored under {state.name}.", flush=True)
    with tempfile.TemporaryDirectory(prefix="wp05-logs-") as temporary:
        logs = Path(temporary)
        if args.only in (None, "complete"):
            complete_recovery(suffix, state, logs)
        if args.only in (None, "append"):
            append_late(suffix, state, logs)
        if args.only in (None, "replay"):
            wp04_replay(args.python_tree, suffix, state, logs)
