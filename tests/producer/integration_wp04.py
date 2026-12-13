"""WP04 opt-in synthetic integration. Run with an existing local broker."""

import argparse
import asyncio
from contextlib import closing
import json
import re
import signal
import sys
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from test_wp04 import ROOT, VECTORS, post
from manual_input import inbox_path
from producer import LIVE_TOPIC, Publisher, isolated_topic, kafka_client
from records import PROJECT, wire_record
from replay import new_manifest, read_capture, save_capture


def new_consumer():
    return Consumer({"bootstrap.servers": PROJECT["bootstrap_servers"], "group.id": f"wp04-{uuid4().hex}",
                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                     "allow.auto.create.topics": False})


def bounds(consumer, topic):
    return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=3)


def create(admin, topic):
    admin.create_topics([NewTopic(topic, PROJECT["partition_count"], 1)], operation_timeout=5)[topic].result(8)
    with closing(new_consumer()) as reader:
        deadline = time.monotonic() + 8
        while True:
            try:
                assert bounds(reader, topic) == (0, 0)
                break
            except KafkaException:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.2)


def check_kafka(topic, expected):
    with closing(new_consumer()) as reader:
        assert bounds(reader, topic) == (0, len(expected))
        reader.assign([TopicPartition(topic, 0, 0)])
        for offset, value in enumerate(expected):
            item = reader.poll(3)
            assert item and item.error() is None and item.offset() == offset
            assert item.key() is None and not item.headers()
            assert json.loads(item.value().decode("utf-8")) == value
        assert bounds(reader, topic) == (0, len(expected))


async def start_cli(script, *args):
    return await asyncio.create_subprocess_exec(sys.executable, ROOT / "producer/src" / script, *args,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)


async def finish(process, expected_code=0):
    try:
        out, err = await asyncio.wait_for(process.communicate(), 20)
    except TimeoutError:
        process.kill()
        await process.wait()
        raise
    assert process.returncode == expected_code, (process.returncode, out.decode(), err.decode())
    return out.decode().splitlines(), err.decode()


def counters(lines):
    return json.loads(lines[-1])["counts"]


async def wait_cut(topic, target):
    deadline = time.monotonic() + 12
    with closing(new_consumer()) as reader:
        while time.monotonic() < deadline:
            if bounds(reader, topic)[1] >= target:
                return
            await asyncio.sleep(0.03)
    raise AssertionError(f"Expected topic to reach offset {target}.")


def uri(server):
    return f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


async def manual_a(run_id):
    lines, _ = await finish(await start_cli("manual_input.py", "EN, ar, en-US", "--run-id", run_id))
    inbox = inbox_path(run_id)
    ready, = (inbox / "ready").glob("*.json")
    submission = json.loads(ready.read_bytes())
    assert submission["langs"] == ["en", "ar"] and ready.stem == submission["submission_id"]
    assert not list((inbox / "tmp").iterdir())
    assert "active reader" in lines[0]
    await finish(await start_cli("manual_input.py", "123 ???", "--run-id", run_id), expected_code=1)
    assert len(list((inbox / "ready").glob("*.json"))) == 1
    print("PASS Mode A producer-side handoff: one atomic ready file; invalid input created no additional file.", flush=True)


async def live_mock(topic, run_id):
    fixture = VECTORS["clean_ingress"]
    events = [json.dumps(post(item["identity"], item["langs"], item["operation"],
                             fixture["event_time_us_for_all_attempts"])) for item in fixture["attempts"]]
    connected_again = asyncio.Event()
    manual_in_kafka = asyncio.Event()
    connections = 0

    async def mock(socket):
        nonlocal connections
        connections += 1
        try:
            if connections == 1:
                for payload in [*events[:4], b"\xff", '{"kind":"commit","kind":"commit"}']:
                    await socket.send(payload)
                return
            if connections == 2:
                await socket.send(events[0])  # Same identity after reconnect, then a forced read timeout.
            else:
                connected_again.set()
                await manual_in_kafka.wait()
                for payload in events[4:]:
                    await socket.send(payload)
            await socket.wait_closed()
        except ConnectionClosed:
            pass

    async with serve(mock, "127.0.0.1", 0) as server:
        process = await start_cli("producer.py", "mock", "--topic", topic, "--run-id", run_id,
                                  "--endpoint", uri(server), "--read-timeout", "1.5",
                                  "--reference-us", str(VECTORS["reference_clock_us"]))
        try:
            await asyncio.wait_for(connected_again.wait(), 12)
            await wait_cut(topic, 2)
            submitted = time.monotonic()
            lines, _ = await finish(await start_cli("manual_input.py", " JA, pt_BR, ja-JP, ??? ", "--run-id", run_id))
            event_time = int(re.search(r"UTC epoch us (\d+)", lines[0])[1])
            await wait_cut(topic, 3)
            latency = time.monotonic() - submitted
            manual_in_kafka.set()
            await wait_cut(topic, 4)
        finally:
            manual_in_kafka.set()
            if process.returncode is None:
                process.send_signal(signal.SIGTERM)
            lines, _ = await finish(process)
    expected = fixture["expected_wire_values"]
    check_kafka(topic, [*expected[:2], wire_record(event_time, ["ja", "pt"], "manual"), expected[2]])
    count = counters(lines)
    assert {k: count[k] for k in ("received", "invalid", "filtered", "duplicate", "admitted", "enqueued",
                                  "acknowledged", "pending_delivery")} == {
        "received": 10, "invalid": 2, "filtered": 2, "duplicate": 2, "admitted": 4, "enqueued": 4,
        "acknowledged": 4, "pending_delivery": 0,
    }, count
    assert count["connections"] >= 3 and count["source_timeouts"] >= 1 and count["source_reconnect_attempts"] >= 2
    assert not list((inbox_path(run_id) / "pending").iterdir())
    print(f"PASS Mode B mock: {count}; partition 0 [0,4), exact values and null keys/no headers. "
          f"Manual CLI to Kafka visibility {latency:.2f}s during the mock session.", flush=True)


async def capture_replay(topic, run_id):
    async def mock(socket):
        frame = post()
        frame["commit"]["record"]["text"] = "synthetic field omitted from capture"
        await socket.send("{")
        for _ in range(2):
            await socket.send(json.dumps(frame))

    folder = ROOT / "data/fallback" / run_id
    capture = folder / "capture.jsonl"
    async with serve(mock, "127.0.0.1", 0) as server:
        lines, _ = await finish(await start_cli("producer.py", "capture", "--endpoint", uri(server),
                                                "--output", str(capture), "--frames", "3"))
    assert lines == ["Synthetic capture saved: 2 records, 1 invalid frames."]
    manifest, _, rows = read_capture(capture)
    data = rows.read()
    assert b'"did"' not in data and b'"rkey"' not in data and b'"text"' not in data
    fixture = b"{\n" + data  # A distinct local fixture exercises physical-line handling.
    replay = folder / "replay.jsonl"
    save_capture(replay, fixture, new_manifest("replay", manifest["endpoint"], manifest["capture_start_us"],
                                              manifest["capture_end_us"], 3, fixture))
    lines, _ = await finish(await start_cli("producer.py", "replay", "--input", str(replay), "--topic", topic))
    count = counters(lines)
    expected = VECTORS["replay_file_reference"]["expected_wire_values"]
    check_kafka(topic, expected)
    assert count["received"] == 3 and count["invalid"] == 1 and count["admitted"] == count["acknowledged"] == 2
    assert count["duplicate"] == count["pending_delivery"] == 0
    print(f"PASS synthetic capture/replay: {count}; partition 0 [0,2), distinct line coordinates, "
          "original microseconds, exact values and null keys/no headers.", flush=True)


async def online(run_id):
    live_topic = isolated_topic(f"{LIVE_TOPIC}-test-b-{run_id}")
    replay_topic = isolated_topic(f"{LIVE_TOPIC}-test-replay-{run_id}")
    admin = AdminClient({"bootstrap.servers": PROJECT["bootstrap_servers"]})
    for topic in (live_topic, replay_topic):
        create(admin, topic)
    print(f"Created and verified two fresh isolated topics. REPLAY_TOPIC={replay_topic}", flush=True)
    await manual_a(f"{run_id}-a")
    await live_mock(live_topic, f"{run_id}-b")
    await capture_replay(replay_topic, run_id)


def outage(run_id):
    topic = isolated_topic(f"{LIVE_TOPIC}-test-b-{run_id}")
    publisher = Publisher(kafka_client(), topic)
    publisher.accept(lambda: ("synthetic", wire_record(1796774401000000, ["ar"], "manual"), 0, 0))
    started = time.monotonic()
    publisher.pump()
    publisher.drain()
    elapsed = time.monotonic() - started
    assert publisher.counts["admitted"] == publisher.counts["enqueued"] == publisher.counts["ambiguous"] == 1
    assert publisher.counts["acknowledged"] == publisher.counts["pending_delivery"] == 0 and elapsed < 12
    print(f"PASS broker unavailable: {publisher.counts}; bounded drain {elapsed:.2f}s.", flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", required=True)
    cli.add_argument("--outage", action="store_true", help="run only after the local broker is stopped")
    args = cli.parse_args()
    if args.outage:
        outage(args.run_id)
    else:
        asyncio.run(online(args.run_id))
