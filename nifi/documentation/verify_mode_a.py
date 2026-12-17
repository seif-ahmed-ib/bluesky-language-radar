"""Exercise the actual backup flow against an isolated NiFi API and local Kafka."""

import argparse
import asyncio
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from websockets.asyncio.server import serve


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "nifi/flows"))
from build_flow import API, CACHE_SERVICES, DEFAULTS, PROJECT, build, configure, context_parameters, entity, export


RUNTIME = Path.home() / "blr-runtime"
FIXTURE = json.loads((ROOT / "tests/integration/m02_integration_vectors.json").read_text())
VECTORS = FIXTURE["clean_ingress"]
BOOTSTRAP = PROJECT["bootstrap_servers"]
KAFKA = RUNTIME / "tools/kafka_2.13-4.2.2/bin"


def wait_until(check, label, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = check()
        except KafkaException:
            result = None  # Topic metadata can precede leader readiness during startup.
        if result:
            return result
        time.sleep(0.2)
    raise AssertionError(f"Timed out waiting for {label}.")


def set_state(api, kind, identifier, state):
    resource = f"/{kind}/{identifier}"
    current = api.call(resource)
    api.call(resource + "/run-status", {"revision": current["revision"], "state": state}, "PUT")


def set_cache_services(api, ids, state):
    if state == "ENABLED":
        subprocess.run(["systemctl", "is-active", "--quiet", "blr-nifi-cache-guard.service"], check=True)
    for name in CACHE_SERVICES if state == "ENABLED" else reversed(CACHE_SERVICES):
        service = ids["services"][name]
        resource = f"/controller-services/{service}"
        if api.call(resource)["component"]["state"] != state:
            set_state(api, "controller-services", service, state)
        wait_until(lambda: api.call(resource)["component"]["state"] == state, name)


def queue_count(api, identifier):
    status = api.call(f"/flow/connections/{identifier}/status")["connectionStatus"]["aggregateSnapshot"]
    return status["flowFilesQueued"]


def counters(api):
    rows = api.call("/counters")["counters"]["aggregateSnapshot"]["counters"]
    result = Counter()
    for row in rows:
        if row["name"].startswith("BLR ") and row["context"] == "All UpdateCounter's":
            result[row["name"][4:]] += row["valueCount"]
    return result


def consumer():
    return closing(Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"wp02-{uuid4().hex}",
                             "enable.auto.commit": False, "allow.auto.create.topics": False, "log_level": 0}))


def latest(topic):
    with consumer() as reader:
        return reader.get_watermark_offsets(TopicPartition(topic, 0), timeout=3)


def exact_messages(topic, expected, end=None, console=False):
    expected = list(expected)
    end = len(expected) if end is None else end
    assert latest(topic) == (0, end)
    actual = []
    with consumer() as reader:
        reader.assign([TopicPartition(topic, 0, 0)])
        for index in range(len(expected)):
            item = reader.poll(4)
            assert item and not item.error() and item.offset() == index and item.key() is None and not item.headers()
            actual.append(json.loads(item.value().decode("utf-8")))
    key = lambda value: json.dumps(value, sort_keys=True)
    assert sorted(actual, key=key) == sorted(expected, key=key), (actual, expected)
    if console:
        output = subprocess.check_output([KAFKA / "kafka-console-consumer.sh", "--bootstrap-server", BOOTSTRAP,
                                          "--topic", topic, "--partition", "0", "--offset", "0", "--max-messages",
                                          str(end), "--timeout-ms", "10000"], text=True, stderr=subprocess.DEVNULL,
                                         timeout=25)
        assert [json.loads(line) for line in output.splitlines()] == actual
    assert latest(topic) == (0, end)


def provider(identity, tags, operation="create", timestamp=None):
    return {"kind": "commit", "did": "synthetic-test-only", "time_us": timestamp or VECTORS["event_time_us_for_all_attempts"],
            "commit": {"operation": operation, "collection": "app.bsky.feed.post", "rkey": identity,
                       "record": {"langs": tags}}}


async def offset(topic, end):
    await asyncio.to_thread(wait_until, lambda: latest(topic)[1] >= end, "Kafka isolated cut")


def import_for_test(api, name, params, path):
    # Generate the same sanitized file that will be delivered and execute the imported copy.
    template = build(api, name + " stopped template", DEFAULTS)
    export(api, template["group"], path)
    definition = json.loads(path.read_text())
    for context in definition["parameterContexts"].values():
        assert {item["name"]: item["value"] for item in context["parameters"]} == {
            key: value or None for key, value in DEFAULTS.items()}
    assert "/mnt/c/" not in path.read_text() and "/home/seif" not in path.read_text()
    upload = subprocess.check_output([
        "curl", "-fsS", "-F", f"groupName={name}", "-F", "positionX=480", "-F", "positionY=480",
        "-F", "clientId=wp02-fix-test", "-F", f"file=@{path};type=application/json",
        f"{api.url}/process-groups/{template['root']}/process-groups/upload"], text=True, timeout=25)
    group = json.loads(upload)["id"]
    parent = f"/process-groups/{group}"
    context = api.call("/parameter-contexts", entity({"name": name + " synthetic settings",
                                                       "parameters": context_parameters(params)}))["id"]
    configure(api, parent, parameterContext={"id": context})
    processors = api.call(parent + "/processors")["processors"]
    services = api.call(f"/flow/process-groups/{group}/controller-services?includeAncestorGroups=false")["controllerServices"]
    assert len(processors) == len(template["processors"])
    assert all(item["component"]["state"] == ("DISABLED" if item["component"]["name"] == "Genuine WebSocket" else "STOPPED")
               for item in processors)
    assert len(services) == len(template["services"])
    assert all(item["component"]["state"] == "DISABLED" for item in services)

    def imported_ids(entries, originals, endpoint):
        imported = {item["component"]["name"]: item["id"] for item in entries}
        return {key: imported[api.call(f"/{endpoint}/{pid}")["component"]["name"]] for key, pid in originals.items()}

    proc_ids = imported_ids(processors, template["processors"], "processors")
    service_ids = imported_ids(services, template["services"], "controller-services")
    [hold] = api.call(parent + "/output-ports")["outputPorts"]
    [terminal] = api.call(parent + "/funnels")["funnels"]
    hold, terminal = hold["id"], terminal["id"]
    proc_keys = {pid: key for key, pid in (proc_ids | {"hold": hold, "terminal": terminal}).items()}
    links = {}
    for item in api.call(parent + "/connections")["connections"]:
        link = item["component"]
        key = f"{proc_keys[link['source']['id']]}:{proc_keys[link['destination']['id']]}"
        original = api.call(f"/connections/{template['connections'][key]}")["component"]
        assert link.get("selectedRelationships", []) == original.get("selectedRelationships", []), key
        for field in ("backPressureObjectThreshold", "backPressureDataSizeThreshold", "flowFileExpiration"):
            assert link[field] == original[field], (key, field)
        links[key] = item["id"]
    assert links.keys() == template["connections"].keys()
    print(f"PASS actual stopped sanitized export/import: {len(proc_ids)} processors, {len(links)} connections, "
          "one native Funnel, one Hold port, unchanged imported queue bounds, "
          f"{len(service_ids)} disabled controller services and disabled genuine source.", flush=True)
    return {"group": group, "processors": proc_ids, "services": service_ids, "connections": links, "hold": hold}


async def verify_capture(args, api, params, stage, run):
    capture_dir = stage / "capture"
    capture_dir.mkdir(mode=0o700)
    replay = FIXTURE["replay_file_reference"]
    sent = False

    async def frames(socket):
        nonlocal sent
        if not sent:
            sent = True
            for index, line in enumerate(replay["physical_lines"]):
                if index:
                    await asyncio.sleep(0.4)
                event = json.loads(line)
                event.update(did="synthetic-test-only", handle="synthetic-test-only")
                event["commit"]["rkey"] = "capture-fixture"
                event["commit"]["record"]["text"] = "synthetic-test-only"
                await socket.send(json.dumps(event))
        await socket.wait_closed()

    async with serve(frames, "127.0.0.1", 0) as server:
        endpoint = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        group = await asyncio.to_thread(build, api, f"BLR WP02 capture {run}", params | {
            "Synthetic socket": endpoint, "Capture mode": "true", "Capture directory": str(capture_dir)})
        ids = group["processors"]
        service = group["services"]["mock"]
        running = ("prepare", "received", "live_lane", "extract", "disposition", "capture_switch", "language_filter",
                   "minimize", "merge_capture", "seal_capture", "archive", "manifest", "archive_manifest", "mock")
        try:
            set_state(api, "controller-services", service, "ENABLED")
            wait_until(lambda: api.call(f"/controller-services/{service}")["component"]["state"] == "ENABLED",
                       "capture Jetty service")
            for name in running:
                set_state(api, "processors", ids[name], "RUNNING")
            manifests = await asyncio.to_thread(wait_until, lambda: list(capture_dir.glob("*.manifest.json")),
                                                "native capture data and manifest")
        finally:
            for name in reversed(running):
                set_state(api, "processors", ids[name], "STOPPED")
            set_state(api, "controller-services", service, "DISABLED")
    assert len(manifests) == 1
    archive = manifests[0].with_suffix("").with_suffix(".jsonl")
    sys.path.insert(0, str(args.python_tree / "producer/src"))
    from replay import read_capture
    manifest, digest, data = read_capture(archive)
    assert manifest["provenance"] == "synthetic" and manifest["endpoint"] == endpoint
    assert manifest["record_count"] == 2 and digest == manifest["sha256"]
    assert manifest["capture_end_us"] - manifest["capture_start_us"] >= 300_000, manifest
    assert [json.loads(line) for line in data] == [json.loads(line) for line in replay["physical_lines"]]
    assert archive.stat().st_mode & 0o777 == manifests[0].stat().st_mode & 0o777 == 0o600
    print(f"PASS NiFi PutFile capture, WP04 verified I03 manifest, original event times, 2 lines, SHA-256 {digest}.", flush=True)
    return archive, manifests[0]


async def main(args):
    tls_params = json.loads(args.cache_parameters.read_text())
    run = "wp02-" + uuid4().hex[:10]
    stage = args.nifi_runtime / "fixtures" / run
    stage.mkdir(parents=True)
    replay_inbox = stage / "replay-inbox"
    replay_inbox.mkdir()
    manual = args.python_tree / "runtime/inbox" / run / "ready"
    manual.mkdir(parents=True)
    key = stage / "synthetic.key"
    key.touch(mode=0o600)
    key.write_bytes(bytes.fromhex(FIXTURE["hmac"]["test_only_key_hex"]))
    topics = {lane: f"{PROJECT['topic']}-test-{lane}-{run}" for lane in ("a", "b", "replay")}
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for topic, future in admin.create_topics([NewTopic(name, 1, 1) for name in topics.values()], operation_timeout=5).items():
        future.result(10)
        assert wait_until(lambda: latest(topic) == (0, 0), "new topic")

    events = [json.dumps(provider(case["identity"], case["langs"], case["operation"])) for case in VECTORS["attempts"]]
    events.insert(1, b"\xff")
    events += ['{"kind":"commit","kind":"commit"}', '{"kind":"identity","time_us":[]}',
               '{"kind":"commit","commit":{"collection":"app.bsky.feed.post","operation":"create"},"time_us":"bad"}']
    continue_a = asyncio.Event()
    a_done = asyncio.Event()
    sent_a = False
    later = VECTORS["window_start_us"] + 60_000_000

    async def a_socket(socket):
        nonlocal sent_a
        if not sent_a:
            sent_a = True
            for frame in events:
                await socket.send(frame)
            await continue_a.wait()
            await socket.send(json.dumps(provider("marker", ["FR-ca", " DE ", "JA_JP", "EN", "fr", "???"],
                                                  timestamp=later)))
            a_done.set()
        await socket.wait_closed()

    async def b_socket(socket):
        for frame in events:
            await socket.send(frame)
        await socket.wait_closed()

    api = API(args.api)
    ids = None
    print(f"WP02_RUN={run}", flush=True)
    async with serve(a_socket, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        jar_dir = (RUNTIME / "tools/nifi-1.28.1/work/nar/extensions/"
                   "nifi-kafka-2-6-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies")
        params = DEFAULTS | tls_params | {"Normal topic": topics["a"], "Replay topic": topics["replay"], "Synthetic socket": url,
                             "Manual ready": str(manual), "Replay inbox": str(replay_inbox),
                             "Replay manifest": str(stage / "session.manifest.json"),
                             "Script directory": str(ROOT / "nifi/flows"), "Jackson directory": str(jar_dir),
                             "HMAC file": str(key), "Fixed live fixture clock": str(FIXTURE["reference_clock_us"]),
                             "Cache profile": run, "Capture directory": str(stage)}
        ids = await asyncio.to_thread(import_for_test, api, f"BLR WP02 Backup {run}", params,
                                      args.export or stage / "sanitized-flow.json")
        print(f"Isolated NiFi group {ids['group']}, {len(ids['processors'])} processors.", flush=True)
        (stage / "ids.json").write_text(json.dumps(ids))
        before = counters(api)
        try:
            set_cache_services(api, ids, "ENABLED")
            set_state(api, "controller-services", ids["services"]["mock"], "ENABLED")
            wait_until(lambda: api.call(f"/controller-services/{ids['services']['mock']}")["component"]["state"] == "ENABLED",
                       "Jetty service enabled")
            for name, pid in ids["processors"].items():
                if name not in {"cleanup", "publish", "genuine", "replay", "mock"}:
                    set_state(api, "processors", pid, "RUNNING")
            set_state(api, "processors", ids["processors"]["mock"], "RUNNING")
            queued = await asyncio.to_thread(wait_until, lambda: (
                queue_count(api, ids["connections"]["admitted:publish"]) >= 2), "backpressure threshold")
            assert queued and latest(topics["a"]) == (0, 0)
            print("PASS backpressure: stopped publisher, 2 queued, Kafka [0,0).", flush=True)
            set_state(api, "processors", ids["processors"]["publish"], "RUNNING")
            await offset(topics["a"], 3)
            expected = VECTORS["expected_wire_values"]
            await asyncio.to_thread(exact_messages, topics["a"], expected, console=True)

            cli = subprocess.run([sys.executable, args.python_tree / "producer/src/manual_input.py", "JA, pt-BR, ja",
                                  "--run-id", run], capture_output=True, text=True, timeout=10, check=True)
            event_time = int(re.search(r"UTC epoch us (\d+)", cli.stdout)[1])
            manual_wire = {"schema_version": 1, "event_time_us": event_time, "languages": ["ja", "pt"], "source_mode": "manual"}
            await offset(topics["a"], 4)
            outlet = ids["connections"]["terminal:cleanup"]
            await asyncio.to_thread(wait_until, lambda: queue_count(api, outlet) == 11,
                                    "all four dispositions queued behind the stalled cleanup")
            stalled = counters(api) - before
            assert all(stalled[key] == value for key, value in
                       {"invalid": 3, "filtered": 3, "duplicate": 1, "acknowledged": 4}.items()), stalled
            assert len(list((manual.parent / "pending").glob("*.json"))) == 1
            set_state(api, "processors", ids["processors"]["cleanup"], "RUNNING")
            await asyncio.to_thread(wait_until, lambda: queue_count(api, outlet) == 0 and
                                    not list((manual.parent / "pending").glob("*.json")),
                                    "Funnel outlet drain and manual claim removal")
            assert latest(topics["a"]) == (0, 4)
            print("PASS cleanup stall: 11 terminal records queued, including one retained manual claim; "
                  "queue and pending claim drained with Kafka unchanged at [0,4).", flush=True)
            continue_a.set()
            await asyncio.wait_for(a_done.wait(), timeout=5)
            await offset(topics["a"], 5)
            expected_a = expected + [manual_wire, {"schema_version": 1, "event_time_us": later,
                                                   "languages": ["fr", "de", "ja"], "source_mode": "live"}]
            await asyncio.to_thread(exact_messages, topics["a"], expected_a, console=True)
            await asyncio.to_thread(wait_until, lambda: not list(manual.glob("*.json")) and
                                    not list((manual.parent / "pending").glob("*.json")), "manual ACK cleanup")
            cut_a = counters(api) - before
            assert all(cut_a[key] == value for key, value in {"received": 12, "invalid": 3, "filtered": 3,
                                                               "duplicate": 1, "admitted": 5, "acknowledged": 5}.items()), cut_a
            print(f"PASS Mode A Kafka [0,5), manual plus subsequent socket event; counters {dict(cut_a)}.", flush=True)

            set_state(api, "processors", ids["processors"]["mock"], "STOPPED")
            archive, manifest = await verify_capture(args, api, params, stage, run)
            shutil.copyfile(manifest, stage / "session.manifest.json")
            shutil.copyfile(archive, replay_inbox / "session.jsonl")
            set_state(api, "processors", ids["processors"]["replay"], "RUNNING")
            await offset(topics["replay"], 2)
            await asyncio.to_thread(exact_messages, topics["replay"], FIXTURE["replay_file_reference"]["expected_wire_values"],
                                    console=True)
            shutil.copyfile(archive, replay_inbox / "session.jsonl")
            await asyncio.to_thread(wait_until, lambda: counters(api)["duplicate"] - before["duplicate"] >= 3,
                                    "same capture coordinate deduplication")
            assert latest(topics["replay"]) == (0, 2)
            print("PASS replay [0,2): manifest, two distinct line coordinates, replay retry suppressed.", flush=True)
            from replay import new_manifest, save_capture
            malformed = b"{\n"
            bad_archive = stage / "malformed.jsonl"
            now = time.time_ns() // 1000
            save_capture(bad_archive, malformed, new_manifest("malformed", url, now - 1_000_000, now, 1, malformed))
            invalid_before = counters(api)["invalid"]
            shutil.copyfile(stage / "malformed.manifest.json", stage / "session.manifest.json")
            shutil.copyfile(bad_archive, replay_inbox / "malformed.jsonl")
            await asyncio.to_thread(wait_until, lambda: counters(api)["invalid"] == invalid_before + 1,
                                    "verified manifest with malformed line")
            assert latest(topics["replay"]) == (0, 2)
            print("PASS malformed I03 line classified invalid without a new Kafka offset.", flush=True)
        finally:
            continue_a.set()
            for name, pid in ids["processors"].items():
                if name != "genuine":
                    set_state(api, "processors", pid, "STOPPED")
            set_state(api, "controller-services", ids["services"]["mock"], "DISABLED")
            set_cache_services(api, ids, "DISABLED")

    async with serve(b_socket, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        proc = await asyncio.create_subprocess_exec(sys.executable, args.python_tree / "producer/src/producer.py", "mock",
                                                     "--topic", topics["b"], "--endpoint", url, "--run-id", run + "-b",
                                                     "--reference-us", str(FIXTURE["reference_clock_us"]),
                                                     stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            await offset(topics["b"], 3)
        finally:
            if proc.returncode is None:
                proc.send_signal(signal.SIGTERM)
            out, stderr = await asyncio.wait_for(proc.communicate(), 15)
            assert proc.returncode == 0, stderr.decode()
        cut_b = json.loads(out.decode().splitlines()[-1])["counts"]
        assert all(cut_b.get(key) == value for key, value in {"received": 10, "invalid": 3, "filtered": 3,
                                                              "duplicate": 1, "admitted": 3, "acknowledged": 3}.items()), cut_b
    exact_messages(topics["b"], expected, console=True)
    print("PASS A/B normalized parity: A [0,3) and B [0,3) equal the shared wire oracle. "
          "Both classified 3 invalid, 3 filtered, 1 duplicate and 3 acknowledged fixture events.", flush=True)
    print(json.dumps({"run": run, "topics": topics, "group": ids["group"], "fixture_reference_us": time.time_ns() // 1000}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:18082/nifi-api")
    parser.add_argument("--python-tree", required=True, type=Path)
    parser.add_argument("--nifi-runtime", required=True, type=Path)
    parser.add_argument("--cache-parameters", required=True, type=Path, help="Private synthetic TLS parameter JSON")
    parser.add_argument("--export", type=Path)
    asyncio.run(main(parser.parse_args()))
