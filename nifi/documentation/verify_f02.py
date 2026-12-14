"""Focused synthetic integration test of the imported WP02 DetectDuplicate flow."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
from queue import Queue
import signal
import subprocess
import sys
from threading import Thread
import time
from uuid import uuid4

from confluent_kafka.admin import AdminClient, NewTopic
from websockets.sync.server import serve

from verify_mode_a import (API, BOOTSTRAP, DEFAULTS, FIXTURE, PROJECT, RUNTIME, VECTORS, configure, counters,
                           exact_messages, import_for_test, latest, provider, queue_count, set_cache_services,
                           set_state, wait_until)
from verify_recovery import broker, flow_input


TTL = 20
RUNNING = ("prepare", "received", "live_lane", "extract", "disposition", "capture_switch", "language_filter", "normalize",
           "finish", "cache", "topic", "admitted", "publish", "retry", "acknowledged", "cleanup", "duplicate", "filtered",
           "invalid", "pending_classification", "publish_failed", "adapter_failure", "source_failure", "mock")


@contextmanager
def local_source():
    messages = Queue()

    def sender(websocket):
        while (message := messages.get()) is not None:
            websocket.send(json.dumps(message))

    with serve(sender, "127.0.0.1", 0) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"ws://127.0.0.1:{server.socket.getsockname()[1]}", messages.put
        finally:
            messages.put(None)
            server.shutdown()
            worker.join(timeout=3)


def make_topics(topics):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for topic, future in admin.create_topics([NewTopic(name, 1, 1) for name in topics], operation_timeout=5).items():
        future.result(10)
        wait_until(lambda: latest(topic) == (0, 0), "new isolated Kafka topic")


def run_python(args, run, topic, frames, expected):
    with local_source() as (endpoint, send):
        for frame in frames:
            send(frame)
        proc = subprocess.Popen([sys.executable, args.python_tree / "producer/src/producer.py", "mock",
                                 "--topic", topic, "--endpoint", endpoint, "--run-id", run + "-b",
                                 "--reference-us", str(FIXTURE["reference_clock_us"])],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            wait_until(lambda: latest(topic)[1] == len(expected), "Python parity output")
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
            try:
                out, _ = proc.communicate(timeout=18)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
                raise
        assert proc.returncode == 0
        result = json.loads(out.splitlines()[-1])["counts"]
        assert result["acknowledged"] == len(expected) and result["duplicate"] == 1
    exact_messages(topic, expected, console=True)


def verify(args):
    api = API(args.api)
    run = "wp02-" + uuid4().hex[:10]
    stage = args.stage / run
    stage.mkdir(mode=0o700, parents=True)
    key = stage / "synthetic-hmac"
    key.touch(mode=0o600)
    key.write_bytes(bytes.fromhex(FIXTURE["hmac"]["test_only_key_hex"]))
    a, b = (f"{PROJECT['topic']}-test-{lane}-{run}" for lane in ("a", "b"))
    frames = [provider(case["identity"], case["langs"], case["operation"]) for case in VECTORS["attempts"]]
    oracle = VECTORS["expected_wire_values"]
    expected = list(oracle)
    print(f"F02 {run}: {a} and {b}", flush=True)
    with local_source() as (endpoint, send):
        params = DEFAULTS | json.loads(args.cache_parameters.read_text()) | {
            "Normal topic": a, "Synthetic socket": endpoint,
            "Script directory": str(Path(__file__).resolve().parents[1] / "flows"),
            "Jackson directory": str(RUNTIME / "tools/nifi-1.28.1/work/nar/extensions/"
                                     "nifi-kafka-2-6-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies"),
            "HMAC file": str(key), "Cache profile": run, "Cache entries": "3", "Cache TTL seconds": str(TTL),
            "Fixed live fixture clock": str(FIXTURE["reference_clock_us"])}
        ids = import_for_test(api, f"BLR F02 {run}", params, args.export)
        procs, services, links = (ids[name] for name in ("processors", "services", "connections"))

        def state(name, value):
            set_state(api, "processors", procs[name], value)

        def submit(markers, accepted, duplicates=0):
            before = counters(api)["duplicate"]
            for identity in markers:
                send(provider(identity, ["it"]))
            expected.extend({"schema_version": 1, "event_time_us": VECTORS["event_time_us_for_all_attempts"],
                             "languages": ["it"], "source_mode": "live"} for _ in range(accepted))
            wait_until(lambda: latest(a)[1] == len(expected), "exact test Kafka end")
            wait_until(lambda: counters(api)["duplicate"] == before + duplicates, "duplicate cut")

        def profile(value):
            state("finish", "STOPPED")
            resource = f"/processors/{procs['finish']}"
            wait_until(lambda: api.call(resource)["status"]["aggregateSnapshot"]["activeThreadCount"] == 0,
                       "idle HMAC processor")
            properties = api.call(resource)["component"]["config"]["properties"]
            configure(api, resource, config={"properties": properties | {"Profile": value}})
            wait_until(lambda: api.call(resource)["component"]["validationStatus"] == "VALID",
                       "HMAC processor validation", seconds=10)
            state("finish", "RUNNING")

        try:
            set_cache_services(api, ids, "ENABLED")
            set_state(api, "controller-services", services["mock"], "ENABLED")
            wait_until(lambda: api.call(f"/controller-services/{services['mock']}")["component"]["state"] == "ENABLED",
                       "synthetic WebSocket service")
            with broker(args.kafka_tree):
                make_topics((a, b))
                before = counters(api)
                for name in RUNNING:
                    state(name, "RUNNING")
                for frame in frames:
                    send(frame)
                wait_until(lambda: latest(a)[1] == len(expected), "first parity cut")
                wait_until(lambda: counters(api)["duplicate"] - before["duplicate"] == 1, "shared duplicate")
                exact_messages(a, expected, console=True)
                submit(("j", "k", "l", "j", "m", "j", "j"), 5, 2)
                print("PASS FIFO capacity 3: older key re-admitted after eviction; retained repeats suppressed.", flush=True)
                start = time.monotonic()
                submit(("p", "p"), 1, 1)
                profile(run + "-other")
                submit(("p", "p"), 1, 1)
                assert time.monotonic() - start < TTL
                profile("#{Cache profile}")
                print("PASS same private identity scoped to two profiles in the same active cache.", flush=True)
                submit(("ttl", "ttl"), 1, 1)
                time.sleep(TTL + 1)
                submit(("ttl",), 1)
                print(f"PASS duplicate before age-off and admitted again after {TTL} s.", flush=True)
                state("retry", "STOPPED")
                exact_messages(a, expected)
            before_retry = len(expected)
            send(provider("retry-f02", ["nl"]))
            wait_until(lambda: queue_count(api, links["publish:retry"]) == 1, "admitted retry with Kafka stopped")
            admitted_cut = flow_input(api, procs["cache"])
            with broker(args.kafka_tree):
                assert latest(a) == (0, before_retry)
                state("retry", "RUNNING")
                expected.append({"schema_version": 1, "event_time_us": VECTORS["event_time_us_for_all_attempts"],
                                 "languages": ["nl"], "source_mode": "live"})
                wait_until(lambda: latest(a)[1] == len(expected), "exact retry acknowledgement")
                exact_messages(a, expected, console=True)
                assert flow_input(api, procs["cache"]) == admitted_cut
                print(f"PASS retry bypass after admission: partition 0 [{before_retry},{len(expected)}), "
                      "no new DetectDuplicate input.", flush=True)
                set_state(api, "controller-services", services["cache_server"], "DISABLED")
                wait_until(lambda: api.call(f"/controller-services/{services['cache_server']}")["component"]["state"] ==
                           "DISABLED", "cache outage")
                send(provider("cache-unavailable", ["es"]))
                wait_until(lambda: queue_count(api, links["pending_classification:hold"]) == 1,
                           "cache failure retained for reconciliation")
                exact_messages(a, expected)
                state("mock", "STOPPED")
                run_python(args, run, b, frames, oracle)
                print("PASS synthetic parity: A and B matched the shared four-field oracle at partition 0 [0,3).",
                      flush=True)
                print(f"PASS cache failure held without publication; final Kafka A [0,{len(expected)}) and B [0,3).",
                      flush=True)
        finally:
            for name in reversed(RUNNING):
                state(name, "STOPPED")
            set_state(api, "controller-services", services["mock"], "DISABLED")
            set_cache_services(api, ids, "DISABLED")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:18082/nifi-api")
    parser.add_argument("--cache-parameters", required=True, type=Path)
    parser.add_argument("--kafka-tree", required=True, type=Path)
    parser.add_argument("--python-tree", required=True, type=Path)
    parser.add_argument("--stage", required=True, type=Path)
    parser.add_argument("--export", required=True, type=Path)
    verify(parser.parse_args())
