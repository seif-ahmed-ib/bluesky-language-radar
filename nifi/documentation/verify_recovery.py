"""Exercise manual claim recovery and bounded retries on a prior synthetic run."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from confluent_kafka import TopicPartition

from verify_mode_a import API, PROJECT, RUNTIME, consumer, latest, queue_count, set_cache_services, set_state, wait_until


def broker_listening():
    return subprocess.check_output(["ss", "-H", "-ltn", "sport = :9092 or sport = :9093"], text=True).strip()


@contextmanager
def broker(tree):
    launcher = tree / "kafka/scripts/local_kafka.py"
    assert not broker_listening()
    process = subprocess.Popen([sys.executable, launcher, "start"], cwd=tree)
    try:
        subprocess.run([sys.executable, launcher, "wait-ready"], check=True, timeout=58)
        yield
    finally:
        if process.poll() is None:
            subprocess.run([sys.executable, launcher, "stop"], check=True, timeout=70)
        assert process.wait(timeout=15) in (0, 143, -15) and not broker_listening()


def nifi_service(runtime, action):
    env = os.environ | {"JAVA_HOME": "/usr/lib/jvm/java-11-openjdk-amd64", "NIFI_HOME": str(runtime),
                        "NIFI_PID_DIR": str(runtime / "run"), "NIFI_LOG_DIR": str(runtime / "logs")}
    subprocess.run([runtime / "bin/nifi.sh", action], env=env, cwd=runtime, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=50)


def submit(python_tree, run, tags):
    result = subprocess.run([sys.executable, python_tree / "producer/src/manual_input.py", tags, "--run-id", run],
                            capture_output=True, text=True, check=True, timeout=12)
    return int(re.search(r"UTC epoch us (\d+)", result.stdout)[1])


def flow_input(api, identifier):
    status = api.call(f"/flow/processors/{identifier}/status")["processorStatus"]["aggregateSnapshot"]
    return status["flowFilesIn"]


def run(args):
    api = API("http://127.0.0.1:18082/nifi-api")
    assert args.nifi_runtime == RUNTIME / "wp02-nifi-backup-runtime"
    assert re.fullmatch(r"wp02-[a-f0-9]{10}", args.run)
    stage = args.nifi_runtime / "fixtures" / args.run
    ids = json.loads((stage / "ids.json").read_text())
    procs = ids["processors"]
    queues = ids["connections"]
    topic = f"{PROJECT['topic']}-test-a-{args.run}"
    pending = args.python_tree / "runtime/inbox" / args.run / "pending"
    names = [name for name in procs if name not in ("mock", "genuine", "replay")]

    def change(selected, state):
        for name in selected:
            set_state(api, "processors", procs[name], state)

    assert not broker_listening()
    try:
        set_cache_services(api, ids, "ENABLED")
        change([name for name in names if name != "retry"], "RUNNING")
        timestamp = submit(args.python_tree, args.run, "de")
        wait_until(lambda: queue_count(api, queues["publish:retry"]) == 1, "retry queue after broker refusal", 25)
        assert len(list(pending.glob("*.json"))) == 1
        change(names, "STOPPED")
        nifi_service(args.nifi_runtime, "stop")
        nifi_service(args.nifi_runtime, "start")

        def restored():
            try:
                return api.call("/flow/about")["about"]["version"] == "1.28.1"
            except OSError:
                return False
        wait_until(restored, "isolated NiFi process restart", 90)
        assert queue_count(api, queues["publish:retry"]) == 1
        assert len(list(pending.glob("*.json"))) == 1
        print("PASS one admitted retry and I02 pending claim survived an actual isolated NiFi process restart.", flush=True)

        with broker(args.kafka_tree):
            assert wait_until(lambda: latest(topic) == (0, 5), "old Kafka offset cut after restart")
            change(["publish", "retry", "acknowledged", "adapter_failure"], "RUNNING")
            wait_until(lambda: latest(topic) == (0, 6), "recovered Kafka acknowledgement")
            with consumer() as reader:
                reader.assign([TopicPartition(topic, 0, 5)])
                item = reader.poll(5)
                assert item and not item.error() and item.offset() == 5 and item.key() is None and not item.headers()
                assert json.loads(item.value()) == {"schema_version": 1, "event_time_us": timestamp,
                                                    "languages": ["de"], "source_mode": "manual"}
            ack_queue = queues["acknowledged:cleanup"]
            wait_until(lambda: queue_count(api, ack_queue) == 1, "ACK-before-cleanup queue")
            assert len(list(pending.glob("*.json"))) == 1
            print("PASS pre-ACK broker outage recovered the exact Kafka cut [5,6).", flush=True)
            change(names, "STOPPED")
            nifi_service(args.nifi_runtime, "stop")
            nifi_service(args.nifi_runtime, "start")
            wait_until(restored, "NiFi restart after ACK before cleanup", 90)
            assert queue_count(api, ack_queue) == 1
            assert len(list(pending.glob("*.json"))) == 1 and latest(topic) == (0, 6)
            change(["cleanup"], "RUNNING")
            wait_until(lambda: not list(pending.glob("*.json")), "post-restart ACK releases claim")
            assert latest(topic) == (0, 6)
            print("PASS ACK-before-cleanup claim and queue survived a NiFi restart, then cleaned up without republishing.",
                  flush=True)

        before = flow_input(api, procs["retry"])
        change(names, "RUNNING")
        submit(args.python_tree, args.run, "it")
        wait_until(lambda: queue_count(api, queues["publish_failed:hold"]) == 1, "bounded exhausted item", 40)
        attempts = flow_input(api, procs["retry"]) - before
        assert attempts == 3, attempts
        assert len(list(pending.glob("*.json"))) == 1
        change(names, "STOPPED")
        with broker(args.kafka_tree):
            assert wait_until(lambda: latest(topic) == (0, 6), "no false Kafka record after exhausted delivery")
        print(f"PASS bounded outage exhaustion, {attempts} failed publication attempts, one visible hold, no extra Kafka offset.", flush=True)
    finally:
        change(names, "STOPPED")
        set_cache_services(api, ids, "DISABLED")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    parser.add_argument("--nifi-runtime", required=True, type=Path)
    parser.add_argument("--python-tree", required=True, type=Path)
    parser.add_argument("--kafka-tree", required=True, type=Path)
    run(parser.parse_args())
