"""Operate the local WP03 broker and verify a disposable C01 fixture."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import sys
import time
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]
RUNTIME = Path.home() / "blr-runtime"
PROJECT = json.loads((ROOT / "config/project.example.json").read_text(encoding="utf-8"))
BOOTSTRAP = PROJECT["bootstrap_servers"]
LIVE_TOPIC = PROJECT["topic"]
PARTITIONS = PROJECT["partition_count"]
REPLICAS = 1  # C02 single-node baseline
TOPICS = [LIVE_TOPIC + suffix for suffix in ("", "-replay", "-test", "-test-a", "-test-b")]
SMOKE_PREFIX = f"{LIVE_TOPIC}-test-wp03-"


def properties(path):
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith(("#", "!")):
            continue
        key, separator, value = line.partition("=")
        key = key.rstrip()
        if not separator or "\\" in line or not re.fullmatch(r"[\w.-]+", key) or key in values:
            raise ValueError(f"{path.name} must use unique, plain key=value properties.")
        values[key] = value.strip()
    return values


def validate_config(path, *, initializing=False):
    native = properties(path)
    broker_port = BOOTSTRAP.removeprefix("localhost:")
    expected = {
        "process.roles": "broker,controller",
        "listeners": f"PLAINTEXT://127.0.0.1:{broker_port},CONTROLLER://127.0.0.1:9093",
        "controller.listener.names": "CONTROLLER",
        "controller.quorum.bootstrap.servers": "localhost:9093",
        "inter.broker.listener.name": "PLAINTEXT",
        "num.partitions": str(PARTITIONS),
        "offsets.topic.replication.factor": str(REPLICAS),
        "transaction.state.log.replication.factor": str(REPLICAS),
        "transaction.state.log.min.isr": str(REPLICAS),
    }
    for key, value in expected.items():
        if native.get(key) != value:
            raise ValueError(f"Kafka config mismatch for {key}. Expected {value}.")
    advertised = f"PLAINTEXT://{BOOTSTRAP}"
    if native.get("advertised.listeners") not in (advertised, f"{advertised},CONTROLLER://localhost:9093"):
        raise ValueError("advertised.listeners must advertise the C02 loopback broker.")
    protocols = native.get("listener.security.protocol.map", "").split(",")
    if not {"CONTROLLER:PLAINTEXT", "PLAINTEXT:PLAINTEXT"}.issubset(protocols):
        raise ValueError("Expected PLAINTEXT mappings for the two loopback listeners.")
    if native.get("controller.quorum.voters") or native.get("default.replication.factor", "1") != str(REPLICAS):
        raise ValueError("Expected a dynamic single-controller quorum and replication factor 1.")

    storage = Path(native.get("log.dirs", ""))
    if not storage.is_absolute() or "," in str(storage) or native.get("metadata.log.dir", str(storage)) != str(storage):
        raise ValueError("Use one absolute, shared data and metadata directory.")
    storage = storage.resolve(strict=True)
    if not storage.is_relative_to(Path.home().resolve()) or storage == Path.home().resolve():
        raise ValueError("Kafka storage must be a dedicated directory under the WSL home directory.")
    filesystem = subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE", "-T", storage], text=True).strip()
    if filesystem != "ext4":
        raise ValueError("Kafka storage must be on the WSL ext4 filesystem.")
    if initializing:
        if any(storage.iterdir()):
            raise ValueError("First-time setup requires an empty storage directory.")
    else:
        identity = properties(storage / "meta.properties")
        if not identity.get("cluster.id") or identity.get("node.id") != native.get("node.id"):
            raise ValueError("KRaft storage metadata is missing its cluster ID or has a different node ID.")
    return storage


def kafka_command(tool, *args):
    home = Path(os.environ.get("KAFKA_HOME", RUNTIME / "tools/kafka_2.13-4.2.2"))
    return [str(home / "bin" / f"kafka-{tool}.sh"), *args]


def client(tool, *args, timeout=25, stdin=None):
    try:
        result = subprocess.run(
            kafka_command(tool, "--bootstrap-server", BOOTSTRAP, *args),
            input=stdin, capture_output=True, text=True, encoding="utf-8", timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        raise ValueError(f"kafka-{tool} did not respond on {BOOTSTRAP} within {timeout} seconds.") from None
    if result.returncode:
        raise ValueError(f"kafka-{tool} exited {result.returncode} on {BOOTSTRAP}.")
    return result.stdout


def lock_path(config):
    return config.with_name(config.name + ".blr-start.lock")


def process_matches(pid, config):
    command = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    return b"kafka.Kafka" in command and os.fsencode(config) in command


def start(config):
    validate_config(config)
    # Keep this descriptor across exec so the lock lasts as long as the broker.
    fd = os.open(lock_path(config), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise ValueError("This config already has a foreground broker.") from None
    os.ftruncate(fd, 0)
    os.write(fd, str(os.getpid()).encode("ascii"))
    os.set_inheritable(fd, True)
    command = kafka_command("server-start", str(config), "--override", "auto.create.topics.enable=false")
    logs = config.parent / "blr-kafka-logs"
    logs.mkdir(mode=0o700, exist_ok=True)
    os.environ["LOG_DIR"] = str(logs)
    # Kafka startup and shutdown diagnostics stay on the local Linux filesystem.
    print(f"Starting Kafka in foreground. Check readiness in a second terminal. Logs: {logs}", flush=True)
    log_fd = os.open(logs / "console.log", os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    os.dup2(log_fd, 1)
    os.dup2(log_fd, 2)
    os.close(log_fd)
    os.execv(command[0], command)


def stop(config):
    lock = lock_path(config)
    if not lock.exists():
        print("No broker started by this launcher.")
        return
    with lock.open(encoding="ascii") as state:
        try:
            fcntl.flock(state, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pid = int(state.read())
        else:
            print("Broker already stopped.")
            return

    process = os.pidfd_open(pid)
    try:
        if not process_matches(pid, config):
            raise ValueError("The recorded process is still starting or is a different process. No signal sent.")
        signal.pidfd_send_signal(process, signal.SIGTERM)
        if not select.select([process], [], [], 60)[0]:
            raise ValueError("Broker still shutting down after 60 seconds. Check local logs.")
    finally:
        os.close(process)
    print("Broker stopped after SIGTERM.")


def wait_ready():
    deadline = time.monotonic() + 45
    while True:
        try:
            client("topics", "--list", timeout=5)
        except ValueError:
            if time.monotonic() >= deadline:
                raise ValueError(f"Broker never became ready on {BOOTSTRAP}.") from None
            time.sleep(1)
        else:
            print(f"Broker ready on {BOOTSTRAP} (Kafka metadata request succeeded).")
            return


def require_managed_broker(config):
    pid = int(lock_path(config).read_text(encoding="ascii"))
    broker_port = BOOTSTRAP.removeprefix("localhost:")
    listeners = subprocess.check_output(["ss", "-H", "-ltnp", f"sport = :{broker_port}"], text=True)
    if not process_matches(pid, config) or not re.search(rf"\bpid={pid},", listeners):
        raise ValueError("Start the broker for this config with this launcher before writing topics.")


def verify_topic(topic, *, create=False, disposable=False):
    if create:
        flags = [] if disposable else ["--if-not-exists"]
        client("topics", "--create", *flags, "--topic", topic,
               "--partitions", str(PARTITIONS), "--replication-factor", str(REPLICAS))
    description = client("topics", "--describe", "--topic", re.escape(topic))
    summary = re.search(r"\bPartitionCount:\s*(\d+)\s+ReplicationFactor:\s*(\d+)", description)
    leader = re.search(r"\bPartition:\s*0\s+Leader:\s*(\d+)\s+Replicas:\s*\1\s+Isr:\s*\1(?:\s|$)", description)
    if not summary or tuple(map(int, summary.groups())) != (PARTITIONS, REPLICAS) or not leader:
        raise ValueError(f"{topic} does not have the expected partitions, replication and in-sync leader.")
    print(f"{topic}: partitions={PARTITIONS}, replication={REPLICAS}, leader in ISR")


def offsets(topic):
    bounds = []
    for when in ("earliest", "latest"):
        result = client("get-offsets", "--topic", re.escape(topic), "--time", when).strip()
        match = re.fullmatch(re.escape(topic) + r":0:(\d+)", result)
        if not match:
            raise ValueError(f"Expected one offset for {topic} partition 0 ({when}).")
        bounds.append(int(match[1]))
    return tuple(bounds)


def smoke(topic=None):
    fixture = [
        dict(schema_version=PROJECT["schema_version"], event_time_us=1796774400000000,
             languages=["ar", "en"], source_mode="manual"),
        dict(schema_version=PROJECT["schema_version"], event_time_us=1796774401000000,
             languages=["ar"], source_mode="manual"),
    ]
    payload = "".join(json.dumps(record, separators=(",", ":")) + "\n" for record in fixture)
    if topic is None:
        topic = SMOKE_PREFIX + uuid4().hex
        verify_topic(topic, create=True, disposable=True)
        if offsets(topic) != (0, 0):
            raise ValueError("New synthetic test topic is not empty.")
        client("console-producer", "--topic", topic, "--sync", "--producer-property", "acks=all",
               "--producer-property", "retries=3", "--producer-property", "request.timeout.ms=5000",
               "--producer-property", "delivery.timeout.ms=10000", stdin=payload)
        print(f"Submitted {len(fixture)} records with the synchronous producer and acks=all.")
    elif not re.fullmatch(re.escape(SMOKE_PREFIX) + r"[0-9a-f]{32}", topic):
        raise ValueError("smoke-check requires an isolated WP03 topic printed by smoke-publish.")

    # Check the complete interval before and after reading so --max-messages
    # only bounds the consumer and cannot hide an extra write.
    expected = (0, len(fixture))
    if offsets(topic) != expected:
        raise ValueError(f"Unexpected offset interval on {topic}. Expected {expected}.")
    consumed = client("console-consumer", "--topic", topic, "--partition", "0", "--offset", "0",
                      "--max-messages", str(len(fixture)), "--timeout-ms", "10000")
    if consumed != payload or offsets(topic) != expected:
        raise ValueError(f"Record or offset reconciliation failed on {topic}.")
    print(f"{topic}: matched {len(fixture)} exact JSON values in partition 0 at [0,{len(fixture)}).")
    print(f"SMOKE_TOPIC={topic}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("validate", "validate-new", "start", "stop", "status", "wait-ready",
                   "create-topics", "verify-topics", "smoke-publish"):
        actions.add_parser(action)
    actions.add_parser("smoke-check").add_argument("topic")
    args = parser.parse_args()
    os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-21-openjdk-amd64")
    config = Path(os.environ.get("BLR_KAFKA_CONFIG", RUNTIME / "kafka-server.properties")).resolve()

    try:
        if args.action in ("validate", "validate-new"):
            storage = validate_config(config, initializing=args.action == "validate-new")
            print(f"Loopback and single-node config verified. Storage: {storage}")
        elif args.action == "start":
            start(config)
        elif args.action == "stop":
            stop(config)
        elif args.action == "status":
            client("topics", "--list", timeout=5)
            print(f"Broker ready on {BOOTSTRAP} (Kafka metadata request succeeded).")
        elif args.action == "wait-ready":
            wait_ready()
        elif args.action in ("create-topics", "verify-topics"):
            if args.action == "create-topics":
                require_managed_broker(config)
            for topic in TOPICS:
                verify_topic(topic, create=args.action == "create-topics")
        else:
            if args.action == "smoke-publish":
                require_managed_broker(config)
            smoke(getattr(args, "topic", None))
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print(f"Kafka {args.action}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
