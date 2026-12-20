"""Five-terminal, synthetic-only Bluesky Language Radar demonstration."""

import argparse
import asyncio
from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import fcntl
import json
import os
from pathlib import Path
import re
from secrets import token_hex
import shutil
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
for directory in ("kafka/scripts", "producer/src", "nifi/documentation", "nifi/flows"):
    sys.path.insert(0, str(ROOT / directory))

import local_kafka as kafka
import demo_cache
from manual_input import inbox_path

HOME = Path.home() / "blr-runtime"
WINDOW_US = 60_000_000
DEMO_US = 30 * WINDOW_US
EXPECTED_TAGS = Counter({("en",): 2, ("ar", "en"): 1})


def run(*command, **options):
    return subprocess.run(command, cwd=ROOT, check=True, **options)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def init(state, config):
    state.mkdir(mode=0o700, parents=True)
    storage = state / "kafka-data"
    storage.mkdir(mode=0o700)
    template = (ROOT / "kafka/config/kraft-server.properties.example").read_text()
    config.write_text(re.sub(r"^log\.dirs=.*$", f"log.dirs={storage}", template, flags=re.M))
    kafka.validate_config(config, initializing=True)
    cluster = run(*kafka.kafka_command("storage", "random-uuid"), capture_output=True, text=True).stdout.strip()
    run(*kafka.kafka_command("storage", "format", "--standalone", "--cluster-id", cluster, "--config", config))
    clock = time.time_ns() // 1000 + DEMO_US
    (state / "reference-us").write_text(str(clock))
    print(f"PASS new private demo workspace {state.name}. Start Kafka in CMD 1.")


@contextmanager
def adapter_lock(state):
    with (state / "adapter.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def spark(state, run_id, reference):
    jars = Path(os.environ.get("BLR_IVY_JARS", Path.home() / ".ivy2.5.2/jars"))
    names = ("org.apache.spark_spark-sql-kafka-0-10_2.13-4.2.1.jar",
             "org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.2.1.jar",
             "org.apache.kafka_kafka-clients-3.9.2.jar", "org.apache.commons_commons-pool2-2.13.1.jar")
    files = [jars / name for name in names]
    require(all(file.is_file() for file in files), "Install the approved cached Spark connector set first.")
    home = Path(os.environ.get("SPARK_HOME", HOME / "tools/spark-4.2.1-bin-hadoop3"))
    app = home / "bin/spark-submit"
    os.environ.update(SPARK_LOCAL_IP="127.0.0.1", PYSPARK_PYTHON=sys.executable)
    os.execv(app, [str(app), "--master", "local[*]", "--driver-memory", "1024m", "--jars", ",".join(map(str, files)),
                   "--conf", "spark.ui.enabled=false", str(ROOT / "spark/src/main.py"), "--profile", "test",
                   "--run-id", run_id, "--reference-us", str(reference), "--runtime-root", str(state), "--dashboard-metrics"])


def fixture(reference):
    timestamp = (reference - DEMO_US) // WINDOW_US * WINDOW_US + 1
    for identity, tags, operation in (
        ("a", ["EN_us"], "create"), ("a", ["EN_us"], "create"), ("b", ["en"], "create"),
        ("c", ["AR", "en-GB", "???"], "create"), ("d", [], "create"), ("e", ["ja"], "update"),
    ):
        yield json.dumps({"kind": "commit", "did": "synthetic-demo", "time_us": timestamp, "commit": {
            "operation": operation, "collection": "app.bsky.feed.post", "rkey": identity, "record": {"langs": tags}}})


async def adapter(state, run_id, topic, reference, mode, cache_parameters, resume=False):
    from websockets.asyncio.server import serve

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    served = False

    async def send(socket):
        nonlocal served
        if not served:
            served = True
            for frame in fixture(reference):
                await socket.send(frame)
        await socket.wait_closed()

    with adapter_lock(state):
        attempt = state / ("adapter-resumed" if resume else "adapter-started")
        require(not attempt.exists(), "This adapter step was already attempted. Preserve the workspace.")
        if resume:
            require((state / "adapter-drained").is_file(), "NiFi must complete its initial drain before restart.")
        else:
            require(kafka.offsets(topic) == (0, 0), "Adapter requires a fresh, empty topic.")
        async with serve(send, "127.0.0.1", 0) as server:
            endpoint = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            attempt.touch(exist_ok=False)
            if mode == "a":
                await asyncio.to_thread(nifi_adapter, state, run_id, topic, reference, endpoint, loop, stop,
                                        cache_parameters, resume)
                return
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-B", ROOT / "producer/src/producer.py", "mock", "--endpoint", endpoint,
                "--topic", topic, "--run-id", run_id, "--read-timeout", "120", "--reference-us", str(reference),
                start_new_session=True)
            print("Synthetic Mode B started. Watch Spark, then submit manual tags in CMD 4.", flush=True)
            stopped = asyncio.create_task(stop.wait())
            exited = asyncio.create_task(process.wait())
            try:
                await asyncio.wait((stopped, exited), return_when=asyncio.FIRST_COMPLETED)
                if not exited.done():
                    process.send_signal(signal.SIGTERM)
                require(await asyncio.wait_for(exited, 30) == 0, "Python adapter did not drain successfully.")
            finally:
                stopped.cancel()
            require(stop.is_set(), "Python adapter exited before the operator requested shutdown.")


def configure_nifi(home):
    stock = HOME / "tools/nifi-1.28.1"
    conf = home / "conf"
    conf.mkdir(parents=True)
    for source in (stock / "conf").iterdir():
        if source.suffix in {".conf", ".properties", ".xml"} and source.name not in {"users.xml", "authorizations.xml"}:
            shutil.copyfile(source, conf / source.name)
    shutil.copytree(stock / "bin", home / "bin")
    (home / "lib").symlink_to(stock / "lib", target_is_directory=True)
    changes = {"nifi.web.http.host": "127.0.0.1", "nifi.web.http.port": "18082", "nifi.web.https.host": "",
               "nifi.web.https.port": "", "nifi.remote.input.secure": "false", "nifi.cluster.is.node": "false",
               "nifi.sensitive.props.key": token_hex(16), "nifi.flow.configuration.file": "./conf/flow.xml.gz",
               "nifi.flow.configuration.json.file": "./conf/flow.json.gz", "nifi.security.keystore": "",
               "nifi.security.truststore": "", "nifi.security.keystoreType": "", "nifi.security.truststoreType": "",
               "nifi.security.keyPasswd": "", "nifi.security.keystorePasswd": "", "nifi.security.truststorePasswd": ""}
    properties = conf / "nifi.properties"
    original = properties.read_text().splitlines()
    properties.write_text("\n".join(line for line in original if line.split("=", 1)[0] not in changes) + "\n" +
                          "\n".join(f"{key}={value}" for key, value in changes.items()) + "\n")


def nifi_adapter(state, run_id, topic, reference, endpoint, loop, stop, cache_parameters, resume):
    from build_flow import API, DEFAULTS, build
    from verify_mode_a import counters, queue_count, set_cache_services, set_state, wait_until
    from urllib.error import URLError

    port = 18082
    for available_port in (port, demo_cache.PORT):
        listeners = run("ss", "-H", "-ltn", f"sport = :{available_port}", capture_output=True, text=True).stdout
        require(not listeners.strip(), f"NiFi port {available_port} already has a listener.")
    home = state / "nifi"
    manual = inbox_path(run_id) / "ready"
    key = state / "synthetic.key"
    if not resume:
        configure_nifi(home)
        manual.mkdir()
        key.write_bytes(os.urandom(32))
    env = {key: value for key, value in os.environ.items() if not key.startswith("NIFI_")}
    env.update(JAVA_HOME="/usr/lib/jvm/java-11-openjdk-amd64", NIFI_HOME=str(home),
               NIFI_PID_DIR=str(home / "run"), NIFI_LOG_DIR=str(home / "logs"))
    api = API(f"http://127.0.0.1:{port}/nifi-api")

    def ready():
        try:
            return api.call("/flow/process-groups/root")["processGroupFlow"]["flow"]
        except (URLError, RuntimeError):
            return None

    initial_end = kafka.offsets(topic)[1]
    with (state / ("nifi-resume.log" if resume else "nifi-console.log")).open("x") as log:
        launch = subprocess.Popen([home / "bin/nifi.sh", "run"], cwd=home, env=env, start_new_session=True,
                                  stdout=log, stderr=subprocess.STDOUT)
        try:
            # An empty root is a valid, nonempty flow dictionary.
            def started():
                require(launch.poll() is None, "NiFi exited during startup. Review the private console log.")
                require(not stop.is_set(), "NiFi startup stopped by the operator.")
                return ready()

            flow = wait_until(started, "isolated NiFi API", seconds=180)
            sockets = run("ss", "-H", "-ltn", f"sport = :{port}", capture_output=True, text=True).stdout.splitlines()
            require(len(sockets) == 1 and sockets[0].split()[3] == f"127.0.0.1:{port}" and launch.poll() is None,
                    "Expected a dedicated loopback-only NiFi listener.")
            ids_path = state / "nifi-group.json"
            if resume:
                ids = json.loads(ids_path.read_text())
                require([group["id"] for group in flow["processGroups"]] == [ids["group"]], "Unexpected NiFi flow after restart.")
            else:
                require(not any(flow.get(key) for key in ("processors", "processGroups", "connections")),
                        "Expected a new empty NiFi root.")
                jars = list((home / "work/nar/extensions").glob("nifi-kafka-2-6-nar-1.28.1.nar-unpacked/NAR-INF/bundled-dependencies"))
                require(len(jars) == 1, "The stock NiFi 1.28.1 Kafka bundle was not unpacked.")
                ids = build(api, f"Synthetic demo {run_id}", DEFAULTS | cache_parameters | {
                    "Normal topic": topic, "Synthetic socket": endpoint, "Manual ready": str(manual),
                    "Script directory": str(ROOT / "nifi/flows"), "Jackson directory": str(jars[0]), "HMAC file": str(key),
                    "Cache profile": run_id, "Fixed live fixture clock": str(reference),
                })
                ids_path.write_text(json.dumps(ids))
            require(api.call(f"/processors/{ids['processors']['genuine']}")["component"]["state"] == "DISABLED"
                    and api.call(f"/controller-services/{ids['services']['genuine']}")["component"]["state"] == "DISABLED",
                    "Genuine WebSocket processor or service is not disabled.")
            before = counters(api)
            set_cache_services(api, ids, "ENABLED")
            running = [identifier for name, identifier in ids["processors"].items()
                       if name not in {"mock", "genuine", "replay"}]
            if not resume:
                set_state(api, "controller-services", ids["services"]["mock"], "ENABLED")
                wait_until(lambda: api.call(f"/controller-services/{ids['services']['mock']}")["component"]["state"]
                           == "ENABLED", "synthetic Jetty service")
                running.append(ids["processors"]["mock"])
            for identifier in running:
                set_state(api, "processors", identifier, "RUNNING")
            if not resume:
                def fixture_delivered():
                    require(not stop.is_set(), "NiFi intake stopped before the synthetic fixture completed.")
                    held = [link for name, link in ids["connections"].items() if name.endswith(":hold")]
                    require(not any(queue_count(api, link) for link in held),
                            "NiFi routed a synthetic fixture record to Hold. Review the private application log.")
                    return kafka.offsets(topic) == (0, 3)

                wait_until(fixture_delivered, "three acknowledged fixture records", seconds=45)
            print(f"Synthetic Mode A {'restarted with manual intake only' if resume else 'started'}. "
                  "Watch Spark, then submit manual tags in CMD 4.", flush=True)
            asyncio.run_coroutine_threadsafe(stop.wait(), loop).result()
            for name in (("manual",) if resume else ("mock", "manual")):
                set_state(api, "processors", ids["processors"][name], "STOPPED")
            wait_until(lambda: not any(queue_count(api, link) for link in ids["connections"].values()) and
                       not list((manual.parent / "pending").glob("*.json")), "NiFi terminal queue and claims drain")
            totals = counters(api) - before
            require(totals["acknowledged"] == kafka.offsets(topic)[1] - initial_end and
                    totals["duplicate"] == (0 if resume else 1) and totals["filtered"] == (0 if resume else 2),
                    "NiFi acknowledgement or disposition accounting disagrees with the fixture.")
            print(f"PASS NiFi drained: {totals['acknowledged']} acknowledged, {totals['duplicate']} duplicates, "
                  f"{totals['filtered']} filtered.", flush=True)
            for identifier in running:
                set_state(api, "processors", identifier, "STOPPED")
            if not resume:
                set_state(api, "controller-services", ids["services"]["mock"], "DISABLED")
            set_cache_services(api, ids, "DISABLED")
        finally:
            run(home / "bin/nifi.sh", "stop", env=env, stdout=log, stderr=subprocess.STDOUT, timeout=90)
            launch.wait(timeout=90)


def expected_rows(records):
    windows = Counter(record["event_time_us"] // WINDOW_US for record in records)
    counts = Counter((record["event_time_us"] // WINDOW_US, language)
                     for record in records for language in record["languages"])
    rows = set()
    for (minute, language), count in counts.items():
        start = datetime.fromtimestamp(minute * 60, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        share = (Decimal(100 * count) / windows[minute]).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
        rows.add((start, language, count, windows[minute], share))
    return rows


def show_paths(state, run_id):
    profile = f"test-{run_id}"
    locations = {
        "Manual input ready": inbox_path(run_id) / "ready",
        "Spark output": state / "output" / profile,
        "Spark checkpoints": state / "checkpoints" / profile,
    }
    print(f"Isolated synthetic workspace {run_id}. A ready inbox may be empty after consumption.")
    for label, path in locations.items():
        windows = run("wslpath", "-w", str(path), capture_output=True, text=True).stdout.strip()
        print(f"{label} ({'exists' if path.is_dir() else 'created by the adapter or Spark'}):")
        print(f"  WSL: {path}\n  Explorer: {windows}")


def audit(state, run_id, topic, reference):
    from confluent_kafka import Consumer, TopicPartition

    start, end = kafka.offsets(topic)
    require(start == 0 and 4 <= end <= 30, "Expected a bounded fixture and at least one valid manual input.")
    records = []
    with closing(Consumer({"bootstrap.servers": kafka.BOOTSTRAP, "group.id": f"audit-{run_id}",
                           "enable.auto.commit": False, "allow.auto.create.topics": False})) as reader:
        reader.assign([TopicPartition(topic, 0, 0)])
        for offset in range(end):
            item = reader.poll(5)
            require(item is not None and not item.error() and item.offset() == offset and item.key() is None
                    and not item.headers(), "Kafka record metadata does not match C01.")
            value = json.loads(item.value())
            require(value.keys() == {"schema_version", "event_time_us", "languages", "source_mode"}
                    and value["schema_version"] == 1 and value["source_mode"] in {"live", "manual"},
                    "Unexpected C01 value or provenance.")
            records.append(value)
    live = [record for record in records if record["source_mode"] == "live"]
    require(Counter(tuple(sorted(record["languages"])) for record in live) == EXPECTED_TAGS and
            all(record["event_time_us"] == (reference - DEMO_US) // WINDOW_US * WINDOW_US + 1 for record in live),
            "Fixture does not match the exact expected published rows.")
    output = state / "output" / f"test-{run_id}"
    progress = json.loads((output / "progress.json").read_text())
    require(progress["end"] == {topic: {"0": end}}, "Spark has not caught up with Kafka.")
    rows = json.loads((output / "preliminary.json").read_text())["rows"]
    actual = {(row["start_utc"], row["language"], row["count"], row["posts"], Decimal(str(row["share_percent"])))
              for row in rows}
    require(len(rows) == len(actual) and actual == expected_rows(records), "Spark rows do not match the cut oracle.")
    require(kafka.offsets(topic) == (0, end), "Kafka cut changed during the audit.")
    print(f"PASS Kafka [0,{end}), Spark end {end}, lag 0, {len(actual)} rows, {end - len(live)} manual contributions.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id", help="fresh name starting with demo-a- or demo-b-")
    parser.add_argument("action", choices=("init", "broker", "prepare", "watch", "spark", "adapter", "manual",
                                          "status", "audit", "stop-broker", "dashboard", "resume-a", "cache-init",
                                          "cache-check", "paths"))
    parser.add_argument("tags", nargs="?")
    args = parser.parse_args()
    require(re.fullmatch(r"demo-[ab]-[a-z0-9][a-z0-9-]{0,38}", args.run_id), "Use a demo-a-* or demo-b-* run ID.")
    os.umask(0o077)
    os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-21-openjdk-amd64"
    for variable in tuple(os.environ):
        if variable.startswith("BLR_GENUINE_"):
            os.environ.pop(variable)
    state = HOME / "spark-wp05" / args.run_id
    require(state.resolve() == state, "Demo state must use a real Linux path below the runtime root.")
    config = state / "kafka.properties"
    topic = f"{kafka.LIVE_TOPIC}-test-{args.run_id}"
    if args.action == "init":
        init(state, config)
        return
    require(state.stat().st_uid == os.getuid() and not state.stat().st_mode & 0o077, "Demo directory must be owner-only.")
    if args.action == "paths":
        show_paths(state, args.run_id)
        return
    if args.action == "dashboard":
        os.execl("/bin/bash", "bash", str(ROOT / "dashboard/run.sh"), "--output",
                 str(state / "output" / f"test-{args.run_id}"), "--source", "synthetic")
    cache = state / "cache"
    if args.action in {"cache-init", "cache-check"}:
        require(args.run_id.startswith("demo-a-"), "Only Mode A uses the synthetic cache.")
        if args.action == "cache-init":
            demo_cache.create(cache)
        demo_cache.parameters(cache)
        if args.action == "cache-check":
            demo_cache.verify_firewall()
        print("PASS synthetic cache credentials" + (" and loaded loopback firewall rules." if args.action == "cache-check" else "."))
        return
    if args.action == "broker":
        require(kafka.validate_config(config) == state / "kafka-data", "Unexpected Kafka storage path.")
        kafka.start(config)
    elif args.action == "stop-broker":
        kafka.stop(config)
    else:
        reference = int((state / "reference-us").read_text())
        if args.action == "prepare":
            kafka.wait_ready()
            kafka.require_managed_broker(config)
            kafka.verify_topic(topic, create=True, disposable=True)
            require(kafka.offsets(topic) == (0, 0), "Expected an empty topic.")
        else:
            kafka.require_managed_broker(config)
            if args.action == "spark":
                kafka.verify_topic(topic)
                spark(state, args.run_id, reference)
            elif args.action == "manual":
                require(time.time_ns() // 1000 <= reference, "This rehearsal window elapsed. Use a fresh demo ID.")
                with (state / "adapter.lock").open("a") as lock:
                    try:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        pass  # The foreground adapter owns this run's inbox.
                    else:
                        raise ValueError("The selected adapter is not running.")
                require(kafka.offsets(topic)[1] >= 3, "Wait for the three synthetic fixture records before entering tags.")
                command = [sys.executable, "-B", ROOT / "producer/src/manual_input.py", "--run-id", args.run_id]
                run(*command, *([args.tags] if args.tags else []))
            elif args.action in {"adapter", "resume-a"}:
                require(time.time_ns() // 1000 <= reference, "This rehearsal window elapsed. Use a fresh demo ID.")
                mode = args.run_id[5]
                resume = args.action == "resume-a"
                if resume:
                    require(mode == "a", "Only the synthetic NiFi lane supports this restart exercise.")
                params = None
                if mode == "a":
                    params = demo_cache.parameters(cache)
                    demo_cache.verify_firewall()
                    print("PASS synthetic cache credentials and loaded loopback firewall rules.", flush=True)
                if not resume:
                    inbox_path(args.run_id).mkdir(mode=0o700, parents=True, exist_ok=False)
                asyncio.run(adapter(state, args.run_id, topic, reference, mode, params, resume))
                (state / ("resume-drained" if resume else "adapter-drained")).touch(exist_ok=False)
            elif args.action == "watch":
                kafka.verify_topic(topic)
                command = kafka.kafka_command("console-consumer", "--bootstrap-server", kafka.BOOTSTRAP,
                                              "--topic", topic, "--partition", "0", "--offset", "0",
                                              "--property", "print.offset=true")
                os.execv(command[0], command)
            elif args.action == "status":
                start, end = kafka.offsets(topic)
                file = state / "output" / f"test-{args.run_id}" / "progress.json"
                watermark = json.loads(file.read_text())["end"].get(topic, {}).get("0") if file.is_file() else None
                print(f"Kafka [{start},{end}); Spark processed {watermark if watermark is not None else 'unavailable'}.")
            else:
                with adapter_lock(state):
                    require((state / "adapter-drained").is_file(), "A successful adapter drain is required before audit.")
                    require(not (state / "adapter-resumed").exists() or (state / "resume-drained").exists(),
                            "A successful NiFi restart drain is required before audit.")
                    audit(state, args.run_id, topic, reference)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError, AssertionError, subprocess.SubprocessError) as error:
        print(f"STOP {error}", file=sys.stderr)
        sys.exit(1)
