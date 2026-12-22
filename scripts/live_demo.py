"""Six-CMD operator launcher for a fresh, separately approved Mode A session."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time

from g01_lifecycle import Interrupted, stop_signals
from live_mode_a import activate, load_helper, utc

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = Path.home() / "blr-runtime"
sys.path.insert(0, str(ROOT / "kafka/scripts"))
import local_kafka as kafka

JARS = (
    "org.apache.spark_spark-sql-kafka-0-10_2.13-4.2.1.jar",
    "org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.2.1.jar",
    "org.apache.kafka_kafka-clients-3.9.2.jar",
    "org.apache.commons_commons-pool2-2.13.1.jar",
)
SETTINGS = ("java21", "java11", "kafka_home", "kafka_config", "spark_home", "ivy_jars", "python",
            "dashboard_python", "nifi_home", "relay_home", "haproxy", "relay_lib", "admin_dir", "chrome")
EXAMINER_POLICY = "single-examiner-language-marker"
LEGACY_POLICY = "fixed-en-ar"
ADMIN_FILES = ("final-mode-a-maintenance.py", "final-mode-a-arm.py", "final-mode-a-operator.py")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def private(path, directory=False):
    path = Path(path)
    require(path.is_absolute() and path == path.resolve(strict=True) and path.is_relative_to(RUNTIME),
            "Use a canonical path below the private WSL runtime")
    info = path.stat()
    require(info.st_uid == os.getuid() and not info.st_mode & 0o077 and
            (path.is_dir() if directory else path.is_file()), "Expected an owner-only runtime path")
    return path


def now():
    return datetime.now(timezone.utc)


@contextmanager
def lock(path, *, shared=False):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "r+") as stream:
        flags = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        try:
            fcntl.flock(stream, flags | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError(f"Another process owns {path.name}") from None
        yield


def require_live_lock(path, message):
    try:
        with lock(path, shared=True):
            pass
    except ValueError:
        return
    raise ValueError(message)


class Run:
    def __init__(self, run_id):
        self.id = run_id
        self.state = RUNTIME / "spark-wp05" / run_id
        self.progress = self.state / "output/live/progress.json"
        values = json.loads(private(RUNTIME / "live-demo.json").read_text())
        require(values.keys() == set(SETTINGS), "Private live-demo.json settings are incomplete or unexpected")
        self.config = {key: Path(value) for key, value in values.items()}
        require(all(path.is_absolute() and path.exists() for path in self.config.values()),
                "A configured executable or runtime path is missing")
        c = self.config
        for key in ("nifi_home", "relay_home", "admin_dir"):
            private(c[key], True)
        require(c["python"].parent.parent.joinpath("pyvenv.cfg").is_file(), "Configure the installed BLR Python environment")
        for name in ADMIN_FILES:
            private(c["admin_dir"] / name)
        private(c["chrome"])
        self.jars = [c["ivy_jars"] / jar for jar in JARS]
        require(all(path.is_file() for path in self.jars), "The four approved Spark connector JARs are required")
        for app in (c["java21"] / "bin/java", c["java11"] / "bin/java", c["kafka_home"] / "bin/kafka-server-start.sh",
                    c["spark_home"] / "bin/spark-submit", c["python"], c["dashboard_python"], c["haproxy"],
                    c["nifi_home"] / "bin/nifi.sh", c["chrome"]):
            require(app.is_file() and os.access(app, os.X_OK), f"Required executable unavailable: {app.name}")
        os.environ.update(JAVA_HOME=str(c["java21"]), KAFKA_HOME=str(c["kafka_home"]),
                          SPARK_LOCAL_IP="127.0.0.1", PYSPARK_PYTHON=str(c["python"]),
                          BLR_DASHBOARD_PY=str(c["dashboard_python"]))

    def read(self, name):
        return json.loads(private(self.state / name).read_text())

    def create(self, name, value):
        with (self.state / name).open("x") as out:
            json.dump(value, out)
            out.write("\n")
            out.flush()
            os.fsync(out.fileno())

    def baseline(self):
        end = self.read("baseline")["end"]
        require(type(end) is int and end >= 0, "Invalid baseline")
        return end

    def observation_lock(self):
        return lock(self.state / "observation.lock")

    def require_approval(self):
        require((self.state / "authorization.json").is_file(), "Fresh leader authorization is missing for this session")
        permit = self.read("authorization.json")
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        clean = not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip()
        require(clean and permit["run"] == self.id and permit["commit"] == sha and permit["baseline"] == self.baseline()
                and permit["academic_clearance"] is True and now() < datetime.fromisoformat(permit["expires_utc"]),
                "Authorization must match the clean checkout, new run, starting offset and unexpired clearance")
        manual_policy(permit)
        require(not (self.state / "attempt").exists(), "This authorization was already attempted")

    def latest(self):
        result = kafka.client("get-offsets", "--topic", kafka.LIVE_TOPIC, "--time", "latest", timeout=10).strip()
        match = re.fullmatch(re.escape(kafka.LIVE_TOPIC) + r":0:(\d+)", result)
        require(match, "Expected one Kafka latest offset")
        return int(match[1])

    def processed(self):
        data = json.loads(self.progress.read_text())
        age = (now() - datetime.fromisoformat(data["time_utc"])).total_seconds()
        end = data["end"][kafka.LIVE_TOPIC]["0"]
        require(type(end) is int and end >= 0, "Invalid Spark processed offset")
        return end, age, data["time_utc"]

    def watchdog(self):
        require_live_lock(self.state / "monitor.lock", "The monitor is no longer running")
        require_live_lock(self.state / "spark.lock", "The supervised Spark query is no longer running")
        require(not (self.state / "monitor-failed").exists(), "Monitor failure latched")
        with self.state.joinpath("monitor.jsonl").open() as trace:
            row = json.loads(list(trace)[-1])
        require(0 <= (now() - datetime.fromisoformat(row["utc"])).total_seconds() <= 20 and row["healthy"],
                "Monitoring is stale or unhealthy")
        return row["kafka"], row["spark"]

    def nifi(self, action):
        home = self.config["nifi_home"]
        subprocess.run([home / "bin/nifi.sh", action], check=True, timeout=90,
                       env=os.environ | {"NIFI_HOME": str(home), "JAVA_HOME": str(self.config["java11"]),
                                         "NIFI_PID_DIR": str(home / "run"), "NIFI_LOG_DIR": str(home / "logs")})


def monitor(run):
    with lock(run.state / "monitor.lock"):
        config = run.config["kafka_config"]
        kafka.wait_ready()
        kafka.require_managed_broker(config)
        kafka.verify_topic(kafka.LIVE_TOPIC)
        policy = kafka.client("configs", "--describe", "--all", "--entity-type", "topics", "--entity-name", kafka.LIVE_TOPIC)
        for item in ("retention.ms=604800000", "cleanup.policy=delete"):
            require(re.search(r"(?:^|\s)" + re.escape(item) + r"(?:\s|$)", policy), f"Effective Kafka setting must be {item}")
        if not (run.state / "baseline").exists():
            end = run.latest()
            require(run.latest() == end, "The starting Kafka end is not stable")
            run.create("baseline", {"end": end, "utc": utc()})
        print(f"PASS Kafka retention 168 hours; starting end {run.baseline()}. Start CMD 3.", flush=True)
        try:
            with stop_signals() as check_stop:
                deadline = time.monotonic() + 120
                while not run.progress.is_file():
                    check_stop()
                    require(time.monotonic() < deadline, "Spark progress did not start in 120 seconds")
                    time.sleep(0.5)
                with (run.state / "monitor.jsonl").open("a", buffering=1) as trace:
                    while True:
                        check_stop()
                        kafka_end = run.latest()
                        spark_end, age, progress_time = run.processed()
                        lag = kafka_end - spark_end
                        line = next(row for row in Path("/proc/meminfo").read_text().splitlines()
                                    if row.startswith("MemAvailable:"))
                        mem = int(line.split()[1]) // 1024
                        disk = shutil.disk_usage(run.state).free // (1024 * 1024)
                        ok = 0 <= lag <= 1000 and 0 <= age <= 30 and mem >= 1024 and disk >= 10240
                        sample = {"utc": utc(), "kafka": kafka_end, "spark": spark_end, "lag": lag, "progress_utc": progress_time,
                                  "age_s": round(age, 1), "ram_mib": mem, "disk_mib": disk, "healthy": ok}
                        print(json.dumps(sample), file=trace)
                        print(json.dumps(sample), flush=True)
                        require(ok, "Approved resource, freshness or lag limit exceeded")
                        time.sleep(5)
        except Interrupted:
            print("Monitor stopped. The controller treats a stale sample as a stop condition.")
        except Exception:
            (run.state / "monitor-failed").touch(exist_ok=True)
            raise


def spark_driver(process, run):
    """Select only the driver child of this spark-submit and check canonical paths."""
    children = set()
    # Spark starts Python from a JVM worker thread, whose children may be absent
    # from the process leader's children file.
    for task in Path(f"/proc/{process.pid}/task").glob("*/children"):
        try:
            children.update(task.read_text().split())
        except FileNotFoundError:
            continue
    matches = []
    for child in children:
        try:
            argv = Path(f"/proc/{child}/cmdline").read_bytes().split(b"\0")
        except FileNotFoundError:
            continue
        args = [os.fsdecode(arg) for arg in argv if arg]
        if ("--runtime-root" in args and Path(args[args.index("--runtime-root") + 1]).resolve() == run.state
                and any(arg.endswith("/spark/src/main.py") and Path(arg).resolve() == ROOT / "spark/src/main.py" for arg in args)
                and Path(args[0]).name.startswith("python")):
            matches.append(int(child))
    require(len(matches) == 1, "Spark Python child is missing or ambiguous")
    return matches[0]


def spark(run):
    run.baseline()
    app = run.config["spark_home"] / "bin/spark-submit"
    args = [app, "--master", "local[*]", "--driver-memory", "1024m", "--jars", ",".join(map(str, run.jars)),
            "--conf", "spark.ui.enabled=false", ROOT / "spark/src/main.py", "--profile", "live",
            "--runtime-root", run.state, "--dashboard-metrics"]
    launch = time.time_ns()
    log = run.state / f"spark-{launch}.log"
    with lock(run.state / "spark.lock"), log.open("x") as out, log.open() as echo, stop_signals() as check:
        job = subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        sent = False
        master_ok = False
        while job.poll() is None:
            for row in echo:
                print(row, end="", flush=True)
                if row.startswith("BLR_START "):
                    meta = json.loads(row.removeprefix("BLR_START "))
                    master_ok = (meta["master"], meta["profile"], meta["topic"], meta["mode"]) == (
                        "local[*]", "live", kafka.LIVE_TOPIC, "complete")
            try:
                check()
            except Interrupted:
                if not sent:
                    try:
                        pid = spark_driver(job, run)
                        target = os.pidfd_open(pid)
                        try:
                            root_process = spark_driver(job, run)
                            require(pid == root_process, "Spark child changed between identity checks")
                            signal.pidfd_send_signal(target, signal.SIGTERM)
                        finally:
                            os.close(target)
                        sent = True
                        print("Waiting for Spark BLR_STOP. Keep Kafka running.", flush=True)
                    except (OSError, ValueError, IndexError):
                        pass
            time.sleep(0.2)
        for row in echo:
            print(row, end="", flush=True)
        stops = [json.loads(row.removeprefix("BLR_STOP ")) for row in log.read_text().splitlines() if row.startswith("BLR_STOP ")]
        require(job.returncode == 0 and len(stops) == 1, "Spark did not confirm graceful BLR_STOP")
        run.create(f"spark-stop-{launch}", stops[0])
        require(master_ok, "Effective Spark master/profile was not verified")


def manual_policy(permit):
    policy = permit.get("manual_policy", LEGACY_POLICY)
    require(policy in (LEGACY_POLICY, EXAMINER_POLICY), "Unrecognized authorized manual input policy")
    return policy


def examiner_tags(text):
    records = load_helper(ROOT / "producer/src/records.py")
    candidates = [tag for tag in re.split(r"[,\s]+", text, flags=re.ASCII) if tag]
    tags, invalid, capped = records.normalize_languages(candidates)
    require(tags and not invalid and not capped,
            "Enter one to three distinct usable language tags; no file was submitted")
    return tags


def expected_manual_tags(run):
    policy = manual_policy(run.read("authorization.json"))
    attempt = run.read("manual-attempt")
    if policy == LEGACY_POLICY:
        require(attempt.get("languages", ["en", "ar"]) == ["en", "ar"], "Unexpected legacy manual receipt")
        return ["en", "ar"]
    tags = attempt.get("languages")
    require(isinstance(tags, list) and all(isinstance(tag, str) for tag in tags)
            and examiner_tags(" ".join(tags)) == tags, "Invalid examiner manual receipt")
    return tags


def manual(run):
    def check_window():
        require_live_lock(run.state / "observation.lock", "Genuine observation is not active")
        require(not any((run.state / name).exists() for name in ("intake-closed", "stopping")),
                "Manual window is closed")
        require((run.state / "attempt").exists(), "Genuine activation was not attempted")
        window = run.read("manual-window")
        # Leave time for the bounded writer before the observation ends.
        require(time.monotonic() + 10 < window["deadline_monotonic"], "Manual window expired or too near closure")
        run.watchdog()

    with lock(run.state / "manual.lock"):
        check_window()
        require(not (run.state / "manual-attempt").exists(), "The single authorized manual attempt was already used")
        permit = run.read("authorization.json")
        require(permit["run"] == run.id and permit["academic_clearance"] is True
                and now() < datetime.fromisoformat(permit["expires_utc"]), "Manual authorization is absent or expired")
        policy = manual_policy(permit)
        tags = examiner_tags(input("Examiner language tags (1–3, comma or space separated): ")) if policy == EXAMINER_POLICY else ["en", "ar"]
        # A user may take time at the prompt. Recheck all live guards before writing.
        check_window()
        require(now() < datetime.fromisoformat(permit["expires_utc"]), "Manual authorization expired")
        require(run.read("authorization.json") == permit, "Manual authorization changed")
        run.create("manual-attempt", {"utc": utc(), "languages": tags})
        subprocess.run([run.config["python"], "-B",
                        run.config["nifi_home"] / "private/manual-cli/producer/src/manual_input.py",
                        ", ".join(tags)], check=True, timeout=5)


def verify_relay(run, live_configuration=False):
    relay_env = os.environ | {"LD_LIBRARY_PATH": str(run.config["relay_lib"])}
    subprocess.run([run.config["python"], "-B", ROOT / "nifi/relay/prepare.py", "check", run.config["relay_home"],
                    "--haproxy", run.config["haproxy"]], env=relay_env, check=True)
    if live_configuration:
        subprocess.run([run.config["haproxy"], "-c", "-f", run.config["relay_home"] / "haproxy.cfg"],
                       env=relay_env, check=True, timeout=10)


def nifi(run, confirm=None, started=None):
    if confirm is None:
        run.require_approval()
    require(run.watchdog() == (run.baseline(), run.baseline()), "Kafka and Spark must match the authorized baseline")
    require_spark_start(run)
    m = load_helper(run.config["admin_dir"] / "final-mode-a-maintenance.py")
    require(m.HOME == run.config["nifi_home"], "Private helper points at another NiFi runtime")
    props = (m.HOME / "conf/nifi.properties").read_text()
    require("nifi.flowcontroller.autoResumeState=false" in props.splitlines(), "NiFi auto-resume must be disabled")
    verify_relay(run, live_configuration=True)
    run.nifi("start")
    if started is not None:
        started()
    m.await_result(lambda: any(row.split()[3] == "127.0.0.1:18445" for row in m.listeners()),
                   "NiFi admin HTTPS did not start", seconds=120)
    with m.tls_context(m.PRIVATE / "admin-tls") as tls:
        identity = m.API(tls).call("/flow/current-user")
        require(identity["identity"] == m.ADMIN and identity["anonymous"] is False, "NiFi administrator mismatch")
    print("PASS NiFi admin mTLS. Open Chrome from CMD 4 before activation.", flush=True)
    activate(run, m, confirm)


def require_spark_start(run):
    logs = sorted(run.state.glob("spark-[0-9]*.log"))
    require(logs, "Spark has no launcher log")
    active_log = logs[-1]
    starts = [json.loads(row.removeprefix("BLR_START ")) for row in active_log.read_text().splitlines() if row.startswith("BLR_START ")]
    require(len(starts) == 1, "Spark runtime has not emitted one verified BLR_START")
    item = starts[0]
    require((item["master"], item["profile"], item["topic"], item["mode"]) ==
            ("local[*]", "live", kafka.LIVE_TOPIC, "complete"), "Effective Spark runtime settings do not match")


def audit(run):
    # A venv python can resolve to the same executable as the system Python.
    if Path(sys.prefix).resolve() != run.config["python"].parent.parent.resolve():
        os.execv(run.config["python"], [run.config["python"], "-B", __file__, run.id, "audit"])
    start = run.baseline()
    closure = run.read("closure")
    end = run.latest()
    spark_end, age, _ = run.processed()
    require(run.latest() == end == spark_end and 0 <= age <= 30, "Kafka is still changing or Spark is not caught up")
    require(end - start == closure["deltas"].get("acknowledged", 0), "Kafka cut does not equal NiFi ACK delta")
    modes, manual_offset = verify_cut(run, start, end)
    require(modes["manual"] == int((run.state / "manual-attempt").exists()),
            "The authorized manual submission and Kafka marker did not reconcile")
    if manual_policy(run.read("authorization.json")) == EXAMINER_POLICY:
        require(modes["manual"] == 1, "The examiner-selected manual marker is missing")
    result = {"start": start, "end": end, "spark": spark_end, "lag": 0, "acknowledged": end - start,
              "complete_observation": closure["complete_observation"], "source_modes": modes,
              "manual_offset": manual_offset,
              "manual_languages": expected_manual_tags(run) if manual_offset is not None else []}
    run.create("offset-audit", result)
    print("PASS stable offsets and ACK reconciliation " + json.dumps(result))


def verify_cut(run, start, end):
    from confluent_kafka import Consumer, TopicPartition

    spark_app = load_helper(ROOT / "spark/src/main.py")
    consumer = Consumer({"bootstrap.servers": kafka.BOOTSTRAP, "group.id": f"blr-audit-{run.id}",
                         "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "allow.auto.create.topics": False, "log_level": 0})
    partition = TopicPartition(kafka.LIVE_TOPIC, 0)
    modes = {"live": 0, "manual": 0}
    marker_offset = None
    try:
        low, high = consumer.get_watermark_offsets(partition, timeout=5)
        require(low <= start <= end == high, "The exact Kafka audit range is unavailable")
        partition.offset = start
        consumer.assign([partition])
        reference = time.time_ns() // 1000
        for offset in range(start, end):
            record = consumer.poll(5)
            require(record is not None and not record.error() and record.offset() == offset, "Missing Kafka offset in cut")
            require(spark_app.wire_error(record.value(), reference, record.key(), record.headers()) is None, "Invalid C01 value or envelope")
            value = json.loads(record.value())
            mode = value["source_mode"]
            require(mode in modes, "Unexpected source mode in the live cut")
            modes[mode] += 1
            if mode == "manual":
                require(set(value["languages"]) == set(expected_manual_tags(run)),
                        "Unexpected tags in the authorized manual marker")
                marker_offset = offset
        low, high = consumer.get_watermark_offsets(partition, timeout=5)
        require(low <= start and end == high and modes["manual"] <= 1, "Watermark or manual count changed during audit")
    finally:
        consumer.close()
    return modes, marker_offset


def check_storage(run):
    storage = private(kafka.validate_config(run.config["kafka_config"]), True)
    shared_disk = {storage.stat().st_dev, run.state.parent.stat().st_dev, run.config["nifi_home"].stat().st_dev}
    require(len(shared_disk) == 1, "The configured Kafka, Spark and NiFi paths must share the monitored filesystem")


def dashboard(run):
    os.execv("/bin/bash", ["bash", ROOT / "dashboard/run.sh", "--output", run.state / "output/live",
                          "--mode", "complete", "--source", "live-a"])


def chrome(run):
    log = run.state / f"chrome-{time.time_ns()}.log"
    with log.open("x") as output:
        subprocess.Popen([run.config["chrome"]], stdin=subprocess.DEVNULL, stdout=output,
                         stderr=subprocess.STDOUT, start_new_session=True)
    print("Chrome launch requested. This CMD is available for the manual marker.")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("run")
    cli.add_argument("action", choices=("init", "check", "kafka", "monitor", "spark", "manual", "nifi",
                                       "dashboard", "chrome", "audit", "nifi-stop", "kafka-stop"))
    args = cli.parse_args()
    require(re.fullmatch(r"mode-a-[a-z0-9][a-z0-9-]{0,38}", args.run), "Choose a fresh mode-a-* session name")
    os.umask(0o077)
    run = Run(args.run)
    config = run.config["kafka_config"]
    if args.action in ("check", "init"):
        check_storage(run)
        if args.action == "init":
            require(run.state.resolve() == run.state, "Spark runtime must use a canonical path")
            run.state.mkdir(mode=0o700, parents=True, exist_ok=False)
        print("PASS configured local tools, shared monitored disk and initialized owner-only Kafka storage. Genuine authorization is separate.")
        return
    private(run.state, True)
    if args.action == "kafka":
        private(kafka.validate_config(config), True)
        kafka.start(config)
    elif args.action == "monitor":
        monitor(run)
    elif args.action == "spark":
        spark(run)
    elif args.action == "manual":
        manual(run)
    elif args.action in ("nifi", "nifi-stop"):
        with lock(run.config["nifi_home"] / "private/live-demo.lock"):
            if args.action == "nifi":
                nifi(run)
            else:
                run.nifi("stop")
                listeners = subprocess.check_output(["ss", "-Hlt"], text=True).splitlines()
                require(not any(row.split()[3].endswith((":18444", ":18445", ":14559")) for row in listeners),
                        "A NiFi, cache or relay listener remains; inspect task-owned process logs")
                print("PASS NiFi, cache and relay listeners closed.")
    elif args.action == "audit":
        audit(run)
    elif args.action == "kafka-stop":
        with lock(run.state / "spark.lock"):
            logs = sorted(run.state.glob("spark-[0-9]*.log"))
            require(not logs or (run.state / logs[-1].stem.replace("spark-", "spark-stop-", 1)).is_file(),
                    "Latest Spark launch has no verified BLR_STOP. Review evidence before stopping Kafka.")
            kafka.stop(config)
    elif args.action == "dashboard":
        dashboard(run)
    elif args.action == "chrome":
        chrome(run)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, IndexError, TypeError, EOFError, Interrupted, KeyboardInterrupt,
            subprocess.SubprocessError) as error:
        print(f"STOP {error}. Preserve evidence; no automatic retry.", file=sys.stderr)
        sys.exit(1)
    except Exception as error:
        status = getattr(error, "status", None)
        detail = f" HTTP {status}" if isinstance(status, int) else ""
        print(f"STOP {type(error).__name__}{detail}. Preserve evidence; no automatic retry.", file=sys.stderr)
        sys.exit(1)
