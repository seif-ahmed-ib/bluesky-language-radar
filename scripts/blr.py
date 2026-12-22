"""Select one private session and supervise the existing six-CMD Mode A tools."""

import argparse
from datetime import timedelta
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

import live_demo as live
from live_demo import ROOT, RUNTIME, kafka, lock, private, require, utc

PORTS = {"9092", "9093", "14559", "18444", "18445", "8501"}
NIFI_PORTS = {"14559", "18444", "18445"}
ROLES = ("kafka", "monitor", "spark", "dashboard", "nifi")
COMMANDS = ("prepare", *ROLES, "manual", "chrome", "audit", "stop")
GATES = {"Capture mode", "Allow genuine capture", "Allow genuine replay", "Allow genuine publication"}
CACHE_SERVICES = {"Cache server restricted TLS", "Cache client restricted TLS",
                  "Loopback-guarded in-memory cache server", "Mutually authenticated loopback cache client"}


def selected():
    path = RUNTIME / "blr-current.json"
    require(path.is_file(), "Run blr prepare first")
    state = json.loads(private(path).read_text())
    require(re.fullmatch(r"mode-a-viva-\d{8}-\d{6}-[0-9a-f]{6}", state["run"]), "Invalid current BLR session")
    run = live.Run(state["run"])
    private(run.state, True)
    require(run.read("prepared") == state, "Current BLR session does not match its private record")
    return run, state["commit"]


def checkout():
    status = subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True)
    require(not status.strip(), "Use the clean reviewed checkout")
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def listening(ports):
    rows = subprocess.check_output(["ss", "-Hlt"], text=True, timeout=5).splitlines()
    return {row.split()[3].rsplit(":", 1)[-1] for row in rows} & ports


def windows_forwarding():
    rules = subprocess.check_output(["netsh.exe", "interface", "portproxy", "show", "all"], timeout=8)
    for row in rules.decode("ascii", errors="ignore").splitlines():
        parts = row.split()
        if len(parts) == 4 and parts[1].isdigit() and parts[3].isdigit():
            require(not PORTS.intersection((parts[1], parts[3])), "Unexpected Windows forwarding for a BLR port")


def restore_initial_nifi_state(run):
    """Restore the dedicated initial run states while NiFi is stopped."""
    home = run.config["nifi_home"]
    require("nifi.flowcontroller.autoResumeState=false" in (home / "conf/nifi.properties").read_text().splitlines(),
            "NiFi auto-resume must remain disabled")
    require(not listening(NIFI_PORTS), "Stop NiFi, the cache and relay before restoring the cache state")
    for proc in Path("/proc").glob("[0-9]*"):
        try:
            active = ((proc / "comm").read_text().strip() == "java"
                      and (proc / "cwd").resolve(strict=True) == home)
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        require(not active, "A dedicated NiFi Java process is still running")
    path = private(home / "conf/flow.json.gz")
    original = path.read_bytes()
    flow = json.loads(gzip.decompress(original))
    group, = [g for g in flow["rootGroup"]["processGroups"] if any(p["name"] == "Genuine WebSocket" for p in g["processors"])]
    source, = [p for p in group["processors"] if p["name"] == "Genuine WebSocket"]
    jetty, = [s for s in group["controllerServices"] if s["name"] == "Genuine Jetty client"]
    require(source["scheduledState"] == jetty["scheduledState"] == "DISABLED", "Genuine inlet must remain disabled")
    inlets = {"Genuine WebSocket", "Mock WebSocket", "Read complete manual ready files", "Read staged minimized replay"}
    require(all(p["scheduledState"] != "RUNNING" for p in group["processors"] if p["name"] in inlets),
            "Unexpected persisted inlet state")
    values = {p["name"]: p.get("value") for c in flow["parameterContexts"] for p in c["parameters"] if p["name"] in GATES}
    require(values == dict.fromkeys(GATES, "false"), "Genuine gates must all be false")
    services = group["controllerServices"]
    cache = [item for item in services if item["name"] in CACHE_SERVICES]
    require(len(cache) == len(CACHE_SERVICES) and {item["name"] for item in cache} == CACHE_SERVICES,
            "Dedicated cache service inventory differs")
    require(all(item["scheduledState"] == "DISABLED" for item in services if item["name"] not in CACHE_SERVICES),
            "An unexpected non-cache service is enabled")
    stale = [item for item in cache if item["scheduledState"] != "DISABLED"]
    require(all(item["scheduledState"] == "ENABLED" for item in stale), "Unexpected persisted cache state")
    processors = [p for p in group["processors"] if p["scheduledState"] in {"RUNNING", "STOPPED"}]
    if not stale and not processors:
        return
    with tempfile.NamedTemporaryFile(dir=home / "private", prefix="flow-before-cache-reset-", suffix=".json.gz",
                                     delete=False) as backup:
        backup.write(original)
        backup.flush()
        os.fsync(backup.fileno())
    for item in stale:
        item["scheduledState"] = "DISABLED"
    for processor in processors:
        # Versioned flow uses ENABLED for an enabled processor with no run schedule.
        processor["scheduledState"] = "ENABLED"
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".flow-cache-", delete=False) as out:
        pending = Path(out.name)
        try:
            out.write(gzip.compress(json.dumps(flow).encode()))
            out.flush()
            os.fsync(out.fileno())
            require(path.read_bytes() == original and not listening(NIFI_PORTS), "NiFi changed during cache restoration")
            os.replace(pending, path)
        finally:
            pending.unlink(missing_ok=True)
    print(f"PASS restored {len(stale)} cache services and {len(processors)} processors to their initial states")


def offline(run):
    live.check_storage(run)
    windows_forwarding()
    home = run.config["nifi_home"]
    require((home / "lib/nifi-api-1.28.1.jar").is_file(), "Stock NiFi 1.28.1 is required")
    with lock(home / "private/live-demo.lock"):
        restore_initial_nifi_state(run)
    folder = home / "private"
    key = private(folder / "proposed-live-hmac.key").stat()
    require(key.st_mode & 0o777 == 0o600 and key.st_size == 32, "Dedicated HMAC metadata differs")
    for tls in ("admin-tls", "cache-tls"):
        for peer in ("client", "server"):
            area = folder / tls
            for name in (f"{peer}.pem", f"{peer}-key.p12", f"{peer}-trust.p12", f"{peer}.password"):
                private(area / name)
            subprocess.run(["openssl", "x509", "-in", area / f"{peer}.pem", "-noout", "-checkend", "660"],
                           stdout=subprocess.DEVNULL, check=True, timeout=5)
    leaf = subprocess.check_output(["openssl", "x509", "-in", folder / "admin-tls/server.pem", "-outform", "DER"], timeout=5)
    chrome_pin = private(run.config["chrome"].parent / "browser-leaf.sha256").read_text().split()[0]
    require(chrome_pin == hashlib.sha256(leaf).hexdigest(), "The isolated Chrome profile pins another NiFi certificate")
    for action in ("is-active", "is-enabled"):
        subprocess.run(["systemctl", action, "--quiet", "blr-nifi-cache-guard.service"], check=True, timeout=5)
    require(subprocess.run(["systemctl", "is-active", "--quiet", "nftables.service"], timeout=5).returncode == 3,
            "Conflicting nftables service")
    live.verify_relay(run)


def prepare():
    with lock(RUNTIME / "blr-launch.lock"):
        current = RUNTIME / "blr-current.json"
        if current.exists():
            past, _ = selected()
            require((past.state / "stopped").exists(), "The current session is still open. Run blr stop first.")
        require(not listening(PORTS), "A demonstration port is already in use")
        sha = checkout()
        run = live.Run(f"mode-a-viva-{live.now():%Y%m%d-%H%M%S}-{uuid4().hex[:6]}")
        offline(run)
        require(run.state == run.state.resolve(), "Expected a canonical private workspace")
        run.state.mkdir(mode=0o700)
        record = {"run": run.id, "commit": sha}
        run.create("prepared", record)
        with tempfile.NamedTemporaryFile(mode="w", dir=RUNTIME, prefix=".blr-current-", delete=False) as out:
            pending = Path(out.name)
            try:
                json.dump(record, out)
                out.flush()
                os.fsync(out.fileno())
                os.replace(pending, current)
            finally:
                pending.unlink(missing_ok=True)
    print(f"PASS private session {run.id} is prepared. Start blr kafka in CMD 1, then blr monitor here.", flush=True)


def identity(pid):
    try:
        process = Path(f"/proc/{pid}")
        fields = (process / "stat").read_text().rsplit(") ", 1)[1].split()
        if fields[0] != "Z" and process.stat().st_uid == os.getuid():
            return fields[19]
    except (FileNotFoundError, ProcessLookupError):
        return None
    return None


def owner(run, role):
    paths = sorted(run.state.glob(f"owner-{role}-[0-9]*"))
    if not paths:
        return None
    record = run.read(paths[-1].name)
    pid = record["pid"]
    return pid if record["start"] is not None and identity(pid) == record["start"] else None


def register(run, role):
    with lock(RUNTIME / "blr-launch.lock"):
        current, _ = selected()
        require(current.id == run.id and not (run.state / "stopping").exists(), "The session is closing or changed")
        require(owner(run, role) is None, f"CMD {role} is already running")
        pid = os.getpid()
        started = identity(pid)
        require(started is not None, "Cannot verify the launcher process identity")
        run.create(f"owner-{role}-{time.time_ns()}", {"pid": pid, "start": started})


def confirm(run):
    _, expected_sha = selected()
    sha = checkout()
    main = subprocess.check_output(["git", "rev-parse", "main", "origin/main"], cwd=ROOT, text=True).splitlines()
    require(main == [sha, sha] and sha == expected_sha, "Activation requires the prepared checkout on merged main")
    require(not any((run.state / marker).exists() for marker in ("authorization.json", "attempt", "stopping")),
            "Authorization has already been issued or this session is closing")
    baseline = run.baseline()

    def verify_baseline():
        require(run.latest() == baseline and run.watchdog() == (baseline, baseline), "Baseline or monitoring changed")

    verify_baseline()
    print(f"Session {run.id} at Kafka and Spark offset {baseline}. This confirmation spends one approval.")
    print("Confirm only if you hold the leader's approval for this exact run and the applicable academic clearance.")
    print("This new approval includes exactly one examiner-selected manual marker (1–3 normalized language tags).")
    require(input("Type ACTIVATE to confirm both and begin the 600-second observation: ") == "ACTIVATE",
            "Activation was declined")
    with lock(RUNTIME / "blr-launch.lock"):
        require(not (run.state / "stopping").exists(), "The session is closing")
        verify_baseline()
        require(checkout() == sha, "Checkout changed after confirmation")
        run.create("authorization.json", {"run": run.id, "commit": sha, "baseline": baseline,
                                          "academic_clearance": True,
                                          "manual_policy": live.EXAMINER_POLICY,
                                          "expires_utc": (live.now() + timedelta(hours=1)).isoformat()})


def audit(run):
    require((run.state / "closure").is_file(), "Wait for CMD 5 to stop intake and confirm cleanup")
    if (run.state / "offset-audit").is_file():
        print("PASS saved offset reconciliation " + json.dumps(run.read("offset-audit")))
    else:
        subprocess.run([run.config["python"], "-B", ROOT / "scripts/live_demo.py", run.id, "audit"], check=True)


def stop_owner(run, role, sig=signal.SIGINT, seconds=60):
    pid = owner(run, role)
    if pid is None:
        return
    fd = os.pidfd_open(pid)
    try:
        require(owner(run, role) == pid, f"{role} process identity changed")
        signal.pidfd_send_signal(fd, sig)
        require(select.select([fd], [], [], seconds)[0], f"{role} did not stop. Keep its evidence.")
    finally:
        os.close(fd)


def stop(run):
    with lock(RUNTIME / "blr-launch.lock"):
        if (run.state / "stopped").is_file():
            print("PASS this session is already stopped.")
            return
        if not (run.state / "stopping").exists():
            run.create("stopping", {"utc": utc()})
    with lock(run.state / "stop.lock"):
        stop_owner(run, "nifi", seconds=150)
        if (run.state / "nifi-started").is_file():
            with lock(run.config["nifi_home"] / "private/live-demo.lock"):
                run.nifi("stop")
                restore_initial_nifi_state(run)
        require(not listening(NIFI_PORTS), "NiFi, cache or relay is still listening. Keep Kafka and Spark available.")
        if (run.state / "authorization.json").exists() and not (run.state / "attempt").exists():
            permit = private(run.state / "authorization.json")
            os.link(permit, run.state / "authorization.revoked.json")
            permit.unlink()
        passed = True
        if (run.state / "attempt").exists():
            try:
                audit(run)
            except (OSError, ValueError, subprocess.SubprocessError):
                passed = False
                print("STOP the delivery audit is incomplete. Runtime evidence will be preserved.", file=sys.stderr)
        stop_owner(run, "dashboard", signal.SIGTERM)
        stop_owner(run, "monitor")
        stop_owner(run, "spark", seconds=90)
        logs = sorted(run.state.glob("spark-[0-9]*.log"))
        require(not logs or (run.state / logs[-1].stem.replace("spark-", "spark-stop-", 1)).is_file(),
                "Spark has no verified BLR_STOP. Keep Kafka available for recovery.")
        config = run.config["kafka_config"]
        broker = owner(run, "kafka")
        if broker is not None:
            require(int(kafka.lock_path(config).read_text()) == broker, "A different Kafka process owns the broker")
            kafka.stop(config)
        require(not listening(PORTS), "Unexpected listener remains. Review the private session evidence.")
        run.create("stopped", {"utc": utc(), "audit_passed": passed if (run.state / "attempt").exists() else None})
        print("PASS task services stopped. Kafka data, authorization and checkpoints are preserved.")
        require(passed, "The session stopped with an incomplete delivery audit")


def start(run, action):
    if action == "kafka":
        require(not listening({"9092", "9093"}), "Kafka ports are in use")
        private(kafka.validate_config(run.config["kafka_config"]), True)
    elif action == "monitor":
        require(owner(run, "kafka"), "Start blr kafka in CMD 1 first")
    elif action == "spark":
        require(owner(run, "monitor") and (run.state / "baseline").is_file(), "Wait for the CMD 2 Kafka baseline")
    else:
        require_spark_ready(run, baseline_required=action == "nifi")
        if action == "nifi":
            require(not listening(NIFI_PORTS), "The dedicated NiFi, cache and relay ports must be free")
            require(not (run.state / "authorization.json").exists(), "This session already issued its authorization")
        else:
            require(not listening({"8501"}), "Dashboard port is already occupied")
    register(run, action)
    if action == "kafka":
        kafka.start(run.config["kafka_config"])
    elif action == "nifi":
        with lock(run.config["nifi_home"] / "private/live-demo.lock"):
            live.nifi(run, confirm=confirm, started=lambda: run.create("nifi-started", {"utc": utc()}))
        print("Next in CMD 4 or CMD 5: blr audit, then blr stop. Keep CMD 2 monitoring.")
    else:
        if action == "spark":
            print("Wait for local[*] and matching offsets in CMD 2. Then run blr dashboard and blr nifi.", flush=True)
        getattr(live, action)(run)


def require_spark_ready(run, baseline_required):
    require(owner(run, "spark") and owner(run, "monitor"), "Start blr monitor and blr spark first")
    live.require_spark_start(run)
    current = run.watchdog()
    if baseline_required:
        require(current == (run.baseline(), run.baseline()), "Wait for Kafka and Spark to match the starting baseline")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", type=str.lower, choices=COMMANDS)
    action = parser.parse_args().action
    os.umask(0o077)
    if action == "prepare":
        prepare()
        return
    run, sha = selected()
    if action == "stop":
        stop(run)
        return
    require(not (run.state / "stopping").exists(), "The session is stopping or stopped")
    require(checkout() == sha, "The checkout changed. Run blr stop before preparing again.")
    if action in ROLES:
        start(run, action)
    elif action == "audit":
        audit(run)
    else:
        getattr(live, action)(run)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, TypeError, IndexError, EOFError, KeyboardInterrupt, live.Interrupted,
            subprocess.SubprocessError) as error:
        print(f"STOP {error}. Preserve evidence. No automatic retry.", file=sys.stderr)
        sys.exit(1)
    except Exception as error:
        print(f"STOP {type(error).__name__}. Preserve evidence. No automatic retry.", file=sys.stderr)
        sys.exit(1)
