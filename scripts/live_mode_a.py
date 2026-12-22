"""One authorized Mode A observation using the existing private NiFi admin helpers."""

import importlib.util
import io
import os
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import signal
import subprocess
import sys
import time

from g01_lifecycle import close_intake, stop_relay, stop_signals


def load_helper(path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def utc():
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def timer(seconds, exception):
    def expired(*_):
        raise exception

    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def processor_maps(api, group):
    processors = api.call(group + "/processors")["processors"]
    services = api.call("/flow" + group + "/controller-services?includeAncestorGroups=false")["controllerServices"]
    return ({item["component"]["name"]: item["component"] for item in processors},
            {item["component"]["name"]: item["component"] for item in services})


COUNTER_KEYS = ("received", "filtered", "invalid", "admitted", "acknowledged", "duplicate",
                "source_failure", "adapter_failure", "pending_classification", "publish_failed")


def counter_scopes(processors):
    scopes = {}
    for key in COUNTER_KEYS:
        name = "Count " + key.replace("_", " ")
        processor = processors[name]
        if (processor["type"] != "org.apache.nifi.processors.standard.UpdateCounter"
                or processor["config"]["properties"].get("counter-name") != "BLR " + key
                or processor["config"]["properties"].get("delta") != "1"):
            raise ValueError(f"Unexpected NiFi counter configuration for {name}")
        scopes[key] = f"{name} ({processor['id']})"
    if len(set(scopes.values())) != len(scopes):
        raise ValueError("Ambiguous NiFi processor counter scopes")
    return scopes


def counters(api, scopes, required=()):
    rows = api.call("/counters")["counters"]["aggregateSnapshot"]["counters"]
    result = {}
    global_keys = set()
    for row in rows:
        name = row["name"]
        key = name.removeprefix("BLR ")
        if key == name or key not in scopes:
            continue
        context = row["context"]
        if context.startswith("All "):
            global_keys.add(key)
        if context != scopes[key]:
            continue
        if key in result:
            raise ValueError(f"Ambiguous processor-scoped NiFi counter: {key}")
        value = row["valueCount"]
        if type(value) is not int or value < 0:
            raise ValueError(f"Invalid processor-scoped NiFi counter: {key}")
        result[key] = value
    missing = (set(required) | global_keys) - result.keys()
    if missing:
        raise ValueError("Missing processor-scoped NiFi counters: " + ", ".join(sorted(missing)))
    return result


def watch_queues(queues, since):
    for queue in queues:
        source = queue["sourceName"]
        count = queue["flowFilesQueued"]
        limit = 2 if source == "Count admitted" and queue["destinationName"].startswith("Publish") else 100
        if source in ("Count pending classification", "Count publish failed", "Count source failure", "Count adapter failure") and count:
            raise ValueError("A failure route queued a record for Hold")
        if count >= limit or queue["bytesQueued"] >= 8 * 1024 * 1024:
            last = since.setdefault(queue["id"], time.monotonic())
            if time.monotonic() - last >= 15:
                raise ValueError("A queue stayed at its bound for 15 seconds")
        else:
            since.pop(queue["id"], None)


def observe(api, controller, run, group, check_stop):
    m = controller.m
    procs, services = processor_maps(api, group)
    scopes = counter_scopes(procs)
    previous_counters = {}

    def sample_counters(required=()):
        values = counters(api, scopes, previous_counters.keys() | set(required))
        if any(values[key] < old for key, old in previous_counters.items()):
            raise ValueError("A processor-scoped NiFi counter decreased")
        previous_counters.update(values)
        return values

    source = procs["Genuine WebSocket"]["id"]
    manual = procs["Read complete manual ready files"]["id"]
    jetty = services["Genuine Jetty client"]["id"]
    pin = services["G01 pinned relay TLS"]["id"]
    context = "/parameter-contexts/" + api.call(group)["component"]["parameterContext"]["id"]

    def receipt():
        return api.call("/flow/processors/" + source + "/status")["processorStatus"]["aggregateSnapshot"]["flowFilesOut"]

    def snapshot():
        return api.call("/flow" + group + "/status?recursive=true")["processGroupStatus"]["aggregateSnapshot"]

    def listening():
        return any(line.split()[3] == "127.0.0.1:18444" for line in m.listeners())

    def session_ports():
        lines = subprocess.check_output(["ss", "-Htn", "state", "established"], text=True, timeout=3).splitlines()
        return {row.split()[-2] for row in lines if row.split()[-1] == "127.0.0.1:18444"}

    def await_first(baseline):
        while True:
            check_stop()
            run.watchdog()
            if receipt() > baseline:
                return
            time.sleep(0.15)

    def drain():
        m.await_result(lambda: snapshot()["flowFilesQueued"] == 0, "Drain incomplete; preserve Hold and queues")

    def watch_start():
        while not listening():
            check_stop()
            if relay.poll() is not None:
                raise ValueError("HAProxy exited before listener readiness")
            time.sleep(0.15)

    def check_connection():
        m.require(relay.poll() is None and session_ports() == ports, "Relay or source session dropped or reconnected")

    def check_health():
        check_stop()
        check_connection()
        run.watchdog()
        status = snapshot()
        queues = [entry["connectionStatusSnapshot"] for entry in status["connectionStatusSnapshots"]]
        m.require(len(queues) == 59, "Incomplete queue telemetry")
        watch_queues(queues, since)
        observed = sample_counters()
        m.require(all(observed.get(key, 0) == before.get(key, 0) for key in
                      ("publish_failed", "pending_classification", "source_failure", "adapter_failure")),
                  "NiFi reported a source or delivery failure")

    def watch_session():
        manual_open = False
        while True:
            check_health()
            if not manual_open and time.monotonic() >= started + 120:
                controller.proc_state(api, manual, "RUNNING")
                run.create("manual-window", {"deadline_monotonic": started + 600})
                manual_open = True
                print("MANUAL NOW: run blr manual in CMD 4 under this session’s manual policy.", flush=True)
            time.sleep(0.3)

    before = sample_counters()
    baseline = receipt()
    start = run.baseline()
    m.require(run.watchdog() == (start, start) and run.latest() == start, "Baseline offsets changed")
    m.require(snapshot()["flowFilesQueued"] == 0 and not listening(), "Expected empty queues and a closed relay")
    m.require(procs["Genuine WebSocket"]["state"] == "DISABLED" and
              procs["Read complete manual ready files"]["state"] == "STOPPED" and
              services["Genuine Jetty client"]["state"] == services["G01 pinned relay TLS"]["state"] == "DISABLED",
              "Unexpected armed inlet state")
    check_stop()
    run.create("attempt", {"utc": utc(), "baseline": start})
    relay = None
    completed = False
    started = None
    since = {}
    stop_reason = "activation incomplete"
    try:
        controller.change_gate(api, context, True)
        check_stop()
        m.service_state(api, pin, "ENABLED")
        check_stop()
        m.require(run.watchdog() == (start, start) and run.latest() == start,
                  "Baseline offsets changed immediately before relay")
        with (run.state / "relay.log").open("x") as log, timer(30, TimeoutError("30-second first-receipt deadline exceeded")):
            relay = subprocess.Popen(
                ["timeout", "--signal=TERM", "--kill-after=2s", "637s", run.config["haproxy"], "-db", "-f",
                 run.config["relay_home"] / "haproxy.cfg"],
                env=os.environ | {"LD_LIBRARY_PATH": str(run.config["relay_lib"])},
                stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
            )
            watch_start()
            m.service_state(api, jetty, "ENABLED")
            check_stop()
            controller.proc_state(api, source, "STOPPED")
            check_stop()
            controller.proc_state(api, source, "RUNNING")
            await_first(baseline)
        started = time.monotonic()
        first = utc()
        run.create("first-receipt", {"utc": first})
        print(f"T0 {first} first confirmed genuine receipt", flush=True)
        ports = session_ports()
        m.require(len(ports) == 1, "Expected one established source session")
        class ObservationDeadline(Exception):
            pass

        try:
            with timer(max(0.001, started + 600 - time.monotonic()), ObservationDeadline()):
                watch_session()
        except ObservationDeadline:
            # The alarm can interrupt a health check. Use fresh checks before
            # accepting the interval, then stop intake in the common cleanup.
            check_health()
            check_connection()
            check_stop()
            completed = True
            stop_reason = "600-second timer and final health checks"
    except Exception as error:
        stop_reason = type(error).__name__
        raise
    finally:
        cutoff = time.monotonic()
        seconds = round(cutoff - started, 3) if started is not None else None
        failed = close_intake(
            ("stop owned relay", lambda: stop_relay(relay)),
            ("close manual window", lambda: run.create("intake-closed", {"utc": utc(), "elapsed_seconds": seconds,
                                                                       "reason": stop_reason})),
            ("stop genuine processor", lambda: controller.proc_state(api, source, "STOPPED")),
            ("disable genuine processor", lambda: controller.proc_state(api, source, "DISABLED")),
            ("stop manual processor", lambda: controller.proc_state(api, manual, "STOPPED")),
            ("disable genuine Jetty", lambda: m.service_state(api, jetty, "DISABLED")),
            ("disable relay TLS service", lambda: m.service_state(api, pin, "DISABLED")),
            ("confirm relay listener closed", lambda: m.await_result(lambda: not listening(), "Relay still listening", seconds=5)),
            ("drain queues", drain),
            ("restore publication false", lambda: controller.change_gate(api, context, False)),
        )
        if failed:
            run.create("cleanup-failed", failed)
            raise ValueError("Closure did not fully pass; keep Kafka and Spark available, preserve evidence")
        after = sample_counters(("received", "admitted", "acknowledged") if completed else ())
        run.create("closure", {"complete_observation": completed, "observation_seconds": seconds,
                               "first_receipt_utc": first if started is not None else None,
                               "counter_scope": "processor",
                               "closed_utc": utc(), "deltas": {k: v - before.get(k, 0) for k, v in after.items()}})
        print("PASS intake and relay stopped, queues drained, publication false. Reconcile in CMD 2.", flush=True)


def activate(run, m, confirm=None):
    arm = load_helper(run.config["admin_dir"] / "final-mode-a-arm.py")
    controller = load_helper(run.config["admin_dir"] / "final-mode-a-operator.py")
    controller.RELAY = run.config["relay_home"]
    if confirm is None:
        run.require_approval()
    print("Checking the loaded cache firewall. Windows may prompt for your WSL sudo password.", flush=True)
    firewall = subprocess.check_output(["sudo", "nft", "-j", "list", "ruleset"], text=True, timeout=90)
    m.verify_rules(m.json.loads(firewall))
    if confirm is None:
        if input(f"Type ACTIVATE {run.id} from CMD 5 to spend this single authorization: ") != f"ACTIVATE {run.id}":
            raise ValueError("Activation was not confirmed")
        run.require_approval()
    with stop_signals() as check_stop:
        arm.START = run.baseline()

        def monitored():
            check_stop()
            m.require(run.watchdog() == (arm.START, arm.START), "Pre-activation offsets changed")
            return utc()

        arm.monitored = monitored
        previous_stdin = sys.stdin
        try:
            sys.stdin = io.StringIO(firewall)
            arm.main()
        finally:
            sys.stdin = previous_stdin
        records = sorted(m.PRIVATE.glob("arming-result-*.json"))
        evidence = m.json.loads(m.private(records[-1]).read_text())
        m.require(evidence["startingOffset"] == arm.START, "Arming was not recorded against the fresh baseline")
        check_stop()
    # Keep normal interrupt behavior while the operator waits at the prompt.
    if confirm is not None:
        confirm(run)
    with stop_signals() as check_stop:
        check_stop()
        run.require_approval()
        with run.observation_lock(), m.tls_context(m.PRIVATE / "admin-tls") as tls:
            api = m.API(tls)
            observe(api, controller, run, "/process-groups/" + evidence["group"], check_stop)
