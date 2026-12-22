"""Focused launcher guards and real POSIX signal delivery with disposable fixtures."""

import json
import os
from contextlib import contextmanager
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import live_demo as live
import live_mode_a as mode_a
from g01_lifecycle import Interrupted, stop_signals


def supervise(root):
    live.ROOT = root
    run = SimpleNamespace(state=root, config={"spark_home": root}, jars=[], baseline=lambda: 0)
    run.create = lambda name, value: (root / name).write_text(json.dumps(value))
    live.spark(run)


@unittest.skipUnless(sys.platform.startswith("linux"), "The launcher runs in WSL")
class LauncherTest(unittest.TestCase):
    def test_counter_snapshot_selects_only_the_reviewed_processor_context(self):
        scope = "Count acknowledged (processor-id)"
        def row(context, value, name="BLR acknowledged"):
            return dict(context=context, name=name, valueCount=value)

        cases = (
            ("processor only", [row(scope, 7)], (), {"acknowledged": 7}),
            ("both scopes", [row(scope, 7), row("All Processors", 7)], (), {"acknowledged": 7}),
            ("unrelated", [row("Other (id)", 9), row(scope, 1, "custom")], (), {}),
            ("unregistered", [], (), {}),
            ("missing required", [], ("acknowledged",), "Missing"),
            ("global only", [row("All Processors", 7)], (), "Missing"),
            ("ambiguous", [row(scope, 7), row(scope, 7)], (), "Ambiguous"),
            ("malformed", [row(scope, True)], (), "Invalid"),
        )
        for label, rows, required, expected in cases:
            with self.subTest(label=label):
                api = Mock()
                api.call.return_value = {"counters": {"aggregateSnapshot": {"counters": rows}}}
                if isinstance(expected, dict):
                    self.assertEqual(mode_a.counters(api, {"acknowledged": scope}, required), expected)
                else:
                    with self.assertRaisesRegex(ValueError, expected):
                        mode_a.counters(api, {"acknowledged": scope}, required)

    def test_manual_command_has_no_intake_activation_path(self):
        with tempfile.TemporaryDirectory() as area:
            run = SimpleNamespace(state=Path(area))
            with patch.object(live.subprocess, "run") as command, self.assertRaisesRegex(ValueError, "not active"):
                live.manual(run)
            command.assert_not_called()

    def examiner_run(self, area, policy=live.EXAMINER_POLICY):
        root = Path(area)
        run = SimpleNamespace(state=root, id="mode-a-fixture",
                              config={"python": Path(sys.executable), "nifi_home": root},
                              watchdog=Mock())
        def create(name, value):
            with (root / name).open("x") as out:
                json.dump(value, out)
        run.create = create
        run.read = lambda name: json.loads((root / name).read_text())
        permit = {"run": run.id, "academic_clearance": True, "expires_utc": "2090-01-01T00:00:00+00:00"}
        if policy is not None:
            permit["manual_policy"] = policy
        create("authorization.json", permit)
        create("attempt", {})
        create("manual-window", {"deadline_monotonic": time.monotonic() + 100})
        return run

    def test_examiner_selected_marker_uses_real_private_file_writer_once(self):
        import shutil
        with tempfile.TemporaryDirectory() as area:
            run = self.examiner_run(area)
            cli = run.state / "private/manual-cli"
            (cli / "producer/src").mkdir(parents=True)
            (cli / "config").mkdir()
            for relative in ("producer/src/manual_input.py", "producer/src/records.py", "config/project.example.json"):
                shutil.copyfile(live.ROOT / relative, cli / relative)
            with live.lock(run.state / "observation.lock"), patch("builtins.input", return_value="PT-BR ja pt") as prompt:
                live.manual(run)
                with self.assertRaisesRegex(ValueError, "already used"):
                    live.manual(run)
            self.assertEqual(prompt.call_count, 1)
            files = list((cli / "runtime/inbox/ready").glob("*.json"))
            self.assertEqual(len(files), 1)
            self.assertEqual(json.loads(files[0].read_text())["langs"], ["pt", "ja"])
            self.assertEqual(run.read("manual-attempt")["languages"], ["pt", "ja"])
            self.assertEqual(live.expected_manual_tags(run), ["pt", "ja"])

    def test_invalid_examiner_input_does_not_consume_attempt(self):
        for value in ("", "123 ???", "en ???", "en ar ja fr"):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as area:
                run = self.examiner_run(area)
                with live.lock(run.state / "observation.lock"), patch("builtins.input", return_value=value), \
                        patch.object(live.subprocess, "run") as command:
                    with self.assertRaisesRegex(ValueError, "usable language tags"):
                        live.manual(run)
                    command.assert_not_called()
                self.assertFalse((run.state / "manual-attempt").exists())

    def test_expiry_or_closure_while_examiner_types_blocks_write(self):
        for marker in ("intake-closed", "stopping", "expiry", "unhealthy"):
            with self.subTest(marker=marker), tempfile.TemporaryDirectory() as area:
                run = self.examiner_run(area)
                def answer(_):
                    if marker == "expiry":
                        (run.state / "manual-window").write_text(json.dumps({"deadline_monotonic": 0}))
                    elif marker == "unhealthy":
                        run.watchdog.side_effect = ValueError("unhealthy")
                    else:
                        run.create(marker, {})
                    return "ja"
                with live.lock(run.state / "observation.lock"), patch("builtins.input", side_effect=answer), \
                        patch.object(live.subprocess, "run") as command:
                    with self.assertRaises(ValueError):
                        live.manual(run)
                    command.assert_not_called()
                self.assertFalse((run.state / "manual-attempt").exists())

    def test_historical_scope_stays_fixed_and_unknown_policy_rejected(self):
        for policy in (None, "unknown"):
            with self.subTest(policy=policy), tempfile.TemporaryDirectory() as area:
                run = self.examiner_run(area, policy)
                with live.lock(run.state / "observation.lock"), patch("builtins.input") as prompt, \
                        patch.object(live.subprocess, "run") as command:
                    if policy is None:
                        live.manual(run)
                        self.assertEqual(command.call_args.args[0][-1], "en, ar")
                        self.assertEqual(live.expected_manual_tags(run), ["en", "ar"])
                    else:
                        with self.assertRaisesRegex(ValueError, "Unrecognized"):
                            live.manual(run)
                        command.assert_not_called()
                    prompt.assert_not_called()

    def test_examiner_audit_requires_marker_and_records_selected_tags(self):
        with tempfile.TemporaryDirectory() as area:
            run = self.examiner_run(area)
            run.config["python"] = Path(sys.prefix) / "bin/python"
            run.baseline = lambda: 1
            run.latest = lambda: 2
            run.processed = lambda: (2, 1, "fixture")
            run.create("closure", {"deltas": {"acknowledged": 1}, "complete_observation": True})
            with patch.object(live, "verify_cut", return_value=({"live": 1, "manual": 0}, None)):
                with self.assertRaisesRegex(ValueError, "examiner-selected"):
                    live.audit(run)
            self.assertFalse((run.state / "offset-audit").exists())
            run.create("manual-attempt", {"languages": ["ja"], "utc": "fixture"})
            with patch.object(live, "verify_cut", return_value=({"live": 0, "manual": 1}, 1)):
                live.audit(run)
            self.assertEqual(run.read("offset-audit")["manual_languages"], ["ja"])
            self.assertEqual(run.read("offset-audit")["manual_offset"], 1)

    def test_stale_spark_progress_stays_unhealthy_even_with_zero_lag(self):
        with tempfile.TemporaryDirectory() as area:
            run = object.__new__(live.Run)
            run.state = Path(area)
            sample = dict(utc="2000-01-01T00:00:00+00:00", kafka=0, spark=0, healthy=True)
            (run.state / "monitor.jsonl").write_text(json.dumps(sample) + "\n")
            with live.lock(run.state / "monitor.lock"), live.lock(run.state / "spark.lock"):
                with self.assertRaisesRegex(ValueError, "stale"):
                    run.watchdog()

    def test_missing_approval_fails_before_nifi_or_relay_start(self):
        run = Mock()
        run.require_approval.side_effect = ValueError("Fresh leader authorization is missing")
        with self.assertRaisesRegex(ValueError, "authorization is missing"):
            live.nifi(run)
        run.nifi.assert_not_called()

    def test_authorization_rejects_changed_baseline_and_consumed_attempt(self):
        with tempfile.TemporaryDirectory() as area:
            run = object.__new__(live.Run)
            run.state, run.id = Path(area), "mode-a-fixture"
            (run.state / "authorization.json").touch()
            permit = dict(run=run.id, commit="a" * 40, baseline=1, academic_clearance=True,
                          expires_utc="2090-01-01T00:00:00+00:00")
            run.read = lambda name: permit if name == "authorization.json" else {"end": 2}
            with patch.object(live.subprocess, "check_output", side_effect=["a" * 40, "", "a" * 40, ""]):
                with self.assertRaisesRegex(ValueError, "starting offset"):
                    run.require_approval()
                permit["baseline"] = 2
                marker = run.state / "attempt"
                marker.write_text("original")
                with self.assertRaisesRegex(ValueError, "already attempted"):
                    run.require_approval()
                self.assertEqual(marker.read_text(), "original")

    def test_exact_cut_accepts_manual_marker_and_rejects_a_kafka_key(self):
        record = Mock()
        record.error.return_value = None
        record.offset.return_value = 1
        record.key.return_value = None
        record.headers.return_value = None
        record.value.return_value = json.dumps({"schema_version": 1, "source_mode": "manual", "languages": ["en", "ar"],
                                                "event_time_us": time.time_ns() // 1000}).encode()
        consumer = Mock()
        consumer.get_watermark_offsets.return_value = (0, 2)
        consumer.poll.return_value = record
        backend = SimpleNamespace(Consumer=Mock(return_value=consumer),
                                  TopicPartition=lambda topic, partition: SimpleNamespace(topic=topic, partition=partition))
        run = SimpleNamespace(id="mode-a-fixture", read=lambda name: {} if name == "authorization.json" else {"utc": "historical"})
        with patch.dict(sys.modules, confluent_kafka=backend):
            counts, manual_offset = live.verify_cut(run, 1, 2)
            self.assertEqual((counts, manual_offset), ({"live": 0, "manual": 1}, 1))
            self.assertFalse(backend.Consumer.call_args.args[0]["enable.auto.commit"])
            consumer.commit.assert_not_called()
            run.read = lambda name: {"manual_policy": live.EXAMINER_POLICY} if name == "authorization.json" else {"languages": ["ja"]}
            with self.assertRaisesRegex(ValueError, "Unexpected tags"):
                live.verify_cut(run, 1, 2)
            value = json.loads(record.value.return_value)
            value["languages"] = ["ja"]
            record.value.return_value = json.dumps(value).encode()
            self.assertEqual(live.verify_cut(run, 1, 2)[1], 1)
            record.key.return_value = b"invalid-synthetic-key"
            with self.assertRaisesRegex(ValueError, "Invalid C01"):
                live.verify_cut(run, 1, 2)

    def test_interrupt_between_publication_and_relay_restores_genuine_gates(self):
        api = Mock()
        api.call.side_effect = lambda path: {
            "/group": {"component": {"parameterContext": {"id": "context"}}},
            "/flow/processors/source/status": {"processorStatus": {"aggregateSnapshot": {"flowFilesOut": 0}}},
            "/flow/group/status?recursive=true": {"processGroupStatus": {"aggregateSnapshot": {"flowFilesQueued": 0}}},
        }[path]
        processors = {"Genuine WebSocket": {"id": "source", "state": "DISABLED"},
                      "Read complete manual ready files": {"id": "manual", "state": "STOPPED"}}
        services = {"Genuine Jetty client": {"id": "jetty", "state": "DISABLED"},
                    "G01 pinned relay TLS": {"id": "pin", "state": "DISABLED"}}
        records = {}
        run = SimpleNamespace(baseline=lambda: 1, latest=lambda: 1, watchdog=lambda: (1, 1),
                              create=lambda name, value: records.update({name: value}))

        def service_state(_api, service, state):
            if (service, state) == ("pin", "ENABLED"):
                signal.raise_signal(signal.SIGINT)

        admin = SimpleNamespace(require=live.require, listeners=lambda: [], service_state=Mock(side_effect=service_state),
                                await_result=lambda test, message, **_: live.require(test(), message))
        controller = SimpleNamespace(m=admin, change_gate=Mock(), proc_state=Mock())
        with patch.object(mode_a, "processor_maps", return_value=(processors, services)), \
                patch.object(mode_a, "counter_scopes", return_value={}), \
                patch.object(mode_a, "counters", return_value={}), patch.object(mode_a.subprocess, "Popen") as relay:
            with stop_signals() as check, self.assertRaises(Interrupted):
                mode_a.observe(api, controller, run, "/group", check)
            relay.assert_not_called()
        self.assertEqual([call.args[-1] for call in controller.change_gate.call_args_list], [True, False])
        self.assertEqual([call.args[1:] for call in controller.proc_state.call_args_list],
                         [("source", "STOPPED"), ("source", "DISABLED"), ("manual", "STOPPED")])
        self.assertFalse(records["closure"]["complete_observation"])
        self.assertIn("attempt", records)

    def test_observation_deadline_requires_healthy_final_connection_and_monitor(self):
        cases = (
            ("healthy", None),
            ("disconnected at deadline", "session dropped"),
            ("disconnected during final checks", "session dropped"),
            ("stale monitor at deadline", "Monitor is stale"),
        )
        for outcome, failure in cases:
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as area:
                self.check_observation_deadline(Path(area), outcome, failure)

    def check_observation_deadline(self, state, outcome, failure):
        clock = 0
        deadline = None
        running = False
        final_samples = 0
        records = {}

        @contextmanager
        def simulate_timer(_seconds, error):
            nonlocal deadline
            if not isinstance(error, TimeoutError):
                deadline = error
            yield

        def expire(_seconds):
            nonlocal clock
            clock = 600
            raise deadline

        def launch(*_args, **_kwargs):
            nonlocal running
            running = True
            return SimpleNamespace(poll=lambda: None if running else 0)

        def stop(_relay):
            nonlocal running
            running = False

        def sockets(*_args, **_kwargs):
            if clock == 600 and (outcome == "disconnected at deadline" or
                                 outcome == "disconnected during final checks" and final_samples):
                return ""
            return "0 0 127.0.0.1:40000 127.0.0.1:18444\n"

        def watchdog():
            nonlocal final_samples
            if clock == 600:
                final_samples += 1
                if outcome == "stale monitor at deadline":
                    raise ValueError("Monitor is stale")
            return 1, 1

        health = {"flowFilesQueued": 0, "connectionStatusSnapshots": [
            {"connectionStatusSnapshot": {"id": str(i), "sourceName": "Count received", "destinationName": "Next",
                                          "flowFilesQueued": 0, "bytesQueued": 0}}
            for i in range(59)
        ]}
        receipt = iter((0, 1))
        api = Mock()
        api.call.side_effect = lambda path: {
            "/group": lambda: {"component": {"parameterContext": {"id": "context"}}},
            "/flow/processors/source/status": lambda: {"processorStatus": {"aggregateSnapshot": {"flowFilesOut": next(receipt)}}},
            "/flow/group/status?recursive=true": lambda: {"processGroupStatus": {"aggregateSnapshot": health}},
        }[path]()
        processors = {"Genuine WebSocket": {"id": "source", "state": "DISABLED"},
                      "Read complete manual ready files": {"id": "manual", "state": "STOPPED"}}
        services = {"Genuine Jetty client": {"id": "jetty", "state": "DISABLED"},
                    "G01 pinned relay TLS": {"id": "pin", "state": "DISABLED"}}
        admin = SimpleNamespace(require=live.require,
                                listeners=lambda: ["LISTEN 0 1 127.0.0.1:18444 0.0.0.0:*"] if running else [],
                                service_state=Mock(), await_result=lambda test, message, **_: live.require(test(), message))
        controller = SimpleNamespace(m=admin, change_gate=Mock(), proc_state=Mock())
        run = SimpleNamespace(state=state, config={"haproxy": "fixture", "relay_home": state, "relay_lib": state},
                              baseline=lambda: 1, latest=lambda: 1, watchdog=watchdog,
                              create=lambda name, value: records.update({name: value}))
        with patch.object(mode_a, "processor_maps", return_value=(processors, services)), \
                patch.object(mode_a, "counter_scopes", return_value={}), \
                patch.object(mode_a, "counters", return_value={}), patch.object(mode_a, "timer", simulate_timer), \
                patch.object(mode_a, "stop_relay", stop), patch.object(mode_a.subprocess, "Popen", launch), \
                patch.object(mode_a.subprocess, "check_output", sockets), \
                patch.object(mode_a.time, "monotonic", lambda: clock), patch.object(mode_a.time, "sleep", expire):
            if failure:
                with self.assertRaisesRegex(ValueError, failure):
                    mode_a.observe(api, controller, run, "/group", lambda: None)
            else:
                mode_a.observe(api, controller, run, "/group", lambda: None)
        self.assertIs(records["closure"]["complete_observation"], failure is None)
        self.assertEqual(records["closure"]["observation_seconds"], 600)
        self.assertFalse(running)
        self.assertEqual([call.args[-1] for call in controller.change_gate.call_args_list], [True, False])

    def test_spark_shutdown_targets_the_verified_child_and_records_its_cut(self):
        with tempfile.TemporaryDirectory() as area:
            root = Path(area)
            app = root / "spark/src/main.py"
            app.parent.mkdir(parents=True)
            app.write_text(
                "import signal, time\n"
                "def stop(*_):\n"
                "    print('BLR_STOP {\"processed_end\": {}}', flush=True)\n"
                "    raise SystemExit(0)\n"
                "signal.signal(signal.SIGTERM, stop)\n"
                "print('BLR_START {\"master\": \"local[*]\", \"profile\": \"live\", \"topic\": \"bluesky-languages\", \"mode\": \"complete\"}', flush=True)\n"
                "while True:\n"
                "    time.sleep(0.1)\n"
            )
            submit = root / "bin/spark-submit"
            submit.parent.mkdir()
            submit.write_text(f"#!{sys.executable}\nimport subprocess, sys, threading\ni = sys.argv.index({str(app)!r})\n"
                              "status = []\n"
                              "worker = threading.Thread(target=lambda: status.append(subprocess.call([sys.executable, *sys.argv[i:]])))\n"
                              "worker.start()\nworker.join()\nsys.exit(status[0])\n")
            submit.chmod(0o700)
            process = subprocess.Popen([sys.executable, __file__, "--fixture", area],
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            try:
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    if any("BLR_START " in log.read_text() for log in root.glob("spark-*.log")):
                        break
                    self.assertIsNone(process.poll())
                    time.sleep(0.05)
                else:
                    self.fail("The local fixture did not start")
                os.kill(process.pid, signal.SIGINT)
                os.kill(process.pid, signal.SIGINT)
                output, _ = process.communicate(timeout=10)
                self.assertEqual(process.returncode, 0, output)
                self.assertIn("Waiting for Spark BLR_STOP", output)
                self.assertIn("BLR_STOP", output)
                self.assertEqual(len(list(root.glob("spark-stop-*"))), 1)
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.communicate(timeout=10)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--fixture":
        supervise(Path(sys.argv[2]))
    else:
        unittest.main()
