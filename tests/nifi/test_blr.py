"""Exercise the CMD workflow's private session, consent and shutdown boundaries."""

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import blr
import live_demo as live


class FixtureRun:
    def __init__(self, root, run_id):
        self.id = run_id
        self.state = root / run_id
        self.config = {"nifi_home": root, "kafka_config": root / "kafka.properties"}

    def create(self, name, value):
        with (self.state / name).open("x") as out:
            json.dump(value, out)

    def read(self, name):
        return json.loads((self.state / name).read_text())

    def baseline(self):
        return 25032

    def latest(self):
        return 25032

    def watchdog(self):
        return 25032, 25032


class BlrTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.sha = "a" * 40
        self.run = FixtureRun(self.root, "mode-a-viva-20260101-010101-123abc")
        self.run.state.mkdir()

    def prepare_fixture(self):
        self.run.create("prepared", {"run": self.run.id, "commit": self.sha})
        (self.root / "blr-current.json").write_text(json.dumps(self.run.read("prepared")))

    def test_prepare_uses_a_fresh_session_and_does_not_replace_an_open_one(self):
        with patch.object(blr, "RUNTIME", self.root), patch.object(blr, "checkout", return_value=self.sha), \
                patch.object(blr, "private", side_effect=lambda path, *_: path), \
                patch.object(live, "Run", side_effect=lambda name: FixtureRun(self.root, name)), \
                patch.object(blr, "offline") as offline, patch.object(blr, "listening", return_value=set()):
            blr.prepare()
            first, _ = blr.selected()
            self.assertNotEqual(first.id, self.run.id)
            self.assertFalse((first.state / "authorization.json").exists())
            with self.assertRaisesRegex(ValueError, "still open"):
                blr.prepare()
            first.create("stopped", {})
            blr.prepare()
            second, _ = blr.selected()
            self.assertNotEqual(second.id, first.id)
            self.assertTrue(first.state.is_dir())
            self.assertEqual(offline.call_count, 2)

    def test_only_explicit_confirm_issues_one_receipt_for_detected_baseline(self):
        with patch.object(blr, "RUNTIME", self.root), patch.object(blr, "selected", return_value=(self.run, self.sha)), \
                patch.object(blr, "checkout", return_value=self.sha), \
                patch.object(blr.subprocess, "check_output", return_value=f"{self.sha}\n{self.sha}\n"), \
                patch("builtins.input", side_effect=["no", "ACTIVATE"]) as prompt:
            with self.assertRaisesRegex(ValueError, "declined"):
                blr.confirm(self.run)
            self.assertFalse((self.run.state / "authorization.json").exists())
            blr.confirm(self.run)
            self.assertEqual(self.run.read("authorization.json")["baseline"], 25032)
            self.assertEqual(self.run.read("authorization.json")["commit"], self.sha)
            self.assertIs(self.run.read("authorization.json")["academic_clearance"], True)
            self.assertEqual(self.run.read("authorization.json")["manual_policy"], live.EXAMINER_POLICY)
            with self.assertRaisesRegex(ValueError, "already been issued"):
                blr.confirm(self.run)
            self.assertEqual(prompt.call_count, 2)

    def test_changed_baseline_after_confirmation_leaves_no_receipt(self):
        self.run.latest = Mock(side_effect=[25032, 25033])
        with patch.object(blr, "RUNTIME", self.root), patch.object(blr, "selected", return_value=(self.run, self.sha)), \
                patch.object(blr, "checkout", return_value=self.sha), \
                patch.object(blr.subprocess, "check_output", return_value=f"{self.sha}\n{self.sha}\n"), \
                patch("builtins.input", return_value="ACTIVATE"):
            with self.assertRaisesRegex(ValueError, "Baseline"):
                blr.confirm(self.run)
        self.assertFalse((self.run.state / "authorization.json").exists())

    def test_stop_keeps_kafka_up_until_spark_stop_is_recorded(self):
        self.prepare_fixture()
        (self.run.state / "spark-800.log").touch()
        with patch.object(blr, "RUNTIME", self.root), patch.object(blr, "listening", return_value=set()), \
                patch.object(blr, "stop_owner") as shutdown, patch.object(live.kafka, "stop") as broker, \
                patch.object(blr, "owner", return_value=12), patch.object(live.kafka, "lock_path", return_value=self.root / "broker"):
            with self.assertRaisesRegex(ValueError, "verified BLR_STOP"):
                blr.stop(self.run)
            broker.assert_not_called()
            self.run.create("spark-stop-800", {})
            (self.root / "broker").write_text("12")
            shutdown.reset_mock()
            blr.stop(self.run)
            self.assertEqual([call.args[1] for call in shutdown.call_args_list], ["nifi", "dashboard", "monitor", "spark"])
            broker.assert_called_once_with(self.run.config["kafka_config"])
            self.assertTrue((self.run.state / "stopped").is_file())

    def test_stop_uses_identity_checked_pidfd(self):
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
        try:
            os.chmod(self.run.state, 0o700)
            old = os.umask(0o077)
            try:
                self.run.create("owner-monitor-1", {"pid": child.pid, "start": blr.identity(child.pid)})
            finally:
                os.umask(old)
            with patch.object(live, "RUNTIME", self.root):
                blr.stop_owner(self.run, "monitor", signal.SIGTERM, seconds=3)
                self.assertIsNone(blr.owner(self.run, "monitor"))
            self.assertEqual(child.wait(timeout=3), -signal.SIGTERM)
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=3)


if __name__ == "__main__":
    unittest.main()
