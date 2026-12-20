"""Data-free interruption tests with a disposable local child process."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from g01_lifecycle import Interrupted, close_intake, stop_relay, stop_signals


@unittest.skipUnless(sys.platform.startswith("linux"), "The launcher runs in WSL")
class LifecycleTest(unittest.TestCase):
    def test_repeated_interrupts_do_not_break_closure(self):
        relay = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
        calls = []

        def fail_to_drain():
            calls.append("drain")
            os.kill(os.getpid(), signal.SIGINT)
            raise RuntimeError()

        try:
            with stop_signals() as check:
                os.kill(os.getpid(), signal.SIGINT)
                with self.assertRaises(Interrupted):
                    check()
                self.assertEqual(close_intake(
                    ("relay", lambda: stop_relay(relay)),
                    ("drain", fail_to_drain),
                    ("gate", lambda: calls.append("gate false")),
                ), ["drain"])
            self.assertIsNotNone(relay.poll())
            self.assertEqual(calls, ["drain", "gate false"])
        finally:
            stop_relay(relay)

    def test_sigterm_is_a_stop_request(self):
        with stop_signals() as check:
            check()
            os.kill(os.getpid(), signal.SIGTERM)
            with self.assertRaises(Interrupted):
                check()


if __name__ == "__main__":
    unittest.main()
