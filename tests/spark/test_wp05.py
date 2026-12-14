import json
from pathlib import Path
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spark/src"))

from main import MAX_TIME_US, private_directory, select_profile, verify_checkpoint, wire_error


VECTORS = json.loads((ROOT / "tests/integration/c01_vectors.json").read_text(encoding="utf-8"))


class Wire(unittest.TestCase):
    def test_shared_structure_vectors(self):
        for row in VECTORS["schema_cases"]:
            with self.subTest(id=row["id"]):
                raw = json.dumps(row["value"]).encode()
                # S31 is structurally valid in JSON Schema. The raw C01 oracle R02 rejects 1.0.
                expected = row["expected"] and row["id"] != "S31"
                self.assertEqual(wire_error(raw, MAX_TIME_US) is None, expected)

    def test_shared_lexical_vectors(self):
        for row in VECTORS["raw_cases"]:
            with self.subTest(id=row["id"]):
                self.assertEqual(wire_error(row["raw"].encode(), MAX_TIME_US) is None, row["expected_accept"])

    def test_shared_clock_vectors(self):
        clock = VECTORS["clock_cases"]
        for row in clock["cases"]:
            with self.subTest(time=row["time_us"]):
                event = {**VECTORS["schema_cases"][0]["value"], "event_time_us": row["time_us"]}
                self.assertEqual(wire_error(json.dumps(event).encode(), clock["reference_us"]) is None, row["expected"])

    def test_kafka_envelope_and_bytes(self):
        raw = VECTORS["raw_cases"][0]["raw"].encode()
        self.assertIsNone(wire_error(raw + b" \r\n", MAX_TIME_US))
        for value in (None, b"\xff", b"\xef\xbb\xbf" + raw, raw + b"{}"):
            self.assertEqual(wire_error(value, MAX_TIME_US), "invalid_json")
        self.assertEqual(wire_error(raw, MAX_TIME_US, key=b"synthetic"), "kafka_envelope")
        self.assertEqual(wire_error(raw, MAX_TIME_US, headers=[("extra", b"value")]), "kafka_envelope")


class Profiles(unittest.TestCase):
    def test_c02_profiles(self):
        cases = [("live", "", "latest"), ("replay", "-replay", "earliest"), ("test", "-test", "earliest"),
                 ("parity-a", "-test-a", "earliest"), ("parity-b", "-test-b", "earliest")]
        for profile, suffix, offset in cases:
            clock = None if profile == "live" else MAX_TIME_US
            self.assertEqual(select_profile(profile, None, "complete", clock, False),
                             (profile, f"bluesky-languages{suffix}", offset))
        self.assertEqual(select_profile("test", "wp05-run", "append", MAX_TIME_US, False),
                         ("test-wp05-run", "bluesky-languages-test-wp05-run", "earliest"))

    def test_reject_cross_profile_settings(self):
        for args in (("test", None, "append", MAX_TIME_US, False), ("test", "a", "append", MAX_TIME_US, False),
                     ("test", "../escape", "complete", MAX_TIME_US, False), ("replay", None, "complete", None, False),
                     ("live", "test", "complete", None, False), ("live", None, "complete", MAX_TIME_US, False)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                select_profile(*args)

    def test_path_validation_under_runtime_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            root, outside = base / "root", base / "outside"
            outside.mkdir()
            private_directory(root / "output" / "test", root)
            (root / "link").symlink_to(outside, target_is_directory=True)
            (root / "file").touch()
            read_only = root / "read-only"
            read_only.mkdir(mode=0o500)
            try:
                for path, reason in ((outside, "under"), (root / ".." / "outside", "under"),
                                     (root / "link" / "test", "symlinks"), (root / "file", "not a directory"),
                                     (read_only, "not writable"), (read_only / "test", "not writable")):
                    with self.subTest(path=path.name), self.assertRaisesRegex(ValueError, reason):
                        private_directory(path, root)
                self.assertFalse(list(outside.iterdir()))
                self.assertFalse(list(read_only.iterdir()))
            finally:
                read_only.chmod(0o700)

    def test_checkpoint_compatibility_never_resets(self):
        with tempfile.TemporaryDirectory() as temporary:
            checkpoint = Path(temporary)
            settings = {"mode": "complete", "topic": "test-run"}
            verify_checkpoint(checkpoint, settings)
            verify_checkpoint(checkpoint, settings)
            with self.assertRaisesRegex(ValueError, "incompatible"):
                verify_checkpoint(checkpoint, {**settings, "mode": "append"})
            self.assertEqual(json.loads((checkpoint / "blr-profile.json").read_text()), settings)
            old = checkpoint / "old"
            old.mkdir()
            (old / "metadata").touch()
            with self.assertRaisesRegex(ValueError, "no WP05 contract"):
                verify_checkpoint(old, settings)
            self.assertTrue((old / "metadata").exists())


if __name__ == "__main__":
    unittest.main()
