"""Dashboard contract and synthetic UI checks. No services or live data needed."""
from contextlib import redirect_stdout
import csv
from datetime import datetime, timezone
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
from reader import age, aggregates, export_csv, progress, provenance


class DashboardTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name)
        self.fixture = json.loads((ROOT / "dashboard/fixtures/preliminary.json").read_text())

    def write(self, filename, contents):
        (self.output / filename).write_text(json.dumps(contents))

    def test_exact_per_post_shares_and_multiple_windows(self):
        self.write("preliminary.json", self.fixture)
        result = aggregates(self.output, "complete")
        last = [r for r in result["rows"] if r["start_utc"].endswith("14:19:00")]
        self.assertEqual(len({r["start_utc"] for r in result["rows"]}), 12)
        self.assertEqual({r["posts"] for r in last}, {226})
        self.assertEqual([(r["count"], r["share_percent"]) for r in last[:2]], [(166, 73.45), (102, 45.13)])
        self.assertGreater(sum(r["share_percent"] for r in last), 100)
        self.assertEqual(result, aggregates(self.output, "complete"))

    def test_missing_empty_and_invalid_snapshot(self):
        with self.assertRaises(FileNotFoundError):
            aggregates(self.output, "complete")
        self.fixture["rows"] = []
        self.write("preliminary.json", self.fixture)
        self.assertEqual(aggregates(self.output, "complete")["rows"], [])
        (self.output / "preliminary.json").write_text('{"rows":')
        with self.assertRaises(ValueError):
            aggregates(self.output, "complete")

    def test_append_reads_distinct_windows_and_validates_rows(self):
        item = dict(self.fixture, stage="final", rows=self.fixture["rows"][:8])
        self.write("final-1.json", item)
        self.write("final-2.json", dict(item, batch=2, rows=self.fixture["rows"][8:16]))
        self.assertEqual(len(aggregates(self.output, "append")["rows"]), 16)
        item["rows"][0]["language"] = "=evil"
        self.write("final-3.json", item)
        with self.assertRaises(ValueError):
            aggregates(self.output, "append")

    def test_provenance_and_staleness(self):
        self.assertEqual(provenance("live", "live-a"), "Genuine live · Mode A")
        self.assertEqual(provenance("live", "live-b"), "Genuine live · Mode B")
        self.assertEqual(provenance("replay", "synthetic"), "Synthetic recorded replay")
        self.assertEqual(provenance("replay", "recorded"), "Genuine recorded replay")
        self.assertIn("unconfirmed", provenance("live", "auto"))
        with self.assertRaises(ValueError):
            provenance("replay", "live-b")
        self.assertEqual(age(datetime(2026, 1, 1, tzinfo=timezone.utc),
                             datetime(2026, 1, 2, tzinfo=timezone.utc)), "Stale")

    def test_optional_kafka_offsets_require_same_sample(self):
        sample = {"batch": 1, "time_utc": "2026-12-18T14:20:00Z", "end": {"topic": {"0": 10}}}
        self.write("progress.json", sample)
        self.assertIsNone(progress(self.output)["lag"])
        self.write("dashboard-progress.json", dict(sample, batch=0, latest={"topic": {"0": 14}}))
        self.assertIsNone(progress(self.output)["lag"])
        self.write("dashboard-progress.json", dict(sample, latest={"topic": {"0": 14}}))
        self.assertEqual(progress(self.output)["lag"], 4)

    def test_csv_exports_only_validated_columns(self):
        self.write("preliminary.json", self.fixture)
        rows = aggregates(self.output, "complete")["rows"]
        rows[0]["private"] = "=HIDDEN()"
        output = export_csv(rows[:1])
        self.assertNotIn("HIDDEN", output)
        [row] = list(csv.DictReader(io.StringIO(output)))
        self.assertEqual(list(row), ["language", "start_utc", "end_utc", "count", "posts", "share_percent"])
        self.assertEqual(row["language"], "en")

    def test_spark_console_preserved_with_opt_in_sidecar(self):
        spec = importlib.util.spec_from_file_location("spark_main", ROOT / "spark/src/main.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        raw = {"batchId": 1, "timestamp": "2026-12-18T14:20:00Z", "sources": [{
            "startOffset": {"topic": {"0": 7}}, "endOffset": {"topic": {"0": 10}},
            "latestOffset": {"topic": {"0": 14}}, "numInputRows": 3}]}
        query = SimpleNamespace(recentProgress=[SimpleNamespace(json=json.dumps(raw))])
        first, second = io.StringIO(), io.StringIO()
        with redirect_stdout(first):
            module.report_progress(query, self.output, (-1, ""))
        self.assertFalse((self.output / "dashboard-progress.json").exists())
        with redirect_stdout(second):
            module.report_progress(query, self.output, (-1, ""), dashboard_metrics=True)
        self.assertEqual(first.getvalue(), second.getvalue())
        self.assertEqual(progress(self.output)["lag"], 4)

    def test_ui_demo_controls(self):
        from streamlit.testing.v1 import AppTest
        app = ROOT / "dashboard/streamlit_app.py"
        with patch.object(sys, "argv", [str(app), "--demo"]):
            rendered = AppTest.from_file(str(app)).run()
            self.assertFalse(rendered.exception)
            self.assertEqual(rendered.title[0].value, "Bluesky Language Radar")
            rendered.text_input(key="search").set_value("French").run()
            self.assertFalse(rendered.exception)
            self.assertEqual(set(rendered.dataframe[0].value["language_label"]), {"French (fr)"})
            rendered.toggle(key="paused").set_value(True).run()
            self.assertFalse(rendered.exception)
            rendered.toggle(key="paused").set_value(False).run()
            self.assertFalse(rendered.exception)


if __name__ == "__main__":
    unittest.main()
