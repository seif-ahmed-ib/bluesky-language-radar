import asyncio
from argparse import Namespace
from contextlib import redirect_stdout
import hashlib
from io import StringIO
import json
from pathlib import Path
import ssl
import stat
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "producer/src"))

from manual_input import build_submission, write_submission
from producer import (DEFAULT_ENDPOINT, Publisher, endpoint_url, execute, isolated_topic, pump_inbox, receive_live,
                      run_genuine_capture, source_connection)
from websockets.exceptions import InvalidStatus
from records import (COLLECTION, Rejected, live_identity, manual_record, normalize_languages,
                     parse_object, provider_record, require_time, wire_record)
from replay import check_minimized, genuine_projection, manifest_path, minimized, new_manifest, read_capture, save_capture


VECTORS = json.loads((ROOT / "tests/integration/m02_integration_vectors.json").read_text())
C01 = json.loads((ROOT / "tests/integration/c01_vectors.json").read_text())
REFERENCE = VECTORS["reference_clock_us"]
SECRET = bytes.fromhex(VECTORS["hmac"]["test_only_key_hex"])


def post(alias="A", tags=None, operation="create", time_us=1796774401000000):
    return {"kind": "commit", "did": "synthetic-fixture", "time_us": time_us,
            "commit": {"collection": COLLECTION, "operation": operation, "rkey": alias,
                       "record": {"langs": ["ar", "en"] if tags is None else tags}}}


class TestClient:
    def __init__(self, full=0):
        self.full = full
        self.messages = []
        self.callbacks = []

    def poll(self, _seconds):
        return 0

    def produce(self, topic, *, key, value, on_delivery):
        if self.full:
            self.full -= 1
            raise BufferError
        self.messages.append((topic, key, json.loads(value)))
        self.callbacks.append(on_delivery)

    def finish(self, error=None):
        self.callbacks.pop(0)(error, None)


class Records(unittest.TestCase):
    def test_shared_normalization(self):
        for case in C01["normalization_cases"]:
            with self.subTest(case=case):
                self.assertEqual(normalize_languages(case["input"])[0], case["expected"])

    def test_shared_clock_bounds(self):
        for case in C01["clock_cases"]["cases"]:
            with self.subTest(case=case):
                if case["expected"]:
                    self.assertEqual(require_time(case["time_us"], C01["clock_cases"]["reference_us"]), case["time_us"])
                else:
                    with self.assertRaisesRegex(Rejected, "invalid_time"):
                        require_time(case["time_us"], C01["clock_cases"]["reference_us"])

    def test_json_errors(self):
        for raw in (b"\xff", b"{", b"[]", b'{"a":1,"a":2}', b'{"a":{"b":1,"b":2}}', b'{"a":NaN}',
                    b'{}{}', b'\xef\xbb\xbf{}'):
            with self.subTest(raw=raw), self.assertRaisesRegex(Rejected, "invalid_(json|type)"):
                parse_object(raw)

    def test_timestamp_lexical_token_and_bounds(self):
        for token in ('"1796774401000000"', "1.796774401e15", "1796774401000000.0", "true", "null",
                      "0", "-1", "4102444800000000", str(REFERENCE + 60_000_001)):
            event = post(time_us=parse_object(f'{{"value":{token}}}')["value"])
            with self.subTest(token=token), self.assertRaisesRegex(Rejected, "invalid_time"):
                provider_record(event, "live", REFERENCE, secret=SECRET)

    def test_provider_checks_discriminator_precedence_and_shape(self):
        cases = [({"kind": "identity"}, "filter_kind"), ({}, "invalid_type"),
                 ({"kind": "commit", "commit": {"collection": "app.bsky.actor.profile"}}, "filter_collection"),
                 ({"kind": "commit", "commit": {"collection": COLLECTION, "operation": "delete"}}, "filter_operation"),
                 ({"kind": "commit", "commit": {"collection": COLLECTION, "operation": None}}, "invalid_type"),
                 (post(tags="en"), "invalid_type"), ({**post(), "did": None}, "invalid_identity")]
        for event, reason in cases:
            with self.subTest(reason=reason), self.assertRaisesRegex(Rejected, reason):
                provider_record(event, "live", REFERENCE, secret=SECRET)
        event = post(tags=[])
        event["commit"]["record"].pop("langs")
        self.assertEqual(provider_record(event, "live", REFERENCE, secret=SECRET)[1]["languages"], [])
        event = {**post(), "source_mode": "forged", "extra": "synthetic"}
        expected = {"schema_version": 1, "event_time_us": 1796774401000000, "languages": ["ar", "en"],
                    "source_mode": "live"}
        self.assertEqual(provider_record(event, "live", REFERENCE, secret=SECRET)[1], expected)

    def test_shared_hmac(self):
        for row in VECTORS["hmac"]["vectors"]:
            self.assertEqual(live_identity(SECRET, *row["fields"][1:]), row["expected_hmac_sha256"])

    def test_endpoint_and_topic_safety(self):
        for endpoint in ("ws://example.com:1234", "ws://127.0.0.1:1234/?cursor=1", "http://127.0.0.1:1234"):
            with self.assertRaises(ValueError):
                endpoint_url(endpoint, False)
        with self.assertRaises(ValueError):
            isolated_topic("bluesky-languages")
        self.assertEqual(isolated_topic("bluesky-languages-test-a"), "bluesky-languages-test-a")

    def test_pilot_pins_endpoint_and_rejects_redirects(self):
        self.assertEqual(endpoint_url(DEFAULT_ENDPOINT, True), DEFAULT_ENDPOINT)
        for endpoint in (DEFAULT_ENDPOINT + "&cursor=1", DEFAULT_ENDPOINT.replace("jetstream2", "jetstream1"),
                         DEFAULT_ENDPOINT.replace("/subscribe?", "/other?")):
            with self.assertRaisesRegex(ValueError, "approved Jetstream endpoint"):
                endpoint_url(endpoint, True)
        with patch("producer.connect") as connect:
            connection = source_connection(DEFAULT_ENDPOINT, genuine=True)
            kwargs = connect.call_args.kwargs
            self.assertIsNone(kwargs["proxy"])
            self.assertTrue(kwargs["ssl"].check_hostname)
            self.assertEqual(kwargs["ssl"].verify_mode, ssl.CERT_REQUIRED)
            redirect = ValueError("fake redirect")
            self.assertIs(connection.process_redirect(redirect), redirect)


class Admission(unittest.TestCase):
    def new(self, full=0, capacity=100, ttl=120):
        self.now = 0
        self.client = TestClient(full=full)
        return Publisher(self.client, "test", capacity=capacity, ttl=ttl, clock=lambda: self.now)

    def test_shared_classification_and_ack_cut(self):
        publisher = self.new()
        fixture = VECTORS["clean_ingress"]
        for item in fixture["attempts"]:
            event = post(item["identity"], item["langs"], item["operation"], fixture["event_time_us_for_all_attempts"])
            publisher.accept(lambda: provider_record(event, "live", REFERENCE, secret=SECRET))
        self.assertEqual({k: publisher.counts[k.lower()] for k in fixture["expected_classification"]},
                         fixture["expected_classification"])
        publisher.pump()
        self.assertEqual(publisher.counts["acknowledged"], 0)
        self.assertEqual(publisher.counts["duplicate_pending"], 1)
        self.assertEqual([key for _, key, _ in self.client.messages], [None] * 3)
        self.assertEqual([value for _, _, value in self.client.messages], fixture["expected_wire_values"])
        while self.client.callbacks:
            self.client.finish()
        self.assertEqual(publisher.counts["acknowledged"], fixture["expected_ack_if_drained_clean"])

    def test_ttl_capacity_namespace_and_conflict(self):
        publisher = self.new(capacity=1, ttl=2)
        def item(key, lane="live", tags=None):
            return key, wire_record(123, tags or ["ar"], lane), 0, 0

        publisher.accept(lambda: item("A"))
        publisher.accept(lambda: item("A", tags=["en"]))
        publisher.pump()
        self.client.finish()
        publisher.accept(lambda: item("A"))
        publisher.accept(lambda: item("A", "manual"))
        publisher.pump()
        self.client.finish()
        self.now = 3
        publisher.accept(lambda: item("A", "manual"))
        self.assertEqual(publisher.counts["duplicate_conflict"], 1)
        self.assertEqual(publisher.counts["duplicate_acknowledged"], 1)
        self.assertEqual(publisher.counts["cache_evicted"], 1)
        self.assertEqual(publisher.counts["cache_expired"], 1)
        self.assertEqual(publisher.counts["admitted"], 3)

    def test_enqueue_retry_and_ambiguous_ack(self):
        publisher = self.new(full=1)
        event = post()
        decode = lambda: provider_record(event, "live", REFERENCE, secret=SECRET)
        publisher.accept(decode)
        publisher.pump()
        self.now = 1
        publisher.pump()
        self.client.finish(error="synthetic timeout")
        publisher.accept(decode)
        self.assertEqual(publisher.counts["enqueue_retries"], 1)
        self.assertEqual(publisher.counts["ambiguous"], 1)
        self.assertEqual(publisher.counts["duplicate_ambiguous"], 1)
        self.assertTrue(publisher.failed())
        self.assertEqual(len(self.client.messages), 1)

    def test_pilot_capacity_and_ttl_exclude_pending_records(self):
        publisher = self.new(capacity=8_000)
        wire = wire_record(123, ["ar"], "live")
        pending = lambda: ("pending", wire, 0, 0)
        publisher.accept(pending)
        for index in range(8_001):
            identity = f"fixture-{index}"
            publisher.accept(lambda: (identity, wire, 0, 0))
            publisher.complete(("live", identity), "acknowledged")

        self.assertEqual(len(publisher.recent), 8_000)
        self.assertEqual(publisher.counts["cache_evicted"], 1)
        self.assertEqual(next(iter(publisher.recent)), ("live", "fixture-1"))
        self.now = 119.999
        publisher.expire()
        self.assertEqual(publisher.counts["cache_expired"], 0)
        self.now = 120
        publisher.expire()
        self.assertEqual(publisher.counts["cache_expired"], 8_000)
        self.assertFalse(publisher.recent)

        publisher.accept(pending)
        self.assertEqual(publisher.counts["duplicate_pending"], 1)
        for index in range(32):
            publisher.accept(lambda: (f"pending-{index}", wire, 0, 0))
        self.assertIn(("live", "pending"), publisher.pending)
        self.assertEqual(len(publisher.pending), 32)
        self.assertEqual(publisher.counts["pending_classification"], 1)

    def test_buffer_full_exhaustion_is_definite(self):
        publisher = self.new(full=3)
        publisher.accept(lambda: provider_record(post(), "live", REFERENCE, secret=SECRET))
        for moment in range(3):
            self.now = moment
            publisher.pump()
        self.assertEqual(publisher.counts["definite_failure"], 1)
        self.assertEqual(publisher.counts["enqueue_retries"], 2)
        self.assertFalse(publisher.pending)
        self.assertFalse(self.client.messages)

    def test_shared_replay_coordinates(self):
        publisher = self.new()
        fixture = VECTORS["replay_file_reference"]
        data = "\n".join(fixture["physical_lines"]).encode() + b"\n"
        digest = hashlib.sha256(data).hexdigest()
        for line in fixture["attempt_line_numbers"]:
            event = check_minimized(parse_object(fixture["physical_lines"][line - 1]))
            publisher.accept(lambda: provider_record(event, "recorded", fixture["reference_clock_us"],
                                                      coordinate=(digest, line)))
        self.assertEqual(publisher.counts["duplicate_pending"], 1)
        publisher.pump()
        self.assertEqual([value for _, _, value in self.client.messages], fixture["expected_wire_values"])
        with self.assertRaisesRegex(Rejected, "invalid_identity"):
            provider_record(event, "recorded", fixture["reference_clock_us"], coordinate=(digest, 0))


class Files(unittest.TestCase):
    def test_shared_manual_strings(self):
        for case in VECTORS["manual_cases"]:
            if "input" not in case:
                continue
            if "expected_languages" not in case:
                with self.assertRaises(ValueError):
                    build_submission(case["input"])
                continue
            event, invalid, capped = build_submission(case["input"])
            self.assertEqual(event["langs"], case["expected_languages"])
            self.assertEqual(set(event), {"submission_id", "time_us", "langs"})
            if case.get("diagnostic") == "cap":
                self.assertGreater(capped, 0)
            if case.get("diagnostic") == "invalid_members":
                self.assertGreater(invalid, 0)

    def test_manual_no_overwrite_and_mode_a_handoff(self):
        event, _, _ = build_submission("EN_us, ar en-GB")
        with tempfile.TemporaryDirectory() as tmp:
            inbox = Path(tmp)
            path = write_submission(inbox, event)
            with self.assertRaises(FileExistsError):
                write_submission(inbox, {**event, "langs": ["fr"]})
            self.assertFalse(list((inbox / "tmp").iterdir()))
            self.assertEqual(parse_object(path.read_bytes()), event)
            self.assertEqual(manual_record(event, path.name, event["time_us"])[1]["languages"], ["en", "ar"])
            with self.assertRaisesRegex(Rejected, "invalid_identity"):
                manual_record(event, f"{uuid4()}.json", event["time_us"])

    def test_manual_claim_retry_and_ack_cleanup(self):
        client = TestClient()
        publisher = Publisher(client, "test")
        with tempfile.TemporaryDirectory() as tmp:
            inbox = Path(tmp)
            pending = inbox / "pending"
            pending.mkdir()
            event, _, _ = build_submission("ar en")
            ready = write_submission(inbox, event)
            pump_inbox(inbox, publisher)
            self.assertFalse(ready.exists())
            claimed = pending / ready.name
            self.assertTrue(claimed.exists())
            publisher.pump()
            self.assertTrue(claimed.exists())
            write_submission(inbox, event)
            pump_inbox(inbox, publisher)
            self.assertEqual(publisher.counts["duplicate_pending"], 1)
            self.assertTrue(claimed.exists())
            client.finish()
            self.assertFalse(claimed.exists())
            write_submission(inbox, event)
            write_submission(inbox, {**event, "submission_id": str(uuid4())})
            pump_inbox(inbox, publisher)
            self.assertEqual(publisher.counts["duplicate_acknowledged"], 1)
            self.assertEqual(publisher.counts["admitted"], 2)
            publisher.pump()
            client.finish(error="synthetic timeout")
            self.assertEqual(len(list(pending.iterdir())), 1)

    def test_replay_manifest_and_privacy(self):
        event = post()
        event["commit"]["record"].update(text="synthetic removed field", langs=["ar", {"unused": "discard"}])
        with self.assertRaisesRegex(Rejected, "invalid_minimized_shape"):
            check_minimized(event)
        projected = minimized(event)
        self.assertEqual(projected["commit"]["record"], {"langs": ["ar", None]})
        self.assertNotIn("did", projected)
        data = (json.dumps(projected) + "\n{}\n").encode()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sample.jsonl"
            manifest = new_manifest("sample", "ws://127.0.0.1:1", REFERENCE - 1, REFERENCE, 2, data)
            save_capture(path, data, manifest)
            read_manifest, digest, lines = read_capture(path)
            self.assertEqual(read_manifest, manifest)
            self.assertEqual(digest, hashlib.sha256(data).hexdigest())
            self.assertEqual(len(list(lines)), 2)
            path.write_bytes(data + b"{}\n")
            with self.assertRaisesRegex(ValueError, "digest"):
                read_capture(path)
            manifest_path(path).write_text(json.dumps({**manifest, "provenance": "genuine"}))
            path.unlink()  # The gate must reject before attempting to open the capture.
            with self.assertRaisesRegex(ValueError, "D08 clearance"):
                read_capture(path)


class Profiles(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.environment = {}
        self.enterContext(patch("producer.os.environ", self.environment))
        self.enterContext(patch.object(asyncio.get_running_loop(), "add_signal_handler"))
        self.enterContext(redirect_stdout(StringIO()))
        self.client = self.enterContext(patch("producer.kafka_client"))
        self.client.return_value.flush.return_value = 0
        self.enterContext(patch("producer.require_topic"))
        self.secret = self.enterContext(patch("producer.read_secret", return_value=SECRET))
        self.live = self.enterContext(patch("producer.run_live", new_callable=AsyncMock))
        self.replay = self.enterContext(patch("producer.run_replay", new_callable=AsyncMock))
        self.capture = self.enterContext(patch("producer.run_capture", new_callable=AsyncMock))

    async def test_live_and_mock_capacity(self):
        self.environment["BLR_GENUINE_SOURCE_APPROVED"] = "1"  # Unit stub with the entire I/O path mocked.
        cases = (("live", DEFAULT_ENDPOINT, 8_000),
                 ("mock", "ws://127.0.0.1:8765", 100))
        for mode, endpoint, expected in cases:
            with self.subTest(mode=mode):
                args = Namespace(mode=mode, endpoint=endpoint, topic="bluesky-languages-test-cache", run_id="cache")
                self.assertEqual(await execute(args), 0)
                publisher = self.live.await_args.args[1]
                self.assertEqual((publisher.capacity, publisher.ttl), (expected, 120))

    async def test_live_deadline_sets_stop_and_drains(self):
        self.environment["BLR_GENUINE_SOURCE_APPROVED"] = "1"

        async def await_stop(_args, _publisher, stop, **_kwargs):
            await asyncio.wait_for(stop.wait(), 1)

        self.live.side_effect = await_stop
        with patch("producer.PILOT_SECONDS", 0.02):
            self.assertEqual(await execute(Namespace(mode="live", endpoint=DEFAULT_ENDPOINT)), 0)
        self.assertEqual(self.live.await_args.args[1].counts["pilot_deadline"], 1)
        self.client.return_value.flush.assert_called_once()

    async def test_both_replay_provenances_and_genuine_gate(self):
        data = b"{}\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cache.jsonl"
            manifest = new_manifest("cache", "ws://127.0.0.1:1", REFERENCE - 1, REFERENCE, 1, data)
            save_capture(path, data, manifest)
            with patch("producer.capture_path", return_value=path):
                args = Namespace(mode="replay", input=path, topic="bluesky-languages-test-cache", rate=10)
                self.assertEqual(await execute(args), 0)
                publisher = self.replay.await_args.args[4]
                self.assertEqual((publisher.capacity, publisher.ttl), (100, 120))

                manifest_path(path).write_text(json.dumps({**manifest, "provenance": "genuine"}))
                args.topic = None
                with self.assertRaisesRegex(ValueError, "D08 clearance"):
                    await execute(args)
                self.assertEqual(self.client.call_count, 1)
                self.assertEqual(self.replay.await_count, 1)

                self.environment["BLR_GENUINE_REPLAY_APPROVED"] = "1"
                self.assertEqual(await execute(args), 0)
                publisher = self.replay.await_args.args[4]
                self.assertEqual((publisher.capacity, publisher.ttl), (100, 120))

    async def test_unapproved_live_and_remote_capture_fail_before_io(self):
        endpoint = f"wss://source.invalid/?wantedCollections={COLLECTION}"
        with self.assertRaisesRegex(ValueError, "D04/D08 clearance"):
            await execute(Namespace(mode="live", endpoint=endpoint))
        with self.assertRaisesRegex(ValueError, "literal loopback"):
            await execute(Namespace(mode="capture", endpoint=endpoint))
        self.client.assert_not_called()
        self.secret.assert_not_called()
        self.live.assert_not_awaited()
        self.capture.assert_not_awaited()


class GenuineCapture(unittest.IsolatedAsyncioTestCase):
    def fixture(self):
        event = post(tags=["EN_us", "en", "ar-EG", "???", "fr", "de"])
        event["handle"] = "synthetic handle"
        event["commit"]["record"]["text"] = "synthetic private marker"
        return event

    def socket(self):
        socket = Mock()
        socket.recv = AsyncMock()
        socket.transport.get_extra_info.return_value.version.return_value = "TLSv1.3"
        return socket

    def test_projection_checks_eligibility_and_normalizes_before_storage(self):
        event = self.fixture()
        expected = {"kind": "commit", "time_us": event["time_us"], "commit": {
            "collection": COLLECTION, "operation": "create", "record": {"langs": ["en", "ar", "fr"]}}}
        self.assertEqual(genuine_projection(event, REFERENCE), expected)
        for event in (post(operation="update"), post(tags=[]), post(tags="en"), post(time_us="123")):
            with self.subTest(event=event), self.assertRaises(Rejected):
                genuine_projection(event, REFERENCE)

    async def test_capture_gate_is_separate_and_precedes_io(self):
        args = Namespace(mode="capture-live", endpoint=DEFAULT_ENDPOINT)
        with patch("producer.os.environ", {"BLR_GENUINE_SOURCE_APPROVED": "1", "BLR_GENUINE_REPLAY_APPROVED": "1"}), \
                patch("producer.source_connection") as source, patch("producer.kafka_client") as kafka, \
                patch.object(asyncio.get_running_loop(), "add_signal_handler"):
            with self.assertRaisesRegex(ValueError, "separate D08 clearance"):
                await execute(args)
            source.assert_not_called()
            kafka.assert_not_called()

        with patch("producer.os.environ", {"BLR_GENUINE_CAPTURE_APPROVED": "1"}), \
                patch("producer.run_genuine_capture", new_callable=AsyncMock) as capture, \
                patch("producer.kafka_client") as kafka, patch("producer.read_secret") as secret, \
                patch.object(asyncio.get_running_loop(), "add_signal_handler"):
            self.assertEqual(await execute(args), 0)
            capture.assert_awaited_once()
            kafka.assert_not_called()
            secret.assert_not_called()

    async def test_cap_and_seal_match_replay_integrity_check(self):
        socket = self.socket()
        socket.recv.side_effect = [b"not-json", json.dumps(post(operation="delete")), json.dumps(self.fixture())]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "sample.jsonl"
            args = Namespace(output=path, records=1, seconds=1)
            with patch("producer.new_capture_path", return_value=path), \
                    patch("producer.source_connection", new=AsyncMock(return_value=socket)), \
                    redirect_stdout(StringIO()) as output:
                await run_genuine_capture(args, DEFAULT_ENDPOINT, asyncio.Event())
            self.assertIn('"sealed": 1', output.getvalue())
            self.assertNotIn("synthetic private marker", output.getvalue())
            self.assertEqual(socket.recv.await_count, 3)
            socket.transport.abort.assert_called_once()
            for file in (path, manifest_path(path)):
                self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)
            with self.assertRaisesRegex(ValueError, "D08 clearance"):
                read_capture(path)
            manifest, digest, lines = read_capture(path, allow_genuine=True)
            self.assertEqual((manifest["provenance"], manifest["record_count"], manifest["sha256"]), ("genuine", 1, digest))
            [line] = list(lines)
            self.assertEqual(parse_object(line), genuine_projection(self.fixture(), REFERENCE))
            path.write_bytes(line + line)
            with self.assertRaisesRegex(ValueError, "digest"):
                read_capture(path, allow_genuine=True)

    async def test_provider_alert_discards_buffered_records(self):
        socket = self.socket()
        socket.recv.side_effect = [json.dumps(self.fixture()), '{"type":"rate_limited","detail":"synthetic private marker"}']
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "sample.jsonl"
            with patch("producer.new_capture_path", return_value=path), \
                    patch("producer.source_connection", new=AsyncMock(return_value=socket)), redirect_stdout(StringIO()):
                with self.assertRaisesRegex(ValueError, "provider error or throttling"):
                    await run_genuine_capture(Namespace(output=path, records=2, seconds=1), DEFAULT_ENDPOINT, asyncio.Event())
            self.assertFalse(path.exists())
            self.assertFalse(manifest_path(path).exists())
            socket.transport.abort.assert_called_once()

    async def test_deadline_seals_only_frames_already_minimized(self):
        socket = self.socket()
        count = 0

        async def frames(**_kwargs):
            nonlocal count
            count += 1
            if count == 1:
                return json.dumps(self.fixture())
            await asyncio.Future()

        socket.recv.side_effect = frames
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "deadline.jsonl"
            with patch("producer.new_capture_path", return_value=path), \
                    patch("producer.source_connection", new=AsyncMock(return_value=socket)), redirect_stdout(StringIO()):
                await asyncio.wait_for(run_genuine_capture(Namespace(output=path, records=5, seconds=0.05),
                                                           DEFAULT_ENDPOINT, asyncio.Event()), 1)
            self.assertEqual(read_capture(path, allow_genuine=True)[0]["record_count"], 1)
            socket.transport.abort.assert_called_once()


class SourceBudget(unittest.IsolatedAsyncioTestCase):
    async def test_pilot_stops_without_retry_on_connection_failure(self):
        cases = ((ssl.SSLCertVerificationError(), "TLS verification"),
                 (InvalidStatus(Mock(status_code=429)), "HTTP 429"),
                 (InvalidStatus(Mock(status_code=302)), "redirect rejected"),
                 (TimeoutError(), "interrupted"))
        for error, reason in cases:
            publisher = Publisher(TestClient(), "test")
            with self.subTest(reason=reason), patch("producer.source_connection", side_effect=error) as connect:
                with self.assertRaisesRegex(ValueError, reason):
                    await receive_live(DEFAULT_ENDPOINT, SECRET, publisher, asyncio.Event(), genuine=True)
                connect.assert_called_once()
                self.assertEqual(publisher.counts["source_reconnect_attempts"], 0)

    async def test_pilot_provider_error_stops_before_admission(self):
        socket = AsyncMock()
        socket.transport = Mock()
        socket.transport.get_extra_info.return_value.version.return_value = "TLSv1.3"
        socket.recv.side_effect = [b'{"error":"synthetic private marker"}', json.dumps(post()).encode()]
        publisher = Publisher(TestClient(), "test")
        with patch("producer.source_connection") as connect, redirect_stdout(StringIO()) as output:
            connect.return_value.__aenter__.return_value = socket
            with self.assertRaisesRegex(ValueError, "provider error or throttling"):
                await receive_live(DEFAULT_ENDPOINT, SECRET, publisher, asyncio.Event(), genuine=True)
        socket.recv.assert_awaited_once()
        self.assertEqual(publisher.counts["source_provider_stop"], 1)
        self.assertFalse(publisher.pending)
        self.assertIn('"protocol": "TLSv1.3"', output.getvalue())
        self.assertNotIn("private marker", output.getvalue())

    async def test_readiness_failures_exhaust_reconnect_budget(self):
        publisher = Publisher(TestClient(), "test")
        with patch("producer.source_connection", side_effect=OSError) as connect, patch("producer.pause", new=AsyncMock()):
            with self.assertRaisesRegex(ValueError, "retry budget exhausted"):
                await receive_live("ws://127.0.0.1:1", SECRET, publisher, asyncio.Event())
        self.assertEqual(connect.call_count, 4)
        self.assertEqual(publisher.counts["source_reconnect_attempts"], 3)
        self.assertEqual(publisher.counts["source_gap_uncertain"], 4)


if __name__ == "__main__":
    unittest.main()
