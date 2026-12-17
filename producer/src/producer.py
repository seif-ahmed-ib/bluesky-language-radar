"""Run Mode B live intake, an isolated mock, or offline I03 replay."""

import argparse
import asyncio
from collections import Counter, OrderedDict
import fcntl
import json
import logging
import os
from pathlib import Path
import re
import secrets
import signal
import ssl
import stat
import sys
import time
from urllib.parse import urlsplit

from confluent_kafka import KafkaException, Producer
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus, WebSocketException

from manual_input import inbox_path, rename_new
from records import (COLLECTION, MAX_RECORD_BYTES, MAX_TIME_US, PROJECT, ROOT, RUN_ID, Rejected, manual_record, parse_object,
                     provider_record, utc_us)
from replay import (MAX_CAPTURE_BYTES, capture_path, check_minimized, genuine_projection, manifest_path, minimized,
                    new_manifest, read_capture, save_capture)


LIVE_TOPIC = PROJECT["topic"]
DEFAULT_ENDPOINT = f"wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections={COLLECTION}"
CACHE_CAPACITY = 100
PILOT_CACHE_CAPACITY = 8_000  # D09 bounded genuine Mode B pilot only.
CACHE_TTL = 120
PENDING_LIMIT = 32
BUFFER_ATTEMPTS = 3
DELIVERY_SECONDS = 8
DRAIN_SECONDS = 10
PILOT_SECONDS = 600
PILOT_SAMPLE_SECONDS = 5
CAPTURE_MAX_RECORDS = 1_000
CAPTURE_MAX_SECONDS = 30


class Publisher:
    """One Kafka client and its bounded, process-local admission state."""

    def __init__(self, client, topic, *, capacity=CACHE_CAPACITY, ttl=CACHE_TTL, clock=time.monotonic):
        self.client, self.topic = client, topic
        self.capacity, self.ttl, self.clock = capacity, ttl, clock
        self.pending = {}
        self.recent = OrderedDict()
        self.counts = Counter()

    def expire(self):
        while self.recent and self.clock() - next(iter(self.recent.values()))[0] >= self.ttl:
            self.recent.popitem(last=False)
            self.counts["cache_expired"] += 1

    def accept(self, decode, manual_path=None, *, already_pending=False):
        self.counts["received"] += 1
        try:
            identity, wire, invalid, capped = decode()
        except Rejected as error:
            reason = str(error)
            self.counts["filtered" if reason.startswith("filter_") else "invalid"] += 1
            self.counts[reason] += 1
        except OSError:
            self.counts["manual_io_errors"] += 1
            self.counts["pending_classification"] += 1
            return
        else:
            self.counts["invalid_tag_members"] += invalid
            self.counts["capped_tags"] += capped
            if not wire["languages"]:
                self.counts["filtered"] += 1
                self.counts["filter_no_tags"] += 1
            else:
                self.expire()
                key = wire["source_mode"], identity  # The process owns one topic/profile.
                if key in self.pending or key in self.recent:
                    self.counts["duplicate"] += 1
                    state = "pending" if key in self.pending else self.recent[key][1]
                    self.counts[f"duplicate_{state}"] += 1
                    if key in self.pending and wire != self.pending[key]["wire"]:
                        self.counts["duplicate_conflict"] += 1
                elif already_pending or len(self.pending) >= PENDING_LIMIT:
                    # No admission when ownership or queue state cannot be resolved.
                    self.counts["pending_classification"] += 1
                    return
                else:
                    self.counts["admitted"] += 1
                    self.pending[key] = {"wire": wire, "path": manual_path, "attempts": 0,
                                         "next_attempt": self.clock(), "enqueued": False}
                    return
        if manual_path is not None:
            self.remove_manual(manual_path)

    def remove_manual(self, path):
        try:
            path.unlink()
        except OSError:
            self.counts["manual_io_errors"] += 1

    def complete(self, key, outcome):
        job = self.pending.pop(key)
        self.expire()
        self.recent[key] = self.clock(), outcome
        if len(self.recent) > self.capacity:
            self.recent.popitem(last=False)
            self.counts["cache_evicted"] += 1
        self.counts[outcome] += 1
        if outcome == "acknowledged" and job["path"] is not None:
            self.remove_manual(job["path"])

    def pump(self):
        self.client.poll(0)
        for key, job in list(self.pending.items()):
            if job["enqueued"] or job["next_attempt"] > self.clock():
                continue
            job["attempts"] += 1
            if job["attempts"] > 1:
                self.counts["enqueue_retries"] += 1
            value = json.dumps(job["wire"], separators=(",", ":"), allow_nan=False).encode("utf-8")

            def delivered(error, _message, item=key):
                # A callback error does not prove the broker never persisted the record.
                self.complete(item, "ambiguous" if error is not None else "acknowledged")

            try:
                self.client.produce(self.topic, key=None, value=value, on_delivery=delivered)
            except BufferError:
                self.counts["buffer_full"] += 1
                if job["attempts"] == BUFFER_ATTEMPTS:
                    self.complete(key, "definite_failure")
                else:
                    job["next_attempt"] = self.clock() + 0.15 * job["attempts"]
            except KafkaException:
                # Synchronous failure here means produce() did not enqueue.
                self.complete(key, "definite_failure")
            else:
                job["enqueued"] = True
                self.counts["enqueued"] += 1

    def failed(self):
        return any(self.counts[name] for name in ("definite_failure", "ambiguous", "pending_classification",
                                                  "manual_io_errors"))

    def drain(self):
        deadline = self.clock() + DRAIN_SECONDS
        while any(not job["enqueued"] for job in self.pending.values()) and self.clock() < deadline:
            self.pump()
            time.sleep(0.05)
        queue_remaining = self.client.flush(max(0, deadline - self.clock()))
        self.counts["pending_delivery"] = len(self.pending)
        self.counts["kafka_queue_remaining"] = queue_remaining


def kafka_client():
    logger = logging.getLogger("blr.kafka")
    logger.disabled = True  # Do not let library callbacks emit endpoint/error details to evidence.
    return Producer({"bootstrap.servers": PROJECT["bootstrap_servers"], "acks": "all",
                     "enable.idempotence": True, "retries": 3, "retry.backoff.ms": 150,
                     "retry.backoff.max.ms": 750, "delivery.timeout.ms": DELIVERY_SECONDS * 1000,
                     "request.timeout.ms": 3000, "queue.buffering.max.messages": PENDING_LIMIT,
                     "allow.auto.create.topics": False}, logger=logger)


def require_topic(client, topic):
    # Query metadata without asking Kafka to create a named topic.
    metadata = client.list_topics(timeout=5).topics.get(topic)
    if (metadata is None or metadata.error or len(metadata.partitions) != PROJECT["partition_count"]
            or any(part.leader < 0 or len(part.replicas) != 1 or part.leader not in part.isrs
                   for part in metadata.partitions.values())):
        raise ValueError("Create and verify the C02 single-replica topic explicitly before starting.")


def isolated_topic(topic):
    if not topic or not re.fullmatch(re.escape(LIVE_TOPIC) + r"-test(?:-[a-z0-9][a-z0-9-]{0,62})?", topic):
        raise ValueError("Synthetic publishing requires an explicit C02 test topic.")
    return topic


def endpoint_url(value, genuine):
    try:
        url = urlsplit(value)
        port = url.port
    except ValueError:
        raise ValueError("Invalid WebSocket endpoint.") from None
    if url.username or url.password or url.fragment or not url.hostname:
        raise ValueError("Invalid WebSocket endpoint.")
    if genuine:
        if value != DEFAULT_ENDPOINT:
            raise ValueError("The genuine pilot requires the approved Jetstream endpoint.")
    elif url.scheme != "ws" or url.hostname not in {"127.0.0.1", "::1"} or url.query or not port:
        raise ValueError("Synthetic endpoints require ws on a literal loopback address and explicit port.")
    return value


def read_secret():
    name = os.environ.get("BLR_HMAC_KEY_FILE")
    if not name or Path(name).resolve().is_relative_to(ROOT):
        raise ValueError("Set BLR_HMAC_KEY_FILE to a private 32-byte key outside the checkout.")
    with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as key_file:
        metadata = os.fstat(key_file.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_mode & 0o077 or metadata.st_uid != os.geteuid():
            raise ValueError("The HMAC key needs a private regular file.")
        key = key_file.read(33)
    if len(key) != 32:
        raise ValueError("The HMAC key file must contain 32 bytes.")
    return key


def reject_pilot_redirect(error):
    return error


def source_connection(endpoint, *, genuine=False):
    connection = connect(endpoint, proxy=None, open_timeout=4, close_timeout=1, ping_interval=15,
                         ping_timeout=10, max_size=MAX_RECORD_BYTES, max_queue=8,
                         **({"ssl": ssl.create_default_context()} if genuine else {}))
    if genuine:
        # The pinned websockets 15.0.1 client otherwise follows handshake redirects.
        connection.process_redirect = reject_pilot_redirect
    return connection


def provider_stop(event):
    signals = ("error", "rate_limit", "rate_limited", "throttle")
    return "error" in event or event.get("kind") in signals or event.get("type") in signals


async def pause(stop, seconds):
    try:
        await asyncio.wait_for(stop.wait(), seconds)
    except TimeoutError:
        pass


async def receive_live(endpoint, secret, publisher, stop, *, genuine=False, read_timeout=10, reference_us=None):
    failures = 0
    while not stop.is_set() and not publisher.failed():
        try:
            async with source_connection(endpoint, genuine=genuine) as socket:
                if genuine:
                    tls = socket.transport.get_extra_info("ssl_object")
                    if tls is None:
                        raise ValueError("Pilot stopped: TLS session unavailable.")
                    print("BLR_PILOT_TLS " + json.dumps({"protocol": tls.version()}), flush=True)
                publisher.counts["connections"] += 1
                while not stop.is_set() and not publisher.failed():
                    # Pause socket reads while admitted Kafka work fills the bounded queue.
                    if len(publisher.pending) >= PENDING_LIMIT:
                        await pause(stop, 0.05)
                        continue
                    frame = await asyncio.wait_for(socket.recv(decode=False), read_timeout)
                    if stop.is_set() or publisher.failed():
                        return
                    clock = reference_us if reference_us is not None else utc_us()

                    def decode():
                        event = parse_object(frame)
                        if genuine and provider_stop(event):
                            publisher.counts["source_provider_stop"] += 1
                            raise ValueError("Pilot stopped: provider error or throttling signal.")
                        return provider_record(event, "live", clock, secret=secret)

                    publisher.accept(decode)
                    failures = 0
        except (TimeoutError, OSError, WebSocketException) as error:
            if stop.is_set() or publisher.failed():
                return
            failures += 1
            publisher.counts["source_interruptions"] += 1
            publisher.counts["source_gap_uncertain"] += 1
            if genuine:
                if isinstance(error, ssl.SSLError):
                    raise ValueError("Pilot stopped: TLS verification or negotiation failed.") from None
                if isinstance(error, InvalidStatus) and error.response.status_code == 429:
                    raise ValueError("Pilot stopped: provider HTTP 429.") from None
                if isinstance(error, InvalidStatus) and 300 <= error.response.status_code < 400:
                    raise ValueError("Pilot stopped: endpoint redirect rejected.") from None
                raise ValueError("Pilot stopped: source connection interrupted or closed.") from None
            if isinstance(error, TimeoutError):
                publisher.counts["source_timeouts"] += 1
            if failures >= 4:
                raise ValueError("Source retry budget exhausted. Source gap remains unresolved.") from None
            publisher.counts["source_reconnect_attempts"] += 1
            delay = min(0.25 * 2 ** (failures - 1), 2) + secrets.randbelow(100) / 1000
            await pause(stop, delay)


def lock_inbox(inbox):
    inbox.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = (inbox / ".python-reader.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock.close()
        raise ValueError("This inbox already has an active Python reader.") from None
    return lock


def read_ready(path):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as error:
        if path.is_symlink():
            raise Rejected("invalid_type") from None
        raise error
    with os.fdopen(fd, "rb") as file:
        if not stat.S_ISREG(os.fstat(file.fileno()).st_mode):
            raise Rejected("invalid_type")
        return parse_object(file.read(MAX_RECORD_BYTES + 1))


def pump_inbox(inbox, publisher):
    ready, pending = inbox / "ready", inbox / "pending"
    with os.scandir(ready) as files:
        for entry in files:
            if len(publisher.pending) >= PENDING_LIMIT or publisher.failed():
                break
            if not entry.name.endswith(".json") or entry.is_dir(follow_symlinks=False):
                continue
            path = Path(entry.path)
            claimed = pending / entry.name
            collision = False
            try:
                rename_new(path, claimed)
            except FileNotFoundError:
                continue
            except FileExistsError:
                claimed = path
                collision = True
            publisher.accept(lambda: manual_record(read_ready(claimed), entry.name, utc_us()), claimed,
                             already_pending=collision)


async def run_live(args, publisher, stop, *, genuine, endpoint, secret):
    clock = asyncio.get_running_loop().time
    next_sample = clock()
    inbox = inbox_path(args.run_id)
    with lock_inbox(inbox):
        for name in ("ready", "pending"):
            (inbox / name).mkdir(mode=0o700, exist_ok=True)
        if any((inbox / "pending").iterdir()):
            raise ValueError("Unresolved manual files in pending. Reconcile before restarting this inbox.")
        source = asyncio.create_task(receive_live(endpoint, secret, publisher, stop, genuine=genuine,
                                                 read_timeout=args.read_timeout, reference_us=args.reference_us))
        try:
            while not stop.is_set() and not publisher.failed():
                if source.done():
                    await source
                    break
                publisher.pump()
                if genuine and publisher.counts["cache_evicted"]:
                    raise ValueError("Pilot stopped: recent-result cache eviction.")
                pump_inbox(inbox, publisher)
                if genuine and clock() >= next_sample:
                    publisher.expire()
                    sample = {name: publisher.counts[name] for name in
                              ("received", "acknowledged", "cache_expired", "cache_evicted")}
                    sample.update(recent=len(publisher.recent), pending=len(publisher.pending))
                    print("BLR_PILOT " + json.dumps(sample), flush=True)
                    next_sample = clock() + PILOT_SAMPLE_SECONDS
                await pause(stop, 0.05)
        finally:
            stop.set()
            source.cancel()
            try:
                await source
            except asyncio.CancelledError:
                pass
            finally:
                # Keep ownership until callbacks have resolved and finalized manual files.
                publisher.drain()


async def run_replay(lines, digest, reference_us, rate, publisher, stop):
    for line_number, frame in enumerate(lines, start=1):
        while len(publisher.pending) >= PENDING_LIMIT and not stop.is_set() and not publisher.failed():
            publisher.pump()
            await pause(stop, 0.05)
        if stop.is_set() or publisher.failed():
            break
        publisher.accept(lambda: provider_record(check_minimized(parse_object(frame)), "recorded", reference_us,
                                                  coordinate=(digest, line_number)))
        until = time.monotonic() + 1 / rate
        while time.monotonic() < until and not stop.is_set() and not publisher.failed():
            publisher.pump()
            await pause(stop, min(0.05, max(0, until - time.monotonic())))


def new_capture_path(output):
    path = capture_path(output)
    if not RUN_ID.fullmatch(path.stem):
        raise ValueError("Use a lowercase run name for the capture file.")
    if path.exists() or manifest_path(path).exists():
        raise ValueError("Capture or manifest already exists.")
    return path


async def run_capture(args, endpoint, stop):
    path = new_capture_path(args.output)
    start = utc_us()
    lines, total, invalid = [], 0, 0
    deadline = time.monotonic() + args.seconds
    async with source_connection(endpoint) as socket:
        for _ in range(args.frames):
            remaining = deadline - time.monotonic()
            if stop.is_set() or remaining <= 0:
                break
            try:
                frame = await asyncio.wait_for(socket.recv(decode=False), min(1, remaining))
            except TimeoutError:
                continue
            except WebSocketException:
                break
            try:
                line = json.dumps(minimized(parse_object(frame)), separators=(",", ":")).encode("utf-8") + b"\n"
            except Rejected:
                invalid += 1
                continue
            total += len(line)
            if total > MAX_CAPTURE_BYTES:
                raise ValueError("Capture exceeds its size limit.")
            lines.append(line)
    if not lines:
        raise ValueError("No synthetic object frames were captured.")
    data = b"".join(lines)
    save_capture(path, data, new_manifest(path.stem, endpoint, start, utc_us(), len(lines), data))
    print(f"Synthetic capture saved: {len(lines)} records, {invalid} invalid frames.")


async def run_genuine_capture(args, endpoint, stop):
    path = new_capture_path(args.output)
    parent = path.parent.stat()
    if not stat.S_ISDIR(parent.st_mode) or parent.st_mode & 0o077 or parent.st_uid != os.geteuid():
        raise ValueError("Genuine capture requires an existing owner-only output directory.")
    clock = asyncio.get_running_loop().time
    cutoff = clock() + args.seconds
    budget = asyncio.timeout_at(cutoff)
    start = utc_us()
    lines, counts = [], Counter()
    socket = None
    try:
        async with budget:
            socket = await source_connection(endpoint, genuine=True)
            tls = socket.transport.get_extra_info("ssl_object")
            if tls is None:
                raise ValueError("Capture stopped: verified TLS session unavailable.")
            print("BLR_CAPTURE_TLS " + json.dumps({"protocol": tls.version()}), flush=True)
            while len(lines) < args.records and not stop.is_set() and clock() < cutoff:
                try:
                    frame = await asyncio.wait_for(socket.recv(decode=False), 1)
                except TimeoutError:
                    continue
                if stop.is_set() or clock() >= cutoff:
                    break
                counts["received"] += 1
                try:
                    event = parse_object(frame)
                    if provider_stop(event):
                        raise ValueError("Capture stopped: provider error or throttling signal.")
                    projected = genuine_projection(event, utc_us())
                except Rejected as error:
                    counts["filtered" if str(error).startswith("filter_") else "invalid"] += 1
                else:
                    lines.append(json.dumps(projected, separators=(",", ":")).encode("utf-8") + b"\n")
    except TimeoutError:
        if not budget.expired() or socket is None:
            raise ValueError("Capture stopped before a verified source connection was established.") from None
    finally:
        if socket is not None:
            socket.transport.abort()
    if stop.is_set() or not lines:
        raise ValueError("Capture stopped without sealing an artifact.")
    data = b"".join(lines)
    if len(data) > MAX_CAPTURE_BYTES:
        raise ValueError("Capture exceeds its size limit.")
    manifest = new_manifest(path.stem, endpoint, start, utc_us(), len(lines), data, genuine=True)
    save_capture(path, data, manifest)
    print("BLR_CAPTURE " + json.dumps({"sealed": len(lines), "sha256": manifest["sha256"], **counts}), flush=True)


async def execute(args):
    stop = asyncio.Event()
    genuine = args.mode == "live"
    loop = asyncio.get_running_loop()
    started = loop.time()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    if args.mode == "capture":
        await run_capture(args, endpoint_url(args.endpoint, False), stop)
        return 0
    if args.mode == "capture-live":
        if os.environ.get("BLR_GENUINE_CAPTURE_APPROVED") != "1":
            raise ValueError("Genuine capture requires separate D08 clearance.")
        await run_genuine_capture(args, endpoint_url(args.endpoint, True), stop)
        return 0
    if args.mode == "replay":
        capture = capture_path(args.input)
        allowed = os.environ.get("BLR_GENUINE_REPLAY_APPROVED") == "1" and args.topic is None
        manifest, digest, lines = read_capture(capture, allow_genuine=allowed)
        if manifest["provenance"] == "genuine":
            topic = f"{LIVE_TOPIC}-replay"
        else:
            topic = isolated_topic(args.topic)
        print(f"Replay provenance={manifest['provenance']}; fixed reference_us={manifest['capture_end_us']}.", flush=True)
    else:
        if genuine and os.environ.get("BLR_GENUINE_SOURCE_APPROVED") != "1":
            raise ValueError("Genuine live intake requires D04/D08 clearance. Use mock for synthetic testing.")
        endpoint = endpoint_url(args.endpoint, genuine)
        secret = read_secret() if genuine else secrets.token_bytes(32)
        if genuine:
            topic = LIVE_TOPIC
        else:
            topic = isolated_topic(args.topic)
            inbox_path(args.run_id)  # Check disposable inbox before connecting to Kafka.

    client = kafka_client()
    require_topic(client, topic)
    publisher = Publisher(client, topic, capacity=PILOT_CACHE_CAPACITY if genuine else CACHE_CAPACITY)

    def stop_at_deadline():
        publisher.counts["pilot_deadline"] += 1
        stop.set()

    deadline = loop.call_at(started + PILOT_SECONDS, stop_at_deadline) if genuine else None
    try:
        if genuine and loop.time() >= started + PILOT_SECONDS:
            raise ValueError("Pilot deadline elapsed before source startup.")
        if args.mode == "replay":
            await run_replay(lines, digest, manifest["capture_end_us"], args.rate, publisher, stop)
        else:
            await run_live(args, publisher, stop, genuine=genuine, endpoint=endpoint, secret=secret)
    finally:
        if deadline is not None:
            deadline.cancel()
        if "pending_delivery" not in publisher.counts:
            publisher.drain()
        for name in ("received", "invalid", "filtered", "duplicate", "admitted", "enqueued", "acknowledged",
                     "definite_failure", "ambiguous", "pending_classification", "pending_delivery"):
            publisher.counts.setdefault(name, 0)
        print(json.dumps({"profile": args.mode, "counts": publisher.counts}, sort_keys=True), flush=True)
    return int(publisher.failed() or bool(publisher.pending) or (genuine and bool(publisher.counts["cache_evicted"])))


def bounded(low, high):
    def parse(value):
        number = float(value)
        if not low <= number <= high:
            raise argparse.ArgumentTypeError(f"expected a value between {low} and {high}")
        return number
    return parse


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    live = modes.add_parser("live")
    live.add_argument("--endpoint", default=os.environ.get("BLR_JETSTREAM_ENDPOINT", DEFAULT_ENDPOINT))
    live.add_argument("--read-timeout", type=bounded(1, 120), default=10)
    live.set_defaults(run_id=None, topic=None, reference_us=None)
    mock = modes.add_parser("mock")
    mock.add_argument("--endpoint", required=True)
    mock.add_argument("--topic", required=True)
    mock.add_argument("--run-id", required=True)
    mock.add_argument("--read-timeout", type=bounded(0.1, 120), default=2)
    mock.add_argument("--reference-us", type=int, help="fixed UTC clock for synthetic WebSocket fixtures")
    replay = modes.add_parser("replay")
    replay.add_argument("--input", required=True)
    replay.add_argument("--topic", help="required for synthetic replay")
    replay.add_argument("--rate", type=bounded(0.1, 100), default=10, help="physical lines per second")
    capture = modes.add_parser("capture", help="capture a minimized synthetic loopback session only")
    capture.add_argument("--endpoint", required=True)
    capture.add_argument("--output", required=True)
    capture.add_argument("--frames", type=int, choices=range(1, 1001), metavar="1..1000", default=100)
    capture.add_argument("--seconds", type=bounded(1, 60), default=10)
    capture_live = modes.add_parser("capture-live", help="capture a separately approved minimized I03 session")
    capture_live.add_argument("--endpoint", default=DEFAULT_ENDPOINT)
    capture_live.add_argument("--output", required=True)
    capture_live.add_argument("--records", type=int, choices=range(1, CAPTURE_MAX_RECORDS + 1),
                              metavar=f"1..{CAPTURE_MAX_RECORDS}", default=CAPTURE_MAX_RECORDS)
    capture_live.add_argument("--seconds", type=bounded(1, CAPTURE_MAX_SECONDS), default=CAPTURE_MAX_SECONDS)
    args = parser.parse_args()
    if args.mode == "mock" and args.reference_us is not None and not 0 < args.reference_us <= MAX_TIME_US:
        parser.error("invalid synthetic reference clock")
    os.umask(0o077)
    try:
        return asyncio.run(execute(args))
    except ValueError as error:
        print(str(error), file=sys.stderr)
    except (OSError, KafkaException, WebSocketException, TimeoutError):
        print("Local I/O, Kafka, or source operation failed. Check the selected profile and readiness.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
