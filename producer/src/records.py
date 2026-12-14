"""C01 validation and private ingress identity shared by the WP04 entry points."""

import hashlib
import hmac
import json
from pathlib import Path
import re
import time
from uuid import UUID


ROOT = Path(__file__).resolve().parents[2]
PROJECT = json.loads((ROOT / "config/project.example.json").read_text(encoding="utf-8"))
COLLECTION = "app.bsky.feed.post"
MAX_TIME_US = 4102444799999999
MAX_RECORD_BYTES = 128 * 1024
TAG = re.compile(r"[a-z]{2,3}(?:-[a-z0-9]{1,8})*", re.ASCII)
RUN_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")


class Rejected(ValueError):
    """A sanitized classification reason safe to count."""


def utc_us():
    return time.time_ns() // 1000


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Rejected("invalid_json")
        result[key] = value
    return result


def reject_constant(_value):
    raise Rejected("invalid_json")


def parse_object(raw):
    try:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="strict")
        if len(raw.encode("utf-8")) > MAX_RECORD_BYTES:
            raise Rejected("invalid_json")
        value = json.loads(raw, object_pairs_hook=unique_keys, parse_constant=reject_constant)
    except (ValueError, RecursionError):
        raise Rejected("invalid_json") from None
    if not isinstance(value, dict):
        raise Rejected("invalid_type")
    return value


def require_time(value, reference_us):
    if type(value) is not int or not 0 < value <= min(MAX_TIME_US, reference_us + 60_000_000):
        raise Rejected("invalid_time")
    return value


def normalize_languages(values):
    if not isinstance(values, list):
        raise Rejected("invalid_type")
    tags = []
    invalid = 0
    seen = set()
    for value in values:
        if isinstance(value, str) and value.isascii():
            tag = value.strip(" \t\r\n").replace("_", "-").lower()
            primary = tag.split("-", 1)[0]
            if TAG.fullmatch(tag) and primary not in {"und", "zxx"}:
                if primary not in seen:
                    seen.add(primary)
                    if len(tags) < 3:
                        tags.append(primary)
                continue
        invalid += 1
    return tags, invalid, max(0, len(seen) - 3)


def require_string(value, reason="invalid_type"):
    if not isinstance(value, str) or not value:
        raise Rejected(reason)
    try:
        value.encode("utf-8")
    except UnicodeError:
        raise Rejected(reason) from None
    return value


def live_identity(secret, did, collection, rkey, operation):
    fields = ("blr-event-id-v1", did, collection, rkey, operation)
    encoded = [field.encode("utf-8") for field in fields]
    message = b"".join(len(field).to_bytes(4, "big") + field for field in encoded)
    return hmac.new(secret, message, hashlib.sha256).hexdigest()


def replay_identity(digest, line_number):
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise Rejected("invalid_identity")
    if type(line_number) is not int or line_number < 1:
        raise Rejected("invalid_identity")
    return digest, line_number


def wire_record(event_time, tags, lane):
    return {"schema_version": PROJECT["schema_version"], "event_time_us": event_time,
            "languages": tags, "source_mode": lane}


def manual_record(event, filename, reference_us):
    if event.keys() != {"submission_id", "time_us", "langs"}:
        raise Rejected("invalid_type")
    submission = require_string(event["submission_id"], "invalid_identity")
    try:
        identity = UUID(submission)
    except ValueError:
        raise Rejected("invalid_identity") from None
    if identity.version != 4 or str(identity) != submission or filename != f"{submission}.json":
        raise Rejected("invalid_identity")
    event_time = require_time(event["time_us"], reference_us)
    tags, invalid, capped = normalize_languages(event["langs"])
    return submission, wire_record(event_time, tags, "manual"), invalid, capped


def provider_record(event, lane, reference_us, *, secret=None, coordinate=None):
    if require_string(event.get("kind")) != "commit":
        raise Rejected("filter_kind")
    commit = event.get("commit")
    if not isinstance(commit, dict):
        raise Rejected("invalid_type")
    collection = require_string(commit.get("collection"))
    if collection != COLLECTION:
        raise Rejected("filter_collection")
    operation = require_string(commit.get("operation"))
    if operation != "create":
        raise Rejected("filter_operation")

    if lane == "live":
        did = require_string(event.get("did"), "invalid_identity")
        rkey = require_string(commit.get("rkey"), "invalid_identity")
    else:
        identity = replay_identity(*coordinate)
    event_time = require_time(event.get("time_us"), reference_us)
    record = commit.get("record")
    if not isinstance(record, dict):
        raise Rejected("invalid_type")
    tags, invalid, capped = normalize_languages(record.get("langs", []))
    if lane == "live":
        identity = live_identity(secret, did, collection, rkey, operation) if tags else None
    return identity, wire_record(event_time, tags, lane), invalid, capped
