"""Read and write private I03 artifacts for the staged replay profile."""

import hashlib
import io
import json
import os
from pathlib import Path

from records import COLLECTION, MAX_TIME_US, ROOT, RUN_ID, Rejected, normalize_languages, parse_object, require_time


MAX_CAPTURE_BYTES = 16 * 1024 * 1024
CAPTURE_FIELDS = {"session", "provenance", "endpoint", "capture_start_us", "capture_end_us", "record_count",
                  "records_per_second", "minimization", "sha256", "access_and_retention"}


def capture_path(path):
    base = (ROOT / "data/fallback").resolve()
    path = Path(path).resolve()
    if path.suffix != ".jsonl" or not path.is_relative_to(base):
        raise ValueError("Use a .jsonl file under the ignored data/fallback directory.")
    return path


def manifest_path(path):
    return path.with_suffix(".manifest.json")


def minimized(event):
    # Copy only scalar routing fields and the tag array. Never copy source identity or text.
    result = {name: event[name] if isinstance(event[name], str) else None
              for name in ("kind",) if name in event}
    if "time_us" in event:
        result["time_us"] = event["time_us"] if type(event["time_us"]) is int else None
    if "commit" in event:
        original = event["commit"]
        result["commit"] = None
        if isinstance(original, dict):
            commit = {name: original[name] if isinstance(original[name], str) else None
                      for name in ("collection", "operation") if name in original}
            result["commit"] = commit
            if "record" in original:
                record = original["record"]
                commit["record"] = None
                if isinstance(record, dict):
                    commit["record"] = {}
                    if "langs" in record:
                        tags = record["langs"]
                        commit["record"]["langs"] = ([tag if isinstance(tag, str) else None for tag in tags]
                                                      if isinstance(tags, list) else None)
    return result


def check_minimized(event):
    if event != minimized(event):
        raise Rejected("invalid_minimized_shape")
    return event


def genuine_projection(event, reference_us):
    if event.get("kind") != "commit":
        raise Rejected("filter_kind")
    commit = event.get("commit")
    if not isinstance(commit, dict):
        raise Rejected("invalid_type")
    if commit.get("collection") != COLLECTION or commit.get("operation") != "create":
        raise Rejected("filter_scope")
    event_time = require_time(event.get("time_us"), reference_us)
    record = commit.get("record")
    if not isinstance(record, dict):
        raise Rejected("invalid_type")
    tags, _, _ = normalize_languages(record.get("langs", []))
    if not tags:
        raise Rejected("filter_no_tags")
    return {"kind": "commit", "time_us": event_time, "commit": {"collection": COLLECTION, "operation": "create",
                                                               "record": {"langs": tags}}}


def new_manifest(session, endpoint, start_us, end_us, count, data, *, genuine=False):
    return {"session": session, "provenance": "genuine" if genuine else "synthetic",
            "endpoint": endpoint, "capture_start_us": start_us,
            "capture_end_us": end_us, "record_count": count,
            "records_per_second": round(count * 1_000_000 / max(1, end_us - start_us), 3),
            "minimization": ("I03 eligible post-create routing fields, time_us and normalized languages only"
                             if genuine else "I03 routing fields, time_us and language candidates only"),
            "sha256": hashlib.sha256(data).hexdigest(),
            "access_and_retention": ("owner-only local access; review within 24 hours under D08"
                                     if genuine else "private local synthetic run")}


def save_capture(path, data, manifest):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if manifest_path(path).exists():
        raise FileExistsError
    def private_file(name, flags):
        return os.open(name, flags, 0o600)

    # Exclusive creation prevents replacing any previous capture. The manifest is written last.
    with open(path, "xb", opener=private_file) as stream:
        stream.write(data)
    with open(manifest_path(path), "x", encoding="utf-8", opener=private_file) as stream:
        json.dump(manifest, stream, separators=(",", ":"), allow_nan=False)


def read_capture(path, *, allow_genuine=False):
    with manifest_path(path).open("rb") as stream:
        manifest = parse_object(stream.read(8193))
        if stream.tell() > 8192:
            raise ValueError("Replay manifest exceeds its size limit.")
    if manifest.keys() != CAPTURE_FIELDS:
        raise ValueError("Replay manifest fields do not match the WP04 format.")
    for key in ("session", "endpoint", "minimization", "access_and_retention", "sha256"):
        if not isinstance(manifest[key], str) or not manifest[key]:
            raise ValueError("Replay manifest has an invalid description field.")
    start, end, count = (manifest[k] for k in ("capture_start_us", "capture_end_us", "record_count"))
    rate = manifest["records_per_second"]
    if (any(type(value) is not int for value in (start, end, count)) or not 0 < start <= end <= MAX_TIME_US
            or count < 1 or type(rate) not in (int, float) or not 0 <= rate < float("inf")
            or not RUN_ID.fullmatch(manifest["session"]) or manifest["provenance"] not in ("synthetic", "genuine")):
        raise ValueError("Replay manifest has invalid provenance or capture bounds.")
    if manifest["provenance"] == "genuine" and not allow_genuine:
        raise ValueError("Genuine replay requires explicit D08 clearance and the C02 replay topic.")
    with path.open("rb") as stream:
        data = stream.read(MAX_CAPTURE_BYTES + 1)
    if len(data) > MAX_CAPTURE_BYTES or not data.endswith(b"\n"):
        raise ValueError("Replay requires bounded JSONL with a final LF.")
    digest = hashlib.sha256(data).hexdigest()
    if digest != manifest["sha256"] or data.count(b"\n") != count:
        raise ValueError("Replay digest or physical line count does not match the manifest.")
    return manifest, digest, io.BytesIO(data)
