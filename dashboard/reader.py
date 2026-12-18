"""Read Spark's sanitized, atomic dashboard inputs without touching the pipeline."""
import heapq
import csv
import io
import json
import os
import re
import stat
from datetime import datetime, timezone
from pathlib import Path

WINDOWS = 48
MAX_BYTES = 4 * 1024 * 1024
MAX_FILES = 4096
MAX_ROWS = 20_000
CSV_FIELDS = ("language", "start_utc", "end_utc", "count", "posts", "share_percent")
ROW_FIELDS = set(CSV_FIELDS)
SNAPSHOT_FIELDS = {"batch", "profile", "stage", "time_utc", "rows"}
PROFILE = re.compile(r"live|replay|parity-[ab]|test(?:-[a-z0-9][a-z0-9-]{0,62})?")
FINAL = re.compile(r"final-([0-9]{1,16})\.json")
LANG = re.compile(r"[a-z]{2,3}", re.ASCII)
SOURCES = {
    "live-a": "Genuine live · Mode A",
    "live-b": "Genuine live · Mode B",
    "recorded": "Genuine recorded replay",
    "synthetic": "Synthetic demonstration",
}


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Invalid timestamp")
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None or parsed.utcoffset().total_seconds() != 0:
        raise ValueError("Expected a UTC timestamp")
    return parsed


def count(value):
    if type(value) is not int or not 0 <= value <= 2**63 - 1:
        raise ValueError("Invalid count")
    return value


def read_json(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as file:
        if not stat.S_ISREG(os.fstat(file.fileno()).st_mode):
            raise ValueError("Expected a regular file")
        body = file.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError("Snapshot exceeds the dashboard size limit")
    return json.loads(body)


def snapshot(path, stage):
    value = read_json(path)
    if not isinstance(value, dict) or value.keys() != SNAPSHOT_FIELDS:
        raise ValueError("Invalid aggregate file")
    profile = value["profile"]
    if not isinstance(profile, str) or not PROFILE.fullmatch(profile) or value["stage"] != stage:
        raise ValueError("Invalid profile or stage")
    count(value["batch"])
    timestamp(value["time_utc"])
    if not isinstance(value["rows"], list):
        raise ValueError("Invalid rows")
    for row in value["rows"]:
        if not isinstance(row, dict) or row.keys() != ROW_FIELDS:
            raise ValueError("Unexpected aggregate fields")
        for key in ("start_utc", "end_utc"):
            if not isinstance(row[key], str):
                raise ValueError("Invalid window")
            datetime.strptime(row[key], "%Y-%m-%d %H:%M:%S")
        if row["start_utc"] >= row["end_utc"]:
            raise ValueError("Invalid window bounds")
        language = row["language"]
        if not isinstance(language, str) or not LANG.fullmatch(language) or language in {"und", "zxx"}:
            raise ValueError("Invalid language tag")
        posts, tagged = count(row["posts"]), count(row["count"])
        share = row["share_percent"]
        if not 0 < tagged <= posts or type(share) not in (int, float) or not 0 <= share <= 100:
            raise ValueError("Invalid language metric")
        if abs(share - (100 * tagged / posts)) > 0.005000001:
            raise ValueError("Inconsistent per-post percentage")
    return value


def aggregates(directory, mode):
    stage = "final" if mode == "append" else "preliminary"
    if stage == "preliminary":
        paths = [directory / "preliminary.json"]
    else:
        def entries():
            with os.scandir(directory) as listing:
                for index, entry in enumerate(listing):
                    if index >= MAX_FILES:
                        raise ValueError("Too many files in the aggregate directory")
                    match = FINAL.fullmatch(entry.name)
                    if match:
                        yield int(match[1]), Path(entry.path)
        paths = [path for _, path in heapq.nlargest(WINDOWS, entries())]
        if not paths:
            raise FileNotFoundError()
    latest = None
    windows = {}
    for path in paths:
        item = snapshot(path, stage)
        if latest is None:
            latest = item
        if item["profile"] != latest["profile"]:
            raise ValueError("Mixed Spark profiles")
        for row in item["rows"]:
            window = (row["start_utc"], row["end_utc"])
            if window not in windows and len(windows) == WINDOWS:
                earliest = min(windows)
                if window < earliest:
                    continue
                del windows[earliest]
            bucket = windows.setdefault(window, {})
            if row["language"] in bucket or (bucket and next(iter(bucket.values()))["posts"] != row["posts"]):
                raise ValueError("Duplicate or inconsistent aggregate row")
            bucket[row["language"]] = row
    ordered = sorted(windows)
    if any(left[1] > right[0] for left, right in zip(ordered, ordered[1:])):
        raise ValueError("Overlapping windows")
    if sum(len(bucket) for bucket in windows.values()) > MAX_ROWS:
        raise ValueError("Too many retained aggregate rows")
    return {**latest, "rows": [row for window in ordered for row in windows[window].values()]}


def progress(directory):
    item = read_json(directory / "progress.json")
    if not isinstance(item, dict):
        raise ValueError("Invalid progress")
    read_at = timestamp(item["time_utc"])
    batch = count(item["batch"])
    # C02 currently has one partition. Never display topic names from input.
    def partition(value):
        if not isinstance(value, dict) or len(value) != 1:
            raise ValueError("Expected one topic")
        partitions = next(iter(value.values()))
        if not isinstance(partitions, dict) or set(partitions) != {"0"}:
            raise ValueError("Expected partition zero")
        return count(partitions["0"])
    end = partition(item["end"])
    head = None
    try:
        sidecar = read_json(directory / "dashboard-progress.json")
        if (sidecar["batch"], sidecar["time_utc"], sidecar["end"]) == (batch, item["time_utc"], item["end"]):
            latest = sidecar["latest"]
            if isinstance(latest, dict) and latest.keys() == item["end"].keys():
                candidate = partition(latest)
                if candidate >= end:
                    head = candidate
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        pass  # Optional reader telemetry must not suppress verified Spark progress.
    if head is not None and head < end:
        raise ValueError("Inconsistent offsets")
    return {"time": read_at, "batch": batch, "end": end, "head": head, "lag": head - end if head is not None else None}


def provenance(profile, source):
    live = profile == "live"
    replay = profile == "replay"
    if source == "auto":
        return ("Live profile · adapter and provenance unconfirmed" if live else
                "Recorded replay · provenance unconfirmed" if replay else SOURCES["synthetic"])
    if (source.startswith("live-") and live) or (source == "recorded" and replay):
        return SOURCES[source]
    if source == "synthetic":
        return "Synthetic recorded replay" if replay else SOURCES[source]
    raise ValueError("Configured provenance does not match the Spark profile")


def age(value, now=None):
    seconds = ((now or datetime.now(timezone.utc)) - value).total_seconds()
    if seconds < -5:
        return "Clock mismatch"
    return "Stale" if seconds > 30 else "Fresh"


def export_csv(rows):
    """Export only the public columns of rows accepted by the snapshot reader."""
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=CSV_FIELDS, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()
