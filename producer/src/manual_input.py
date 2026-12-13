"""Write a single private I02 submission for the current NiFi or Python reader."""

import argparse
import ctypes
import errno
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from uuid import uuid4

from records import ROOT, RUN_ID, normalize_languages, utc_us


def inbox_path(run_id):
    base = ROOT / "runtime/inbox"
    if run_id is None:
        return base
    if not RUN_ID.fullmatch(run_id) or run_id in {"tmp", "ready", "pending"}:
        raise ValueError("invalid_run_id")
    return base / run_id


def rename_new(source, destination, *, temporary_source=False):
    # Prefer Linux atomic rename. WSL's Windows mount can reject RENAME_NOREPLACE.
    rename = ctypes.CDLL(None, use_errno=True).renameat2
    current_directory = -100  # Linux AT_FDCWD
    no_replace = 1  # Linux RENAME_NOREPLACE
    if not rename(current_directory, os.fsencode(source), current_directory, os.fsencode(destination), no_replace):
        return
    error = ctypes.get_errno()
    if error not in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
        raise OSError(error, os.strerror(error))
    # Linking creates the closed file at the new name atomically and fails if it exists.
    os.link(source, destination, follow_symlinks=False)
    try:
        source.unlink()
    except OSError:
        if not temporary_source:
            raise  # Keep the uncertain claim in pending and stop before publication.


def write_submission(inbox, event):
    temp_dir, ready = inbox / "tmp", inbox / "ready"
    for directory in (temp_dir, ready):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    target = ready / f"{event['submission_id']}.json"
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=temp_dir, delete=False) as file:
        temporary = Path(file.name)
        published = False
        try:
            json.dump(event, file, separators=(",", ":"), ensure_ascii=True)
            file.flush()
            os.fsync(file.fileno())
            file.close()
            rename_new(temporary, target, temporary_source=True)
            published = True
        finally:
            if not published:
                temporary.unlink(missing_ok=True)
    return target


def build_submission(text):
    candidates = [tag for tag in re.split(r"[,\s]+", text, flags=re.ASCII) if tag]
    if not candidates:
        raise ValueError("Enter at least one language tag.")
    tags, invalid, capped = normalize_languages(candidates)
    if not tags:
        raise ValueError("No usable language tags. Nothing was submitted.")
    # Only keep the allowed normalized tags in the shared local envelope.
    return {"submission_id": str(uuid4()), "time_us": utc_us(), "langs": tags}, invalid, capped


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tags", nargs="?", help="quoted comma- or space-separated language tags")
    parser.add_argument("--run-id", help="disposable inbox; omit for the shared live inbox")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        inbox = inbox_path(args.run_id)
        text = args.tags if args.tags is not None else input("Language tags: ")
        event, invalid, capped = build_submission(text)
        write_submission(inbox, event)
    except (ValueError, EOFError) as error:
        print(str(error) or "No input.", file=sys.stderr)
        return 1
    except OSError:
        print("Could not publish the ready file. Check the local inbox.", file=sys.stderr)
        return 1
    print(f"Ready for the active reader: {' '.join(event['langs'])} (UTC epoch us {event['time_us']}).")
    if invalid or capped:
        print(f"Ignored invalid tags: {invalid}. Dropped distinct tags over the limit: {capped}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
