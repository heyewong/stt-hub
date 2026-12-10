#!/usr/bin/env python3
"""One-off purge of local source bytes for terminal Jobs.

This is the explicit backfill companion to the Server's repeated retention:
retention only deletes what is already past the configured window, while a
one-off purge is for test/soak data that is newer than that window but no longer
needed.  It never touches results, SQLite rows, Garage objects or NATS.

Default is a dry-run.  ``--apply`` is required to delete anything, and every
candidate must satisfy all of:

* a Job row exists;
* the Job status is terminal (completed / failed / cancelled);
* the terminal transition is at or before ``--before``;
* when ``--day`` is given, the file's UTC mtime day is in that set;
* the path is a regular file directly under ``<storage>/sources``.

Usage:

    python3 scripts/purge_terminal_sources.py \
        --db /volume1/docker/stt-hub-rs/data-prod/jobs.db \
        --storage /volume1/docker/stt-hub-rs/data-prod/storage \
        --before 2026-12-10T00:00:00Z

Add ``--apply`` only after reviewing the dry-run output.
"""

from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import os
import sqlite3
import sys
import urllib.parse

TERMINAL = {"completed", "failed", "cancelled"}


def iso_epoch(value: str | None) -> float | None:
    if not isinstance(value, str) or len(value) != 20 or not value.endswith("Z"):
        return None
    try:
        return dt.datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=dt.timezone.utc
        ).timestamp()
    except ValueError:
        return None


def terminal_epoch(job: dict) -> float | None:
    for field in ("completed_at", "cancelled_at", "updated_at"):
        epoch = iso_epoch(job.get(field))
        if epoch is not None:
            return epoch
    return None


def load_jobs(db_path: str) -> dict[str, dict]:
    uri = "file:" + urllib.parse.quote(os.path.abspath(db_path)) + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    try:
        rows = conn.execute("SELECT id, status, body FROM jobs").fetchall()
    finally:
        conn.close()
    jobs: dict[str, dict] = {}
    for job_id, status, body in rows:
        try:
            job = json.loads(body)
        except (TypeError, ValueError):
            job = {}
        job.setdefault("id", job_id)
        job["status"] = job.get("status") or status
        jobs[job_id] = job
    return jobs


def human_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024.0 or unit == "TiB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024.0
    return f"{n:.1f} TiB"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--storage", required=True)
    parser.add_argument("--before", required=True, help="UTC cutoff, inclusive")
    parser.add_argument(
        "--day",
        action="append",
        default=[],
        help="only files whose UTC mtime day is YYYY-MM-DD (repeatable)",
    )
    parser.add_argument("--apply", action="store_true", help="actually delete")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    cutoff = iso_epoch(args.before)
    if cutoff is None:
        print("error: --before must look like 2026-12-10T00:00:00Z", file=sys.stderr)
        return 2

    root = os.path.realpath(os.path.join(args.storage, "sources"))
    if not os.path.isdir(root):
        print(f"error: sources directory not found: {root}", file=sys.stderr)
        return 2

    jobs = load_jobs(args.db)
    selected: list[tuple[str, int, str]] = []
    skipped_active = 0
    skipped_unknown = 0
    skipped_day = 0
    skipped_nonfile = 0

    for name in os.listdir(root):
        path = os.path.join(root, name)
        if os.path.islink(path) or not os.path.isfile(path) or not name.endswith(".bin"):
            skipped_nonfile += 1
            continue
        if os.path.dirname(os.path.realpath(path)) != root:
            skipped_nonfile += 1
            continue
        job_id = name[: -len(".bin")]
        job = jobs.get(job_id)
        if job is None or job.get("status") not in TERMINAL:
            skipped_active += 1
            continue
        epoch = terminal_epoch(job)
        if epoch is None:
            skipped_unknown += 1
            continue
        if epoch > cutoff:
            skipped_active += 1
            continue
        day = dt.datetime.fromtimestamp(
            os.stat(path).st_mtime, dt.timezone.utc
        ).strftime("%Y-%m-%d")
        if args.day and day not in set(args.day):
            skipped_day += 1
            continue
        selected.append((path, os.stat(path).st_size, day))

    total = sum(size for _path, size, _day in selected)
    by_day = collections.Counter()
    bytes_by_day = collections.Counter()
    for _path, size, day in selected:
        by_day[day] += 1
        bytes_by_day[day] += size

    print("# terminal source purge")
    print(f"- db: {args.db}")
    print(f"- sources: {root}")
    print(f"- cutoff (terminal transition <=): {args.before}")
    print(f"- day filter: {', '.join(args.day) if args.day else '(none)'}")
    print(f"- jobs: {len(jobs)}")
    print(f"- selected: {len(selected)} files, {human_bytes(total)}")
    for day in sorted(by_day):
        print(f"  {day}: {by_day[day]} files, {human_bytes(bytes_by_day[day])}")
    print(
        f"- skipped: active/too-new={skipped_active}, unknown-time={skipped_unknown}, "
        f"day-filter={skipped_day}, non-file={skipped_nonfile}"
    )

    if not args.apply:
        print("\nDRY-RUN: nothing deleted. Add --apply to execute this exact set.")
        return 0

    deleted = 0
    freed = 0
    errors = 0
    for path, size, _day in selected:
        try:
            os.remove(path)
            deleted += 1
            freed += size
        except OSError as exc:
            errors += 1
            print(f"  delete failed: {os.path.basename(path)} ({exc.strerror})")
    print(f"\nAPPLIED: deleted={deleted} freed={human_bytes(freed)} errors={errors}")
    return 0 if errors == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
