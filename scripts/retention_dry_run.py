#!/usr/bin/env python3
"""Read-only retention inventory for a stt-hub SQLite store.

The Rust Server keeps uploaded source bytes and result artifacts on local disk
and records only their locators in SQLite.  This script answers one question
without touching anything: which files would a retention run delete right now,
and how much space would that release?

It is deliberately read-only.  It never deletes, moves or rewrites files, and it
opens SQLite with ``mode=ro`` so a typo cannot turn the inventory into a write.

Usage (on the NAS host):

    python3 scripts/retention_dry_run.py \
        --db /volume1/docker/stt-hub-rs/data-prod/jobs.db \
        --storage /volume1/docker/stt-hub-rs/data-prod/storage \
        --input-days 7 --result-days 30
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


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, help="path to jobs.db")
    parser.add_argument("--storage", required=True, help="path to storage root")
    parser.add_argument("--input-days", type=float, default=7.0)
    parser.add_argument("--result-days", type=float, default=30.0)
    parser.add_argument(
        "--now",
        help="UTC reference time in YYYY-MM-DDTHH:MM:SSZ (default: current time)",
    )
    return parser.parse_args(argv)


def iso_epoch(value: str | None) -> float | None:
    """Parse the Server's fixed-width UTC timestamps; reject anything else.

    A malformed timestamp must not be guessed at: guessing "old enough" is how a
    cleanup script deletes data it cannot reason about.
    """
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


def scan_sources(storage: str, now: float, input_days: float, jobs: dict[str, dict]):
    root = os.path.join(storage, "sources")
    rows = []
    if not os.path.isdir(root):
        return rows
    for name in os.listdir(root):
        path = os.path.join(root, name)
        if not os.path.isfile(path) or not name.endswith(".bin"):
            continue
        job_id = name[: -len(".bin")]
        try:
            stat = os.stat(path)
        except OSError:
            continue
        job = jobs.get(job_id)
        status = job.get("status") if job else "missing-job"
        epoch = terminal_epoch(job) if job else None
        age_days = (now - epoch) / 86400.0 if epoch is not None else None
        due = (
            status in TERMINAL
            and age_days is not None
            and age_days >= input_days
        )
        day = dt.datetime.fromtimestamp(stat.st_mtime, dt.timezone.utc).strftime(
            "%Y-%m-%d"
        )
        rows.append(
            {
                "job_id": job_id,
                "status": status,
                "bytes": stat.st_size,
                "day": day,
                "age_days": age_days,
                "due": due,
                "orphan": job is None,
            }
        )
    return rows


def scan_results(storage: str, now: float, result_days: float, jobs: dict[str, dict]):
    root = os.path.join(storage, "results")
    rows = []
    if not os.path.isdir(root):
        return rows
    for name in os.listdir(root):
        path = os.path.join(root, name)
        if not os.path.isdir(path):
            continue
        total = 0
        newest = 0.0
        for dirpath, _dirnames, filenames in os.walk(path):
            for filename in filenames:
                try:
                    stat = os.stat(os.path.join(dirpath, filename))
                except OSError:
                    continue
                total += stat.st_size
                newest = max(newest, stat.st_mtime)
        job = jobs.get(name)
        status = job.get("status") if job else "missing-job"
        epoch = terminal_epoch(job) if job else None
        age_days = (now - epoch) / 86400.0 if epoch is not None else None
        due = (
            status in TERMINAL
            and age_days is not None
            and age_days >= result_days
        )
        day = dt.datetime.fromtimestamp(
            epoch if epoch is not None else newest, dt.timezone.utc
        ).strftime("%Y-%m-%d")
        rows.append(
            {
                "job_id": name,
                "status": status,
                "bytes": total,
                "day": day,
                "age_days": age_days,
                "due": due,
                "orphan": job is None,
            }
        )
    return rows


def summarize(label: str, rows: list[dict], days: float) -> None:
    total_files = len(rows)
    total_bytes = sum(r["bytes"] for r in rows)
    due = [r for r in rows if r["due"]]
    orphan = [r for r in rows if r["orphan"]]
    print(f"\n## {label}")
    print(f"- files: {total_files}, total: {human_bytes(total_bytes)}")
    print(
        f"- due now (>={days:g}d, terminal): {len(due)} files, "
        f"{human_bytes(sum(r['bytes'] for r in due))}"
    )
    print(
        f"- orphan (no Job row): {len(orphan)} files, "
        f"{human_bytes(sum(r['bytes'] for r in orphan))}"
    )

    by_day = collections.defaultdict(lambda: [0, 0, 0])
    for row in rows:
        bucket = by_day[row["day"]]
        bucket[0] += 1
        bucket[1] += row["bytes"]
        bucket[2] += row["bytes"] if row["due"] else 0
    print("- by file day: files / total / due-now")
    for day in sorted(by_day):
        count, size, due_size = by_day[day]
        print(f"  {day}: {count} / {human_bytes(size)} / {human_bytes(due_size)}")

    by_status = collections.Counter(r["status"] for r in rows)
    print("- by job status: " + ", ".join(f"{k}={v}" for k, v in sorted(by_status.items())))

    largest = sorted(rows, key=lambda r: r["bytes"], reverse=True)[:10]
    print("- largest files:")
    for row in largest:
        age = "?" if row["age_days"] is None else f"{row['age_days']:.1f}d"
        print(
            f"  {row['job_id']} {row['status']} {human_bytes(row['bytes'])} "
            f"age={age} due={row['due']}"
        )


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    now = dt.datetime.now(dt.timezone.utc).timestamp()
    if args.now:
        parsed = iso_epoch(args.now)
        if parsed is None:
            print("error: --now must look like 2026-12-10T00:00:00Z", file=sys.stderr)
            return 2
        now = parsed

    jobs = load_jobs(args.db)
    statuses = collections.Counter(job.get("status") for job in jobs.values())
    print("# stt-hub retention dry-run")
    print(f"- db: {args.db}")
    print(f"- storage: {args.storage}")
    print(f"- jobs: {len(jobs)} ({', '.join(f'{k}={v}' for k, v in sorted(statuses.items()))})")
    print(f"- reference time: {dt.datetime.fromtimestamp(now, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}")
    print(f"- policy: input={args.input_days:g}d, result={args.result_days:g}d")

    sources = scan_sources(args.storage, now, args.input_days, jobs)
    results = scan_results(args.storage, now, args.result_days, jobs)
    summarize("sources (uploaded audio)", sources, args.input_days)
    summarize("results (user-facing artifacts)", results, args.result_days)
    print("\nThis report is read-only; nothing was deleted.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
