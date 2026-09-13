#!/usr/bin/env python3
"""Durable-state fingerprint of one stt-hub deployment.

Prints the facts that must be *identical* across a restart, a SIGTERM/start
cycle and a backup/restore, so "nothing was lost" is a comparison rather than an
impression:

* `jobs` rows grouped by status, and their total;
* `outbox` rows grouped by status (queued / sent / processing), which is where
  the atomic "Job + command + outbox in one transaction" promise is visible;
* `execution_commands` and `execution_attempts` counts by state, which is what
  tells an un-ACKed delivery apart from a completed one;
* the JetStream stream's message count/bytes and the durable consumer's
  `num_pending` / `num_ack_pending` / `delivered` counters, read from the NAS
  broker's own monitoring endpoint rather than from the Server's cache of it;
* the sizes of the SQLite database and its WAL sidecar, and the count of stored
  input/result files.

Run it inside the deployment's compose network from the Server image:

.. code-block:: shell

    docker run --rm --network stt-hub_default -u 10001:10001 \\
      -v /volume1/docker/stt-hub/state:/var/lib/stt-hub:ro \\
      -v /volume1/docker/stt-hub/app/deploy/nas:/smoke:ro \\
      stt-hub-server:j8 python /smoke/state_fingerprint.py

It reads only. No credential is needed: the database file is the state, and the
monitoring endpoint is loopback-only. No filename, payload, locator or token is
printed - counts, states and byte sizes only.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

DB_PATH = Path("/var/lib/stt-hub/jobs.db")
STORAGE_ROOT = Path("/var/lib/stt-hub/storage")


def _grouped(connection: sqlite3.Connection, table: str, column: str) -> dict[str, int]:
    try:
        rows = connection.execute(
            f"SELECT {column} AS value, COUNT(*) AS n FROM {table} GROUP BY {column}"
        ).fetchall()
    except sqlite3.Error:
        return {}
    return {str(value): int(count) for value, count in rows}


def _scalar(connection: sqlite3.Connection, query: str) -> int | None:
    try:
        row = connection.execute(query).fetchone()
    except sqlite3.Error:
        return None
    return int(row[0]) if row is not None else None


#: Table -> the columns whose values, in sorted order, identify the rows. The
#: digest covers ids and states only: no filename, locator, payload, token or
#: transcript text ever enters it, so it is safe to put in evidence.
_IDENTITY_COLUMNS: dict[str, tuple[str, ...]] = {
    "jobs": ("id", "status"),
    "outbox": ("id", "kind", "status"),
    "execution_commands": ("id", "state", "job_id"),
    "attempts": ("id", "command_id", "state", "worker_id"),
}


def _identity_digest(connection: sqlite3.Connection, table: str, columns: tuple[str, ...]) -> str | None:
    """A stable digest of the table's ``(id, state)`` rows.

    Counts alone cannot tell "the same 164 rows" from "164 different rows"; a
    digest over the ordered identity columns can, and it is what makes the
    restart/SIGTERM/restore comparisons statements about the same rows rather
    than about the same totals.
    """
    import hashlib

    try:
        rows = connection.execute(
            f"SELECT {', '.join(columns)} FROM {table} ORDER BY {columns[0]}"
        ).fetchall()
    except sqlite3.Error:
        return None
    digest = hashlib.sha256()
    for row in rows:
        digest.update(
            ("|".join("" if value is None else str(value) for value in row) + "\n").encode(
                "utf-8"
            )
        )
    return digest.hexdigest()[:16]


def fingerprint(monitor_url: str | None) -> dict[str, Any]:
    report: dict[str, Any] = {}
    connection = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    try:
        report["jobs_total"] = _scalar(connection, "SELECT COUNT(*) FROM jobs")
        report["jobs_by_status"] = _grouped(connection, "jobs", "status")
        report["outbox_by_status"] = _grouped(connection, "outbox", "status")
        report["commands_by_state"] = _grouped(
            connection, "execution_commands", "state"
        )
        report["attempts_by_state"] = _grouped(connection, "attempts", "state")
        for table, columns in _IDENTITY_COLUMNS.items():
            report[f"{table}_identity_digest"] = _identity_digest(
                connection, table, columns
            )
    finally:
        connection.close()

    for suffix in ("", "-wal", "-shm"):
        candidate = Path(str(DB_PATH) + suffix)
        report[f"db_bytes{suffix or '.main'}"] = (
            candidate.stat().st_size if candidate.is_file() else None
        )

    for name in ("inputs", "results", "tmp"):
        root = STORAGE_ROOT / name
        if not root.is_dir():
            report[f"storage_{name}_files"] = 0
            continue
        files = 0
        total = 0
        for path in root.rglob("*"):
            if path.is_file():
                files += 1
                total += path.stat().st_size
        report[f"storage_{name}_files"] = files
        report[f"storage_{name}_bytes"] = total

    if monitor_url:
        try:
            with urllib.request.urlopen(f"{monitor_url}/jsz?streams=1&consumers=1", timeout=5) as handle:
                document = json.loads(handle.read().decode())
        except Exception as exc:  # noqa: BLE001 - the failure is the datum
            report["jetstream"] = {"error": type(exc).__name__}
        else:
            report["jetstream"] = _jetstream_summary(document)
    return report


def _jetstream_summary(document: dict[str, Any]) -> dict[str, Any]:
    """Reduce the broker's ``/jsz?streams=1&consumers=1`` document to counters.

    The monitoring endpoint is not a stable schema: with the detail flags on,
    the top-level ``streams`` is a *count* and the array of stream documents is
    ``stream_detail``; without them it is the other way round. Both shapes are
    accepted, because a fingerprint tool that raises on a monitoring-format
    change is worse than one that reports fewer fields.
    """
    top_streams = document.get("streams")
    stream_list = document.get("stream_detail")
    if not isinstance(stream_list, list):
        stream_list = top_streams if isinstance(top_streams, list) else []
    if not stream_list:
        # nats-server 2.10 nests the detailed documents under
        # `account_details[].stream_detail[]`; the top level keeps only counts.
        for account in document.get("account_details") or []:
            if isinstance(account, dict) and isinstance(account.get("stream_detail"), list):
                stream_list = list(stream_list) + account["stream_detail"]

    summary: dict[str, Any] = {
        "stream_count": len(stream_list) if stream_list else top_streams,
        "messages": document.get("messages"),
        "bytes": document.get("bytes"),
        "consumers": document.get("consumers"),
    }
    for stream in stream_list:
        if not isinstance(stream, dict):
            continue
        state = stream.get("state") or {}
        summary.setdefault("stream_detail", []).append(
            {
                "name": stream.get("name"),
                "messages": state.get("messages", stream.get("messages")),
                "bytes": state.get("bytes", stream.get("bytes")),
                "consumer_count": state.get("consumer_count", stream.get("consumer_count")),
                "first_seq": state.get("first_seq", stream.get("first_seq")),
                "last_seq": state.get("last_seq", stream.get("last_seq")),
            }
        )
        for consumer in stream.get("consumer_detail") or []:
            if not isinstance(consumer, dict):
                continue
            delivery = consumer.get("delivered") or {}
            summary.setdefault("consumer_detail", []).append(
                {
                    "name": consumer.get("name"),
                    "durable": consumer.get("durable_name"),
                    "num_pending": consumer.get("num_pending"),
                    "num_ack_pending": consumer.get("num_ack_pending"),
                    "num_redelivered": consumer.get("num_redelivered"),
                    "delivered_consumer_seq": delivery.get("consumer_seq"),
                    "delivered_stream_seq": delivery.get("stream_seq"),
                    "ack_floor_consumer_seq": (consumer.get("ack_floor") or {}).get(
                        "consumer_seq"
                    ),
                }
            )
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--monitor", default="http://nats:8222", help="NATS monitoring base URL")
    parser.add_argument("--label", default="", help="label echoed into the output")
    parser.add_argument("--out", default=None, help="write the JSON document to this path")
    args = parser.parse_args(argv)

    report = fingerprint(args.monitor)
    if args.label:
        report["label"] = args.label
    text = json.dumps(report, indent=2, sort_keys=True)
    if args.out:
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
