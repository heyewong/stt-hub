#!/usr/bin/env python3
"""Run the WI-016 idle-exit soak against a live stt-hub Worker.

Each cycle waits for the Worker to be asleep, submits one real transcription,
follows it to a terminal state, then waits for the next idle exit. The JSONL
record contains only safe observations: IDs, states, counts, hashes, timings
and GPU memory. It never records audio, transcript text or credentials.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import mimetypes
import os
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

#: The gate polls every few seconds; a Worker heartbeat should appear well
#: inside this window. Model loading is intentionally excluded from this
#: number because a contended GPU can legitimately take many minutes.
WAKE_FAILURE_SECONDS = 60.0


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _multipart(path: Path, fields: dict[str, str]) -> tuple[bytes, str]:
    boundary = "----stt-soak-" + uuid.uuid4().hex
    chunks: list[bytes] = []
    for name, value in fields.items():
        chunks.append(
            (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
                f"{value}\r\n"
            ).encode("utf-8")
        )
    content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    chunks.append(
        (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{path.name}"\r\n'
            f"Content-Type: {content_type}\r\n\r\n"
        ).encode("utf-8")
    )
    chunks.append(path.read_bytes())
    chunks.append(f"\r\n--{boundary}--\r\n".encode("utf-8"))
    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _call(
    url: str,
    token: str,
    *,
    method: str = "GET",
    body: bytes | None = None,
    content_type: str | None = None,
    idempotency_key: str | None = None,
) -> tuple[int, dict[str, Any]]:
    request = urllib.request.Request(url, method=method, data=body)
    request.add_header("Authorization", f"Bearer {token}")
    if content_type:
        request.add_header("Content-Type", content_type)
    if idempotency_key:
        request.add_header("Idempotency-Key", idempotency_key)
    try:
        with _OPENER.open(request, timeout=60) as response:
            raw = response.read()
            try:
                document = json.loads(raw.decode("utf-8") or "{}")
            except (UnicodeDecodeError, ValueError):
                document = {}
            return int(response.status), document if isinstance(document, dict) else {}
    except urllib.error.HTTPError as exc:
        return int(exc.code), {}
    except OSError as exc:
        return 0, {"error_class": type(exc).__name__}


def _gpu_used_mib() -> int | None:
    try:
        raw = subprocess.check_output(
            [
                "nvidia-smi",
                "--query-gpu=memory.used",
                "--format=csv,noheader,nounits",
            ],
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    values = [line.strip() for line in raw.splitlines() if line.strip()]
    return int(values[0]) if values else None


def _worker_process_count() -> int | None:
    # The launcher starts `stt_hub.worker.boot`, not `stt_hub.worker.run`.
    # Matching only `run` made every idle-exit cycle report 0 processes even
    # while a Worker was visibly loading, which hid the real wake timing.
    # On <dev-pc> the venv `python.exe` is a trampoline that spawns the base
    # interpreter with the same arguments, so one logical Worker appears as a
    # parent/child pair. Counting raw processes reports 2 and can trip the
    # "at most one Worker" gate. Count roots instead: matched processes whose
    # parent is not itself a matched process.
    #
    # ``-Filter "Name='python.exe'"`` silently matched nothing on the <dev-pc>
    # host, so filter in PowerShell instead.
    command = (
        "Get-CimInstance Win32_Process | "
        "Where-Object { $_.Name -like 'python*.exe' -and "
        "$_.CommandLine -match 'stt_hub\\.worker\\.(boot|run)' } | "
        'ForEach-Object { "$($_.ProcessId) $($_.ParentProcessId)" }'
    )
    try:
        raw = subprocess.check_output(
            ["powershell", "-NoProfile", "-Command", command],
            text=True,
            timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    pairs: list[tuple[int, int]] = []
    for line in raw.splitlines():
        fields = line.split()
        if len(fields) == 2 and fields[0].isdigit() and fields[1].isdigit():
            pairs.append((int(fields[0]), int(fields[1])))
    matched = {pid for pid, _ in pairs}
    return sum(1 for _, parent in pairs if parent not in matched)


def _heartbeat_age_seconds(path: Path) -> int | None:
    document = _heartbeat_snapshot(path)
    if document is None:
        return None
    return int(document["age_s"])


def _heartbeat_snapshot(path: Path) -> dict[str, Any] | None:
    document = _read_json(path)
    if document is None:
        return None
    try:
        at = int(document["at"])
    except (KeyError, TypeError, ValueError):
        return None
    return {
        "pid": document.get("pid"),
        "phase": document.get("phase"),
        "at": at,
        "age_s": max(0, int(time.time()) - at),
    }


def _state_snapshot(state_dir: Path, worker_id: str, heartbeat: Path) -> dict[str, Any]:
    gate = _read_json(state_dir / f"{worker_id}.gate.json")
    return {
        "worker_state": (state_dir / f"{worker_id}.json").exists(),
        "asleep_marker": (state_dir / f"{worker_id}.asleep").exists(),
        "paused_marker": (state_dir / f"{worker_id}.paused").exists(),
        "gate": gate,
        "heartbeat_age_s": _heartbeat_age_seconds(heartbeat),
        "heartbeat": _heartbeat_snapshot(heartbeat),
        "worker_processes": _worker_process_count(),
        "gpu_used_mib": _gpu_used_mib(),
    }


async def _broker_state(env_file: Path) -> dict[str, Any]:
    from stt_hub.secrets import read_env_file
    from stt_hub.server.jetstream import JetStreamConfig, NatsTaskTransport

    env = read_env_file(env_file)
    transport = NatsTaskTransport(
        JetStreamConfig(
            url=env["STT_HUB_NATS_URL"],
            stream=env.get("STT_HUB_NATS_STREAM", "STT_TASKS"),
            consumer=env.get("STT_HUB_NATS_CONSUMER", "stt-worker"),
            subject=env.get("STT_HUB_NATS_SUBJECT", "stt.tasks.command"),
        )
    )
    try:
        await transport.connect()
        return await transport.consumer_state()
    finally:
        await transport.close()


def _broker_snapshot(env_file: Path) -> dict[str, Any] | None:
    try:
        return asyncio.run(_broker_state(env_file))
    except Exception as exc:  # noqa: BLE001 - soak keeps going on observation failure
        return {"error_class": type(exc).__name__}


def _wait_for_asleep(
    state_dir: Path,
    worker_id: str,
    heartbeat: Path,
    timeout_seconds: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    while True:
        snapshot = _state_snapshot(state_dir, worker_id, heartbeat)
        gate = snapshot.get("gate") or {}
        if not snapshot["worker_state"] and (
            snapshot["asleep_marker"] or gate.get("state") in ("waiting", "paused")
        ):
            return snapshot
        if time.monotonic() >= deadline:
            return snapshot
        time.sleep(2)


def _run_cycle(
    args: argparse.Namespace,
    *,
    run_id: str,
    cycle: int,
    token: str,
) -> dict[str, Any]:
    state_dir = Path(args.state_dir)
    heartbeat = state_dir / "worker-heartbeat.json"
    record: dict[str, Any] = {
        "ts": _iso_now(),
        "run_id": run_id,
        "cycle": cycle,
        "pre": _wait_for_asleep(
            state_dir,
            args.worker_id,
            heartbeat,
            args.pre_wait_seconds,
        ),
        "pre_broker": _broker_snapshot(Path(args.env_file)),
    }

    fields = {"model": args.model, "language": args.language}
    if args.diarize:
        fields["diarize"] = "true"
    body, content_type = _multipart(Path(args.audio), fields)
    pre_heartbeat = (record["pre"].get("heartbeat") or {})
    pre_heartbeat_at = int(pre_heartbeat.get("at") or 0)
    create_status, job = _call(
        args.server.rstrip("/") + "/v1/transcriptions",
        token,
        method="POST",
        body=body,
        content_type=content_type,
        idempotency_key=f"soak-{run_id}-{cycle:04d}",
    )
    record["create_status"] = create_status
    job_id = job.get("id") or job.get("job_id")
    record["job_id"] = job_id
    if create_status not in (200, 201, 202) or not isinstance(job_id, str):
        record["ok"] = False
        record["error"] = "create_failed"
        record["post"] = _state_snapshot(state_dir, args.worker_id, heartbeat)
        record["post_broker"] = _broker_snapshot(Path(args.env_file))
        return record

    started = time.monotonic()
    transitions: list[dict[str, Any]] = []
    last_state: str | None = None
    terminal_state: str | None = None
    wake_s: float | None = None
    ready_s: float | None = None
    while time.monotonic() - started < args.timeout_seconds:
        status, current = _call(
            args.server.rstrip("/") + f"/v1/transcriptions/{job_id}",
            token,
        )
        heartbeat_now = _heartbeat_snapshot(heartbeat)
        if heartbeat_now is not None and int(heartbeat_now["at"]) > pre_heartbeat_at:
            elapsed = round(time.monotonic() - started, 1)
            if wake_s is None:
                # The first heartbeat written after the task was created means
                # the gate did its job. Model load is measured separately via
                # `ready_s`, so a slow GPU cannot masquerade as a missed wake.
                wake_s = elapsed
            if ready_s is None and heartbeat_now.get("phase") in ("idle", "working"):
                ready_s = elapsed
        state = current.get("status") or current.get("state")
        if isinstance(state, str) and state != last_state:
            transitions.append(
                {"t_s": round(time.monotonic() - started, 1), "state": state}
            )
            last_state = state
        if state in ("completed", "failed", "cancelled"):
            terminal_state = state
            record["dispatch_attempts"] = current.get("dispatch_attempts")
            break
        time.sleep(2)

    processing = next(
        (item for item in transitions if item.get("state") == "processing"), None
    )
    if ready_s is None and processing is not None:
        ready_s = float(processing["t_s"])
    record["elapsed_s"] = round(time.monotonic() - started, 1)
    record["transitions"] = transitions
    record["terminal_state"] = terminal_state
    record["wake_s"] = wake_s
    record["ready_s"] = ready_s
    record["load_s"] = (
        round(ready_s - wake_s, 1)
        if wake_s is not None and ready_s is not None and ready_s >= wake_s
        else None
    )
    if terminal_state != "completed":
        record["ok"] = False
        record["error"] = "timeout" if terminal_state is None else terminal_state
    else:
        result_status, result = _call(
            args.server.rstrip("/") + f"/v1/transcriptions/{job_id}/result",
            token,
        )
        text = result.get("text") or ""
        segments = result.get("segments") or []
        record["result_status"] = result_status
        record["text_len"] = len(text)
        record["segments"] = len(segments)
        record["result_sha256"] = hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]
        record["ok"] = result_status == 200

    record["post"] = _wait_for_asleep(
        state_dir,
        args.worker_id,
        heartbeat,
        args.post_wait_seconds,
    )
    record["post_broker"] = _broker_snapshot(Path(args.env_file))
    return record


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * fraction))))
    return ordered[index]


def _summarize(records: list[dict[str, Any]], started_at: float) -> dict[str, Any]:
    completed = [record for record in records if record.get("terminal_state") == "completed"]
    failed = [record for record in records if record.get("terminal_state") == "failed"]
    timeouts = [record for record in records if record.get("error") == "timeout"]
    latencies = [float(record["elapsed_s"]) for record in completed]
    wake_values = [
        float(record["wake_s"])
        for record in completed
        if isinstance(record.get("wake_s"), (int, float))
    ]
    load_values = [
        float(record["load_s"])
        for record in completed
        if isinstance(record.get("load_s"), (int, float))
    ]
    gpu_values = [
        int(record[key]["gpu_used_mib"])
        for record in records
        for key in ("pre", "post")
        if isinstance(record.get(key), dict)
        and isinstance(record[key].get("gpu_used_mib"), int)
    ]
    worker_counts = [
        int(record[key]["worker_processes"])
        for record in records
        for key in ("pre", "post")
        if isinstance(record.get(key), dict)
        and isinstance(record[key].get("worker_processes"), int)
    ]
    broker_redelivered = [
        int(record[key]["num_redelivered"])
        for record in records
        for key in ("pre_broker", "post_broker")
        if isinstance(record.get(key), dict)
        and isinstance(record[key].get("num_redelivered"), int)
    ]
    return {
        "run_id": records[0]["run_id"] if records else None,
        "started_at": datetime.fromtimestamp(started_at, timezone.utc).isoformat(
            timespec="seconds"
        ),
        "finished_at": _iso_now(),
        "cycles": len(records),
        "completed": len(completed),
        "failed": len(failed),
        "timeouts": len(timeouts),
        "create_failed": sum(1 for record in records if record.get("error") == "create_failed"),
        "pre_asleep_cycles": sum(
            1
            for record in records
            if isinstance(record.get("pre"), dict)
            and not record["pre"].get("worker_state")
            and record["pre"].get("asleep_marker")
        ),
        "post_asleep_cycles": sum(
            1
            for record in records
            if isinstance(record.get("post"), dict)
            and not record["post"].get("worker_state")
            and record["post"].get("asleep_marker")
        ),
        "latency_s_p50": statistics.median(latencies) if latencies else None,
        "latency_s_p95": _percentile(latencies, 0.95),
        "latency_s_max": max(latencies) if latencies else None,
        "wake_s_p50": statistics.median(wake_values) if wake_values else None,
        "wake_s_p95": _percentile(wake_values, 0.95),
        "wake_s_max": max(wake_values) if wake_values else None,
        "load_s_p50": statistics.median(load_values) if load_values else None,
        "load_s_p95": _percentile(load_values, 0.95),
        "load_s_max": max(load_values) if load_values else None,
        "wake_failures": sum(
            1
            for record in completed
            if not isinstance(record.get("wake_s"), (int, float))
            or float(record["wake_s"]) > WAKE_FAILURE_SECONDS
        ),
        "slow_cycles": sum(
            1 for record in completed if float(record["elapsed_s"]) > 300.0
        ),
        "gpu_used_mib_min": min(gpu_values) if gpu_values else None,
        "gpu_used_mib_max": max(gpu_values) if gpu_values else None,
        "worker_processes_max": max(worker_counts) if worker_counts else None,
        "broker_num_redelivered_max": max(broker_redelivered)
        if broker_redelivered
        else None,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--audio", required=True)
    parser.add_argument("--env-file", required=True)
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--worker-id", default="w1")
    parser.add_argument("--model", default="whisperx-large-v3")
    parser.add_argument("--language", default="zh")
    parser.add_argument("--diarize", action="store_true")
    parser.add_argument("--duration-hours", type=float, default=24.0)
    parser.add_argument("--interval-seconds", type=float, default=600.0)
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=1800.0,
        help="hard stall cap per job; model load under GPU contention is not a stall",
    )
    parser.add_argument("--pre-wait-seconds", type=float, default=300.0)
    parser.add_argument("--post-wait-seconds", type=float, default=300.0)
    parser.add_argument("--min-cycles", type=int, default=20)
    parser.add_argument("--max-cycles", type=int)
    parser.add_argument("--out", required=True)
    parser.add_argument("--log")
    args = parser.parse_args(argv)

    token = Path(args.token_file).read_text(encoding="utf-8").strip()
    if not token:
        raise SystemExit("token file is empty")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    log_path = Path(args.log) if args.log else out_path.with_suffix(".log")
    log_path.parent.mkdir(parents=True, exist_ok=True)

    started_at = time.time()
    deadline = started_at + max(0.0, args.duration_hours) * 3600
    records: list[dict[str, Any]] = []
    cycle = 0
    with out_path.open("a", encoding="utf-8", buffering=1) as out, log_path.open(
        "a", encoding="utf-8", buffering=1
    ) as log:
        def emit(document: dict[str, Any]) -> None:
            line = json.dumps(document, sort_keys=True)
            out.write(line + "\n")
            # JSONL is the machine-readable evidence; without an explicit
            # flush it lags a whole block behind the log and a hard power loss
            # would strand the newest cycles.
            out.flush()
            log.write(line + "\n")
            log.flush()

        while time.time() < deadline:
            cycle += 1
            try:
                record = _run_cycle(args, run_id=run_id, cycle=cycle, token=token)
            except Exception as exc:  # noqa: BLE001 - one bad cycle must not kill soak
                record = {
                    "ts": _iso_now(),
                    "run_id": run_id,
                    "cycle": cycle,
                    "ok": False,
                    "error": "exception",
                    "error_class": type(exc).__name__,
                }
            records.append(record)
            emit(record)
            if args.max_cycles is not None and cycle >= args.max_cycles:
                break
            next_at = started_at + cycle * args.interval_seconds
            time.sleep(max(0.0, next_at - time.time()))

        summary = _summarize(records, started_at)
        summary["ok"] = (
            summary["completed"] >= args.min_cycles
            and summary["failed"] == 0
            and summary["timeouts"] == 0
            and summary["create_failed"] == 0
            and summary["wake_failures"] == 0
            and summary["worker_processes_max"] in (None, 0, 1)
        )
        summary_path = out_path.with_suffix(".summary.json")
        summary_path.write_text(
            json.dumps(summary, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        log.write(json.dumps(summary, sort_keys=True) + "\n")
        print(json.dumps(summary, sort_keys=True))
        return 0 if summary["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
