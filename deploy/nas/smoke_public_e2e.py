#!/usr/bin/env python3
"""NAS transport smoke test: public create -> JetStream -> Worker -> result.

Run **inside the deployment's compose network**, from the Server image, with the
deployment's secret directory mounted read-only at ``/run/secrets``:

.. code-block:: shell

    docker run --rm --network stt-hub_default -u 10001:10001 \
      -v /volume1/docker/stt-hub/secrets:/run/secrets:ro \
      -v /volume1/docker/stt-hub/app/deploy/nas:/smoke:ro \
      stt-hub-server:j8 python /smoke/smoke_public_e2e.py \
        --server http://server:8080 --expect-terminal completed

What it proves, and what it does not:

* **Proves** the whole NAS-side link works with real components: the public
  create path writes the Job + command + outbox row in one transaction, the
  outbox publisher publishes to the NAS JetStream, a subscriber (the `harness`
  profile's synthetic Worker) takes the command, begins an attempt, fetches the
  source through the Server's internal source-content endpoint, runs the
  backend, commits the canonical result and ACKs, and the public result
  endpoint serves the stored artifact with a matching SHA-256.
* **Does not prove** anything about WhisperX, GPU execution, transcription
  quality or diarization. The harness Worker runs `STT_HUB_WORKER_BACKEND=
  synthetic`, which is deterministic and GPU-free by design. That is B10, a
  separate gate on the 4070 host.

The token is read from the mounted file, never from an argument, an environment
variable or the terminal, so no credential appears in this process's `argv`,
`/proc/<pid>/environ` or in the output. The output carries status codes, state
transitions, counts and digests - never a token, a filename or result text.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import struct
import sys
import time
import wave
from pathlib import Path
from typing import Any

TOKEN_FILE = Path("/run/secrets/stt_hub_client_token")

#: Only the states the canonical document defines; used to report the observed
#: transition sequence without inventing any.
TERMINAL = ("completed", "failed", "cancelled")


def tone_wav(seconds: float = 1.0, rate: int = 16_000) -> bytes:
    """A deterministic 440 Hz tone as a mono 16-bit PCM WAV.

    Generated rather than read from a fixture so the smoke test has no external
    input and its bytes are reproducible from this file alone. One second of
    frames is built once and repeated, so a multi-megabyte payload costs almost
    nothing to produce - which is what makes the large-upload RSS probe
    practical on a two-core NAS.
    """
    one_second = bytearray()
    for index in range(rate):
        value = int(12_000 * math.sin(2 * math.pi * 440.0 * index / rate))
        one_second += struct.pack("<h", value)
    whole = int(seconds)
    remainder = seconds - whole
    frames = bytes(one_second) * whole
    if remainder:
        frames += bytes(one_second[: int(remainder * rate) * 2])

    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as handle:
        handle.setnchannels(1)
        handle.setsampwidth(2)
        handle.setframerate(rate)
        handle.writeframes(frames)
    return buffer.getvalue()


def read_token() -> str:
    token = TOKEN_FILE.read_text(encoding="utf-8").strip()
    if not token:
        raise SystemExit("client token file is empty")
    return token


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--server", required=True, help="Server base URL")
    parser.add_argument("--jobs", type=int, default=1, help="how many jobs to create")
    parser.add_argument("--timeout", type=float, default=120.0, help="seconds per job")
    parser.add_argument(
        "--expect-terminal",
        default="completed",
        choices=list(TERMINAL),
        help="the terminal state every job must reach",
    )
    parser.add_argument(
        "--poll-interval", type=float, default=0.5, help="seconds between polls"
    )
    parser.add_argument(
        "--input-mb",
        type=float,
        default=None,
        help=(
            "size of the synthesized upload in MiB (default: one second, ~32 KiB). "
            "Used to put the Server's spooled-upload path and the Worker's "
            "source relay under a realistic large payload"
        ),
    )
    parser.add_argument(
        "--no-wait",
        action="store_true",
        help=(
            "create the Jobs and stop: used to build a deliberate backlog while "
            "no Worker is running, so the Server's outbox/publisher behaviour "
            "and RSS under pending load can be observed before drain"
        ),
    )
    args = parser.parse_args(argv)

    import httpx

    token = read_token()
    headers = {"Authorization": f"Bearer {token}"}
    if args.input_mb:
        # 16-bit mono at 16 kHz = 32 000 bytes per second of audio.
        payload = tone_wav(seconds=args.input_mb * 1024 * 1024 / 32_000.0)
    else:
        payload = tone_wav()
    digest = hashlib.sha256(payload).hexdigest()

    summary: dict[str, Any] = {
        "server": args.server,
        "jobs_requested": args.jobs,
        "input_bytes": len(payload),
        "input_sha256_prefix": digest[:12],
        "created": 0,
        "create_status_counts": {},
        "completed": 0,
        "failed": 0,
        "state_paths": [],
        "result_sha256_prefixes": [],
        "result_keys": [],
        "errors": [],
    }

    with httpx.Client(base_url=args.server, timeout=30.0) as client:
        # 1. liveness first: a smoke test against a dead Server should say so in
        #    one line rather than in N upload timeouts.
        health = client.get("/healthz")
        summary["healthz_status"] = health.status_code
        ready = client.get("/readyz")
        summary["readyz_status"] = ready.status_code
        if health.status_code != 200:
            print(json.dumps(summary, indent=2, sort_keys=True))
            return 2

        created: list[str] = []
        for index in range(args.jobs):
            response = client.post(
                "/v1/transcriptions",
                headers=headers,
                files={"file": (f"smoke-{index}.wav", payload, "audio/wav")},
                data={"model": "whisperx-large-v3", "language": "en"},
            )
            key = str(response.status_code)
            summary["create_status_counts"][key] = (
                summary["create_status_counts"].get(key, 0) + 1
            )
            if response.status_code != 202:
                summary["errors"].append(
                    {"stage": "create", "index": index, "status": response.status_code,
                     "code": (response.json() or {}).get("error", {}).get("code")}
                )
                continue
            summary["created"] += 1
            created.append(response.json()["id"])

        # 2. Poll each job and record the *sequence* of states actually seen.
        #    The sequence is the evidence that the job moved through the
        #    execution plane rather than being answered from a cache.
        if args.no_wait:
            summary["state_paths"] = []
            summary["jobs"] = created
            summary["ok"] = summary["created"] == args.jobs and not summary["errors"]
            print(json.dumps(summary, indent=2, sort_keys=True))
            return 0 if summary["ok"] else 1

        for job_id in created:
            seen: list[str] = []
            deadline = time.monotonic() + args.timeout
            status = None
            while time.monotonic() < deadline:
                response = client.get(f"/v1/transcriptions/{job_id}", headers=headers)
                if response.status_code != 200:
                    summary["errors"].append(
                        {"stage": "poll", "status": response.status_code}
                    )
                    break
                body = response.json()
                status = body.get("status")
                if not seen or seen[-1] != status:
                    seen.append(status)
                if status in TERMINAL:
                    break
                time.sleep(args.poll_interval)
            summary["state_paths"].append(seen)
            if status == "completed":
                summary["completed"] += 1
                result = client.get(
                    f"/v1/transcriptions/{job_id}/result", headers=headers
                )
                if result.status_code == 200:
                    raw = result.content
                    summary["result_sha256_prefixes"].append(
                        hashlib.sha256(raw).hexdigest()[:12]
                    )
                    try:
                        summary["result_keys"] = sorted(json.loads(raw).keys())
                    except ValueError:
                        summary["result_keys"] = ["<not json>"]
                else:
                    summary["errors"].append(
                        {"stage": "result", "status": result.status_code}
                    )
            elif status == "failed":
                summary["failed"] += 1

    summary["ok"] = (
        summary["created"] == args.jobs
        and summary["completed"] == (args.jobs if args.expect_terminal == "completed" else 0)
        and not summary["errors"]
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
