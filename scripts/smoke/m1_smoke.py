#!/usr/bin/env python3
"""Dependency-light M1 smoke driver for a running stt-hub process.

This script submits one upload and drives it with a deterministic fake worker.
It is intentionally standard-library-only so it can be run from a NAS shell or
CI host without installing the Python test extras.  It does not print tokens,
request bodies, audio bytes, or result text.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any


def _request(
    base: str,
    method: str,
    path: str,
    *,
    token: str,
    body: bytes | None = None,
    content_type: str | None = None,
    extra_headers: dict[str, str] | None = None,
) -> tuple[int, bytes]:
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    if content_type:
        headers["Content-Type"] = content_type
    headers.update(extra_headers or {})
    request = urllib.request.Request(base.rstrip("/") + path, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        try:
            detail = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            detail = {"body": payload[:200].decode("utf-8", "replace")}
        raise RuntimeError(f"{method} {path} -> HTTP {exc.code}: {detail}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RuntimeError(f"{method} {path} transport failure: {exc}") from exc


def _json_request(
    base: str,
    method: str,
    path: str,
    *,
    token: str,
    payload: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    body = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    status, raw = _request(
        base,
        method,
        path,
        token=token,
        body=body,
        content_type="application/json" if body is not None else None,
        extra_headers=extra_headers,
    )
    return status, json.loads(raw.decode("utf-8")) if raw else {}


def _multipart(path: Path, *, model: str, language: str, key: str) -> tuple[bytes, str]:
    boundary = f"----stt-hub-smoke-{uuid.uuid4().hex}"
    chunks: list[bytes] = []

    def field(name: str, value: str) -> None:
        chunks.extend(
            [
                f"--{boundary}\r\n".encode(),
                f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode(),
                value.encode("utf-8"),
                b"\r\n",
            ]
        )

    field("model", model)
    field("language", language)
    field("metadata", '{"source":"m1-smoke","backend":"fake"}')
    chunks.extend(
        [
            f"--{boundary}\r\n".encode(),
            f'Content-Disposition: form-data; name="file"; filename="{path.name}"\r\n'.encode(),
            b"Content-Type: application/octet-stream\r\n\r\n",
            path.read_bytes(),
            b"\r\n",
            f"--{boundary}--\r\n".encode(),
        ]
    )
    # The key is deliberately a header, but accepting it here keeps the call
    # site obvious to the smoke runner.
    _ = key
    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


def run(args: argparse.Namespace) -> None:
    status, health = _request(args.base_url, "GET", "/healthz", token="health-check")
    if status != 200:
        raise RuntimeError(f"health check returned {status}")
    print(f"health: ok ({json.loads(health.decode('utf-8')).get('service', 'unknown')})")

    audio = Path(args.audio) if args.audio else None
    if audio is None:
        audio = Path(args.temp_audio)
        audio.write_bytes(b"stt-hub m1 smoke fixture")
    if not audio.is_file():
        raise RuntimeError(f"audio fixture does not exist: {audio}")

    idem = args.idempotency_key
    body, content_type = _multipart(audio, model=args.model, language=args.language, key=idem)
    status, job = _json_request(
        args.base_url,
        "POST",
        "/v1/transcriptions",
        token=args.client_token,
        extra_headers={"Content-Type": content_type, "Idempotency-Key": idem},
        payload=None,
    ) if False else _upload(args.base_url, args.client_token, body, content_type, idem)
    if status != 202:
        raise RuntimeError(f"upload returned {status}")
    job_id = str(job["id"])
    print(f"submit: {job_id} status={job.get('status')}")

    replay_body, replay_type = _multipart(audio, model=args.model, language=args.language, key=idem)
    replay_status, replay = _upload(args.base_url, args.client_token, replay_body, replay_type, idem)
    if replay_status != 202 or replay.get("id") != job_id:
        raise RuntimeError("idempotency replay did not return the original job")
    print("idempotency: ok")

    _json_request(
        args.base_url,
        "POST",
        f"/internal/v1/workers/register",
        token=args.worker_token,
        payload={
            "worker_id": args.worker_id,
            "protocol_version": "1",
            "capabilities": {"backend": "fake", "models": [args.model], "features": []},
        },
    )
    _, claimed = _json_request(
        args.base_url,
        "POST",
        f"/internal/v1/workers/{args.worker_id}/jobs/claim",
        token=args.worker_token,
        payload={"wait_seconds": 0},
    )
    if claimed.get("id") != job_id:
        raise RuntimeError(f"worker claimed unexpected job: {claimed.get('id')}")
    lease = str(claimed["lease_token"])
    print(f"claim: status={claimed.get('status')} attempt={claimed.get('attempt')}")

    _json_request(
        args.base_url,
        "GET",
        f"/internal/v1/jobs/{job_id}/input?worker_id={args.worker_id}",
        token=args.worker_token,
        extra_headers={"X-Lease-Token": lease},
    )
    _worker_mutate(args, job_id, "start", lease, {})
    _worker_mutate(args, job_id, "progress", lease, {"progress": 0.5})
    _worker_mutate(
        args,
        job_id,
        "complete",
        lease,
        {
            "result": {
                "text": "m1 smoke transcript",
                "language": args.language,
                "segments": [{"start": 0.0, "end": 1.0, "text": "m1 smoke transcript"}],
                "alignment_precision": "segment",
                "backend": "fake",
                "model": args.model,
            }
        },
    )

    _, result = _json_request(
        args.base_url, "GET", f"/v1/transcriptions/{job_id}/result", token=args.client_token
    )
    if result.get("text") != "m1 smoke transcript":
        raise RuntimeError("result text did not round-trip")
    for artifact in ("json", "txt", "srt"):
        _request(args.base_url, "GET", f"/v1/transcriptions/{job_id}/artifact/{artifact}", token=args.client_token)
    print(f"complete: status=completed artifacts=json,txt,srt")


def _upload(base: str, token: str, body: bytes, content_type: str, key: str) -> tuple[int, dict[str, Any]]:
    status, raw = _request(
        base,
        "POST",
        "/v1/transcriptions",
        token=token,
        body=body,
        content_type=content_type,
        extra_headers={"Idempotency-Key": key},
    )
    return status, json.loads(raw.decode("utf-8"))


def _worker_mutate(args: argparse.Namespace, job_id: str, operation: str, lease: str, payload: dict[str, Any]) -> None:
    status, _ = _json_request(
        args.base_url,
        "POST",
        f"/internal/v1/jobs/{job_id}/{operation}?worker_id={args.worker_id}",
        token=args.worker_token,
        payload=payload,
        extra_headers={"X-Lease-Token": lease},
    )
    if status != 200:
        raise RuntimeError(f"worker {operation} returned {status}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--client-token", required=True)
    parser.add_argument("--worker-token", required=True)
    parser.add_argument("--worker-id", default="m1-smoke-worker")
    parser.add_argument("--audio", help="optional small fixture path")
    parser.add_argument("--temp-audio", default="/tmp/stt-hub-m1-smoke.wav")
    parser.add_argument("--model", default="fake")
    parser.add_argument("--language", default="zh")
    parser.add_argument("--idempotency-key", default="smoke:m1:sample-001")
    args = parser.parse_args()
    try:
        run(args)
    except (OSError, RuntimeError, KeyError, ValueError) as exc:
        print(f"smoke failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
