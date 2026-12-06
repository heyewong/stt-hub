#!/usr/bin/env python3
"""真实 JetStream 上的能力 lane 路由探针。

它回答一个 HTTP 套件覆盖不到的问题：`lane=cpu` 与默认 GPU 任务是否真的进入了
两个独立 consumer/subject，而不是只在数据库里多了一个字段。

前置：
    nats-server -js -p 14222 -sd /tmp/nats-lane
    STT_RUST_NATS_URL=nats://127.0.0.1:14222
    STT_RUST_STORE=sqlite

用法：
    python conformance/lane_probe.py \
        --nats-url nats://127.0.0.1:14222 \
        --base-url http://127.0.0.1:8288 \
        --client-token-file client.token
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import urllib.request
import uuid
from pathlib import Path

from nats.aio.client import Client as NATS


ROOT = Path(__file__).resolve().parent


def create_job(base: str, token: str, lane: str) -> str:
    boundary = "----lane" + uuid.uuid4().hex
    fixture = (ROOT / "fixtures" / "tone-1s.wav").read_bytes()
    parts = [
        (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n"
            "whisperx-large-v3\r\n"
        ).encode(),
        (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"lane\"\r\n\r\n"
            f"{lane}\r\n"
        ).encode(),
        (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; "
            "filename=\"lane.wav\"\r\nContent-Type: audio/wav\r\n\r\n"
        ).encode()
        + fixture
        + b"\r\n",
        f"--{boundary}--\r\n".encode(),
    ]
    req = urllib.request.Request(
        base + "/v1/transcriptions",
        data=b"".join(parts),
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Idempotency-Key": f"lane-probe-{uuid.uuid4().hex}",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())["id"]


async def connect(url: str) -> NATS:
    nc = NATS()
    await nc.connect(servers=[url])
    return nc


async def fetch_one(
    nc: NATS,
    stream: str,
    consumer: str,
    subject: str,
    expected_lane: str,
    expected_job: str,
    timeout: float,
) -> tuple[bool, str]:
    js = nc.jetstream()
    sub = await js.pull_subscribe(subject, durable=consumer, stream=stream)
    messages = await sub.fetch(1, timeout=timeout)
    message = messages[0]
    body = json.loads(message.data.decode())
    ok = body.get("lane") == expected_lane and body.get("job_id") == expected_job
    detail = (
        f"subject={message.subject} lane={body.get('lane')!r} "
        f"job={body.get('job_id')!r}"
    )
    await message.ack()
    return ok, detail


async def expect_empty(
    nc: NATS, stream: str, consumer: str, subject: str, wait: float
) -> tuple[bool, str]:
    js = nc.jetstream()
    sub = await js.pull_subscribe(subject, durable=consumer, stream=stream)
    try:
        message = (await sub.fetch(1, timeout=wait))[0]
    except TimeoutError:
        return nc.is_connected, "no cross-lane message"
    except Exception as exc:  # nats-py may surface its own timeout type
        return nc.is_connected, f"no cross-lane message ({type(exc).__name__})"
    await message.ack()
    return False, f"unexpected message on {message.subject}"


async def run(args: argparse.Namespace) -> int:
    token = Path(args.client_token_file).read_text(encoding="utf-8").strip()
    gpu_job = create_job(args.base_url, token, "gpu")
    cpu_job = create_job(args.base_url, token, "cpu")
    print(f"created gpu={gpu_job} cpu={cpu_job}")

    nc = await connect(args.nats_url)
    failures = 0
    try:
        # 派发循环 0.5s 轮询；给 broker 与 consumer 声明留出余量。
        await asyncio.sleep(2)
        ok, detail = await fetch_one(
            nc,
            args.stream,
            args.gpu_consumer,
            args.gpu_subject,
            "gpu",
            gpu_job,
            args.timeout,
        )
        print(("PASS" if ok else "FAIL") + f"  gpu lane: {detail}")
        failures += 0 if ok else 1

        ok, detail = await fetch_one(
            nc,
            args.stream,
            args.cpu_consumer,
            args.cpu_subject,
            "cpu",
            cpu_job,
            args.timeout,
        )
        print(("PASS" if ok else "FAIL") + f"  cpu lane: {detail}")
        failures += 0 if ok else 1

        ok, detail = await expect_empty(
            nc, args.stream, args.gpu_consumer, args.gpu_subject, 1.0
        )
        print(("PASS" if ok else "FAIL") + f"  gpu lane drained: {detail}")
        failures += 0 if ok else 1

        ok, detail = await expect_empty(
            nc, args.stream, args.cpu_consumer, args.cpu_subject, 1.0
        )
        print(("PASS" if ok else "FAIL") + f"  cpu lane drained: {detail}")
        failures += 0 if ok else 1
    finally:
        await nc.close()
    return 1 if failures else 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--nats-url", default="nats://127.0.0.1:14222")
    ap.add_argument("--base-url", default="http://127.0.0.1:8288")
    ap.add_argument("--client-token-file", required=True)
    ap.add_argument("--stream", default="STT_TASKS")
    ap.add_argument("--gpu-consumer", default="stt-worker")
    ap.add_argument("--gpu-subject", default="stt.tasks.command")
    ap.add_argument("--cpu-consumer", default="stt-worker-cpu")
    ap.add_argument("--cpu-subject", default="stt.tasks.cpu")
    ap.add_argument("--timeout", type=float, default=10.0)
    args = ap.parse_args()
    try:
        return asyncio.run(run(args))
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
