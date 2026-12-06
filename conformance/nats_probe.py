#!/usr/bin/env python3
"""JetStream 派发的真 broker 探针。

用途：证明 Rust 服务端**真的**把命令发到了 broker 上，而不是在本地假装成功。
它用 nats-py（和 worker 同一个客户端库）去 pull 消费者那里取消息，打印
`Nats-Msg-Id` 与消息体，然后可选地做一次「同 id 重发」验证 broker 去重。

前置：
    nats-server -js -p 14222 -sd /tmp/nats-test      # 本地隔离 broker
    STT_RUST_NATS_URL=nats://127.0.0.1:14222         # 服务端指向它

用法：
    python conformance/nats_probe.py --url nats://127.0.0.1:14222 \
        --base-url http://127.0.0.1:8288 --client-token-file client.token \
        --db <jobs.sqlite> [--dedup]

`--dedup` 会把 outbox 里已完成的行放回 pending，让服务端用同一个 `command_id` 重发，
再对比 stream 消息数：数字不变说明去重生效。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import sys
import urllib.request
import uuid

from nats.aio.client import Client as NATS


def create_job(base: str, token: str, filename: str = "probe.wav") -> str:
    boundary = "----probe" + uuid.uuid4().hex
    parts = [f"--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nwhisperx-large-v3\r\n".encode()]
    parts.append(
        (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n"
            "Content-Type: audio/wav\r\n\r\n"
        ).encode()
        + b"RIFF....WAVEfmt "
        + b"\x00" * 64
        + b"\r\n"
    )
    parts.append(f"--{boundary}--\r\n".encode())
    req = urllib.request.Request(
        base + "/v1/audio/transcriptions",
        data=b"".join(parts),
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())["id"]


async def stream_messages(url: str, stream: str) -> int:
    nc = NATS()
    await nc.connect(servers=[url])
    try:
        js = nc.jetstream()
        info = await js.stream_info(stream)
        return info.state.messages
    finally:
        await nc.close()


async def fetch_one(url: str, stream: str, consumer: str, subject: str) -> None:
    nc = NATS()
    await nc.connect(servers=[url])
    try:
        js = nc.jetstream()
        sub = await js.pull_subscribe(subject, durable=consumer, stream=stream)
        messages = await sub.fetch(1, timeout=20)
        message = messages[0]
        headers = message.headers or {}
        print("subject:", message.subject)
        print("Nats-Msg-Id:", headers.get("Nats-Msg-Id"))
        body = json.loads(message.data.decode())
        print("body:", json.dumps(body, ensure_ascii=False, sort_keys=True))
        expected = {"schema", "protocol_version", "command_id", "job_id", "source_type", "required_capabilities"}
        missing = expected - set(body)
        print("必填字段齐全:", "是" if not missing else f"缺 {sorted(missing)}")
        await message.ack()
    finally:
        await nc.close()


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="nats://127.0.0.1:14222")
    ap.add_argument("--base-url", default="http://127.0.0.1:8288")
    ap.add_argument("--client-token-file", required=True)
    ap.add_argument("--stream", default="STT_TASKS")
    ap.add_argument("--consumer", default="stt-worker")
    ap.add_argument("--subject", default="stt.tasks.command")
    ap.add_argument("--db", default="", help="服务端的 sqlite 路径，--dedup 时需要")
    ap.add_argument("--dedup", action="store_true")
    args = ap.parse_args()

    with open(args.client_token_file, encoding="utf-8") as fh:
        token = fh.read().strip()

    job_id = create_job(args.base_url, token)
    print("创建的 job:", job_id)
    # 给派发循环（0.5s 轮询）一点时间
    await asyncio.sleep(2)
    await fetch_one(args.url, args.stream, args.consumer, args.subject)

    if args.dedup:
        if not args.db:
            print("--dedup 需要 --db", file=sys.stderr)
            return 2
        before = await stream_messages(args.url, args.stream)
        con = sqlite3.connect(args.db)
        con.execute("UPDATE outbox SET status='pending', next_attempt_at=NULL WHERE status='done'")
        con.commit()
        con.close()
        print("已把 outbox 放回 pending，等派发器用同一个 command_id 重发…")
        await asyncio.sleep(4)
        after = await stream_messages(args.url, args.stream)
        print(f"stream 消息数 重发前 {before} / 重发后 {after}")
        print("去重:", "生效" if before == after else f"失效（多了 {after - before} 条）")
        return 0 if before == after else 1
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
