#!/usr/bin/env python3
"""往一个**本地**实例里种一条已完成任务，好让「完成后才存在」的用例有东西可测。

为什么需要它：契约套件里有一大批用例（产物、声明链接、完成态形状、取消终态、
列表分页）都以「有一个已完成任务」为前提。完整环境里这是 GPU Worker 干出来的，
本机验证（无 NATS、无 Worker）就没有这个前提，那些用例只能整片跳过——
**而 DEF-001 这类修复恰好只在那片区域里能被验证**。

做法是照搬仓库自己的 e2e 装置：建任务 → 推到 processing → 写产物文件 →
`record_result` → `set_status("completed")`。全程走生产代码路径（db 模块），
不手写 SQL，也不伪造 locator 形状。

用法（服务已按同一份 env 文件启动）::

    python conformance/tools/seed_completed_job.py --env-file /tmp/py-srv/stt-hub.env \
        --token "$(cat /tmp/py-srv.token)"
    # 打印 {"id": "tr_…", "txt": "/v1/transcriptions/tr_…/artifact/txt", …}

它只写本地 SQLite + 本地 storage 目录。**不要对共享实例运行**：
种进去的任务会出现在真实列表里。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from stt_hub import contracts  # noqa: E402
from stt_hub.config import Settings  # noqa: E402
from stt_hub.secrets import load_environ  # noqa: E402
from stt_hub.server.auth import resolve_token_hash  # noqa: E402
from stt_hub.server.db import Database  # noqa: E402

TRANSCRIPT = "seeded transcript for conformance"


def canonical_body() -> bytes:
    """一份合法的 canonical result。字段值刻意是占位符，不含真实音频内容。"""
    return json.dumps(
        {
            "text": TRANSCRIPT,
            "language": "en",
            "segments": [
                {
                    "text": TRANSCRIPT,
                    "start": 0.0,
                    "end": 1.5,
                    "speaker": None,
                    "words": [],
                },
                {
                    "text": "second segment",
                    "start": 1.5,
                    "end": 3.0,
                    "speaker": "S1",
                    "words": [],
                },
            ],
            "alignment_precision": "segment",
            "backend": "seeded",
            "model": "seeded-v1",
            "schema_version": "2",
        }
    ).encode("utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", required=True, help="与服务进程相同的 STT_HUB_ENV_FILE")
    parser.add_argument(
        "--token",
        help="客户端 token：种出的任务要归它所有，否则 GET 会 404（owner scope）",
    )
    parser.add_argument("--client-id", help="直接指定 client_id（与 --token 二选一）")
    args = parser.parse_args(argv)

    settings = Settings.from_env(load_environ({"STT_HUB_ENV_FILE": args.env_file}))
    database = Database(Path(settings.db_path))
    database.migrate()

    if args.token:
        # 任务归 token 对应的 client 所有：owner scope 是契约的一部分，
        # 种到别人名下只会得到一个诚实的 404。
        token_hash = resolve_token_hash(f"Bearer {args.token}")
        ensure = database.get_client_by_token_hash(token_hash)
        client_id = (ensure or {}).get("id") or "local-seed"
    elif args.client_id:
        token_hash = "seed-" + "0" * 32
        client_id = args.client_id
    else:
        raise SystemExit("需要 --token 或 --client-id")
    # jobs.client_id 有外键：先建 client 行（已存在则 ensure_client 是幂等的）
    database.ensure_client(client_id, token_hash=token_hash)

    job = database.create_job(
        client_id=client_id,
        source_type="upload",
        source_locator_json=json.dumps({"stored_path": "inputs/seed.wav"}),
        model="seeded-v1",
        outbox_kind="submit",
        outbox_payload_json=json.dumps({"job_id": "pending"}),
        filename="seed.wav",
        size_bytes=1024,
        input_sha256="0" * 64,
    )
    job_id = job["id"]
    database.set_status(job_id, "submitting")
    database.set_status(job_id, "processing")

    result_dir = Path(settings.storage_dir) / "results" / job_id
    result_dir.mkdir(parents=True, exist_ok=True)
    payload = canonical_body()
    (result_dir / "result.json").write_bytes(payload)
    (result_dir / "result.txt").write_text(TRANSCRIPT, encoding="utf-8")
    (result_dir / "result.srt").write_text(
        "1\n00:00:00,000 --> 00:00:01,500\n" + TRANSCRIPT + "\n", encoding="utf-8"
    )

    locator = json.dumps(
        {
            "job_id": job_id,
            "artifacts": {
                "json": f"results/{job_id}/result.json",
                "txt": f"results/{job_id}/result.txt",
                "srt": f"results/{job_id}/result.srt",
            },
        }
    )
    database.record_result(job_id, locator, hashlib.sha256(payload).hexdigest())
    database.set_status(job_id, "completed")

    print(
        json.dumps(
            {
                "id": job_id,
                "status": database.get_job(job_id)["status"],
                "txt": f"/v1/transcriptions/{job_id}/artifact/txt",
                "srt": f"/v1/transcriptions/{job_id}/artifact/srt",
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
