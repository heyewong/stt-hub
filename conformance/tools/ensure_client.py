#!/usr/bin/env python3
"""在本地实例里确保某个 token 对应的 client 存在。

用途：租户隔离用例需要**第二个** client。没有它，「A 看不见 B 的任务」这句断言
没有反例可测——单租户环境里所有任务都属于同一个 client，隔离是真空的。

与 `seed_completed_job.py` 一样只碰本地 SQLite：**不要对共享实例运行**。

用法::

    python conformance/tools/ensure_client.py --env-file /tmp/py-srv/stt-hub.env --token <token>
    # 打印 {"id": "client-…", "created": true|false}
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from stt_hub.config import Settings  # noqa: E402
from stt_hub.secrets import load_environ  # noqa: E402
from stt_hub.server.auth import resolve_token_hash  # noqa: E402
from stt_hub.server.db import Database  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", required=True, help="与服务进程相同的 STT_HUB_ENV_FILE")
    parser.add_argument("--token", required=True, help="要登记为 client 的 token（不打印）")
    parser.add_argument("--client-id", default="local-second")
    parser.add_argument("--disable", action="store_true", help="登记为被禁用（403 用例用）")
    parser.add_argument("--enable", action="store_true", help="把已存在的 client 重新启用")
    args = parser.parse_args(argv)

    settings = Settings.from_env(load_environ({"STT_HUB_ENV_FILE": args.env_file}))
    database = Database(Path(settings.db_path))
    database.migrate()

    token_hash = resolve_token_hash(f"Bearer {args.token}")
    existing = database.get_client_by_token_hash(token_hash)
    if existing:
        # 已存在：--disable/--enable 仍要生效，否则「先建后禁用」得删库重来。
        if args.disable and existing.get("enabled"):
            database.set_client_enabled(existing["id"], False)
        elif args.enable and not existing.get("enabled"):
            database.set_client_enabled(existing["id"], True)
        current = database.get_client(existing["id"]) or existing
        print(
            json.dumps(
                {"id": existing["id"], "created": False, "enabled": bool(current.get("enabled"))},
                ensure_ascii=False,
            )
        )
        return 0

    database.ensure_client(args.client_id, token_hash=token_hash, enabled=not args.disable)
    client = database.get_client_by_token_hash(token_hash)
    print(
        json.dumps(
            {
                "id": (client or {}).get("id"),
                "created": True,
                "enabled": bool((client or {}).get("enabled")),
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
