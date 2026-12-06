#!/usr/bin/env python3
"""One command, both contracts.

There are two contract checks and they answer different questions:

* ``runner.py`` - the HTTP contract (188 cases): two implementations agree about
  status codes, envelopes, idempotency, cursors, artifacts, tenant isolation,
  and the 403 branch;
* ``liveness_runner.py`` - the heartbeat contract (8 cases): the Python writer
  and the Rust reader agree about one JSON file.

They were separate scripts for a reason (one needs a server, one needs a binary),
but "did I break anything?" should be one command and one exit code. This is that
command: it forwards arguments, keeps the two reports separate, and fails if
either fails.

Usage::

    # everything, against whatever server is on --base-url
    python conformance/check.py --base-url http://127.0.0.1:8305 \\
        --token-file %LOCALAPPDATA%/PlugScribe/stt-hub.token \\
        --agent spike/host-agent/target/release/stt-host-agent.exe --allow-mutate

    # only the heartbeat contract
    python conformance/check.py --skip-http --agent <exe>

    # only the HTTP contract (e.g. inside CI where no agent binary is built)
    python conformance/check.py --skip-liveness --base-url ... --allow-mutate
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def run_step(name: str, script: Path, argv: list[str]) -> dict[str, object]:
    print(f"\n=== {name} ===", flush=True)
    proc = subprocess.run([sys.executable, str(script), *argv])
    return {"name": name, "script": script.name, "exit_code": proc.returncode}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--base-url", default="http://127.0.0.1:8188")
    ap.add_argument("--token-file")
    ap.add_argument("--token-env", default="STT_HUB_TOKEN")
    ap.add_argument("--token2-file", help="第二个客户端 token（租户隔离用例）")
    ap.add_argument("--token2-env", default="STT_HUB_TOKEN_SECOND")
    ap.add_argument("--disabled-token-file", help="被禁用客户端的 token（403 用例）")
    ap.add_argument("--disabled-token-env", default="STT_HUB_TOKEN_DISABLED")
    ap.add_argument("--profile", help="环境画像（spec/profiles.json）")
    ap.add_argument("--allow-mutate", action="store_true")
    ap.add_argument("--agent", help="stt-host-agent 可执行文件；不给则跳过心跳契约")
    ap.add_argument("--skip-http", action="store_true")
    ap.add_argument("--skip-liveness", action="store_true")
    ap.add_argument("--http-only", help="透传给 runner.py 的 --only")
    ap.add_argument("--liveness-only", action="append", default=[])
    ap.add_argument("--json-out")
    args = ap.parse_args(argv)


    steps: list[dict[str, object]] = []

    if not args.skip_http:
        http_argv = ["--base-url", args.base_url, "--token-env", args.token_env]
        if args.token_file:
            http_argv += ["--token-file", args.token_file]
        if args.token2_file:
            http_argv += ["--token2-file", args.token2_file]
        if args.disabled_token_file:
            http_argv += ["--disabled-token-file", args.disabled_token_file]
        if args.profile:
            http_argv += ["--profile", args.profile]
        if args.allow_mutate:
            http_argv += ["--allow-mutate"]
        if args.http_only:
            http_argv += ["--only", args.http_only]
        steps.append(run_step("HTTP 契约（runner.py）", HERE / "runner.py", http_argv))
    else:
        print("\n=== HTTP 契约：跳过（--skip-http）===")

    if args.skip_liveness:
        print("\n=== 心跳契约：跳过（--skip-liveness）===")
    elif not args.agent:
        # Not a failure: an HTTP-only CI has no reason to build the agent binary.
        # But say so out loud - a silently skipped check is how a suite rots.
        print("\n=== 心跳契约：跳过（没有 --agent，无法判定）===")
        steps.append({"name": "心跳契约", "script": "liveness_runner.py", "exit_code": None})
    else:
        live_argv = ["--agent", args.agent]
        for case in args.liveness_only:
            live_argv += ["--only", case]
        steps.append(
            run_step("心跳契约（liveness_runner.py）", HERE / "liveness_runner.py", live_argv)
        )

    print("\n=== 汇总 ===")
    failed = 0
    for step in steps:
        code = step["exit_code"]
        verdict = "跳过" if code is None else ("PASS" if code == 0 else "FAIL")
        if code not in (0, None):
            failed += 1
        print(f"  {verdict:4}  {step['name']}")

    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps({"steps": steps, "failed": failed}, indent=2), encoding="utf-8"
        )
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
