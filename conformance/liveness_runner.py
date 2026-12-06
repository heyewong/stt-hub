#!/usr/bin/env python3
"""Liveness contract check: a spec-driven, language-agnostic judgement harness.

The HTTP suite in ``runner.py`` proves "two implementations agree about HTTP".
This one proves the *other* contract the Rust rewrite depends on: the heartbeat
file that the Python Worker writes and the Rust host agent judges. There is no
shared code between them - only ``spec/liveness.json`` and one JSON file on disk.

Design mirrors the HTTP suite on purpose:

* ``spec/liveness.json`` is the contract as data (fields, thresholds, states,
  the action table and the cases);
* this file is a zero-dependency executor that turns each case into a file on
  disk plus one ``--probe`` invocation;
* a case passes only if the independently-implemented reader agrees *exactly*
  with the table - a renamed field, a shifted threshold or an action that was
  added to the display but not to the decision shows up here as a failure.

Why it ships its own NAS stub: the agent reports ``ok`` as
``server_ready && heartbeat healthy``, so without something answering ``/readyz``
every case would fail for the wrong reason. The stub answers 200 to everything -
this check is about the heartbeat, not about the server.

Usage::

    python conformance/liveness_runner.py --agent spike/host-agent/target/release/stt-host-agent.exe
    python conformance/liveness_runner.py --spec conformance/spec/liveness.json --json-out out.json
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

SPEC_DEFAULT = Path(__file__).resolve().parent / "spec" / "liveness.json"


# --------------------------------------------------------------------------- #
# The NAS stub. The agent only needs /readyz to answer 200 for server_ready.
# --------------------------------------------------------------------------- #
class _Always200(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        # Must match what the real server returns, or the stub would be testing a
        # body shape that never happens in production. `/readyz` answers
        # `{"ready": bool, "checks": {...}}` (src/stt_hub/server/app.py).
        body = b'{"ready": true, "checks": {}}'
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:  # silence the stub
        pass


def start_stub() -> tuple[ThreadingHTTPServer, str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Always200)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


# --------------------------------------------------------------------------- #
# Writing the fixtures. This is the *writer side* of the contract, done here in
# Python on purpose: if the Rust reader ever starts trusting a detail that the
# spec does not promise, the fixtures stop matching and the case fails.
# --------------------------------------------------------------------------- #
def write_heartbeat(path: Path, case: dict[str, Any], now: float) -> None:
    write = case.get("write")
    if write is None:
        path.unlink(missing_ok=True)
        return
    if "raw" in write:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(write["raw"], encoding="utf-8")
        return
    doc = {
        "at": int(now - write.get("age_secs", 0)),
        "pid": write.get("pid", 4242),
        "unit": write.get("unit", "stt-hub-worker.service"),
        "seq": write.get("seq", 1),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc), encoding="utf-8")


class AdvancingWriter(threading.Thread):
    """Keeps rewriting the file, like a live Worker would.

    Needed for the "fresh and ticking" case: a frozen judge must be able to tell
    movement from silence, which requires the file to actually move.
    """

    def __init__(self, path: Path, case: dict[str, Any]) -> None:
        super().__init__(daemon=True)
        self.path = path
        self.case = case
        self.stop_flag = threading.Event()
        self.seq = case["write"].get("seq", 1)

    def run(self) -> None:
        interval = float(self.case["write"]["advance_secs"])
        while not self.stop_flag.is_set():
            self.seq += 1
            doc = {
                "at": int(time.time()),
                "pid": 4242,
                "unit": "stt-hub-worker.service",
                "seq": self.seq,
            }
            self.path.write_text(json.dumps(doc), encoding="utf-8")
            self.stop_flag.wait(interval)

    def stop(self) -> None:
        self.stop_flag.set()
        self.join(timeout=5)


# --------------------------------------------------------------------------- #
# Running one case.
# --------------------------------------------------------------------------- #
def run_case(
    case: dict[str, Any],
    *,
    agent: str,
    spec: dict[str, Any],
    stub_url: str,
    workdir: Path,
) -> dict[str, Any]:
    thresholds = spec["thresholds"]
    heartbeat = workdir / f"{case['name']}.json"
    write_heartbeat(heartbeat, case, time.time())

    advancing: AdvancingWriter | None = None
    if case.get("write") and case["write"].get("advance_secs"):
        advancing = AdvancingWriter(heartbeat, case)
        advancing.start()

    cmd = [
        agent,
        "--probe",
        "--dry-run",
        "--server",
        stub_url,
        "--heartbeat",
        str(heartbeat),
        "--fresh-secs",
        str(thresholds["fresh_secs"]),
        "--dead-secs",
        str(thresholds["dead_secs"]),
    ]
    if case.get("watch_secs"):
        cmd += ["--watch-secs", str(case["watch_secs"])]

    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    finally:
        if advancing is not None:
            advancing.stop()

    if proc.returncode not in (0, 1):
        return {
            "name": case["name"],
            "status": "ERROR",
            "detail": f"agent exited {proc.returncode}: {proc.stderr.strip()[:300]}",
        }
    try:
        observed = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return {
            "name": case["name"],
            "status": "ERROR",
            "detail": f"agent did not print JSON: {proc.stdout[:300]}",
        }

    expect = case["expect"]
    problems: list[str] = []
    actual = {
        "state": observed.get("worker_heartbeat"),
        "advancing": observed.get("heartbeat_advancing"),
        "actions": observed.get("actions"),
        "ok": observed.get("ok"),
    }
    for key, want in expect.items():
        got = actual.get(key)
        if got != want:
            problems.append(f"{key}: want {want!r}, got {got!r}")

    return {
        "name": case["name"],
        "status": "PASS" if not problems else "FAIL",
        "problems": problems,
        "observed": actual,
        "age_secs": observed.get("heartbeat_age_secs"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent", required=True, help="path to stt-host-agent")
    parser.add_argument("--spec", default=str(SPEC_DEFAULT))
    parser.add_argument("--only", action="append", default=[])
    parser.add_argument("--json-out")
    args = parser.parse_args(argv)

    # utf-8-sig: a spec edited on Windows may carry a BOM, and refusing to run
    # because of an invisible byte would be a poor reason to skip the check.
    spec = json.loads(Path(args.spec).read_text(encoding="utf-8-sig"))
    cases = spec["cases"]
    if args.only:
        wanted = set(args.only)
        cases = [c for c in cases if c["name"] in wanted]
        if not cases:
            print(f"没有匹配的用例: {sorted(wanted)}", file=sys.stderr)
            return 2

    server, stub_url = start_stub()
    results: list[dict[str, Any]] = []
    try:
        with tempfile.TemporaryDirectory(prefix="liveness-") as tmp:
            workdir = Path(tmp)
            for case in cases:
                result = run_case(
                    case, agent=args.agent, spec=spec, stub_url=stub_url, workdir=workdir
                )
                results.append(result)
                mark = {"PASS": "PASS", "FAIL": "FAIL", "ERROR": "ERR "}[result["status"]]
                print(f"[{mark}] {result['name']}")
                for problem in result.get("problems", []):
                    print(f"       {problem}")
                if result["status"] == "ERROR":
                    print(f"       {result['detail']}")
    finally:
        server.shutdown()
        server.server_close()

    passed = sum(1 for r in results if r["status"] == "PASS")
    failed = [r for r in results if r["status"] != "PASS"]
    print(f"\n{passed}/{len(results)} passed")
    for r in failed:
        print(f"  {r['status']} {r['name']}: {'; '.join(r.get('problems') or [str(r.get('detail'))])}")

    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps({"passed": passed, "total": len(results), "results": results}, indent=2),
            encoding="utf-8",
        )
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
