#!/usr/bin/env python3
"""内部 attempt 协议的可执行规格（worker 模拟器）。

188 条契约套件只覆盖公开 HTTP 表面，不碰 worker↔server 这条内部协议。这个脚本补那一块：
它扮演 worker，按 `docs/spec/port-attempts.md` 的判定表把一条命令从 begin 走到 complete，
并逐个验证规格里写死的分支（replay / same_delivery / new_delivery / stale / 失败分类）。

设计取舍：
- 不依赖 NATS：命令 id 从 `GET /admin/jobs/{job_id}/command` 取（仅 `STT_RUST_ADMIN=1` 时注册）。
  这样它能在纯 HTTP 上跑，NATS 那一段由真 worker 的端到端验证覆盖。
- 不依赖 pytest：输出是逐条 PASS/FAIL，退出码非 0 即有失败。契约套件的风格一致。

用法：
    python conformance/internal_sim.py \
        --base-url http://127.0.0.1:8288 \
        --client-token-file client.token \
        --worker-token-file worker.token
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

FAILURES: list[str] = []
CHECKS = 0


def check(ok: bool, label: str, detail: str = "") -> bool:
    global CHECKS
    CHECKS += 1
    if ok:
        print(f"  PASS  {label}")
    else:
        print(f"  FAIL  {label}" + (f" — {detail}" if detail else ""))
        FAILURES.append(label)
    return ok


def http(
    method: str,
    url: str,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, bytes, dict[str, str]]:
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers or {})


def build_wav(seconds: float = 0.2) -> bytes:
    """最小的合法 WAV（8 kHz 单声道 16 bit 静音），够过体积与格式校验。"""
    rate = 8000
    frames = int(rate * seconds)
    data = b"\x00\x00" * frames
    header = (
        b"RIFF"
        + (36 + len(data)).to_bytes(4, "little")
        + b"WAVEfmt "
        + (16).to_bytes(4, "little")
        + (1).to_bytes(2, "little")
        + (1).to_bytes(2, "little")
        + rate.to_bytes(4, "little")
        + (rate * 2).to_bytes(4, "little")
        + (2).to_bytes(2, "little")
        + (16).to_bytes(2, "little")
        + b"data"
        + len(data).to_bytes(4, "little")
    )
    return header + data


def multipart(fields: dict[str, str], files: dict[str, tuple[str, bytes, str]]) -> tuple[bytes, str]:
    boundary = "----sim" + uuid.uuid4().hex
    out = bytearray()
    for name, value in fields.items():
        out += f"--{boundary}\r\n".encode()
        out += f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        out += value.encode() + b"\r\n"
    for name, (filename, payload, ctype) in files.items():
        out += f"--{boundary}\r\n".encode()
        out += (
            f'Content-Disposition: form-data; name="{name}"; filename="{filename}"\r\n'
        ).encode()
        out += f"Content-Type: {ctype}\r\n\r\n".encode()
        out += payload + b"\r\n"
    out += f"--{boundary}--\r\n".encode()
    return bytes(out), f"multipart/form-data; boundary={boundary}"


class Sim:
    def __init__(self, base: str, client_token: str, worker_token: str, worker_id: str) -> None:
        self.base = base.rstrip("/")
        self.client_token = client_token
        self.worker_token = worker_token
        self.worker_id = worker_id
        self.incarnation = "inc_" + uuid.uuid4().hex

    # --- 公开面 ---
    def create_job(self, filename: str = "sim.wav") -> str:
        body, ctype = multipart(
            {"model": "whisperx-large-v3"},
            {"file": (filename, build_wav(), "audio/wav")},
        )
        code, payload, _ = http(
            "POST",
            f"{self.base}/v1/audio/transcriptions",
            body,
            {"Authorization": f"Bearer {self.client_token}", "Content-Type": ctype},
        )
        assert code == 202, f"创建任务应 202，实际 {code}: {payload[:200]!r}"
        return json.loads(payload)["id"]

    def get_job(self, job_id: str) -> dict:
        code, payload, _ = http(
            "GET", f"{self.base}/v1/transcriptions/{job_id}",
            headers={"Authorization": f"Bearer {self.client_token}"},
        )
        assert code == 200, f"读任务应 200，实际 {code}"
        return json.loads(payload)

    # --- 测试接缝 ---
    def command_of(self, job_id: str) -> dict:
        code, payload, _ = http(
            "GET", f"{self.base}/admin/jobs/{job_id}/command",
            headers={"Authorization": f"Bearer {self.client_token}"},
        )
        assert code == 200, f"admin 取命令应 200，实际 {code}: {payload[:200]!r}"
        return json.loads(payload)

    # --- 内部面 ---
    def _headers(self, version: str = "1") -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.worker_token}",
            "X-Worker-Id": self.worker_id,
            "X-Protocol-Version": version,
            "Content-Type": "application/json",
        }

    def begin(
        self,
        command_id: str,
        job_id: str,
        *,
        start_request_id: str | None = None,
        delivery_count: int = 1,
        redelivered: bool = False,
        capabilities: dict | None = None,
    ) -> tuple[int, dict]:
        body = {
            "protocol_version": "1",
            "command_id": command_id,
            "job_id": job_id,
            "incarnation": self.incarnation,
            "start_request_id": start_request_id or ("sr_" + uuid.uuid4().hex),
            "worker_id": self.worker_id,
            "broker": {"delivery_count": delivery_count, "redelivered": redelivered},
        }
        if capabilities is not None:
            body["capabilities"] = capabilities
        code, payload, _ = http(
            "POST", f"{self.base}/internal/v1/attempts/begin",
            json.dumps(body).encode(), self._headers(),
        )
        return code, json.loads(payload) if payload else {}

    def source(self, attempt_id: str) -> tuple[int, dict]:
        body = {"protocol_version": "1", "attempt_id": attempt_id}
        code, payload, _ = http(
            "POST", f"{self.base}/internal/v1/attempts/{attempt_id}/source",
            json.dumps(body).encode(), self._headers(),
        )
        return code, json.loads(payload) if payload else {}

    def source_content(self, content_url: str, grant: str) -> tuple[int, bytes]:
        # content_url 是**相对内部面基址**的路径（/attempts/{id}/source-content）。
        # 真 worker 的做法是把它的 base（<server>/internal/v1）拼在前面；这里照做。
        path = content_url if content_url.startswith("/internal/") else f"/internal/v1{content_url}"
        code, payload, _ = http(
            "POST", f"{self.base}{path}",
            headers={"Authorization": f"SourceGrant {grant}"},
        )
        return code, payload

    def progress(self, attempt_id: str, value: float) -> tuple[int, dict]:
        body = {"protocol_version": "1", "progress": value}
        code, payload, _ = http(
            "POST", f"{self.base}/internal/v1/attempts/{attempt_id}/progress",
            json.dumps(body).encode(), self._headers(),
        )
        return code, json.loads(payload) if payload else {}

    def result_artifact(self, attempt_id: str, canonical: bytes) -> tuple[int, dict]:
        code, payload, _ = http(
            "POST", f"{self.base}/internal/v1/attempts/{attempt_id}/result-artifact",
            canonical, self._headers(),
        )
        return code, json.loads(payload) if payload else {}

    def complete(self, attempt_id: str, artifact: dict) -> tuple[int, dict]:
        body = {"protocol_version": "1", "artifact": artifact}
        code, payload, _ = http(
            "POST", f"{self.base}/internal/v1/attempts/{attempt_id}/complete",
            json.dumps(body).encode(), self._headers(),
        )
        return code, json.loads(payload) if payload else {}

    def fail(self, attempt_id: str, error_class: str, message: str = "") -> tuple[int, dict]:
        body = {"protocol_version": "1", "error_class": error_class, "message": message}
        code, payload, _ = http(
            "POST", f"{self.base}/internal/v1/attempts/{attempt_id}/fail",
            json.dumps(body).encode(), self._headers(),
        )
        return code, json.loads(payload) if payload else {}

    def worker_status(self, phase: str = "idle") -> tuple[int, dict]:
        body = {
            "protocol_version": "1",
            "worker_id": self.worker_id,
            "incarnation": self.incarnation,
            "phase": phase,
        }
        code, payload, _ = http(
            "POST", f"{self.base}/internal/v1/worker/status",
            json.dumps(body).encode(), self._headers(),
        )
        return code, json.loads(payload) if payload else {}

    def command_view(self, command_id: str) -> tuple[int, dict]:
        code, payload, _ = http(
            "GET", f"{self.base}/internal/v1/commands/{command_id}",
            headers=self._headers(),
        )
        return code, json.loads(payload) if payload else {}


def canonical_result(text: str) -> bytes:
    doc = {
        "text": text,
        "language": "zh",
        "segments": [
            {
                "text": text,
                "start": 0.0,
                "end": 0.2,
                "speaker": None,
                "words": [],
            }
        ],
        "alignment_precision": "segment",
        "backend": "simulated",
        "model": "simulated",
        "schema_version": "2",
    }
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def scenario_happy_path(sim: Sim) -> None:
    print("\n[1] 正常链路 begin → source → progress → artifact → complete")
    job_id = sim.create_job()
    cmd = sim.command_of(job_id)
    command_id = cmd["command_id"]
    check(cmd["job_id"] == job_id, "admin 端点回的命令属于该任务")

    code, body = sim.begin(command_id, job_id)
    check(code == 200, "begin 200", f"{code} {body}")
    check(body.get("action") == "execute", "begin 返回 execute", str(body.get("action")))
    attempt_id = body.get("attempt_id")
    check(bool(attempt_id), "begin 给了 attempt_id")
    check(body.get("reason") == "new_delivery", "首次投递 reason=new_delivery", str(body.get("reason")))
    opts = body.get("options") or {}
    check("model" in opts or opts == {}, "begin 带 options（或空）")

    code, body2 = sim.begin(command_id, job_id, start_request_id=body.get("start_request_id") or None)
    # 上面用新 sr 但同一 delivery facts → 应为 same_delivery 且复用 attempt
    check(body2.get("reason") in ("same_delivery", "replay"), "同投递事实复用 attempt", str(body2.get("reason")))
    check(body2.get("attempt_id") == attempt_id, "复用同一个 attempt_id")

    code, src = sim.source(attempt_id)
    check(code == 200, "source 200", f"{code} {src}")
    source_doc = src.get("source") or {}
    check("content_url" in source_doc or "presigned_url" in source_doc, "source 文档带取源方式")
    auth = (source_doc.get("authorization") or {}).get("token")
    if source_doc.get("content_url") and auth:
        code, raw = sim.source_content(source_doc["content_url"], auth)
        check(code == 200 and len(raw) > 0, "source-content 取到字节", f"{code} len={len(raw)}")
        check(
            hashlib.sha256(raw).hexdigest() == hashlib.sha256(build_wav()).hexdigest(),
            "取到的字节与上传的一致",
        )
    else:
        check(False, "source 文档缺 content_url/authorization")

    code, _ = sim.progress(attempt_id, 0.5)
    check(code == 200, "progress 200", str(code))

    canonical = canonical_result("模拟结果")
    code, art = sim.result_artifact(attempt_id, canonical)
    check(code == 200, "result-artifact 200", f"{code} {art}")
    check(art.get("sha256") == hashlib.sha256(canonical).hexdigest(), "artifact sha256 对得上")
    check(art.get("size_bytes") == len(canonical), "artifact size_bytes 对得上")

    code, done = sim.complete(attempt_id, {
        "artifact_id": art.get("artifact_id"),
        "sha256": art.get("sha256"),
        "size_bytes": art.get("size_bytes"),
    })
    check(code == 200, "complete 200", f"{code} {done}")
    check(done.get("action") == "accepted", "complete action=accepted", str(done.get("action")))
    check(done.get("job_state") == "completed", "job_state=completed", str(done.get("job_state")))

    code, again = sim.complete(attempt_id, {
        "artifact_id": art.get("artifact_id"),
        "sha256": art.get("sha256"),
        "size_bytes": art.get("size_bytes"),
    })
    check(code == 200 and again.get("action") == "already_accepted", "重复 complete 幂等", str(again.get("action")))

    job = sim.get_job(job_id)
    check(job.get("status") == "completed", "公开视图 status=completed", str(job.get("status")))
    result = job.get("result") or {}
    check(bool(result.get("json")), "公开视图有 result.json 链接", str(result))

    code, view = sim.command_view(command_id)
    check(code == 200, "commands/{id} 200", str(code))
    check((view.get("accepted_result") or {}).get("artifact_id") == art.get("artifact_id"), "commands 视图能回读到 artifact")


def scenario_supersede(sim: Sim) -> None:
    print("\n[2] 重投递 supersede：旧 attempt 之后必须 409 stale_attempt")
    job_id = sim.create_job("sim2.wav")
    command_id = sim.command_of(job_id)["command_id"]

    code, first = sim.begin(command_id, job_id, delivery_count=1)
    old_attempt = first.get("attempt_id")
    code, second = sim.begin(command_id, job_id, delivery_count=2, redelivered=True)
    check(code == 200 and second.get("reason") == "new_delivery", "第二次投递 reason=new_delivery", str(second.get("reason")))
    check(second.get("attempt_id") != old_attempt, "产生了新的 attempt_id")

    code, body = sim.progress(old_attempt, 0.7)
    check(code == 409, "旧 attempt 的 progress 409", str(code))
    check((body.get("error") or {}).get("code") == "stale_attempt", "错误码 stale_attempt", str(body.get("error")))

    code, _ = sim.progress(second["attempt_id"], 0.7)
    check(code == 200, "新 attempt 的 progress 200", str(code))


def scenario_transient_fail(sim: Sim) -> None:
    print("\n[3] 瞬时失败：fail 不落状态，返回 retry")
    job_id = sim.create_job("sim3.wav")
    command_id = sim.command_of(job_id)["command_id"]
    _, begin = sim.begin(command_id, job_id)
    attempt_id = begin["attempt_id"]

    code, body = sim.fail(attempt_id, "pipeline_stalled", "模拟卡住")
    check(code == 200, "fail 200", str(code))
    check(body.get("action") == "retry", "瞬时失败 action=retry", str(body.get("action")))
    check(body.get("job_state") is None, "瞬时失败不改 job_state", str(body.get("job_state")))

    job = sim.get_job(job_id)
    check(job.get("status") in ("queued", "submitting", "processing"), "任务仍在进行态", str(job.get("status")))


def scenario_permanent_fail(sim: Sim) -> None:
    print("\n[4] 永久失败：fail 落终态")
    job_id = sim.create_job("sim4.wav")
    command_id = sim.command_of(job_id)["command_id"]
    _, begin = sim.begin(command_id, job_id)
    attempt_id = begin["attempt_id"]

    code, body = sim.fail(attempt_id, "invalid_input", "模拟坏输入")
    check(code == 200, "fail 200", str(code))
    check(body.get("action") == "accepted", "永久失败 action=accepted", str(body.get("action")))
    check(body.get("job_state") == "failed", "job_state=failed", str(body.get("job_state")))

    code, body2 = sim.fail(attempt_id, "invalid_input", "再来一次")
    check(code == 409, "第二次永久失败 409", str(code))

    job = sim.get_job(job_id)
    check(job.get("status") == "failed", "公开视图 status=failed", str(job.get("status")))


def scenario_auth_and_version(sim: Sim) -> None:
    print("\n[5] 鉴权与版本门")
    job_id = sim.create_job("sim5.wav")
    command_id = sim.command_of(job_id)["command_id"]

    body = {"protocol_version": "1", "command_id": command_id, "job_id": job_id,
            "incarnation": sim.incarnation, "start_request_id": "sr_x",
            "worker_id": sim.worker_id,
            "broker": {"delivery_count": 1, "redelivered": False}}
    code, _, _ = http("POST", f"{sim.base}/internal/v1/attempts/begin", json.dumps(body).encode(),
                   {"Authorization": "Bearer wrong-token", "X-Worker-Id": sim.worker_id,
                    "X-Protocol-Version": "1", "Content-Type": "application/json"})
    check(code == 401, "错 token 401", str(code))

    code, _, _ = http("POST", f"{sim.base}/internal/v1/attempts/begin", json.dumps(body).encode(),
                   {"Authorization": f"Bearer {sim.worker_token}", "X-Worker-Id": "someone-else",
                    "X-Protocol-Version": "1", "Content-Type": "application/json"})
    check(code in (401, 400), "错的 worker id 被拒", str(code))

    code, payload, _ = http("POST", f"{sim.base}/internal/v1/attempts/begin",
                            json.dumps({**body, "protocol_version": "9"}).encode(),
                            {"Authorization": f"Bearer {sim.worker_token}", "X-Worker-Id": sim.worker_id,
                             "X-Protocol-Version": "1", "Content-Type": "application/json"})
    bodyv = json.loads(payload) if payload else {}
    check(code == 400 and (bodyv.get("error") or {}).get("code") == "version_unsupported",
          "错协议版本 version_unsupported", f"{code} {bodyv}")


def scenario_worker_status(sim: Sim) -> None:
    print("\n[6] worker/status 只写观测")
    code, body = sim.worker_status("idle")
    check(code == 200, "worker/status 200", str(code))
    check(body.get("worker_id") == sim.worker_id, "回显 worker_id")
    check(bool(body.get("last_seen_at")), "回 last_seen_at")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    ap.add_argument("--client-token-file", required=True)
    ap.add_argument("--worker-token-file", required=True)
    ap.add_argument("--worker-id", default="sim-worker")
    ap.add_argument("--only", default="", help="只跑某个场景（happy/supersede/transient/permanent/auth/status）")
    args = ap.parse_args()

    def read(path: str) -> str:
        with open(path, encoding="utf-8") as fh:
            return fh.read().strip()

    sim = Sim(args.base_url, read(args.client_token_file), read(args.worker_token_file), args.worker_id)
    scenarios = {
        "happy": scenario_happy_path,
        "supersede": scenario_supersede,
        "transient": scenario_transient_fail,
        "permanent": scenario_permanent_fail,
        "auth": scenario_auth_and_version,
        "status": scenario_worker_status,
    }
    started = time.time()
    for name, fn in scenarios.items():
        if args.only and args.only != name:
            continue
        try:
            fn(sim)
        except Exception as exc:  # 场景内断言失败不应中断其他场景
            FAILURES.append(f"{name}: {exc}")
            print(f"  FAIL  {name} 场景异常：{exc}")

    print(f"\n=== 汇总：{CHECKS} 条断言，失败 {len(FAILURES)} ===")
    for item in FAILURES:
        print(f"  - {item}")
    print(f"耗时 {time.time() - started:.1f}s")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
