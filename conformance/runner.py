#!/usr/bin/env python3
"""stt-hub 一致性套件运行器（语言无关契约的黑盒执行端）。

设计约束，按重要性排序：

1. **零依赖**：只用标准库。任何语言都能在几小时内照着一个 case 文件写出等价运行器。
2. **不 import 被测实现**：只走 HTTP。`--base-url` 指哪打哪，同一个套件既能跑 Python
   实现，也能跑将来的 Rust 实现。
3. **破坏性动作要显式授权**：会创建任务或改状态的 case 标了 `mutates`，不加
   `--allow-mutate` 就只跑只读项。
4. **失败要说清哪一条断言**：每条断言带路径，输出 `path: expected … got …`。

用法：

    python runner.py --base-url http://host:8188 --token-file /path/to/token
    python runner.py --base-url … --allow-mutate          # 跑会写数据的 case
    python runner.py --list                               # 列出 case
    python runner.py --only create-job                    # 只跑匹配 id 的
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent


# --------------------------------------------------------------------------- #
# 断言引擎
# --------------------------------------------------------------------------- #

MISSING = object()


def _num(value):
    """把 variants 代入后的字符串数字转成数值；转不了返回 None。"""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def show(value) -> str:
    return "<缺失>" if value is MISSING else repr(value)


def dig(doc, path: str):
    """按点号取路径；缺键返回 MISSING，便于区分「值为 null」和「没有这个键」。"""
    cur = doc
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif isinstance(cur, list) and part.isdigit() and int(part) < len(cur):
            cur = cur[int(part)]
        else:
            return MISSING
    return cur


class Context:
    def __init__(self, states: dict, errors: dict, shapes: dict, result_schema: dict):
        self.states = states
        self.errors = errors
        self.shapes = shapes
        self.result_schema = result_schema
        self.schemas = {"result": result_schema}
        self.vars: dict[str, str] = {}

    def render(self, text: str) -> str:
        def sub(m):
            name = m.group(1)
            if name not in self.vars:
                raise RuntimeError(f"模板变量未定义: {name}")
            return self.vars[name]

        return re.sub(r"\{\{(\w+)\}\}", sub, text)


def _type_ok(value, want: str) -> bool:
    if want == "null":
        return value is None
    if want == "boolean":
        return isinstance(value, bool)
    if want == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if want == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if want == "string":
        return isinstance(value, str)
    if want == "array":
        return isinstance(value, list)
    if want == "object":
        return isinstance(value, dict)
    raise RuntimeError(f"未知类型断言: {want}")


def check(value, spec: dict, ctx: Context, path: str, problems: list[str]) -> None:
    """对 value 逐条执行断言，把问题追加进 problems。"""
    # 断言参数里的模板也要展开：例如产物断言 contains "{{seg0_text}}"
    spec = {k: (ctx.render(v) if isinstance(v, str) else v) for k, v in spec.items()}
    for op, arg in spec.items():
        if op == "equals":
            if value is MISSING or value != arg:
                problems.append(f"{path}: 期望 == {arg!r}，实际 {value if value is not MISSING else '<缺失>'!r}")
        elif op == "not_equals":
            if value is not MISSING and value == arg:
                problems.append(f"{path}: 期望 != {arg!r}")
        elif op == "in":
            if value is MISSING or value not in arg:
                problems.append(f"{path}: 期望属于 {arg!r}，实际 {value if value is not MISSING else '<缺失>'!r}")
        elif op == "not_in":
            if value is not MISSING and value in arg:
                problems.append(f"{path}: 期望不属于 {arg!r}")
        elif op == "matches":
            if not isinstance(value, str) or re.search(arg, value) is None:
                problems.append(f"{path}: 期望匹配 {arg!r}，实际 {show(value)}")
        elif op == "type":
            if value is MISSING or not _type_ok(value, arg):
                problems.append(f"{path}: 期望类型 {arg}，实际 {type(value).__name__}")
        elif op == "nullable_type":
            # 允许 null 或指定类型
            if value is not MISSING and value is not None and not _type_ok(value, arg):
                problems.append(f"{path}: 期望 {arg} 或 null，实际 {type(value).__name__}")
        elif op == "not_null":
            if value is MISSING or value is None:
                problems.append(f"{path}: 期望非 null")
        elif op == "is_null":
            if value is not MISSING and value is not None:
                problems.append(f"{path}: 期望为 null，实际 {show(value)}")
        elif op == "gte":
            if value is MISSING or not isinstance(value, (int, float)) or value < (_num(arg) or 0):
                problems.append(f"{path}: 期望 >= {arg}，实际 {show(value)}")
        elif op == "lte":
            if value is MISSING or not isinstance(value, (int, float)) or value > (_num(arg) if _num(arg) is not None else 0):
                problems.append(f"{path}: 期望 <= {arg}，实际 {show(value)}")
        elif op == "len_gte":
            if value is MISSING or not hasattr(value, "__len__") or len(value) < (_num(arg) or 0):
                problems.append(f"{path}: 期望长度 >= {arg}")
        elif op == "len_lte":
            if value is MISSING or not hasattr(value, "__len__") or len(value) > (_num(arg) if _num(arg) is not None else 0):
                problems.append(f"{path}: 期望长度 <= {arg}")
        elif op == "has_keys":
            if not isinstance(value, dict):
                problems.append(f"{path}: 期望对象以检查必需键，实际 {type(value).__name__}")
            else:
                missing = [k for k in arg if k not in value]
                if missing:
                    problems.append(f"{path}: 缺少必需键 {missing}")
        elif op == "enum_from":
            source = arg
            if source == "states":
                allowed = ctx.states["states"]
            elif source == "terminal":
                allowed = ctx.states["terminal"]
            elif source == "error_codes":
                allowed = ctx.errors["codes"]
            else:
                raise RuntimeError(f"未知枚举来源: {source}")
            if value is MISSING or value not in allowed:
                problems.append(f"{path}: 期望属于 {source}，实际 {show(value)}")
        elif op == "contains_value":
            # 数组包含某个值（用于 timestamp_granularities 这类重复字段）
            if not isinstance(value, list):
                problems.append(f"{path}: 期望数组")
            elif arg not in value:
                problems.append(f"{path}: 期望包含 {arg!r}，实际 {value!r}")
        elif op == "none_match":
            # 断言数组里没有任何一项满足条件；空数组视为通过。
            # 用于分页：第二页不该出现第一页的元素。
            if not isinstance(value, list):
                problems.append(f"{path}: 期望数组")
            else:
                for i, item in enumerate(value):
                    probe: list[str] = []
                    sub = dig(item, arg["path"])
                    check(sub, arg["assert"], ctx, f"{path}[{i}].{arg['path']}", probe)
                    if not probe:
                        problems.append(f"{path}: 第 {i} 项不应满足 {arg['assert']}")
                        break
        elif op == "contains":
            if not isinstance(value, str) or arg not in value:
                problems.append(f"{path}: 期望包含 {arg!r}")
        elif op == "not_contains":
            if isinstance(value, str) and arg in value:
                problems.append(f"{path}: 期望不包含 {arg!r}")
        elif op == "equals_var":
            if arg not in ctx.vars:
                raise CaseError(f"{path}: 断言引用了未捕获的变量 {arg}（capture 写在 expect 之后或依赖缺失）")
            expected = ctx.vars[arg]
            if str(value) != expected:
                problems.append(f"{path}: 期望 == {expected!r}（变量 {arg}），实际 {show(value)}")
        elif op == "not_equals_var":
            # 「与已捕获的值不同」。跨租户幂等要用它：重放与新建都可能返回 202，
            # 只有 id 不同才能证明「没有重放别人的任务」。
            if arg not in ctx.vars:
                raise CaseError(f"{path}: 断言引用了未捕获的变量 {arg}（capture 写在 expect 之后或依赖缺失）")
            unexpected = ctx.vars[arg]
            if str(value) == unexpected:
                problems.append(f"{path}: 期望 != {unexpected!r}（变量 {arg}），实际相同")
        elif op == "schema":
            name = str(arg)
            if name not in ctx.schemas:
                raise RuntimeError(f"未知 schema: {name}")
            validate_schema(value, ctx.schemas[name], ctx, path, problems)
        elif op == "items":
            if not isinstance(value, list):
                problems.append(f"{path}: 期望数组以逐项断言")
            else:
                for i, item in enumerate(value):
                    check(item, arg, ctx, f"{path}[{i}]", problems)
        elif op == "each_path":
            # {"paths": ["a.b"], "assert": {...}} —— 对数组每个元素取同一子路径断言
            if not isinstance(value, list):
                problems.append(f"{path}: 期望数组")
            else:
                for i, item in enumerate(value):
                    for sub_path in arg["paths"]:
                        check(dig(item, sub_path), arg["assert"], ctx, f"{path}[{i}].{sub_path}", problems)
        else:
            raise RuntimeError(f"未知断言操作: {op}")


def validate_schema(value, schema: dict, ctx: Context, path: str, problems: list[str]) -> None:
    """JSON Schema 的最小可用子集：type / enum / required / properties /
    additionalProperties / items。足够表达本仓的公开文档，不追求完整规范。"""
    want = schema.get("type")
    if want is not None:
        wanted = want if isinstance(want, list) else [want]
        if not any(_type_ok(value, w) for w in wanted):
            problems.append(f"{path}: 期望类型 {want}，实际 {type(value).__name__}")
            return
    if "enum" in schema and value not in schema["enum"]:
        problems.append(f"{path}: 期望取值为 {schema['enum']!r}，实际 {show(value)}")
    if isinstance(value, dict):
        for req in schema.get("required") or []:
            if req not in value:
                problems.append(f"{path}: 缺少必需字段 {req}")
        props = schema.get("properties") or {}
        if schema.get("additionalProperties") is False:
            extra = sorted(set(value) - set(props))
            if extra:
                problems.append(f"{path}: 出现未声明字段 {extra}")
        for key, sub in props.items():
            if key in value:
                validate_schema(value[key], sub, ctx, f"{path}.{key}", problems)
    if isinstance(value, list) and "items" in schema:
        for i, item in enumerate(value):
            validate_schema(item, schema["items"], ctx, f"{path}[{i}]", problems)


def check_json(body, spec: dict, ctx: Context, problems: list[str], prefix: str = "$") -> None:
    for path, assertion in (spec or {}).items():
        if path == "$schema":
            name = assertion.get("schema")
            if name not in ctx.schemas:
                raise RuntimeError(f"未知 schema: {name}")
            validate_schema(body, ctx.schemas[name], ctx, prefix, problems)
            continue
        check(dig(body, path), assertion, ctx, f"{prefix}.{path}", problems)


#: `expect` 允许的键。新增算子时同步这里，否则用例会报「未知键」而不是静默通过。
EXPECT_KEYS = frozenset(
    {"status", "status_in", "validate_error_envelope", "json", "text",
     "body_sha256_equals_var", "headers", "has_keys"}
)


def check_error_envelope(body, ctx: Context, problems: list[str]) -> None:
    """错误封套：形状、错误码合法、request_id 形状、message 是字符串。"""
    spec = ctx.errors
    if not isinstance(body, dict) or "error" not in body:
        problems.append("$: 期望错误封套 {error:{...}}，实际没有 error 键")
        return
    err = body["error"]
    if not isinstance(err, dict):
        problems.append("$.error: 期望对象")
        return
    for key in spec["envelope"]["error_required"]:
        if key not in err:
            problems.append(f"$.error: 缺少必需键 {key}")
    if err.get("code") not in spec["codes"]:
        problems.append(f"$.error.code: 不在公开错误码集合内，实际 {err.get('code')!r}")
    if not isinstance(err.get("message"), str) or not err.get("message"):
        problems.append("$.error.message: 期望非空字符串")
    if not isinstance(err.get("retryable"), bool):
        problems.append(f"$.error.retryable: 期望布尔，实际 {type(err.get('retryable')).__name__}")
    if not isinstance(err.get("request_id"), str) or re.search(spec["envelope"]["request_id_pattern"], err["request_id"]) is None:
        problems.append(f"$.error.request_id: 期望匹配 {spec['envelope']['request_id_pattern']}")


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #

def http_request(method: str, url: str, headers: dict[str, str], body: bytes | None,
                 timeout: float) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=body, method=method.upper())
    for k, v in headers.items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers or {}), exc.read()


def build_multipart(fields: dict[str, str], files: dict[str, tuple[str, str, bytes]], extra=()):
    boundary = "----stt-hub-conformance-" + uuid.uuid4().hex
    out = bytearray()
    for name, value in fields.items():
        out += f"--{boundary}\r\n".encode()
        out += f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        out += str(value).encode() + b"\r\n"
    # repeat：同一字段名出现多次（timestamp_granularities[] 的真实 wire 形态）
    for name, value in extra:
        out += f"--{boundary}\r\n".encode()
        out += f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        out += str(value).encode() + b"\r\n"
    for name, (filename, content_type, payload) in files.items():
        out += f"--{boundary}\r\n".encode()
        out += f'Content-Disposition: form-data; name="{name}"; filename="{filename}"\r\n'.encode()
        out += f"Content-Type: {content_type}\r\n\r\n".encode()
        out += payload + b"\r\n"
    out += f"--{boundary}--\r\n".encode()
    return bytes(out), f"multipart/form-data; boundary={boundary}"


# --------------------------------------------------------------------------- #
# Case 执行
# --------------------------------------------------------------------------- #

class CaseError(Exception):
    pass



def _materialize(spec: dict) -> Path:
    """把 multipart 里的 file 规格落成一个真实路径。

    两种规格：``fixture`` 指向仓库内的小样本；``fixture_bytes`` 按字节数生成
    全零文件（例如 262144001 用来触达 payload_too_large）。后者不进仓库——
    几百 MB 的二进制不该被提交，也不该每次重新生成。
    """
    if "fixture_bytes" in spec:
        size = int(spec["fixture_bytes"])
        cached = Path(tempfile.gettempdir()) / f"conformance-{size}.bin"
        if not cached.is_file() or cached.stat().st_size != size:
            with open(cached, "wb") as handle:
                remaining = size
                chunk = b"\0" * (1 << 20)
                while remaining > 0:
                    piece = chunk[: min(len(chunk), remaining)]
                    handle.write(piece)
                    remaining -= len(piece)
        return cached
    return ROOT / "fixtures" / spec["fixture"]
def build_request(case: dict, ctx: Context, base_url: str, token: str | None,
                  token2: str | None = None, token_disabled: str | None = None):
    req = case["request"]
    path = ctx.render(req["path"])
    url = base_url.rstrip("/") + path
    headers: dict[str, str] = {}
    for k, v in (req.get("headers") or {}).items():
        headers[k] = ctx.render(str(v))

    auth = req.get("auth", "client")
    if auth == "client":
        if not token:
            raise CaseError("该 case 需要客户端 token，但没提供 --token-file/--token-env")
        headers["Authorization"] = f"Bearer {token}"
    elif auth == "second":
        # 第二个租户。owner scope 的用例必须有两个 client，否则「看不见别人的任务」
        # 这句断言没有反例可测。
        if not token2:
            raise CaseError("该 case 需要第二个客户端 token，但没提供 --token2-file/--token2-env")
        headers["Authorization"] = f"Bearer {token2}"
    elif auth == "disabled":
        # 凭据有效但主体被禁用：契约是 403 forbidden，不是 401。
        # 两者混同会让客户端去刷新 token，而刷新永远解决不了禁用。
        if not token_disabled:
            raise CaseError("该 case 需要被禁用客户端的 token，但没提供 --disabled-token-file")
        headers["Authorization"] = f"Bearer {token_disabled}"
    elif auth != "none":
        raise CaseError(f"未知 auth 模式: {auth}")

    body = None
    multipart = req.get("multipart")
    if multipart:
        # 字段名也允许模板：variants 需要按参数替换表单键（如 min_speakers/max_speakers）
        fields = {ctx.render(str(k)): ctx.render(str(v)) for k, v in (multipart.get("fields") or {}).items()}
        files: dict[str, tuple[str, str, bytes]] = {}
        for name, spec in (multipart.get("file") or {}).items():
            fixture = _materialize(spec)
            if not fixture.is_file():
                raise CaseError(f"fixture 不存在: {fixture}")
            files[name] = (
                spec["filename"] if "filename" in spec else (spec.get("fixture") or "payload.bin"),
                spec.get("content_type", "application/octet-stream"),
                fixture.read_bytes(),
            )
        body, content_type = build_multipart(fields, files, [tuple(p) for p in (multipart.get("repeat") or [])])
        headers["Content-Type"] = content_type
    elif req.get("json") is not None:
        spec = req["json"]
        # 字符串表示「已渲染好的 JSON 文本」（variants 代入常用），否则按对象序列化
        body = (spec if isinstance(spec, str) else json.dumps(spec)).encode()
        headers["Content-Type"] = "application/json"

    return req["method"], url, headers, body


def _validate_expect_keys(case: dict) -> None:
    """拒绝未知的 expect 键。

    这条检查是补上一个真实踩到的坑：写了 `expect.body` 而不是 `expect.json`，
    运行器把不认识的键静默跳过，用例「通过」——和真通过一模一样。断言写错必须报错。
    """
    for name in ("expect", "expect_after"):
        block = case.get(name)
        if not isinstance(block, dict):
            continue
        unknown = set(block) - EXPECT_KEYS
        if unknown:
            raise CaseError(
                f"{case['id']}: {name} 里有未知键 {sorted(unknown)}；"
                f"允许的是 {sorted(EXPECT_KEYS)}（写错的断言会静默通过）"
            )


def run_case(case: dict, ctx: Context, args) -> dict:
    _validate_expect_keys(case)
    started = time.time()
    problems: list[str] = []
    statuses: list[int] = []
    details: list[str] = []

    if case.get("mutates") and not args.allow_mutate:
        return {
            "id": case["id"], "title": case.get("title", ""), "skipped": True,
            "problems": ["mutates=true，需要 --allow-mutate"], "elapsed_s": 0.0,
        }

    if "request" in case and case["request"].get("auth") == "disabled" and not args.token_disabled:
        return {
            "id": case["id"], "title": case.get("title", ""), "skipped": True,
            "problems": ["需要被禁用客户端的 token（--disabled-token-file / STT_HUB_TOKEN_DISABLED）"],
            "elapsed_s": 0.0,
        }

    if "request" in case and case["request"].get("auth") == "second" and not args.token2:
        # 没有第二个 token 就没有反例：这类用例测不了，记 SKIP 而不是 FAIL，
        # 理由和补救都印出来（--token2-file）。
        return {
            "id": case["id"], "title": case.get("title", ""), "skipped": True,
            "problems": ["需要第二个客户端 token（--token2-file / STT_HUB_TOKEN_SECOND）"], "elapsed_s": 0.0,
        }

    if "request" in case:
        method, url, headers, body = build_request(
            case, ctx, args.base_url, args.token, args.token2, args.token_disabled
        )
        status, _hdrs, raw = http_request(method, url, headers, body, float(case.get("timeout_seconds", args.timeout)))
        statuses.append(status)
        raw_text = raw.decode("utf-8", "replace") if raw else ""
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = None

        # capture 先于断言执行：允许 case 用本次响应里的值做自校验
        #（例如「本页元素不该出现在下一页」需要先拿到本页的 id）
        for var, path in (case.get("capture") or {}).items():
            if path == "$sha256":
                ctx.vars[var] = hashlib.sha256(raw).hexdigest()
                details.append(f"capture {var}=sha256:{ctx.vars[var][:12]}")
                continue
            value = dig(parsed, path) if parsed is not None else MISSING
            if value is MISSING or value is None:
                problems.append(f"capture: 取不到 {path}（无法记录变量 {var}）")
            else:
                ctx.vars[var] = str(value)
                details.append(f"capture {var}={value}")

        expect = case.get("expect") or {}
        if "status" in expect and status != expect["status"]:
            problems.append(f"$status: 期望 {expect['status']}，实际 {status}")
        if "status_in" in expect and status not in expect["status_in"]:
            problems.append(f"$status: 期望属于 {expect['status_in']}，实际 {status}")
        if expect.get("validate_error_envelope"):
            check_error_envelope(parsed, ctx, problems)
        if "json" in expect:
            if parsed is None:
                head = raw_text[:80].replace("\n", "\\n")
                problems.append(f"$: 期望 JSON 响应，实际无法解析：{head!r}")
            else:
                check_json(parsed, expect["json"], ctx, problems)
        if "text" in expect:
            # 非 JSON 产物（txt/srt/text 响应）用同一套算子断言字符串
            check(raw_text, expect["text"], ctx, "$text", problems)
        if "body_sha256_equals_var" in expect:
            # 跨入口字节一致性：/result 与 /artifact/json 必须逐字节相同
            var = expect["body_sha256_equals_var"]
            if var not in ctx.vars:
                raise CaseError(f"body_sha256_equals_var 引用了未捕获的变量 {var}")
            actual = hashlib.sha256(raw).hexdigest()
            if actual != ctx.vars[var]:
                problems.append(f"$body_sha256: 期望 == {ctx.vars[var]}（变量 {var}），实际 {actual}")
        if "has_keys" in expect:
            # 根对象必须带齐这些键。此前这个键被静默忽略，「必填键齐全」那一半
            # 从来没被检查过——用例标题说了，运行器没做。
            check(parsed if parsed is not None else MISSING,
                  {"has_keys": expect["has_keys"]}, ctx, "$", problems)
        if "headers" in expect:
            actual_headers = {name.lower(): value for name, value in _hdrs.items()}
            for hname, hassert in expect["headers"].items():
                check(
                    actual_headers.get(hname.lower(), MISSING),
                    hassert,
                    ctx,
                    f"header:{hname}",
                    problems,
                )

        details.append(f"{method} {case['request']['path']} -> {status}")

    elif "poll" in case:
        poll = case["poll"]
        path_tpl = poll["path"]
        deadline = time.time() + float(poll.get("timeout_s", 120))
        interval = float(poll.get("interval_s", 2))
        last = None
        last_status = None
        while time.time() < deadline:
            path = ctx.render(path_tpl)
            headers = {"Authorization": f"Bearer {args.token}"} if args.token else {}
            last_status, _h, raw = http_request(poll.get("method", "GET"), args.base_url.rstrip("/") + path,
                                                headers, None, args.timeout)
            try:
                parsed = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                parsed = None
            last = parsed
            probe: list[str] = []
            check_json(parsed, poll.get("until") or {}, ctx, probe)
            if not probe:
                break
            time.sleep(interval)
        statuses.append(last_status or 0)
        final: list[str] = []
        check_json(last, poll.get("until") or {}, ctx, final)
        if final:
            problems.append(f"轮询超时（{poll.get('timeout_s')}s）仍未满足条件: {final[0]}")
        for var, path in (case.get("capture") or {}).items():
            value = dig(last, path) if last is not None else MISSING
            if value is MISSING or value is None:
                problems.append(f"capture: 取不到 {path}")
            else:
                ctx.vars[var] = str(value)
        after = case.get("expect_after") or {}
        if "status" in after and last_status != after["status"]:
            problems.append(f"$status: 期望 {after['status']}，实际 {last_status}")
        if "json" in after:
            check_json(last, after["json"], ctx, problems)
        details.append(f"poll {path_tpl} -> {last_status}")
    else:
        raise CaseError(f"case {case['id']} 既没有 request 也没有 poll")

    return {
        "id": case["id"],
        "title": case.get("title", ""),
        "skipped": False,
        "problems": problems,
        "elapsed_s": round(time.time() - started, 2),
        "details": details,
        "status": statuses[0] if statuses else None,
        "known_defect": case.get("known_defect"),
        "known": bool(case.get("known_defect")) and bool(problems),
    }


def expand_variants(raw_cases: list[dict]) -> list[dict]:
    """把 ``variants`` 展开成独立 case：{fmt: [a,b]} × {g: [x,y]} → 4 条。

    展开发生在加载期，所以运行器、报告、`--only` 看到的都是普通 case，
    不需要在运行时理解循环。id 形如 ``base[fmt=srt]``，稳定且可读。
    """
    out: list[dict] = []
    for case in raw_cases:
        variants = case.pop("variants", None)
        if not variants:
            out.append(case)
            continue
        if isinstance(variants, list):
            # 组合列表形式：每项是一组取值，用于「多字段必须配对」的场景
            # 例如 artifact=json 必须配 application/json，笛卡尔积会配错。
            rows = [dict(row) for row in variants]
        else:
            rows = [{}]
            for key, values in variants.items():
                rows = [dict(row, **{key: value}) for row in rows for value in values]
        for row in rows:
            suffix = ",".join(f"{k}={_suffix_value(v)}" for k, v in row.items())
            clone = json.loads(json.dumps(case))
            clone["id"] = f"{case['id']}[{suffix}]"
            clone["title"] = f"{case.get('title', '')}（{suffix}）"
            for key, value in row.items():
                clone = _substitute(clone, "{{" + key + "}}", _render_value(value))
            out.append(clone)
    return out


def _suffix_value(value) -> str:
    """变体在 case id 里的显示形式：标量直出，结构化取值用短哈希。"""
    if isinstance(value, str):
        return value if len(value) <= 40 else value[:37] + "..."
    return "#" + hashlib.sha1(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:8]


def _render_value(value) -> str:
    """变体取值转成可代入的文本：字符串原样，其余按 JSON 序列化。"""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def _substitute(node, needle: str, value: str):
    if isinstance(node, str):
        return node.replace(needle, value)
    if isinstance(node, list):
        return [_substitute(item, needle, value) for item in node]
    if isinstance(node, dict):
        # 键也要代入：variants 需要按参数替换表单字段名
        return {
            _substitute(k, needle, value): _substitute(v, needle, value)
            for k, v in node.items()
        }
    return node


def group_ids(dep: str, cases: list[dict]) -> list[str]:
    """依赖名匹配：精确 id，或某个 variants 基名的全部展开。"""
    return [c["id"] for c in cases if c["id"] == dep or c["id"].startswith(dep + "[")]


def base_id(case_id: str) -> str:
    """把变体 id 归回声明 id：``x[v=1]`` -> ``x``。

    profile 的跳过清单按声明 id 写，变体自动跟随——否则每加一个变体都要回来改环境清单。
    """
    return case_id.split("[", 1)[0]


def load_profile_skips(name: str | None) -> dict[str, dict]:
    """读 ``spec/profiles.json``，返回 ``{case_id: {reason, remedy}}``。

    profile 是"这个环境缺什么"的机器可读声明。它必须同时带原因和补救条件：
    没有补救条件的跳过，等于永久不测。
    """
    if not name:
        return {}
    path = Path(__file__).resolve().parent / "spec" / "profiles.json"
    doc = json.loads(path.read_text(encoding="utf-8-sig"))
    for profile in doc.get("profiles", []):
        if profile.get("name") != name:
            continue
        skips: dict[str, dict] = {}
        for item in profile.get("skip", []):
            for key in ("case", "reason", "remedy"):
                if not item.get(key):
                    raise CaseError(f"profile {name} 的跳过项缺 {key}: {item}")
            skips[item["case"]] = {"reason": item["reason"], "remedy": item["remedy"]}
        return skips
    raise CaseError(f"未定义的环境画像: {name}")


def order_by_deps(cases: list[dict]) -> tuple[list[dict], list[str]]:
    """按 depends_on 拓扑排序；返回 (有序 case, 问题列表)。

    声明了依赖但不存在、或存在环，都直接报错而不是静默按文件名顺序跑——
    顺序依赖一旦隐性化，跑单条 case 时的失败就会变成「变量未定义」这种假象。
    """
    problems: list[str] = []
    known = {c["id"] for c in cases}
    for case in cases:
        for dep in case.get("depends_on") or []:
            if not group_ids(dep, cases):
                problems.append(f"{case['id']}: depends_on 指向不存在的 case {dep!r}")
    if problems:
        return cases, problems

    ordered: list[dict] = []
    emitted: set[str] = set()
    remaining = list(cases)
    while remaining:
        progressed = False
        for case in list(remaining):
            deps = case.get("depends_on") or []
            ready = all(set(group_ids(d, cases)) <= emitted for d in deps)
            if ready:
                ordered.append(case)
                emitted.add(case["id"])
                remaining.remove(case)
                progressed = True
        if not progressed:
            stalled = [c["id"] for c in remaining]
            problems.append(f"依赖成环或无解，剩余: {stalled}")
            return ordered + remaining, problems
    return ordered, problems


def main() -> int:
    ap = argparse.ArgumentParser(description="stt-hub 一致性套件（黑盒）")
    ap.add_argument("--base-url", default="http://127.0.0.1:8188")
    ap.add_argument("--token-file", help="客户端 token 文件（不打印内容）")
    ap.add_argument("--token-env", default="STT_HUB_TOKEN")
    ap.add_argument("--token2-file", help="第二个客户端 token 文件（租户隔离用例用）")
    ap.add_argument("--token2-env", default="STT_HUB_TOKEN_SECOND")
    ap.add_argument("--disabled-token-file", help="被禁用客户端的 token 文件（403 用例用）")
    ap.add_argument("--disabled-token-env", default="STT_HUB_TOKEN_DISABLED")
    ap.add_argument("--cases", default=str(ROOT / "cases"))
    ap.add_argument("--only", help="只跑 id 包含该子串的 case")
    ap.add_argument("--allow-mutate", action="store_true", help="允许创建/取消任务")
    ap.add_argument(
        "--profile",
        help="环境画像（spec/profiles.json）：该环境不具备的前置条件逐条写明，命中的用例记为 SKIP 而不是 FAIL",
    )
    ap.add_argument("--list", action="store_true", help="列出 case 后退出")
    ap.add_argument("--json-out", help="把结果写到该 JSON 文件")
    ap.add_argument("--timeout", type=float, default=30.0)
    args = ap.parse_args()

    ctx = Context(
        states=json.loads((ROOT / "spec" / "states.json").read_text("utf-8-sig")),
        errors=json.loads((ROOT / "spec" / "errors.json").read_text("utf-8-sig")),
        shapes=json.loads((ROOT / "spec" / "shapes.json").read_text("utf-8-sig")),
        result_schema=json.loads((ROOT / "spec" / "result.schema.json").read_text("utf-8-sig")),
    )

    token = None
    if args.token_file:
        token = Path(args.token_file).read_text("utf-8-sig").strip()
    elif args.token_env:
        import os

        token = os.environ.get(args.token_env, "").strip() or None
    args.token = token

    token2 = None
    if args.token2_file:
        token2 = Path(args.token2_file).read_text("utf-8-sig").strip()
    elif args.token2_env:
        import os

        token2 = os.environ.get(args.token2_env, "").strip() or None
    args.token2 = token2

    token_disabled = None
    if args.disabled_token_file:
        token_disabled = Path(args.disabled_token_file).read_text("utf-8-sig").strip()
    elif args.disabled_token_env:
        import os

        token_disabled = os.environ.get(args.disabled_token_env, "").strip() or None
    args.token_disabled = token_disabled

    ctx.vars["idem_key"] = "conf-" + uuid.uuid4().hex
    # 每个批次一个独立 key：共用一个 key 会让跨批次的用例互相 409
    ctx.vars["idem_key_openai"] = "conf-openai-" + uuid.uuid4().hex
    # 跨租户幂等用例专用：两个 client 用同一个 key 必须各建各的任务
    ctx.vars["idem_scope_key"] = "conf-scope-" + uuid.uuid4().hex
    ctx.vars["run_id"] = uuid.uuid4().hex[:12]

    case_files = sorted(Path(args.cases).glob("*.json"))
    raw_cases: list[dict] = []
    for cf in case_files:
        raw_cases.extend(json.loads(cf.read_text("utf-8-sig")))
    cases = expand_variants(raw_cases)

    if args.only:
        picked = [c for c in cases if args.only in c["id"]]
        # --only 自动带上传递依赖，否则单跑一条只会在模板变量处报假错
        keep = {c["id"]: c for c in picked}
        frontier = [c for c in picked]
        while frontier:
            case = frontier.pop()
            for dep in case.get("depends_on") or []:
                for cid in group_ids(dep, cases):
                    if cid not in keep:
                        keep[cid] = next(c for c in cases if c["id"] == cid)
                        frontier.append(keep[cid])
        cases = [c for c in cases if c["id"] in keep]

    profile_skips = load_profile_skips(args.profile)

    cases, order_problems = order_by_deps(cases)
    if order_problems:
        for p in order_problems:
            print(f"配置错误: {p}")
        return 2

    if args.list:
        for c in cases:
            flag = "M" if c.get("mutates") else "-"
            deps = f"  <- {','.join(c['depends_on'])}" if c.get("depends_on") else ""
            print(f"[{flag}] {c['id']:<40} {c.get('title', '')}{deps}")
        return 0

    results = []
    passed_ids: set[str] = set()
    failed_groups: set[str] = set()
    failures = 0
    known = 0
    xpass = 0
    for case in cases:
        env_skip = profile_skips.get(base_id(case["id"]))
        if env_skip:
            # 环境画像说明这条用例在这个环境里测不了。原因与补救条件来自
            # spec/profiles.json，逐条打印——跳过的理由必须能被读到，否则
            # 它和"通过"没区别。
            res = {"id": case["id"], "title": case.get("title", ""), "skipped": True,
                   "problems": [f"环境不具备: {env_skip['reason']}"], "elapsed_s": 0.0,
                   "remedy": env_skip.get("remedy", "")}
            results.append(res)
            print(f"SKIP {res['id']}  （{env_skip['reason']}；补救: {env_skip.get('remedy', '')}）")
            continue
        blocked = [d for d in (case.get("depends_on") or [])
                   if not set(group_ids(d, cases)) <= passed_ids]
        if blocked:
            res = {"id": case["id"], "title": case.get("title", ""), "skipped": True,
                   "problems": [f"依赖未通过: {', '.join(blocked)}"], "elapsed_s": 0.0}
            results.append(res)
            for d in blocked:
                failed_groups.add(d)
        else:
            try:
                res = run_case(case, ctx, args)
            except CaseError as exc:
                res = {"id": case["id"], "title": case.get("title", ""), "skipped": False,
                       "problems": [f"无法执行: {exc}"], "elapsed_s": 0.0, "details": []}
            results.append(res)
            if not res.get("skipped") and not res["problems"]:
                passed_ids.add(case["id"])

        if res.get("skipped"):
            print(f"SKIP {res['id']}  ({res['problems'][0] if res['problems'] else ''})")
        elif res.get("known"):
            known += 1
            print(f"KNOWN {res['id']}  （已知缺陷：{res['known_defect']}）")
            for p in res["problems"]:
                print(f"     - {p}")
        elif res["problems"]:
            failures += 1
            print(f"FAIL {res['id']}  {res.get('title', '')}")
            for p in res["problems"]:
                print(f"     - {p}")
        elif res.get("known_defect"):
            # 标记了 known_defect 却通过了：说明缺陷已修，标记该撤
            xpass += 1
            print(f"XPASS {res['id']}  （已知缺陷已不复现，请移除 known_defect 标记）")
        else:
            print(f"PASS {res['id']}  ({res['elapsed_s']}s)")

    total = len([r for r in results if not r.get("skipped")])
    print(f"\n合计 {total} 条，通过 {total - failures - known}，失败 {failures}，"
          f"已知缺陷 {known}，跳过 {len(results) - total}" + (f"，缺陷已修 {xpass}" if xpass else ""))

    # 收尾：把本次创建过的任务都取消掉（不止 job_id），减少被测环境里的残留
    if args.allow_mutate and token:
        for value in {v for v in ctx.vars.values() if re.fullmatch(r"tr_[0-9a-f]{32}", str(v))}:
            try:
                http_request("POST", args.base_url.rstrip("/") + f"/v1/transcriptions/{value}/cancel",
                             {"Authorization": f"Bearer {token}"}, None, args.timeout)
            except Exception:  # noqa: BLE001 - 清理是尽力而为
                pass

    if args.json_out:
        Path(args.json_out).write_text(json.dumps({"base_url": args.base_url, "results": results},
                                                  ensure_ascii=False, indent=2), encoding="utf-8")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
