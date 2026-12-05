"""日志卫生契约：日志里不许出现 token、URL、原始文件名。

这条契约原先挂在「黑盒不可达」那一栏——契约套件是个纯 HTTP 客户端，看不到服务端
日志，所以 8 条 `logs` 类候选一直没变成判据。这里换一条路：**不在黑盒侧看，而在
进程内看**。用例把真实的 logging 记录全量捕获下来（不是 mock，是应用自己写出来的
那条线），再断言敏感材料一个都没出现。

判据分两半，缺一不可：

1. **不许有**：token 字面量、原始文件名、URL（含 query 里的秘密）、存储根路径，
   在捕获到的全部日志文本里都找不到。
2. **不许空**：捕获到的记录数必须大于 0。否则「日志干净」可以靠「一行都没写」
   达成，那是假通过——这类假绿正是这套测试最该防的东西。

刻意不做的事：不假设日志的具体措辞或级别。断言的对象是「敏感材料是否出现」，
不是「有没有写这句日志」，所以正常的日志改动不会让这条契约失效。
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.server.app import create_app

#: 一个不可能与真实数据撞上的 token。断言它在日志里不出现。
TOKEN = "placeholder-log-hygiene-token-2f4c1a"
CLIENT_ID = "client-log-hygiene"

#: 原始文件名里放一个标记，用来证明「原始文件名不进日志」。
FILENAME_MARKER = "PRIVATE-RECORDING-NAME"
FILENAME = f"{FILENAME_MARKER}.wav"

#: URL 里放一个只有服务端能看到的 query 秘密。
URL_HOST = "audio.example.invalid"
URL_QUERY_SECRET = "placeholder-url-query-secret"
SOURCE_URL = f"https://{URL_HOST}/clips/a.wav?access={URL_QUERY_SECRET}"

PAYLOAD = b"RIFF....WAVEfmt " + b"\x00" * 64


def _resolver(host: str, port: int):
    """把 URL 主机解析到公网地址，绕过 SSRF 拒绝分支。

    这个用例要观察的是「日志里有没有 URL」，不是「SSRF 拦不拦」。把它解析成一个
    公网地址，请求才会走到真正的下载路径并且必然失败——失败路径恰恰是最容易把
    URL 打进异常文本的地方。
    """
    import ipaddress

    return [ipaddress.ip_address("93.184.216.34")]


def _settings(tmp_path: Path) -> Settings:
    return Settings(
        client_token=TOKEN,
        client_id=CLIENT_ID,
        db_path=str(tmp_path / "facade.sqlite3"),
        storage_root=str(tmp_path / "storage"),
        nyralei_base_url="http://nyralei.invalid",
        allowed_source_hosts=(URL_HOST,),
        source_resolver=_resolver,
    )


class _Capture(logging.Handler):
    """把每条记录渲染成最终文本——和真正落到 stderr 的那一行一模一样。"""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self.lines.append(self.format(record))
        except Exception:  # pragma: no cover - 格式化失败本身就说明有问题
            self.lines.append(f"<unformattable> {record.msg!r}")


@pytest.fixture()
def captured(tmp_path: Path):
    """应用 + 捕获器。捕获器挂到 root，因为应用的 logger 分散在多个模块。"""
    settings = _settings(tmp_path)

    # 先挂捕获器，再建应用：启动期的配置日志同样属于"日志面"，把 token 打在
    # 启动横幅上是最常见的泄漏方式，晚一步挂就永远抓不到它。
    handler = _Capture()
    handler.setFormatter(logging.Formatter("%(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    previous_level = root.level
    root.setLevel(logging.DEBUG)
    root.addHandler(handler)

    application = create_app(settings)
    application.state.settings = settings

    try:
        yield TestClient(application, raise_server_exceptions=False), handler, settings
    finally:
        root.removeHandler(handler)
        root.setLevel(previous_level)
        application.state.database.close()


def _auth(token: str = TOKEN) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _assert_absent(handler: _Capture, secrets: dict[str, str]) -> None:
    haystack = "\n".join(handler.lines)
    for label, needle in secrets.items():
        assert needle not in haystack, (
            f"{label} 出现在了日志里：{needle!r}\n"
            f"——日志卫生契约要求它不出现。相关行：\n"
            + "\n".join(line for line in handler.lines if needle in line)
        )


def test_a_transcription_upload_never_puts_its_filename_or_token_in_a_log(
    captured,
) -> None:
    client, handler, _ = captured

    response = client.post(
        "/v1/audio/transcriptions",
        headers=_auth(),
        files={"file": (FILENAME, PAYLOAD, "audio/wav")},
        data={"model": "whisperx-large-v3"},
    )
    assert response.status_code == 202, response.text

    # 非空性：这条路径确实写了日志，否则下面的"干净"没有意义。
    assert handler.lines, "这条路径一行日志都没写：日志卫生断言会是空的"

    _assert_absent(handler, {"原始文件名": FILENAME_MARKER, "client token": TOKEN})


def test_a_rejected_credential_never_echoes_the_rejected_token(captured) -> None:
    client, handler, _ = captured

    wrong = "placeholder-rejected-token-9b2e"
    response = client.get("/v1/transcriptions/tr_nonexistent", headers=_auth(wrong))
    # 401 与 404 都是可接受的拒绝面（不同处是拓扑是否暴露），这里只关心
    # 被拒绝的那个 token 不出现在日志里。
    assert response.status_code in (401, 403, 404), response.text

    assert handler.lines, "鉴权失败路径一行日志都没写"
    _assert_absent(
        handler,
        {"被拒绝的 token": wrong, "持有的 client token": TOKEN},
    )


def test_a_url_source_never_puts_the_url_in_a_log(captured) -> None:
    client, handler, _ = captured

    response = client.post(
        "/v1/transcriptions/from-url",
        headers=_auth(),
        json={"url": SOURCE_URL, "model": "whisperx-large-v3"},
    )
    # 这个地址下载一定失败（公网不可达/内容不是音频），但无论 202 还是 4xx，
    # URL 都不许出现在日志里——失败路径才是最常把 URL 打进异常文本的地方。
    assert response.status_code in (202, 400, 422, 502), response.text

    assert handler.lines, "URL 源路径一行日志都没写"
    _assert_absent(
        handler,
        {
            "URL 主机": URL_HOST,
            "URL 的 query 秘密": URL_QUERY_SECRET,
            "完整 URL": SOURCE_URL,
        },
    )


def test_a_validation_failure_never_echoes_the_storage_root(captured, tmp_path) -> None:
    client, handler, settings = captured

    response = client.post(
        "/v1/audio/transcriptions",
        headers=_auth(),
        files={"file": (FILENAME, PAYLOAD, "audio/wav")},
        data={"model": "no-such-model", "diarize": "not-a-boolean"},
    )
    # 任何 4xx 都行：要的是"校验失败路径有没有把存储根打进日志"。
    assert 400 <= response.status_code < 500, response.text

    assert handler.lines, "校验失败路径一行日志都没写"
    _assert_absent(
        handler,
        {
            "存储根": str(settings.storage_root),
            "原始文件名": FILENAME_MARKER,
        },
    )


def test_settings_repr_and_redacted_carry_no_secret(captured) -> None:
    """``repr``/``redacted`` 也是"日志面"：它们会被直接打进日志行。"""
    _, _, settings = captured

    for rendered in (repr(settings), str(settings.redacted())):
        assert TOKEN not in rendered
        assert FILENAME_MARKER not in rendered
