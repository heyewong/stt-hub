# Public API v1：兼容冻结

规范：[PRD](program/prd.md)、[contracts C01](program/contracts.md)。
J0捕获当前实现/测试基线，J1写兼容表与schema；OpenAPI验证规范，不能覆盖规范。
旧docs/api与旧M1样例冲突的地方不沿用；from-url使用source对象，不是source_url字段。

## 路由

```text
POST /v1/transcriptions                       multipart file + options
POST /v1/transcriptions/from-url              JSON source.type=url, source.url
POST /v1/transcriptions/from-object           JSON source.type=garage, bucket/key/version_id
GET  /v1/transcriptions/{job_id}
GET  /v1/transcriptions?status=queued&limit=50&cursor=...
POST /v1/transcriptions/{job_id}/cancel
GET  /v1/transcriptions/{job_id}/result
GET  /v1/transcriptions/{job_id}/artifact/{json|txt|srt}
POST /v1/audio/transcriptions                 OpenAI-compatible async subset
POST /v1/speech_to_text                       MiniMax-style sync compatibility profile (J10)
```

Bearer client auth；owner scope；Idempotency-Key相同fingerprint返回同一Job，否则409。
创建202不等GPU，input在202前durable；无key允许新Job但无重试去重保证。
options：model/language/diarize/min_speakers/max_speakers/metadata；
OpenAI-shaped 入口默认返回 `202` canonical Job；它接受
`json/verbose_json/text/srt` artifact preference 与 segment/word alignment 请求，char 返回
`400 unsupported_option`。默认模式下 `response_format` 不改变 HTTP 响应为 transcript，
因此不是 OpenAI SDK 的同步 drop-in。

显式设置 `STT_OPENAI_SYNC_MODE=sync` 后，该入口等待已接受 canonical Job 的终态并返回
受控同步 profile：`json`（`{"text": ...}`）、`text`、`srt`、`verbose_json`。等待上限由
`STT_OPENAI_SYNC_TIMEOUT_SECONDS` 控制；超时或 Worker/broker 不可用返回可重试错误并带
`X-STT-Job-ID`，不取消已接受 Job。`STT_OPENAI_SYNC_MODE` 未设置时保持冻结的 `202`
语义；`STT_OPENAI_SYNC_ENABLED=true` 仍表示旧版显式拒绝。canonical result 已硬切换到 v2：
`segments[].words[]` 携带真实的词级 timing 与（diarize 时）word speaker；不再接受 v1。
`timestamp_granularities[]=word` 会要求 Worker 具备 `word_timestamps` 能力；没有对齐能力的
Worker 在 begin 阶段按 `unsupported_option` 拒绝，不静默退回 segment-only 结果。

ADR-0004 把首个真实 consumer profile 排入 J10：MiniMax 风格同步
`POST /v1/speech_to_text`，优先服务 PlugScribe 的 `verbose_json + timestamp_level=sentence +
stream=false` 请求。本轮实现作为冻结 Alpha 之后的 J10 增量候选交付；它不回填或修改冻结
Alpha 的历史验收结论。

状态queued/submitting/processing/completed/failed/cancelled；终态不可逆。
再次执行必须新key/newJob，不新增原Job retry API。
保留稳定result locator与schema_version/provenance，缺timing不伪造。
error envelope：error.code/message/retryable/request_id，message为安全摘要。
旧upstream等字段兼容处理在J1明确，不泄露broker/Worker地址、token或源URL。

internal Worker/operator API是独立权限域，非客户端契约；J1固定protocol-v1。
面板只读，operator权限受控；客户端不得访问SQLite、NATS、Worker本地路径或内部取源授权。

`segments[].speaker` 是 diarization label，不代表已验证的真实人物身份；speaker identification
与声纹 enrolment 不在 public v1。

## Canonical result v2

`GET /v1/transcriptions/{job_id}/result` 与 JSON artifact 返回规范化文档：

- 顶层字段：`text`、`language`、`segments`、`alignment_precision`、`backend`、`model`、
  `schema_version`。`schema_version` 固定为 `"2"`；v1 文档不再被接受。
- segment：`text`、可选 `start`/`end`（有限数字或缺失/null，未知 timing 不补 0）、
  `speaker`（string 或 null）、可选 `words`。
- word：必填 `text`/`start`/`end`（start/end 为有限数字），可选 `speaker`。word speaker
  只在 diarization 真正发生时出现；没有完整时轴的 word 不进入 v2 words。
- `alignment_precision`：`none`/`segment`/`word`。有带完整 start/end 的 word 时必须是 `word`；
  `word` 精度必须至少有一个带完整 start/end 的 word，不能只凭内部跑过对齐就宣称。
- 词级输出是真实 capability 的结果：`segments[].words[]` 仅在 Worker 实际产出词级 timing 时
  存在；`/v1/speech_to_text` 的 segments 也会透传可用的 `words[]`。

## J10 MiniMax-style 同步 profile

`POST /v1/speech_to_text` 是 PlugScribe 当前请求的受控兼容入口，不是完整的 OpenAI 或
MiniMax drop-in。它接受 multipart `file`、`model`、可选 `language`、`diarize`、
`min_speakers`、`max_speakers`、`metadata`，以及兼容字段
`response_format=verbose_json`、`timestamp_level=sentence`、`stream=false`。
省略 `diarize` 时 profile 默认请求匿名 diarization；显式 `false` 可关闭 speaker label。

成功时在同步等待上限内返回 `200`，响应至少包含 `text`、`language`、`duration`、
`segments[{id,text,start,end,speaker}]` 与 `n_speakers`；canonical 结果带词级数据时，
每个 segment 还会带可选的 `words[]`。缺失 timing 与 speaker 使用 `null`；
没有可用 segment 结束时间时 `duration` 为 `null`，不会猜测音频长度。speaker 是匿名
diarization label，不是真实身份；`n_speakers` 只统计非空、去重后的 label。

`stream=true`、`response_format` 非 `verbose_json`、`timestamp_level` 非 `sentence`（包括
word/char）和未知字段均稳定返回 4xx，不静默降级。SRT 仍通过 canonical artifact 路径
读取，不属于此同步 response profile。失败返回统一 facade error envelope；Worker/broker
不可用返回可重试的 `upstream_unavailable`，等待超时返回可重试的 `upstream_timeout`，并在
`X-STT-Job-ID` 提供已接受 Job 的安全 ID。超时或客户端断开不会取消该 Job。

示例：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/speech_to_text \
  -H 'Authorization: Bearer <client-token>' \
  -H 'Idempotency-Key: recording-20260915-001' \
  -F 'file=@sample.wav' -F 'model=whisperx-large-v3' \
  -F 'response_format=verbose_json' -F 'timestamp_level=sentence' -F 'stream=false'
```

此入口与 `/v1/transcriptions` 共享同一 canonical Job/attempt/result 事实、幂等、容量、
source 安全和 owner scope；`/v1/audio/transcriptions` 仍是返回 `202` Job 的异步子集。
