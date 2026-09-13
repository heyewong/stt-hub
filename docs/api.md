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
```

Bearer client auth；owner scope；Idempotency-Key相同fingerprint返回同一Job，否则409。
创建202不等GPU，input在202前durable；无key允许新Job但无重试去重保证。
options：model/language/diarize/min_speakers/max_speakers/metadata；
OpenAI async通过X-STT-Async或response_format=job，支持segment/word与json/verbose_json/text/srt
子集，char返回400 unsupported_option。标准同步wire是后续能力，不默认启用。

状态queued/submitting/processing/completed/failed/cancelled；终态不可逆。
再次执行必须新key/newJob，不新增原Job retry API。
保留稳定result locator与schema_version/provenance，缺timing不伪造。
error envelope：error.code/message/retryable/request_id，message为安全摘要。
旧upstream等字段兼容处理在J1明确，不泄露broker/Worker地址、token或源URL。

internal Worker/operator API是独立权限域，非客户端契约；J1固定protocol-v1。
面板只读，operator权限受控；客户端不得访问SQLite、NATS、Worker本地路径或内部取源授权。
