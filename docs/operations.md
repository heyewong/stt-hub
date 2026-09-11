# stt-hub 运维与联调验收清单

本文描述当前 PoC 与后续产品化的运维边界。`stt-hub` 是运行在 Gen8 Linux
上的 Gen8 facade：负责 northbound API、SQLite durable job/idempotency/status、
source adapter、结果定位与规范化。Nyralei API、Kafka 和 Windows RTX 4070
Worker 是执行面；不要在 facade 中复制一套 Worker 调度协议。

命令中的 `<...>` 是部署者需要替换的值。真实 token、预签名 URL、音频内容和
完整 transcript 不得写入日志、工单或截图。

## 1. 部署边界

```text
客户端 / PlugScribe / Barn
          │ northbound API
          ▼
Gen8 Linux: stt-hub facade + SQLite + source adapter
          │ server-side Nyralei API client
          ▼
Nyralei API ── Kafka ── Windows / RTX 4070 Nyralei Worker
                              │
                              ▼
                    WhisperX / alignment / diarization

NAS / Garage: audio and result objects, accessed through approved references
```

`stt-hub` 不拥有 Worker 注册、claim、heartbeat、lease、进度回报或推理结果
写入协议；这些属于 Nyralei 执行面。客户端只访问 facade 的 northbound API，
不访问 SQLite、Kafka、Worker 本地路径或 Garage 内部路径。

PoC Gate A 已完成：单 Worker、并发 1 的真实 alignment/diarization 路径已跑通。
Garage 条件 claim 与 stale-ETag fencing 尚未通过，因此多 Worker 仍是阻断项。
`src/stt_hub/worker`、`src/stt_hub/backends/whisperx` 和旧 server 调度逻辑
是 Gate A 前 prototype，不是 M1 authoritative implementation，待 WP0 隔离或
替换。`poc/patches/` 中的兼容补丁是可回滚的例外记录。

## 2. 发布前检查

### Gen8 facade

- [ ] 固定 facade 与 Nyrale API client 的版本；记录对应 Nyrale API/Kafka/Worker
      版本或 digest。
- [ ] SQLite、临时上传目录和结果定位元数据位于持久卷，并有备份与剩余空间检查。
- [ ] 只通过 secret store 或环境变量注入 client credential、Nyrale credential、
      proxy 和 source-store credential；不写入仓库、镜像层或普通日志。
- [ ] 配置 HTTPS 或可信私有网络；限制上传大小、结果保留期和请求超时。
- [ ] 确认 northbound `/v1/*` 可达，facade 能访问 Nyrale API 与允许的 source URL。
- [ ] 日志不包含 Authorization、token、请求 body、音频路径中的隐私信息或预签名 URL。

### Nyrale 执行面与 4070 Worker

- [ ] Nyrale API、Kafka topic、consumer/重试策略和 DLQ 健康。
- [ ] NVIDIA 驱动、CUDA/Torch/WhisperX、alignment/diarization 依赖与固定版本匹配。
- [ ] 模型、Hugging Face credential、代理和 cache 目录由 secret/config 注入，且磁盘
      空间足够；gated model 访问成功后不在日志打印 credential。
- [ ] Worker readiness、GPU/VRAM、模型 preload 与并发配置可观察；PoC 初始并发为 1。
- [ ] Worker 日志只记录脱敏 job/upstream ID、stage、耗时和错误类别，不打印完整正文。

### Garage

- [ ] 音频、结果和临时对象使用隔离 bucket/prefix 与最小权限。
- [ ] 在允许第二个 Worker 之前，必须通过条件 claim 与 stale-ETag fencing 的并发测试。
- [ ] 未通过 fencing 时保持单 Worker，并把 scale-out 标为 blocked；不得用 facade lease
      或本地 SQLite 锁伪装成跨 Worker fencing。

## 3. M1 离线验收：fake Nyralei server

M1 的替身是隔离的 fake Nyralei HTTP server，不是 fake `stt-hub` Worker。它只模拟
Nyralei API 的 accepted/processing/completed/failed/timeout/5xx/坏结果等响应，测试
facade 的 northbound contract，不执行 CUDA 或 WhisperX。

- [ ] `POST /v1/transcriptions` 经过 client auth 后返回 `202` 与 job resource。
- [ ] 相同 client 身份与 Idempotency-Key 重试返回同一 facade job，不产生第二个上游提交。
- [ ] 相同 key、不同请求体返回稳定的 idempotency conflict。
- [ ] facade 将 upstream request ID、状态、错误和 result locator 持久化到 SQLite；重启后
      仍可读、可轮询、可取消（若上游支持）。
- [ ] URL/object source adapter 的超时、不可达和大小限制映射为稳定 error envelope。
- [ ] fake Nyrale 返回嵌套 `verbose_json` 时，facade 规范化 text/segments/word_segments/
      speakers；不把缺失的 word timing 伪造成存在，且 M1 对 char granularity 返回
      `unsupported_option`。

## 4. 真实 4070 PoC 验收

只使用已授权、可公开用于测试的音频，并保存脱敏证据。提交应经过 Nyrale API，不能
绕过 Nyrale 直接调用旧 `stt-hub` Worker 路径。

- [ ] 记录 facade job ID、upstream request ID、Nyrale stage 状态和总耗时，不记录正文。
- [ ] Worker 观测到 S3/audio/transcribe/align/diarize/done 阶段、GPU 峰值/显存和错误类别。
- [ ] 检查结果的真实嵌套结构：`segments.segments`、`segments.word_segments` 与 speaker
      turns；不要把外层 `segments` object 误判为 segment 数组。
- [ ] M1 不接受 char 作为公开 `timestamp_granularities[]` 值；M2 只有在小 fork 暴露/配置
      `return_char_alignments` 后，才通过独立 contract/golden 验证声明 character timing。
- [ ] 结果规范化后的 text、segment/word/speaker 字段与上游结构一致；不以空字段宣称质量通过。
- [ ] 失败时区分 auth、network、compatibility、model/cache、OOM 与上游业务错误。

PoC 已验证单 Worker 并发 1；alignment/diarization 的 preload/cache 复用、stage 耗时与
ready 状态应随版本记录。真实音频证据必须脱敏，不能提交 transcript 正文。

## 5. 重启、重试与故障恢复

### Facade

- [ ] facade 重启后 SQLite 中的 job、idempotency、upstream ID、状态和 result locator 保留。
- [ ] 同一 Idempotency-Key 在重启后仍返回同一 job，不重复提交上游推理。
- [ ] Nyralei 不可达时返回 `upstream_unavailable`/`upstream_timeout` 等稳定、可重试错误；
      不在 facade 内创建第二套队列或 lease。
- [ ] facade 只接受来自 Nyralei 的状态/result 更新，并拒绝过时或无法关联的上游响应。

### Nyralei / Kafka / Worker

- [ ] Kafka consumer 重启后的 redelivery、retry 和 DLQ 行为由 Nyralei runbook 验证。
- [ ] Worker 失联、模型加载失败、OOM、上游超时均有可诊断的 Nyralei 状态与错误类别。
- [ ] Worker 重启后 readiness、模型 preload 和 GPU 指标恢复；不需要清空 facade SQLite。
- [ ] Garage fencing 未通过前，不以增加第二个 Worker 作为恢复手段。

## 6. 客户端联调

PlugScribe、Barn 和其他客户端只依赖 facade northbound API。

- [ ] 客户端持久化 facade job ID 与稳定 Idempotency-Key，可从 queued/processing/failed/
      completed 恢复轮询。
- [ ] 客户端不访问 facade SQLite、Nyrale Kafka、Worker 本地路径或 Garage 内部路径。
- [ ] completed result 映射为客户端 canonical transcript；只有存在真实定位信息时才声明
      word/speaker alignment；character alignment 遵循 M2 fork 的 contract/golden gate。
- [ ] facade 暂时不可达时，客户端保留本地原件，不忙循环提交或重复推理。
- [ ] Barn bridge 以 source reference 和 producer provenance 回写，不在 Barn Core 加入 queue、
      lease 或 AI Worker。

## 7. 证据与安全

每次发布至少保留以下脱敏证据：

- [ ] facade、Nyrale API client、Kafka/Worker 的版本或 digest。
- [ ] 隔离环境类型、job/upstream ID、状态变化和错误类别；token、音频、完整 URL 与正文脱敏。
- [ ] 幂等重试、上游超时/失败、facade 重启、Kafka redelivery 和 Worker recovery 摘要。
- [ ] result schema 校验与 hash，而不是完整敏感文本。
- [ ] GPU/模型/cache/preload 摘要、stage 耗时、VRAM 峰值和 readiness 结果。
- [ ] Garage claim/fencing 测试结论；若失败，明确标记 multi-worker blocked。

不得把“facade API 可用”表述为“RTX 4070 WhisperX 质量已通过”，也不得把 fake
Nyralei server 的 contract 测试当作真实模型质量或 GPU 联调证据。

## 8. 常见故障定位

| 现象 | 优先检查 |
|---|---|
| northbound 返回 401/403 | client credential、Authorization scope、facade 配置 |
| 重试创建第二个 job | client identity、Idempotency-Key、SQLite 事务与 upstream request mapping |
| facade 长时间 processing | Nyralei upstream status、Kafka consumer、Worker readiness；不要查内部 facade lease |
| Nyralei 不可达/超时 | server-side credential、proxy、DNS/TLS、timeout 与 retry policy |
| Worker not ready | CUDA/Torch/模型 cache/HF 权限、GPU/VRAM、Nyralei Worker 日志 |
| 结果缺 word/speaker/char timing | M1 char 请求应为 `unsupported_option`；M2 检查 fork 的 `return_char_alignments` contract/golden、上游 nested result 与 alignment stage；不要补造字段 |
| 第二个 Worker 争抢同一对象 | Garage 条件 claim/stale-ETag fencing；在修复前保持单 Worker |
| facade 有 job 无 result locator | upstream result 状态、SQLite durable write、source/result object 权限 |
