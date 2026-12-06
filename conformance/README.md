# conformance —— 语言无关的黑盒契约套件

用来回答一个问题：**换一种语言重写 stt-hub，怎么证明它没退化？**

现有 382 条测试都长在 Python 里（132 contracts + 250 e2e），其中 115 条只断言
`stt_hub.contracts` 这个 Python 模块的常量，227 条用 `TestClient` 在进程内打接口。
Rust 实现一条都跑不了。这套件把它们翻译成「谁都跑得了」的两样东西：

- `spec/` —— 契约的**数据**形态（状态机、错误码、结果 schema、标识符形状）
- `cases/` —— 契约的**行为**形态（一个 JSON 一次请求，断言用极小 DSL）

跑法只有一个前提：给一个 `--base-url`。

```bash
python runner.py --base-url http://host:8188 --token-file /path/to/token
python runner.py --base-url … --allow-mutate     # 允许创建/取消任务
python runner.py --list                          # 看有哪些 case
python runner.py --only idempotency              # 只跑匹配的
```

`runner.py` 零依赖（只用标准库），任何语言照着 `cases/*.json` 写个等价运行器即可；
它不 import 被测实现，也不假设实现是 Python。

### 真实 broker lane 探针

HTTP 套件看不到 JetStream 的路由。`lane_probe.py` 用真实 NATS 建两条任务，分别从
GPU/CPU consumer 拉取，验证 subject、`lane` 字段与 `job_id` 都对得上，并确认
ack 后另一条 lane 没有串消息：

```bash
nats-server -js -p 14222 -sd /tmp/nats-lane
STT_RUST_NATS_URL=nats://127.0.0.1:14222 STT_RUST_STORE=sqlite \
  STT_RUST_DB=/tmp/lane/jobs.db STT_RUST_STORAGE=/tmp/lane/storage \
  ./rust-server/target/debug/stt-hub-server

.venv/bin/python conformance/lane_probe.py \
  --nats-url nats://127.0.0.1:14222 \
  --base-url http://127.0.0.1:8288 \
  --client-token-file /tmp/stt-token.txt
```

它需要项目 venv 里的 `nats-py`（与 Worker 同一客户端库），不是零依赖套件的一部分。

## 当前状态：v0.1 垂直切片

| 维度 | 数量 | 说明 |
|---|---|---|
| case | **102 条声明 / 188 条展开** | NAS 部署 177 通过 + 11 跳过（缺第二租户与禁用客户端 token）；本机与 Rust 侧 188/188（2026-11-04） |
| 慢用例 | 1 条（`cases-slow/`，约 35 秒） | 1/1 通过 |
| 已验证实现 | Python（参考实现）与主线 Rust Server（`rust-server/`）——同一套件给出相同结果 |
| spec 文件 | 7 份 | states / errors / result schema / shapes / profiles / dispositions / error reachability |
| 覆盖 | 生命周期主干 + 产物 + 列表分页 + OpenAI 兼容层 + 源类型拒绝语义 + 错误码可达性 | 健康检查、鉴权、创建、幂等、校验错误、终态读取、产物 media type、SRT 结构、不可逆、limit 边界、status 过滤、cursor 往返、response_format/granularity 白名单、artifacts 映射、SSRF 阻断、403/404/405 分界、粒度 wire 变体、偏好不可伪造、选项回显、上传校验、取消幂等、产物同源与字节一致性 |
| 未覆盖 | 有清单无逐条证据 | 227 条候选里 66 条已处置；其余 **161 条只是「推定已覆盖」，没有逐条证据链**（见 `2026-11-04-objective-audit-final.md` §四.2） |

2026-12-07 追加 `087-speech.json`：`/v1/speech_to_text` 的 7 条形状/拒绝用例。
本机 Rust memory 模式实测 183 通过 / 11 跳过 / 1 环境失败（未配置对象存储时的
`from-object` 503，不是行为回归）；带第二租户/禁用 token 的完整三 token 运行仍按
部署环境执行。

**这是格式与判据的验证，不是覆盖率成果。** 188 条 case 的价值在于证明了
「同一套件能脱离 Python 跑」，而不是「契约已验证完了」。

## 一个 case 长什么样

```json
{
  "id": "create-job-upload",
  "title": "multipart 上传创建任务：202 + queued + 源指纹",
  "mutates": true,
  "request": {
    "method": "POST", "path": "/v1/transcriptions", "auth": "client",
    "headers": { "Idempotency-Key": "{{idem_key}}" },
    "multipart": {
      "file": { "file": { "fixture": "tone-1s.wav", "content_type": "audio/wav" } },
      "fields": { "language": "zh", "model": "whisperx-large-v3" }
    }
  },
  "expect": {
    "status": 202,
    "json": { "status": { "enum_from": "states" } }
  },
  "capture": { "job_id": "id" }
}
```

| 字段 | 作用 |
|---|---|
| `id` / `title` | 稳定标识与人话说明；`id` 不要改，它是报告里的对齐键 |
| `mutates` | 会创建或改变服务端状态；不带 `--allow-mutate` 时整条跳过 |
| `depends_on` | 前序 case 的 id；未通过则本条 SKIP 而不是报假错 |
| `variants` | 参数化：`{key: [值…]}` 做笛卡尔积，`[{k:v,…}, …]` 用配对取值 |
| `request` | `method` / `path` / `auth`(`client`\|`none`) / `headers` / `multipart` / `json` |
| `poll` | 轮询代替单次请求：`path` + `until`(断言) + `timeout_s` + `interval_s` |
| `expect` | `status` 或 `status_in`；`json`(路径断言)；`text`(非 JSON 响应)；`validate_error_envelope`；`headers` |
| `expect_after` | 轮询结束后对最后一次响应补断言 |
| `capture` | 把响应里的值存成变量，供后续 case 用 `{{name}}` 引用；`"$sha256"` 记录原始字节哈希 |
| `body_sha256_equals_var` | 与之前 capture 的字节哈希比对，用于跨入口字节一致性 |
| `known_defect` | 已知缺陷标记：失败时报 `KNOWN`（不计失败），修好后报 `XPASS` 提示撤标记 |

### 依赖与变体

`060-read.json` 里的产物断言依赖任务已完成，写法是显式的：

```json
{ "id": "artifact-media-type", "depends_on": ["job-reaches-completed"], … }
```

运行器会拓扑排序；`--only` 自动带上传递依赖，所以单跑一条也能过。依赖写错
（指向不存在的 case）或成环时**直接报配置错误并退出 2**，不会静默退回文件名顺序——
那正是这套东西最容易骗人的地方：文件名的字典序碰巧对了，跑单条就变成「模板变量未定义」。
加上显式依赖后立刻暴露了一个被顺序掩盖的真需求：**产物和 result 都要求任务已完成**，
之前只是靠 `060` 排在 `030` 后面才碰巧成立。

`variants` 有两种形式：

```json
"variants": { "fmt": ["json", "text", "srt"] }                      // 笛卡尔积
"variants": [{ "artifact": "json", "media": "application/json" },   // 配对
             { "artifact": "txt",  "media": "text/plain" }]
```

配对形式是必需的：`artifact=json` 必须配 `application/json`，笛卡尔积会配出
`txt + application/json` 这种自相矛盾的期望。展开发生在加载期，id 变成
`artifact-media-type[artifact=txt,media=text/plain]`，报告里可读、可对齐。

断言算子（`conformance/runner.py` 里逐个实现）：

`equals` `not_equals` `equals_var` `in` `not_in` `matches` `contains` `not_contains`
`type` `nullable_type` `not_null` `is_null` `gte` `lte` `len_gte` `len_lte` `has_keys`
`enum_from` `items` `each_path` `schema` `none_match` `contains_value`

同一路径可以叠多个算子，例如 `{"type":"array","len_gte":1}`。`expect.text` 用在非 JSON
响应上（`txt`/`srt`/OpenAI 的 `text` 格式），算子相同但作用在原始字符串上。

退出码：`0` 全通过，`1` 有失败，`2` 套件自身配置错误（依赖缺失/成环）。

## 判据：什么算「符合契约」

1. **形状**：`spec/shapes.json` 里的字段名与类型。例如任务对象的公开状态字段叫
   `status`（不是 `state`），列表封套是 `{data, next_cursor}`。
2. **枚举**：`spec/states.json` 的状态集合与转移合法性；`spec/errors.json` 的错误码。
3. **行为**：`cases/` 里每条 case 的 `expect`。
4. **文档**：结果文档必须通过 `spec/result.schema.json`；缺 timing 允许 `null` 或省略，
   **不允许伪造成 0**。

`spec/` 是从 `src/stt_hub/contracts.py` 抄出来的。**两边必须同步改**，否则套件与实现
会悄悄漂移——这是这套方案唯一的长期维护成本。

## 第二份契约：心跳（不经过网络）

HTTP 套件管不到 Worker 心跳——它不走网络，只走一个 JSON 文件。但它是同一个形状的问题：
**Python 写、Rust 判，靠一份约定对齐**。所以按同一套设计单开一个：

```
spec/liveness.json     字段、阈值、状态表、动作表、8 条用例
liveness_runner.py     零依赖执行器：造文件 → 跑一次 --probe → 比对
```

```
python conformance/liveness_runner.py --agent spike/host-agent/target/release/stt-host-agent.exe
# 8/8 passed
```

它带一个只回 `{"ready": true}` 的 NAS stub，这样 `ok`（= server_ready && 心跳健康）
也能断言；`--only <case>` 单跑一条，`--json-out` 出机器可读结果。

阈值与状态都在 spec 里，**改数据就改行为**：把 `fresh_secs` 从 30 改成 2，
同一份 5 秒旧的心跳立刻从 `healthy` 变 `stale`（已验证）。用行动作表同理。

最后两条用例是一对：**「每 1 秒重写」与「写完不动」必须判出不同结果**。
一个把 `advancing` 恒置 true 的实现会被这对同时抓住。

## 覆盖缺口（现状）

- **产物保留与清理**：`job_events`、`results/{id}/` 只增不删。retention 属运维行为，
  黑盒无法断言「N 天前的产物已被删除」（需要操控时钟或直接查库）。当前只在 Python 侧由
  `cleanup.py` 的 e2e 覆盖；要进套件需要注入可控时钟。

- **派发相位与上游计数**：`submitting` 之后的上游语义（`upstream_phase=reconciling`、
  `dispatch_attempts==1`、`error.code=upstream_failed` + `retryable`）只在 HTTP 上游形态下出现；
  当前 NAS 部署（NATS + 本地 worker）实测 `dispatch_attempts` 恒 0、`upstream` 恒 null，
  所以套件只钉类型与存在性。要补：需要可控的伪上游 + 故障注入（断连、超时）。

- **进程重启后的状态保持**：套件是纯黑盒 HTTP 客户端，重启被测进程不在它的能力范围内。
  当前只能手工验证（见 `docs/evidence/spike/2026-11-03-rust-sqlite-slice.md`：重启后任务、产物、
  Idempotency-Key 重放均保持）。要自动化，需要给 runner 加「重启钩子」或外部编排。

- **源类型的成功路径**：`from-url` / `from-object` 在本部署只验证了拒绝语义（SSRF、字段校验、不回显）。
  202 + `source.type=url|garage` 需要 allowlist 指向可控音频主机、且存在已知 Garage 对象。
- **同步 OpenAI wire**：`STT_OPENAI_SYNC_ENABLED=true` 未启用，未覆盖。
- **跨租户隔离**：已覆盖（`145-idem-scope` / `140-owner-scope` 两组共 11 条），但要求运行器拿到第二个客户端 token（`--token2-file`）；
  被禁用客户端的 403 同理（`150-disabled-client`，4 条，`--disabled-token-file`）。缺这两个身份时这 11 条会 SKIP 而不是假绿。
- **产物 404（确实没生成）**：本部署三产物总是齐备，worker 侧缺失的情况黑盒套件观察不到。
- **5 个错误码只能等环境**：`upstream_unavailable` / `upstream_timeout` / `upstream_failed` /
  `source_unreachable` / `storage_full`。逐项原因与补救条件见 `spec/error-reachability.json`。
- **`internal_error`**：不为测试故意制造 500，交给单测。

## 明确不承诺

- **性能**：延迟、吞吐、内存都不在契约内，另用 `spike/audio-preprocess/bench.py` 那类基准。
- **实现内部**：调度、队列、重启恢复、指纹算法。382 条里有 40 条属于这一层，留在结构化单测。
- **worker 存活**：`/readyz` 目前只检查服务端自身（九项，无一项验 GPU 侧），
  所以 `readyz-ready` 通过**不代表**能转写。真实可用性要看任务能否跑到 `completed`。
- **转写质量**：`tone-1s.wav` 是正弦波，只验管道形状，不验识别准度。

## 怎么扩到全量

`classify.py` 把 382 条按文件依赖分了类，逐条结果在 `extraction-map.json`：

```bash
python classify.py     # 227 http / 115 spec-data / 40 internal
```

| 分类 | 数量 | 处理方式 |
|---|---|---|
| http | 227 | 按主题分批搬成 case：鉴权/scope → 列表分页 → OpenAI 兼容层 → from-url/from-object → 错误码全覆盖。**每批先跑一遍现有实现记录基线，再写断言** |
| spec-data | 115 | 大部分能直接编译进 `spec/`；少数（夹具校验）改成 case 里的 schema 断言 |
| internal | 40 | 不搬。它们是实现的自由度，搬进黑盒套件会把内部结构冻结成契约 |

扩充顺序建议先「列表分页 + OpenAI 兼容层」——这两块最容易被重写实现做歪，而且现有
测试几乎全部依赖 `TestClient` 的内部注入，是最不可能被顺手带走的部分。

## 已知坑（踩过的）

- Windows 上 `Set-Content -Encoding utf8` 会写 BOM，JSON 解析会炸；runner 已用
  `utf-8-sig` 读取，但**别把 BOM 写进 `spec/` 或 `cases/`**。
- 幂等重放返回 **202** 且是同一个 job id（不是 200）。重写实现很容易选 200，需固定。
- 取消已完成任务返回 **409 `invalid_state`**，不是 200 也不是 404。
