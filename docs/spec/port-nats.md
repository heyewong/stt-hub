# NATS JetStream 派发 + outbox 移植规格（源：stt-hub @ 只读）

> 只读提取，不含改动建议；行号对应 `D:\Users\<user>\Repos\stt-hub` 当前工作树。

## 1. Stream 定义

声明处 `NatsTaskTransport._stream_config`，写死值如下（`num_replicas=1`、`discard=NEW` 是代码常量，不来自 settings）：

| 字段 | 值 | 说明 |
|---|---|---|
| name | `STT_TASKS` | `DEFAULT_STREAM_NAME` / `settings.nats_stream` |
| subjects | `["stt.tasks.command"]` | 单 subject 数组 |
| storage | `StorageType.FILE` | 磁盘 |
| retention | `RetentionPolicy.LIMITS` | 按容量/时间淘汰 |
| discard | `DiscardPolicy.NEW` | 到顶拒新消息（可观测背压），不丢最旧 |
| max_msgs | `100_000` | |
| max_bytes | `268_435_456`（256 MiB） | |
| max_age | `604_800.0` 秒（7 天） | 离线恢复窗口 |
| duplicate_window | `120.0` 秒 | `Nats-Msg-Id` 去重窗口 |
| num_replicas | `1` | |

`ensure_stream` 已存在时逐字段比对（max_msgs/max_bytes/max_age/discard/subjects），不一致直接 `TransportConfigError` 拒绝启动，不是告警。
配置默认值同样写死在 `config.py`（`DEFAULT_NATS_*`，可被 env 覆盖，但形状相同）。

来源：jetstream.py:160-165, 199-210, 857-873, 892-945；config.py:310-347, 757-783

## 2. Consumer 定义

| 字段 | 值 |
|---|---|
| durable_name / name | `stt-worker`（两者同值） |
| filter_subject | `stt.tasks.command` |
| deliver_policy | `DeliverPolicy.ALL` |
| ack_policy | `AckPolicy.EXPLICIT` |
| ack_wait | `60.0` 秒 |
| max_deliver | `5` |
| max_ack_pending | `1` |
| replay_policy | `ReplayPolicy.INSTANT` |
| 是否 pull | 是：`js.pull_subscribe(subject, durable=..., stream=...)`，绑定已声明的 durable，不新建 |
| nak_delay | 不是 consumer 字段（无 backoff 列表），由 worker 每次 NAK 时按 `nak_delay_seconds=5.0` 传入 |

`_verify_consumer` 只校验 max_deliver / max_ack_pending / ack_wait / filter_subject，不校验 deliver_policy 与 ack_policy。
worker 侧只从自己 env 拼 `stream/consumer/subject/max_deliver/ack_wait`（`worker/run.py:75-82`），两边配置漂移不会被 broker 拦住。

来源：jetstream.py:875-890, 947-991, 1093-1105；worker/run.py:73-102；worker/config.py:170-183

## 3. 消息体（`stt.command` v1）

| 字段 | 类型 | 含义 |
|---|---|---|
| `schema` | string，固定 `"stt.command"` | 拒绝未知 schema |
| `protocol_version` | string，固定 `"1"` | 协议版本 |
| `command_id` | string，`cmd_` + 32 hex | 命令身份，同时是 `Nats-Msg-Id` |
| `job_id` | string，`tr_` + 32 hex | Job 身份 |
| `source_type` | enum string：`upload` / `url` / `garage` | 源类型 |
| `required_capabilities` | string[] | 例：`["diarization"]` |
| `model` | string，可选 | 仅在非 None 时出现（routing 提示，可被 begin 响应覆盖） |
| `language` | string，可选 | 同上 |

原创构造函数：`execution_store.command_payload_json`（execution_store.py:377-411）；intake 侧包装是 `intake._command_payload_json`（intake.py:365-382）。
序列化用 `canonical_json`：`sort_keys=True, separators=(",", ":"), ensure_ascii=False`；发布前校验 UTF-8 字节数 `<= 4096`（`DEFAULT_COMMAND_MAX_BYTES`）。
消息只含路由元数据：无音频、无转写文本、无本地路径、无预签名 URL、无 token。

```python
# execution_store.py:399-411
    body: dict[str, Any] = {
        "schema": COMMAND_SCHEMA,
        "protocol_version": PROTOCOL_VERSION,
        "command_id": command_id,
        "job_id": job_id,
        "source_type": source_type,
        "required_capabilities": list(required_capabilities),
    }
    if model is not None:
        body["model"] = model
    if language is not None:
        body["language"] = language
    return canonical_json(body)
```

来源：execution_store.py:149-150, 185, 237-239, 377-411, 1442-1476；intake.py:365-382；contracts.py:88, 268-274；jetstream.py:165, 1442-1476

## 4. Nats-Msg-Id / 去重

- dedup key = **`command_id`**（不是 job_id，也不是 attempt_id）；`headers = {js_api.Header.MSG_ID.value: command_id}`，即 `Nats-Msg-Id`。
- 设置位置：`NatsTaskTransport.publish_command`，jetstream.py:1017（同一处 1020-1026 完成 `publish(subject, payload, timeout, stream, headers)`）。
- 重试必须复用同一 `command_id`：`_command_id_from_payload` 在收侧也只认 body 里的 `command_id`（1146-1154）；读回时先 header 后 body（1085-1089）。
- broker 去重命中返回 `ack.duplicate=True` → 归类为 `DUPLICATE`，与 `PUBLISHED` 一样记 puback 成功（1039-1047, 1341-1358）。
- 120 秒窗口只是优化；正确性靠 DB 的「一命令一发布意图」：`CREATE UNIQUE INDEX outbox_command ON outbox(command_id) WHERE command_id IS NOT NULL`。
- **没有** attempt 级去重参与发布；attempt 去重只在执行侧（见 §7）。

来源：jetstream.py:202-205, 1005-1055, 1085-1089, 1146-1154；003_execution_plane_core.sql:83-85

## 5. ack 时机

不是「处理前 ack」，也不是「成功才 ack」：worker 拿到投递后先 `begin`，然后按协议表决定 broker 动作。

- 拉取：`fetch(batch=1)`；超时视为空队列（`run_once`，harness.py:405-419）。
- `begin` 返回 `skip` → ACK；`reject`/非 `execute` → 走 refusal 表（harness.py:452-465）。
- `begin` 返回 `execute` → 执行 pipeline → 提交结果；只有 `accepted`/`already_accepted` 才 ACK（`_finish_submission`，726-743）。
- 失败上报后由 **Server** 决定：`retry` → NAK；`accepted`/`skip` → ACK（`_report_failure`，747-773）。
- Server 不可达：一律 NAK，绝不 ACK（422-429）。
- payload 无法解析：NAK，不 ACK（433-437）。
- `stale_attempt` → **HOLD**：既不 ACK 也不 NAK，留给当前 attempt（842-846）。
- `delivery_count >= max_deliver(5)`：先写终态（`fail(error_class=delivery_exhausted)`）再 ACK（473-474, 775-785）。
- 长任务靠 `in_progress` 续租：每 `ack_wait/2`（默认 30s）续一次（harness.py:643, 658）。
- 服务端实现：`TaskConsumer.ack/nak/renew/hold/perform`（jetstream.py:1637-1706），`nak()` 默认用 `nak_delay_seconds=5.0`。

来源：worker/harness.py:405-483, 726-785, 794-895, 643-658；jetstream.py:1637-1706

## 6. outbox

表结构（`outbox`，含 003 追加列）：

| 列 | 类型/含义 |
|---|---|
| `id` | TEXT PK，`ob_` + job 后缀 |
| `job_id` | TEXT NOT NULL → jobs(id) |
| `kind` | TEXT NOT NULL，新派发只用 `'command'`（旧兼容 `'submit'`） |
| `payload_json` | TEXT NOT NULL，即 `stt.command` 消息体原文 |
| `attempts` | INTEGER DEFAULT 0，发布尝试计数 |
| `next_attempt_at` | REAL NULL，退避到期时间（epoch 秒） |
| `status` | TEXT，`pending` / `processing` / `done` / `failed` |
| `last_error` | TEXT，固定 token（不含路径/URL） |
| `created_at` | TEXT ISO |
| `sent_at` | TEXT ISO，puback 后写入 |
| `command_id` | TEXT（003 追加），部分唯一索引 `outbox_command` |

- 写入时机：创建请求内，`jobs` + `execution_commands` + `outbox(kind='command')` 在**同一个 BEGIN IMMEDIATE 事务**里提交，202 在这之后才返回（intake.py:578-605, 619-624；execution_store.py:747-790, 871-890）。
- 触发：创建路径不 publish、不唤醒；派发是 **0.5 秒轮询**：`CommandPublisherLoop._run` → `publisher.publish_due()` → 睡眠 `interval`（`DEFAULT_PUBLISH_INTERVAL_SECONDS = 0.5`）。
- 一轮 flush：`claim_due_outbox(now, limit=publish_batch(10), kind='command')`（UPDATE 置 `processing` 与 SELECT 同事务）→ 逐行串行 `_publish_one`，每行「短事务 → 网络 → 短事务」，锁不跨网络。
- 每行：校验 payload（≤4096B、schema/version/command_id/job_id/source_type 全对）→ `_mark_submitting`（job `queued`→`submitting`，`expected_status='queued'`，已是 `submitting` 则放行）→ publish → 成功/重复则 `record_publish_ack`（`outbox.status='done'` + command `pending`→`sent` 同一事务）。
- 失败退避：`fail_outbox(attempts+1, next_attempt_at = now + min(5.0 * 2**min(attempts,16), 60.0))`；`attempts` 无上限，行回到 `pending`。broker 不可达时探测返回 None，不暂停 claim，让每行各自记一次失败。
- stream 到顶（messages ≥ max_msgs 或 bytes ≥ max_bytes）：整轮不 claim、不 retire，直接返回空。
- 「DB 提交后一定发出去」的真实保证：只有「行留在 pending + 轮询不停止」（loop 从不因 broker 挂掉退出，连接退避 0.5s→30s 封顶；`count_outbox(pending)` 超 `outbox_max_pending=10000` 只影响 `/readyz`，创建路径不读它）。发布先于记账，崩在 puback 与 `record_publish_ack` 之间 → 重发同 `command_id`，由 broker 去重吸收。
- **缺口**：claim 后崩溃会留下 `processing` 行，而 publisher 没有任何 reclaim；`recover_processing_outbox` 只被 legacy `Dispatcher.recover()` 调用，二者互斥（见 §8-1）。

来源：001_facade_core.sql:34-38；003_execution_plane_core.sql:83-85；intake.py:578-624；execution_store.py:747-806, 1955-2033, 2059-2084；jetstream.py:1213-1235, 1239-1407, 1250-1265, 1296-1385；app.py:887-1029, 1100-1120；config.py:347, 342；db.py:1694-1797

## 7. 重派 / 重试

- 发布失败（未确认 puback）：退避后重发**同一 `command_id`**；Job 停在 `submitting` 时 `_mark_submitting` 返回 True，这正是「上轮 puback 不确定」的续发路径；Job 已终态或被 cancel 则不发（`_retire_unpublishable` 决定 retire 还是留 pending）。
- 投递重试：broker 侧 `max_deliver=5`、NAK 延迟 5s；worker 不自己重建消息。
- 投递耗尽：worker 自查 `delivery_count >= max_deliver` 后先 `fail(delivery_exhausted)` 再 ACK；worker 离线时由 Server 侧 `ExhaustionMonitor` 收 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES`，回读该 stream sequence 取 `command_id`，调 `settle_exhausted` 写终态并把 outbox 行置 `done`（`last_error='delivery_exhausted'`）。
- attempt 级去重存在，但在执行侧：`UNIQUE(worker_id, incarnation, start_request_id)`（begin 幂等）+ `UNIQUE(command_id) WHERE state='active'`（一命令至多一个活跃 attempt）。发布侧没有 attempt 概念。
- 没有「卡住 N 分钟后由服务端重新 publish」的定时重派；卡住只由 publisher 的轮询 + 退避续发覆盖。

来源：jetstream.py:1296-1407, 1409-1440, 1713-1871, 1383-1385；worker/harness.py:473-474, 775-785；execution_store.py:1955-2033；003_execution_plane_core.sql:77-81

## 8. Rust 实现必须注意的 3 个坑

1. **claim 后崩溃 = 命令永久卡在 `processing`**：publisher 只 claim `pending`，而 `recover_processing_outbox` 的调用点只在 legacy dispatcher 里，且 `assert_single_active_consumer` 让新旧消费者互斥 → J5 形态下没有任何代码把 `kind='command'` 的 `processing` 行放回 `pending`。Rust 版必须自带「按 claim 时间/租期回收」的一步，否则进程重启后这些命令既不发也不失败。
2. **去重只能靠 `command_id`，且 120 秒窗口不能当正确性**：`Nats-Msg-Id` 必须逐次复用同一个 `command_id`，重发时不能换 id；`ack.duplicate=True` 要当成功记 puback（否则同一个体永远重发）；窗口外的重复只能靠 DB 的 `UNIQUE(command_id)` 发布意图 + 命令终态判断挡住，不能指望 broker。
3. **ACK 不是「成功才 ACK」的二元选择**：`max_ack_pending=1` + `ack_wait=60s` 意味着一次只能有一个未确认投递，长任务必须每 ~30s 发 `in_progress` 续租，否则 broker 会在执行中途重投；`stale_attempt` 必须 HOLD（既不 ACK 也不 NAK），`invalid_payload` 必须 NAK（不是 ACK），`delivery_count>=5` 必须先落终态再 ACK——照「成功 ACK、失败 NAK」直译会同时制造重复执行和丢命令。

来源：db.py:1694-1797, 1799-1845；app.py:1280-1283；dispatcher.py:273-293；jetstream.py:1017, 1039-1047, 1892-1916；003_execution_plane_core.sql:84；worker/harness.py:405-483, 643-658, 775-785, 842-846
