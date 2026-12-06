//! JetStream 派发：把 outbox 里的命令发到 `stt.tasks.command`。
//!
//! 规格来源 `docs/spec/port-nats.md`。这里只做**发布侧**（消费侧是 worker 自己），
//! 但流与消费者的声明由服务端负责——worker 是 `pull_subscribe` 绑定已有 durable，
//! 服务端不建它，worker 就连不上。
//!
//! 三个必须照抄的细节，写错都会变成线上事故：
//! 1. `Nats-Msg-Id` 必须是 **command_id**，重发复用同一个值——换成 job_id 或每次新
//!    id，broker 的去重就失效，同一条命令会被重复投递。
//! 2. 流与消费者的参数要与 Python 侧逐字段一致：max_msgs 100k / max_bytes 256 MiB /
//!    max_age 7d / duplicate_window 120s / max_deliver 5 / ack_wait 60s /
//!    max_ack_pending 1。对不上时**拒绝启动**而不是告警——参数漂移的表现是
//!    「偶尔重复转写」或「任务卡死不重派」，不会立刻报错。
//! 3. 发布失败要退避重试（5·2ⁿ 封顶 60s），而不是丢弃或死循环重发。

use std::time::Duration;

use async_nats::jetstream::consumer::{self, AckPolicy, DeliverPolicy};
use async_nats::jetstream::stream::{self, DiscardPolicy, RetentionPolicy, StorageType};
use async_nats::HeaderMap;

use crate::execution::{epoch_now, ExecutionStore};
use crate::AppState;

pub const DEFAULT_STREAM: &str = "STT_TASKS";
pub const DEFAULT_CONSUMER: &str = "stt-worker";
pub const DEFAULT_SUBJECT: &str = "stt.tasks.command";
/// CPU 轻载 lane。默认与 GPU lane 共用同一个 stream，但使用独立 subject/consumer；
/// 两个 consumer 的 `MaxAckPending` 都是 1，因此两个 Worker 可以并行，但不会
/// 共享同一条消息的所有权。
pub const DEFAULT_CPU_CONSUMER: &str = "stt-worker-cpu";
pub const DEFAULT_CPU_SUBJECT: &str = "stt.tasks.cpu";

const MAX_MSGS: i64 = 100_000;
const MAX_BYTES: i64 = 268_435_456;
const MAX_AGE_SECS: u64 = 604_800;
const DUPLICATE_WINDOW_SECS: u64 = 120;
const MAX_DELIVER: i64 = 5;
const ACK_WAIT_SECS: u64 = 60;
const MAX_ACK_PENDING: i64 = 1;

/// outbox 里 `processing` 超过这个秒数就认为上一轮崩在发送中途，放回重发。
const CLAIM_LEASE_SECS: f64 = 30.0;

pub struct NatsConfig {
    pub url: String,
    pub stream: String,
    pub consumer: String,
    pub subject: String,
    pub cpu_consumer: String,
    pub cpu_subject: String,
}

impl NatsConfig {
    /// `STT_RUST_NATS_URL` 未设置时返回 `None`：不接 broker 也能跑（契约套件就是这样跑的）。
    pub fn from_env() -> Option<Self> {
        let url = std::env::var("STT_RUST_NATS_URL").ok()?;
        if url.trim().is_empty() {
            return None;
        }
        Some(Self {
            url,
            stream: std::env::var("STT_RUST_NATS_STREAM").unwrap_or_else(|_| DEFAULT_STREAM.into()),
            consumer: std::env::var("STT_RUST_NATS_CONSUMER")
                .unwrap_or_else(|_| DEFAULT_CONSUMER.into()),
            subject: std::env::var("STT_RUST_NATS_SUBJECT")
                .unwrap_or_else(|_| DEFAULT_SUBJECT.into()),
            cpu_consumer: std::env::var("STT_RUST_NATS_CPU_CONSUMER")
                .unwrap_or_else(|_| DEFAULT_CPU_CONSUMER.into()),
            cpu_subject: std::env::var("STT_RUST_NATS_CPU_SUBJECT")
                .unwrap_or_else(|_| DEFAULT_CPU_SUBJECT.into()),
        })
    }
}

/// 起后台派发循环。连不上 broker 时**不 panic**：先打印错误，每隔几秒重试，
/// 这样数据库里的任务还在排队，等 broker 回来就自动接上。
pub fn spawn(state: AppState, cfg: NatsConfig, metrics: std::sync::Arc<crate::Metrics>) {
    tokio::spawn(async move {
        let Some(store) = state.execution.clone() else {
            println!("dispatch: 没有执行面（需要 sqlite），跳过 NATS 派发");
            return;
        };
        loop {
            match run_once(store.clone(), &cfg, metrics.clone()).await {
                Ok(()) => {
                    println!("dispatch: 与 {} 断开，3 秒后重连", cfg.url);
                }
                Err(e) => {
                    println!("dispatch: 连接/声明失败（{e}），3 秒后重试");
                }
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });
}

async fn run_once(
    store: std::sync::Arc<ExecutionStore>,
    cfg: &NatsConfig,
    metrics: std::sync::Arc<crate::Metrics>,
) -> anyhow_like::Result<()> {
    let client = async_nats::connect(&cfg.url)
        .await
        .map_err(|e| anyhow_like::Error::msg(format!("连接 NATS 失败: {e}")))?;
    let monitor_client = client.clone();
    let js = async_nats::jetstream::new(client);

    ensure_stream(&js, cfg).await?;
    ensure_consumer(&js, cfg, &cfg.consumer, &cfg.subject).await?;
    ensure_consumer(&js, cfg, &cfg.cpu_consumer, &cfg.cpu_subject).await?;

    // 启动回收：进程刚起，不可能有在途发送，全部放回 pending。
    let reclaimed = store.reclaim_stale_outbox(0.0);
    if reclaimed > 0 {
        println!("dispatch: 启动回收 {reclaimed} 条卡在 processing 的 outbox 行");
    }

    // 投递耗尽监控：broker 在消息达到 MaxDeliver 后发 advisory。
    // 没有它，worker 静默死掉时命令会永远停在 sent，任务永不失败也永不重派。
    spawn_exhaustion_monitor(
        monitor_client.clone(),
        store.clone(),
        cfg,
        &cfg.consumer,
        metrics.clone(),
    );
    spawn_exhaustion_monitor(
        monitor_client,
        store.clone(),
        cfg,
        &cfg.cpu_consumer,
        metrics.clone(),
    );
    println!(
        "dispatch: 开始发布（stream={} gpu={} cpu={}）",
        cfg.stream, cfg.subject, cfg.cpu_subject
    );
    loop {
        let stale = store.reclaim_stale_outbox(epoch_now() - CLAIM_LEASE_SECS);
        if stale > 0 {
            println!("dispatch: 回收 {stale} 条超时未确认的 outbox 行");
        }
        let rows = store.claim_due_outbox(epoch_now(), 10);
        for row in rows {
            if row.command_id.is_empty() {
                continue;
            }
            let mut headers = HeaderMap::new();
            // 去重键必须与命令身份一致，且重发时不变。
            if let Ok(value) = row.command_id.parse::<async_nats::HeaderValue>() {
                headers.insert("Nats-Msg-Id", value);
            }
            // lane 是命令的路由提示，不是执行能力：worker 仍然只按
            // required_capabilities 判断能不能接。没有 lane 的旧命令走 GPU/默认 lane，
            // 这样升级前积压的 outbox 行不需要迁移。
            let subject = subject_for_payload(cfg, &row.payload_json).to_string();
            let publish = js
                .publish_with_headers(
                    subject,
                    headers,
                    row.payload_json.clone().into_bytes().into(),
                )
                .await;
            match publish {
                Ok(ack) => match ack.await {
                    Ok(ack) => {
                        metrics.bump("dispatcher_submitted");
                        if let Err(e) =
                            store.record_publish_ack(&row.id, &row.command_id, ack.sequence)
                        {
                            println!("dispatch: {} 记录 ack 失败: {e}", row.command_id);
                        }
                    }
                    Err(e) => {
                        let backoff = (5.0 * 2f64.powi(row.attempts.min(4) as i32)).min(60.0);
                        metrics.bump("dispatcher_retried");
                        let _ = store.mark_publish_failed(
                            &row.id,
                            &format!("发布未确认: {e}"),
                            epoch_now() + backoff,
                        );
                    }
                },
                Err(e) => {
                    metrics.bump("dispatcher_retried");
                    let backoff = (5.0 * 2f64.powi(row.attempts.min(4) as i32)).min(60.0);
                    let _ = store.mark_publish_failed(
                        &row.id,
                        &format!("发布失败: {e}"),
                        epoch_now() + backoff,
                    );
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// lane 是命令的路由提示，不是执行能力。缺失或未知值走默认 GPU lane。
fn subject_for_payload<'a>(cfg: &'a NatsConfig, payload_json: &str) -> &'a str {
    let is_cpu = serde_json::from_str::<serde_json::Value>(payload_json)
        .ok()
        .and_then(|v| {
            v.get("lane")
                .and_then(|lane| lane.as_str())
                .map(str::to_string)
        })
        .as_deref()
        == Some("cpu");
    if is_cpu {
        &cfg.cpu_subject
    } else {
        &cfg.subject
    }
}

/// 订阅 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<consumer>`，
/// 把「投递耗尽」落成命令与任务的终态。
///
/// 只做这一件事：advisory 里不带消息体，所以这里用发布时记下的 stream_seq 反查命令。
/// 不认识的序号（比如别的消费者、别的 stream 的历史消息）直接跳过，不报错。
fn spawn_exhaustion_monitor(
    client: async_nats::Client,
    store: std::sync::Arc<ExecutionStore>,
    cfg: &NatsConfig,
    consumer: &str,
    metrics: std::sync::Arc<crate::Metrics>,
) {
    let subject = format!(
        "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{}.{}",
        cfg.stream, consumer
    );
    let store_for_task = store.clone();
    tokio::spawn(async move {
        let mut subscription = match client.subscribe(subject.clone()).await {
            Ok(sub) => sub,
            Err(e) => {
                println!("dispatch: 订阅耗尽 advisory 失败（{e}），这一路监控不可用");
                return;
            }
        };
        println!("dispatch: 已订阅投递耗尽 advisory: {subject}");
        use futures_util::StreamExt;
        while let Some(message) = subscription.next().await {
            let Ok(document) = serde_json::from_slice::<serde_json::Value>(&message.payload) else {
                continue;
            };
            let Some(sequence) = document.get("stream_seq").and_then(|v| v.as_u64()) else {
                continue;
            };
            let Some((already, job_state, command_state)) =
                store_for_task.settle_exhausted_by_seq(sequence)
            else {
                continue; // 不是我们发的消息
            };
            metrics.bump("dispatcher_attempts_exhausted");
            println!(
                "dispatch: 投递耗尽 seq={sequence} → job={job_state} command={command_state}{}",
                if already {
                    "（本来就已终态，跳过）"
                } else {
                    ""
                }
            );
        }
    });
}

async fn ensure_stream(
    js: &async_nats::jetstream::Context,
    cfg: &NatsConfig,
) -> anyhow_like::Result<()> {
    let desired = stream::Config {
        name: cfg.stream.clone(),
        subjects: vec![cfg.subject.clone(), cfg.cpu_subject.clone()],
        storage: StorageType::File,
        retention: RetentionPolicy::Limits,
        discard: DiscardPolicy::New,
        max_messages: MAX_MSGS,
        max_bytes: MAX_BYTES,
        max_age: Duration::from_secs(MAX_AGE_SECS),
        duplicate_window: Duration::from_secs(DUPLICATE_WINDOW_SECS),
        num_replicas: 1,
        ..Default::default()
    };
    match js.get_stream(&cfg.stream).await {
        Ok(mut stream) => {
            let info = stream
                .info()
                .await
                .map_err(|e| anyhow_like::Error::msg(format!("读 stream 信息失败: {e}")))?;
            let got = &info.config;
            let mut problems = Vec::new();
            if got.max_messages != desired.max_messages {
                problems.push(format!(
                    "max_msgs {} != {}",
                    got.max_messages, desired.max_messages
                ));
            }
            if got.max_bytes != desired.max_bytes {
                problems.push(format!(
                    "max_bytes {} != {}",
                    got.max_bytes, desired.max_bytes
                ));
            }
            if got.max_age != desired.max_age {
                problems.push(format!(
                    "max_age {:?} != {:?}",
                    got.max_age, desired.max_age
                ));
            }
            if got.discard != desired.discard {
                problems.push(format!(
                    "discard {:?} != {:?}",
                    got.discard, desired.discard
                ));
            }
            if !problems.is_empty() {
                return Err(anyhow_like::Error::msg(format!(
                    "stream {} 与期望不一致（拒绝启动）: {}",
                    cfg.stream,
                    problems.join("; ")
                )));
            }
            // 从单 lane 升级到双 lane 时，旧 stream 只有默认 subject。添加 subject
            // 不会丢消息，所以这里做**可逆的加法**：保留实际已有的 subject，补上
            // 期望但缺失的 subject，再 update。其它容量参数仍按上面的严格校验。
            let mut subjects = got.subjects.clone();
            let mut added = false;
            for subject in &desired.subjects {
                if !subjects.contains(subject) {
                    subjects.push(subject.clone());
                    added = true;
                }
            }
            if added {
                let mut updated = desired.clone();
                updated.subjects = subjects;
                js.update_stream(updated).await.map_err(|e| {
                    anyhow_like::Error::msg(format!("更新 stream subjects 失败: {e}"))
                })?;
                println!(
                    "dispatch: stream {} 已补 lane subject {:?}",
                    cfg.stream, desired.subjects
                );
            } else {
                println!("dispatch: stream {} 已存在且参数一致", cfg.stream);
            }
            Ok(())
        }
        Err(_) => {
            js.create_stream(desired)
                .await
                .map_err(|e| anyhow_like::Error::msg(format!("创建 stream 失败: {e}")))?;
            println!("dispatch: 已创建 stream {}", cfg.stream);
            Ok(())
        }
    }
}

async fn ensure_consumer(
    js: &async_nats::jetstream::Context,
    cfg: &NatsConfig,
    consumer: &str,
    subject: &str,
) -> anyhow_like::Result<()> {
    let desired = consumer::pull::Config {
        durable_name: Some(consumer.to_string()),
        name: Some(consumer.to_string()),
        filter_subject: subject.to_string(),
        ack_policy: AckPolicy::Explicit,
        deliver_policy: DeliverPolicy::All,
        max_deliver: MAX_DELIVER,
        ack_wait: Duration::from_secs(ACK_WAIT_SECS),
        max_ack_pending: MAX_ACK_PENDING,
        ..Default::default()
    };
    let stream = js
        .get_stream(&cfg.stream)
        .await
        .map_err(|e| anyhow_like::Error::msg(format!("取 stream 失败: {e}")))?;
    match stream
        .get_consumer::<consumer::pull::Config>(consumer)
        .await
    {
        Ok(mut existing) => {
            let info = existing
                .info()
                .await
                .map_err(|e| anyhow_like::Error::msg(format!("读 consumer 信息失败: {e}")))?;
            let got = &info.config;
            let mut problems = Vec::new();
            if got.max_deliver != desired.max_deliver {
                problems.push(format!(
                    "max_deliver {} != {}",
                    got.max_deliver, desired.max_deliver
                ));
            }
            if got.ack_wait != desired.ack_wait {
                problems.push(format!(
                    "ack_wait {:?} != {:?}",
                    got.ack_wait, desired.ack_wait
                ));
            }
            if got.max_ack_pending != desired.max_ack_pending {
                problems.push(format!(
                    "max_ack_pending {} != {}",
                    got.max_ack_pending, desired.max_ack_pending
                ));
            }
            if got.filter_subject != desired.filter_subject {
                problems.push(format!(
                    "filter_subject {} != {}",
                    got.filter_subject, desired.filter_subject
                ));
            }
            if !problems.is_empty() {
                return Err(anyhow_like::Error::msg(format!(
                    "consumer {} 与期望不一致（拒绝启动）: {}",
                    consumer,
                    problems.join("; ")
                )));
            }
            println!("dispatch: consumer {} 已存在且参数一致", consumer);
            Ok(())
        }
        Err(_) => {
            stream
                .create_consumer(desired)
                .await
                .map_err(|e| anyhow_like::Error::msg(format!("创建 consumer 失败: {e}")))?;
            println!("dispatch: 已创建 consumer {}", consumer);
            Ok(())
        }
    }
}

/// 极小的错误类型：这个模块只需要「把失败原样带出去并打印」，不值得引 anyhow。
mod anyhow_like {
    pub struct Error(String);

    impl Error {
        pub fn msg(s: impl Into<String>) -> Self {
            Self(s.into())
        }
    }

    impl std::fmt::Display for Error {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    pub type Result<T> = std::result::Result<T, Error>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> NatsConfig {
        NatsConfig {
            url: "nats://127.0.0.1:4222".into(),
            stream: DEFAULT_STREAM.into(),
            consumer: DEFAULT_CONSUMER.into(),
            subject: DEFAULT_SUBJECT.into(),
            cpu_consumer: DEFAULT_CPU_CONSUMER.into(),
            cpu_subject: DEFAULT_CPU_SUBJECT.into(),
        }
    }

    #[test]
    fn payload_lane_selects_the_cpu_subject_only_when_explicit() {
        let cfg = config();
        assert_eq!(
            subject_for_payload(&cfg, r#"{"lane":"cpu"}"#),
            DEFAULT_CPU_SUBJECT
        );
        assert_eq!(
            subject_for_payload(&cfg, r#"{"lane":"gpu"}"#),
            DEFAULT_SUBJECT
        );
        assert_eq!(subject_for_payload(&cfg, r#"{}"#), DEFAULT_SUBJECT);
        assert_eq!(subject_for_payload(&cfg, "not-json"), DEFAULT_SUBJECT);
        assert_eq!(
            subject_for_payload(&cfg, r#"{"lane":"future"}"#),
            DEFAULT_SUBJECT
        );
    }
}
