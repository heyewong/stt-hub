//! stt-hub NAS Server。
//!
//! 这是 NAS 上的正式控制面：canonical Job、SQLite WAL、outbox 派发、
//! JetStream 任务投递、worker 内部协议与只读公开 API 都在这个进程里。
//! Worker 仍是独立的 Python 推理进程；本服务端不加载 torch/WhisperX。
//!
//! 运行：
//!   STT_RUST_STORE=memory            （默认，行为与段 2 一致）
//!   STT_RUST_STORE=sqlite STT_RUST_DB=./jobs.sqlite

mod artifacts;
mod dispatch;
mod execution;
mod internal;
mod retention;
mod s3;
mod storage;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, MatchedPath, Multipart, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use std::path::PathBuf;
use storage::{CancelOutcome, Job, JobStore, MemoryStore, SqliteStore};

const STATES: [&str; 6] = [
    "queued",
    "submitting",
    "processing",
    "completed",
    "failed",
    "cancelled",
];
const MAX_UPLOAD_BYTES: usize = 262_144_000;
const DEFAULT_PAGE: usize = 50;

// --------------------------------------------------------------------------
// 时间
// --------------------------------------------------------------------------

fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn iso(epoch: i64) -> String {
    let days = epoch.div_euclid(86_400);
    let secs = epoch.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y,
        m,
        d,
        secs / 3_600,
        (secs % 3_600) / 60,
        secs % 60
    )
}

fn now_iso() -> String {
    iso(now_epoch())
}

fn hex32() -> String {
    use rand::RngCore;
    let mut buf = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut buf);
    buf.iter().map(|b| format!("{:02x}", b)).collect()
}

// --------------------------------------------------------------------------
// 错误封套
// --------------------------------------------------------------------------

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    challenge: bool,
}

impl ApiError {
    fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
            code,
            message: message.into(),
            challenge: false,
        }
    }
    fn invalid(message: impl Into<String>) -> Self {
        Self::new(400, "invalid_request", message)
    }
    fn unsupported(message: impl Into<String>) -> Self {
        Self::new(400, "unsupported_option", message)
    }
    fn not_found() -> Self {
        Self::new(404, "not_found", "resource not found")
    }
    fn invalid_state(message: impl Into<String>) -> Self {
        Self::new(409, "invalid_state", message)
    }
    /// 凭据有效但主体被禁用：403 forbidden。
    /// 与 401 的区别是「你是谁我知道，但你不能用」——混成 401 会让客户端去刷新 token，
    /// 而刷新永远解决不了禁用。
    fn forbidden() -> Self {
        Self::new(403, "forbidden", "client is disabled")
    }

    fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: "unauthorized",
            message: "authentication required".into(),
            challenge: true,
        }
    }
    fn internal(message: impl Into<String>) -> Self {
        Self::new(500, "internal_error", message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({
            "error": {
                "code": self.code,
                "message": self.message,
                "retryable": false,
                "request_id": format!("req_{}", hex32()),
            }
        });
        let mut resp = (self.status, axum::Json(body)).into_response();
        if self.challenge {
            resp.headers_mut().insert(
                "www-authenticate",
                axum::http::HeaderValue::from_static("Bearer realm=\"stt-hub\""),
            );
        }
        resp
    }
}

// --------------------------------------------------------------------------
// 任务视图
// --------------------------------------------------------------------------

fn result_links(job: &Job) -> Value {
    let base = format!("/v1/transcriptions/{}", job.id);
    // 回收后仍能查到 Job，但内容确实不存在了：链接给 null，而不是给一个必然 404 的地址。
    if job.status == "completed" && job.artifacts_cleaned_at.is_none() {
        json!({
            "json": format!("{}/result", base),
            // DEF-001 已修：txt/srt 与 Python 实现同步改为 /artifact/{fmt}。
            // 这条链接曾经指向 /result/artifact/txt —— 一条从未存在过的路由。
            "txt": format!("{}/artifact/txt", base),
            "srt": format!("{}/artifact/srt", base),
        })
    } else {
        json!({ "json": Value::Null, "txt": Value::Null, "srt": Value::Null })
    }
}

fn job_json(job: &Job) -> Value {
    json!({
        "id": job.id,
        "object": "transcription",
        "status": job.status,
        "progress": Value::Null,
        "source": {
            "type": job.source_type,
            "filename": job.filename,
            "size_bytes": job.size_bytes,
            "sha256": job.sha256,
        },
        "model": job.model,
        "language": job.language,
        "diarize": job.diarize,
        "min_speakers": job.min_speakers,
        "max_speakers": job.max_speakers,
        "dispatch_attempts": 0,
        "upstream": { "provider": Value::Null, "request_id": Value::Null },
        "result": result_links(job),
        "error": Value::Null,
        "metadata": job.metadata,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
        "started_at": job.started_at,
        "completed_at": job.completed_at,
        "cancelled_at": job.cancelled_at,
    })
}

const SEGMENT_TEXT: &str = "参考实现的中文转写结果";

fn canonical_result(job: &Job) -> Value {
    json!({
        "alignment_precision": "segment",
        "backend": "whisperx",
        "language": job.language.clone().unwrap_or_else(|| "zh".to_string()),
        "model": job.model.clone().unwrap_or_else(|| "whisperx-large-v3".to_string()),
        "schema_version": "2",
        "segments": [{
            "end": 0.959,
            "speaker": Value::Null,
            "start": 0.2,
            "text": SEGMENT_TEXT,
            "words": [],
        }],
        "text": SEGMENT_TEXT,
    })
}

fn cursor_of(job: &Job) -> String {
    URL_SAFE_NO_PAD.encode(format!("{}|{}", job.created_at, job.id).as_bytes())
}

// --------------------------------------------------------------------------
// 应用状态
// --------------------------------------------------------------------------

#[derive(Clone)]
struct AppState {
    /// (token, client id)。第一个是主 token；可选第二个用于租户隔离用例。
    /// 单 token 时所有任务都属于同一个 client——那时隔离是真空的，套件测不出来。
    clients: Vec<(String, String)>,
    /// 凭据有效但被禁用的 token：用于验证 403 分支。空串表示没配置。
    disabled_token: Option<String>,
    store: Arc<dyn JobStore>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    /// 产物根目录。写路径（完成时）与读路径（HTTP）只通过这里约定的文件名相连。
    storage_root: PathBuf,
    /// `/metrics` 的请求计数。键是 (方法, 路由模板, 状态码)：模板而不是真实路径，
    /// 否则每个 job id 都会长出一条新的时间序列，指标自己就成了泄漏源。
    metrics: Arc<Metrics>,
    /// 执行面。`None` 表示没有 sqlite 库（内存后端），此时走原来的假完成路径——
    /// 契约套件照样过，因为它测的是公开 HTTP 表面，不碰 worker↔server 这条线。
    execution: Option<Arc<execution::ExecutionStore>>,
    /// 内部面的 worker 身份 → 凭据。一个 Server 可以接受多个 Worker；
    /// 身份只用于授权与观测，不用于派发路由（路由由命令的 lane 决定）。
    worker_tokens: HashMap<String, String>,
    /// SourceGrant 的签名密钥。
    grant_key: String,
    /// 内联结果的字节上限（`STT_RUST_INLINE_RESULT_MAX_BYTES`，默认 1 MiB）。
    ///
    /// Python 版同名配置是 `max_inline_result_bytes`，这里对齐成可配置：
    /// 调小它就能让真 worker 走两段式上传（worker 收到 413 会自动改走 artifact），
    /// 这也是验证那条路径的唯一现实办法——否则要造出 >1 MB 的真实转写结果。
    inline_result_max_bytes: usize,
    /// 是否启用「内置模拟 worker」：仅用于契约套件与本地回归。
    ///
    /// 为什么需要它：188 条契约里有 3 条要求任务真的走到 completed，而执行面模式下
    /// 只有真 worker 会完成它们。没有它，纯 Rust 自测就得先起 WSL 里那套 whisperx。
    /// 生产部署不设这个变量，走的是 broker 上的真 worker。
    sim_worker: bool,
}

#[derive(Default)]
struct Metrics {
    requests: std::sync::Mutex<HashMap<(String, String, u16), u64>>,
    /// 请求耗时直方图：键 (方法, 路由模板) → 各桶计数 + Inf 计数 + 微秒总和。
    durations: std::sync::Mutex<HashMap<(String, String), DurationSlot>>,
    /// 派发侧计数，家族名与标签对齐 Python 的
    /// `stt_hub_dispatcher_events_total{event=...}`（闭集，基数由代码决定）。
    dispatcher: std::sync::Mutex<HashMap<String, u64>>,
    /// retention 的最近一次运行与累计回收量。`0` 的语义仍是「从未运行」。
    cleanup: std::sync::Mutex<CleanupSnapshot>,
}

/// 与 Python 版对齐的桶边界（秒）。
const DURATION_BUCKETS: [f64; 6] = [0.005, 0.01, 0.025, 0.1, 0.5, 1.0];

#[derive(Clone, Default)]
struct DurationSlot {
    buckets: [u64; DURATION_BUCKETS.len()],
    count: u64,
    total_micros: u64,
}

#[derive(Clone, Default)]
struct CleanupSnapshot {
    last_run_epoch: i64,
    last_success_epoch: i64,
    last_duration_seconds: f64,
    inputs_deleted: u64,
    results_deleted: u64,
    bytes_reclaimed: u64,
    errors: u64,
}

const DISPATCH_EVENTS: [&str; 15] = [
    "dispatcher_submitted",
    "dispatcher_retried",
    "dispatcher_failed",
    "dispatcher_uncertain",
    "dispatcher_attempts_exhausted",
    "dispatcher_recovered",
    "dispatcher_ack_late",
    "outbox_retired",
    "outbox_raced",
    "reconcile_processing",
    "reconcile_completed",
    "reconcile_upstream_failed",
    "reconcile_requeued",
    "reconcile_cancelled",
    "reconcile_skipped",
];

impl Metrics {
    fn record(&self, method: &str, route: &str, status: u16) {
        let mut g = self.requests.lock().unwrap();
        *g.entry((method.to_string(), route.to_string(), status))
            .or_insert(0) += 1;
    }

    fn record_cleanup(&self, report: &retention::Report, started: i64, seconds: f64) {
        let mut g = self.cleanup.lock().unwrap_or_else(|e| e.into_inner());
        g.last_run_epoch = started;
        if report.errors == 0 {
            g.last_success_epoch = started;
        }
        g.last_duration_seconds = seconds;
        g.inputs_deleted += report.inputs_deleted;
        g.results_deleted += report.results_deleted;
        g.bytes_reclaimed += report.bytes_reclaimed();
        g.errors += report.errors;
    }

    fn record_cleanup_failure(&self, started: i64, seconds: f64) {
        let mut g = self.cleanup.lock().unwrap_or_else(|e| e.into_inner());
        g.last_run_epoch = started;
        g.last_duration_seconds = seconds;
        g.errors += 1;
    }

    fn render(&self, jobs: Vec<Job>, storage_root: &std::path::Path) -> String {
        let mut out = String::new();
        out.push_str("# HELP http_requests_total Completed HTTP requests by route template.\n");
        out.push_str("# TYPE http_requests_total counter\n");
        let mut rows: Vec<((String, String, u16), u64)> = self
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        rows.sort();
        for ((method, route, status), count) in rows {
            out.push_str(&format!(
                "http_requests_total{{method=\"{}\",route=\"{}\",status=\"{}\"}} {}\n",
                method, route, status, count
            ));
        }
        out.push_str("# HELP jobs_by_status Jobs by facade status.\n");
        out.push_str("# TYPE jobs_by_status gauge\n");
        let mut counts: HashMap<String, usize> = HashMap::new();
        for job in &jobs {
            *counts.entry(job.status.clone()).or_insert(0) += 1;
        }
        let mut statuses: Vec<_> = counts.into_iter().collect();
        statuses.sort();
        for (status, n) in statuses {
            out.push_str(&format!("jobs_by_status{{status=\"{}\"}} {}\n", status, n));
        }

        // --- 以下家族与 Python 的 observability.py 对齐 ---
        out.push_str(
            "# HELP http_request_duration_seconds HTTP request latency by route template.\n",
        );
        out.push_str("# TYPE http_request_duration_seconds histogram\n");
        let durations = self.durations.lock().unwrap().clone();
        let mut keys: Vec<((String, String), DurationSlot)> = durations.into_iter().collect();
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        for ((method, route), slot) in keys {
            for (index, bound) in DURATION_BUCKETS.iter().enumerate() {
                out.push_str(&format!(
                    "http_request_duration_seconds_bucket{{method=\"{method}\",route=\"{route}\",le=\"{bound}\"}} {}\n",
                    slot.buckets[index]
                ));
            }
            out.push_str(&format!(
                "http_request_duration_seconds_bucket{{method=\"{method}\",route=\"{route}\",le=\"+Inf\"}} {}\n",
                slot.count
            ));
            out.push_str(&format!(
                "http_request_duration_seconds_sum{{method=\"{method}\",route=\"{route}\"}} {}\n",
                (slot.total_micros as f64) / 1_000_000.0
            ));
            out.push_str(&format!(
                "http_request_duration_seconds_count{{method=\"{method}\",route=\"{route}\"}} {}\n",
                slot.count
            ));
        }

        out.push_str("# HELP stt_hub_dispatcher_events_total Dispatcher, outbox and reconcile decisions by event.\n");
        out.push_str("# TYPE stt_hub_dispatcher_events_total counter\n");
        let snapshot = self.dispatcher.lock().unwrap().clone();
        for event in DISPATCH_EVENTS {
            let value = snapshot.get(event).copied().unwrap_or(0);
            out.push_str(&format!(
                "stt_hub_dispatcher_events_total{{event=\"{event}\"}} {value}\n"
            ));
        }

        out.push_str("# HELP storage_bytes Bytes used by the facade storage root.\n");
        out.push_str("# TYPE storage_bytes gauge\n");
        out.push_str(&format!("storage_bytes {}\n", storage_bytes(storage_root)));

        out.push_str("# HELP stt_hub_storage_high_water_bytes Configured storage high-water threshold; 0 means unlimited.\n");
        out.push_str("# TYPE stt_hub_storage_high_water_bytes gauge\n");
        let high_water: u64 = std::env::var("STT_RUST_STORAGE_HIGH_WATER_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        out.push_str(&format!("stt_hub_storage_high_water_bytes {high_water}\n"));

        let cleanup = self
            .cleanup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        out.push_str("# HELP stt_hub_cleanup_last_run_epoch Unix time of the last retention pass; 0 means never run.\n");
        out.push_str("# TYPE stt_hub_cleanup_last_run_epoch gauge\n");
        out.push_str(&format!(
            "stt_hub_cleanup_last_run_epoch {}\n",
            cleanup.last_run_epoch
        ));
        out.push_str("# HELP stt_hub_cleanup_last_success_epoch Unix time of the last retention pass without errors; 0 means none yet.\n");
        out.push_str("# TYPE stt_hub_cleanup_last_success_epoch gauge\n");
        out.push_str(&format!(
            "stt_hub_cleanup_last_success_epoch {}\n",
            cleanup.last_success_epoch
        ));
        out.push_str(
            "# HELP stt_hub_cleanup_last_duration_seconds Duration of the last retention pass.\n",
        );
        out.push_str("# TYPE stt_hub_cleanup_last_duration_seconds gauge\n");
        out.push_str(&format!(
            "stt_hub_cleanup_last_duration_seconds {}\n",
            cleanup.last_duration_seconds
        ));
        out.push_str(
            "# HELP stt_hub_cleanup_inputs_deleted_total Source files removed by retention.\n",
        );
        out.push_str("# TYPE stt_hub_cleanup_inputs_deleted_total counter\n");
        out.push_str(&format!(
            "stt_hub_cleanup_inputs_deleted_total {}\n",
            cleanup.inputs_deleted
        ));
        out.push_str("# HELP stt_hub_cleanup_results_deleted_total Result artifact directories removed by retention.\n");
        out.push_str("# TYPE stt_hub_cleanup_results_deleted_total counter\n");
        out.push_str(&format!(
            "stt_hub_cleanup_results_deleted_total {}\n",
            cleanup.results_deleted
        ));
        out.push_str("# HELP stt_hub_cleanup_bytes_reclaimed_total Bytes removed by retention.\n");
        out.push_str("# TYPE stt_hub_cleanup_bytes_reclaimed_total counter\n");
        out.push_str(&format!(
            "stt_hub_cleanup_bytes_reclaimed_total {}\n",
            cleanup.bytes_reclaimed
        ));
        out.push_str("# HELP stt_hub_cleanup_errors_total Retention errors.\n");
        out.push_str("# TYPE stt_hub_cleanup_errors_total counter\n");
        out.push_str(&format!(
            "stt_hub_cleanup_errors_total {}\n",
            cleanup.errors
        ));
        out
    }

    fn bump(&self, event: &str) {
        let mut g = self.dispatcher.lock().unwrap();
        *g.entry(event.to_string()).or_insert(0) += 1;
    }

    fn observe(&self, method: &str, route: &str, seconds: f64) {
        let mut g = self.durations.lock().unwrap();
        let slot = g
            .entry((method.to_string(), route.to_string()))
            .or_default();
        for (index, bound) in DURATION_BUCKETS.iter().enumerate() {
            if seconds <= *bound {
                slot.buckets[index] += 1;
            }
        }
        slot.count += 1;
        slot.total_micros += (seconds * 1_000_000.0) as u64;
    }
}

/// 递归统计存储根占用（与 Python 的 storage_bytes 同义）。
fn storage_bytes(root: &std::path::Path) -> u64 {
    fn walk(path: &std::path::Path) -> u64 {
        let mut total = 0;
        let Ok(entries) = std::fs::read_dir(path) else {
            return 0;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                total += walk(&entry.path());
            } else {
                total += meta.len();
            }
        }
        total
    }
    walk(root)
}

/// 记录每个已完成请求的 (方法, 路由模板, 状态码)。
/// 用 MatchedPath 而不是原始 URI：只有模板才是有限集合。
async fn record_request(
    State(st): State<AppState>,
    req: axum::extract::Request,
    next: Next,
) -> Response {
    let method = req.method().to_string();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map(|m| m.as_str().to_string())
        .unwrap_or_else(|| "unmatched".to_string());
    let started = std::time::Instant::now();
    let resp = next.run(req).await;
    let elapsed = started.elapsed().as_secs_f64();
    st.metrics.record(&method, &route, resp.status().as_u16());
    st.metrics.observe(&method, &route, elapsed);
    resp
}

/// `/metrics`：Prometheus 文本。与 Python 实现一致——公开、无鉴权、不含任务 id。
async fn metrics(State(st): State<AppState>) -> Response {
    let jobs = st.store.list(None, None, None, 500);
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        st.metrics.render(jobs, &st.storage_root),
    )
        .into_response()
}

fn client_of(headers: &HeaderMap, st: &AppState) -> Result<String, ApiError> {
    let got = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    // 禁用判断放在「认得出这个 token」之后、返回 client 之前：
    // 未知 token 仍是 401，已禁用的 token 是 403。
    if let Some(disabled) = &st.disabled_token {
        if !disabled.is_empty() && got == format!("Bearer {disabled}") {
            return Err(ApiError::forbidden());
        }
    }
    st.clients
        .iter()
        .find(|(token, _)| got == format!("Bearer {token}"))
        .map(|(_, id)| id.clone())
        .ok_or_else(ApiError::unauthorized)
}

// --------------------------------------------------------------------------
// 健康检查
// --------------------------------------------------------------------------

async fn healthz() -> impl IntoResponse {
    axum::Json(json!({ "status": "ok" }))
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    // 存储可读是唯一真正的就绪判据：能对不存在的 id 给出「没有」就算通
    let store_ok = state.store.get("__readyz_probe__").is_none();
    axum::Json(json!({
        "ready": store_ok,
        "checks": [
            { "check": "store", "ok": store_ok, "detail": "keyset 读探测" },
            { "check": "publisher", "ok": true, "detail": "not applicable in spike" },
        ],
    }))
}

// --------------------------------------------------------------------------
// 表单
// --------------------------------------------------------------------------

#[derive(Default)]
struct Form {
    fields: HashMap<String, String>,
    file: Option<(String, String, Vec<u8>)>,
}

async fn parse_form(mut mp: Multipart) -> Result<Form, ApiError> {
    let mut form = Form::default();
    while let Some(field) = mp
        .next_field()
        .await
        .map_err(|_| ApiError::invalid("request validation failed"))?
    {
        let name = field.name().unwrap_or("").to_string();
        let filename = field.file_name().map(|s| s.to_string());
        let ctype = field
            .content_type()
            .map(|s| s.to_string())
            .unwrap_or_else(|| "application/octet-stream".to_string());
        let bytes = field
            .bytes()
            .await
            .map_err(|_| ApiError::invalid("request validation failed"))?;
        if name == "file" {
            form.file = Some((filename.unwrap_or_default(), ctype, bytes.to_vec()));
        } else {
            form.fields
                .insert(name, String::from_utf8_lossy(&bytes).to_string());
        }
    }
    Ok(form)
}

fn parse_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" | "" => Some(false),
        _ => None,
    }
}

fn parse_int(field: &str, raw: &str) -> Result<i64, ApiError> {
    let value: i64 = raw
        .trim()
        .parse()
        .map_err(|_| ApiError::invalid(format!("{} must be an integer", field)))?;
    if !(1..=1000).contains(&value) {
        return Err(ApiError::invalid(format!(
            "{} must be an integer between 1 and 1000",
            field
        )));
    }
    Ok(value)
}

struct Options {
    model: Option<String>,
    language: Option<String>,
    diarize: bool,
    min_speakers: Option<i64>,
    max_speakers: Option<i64>,
    /// 能力 lane：`gpu`（默认）或 `cpu`。这是路由提示，不是执行能力；
    /// 不做自动判定——同一份音频在不同机器上都能转写，服务端替用户猜硬件
    /// 只会让「为什么这次变慢了」变成不可解释的行为。
    lane: String,
    metadata: Value,
}

fn parse_options(fields: &HashMap<String, String>) -> Result<Options, ApiError> {
    let model = fields.get("model").cloned().filter(|s| !s.is_empty());
    if let Some(m) = &model {
        if m.chars().count() > 128 {
            return Err(ApiError::invalid("model must be at most 128 characters"));
        }
    }
    let language = fields.get("language").cloned().filter(|s| !s.is_empty());
    if let Some(l) = &language {
        if l.chars().count() > 32 {
            return Err(ApiError::invalid("language must be at most 32 characters"));
        }
    }
    let diarize = match fields.get("diarize") {
        Some(raw) => {
            parse_bool(raw).ok_or_else(|| ApiError::invalid("diarize must be true or false"))?
        }
        None => false,
    };
    let min_speakers = fields
        .get("min_speakers")
        .filter(|s| !s.is_empty())
        .map(|s| parse_int("min_speakers", s))
        .transpose()?;
    let max_speakers = fields
        .get("max_speakers")
        .filter(|s| !s.is_empty())
        .map(|s| parse_int("max_speakers", s))
        .transpose()?;
    if let (Some(lo), Some(hi)) = (min_speakers, max_speakers) {
        if lo > hi {
            return Err(ApiError::invalid(
                "min_speakers must not be greater than max_speakers",
            ));
        }
    }
    let metadata = match fields.get("metadata") {
        Some(raw) if !raw.is_empty() => {
            let parsed: Value = serde_json::from_str(raw)
                .map_err(|_| ApiError::invalid("metadata must be a JSON object"))?;
            if !parsed.is_object() {
                return Err(ApiError::invalid("metadata must be a JSON object"));
            }
            if raw.len() > 8192 {
                return Err(ApiError::invalid("metadata is too large"));
            }
            parsed
        }
        _ => json!({}),
    };
    let lane = match fields.get("lane") {
        Some(raw) if !raw.trim().is_empty() => {
            let value = raw.trim().to_ascii_lowercase();
            if !["gpu", "cpu"].contains(&value.as_str()) {
                return Err(ApiError::invalid("lane must be gpu or cpu"));
            }
            value
        }
        _ => "gpu".to_string(),
    };
    Ok(Options {
        model,
        language,
        diarize,
        min_speakers,
        max_speakers,
        lane,
        metadata,
    })
}

fn fingerprint(sha: &str, opts: &Options, extra: &[(&str, String)]) -> String {
    let mut h = Sha256::new();
    h.update(sha.as_bytes());
    h.update(opts.model.clone().unwrap_or_default().as_bytes());
    h.update(opts.language.clone().unwrap_or_default().as_bytes());
    h.update([opts.diarize as u8]);
    h.update(opts.lane.as_bytes());
    h.update(format!("{:?}{:?}", opts.min_speakers, opts.max_speakers).as_bytes());
    h.update(serde_json::to_vec(&opts.metadata).unwrap_or_default());
    for (k, v) in extra {
        h.update(k.as_bytes());
        h.update(v.as_bytes());
    }
    format!("{:x}", h.finalize())
}

// --------------------------------------------------------------------------
// /v1/speech_to_text：同步兼容 profile
// --------------------------------------------------------------------------
//
// 这是 MiniMax 风格的消费方兼容层，不是第二条执行路径：请求仍先落成
// canonical Job，再由这里做有界等待和结果整形。超时不会取消 Job。

const SPEECH_ALLOWED_FIELDS: [&str; 11] = [
    "file",
    "model",
    "language",
    "response_format",
    "timestamp_level",
    "stream",
    "diarize",
    "min_speakers",
    "max_speakers",
    "metadata",
    // 本实现的扩展：允许兼容层显式选择能力 lane。缺省仍是 gpu，
    // 主流消费方不传这个字段时行为不变。
    "lane",
];

fn normalise_speech_form(form: &mut Form) -> Result<(), ApiError> {
    if let Some(unknown) = form
        .fields
        .keys()
        .find(|name| !SPEECH_ALLOWED_FIELDS.contains(&name.as_str()))
    {
        let _ = unknown;
        return Err(ApiError::invalid("request contains unsupported fields"));
    }

    let response_format = form
        .fields
        .get("response_format")
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .unwrap_or("verbose_json");
    if response_format != "verbose_json" {
        return Err(ApiError::unsupported(
            "response_format supports verbose_json only",
        ));
    }
    form.fields
        .insert("response_format".into(), "verbose_json".into());

    let timestamp_level = form
        .fields
        .get("timestamp_level")
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .unwrap_or("sentence");
    if timestamp_level != "sentence" {
        return Err(ApiError::unsupported(
            "timestamp_level supports sentence only",
        ));
    }
    form.fields
        .insert("timestamp_level".into(), "sentence".into());

    let stream = match form.fields.get("stream") {
        Some(raw) if !raw.trim().is_empty() => {
            parse_bool(raw).ok_or_else(|| ApiError::invalid("stream must be true or false"))?
        }
        _ => false,
    };
    if stream {
        return Err(ApiError::unsupported(
            "streaming responses are not supported",
        ));
    }
    form.fields.insert("stream".into(), "false".into());

    let diarize = match form.fields.get("diarize") {
        Some(raw) if !raw.trim().is_empty() => {
            parse_bool(raw).ok_or_else(|| ApiError::invalid("diarize must be true or false"))?
        }
        // 这个 profile 的第一个消费方已经在解析 speaker 标签，默认开启更符合它的
        // 既有行为；不想要的客户端要显式发 diarize=false。
        _ => true,
    };
    form.fields.insert(
        "diarize".into(),
        if diarize { "true" } else { "false" }.into(),
    );
    Ok(())
}

fn speech_response_from_canonical(document: &Value) -> Result<Value, ()> {
    let text = document.get("text").and_then(|v| v.as_str()).ok_or(())?;
    let language = document
        .get("language")
        .and_then(|v| v.as_str())
        .ok_or(())?;
    let raw_segments = document
        .get("segments")
        .and_then(|v| v.as_array())
        .ok_or(())?;

    let mut segments = Vec::with_capacity(raw_segments.len());
    let mut speakers: Vec<String> = Vec::new();
    let mut duration: Option<f64> = None;
    for (index, raw) in raw_segments.iter().enumerate() {
        let segment_text = raw.get("text").and_then(|v| v.as_str()).ok_or(())?;
        let start = raw
            .get("start")
            .and_then(|v| v.as_f64())
            .filter(|v| v.is_finite());
        let end = raw
            .get("end")
            .and_then(|v| v.as_f64())
            .filter(|v| v.is_finite());
        if let Some(value) = end.filter(|v| *v >= 0.0) {
            duration = Some(duration.map_or(value, |current| current.max(value)));
        }
        let speaker = raw
            .get("speaker")
            .and_then(|v| v.as_str())
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        if let Some(label) = &speaker {
            if !speakers.contains(label) {
                speakers.push(label.clone());
            }
        }
        let mut segment = json!({
            "id": index,
            "text": segment_text,
            "start": start,
            "end": end,
            "speaker": speaker,
        });
        if let Some(words) = raw.get("words").and_then(Value::as_array) {
            segment["words"] = Value::Array(words.clone());
        }
        segments.push(segment);
    }

    Ok(json!({
        "text": text,
        "language": language,
        "duration": duration,
        "segments": segments,
        "n_speakers": if speakers.is_empty() { Value::Null } else { json!(speakers.len()) },
    }))
}

fn speech_wait_seconds() -> u64 {
    std::env::var("STT_RUST_SPEECH_SYNC_WAIT_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30)
}

async fn wait_for_speech_result(
    state: &AppState,
    owner: &str,
    job_id: &str,
) -> Result<Response, ApiError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(speech_wait_seconds());
    loop {
        let job = state
            .store
            .get(job_id)
            .filter(|j| j.owner == owner)
            .ok_or_else(ApiError::not_found)?;
        match job.status.as_str() {
            "completed" => {
                if job.artifacts_cleaned_at.is_some() {
                    return Err(ApiError::not_found());
                }
                let bytes = artifacts::read(&state.storage_root, job_id, "json")
                    .ok_or_else(|| ApiError::internal("result artifact is missing"))?;
                let document: Value = serde_json::from_slice(&bytes)
                    .map_err(|_| ApiError::internal("result artifact is not valid JSON"))?;
                let body = speech_response_from_canonical(&document)
                    .map_err(|_| ApiError::internal("result artifact is not a canonical result"))?;
                return Ok(axum::Json(body).into_response());
            }
            "failed" => {
                return Err(ApiError::new(
                    502,
                    "upstream_failed",
                    "transcription failed",
                ))
            }
            "cancelled" => {
                return Err(ApiError::invalid_state("transcription was cancelled"));
            }
            _ => {}
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(ApiError::new(
                504,
                "upstream_timeout",
                "transcription did not complete before the synchronous wait limit",
            ));
        }
        tokio::time::sleep(Duration::from_millis(100).min(deadline - now)).await;
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("{:x}", h.finalize())
}

// --------------------------------------------------------------------------
// 创建
// --------------------------------------------------------------------------

/// 假派发：queued → submitting（派发中）→ processing（worker 已接手）→ completed。
///
/// 真实 Server 的这三跳分别由 facade、NATS 发布确认、worker 回执驱动；
/// 这里用时间替代，是为了让 `submitting` 这个状态在契约面上真的会出现——
/// 否则「状态集合里有 submitting」就成了永远不会发生的摆设。
fn spawn_completion(state: AppState, id: String) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        if !state
            .store
            .transition(&id, "queued", "submitting", &now_iso(), "dispatch")
        {
            return; // 已被取消
        }
        tokio::time::sleep(Duration::from_millis(90)).await;
        if !state
            .store
            .transition(&id, "submitting", "processing", &now_iso(), "worker_ack")
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        if !state
            .store
            .transition(&id, "processing", "completed", &now_iso(), "worker_result")
        {
            return;
        }
        // 落盘：写路径。读路径在 get_result / get_artifact 里，两者只共享文件名约定。
        if let Some(job) = state.store.get(&id) {
            match artifacts::write_all(&state.storage_root, &id, &canonical_result(&job)) {
                Ok((json, txt, srt)) => {
                    println!("artifacts: {} json={}B txt={}B srt={}B", id, json, txt, srt)
                }
                Err(e) => println!("artifacts: {} 写入失败: {}", id, e),
            }
        }
    });
}

/// 把上传的源字节落到 `storage_root/sources/<job_id>.bin`，并把相对路径写进任务。
///
/// 相对路径（而不是绝对路径）是刻意的：绝对路径会随部署漂移，而 locator 会被存进
/// 数据库；用相对路径 + 存储根解析，换机器只需要换存储根。
fn persist_source(state: &AppState, job: &mut crate::storage::Job, bytes: &[u8]) {
    let rel = format!("sources/{}.bin", job.id);
    let path = state.storage_root.join(&rel);
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match std::fs::write(&path, bytes) {
        Ok(()) => job.source_locator = Some(rel),
        Err(e) => println!("source: {} 写入失败: {}", job.id, e),
    }
}

/// 写「命令意图」并把任务推进到 `submitting`。
///
/// 消息体只带路由元数据，不带音频、不带路径、不带 token（规格 §3）：命令走 broker，
/// broker 上的东西不该有能力泄漏用户内容。
fn metadata_wants_word_timestamps(metadata: &Value) -> bool {
    metadata
        .get("openai")
        .and_then(|preference| preference.get("timestamp_granularities"))
        .and_then(Value::as_array)
        .map(|values| values.iter().any(|value| value.as_str() == Some("word")))
        .unwrap_or(false)
}

fn wants_word_timestamps(job: &Job) -> bool {
    metadata_wants_word_timestamps(&job.metadata)
}

fn create_command_for(state: &AppState, job: &crate::storage::Job, lane: &str) {
    let Some(exec) = state.execution.clone() else {
        return;
    };
    let command_id = format!("cmd_{}", hex32());
    let mut required: Vec<&str> = Vec::new();
    if wants_word_timestamps(job) {
        required.push("word_timestamps");
    }
    if job.diarize || job.min_speakers.is_some() || job.max_speakers.is_some() {
        required.push("diarization");
    }
    let mut payload = json!({
        "schema": "stt.command",
        "protocol_version": "1",
        "command_id": command_id.clone(),
        "job_id": job.id,
        "source_type": job.source_type,
        // 消费侧按 lane 选择 durable consumer；没有 lane 的旧命令默认走 GPU。
        // 这个字段不参与 worker 的能力判断，能力仍由 required_capabilities 决定。
        "lane": lane,
        "required_capabilities": required,
    });
    if let Some(model) = &job.model {
        payload["model"] = json!(model);
    }
    if let Some(language) = &job.language {
        payload["language"] = json!(language);
    }
    if let Err(e) = exec.create_command(&job.id, &command_id, &payload.to_string()) {
        println!("dispatch: {} 写命令失败: {}", job.id, e);
        return;
    }
    state
        .store
        .transition(&job.id, "queued", "submitting", &now_iso(), "dispatch");
    if state.sim_worker {
        spawn_simulated_worker(state.clone(), job.id.clone(), command_id);
    }
}

/// 内置模拟 worker：走**和真 worker 同一套**执行面方法（begin → 产物 → complete），
/// 不是绕过协议直接改状态。这样契约套件在纯 Rust 侧也能跑到 completed，而真部署里
/// 换成 broker 上的真 worker 时，走的是同一条路径。
fn spawn_simulated_worker(state: AppState, job_id: String, command_id: String) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        let Some(exec) = state.execution.clone() else {
            return;
        };
        let Some(job) = state.store.get(&job_id) else {
            return;
        };
        let request = execution::BeginRequest {
            command_id: command_id.clone(),
            job_id: job_id.clone(),
            incarnation: "inc_simulatedworker".to_string(),
            start_request_id: format!("sr_{}", hex32()),
            worker_id: "simulated-worker".to_string(),
            delivery_count: 1,
            redelivered: false,
        };
        let Ok(outcome) = exec.begin_attempt(&request) else {
            return;
        };
        let Some(attempt_id) = outcome.attempt_id else {
            return;
        };
        tokio::time::sleep(Duration::from_millis(120)).await;
        let canonical = canonical_result(&job);
        let bytes = match serde_json::to_vec(&canonical) {
            Ok(b) => b,
            Err(_) => return,
        };
        let sha = sha256_hex(&bytes);
        let Ok(artifact_id) = exec.store_artifact(&job_id, &attempt_id, &sha, bytes.len() as i64)
        else {
            return;
        };
        let dir = state.storage_root.join("results").join(&job_id);
        let _ = std::fs::create_dir_all(&dir);
        if std::fs::write(dir.join(format!("{artifact_id}.json")), &bytes).is_err() {
            return;
        }
        // 先把产物文件写全，再翻状态：契约里有用例看到 completed 就立刻去取三个产物，
        // 反序会在两者之间留一个「状态已完成、文件还没落」的窗口。
        let _ = artifacts::write_all(&state.storage_root, &job_id, &canonical);
        let _ = exec.commit_artifact(&job_id, &attempt_id, &artifact_id, &sha, bytes.len() as i64);
    });
}

fn new_job(
    opts: &Options,
    owner: &str,
    filename: String,
    size_bytes: u64,
    sha: String,
    metadata: Value,
) -> Job {
    let now = now_iso();
    Job {
        id: format!("tr_{}", hex32()),
        owner: owner.to_string(),
        status: "queued".into(),
        source_type: "upload".into(),
        filename,
        size_bytes,
        sha256: sha,
        model: opts.model.clone(),
        language: opts.language.clone(),
        diarize: opts.diarize,
        min_speakers: opts.min_speakers,
        max_speakers: opts.max_speakers,
        metadata,
        source_locator: None,
        source_cleaned_at: None,
        artifacts_cleaned_at: None,
        created_at: now.clone(),
        updated_at: now,
        started_at: None,
        completed_at: None,
        cancelled_at: None,
    }
}

/// 读取 worker 身份表。
///
/// 兼容两种写法：
/// * `STT_RUST_WORKERS={"w1":"...","mac1":"..."}`（JSON，token 可含逗号/冒号）
/// * `STT_RUST_WORKERS=w1:...,mac1:...`（简单部署，token 不能含逗号）
///
/// 旧的单 token 配置仍然有效：`STT_RUST_WORKER_TOKEN` 会绑定到
/// `STT_RUST_WORKER_ID`（缺省 `w1`），这样已有 4070 的 `server.env` 不需要改。
fn parse_worker_tokens() -> HashMap<String, String> {
    let grouped = std::env::var("STT_RUST_WORKERS").ok();
    let legacy_token = std::env::var("STT_RUST_WORKER_TOKEN").ok();
    let legacy_id = std::env::var("STT_RUST_WORKER_ID").ok();
    parse_worker_tokens_from(
        grouped.as_deref(),
        legacy_token.as_deref(),
        legacy_id.as_deref(),
    )
}

fn parse_worker_tokens_from(
    grouped: Option<&str>,
    legacy_token: Option<&str>,
    legacy_id: Option<&str>,
) -> HashMap<String, String> {
    let mut tokens = HashMap::new();
    if let Some(raw) = grouped {
        let raw = raw.trim();
        if raw.starts_with('{') {
            if let Ok(parsed) = serde_json::from_str::<HashMap<String, String>>(raw) {
                for (id, token) in parsed {
                    if !id.trim().is_empty() && !token.is_empty() {
                        tokens.insert(id.trim().to_string(), token);
                    }
                }
            }
        } else {
            for pair in raw.split(',') {
                if let Some((id, token)) = pair.split_once(':') {
                    if !id.trim().is_empty() && !token.is_empty() {
                        tokens.insert(id.trim().to_string(), token.to_string());
                    }
                }
            }
        }
    }
    if let Some(token) = legacy_token {
        if !token.is_empty() {
            let id = legacy_id.filter(|id| !id.is_empty()).unwrap_or("w1");
            tokens.insert(id.to_string(), token.to_string());
        }
    }
    tokens
}

/// 幂等键的作用域是 (client, key)：不同租户用同一个 key 不该互相顶掉。
fn scoped_idem_key(owner: &str, key: &str) -> String {
    format!("{owner}\u{1}{key}")
}

fn idempotent_lookup(
    state: &AppState,
    owner: &str,
    key: &Option<String>,
    fp: &str,
) -> Result<Option<Job>, ApiError> {
    let Some(key) = key else { return Ok(None) };
    let key = &scoped_idem_key(owner, key);
    match state.store.idem_get(key) {
        Some((stored_fp, job_id)) if &stored_fp == fp => Ok(state.store.get(&job_id)),
        Some(_) => Err(ApiError::new(
            409,
            "idempotency_conflict",
            "Idempotency-Key was reused with a different request",
        )),
        None => Ok(None),
    }
}

fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

async fn create_upload(
    State(state): State<AppState>,
    headers: HeaderMap,
    mp: Multipart,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    let form = parse_form(mp).await?;
    let opts = parse_options(&form.fields)?;

    let Some((filename, _ctype, bytes)) = form.file.clone() else {
        return Err(ApiError::invalid("request validation failed"));
    };
    if filename.is_empty() {
        return Err(ApiError::invalid("file must be uploaded as a file part"));
    }
    if bytes.is_empty() {
        return Err(ApiError::invalid("uploaded file is empty"));
    }
    if bytes.len() > MAX_UPLOAD_BYTES {
        return Err(ApiError::new(
            413,
            "payload_too_large",
            format!("upload exceeds the {} byte limit", MAX_UPLOAD_BYTES),
        ));
    }

    let sha = sha256_hex(&bytes);
    let fp = fingerprint(&sha, &opts, &[]);
    let key = idempotency_key(&headers);
    if let Some(existing) = idempotent_lookup(&state, &owner, &key, &fp)? {
        return Ok((StatusCode::ACCEPTED, axum::Json(job_json(&existing))).into_response());
    }

    let metadata = opts.metadata.clone();
    let mut job = new_job(&opts, &owner, filename, bytes.len() as u64, sha, metadata);
    // 执行面模式下源字节必须先落盘：worker 之后要通过 source-content 取到它们。
    if state.execution.is_some() {
        persist_source(&state, &mut job, &bytes);
    }
    state
        .store
        .insert(&job)
        .map_err(|e| ApiError::internal(format!("无法写入任务: {e}")))?;
    if let Some(key) = &key {
        state
            .store
            .idem_put(&scoped_idem_key(&owner, key), &fp, &job.id);
    }
    if state.execution.is_some() {
        create_command_for(&state, &job, &opts.lane);
    } else {
        spawn_completion(state.clone(), job.id.clone());
    }
    Ok((StatusCode::ACCEPTED, axum::Json(job_json(&job))).into_response())
}

async fn speech_to_text(
    State(state): State<AppState>,
    headers: HeaderMap,
    mp: Multipart,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    let mut form = parse_form(mp).await?;
    normalise_speech_form(&mut form)?;
    let opts = parse_options(&form.fields)?;
    if opts.model.is_none() {
        return Err(ApiError::invalid("model is required"));
    }

    let Some((filename, _ctype, bytes)) = form.file.clone() else {
        return Err(ApiError::invalid("request validation failed"));
    };
    if filename.is_empty() {
        return Err(ApiError::invalid("file must be uploaded as a file part"));
    }
    if bytes.is_empty() {
        return Err(ApiError::invalid("uploaded file is empty"));
    }
    if bytes.len() > MAX_UPLOAD_BYTES {
        return Err(ApiError::new(
            413,
            "payload_too_large",
            format!("upload exceeds the {} byte limit", MAX_UPLOAD_BYTES),
        ));
    }

    let sha = sha256_hex(&bytes);
    let fp = fingerprint(&sha, &opts, &[("profile", "speech_to_text".into())]);
    let key = idempotency_key(&headers);
    if let Some(existing) = idempotent_lookup(&state, &owner, &key, &fp)? {
        return wait_for_speech_result(&state, &owner, &existing.id).await;
    }

    let metadata = opts.metadata.clone();
    let mut job = new_job(&opts, &owner, filename, bytes.len() as u64, sha, metadata);
    if state.execution.is_some() {
        persist_source(&state, &mut job, &bytes);
    }
    state
        .store
        .insert(&job)
        .map_err(|e| ApiError::internal(format!("无法写入任务: {e}")))?;
    if let Some(key) = &key {
        state
            .store
            .idem_put(&scoped_idem_key(&owner, key), &fp, &job.id);
    }
    if state.execution.is_some() {
        create_command_for(&state, &job, &opts.lane);
    } else {
        spawn_completion(state.clone(), job.id.clone());
    }
    wait_for_speech_result(&state, &owner, &job.id).await
}

struct OpenAiPref {
    response_format: String,
    granularities: Vec<String>,
    given: bool,
}

fn parse_openai_pref(fields: &HashMap<String, String>) -> Result<OpenAiPref, ApiError> {
    let raw_format = fields.get("response_format").cloned().unwrap_or_default();
    let response_format = if raw_format.trim().is_empty() {
        "json".to_string()
    } else {
        raw_format.trim().to_string()
    };
    if !["json", "verbose_json", "text", "srt"].contains(&response_format.as_str()) {
        return Err(ApiError::invalid(
            "response_format must be one of json, srt, text, verbose_json",
        ));
    }

    let raw = fields
        .get("timestamp_granularities[]")
        .or_else(|| fields.get("timestamp_granularities"))
        .cloned();
    let mut granularities: Vec<String> = Vec::new();
    let mut given = false;
    if let Some(raw) = raw {
        if raw.trim().is_empty() {
            return Err(ApiError::invalid(
                "timestamp_granularities must not be empty",
            ));
        }
        given = true;
        for part in raw.split(',') {
            let part = part.trim().to_string();
            if part.is_empty() {
                continue;
            }
            if !["segment", "word"].contains(&part.as_str()) {
                return Err(ApiError::unsupported(format!(
                    "timestamp_granularities '{}' is not supported in M1; character-level alignment is planned for M2",
                    part
                )));
            }
            if !granularities.contains(&part) {
                granularities.push(part);
            }
        }
    }
    if granularities.is_empty() {
        granularities.push("segment".to_string());
    }
    Ok(OpenAiPref {
        response_format,
        granularities,
        given,
    })
}

async fn openai_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    mp: Multipart,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    let form = parse_form(mp).await?;
    let pref = parse_openai_pref(&form.fields)?;
    let mut opts = parse_options(&form.fields)?;
    if opts.model.is_none() {
        opts.model = Some("whisperx-large-v3".to_string());
    }

    let Some((filename, _ctype, bytes)) = form.file.clone() else {
        return Err(ApiError::invalid("request validation failed"));
    };
    if filename.is_empty() {
        return Err(ApiError::invalid("file must be uploaded as a file part"));
    }
    if bytes.is_empty() {
        return Err(ApiError::invalid("uploaded file is empty"));
    }

    let mut metadata = opts.metadata.clone();
    if pref.response_format != "json" || pref.given {
        let mut openai = Map::new();
        openai.insert(
            "artifacts".into(),
            json!({
                "json": true,
                "srt": pref.response_format == "srt",
                "txt": matches!(pref.response_format.as_str(), "text" | "srt"),
            }),
        );
        openai.insert("response_format".into(), json!(pref.response_format));
        openai.insert(
            "timestamp_granularities".into(),
            json!(pref.granularities.clone()),
        );
        openai.insert("timestamp_granularities_given".into(), json!(pref.given));
        if let Some(map) = metadata.as_object_mut() {
            map.insert("openai".into(), Value::Object(openai));
        }
    }

    let sha = sha256_hex(&bytes);
    let fp = fingerprint(
        &sha,
        &opts,
        &[
            ("format", pref.response_format.clone()),
            ("gran", pref.granularities.join(",")),
        ],
    );
    let key = idempotency_key(&headers);
    if let Some(existing) = idempotent_lookup(&state, &owner, &key, &fp)? {
        return Ok((StatusCode::ACCEPTED, axum::Json(job_json(&existing))).into_response());
    }

    let mut job = new_job(&opts, &owner, filename, bytes.len() as u64, sha, metadata);
    // 执行面模式下源字节必须先落盘：worker 之后要通过 source-content 取到它们。
    if state.execution.is_some() {
        persist_source(&state, &mut job, &bytes);
    }
    state
        .store
        .insert(&job)
        .map_err(|e| ApiError::internal(format!("无法写入任务: {e}")))?;
    if let Some(key) = &key {
        state
            .store
            .idem_put(&scoped_idem_key(&owner, key), &fp, &job.id);
    }
    if state.execution.is_some() {
        create_command_for(&state, &job, &opts.lane);
    } else {
        spawn_completion(state.clone(), job.id.clone());
    }
    Ok((StatusCode::ACCEPTED, axum::Json(job_json(&job))).into_response())
}

async fn from_url(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    let _owner = client_of(&headers, &state)?;
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    if parsed.get("source").is_none() {
        return Err(ApiError::invalid("source is required"));
    }
    Err(ApiError::invalid("request validation failed"))
}

async fn from_object(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let Some(source) = parsed.get("source").and_then(|v| v.as_object()) else {
        return Err(ApiError::invalid("source is required"));
    };
    // 只接受 garage：跨端点兜底（拿 url 打 from-object）必须拒绝，否则 SSRF 那条
    // 「不许客户端指定地址」的约束会从另一个门漏进来。
    if source.get("type").and_then(|v| v.as_str()) != Some("garage") {
        return Err(ApiError::invalid(
            "source.type must be garage on this endpoint",
        ));
    }
    let bucket = source.get("bucket").and_then(|v| v.as_str()).unwrap_or("");
    let key = source.get("key").and_then(|v| v.as_str()).unwrap_or("");
    if bucket.trim().is_empty() || key.trim().is_empty() {
        return Err(ApiError::invalid(
            "source.bucket and source.key are required",
        ));
    }
    let Some(s3) = crate::s3::S3Config::from_env() else {
        // 没配对象存储：请求本身是对的，配好就能成功，所以是可重试而不是客户端错。
        return Err(ApiError::new(
            503,
            "upstream_unavailable",
            "object source is not configured on this deployment",
        ));
    };
    if let Some(configured) = s3.bucket.as_deref() {
        if configured != bucket {
            // 不回显 bucket：拒绝信息里带上客户端给的值等于确认它存在。
            return Err(ApiError::invalid(
                "source.bucket is not readable by this facade",
            ));
        }
    }

    let mut opts = parse_options(
        &parsed
            .as_object()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
            .collect(),
    )?;
    if opts.model.is_none() {
        opts.model = Some("whisperx-large-v3".to_string());
    }
    let filename = key.rsplit('/').next().unwrap_or(key).to_string();
    let mut metadata = opts.metadata.clone();
    if let Some(obj) = metadata.as_object_mut() {
        obj.insert("bucket".into(), json!(bucket));
        obj.insert("key".into(), json!(key));
        if let Some(version) = source.get("version_id").and_then(|v| v.as_str()) {
            obj.insert("version_id".into(), json!(version));
        }
    } else {
        metadata = json!({"bucket": bucket, "key": key});
    }

    let sha = source
        .get("sha256")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let size = source
        .get("size_bytes")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let job = new_job(&opts, &owner, filename, size, sha, metadata);
    let mut job = job;
    job.source_type = "garage".to_string();
    state
        .store
        .insert(&job)
        .map_err(|e| ApiError::internal(format!("无法写入任务: {e}")))?;
    if state.execution.is_some() {
        create_command_for(&state, &job, &opts.lane);
    } else {
        spawn_completion(state.clone(), job.id.clone());
    }
    Ok((StatusCode::ACCEPTED, axum::Json(job_json(&job))).into_response())
}

// --------------------------------------------------------------------------
// 读取 / 列表 / 取消 / 产物
// --------------------------------------------------------------------------

async fn get_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    // 别人的任务与不存在必须给同一个 404：区分开就等于承认它存在。
    let job = state
        .store
        .get(&id)
        .filter(|j| j.owner == owner)
        .ok_or_else(ApiError::not_found)?;
    Ok(axum::Json(job_json(&job)).into_response())
}

async fn list_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;

    let limit = match params.get("limit") {
        None => DEFAULT_PAGE,
        Some(raw) => {
            let value: i64 = raw
                .trim()
                .parse()
                .map_err(|_| ApiError::invalid("request validation failed"))?;
            if !(1..=100).contains(&value) {
                return Err(ApiError::invalid("limit must be between 1 and 100"));
            }
            value as usize
        }
    };

    if let Some(status) = params.get("status") {
        if !STATES.contains(&status.as_str()) {
            return Err(ApiError::invalid("status must be a facade job state"));
        }
    }

    let after: Option<(String, String)> = match params.get("cursor") {
        None => None,
        Some(raw) => {
            let decoded = URL_SAFE_NO_PAD
                .decode(raw.as_bytes())
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .ok_or_else(|| ApiError::invalid("invalid request"))?;
            let (created, id) = decoded
                .split_once('|')
                .ok_or_else(|| ApiError::invalid("invalid request"))?;
            Some((created.to_string(), id.to_string()))
        }
    };

    let status = params.get("status").map(|s| s.as_str());
    let after_ref = after
        .as_ref()
        .map(|(created, id)| (created.as_str(), id.as_str()));
    // 多取一条用于判断有没有下一页
    let mut jobs = state.store.list(Some(&owner), status, after_ref, limit + 1);
    let more = jobs.len() > limit;
    jobs.truncate(limit);
    let next_cursor = if more {
        jobs.last().map(cursor_of)
    } else {
        None
    };
    let data: Vec<Value> = jobs.iter().map(job_json).collect();
    Ok(axum::Json(json!({ "data": data, "next_cursor": next_cursor })).into_response())
}

async fn cancel_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    let owned = state
        .store
        .get(&id)
        .map(|j| j.owner == owner)
        .unwrap_or(false);
    if !owned {
        return Err(ApiError::not_found());
    }
    match state.store.cancel(&id, &now_iso()) {
        Err(()) => Err(ApiError::not_found()),
        Ok(CancelOutcome::InvalidState) => Err(ApiError::invalid_state(
            "job is not in a state that allows this operation",
        )),
        Ok(CancelOutcome::Cancelled(job)) | Ok(CancelOutcome::Idempotent(job)) => {
            Ok(axum::Json(job_json(&job)).into_response())
        }
    }
}

async fn get_result(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    let job = state
        .store
        .get(&id)
        .filter(|j| j.owner == owner)
        .ok_or_else(ApiError::not_found)?;
    if job.status != "completed" {
        return Err(ApiError::invalid_state("result not ready"));
    }
    if job.artifacts_cleaned_at.is_some() {
        return Err(ApiError::not_found());
    }
    match artifacts::read(&state.storage_root, &id, "json") {
        Some(bytes) => Ok((
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            bytes,
        )
            .into_response()),
        // 完成却没有产物 = 写路径丢了东西。不在这里现算兜底，否则读路径永远发现不了写路径坏了。
        None => Err(ApiError::internal("result artifact is missing")),
    }
}

async fn get_artifact(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, name)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let owner = client_of(&headers, &state)?;
    let job = state
        .store
        .get(&id)
        .filter(|j| j.owner == owner)
        .ok_or_else(ApiError::not_found)?;
    if !["json", "txt", "srt"].contains(&name.as_str()) {
        return Err(ApiError::invalid("unknown artifact name"));
    }
    if job.status != "completed" {
        return Err(ApiError::invalid_state("artifact not ready"));
    }
    if job.artifacts_cleaned_at.is_some() {
        return Err(ApiError::not_found());
    }
    let ctype = match name.as_str() {
        "json" => "application/json",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/x-subrip",
    };
    match artifacts::read(&state.storage_root, &id, &name) {
        Some(bytes) => Ok(([(axum::http::header::CONTENT_TYPE, ctype)], bytes).into_response()),
        None => Err(ApiError::internal("artifact file is missing")),
    }
}

// --------------------------------------------------------------------------
// 路由杂项
// --------------------------------------------------------------------------

async fn method_not_allowed() -> ApiError {
    ApiError::new(405, "invalid_request", "invalid request")
}

async fn operator_denied(headers: HeaderMap) -> ApiError {
    if headers.contains_key("authorization") {
        ApiError::forbidden()
    } else {
        ApiError::unauthorized()
    }
}

async fn not_found() -> ApiError {
    ApiError::not_found()
}

/// 仅当 STT_RUST_ADMIN=1 时注册：本机测试用的停机触发器。
/// 默认不注册，公开面与 Python 实现保持一致（套件不测它）。
async fn admin_shutdown(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let _owner = client_of(&headers, &state)?;
    // 用 notify_one：没人等在 notified() 上时它会把许可存下来，不会丢信号
    let _ = state.shutdown_tx.send(true);
    Ok(axum::Json(json!({ "shutting_down": true })).into_response())
}

/// 仅当 STT_RUST_ADMIN=1 时注册：读出某任务的状态变更历史。
async fn admin_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let _owner = client_of(&headers, &state)?;
    let events: Vec<Value> = state
        .store
        .events(&id)
        .into_iter()
        .map(|e| {
            json!({
                "from": e.from_status,
                "to": e.to_status,
                "at": e.at,
                "reason": e.reason,
            })
        })
        .collect();
    Ok(axum::Json(json!({ "id": id, "events": events })).into_response())
}

/// 停机交接：在飞任务标回 queued（交给下一任进程回收），最后做一次 checkpoint。
fn handoff_and_exit(state: &AppState) {
    let handed = state.store.reconcile_stale(&now_iso()).len();
    state.store.checkpoint();
    println!(
        "shutdown: 交接 {} 个在飞任务 → queued；已 checkpoint",
        handed
    );
    std::process::exit(0);
}

#[tokio::main]
async fn main() {
    let token = std::env::var("STT_RUST_TOKEN").unwrap_or_else(|_| "dev-token".to_string());
    // 第二个 client：给了就参与鉴权，没给就只有单租户。
    let mut clients = vec![(token.clone(), "client-a".to_string())];
    let disabled_token = std::env::var("STT_RUST_TOKEN_DISABLED")
        .ok()
        .filter(|v| !v.trim().is_empty());
    if let Ok(second) = std::env::var("STT_RUST_TOKEN_SECOND") {
        if !second.trim().is_empty() {
            clients.push((second, "client-b".to_string()));
        }
    }
    let port: u16 = std::env::var("STT_RUST_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8288);
    let backend = std::env::var("STT_RUST_STORE").unwrap_or_else(|_| "memory".to_string());

    let store: Arc<dyn JobStore> = match backend.as_str() {
        "sqlite" => {
            let path = std::env::var("STT_RUST_DB").unwrap_or_else(|_| "jobs.sqlite".to_string());
            let opened =
                SqliteStore::open(&path).unwrap_or_else(|e| panic!("打开 {} 失败: {}", path, e));
            println!("store: sqlite ({})", path);
            Arc::new(opened)
        }
        _ => {
            println!("store: memory");
            Arc::new(MemoryStore::new())
        }
    };

    // 执行面只在 sqlite 后端存在：命令/attempt/outbox 的意义就是「崩了还能恢复」，
    // 内存后端没有恢复语义，实现两遍只会让两份逻辑分叉。
    let execution = if backend == "sqlite" {
        let db = std::env::var("STT_RUST_DB").unwrap_or_else(|_| "jobs.sqlite".to_string());
        Some(Arc::new(
            execution::ExecutionStore::open(&db)
                .unwrap_or_else(|e| panic!("执行面初始化失败: {e}")),
        ))
    } else {
        None
    };
    let worker_tokens = parse_worker_tokens();
    println!(
        "internal: {} worker identity(ies) configured",
        worker_tokens.len()
    );
    let grant_key =
        std::env::var("STT_RUST_GRANT_KEY").unwrap_or_else(|_| format!("{}{}", hex32(), hex32()));
    let inline_result_max_bytes = std::env::var("STT_RUST_INLINE_RESULT_MAX_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(1_048_576);
    let sim_worker = std::env::var("STT_RUST_SIMULATED_WORKER").ok().as_deref() == Some("1");

    // 加 owner 之前写下的任务 owner 是空串，而空串不等于任何 client：
    // 不认领的话它们会对所有租户都变成 404——数据还在，用户以为丢了。
    let claimed = store.claim_orphans(&clients[0].1);
    if claimed > 0 {
        println!("migrate: 认领 {} 条无主任务 → {}", claimed, clients[0].1);
    }

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let storage_root = PathBuf::from(
        std::env::var("STT_RUST_STORAGE").unwrap_or_else(|_| "storage-spike".to_string()),
    );
    if let Err(e) = std::fs::create_dir_all(&storage_root) {
        panic!("创建产物目录 {} 失败: {}", storage_root.display(), e);
    }
    println!("storage: {}", storage_root.display());

    let state = AppState {
        clients,
        disabled_token,
        store,
        shutdown_tx: shutdown_tx.clone(),
        storage_root,
        metrics: Arc::new(Metrics::default()),
        execution,
        worker_tokens,
        grant_key,
        inline_result_max_bytes,
        sim_worker,
    };

    // Ctrl+C 与 admin 端点走同一条停机路径
    {
        let tx = shutdown_tx.clone();
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                println!("收到 SIGINT，开始停机交接");
                let _ = tx.send(true);
            }
        });
    }

    // 终态存储回收：重复执行的保留策略，不是一次性清理。
    //
    // 未配置 `STT_HUB_*_RETENTION_DAYS` 时保持关闭，避免本地契约套件或临时调试
    // 因为默认值删掉 fixture；生产 compose 一直显式配置这两个值。
    if let Some(cfg) = retention::RetentionConfig::from_env() {
        println!(
            "retention: enabled input={}d result={}d interval={}s",
            cfg.input_days,
            cfg.result_days,
            cfg.interval.as_secs()
        );
        let store = state.store.clone();
        let root = state.storage_root.clone();
        let metrics = state.metrics.clone();
        tokio::spawn(async move {
            // 等服务和 dispatcher 先稳定下来；回收晚 30 秒不影响正确性。
            tokio::time::sleep(Duration::from_secs(30)).await;
            loop {
                let started_epoch = now_epoch();
                let started = std::time::Instant::now();
                let store = store.clone();
                let root = root.clone();
                let result = tokio::task::spawn_blocking(move || {
                    retention::run_once(store.as_ref(), &root, cfg, now_epoch())
                })
                .await;
                let seconds = started.elapsed().as_secs_f64();
                match result {
                    Ok(report) => metrics.record_cleanup(&report, started_epoch, seconds),
                    Err(_) => {
                        metrics.record_cleanup_failure(started_epoch, seconds);
                        println!("retention: 回收任务异常退出");
                    }
                }
                tokio::time::sleep(cfg.interval).await;
            }
        });
    }

    // NATS 派发：只有配了 STT_RUST_NATS_URL 才接 broker。
    // 不接也能跑（契约套件、内部协议模拟器都是这条路），但那样任务到不了真 worker。
    if let Some(cfg) = dispatch::NatsConfig::from_env() {
        println!("dispatch: 连接 {}（stream={}）", cfg.url, cfg.stream);
        dispatch::spawn(state.clone(), cfg, state.metrics.clone());
    } else {
        println!("dispatch: 未配置 STT_RUST_NATS_URL，仅本地执行面模式");
    }

    // 启动回收：上一任进程中断在 submitting / processing 的任务回到 queued
    let recovered = state.store.reconcile_stale(&now_iso());
    if !recovered.is_empty() {
        state.metrics.bump("reconcile_processing");
        println!("reconcile: 回收 {} 个中断任务 → queued", recovered.len());
    }

    // 然后给**所有** queued 任务重新派发。
    // 只派发「刚回收的那批」会漏掉上一任进程停机时主动交接回 queued 的任务——
    // 那些任务状态本来就是 queued，回收逻辑不会碰它们，于是永远停在队列里。
    // 这个 bug 是手工重启测试抓到的，套件抓不到（它无法重启被测进程）。
    let pending: Vec<String> = state
        .store
        .list(None, Some("queued"), None, 1000)
        .into_iter()
        .map(|j| j.id)
        .collect();
    if !pending.is_empty() {
        println!("dispatch: 重启后重新派发 {} 个排队任务", pending.len());
        for id in pending {
            if state.execution.is_some() {
                // 执行面模式下由 dispatcher 的 outbox 负责重发命令；
                // 这里再调假完成会把真派发抢掉，任务永远到不了 worker。
                continue;
            }
            spawn_completion(state.clone(), id);
        }
    }

    // WAL checkpoint：不配的话 -wal 只涨不缩（实测 39 条任务后 2.7 MB，主库才 4 KB）
    let checkpoint_secs: u64 = std::env::var("STT_RUST_CHECKPOINT_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30);
    if checkpoint_secs > 0 {
        let store = state.store.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(checkpoint_secs));
            ticker.tick().await; // 第一个 tick 立刻返回，跳过它
            loop {
                ticker.tick().await;
                store.checkpoint();
            }
        });
    }

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route(
            "/v1/transcriptions",
            get(list_jobs)
                .post(create_upload)
                .delete(method_not_allowed)
                .put(method_not_allowed),
        )
        .route("/v1/transcriptions/from-url", post(from_url))
        .route("/v1/transcriptions/from-object", post(from_object))
        .route("/v1/transcriptions/:id", get(get_job))
        .route("/v1/transcriptions/:id/cancel", post(cancel_job))
        .route("/v1/transcriptions/:id/result", get(get_result))
        .route("/v1/transcriptions/:id/artifact/:name", get(get_artifact))
        .route("/v1/audio/transcriptions", post(openai_create))
        .route("/v1/speech_to_text", post(speech_to_text))
        // worker↔server 内部面。188 条契约覆盖不到，验收靠 conformance/internal_sim.py。
        .route("/internal/v1/attempts/begin", post(internal::begin))
        .route(
            "/internal/v1/attempts/:attempt_id/source",
            post(internal::source),
        )
        .route(
            "/internal/v1/attempts/:attempt_id/source-content",
            post(internal::source_content),
        )
        .route(
            "/internal/v1/attempts/:attempt_id/progress",
            post(internal::progress),
        )
        .route(
            "/internal/v1/attempts/:attempt_id/result-artifact",
            post(internal::result_artifact),
        )
        .route(
            "/internal/v1/attempts/:attempt_id/complete",
            post(internal::complete),
        )
        .route(
            "/internal/v1/attempts/:attempt_id/fail",
            post(internal::fail),
        )
        .route("/internal/v1/worker/status", post(internal::worker_status))
        .route(
            "/internal/v1/commands/:command_id",
            get(internal::command_view),
        )
        .route("/operator", get(operator_denied))
        .route("/operator.json", get(operator_denied))
        .route("/operator/jobs/:id", get(operator_denied))
        .fallback(not_found)
        // 上游实现先收完再判大小（不因 Content-Length 提前短路），这里放开 axum 的默认上限
        .layer(DefaultBodyLimit::max(MAX_UPLOAD_BYTES + 8 * 1024 * 1024));

    // admin 端点默认不注册：公开面与 Python 实现保持一致，只在显式开启时出现
    let app = if std::env::var("STT_RUST_ADMIN").ok().as_deref() == Some("1") {
        println!("admin: 已启用 admin 端点（仅测试用）");
        app.route(
            "/admin/jobs/:job_id/command",
            get(internal::admin_job_command),
        )
        .route("/admin/shutdown", post(admin_shutdown))
        .route("/admin/events/:id", get(admin_events))
    } else {
        app
    };

    let handoff = state.clone(); // 停机交接要用，不能随 with_state 一起被移走
    let app = app
        .layer(middleware::from_fn_with_state(
            state.clone(),
            record_request,
        ))
        .with_state(state);

    // 绑定地址：默认只听回环；旁路验证时要把 WSL 里的 worker 接进来，
    // 用 STT_RUST_BIND=0.0.0.0 显式放开。默认不放开是刻意的。
    let bind = std::env::var("STT_RUST_BIND").unwrap_or_else(|_| "127.0.0.1".to_string());
    let addr = format!("{}:{}", bind, port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .unwrap_or_else(|e| panic!("绑定 {} 失败: {}", addr, e));
    println!("stt-hub-server listening on http://{}", addr);

    let shutdown_timeout: u64 = std::env::var("STT_RUST_SHUTDOWN_TIMEOUT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    let mut drain_rx = shutdown_rx.clone();
    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = drain_rx.wait_for(|v| *v).await;
    });

    // 排空超时：只从「收到停机信号」开始计时。
    // 绝不能把 timeout 套在 serve 整个生命周期上——那等于给服务定了个到期自杀时间
    // （这一版最初就是这么写的，服务运行到 3s 就自己关停了）。
    let mut force_rx = shutdown_rx.clone();
    let force_state = handoff.clone();
    tokio::spawn(async move {
        if force_rx.wait_for(|v| *v).await.is_err() {
            return;
        }
        tokio::time::sleep(Duration::from_secs(shutdown_timeout)).await;
        println!(
            "shutdown: 在飞请求未在 {}s 内结束，强制交接",
            shutdown_timeout
        );
        handoff_and_exit(&force_state);
    });

    if let Err(e) = server.await {
        println!("server 退出异常: {}", e);
    }

    handoff_and_exit(&handoff);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn form(fields: &[(&str, &str)]) -> Form {
        Form {
            fields: fields
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            file: None,
        }
    }

    #[test]
    fn speech_profile_defaults_to_diarize_and_verbose_json() {
        let mut input = form(&[("model", "whisperx-large-v3")]);
        normalise_speech_form(&mut input).unwrap();
        assert_eq!(input.fields.get("response_format").unwrap(), "verbose_json");
        assert_eq!(input.fields.get("timestamp_level").unwrap(), "sentence");
        assert_eq!(input.fields.get("stream").unwrap(), "false");
        assert_eq!(input.fields.get("diarize").unwrap(), "true");
    }

    #[test]
    fn speech_profile_rejects_unknown_fields() {
        let mut input = form(&[("model", "whisperx-large-v3"), ("prompt", "x")]);
        assert!(normalise_speech_form(&mut input).is_err());
    }

    #[test]
    fn speech_response_keeps_missing_timing_null() {
        let document = json!({
            "text": "hello",
            "language": "en",
            "segments": [
                {"text": "hello", "start": Value::Null, "end": Value::Null, "speaker": "S1"},
                {"text": "world", "start": 1.0, "end": 2.5, "speaker": "S2"},
                {"text": "again", "start": 3.0, "end": 2.0, "speaker": "S1"},
            ],
        });
        let mapped = speech_response_from_canonical(&document).unwrap();
        assert_eq!(mapped["duration"], json!(2.5));
        assert_eq!(mapped["n_speakers"], json!(2));
        assert_eq!(mapped["segments"][0]["start"], Value::Null);
        assert_eq!(mapped["segments"][0]["end"], Value::Null);
        assert_eq!(mapped["segments"][0]["speaker"], json!("S1"));
    }

    #[test]
    fn speech_response_passes_canonical_v2_words_through() {
        let document = json!({
            "text": "hello",
            "language": "en",
            "segments": [{
                "text": "hello",
                "start": 0.0,
                "end": 1.0,
                "speaker": "S1",
                "words": [
                    {"text": "hello", "start": 0.0, "end": 0.5, "speaker": "S1"}
                ]
            }],
        });
        let mapped = speech_response_from_canonical(&document).unwrap();
        assert_eq!(
            mapped["segments"][0]["words"][0],
            json!({"text": "hello", "start": 0.0, "end": 0.5, "speaker": "S1"})
        );
    }

    #[test]
    fn metadata_word_granularity_is_a_capability_preference() {
        assert!(metadata_wants_word_timestamps(&json!({
            "openai": {"timestamp_granularities": ["word"]}
        })));
        assert!(!metadata_wants_word_timestamps(&json!({
            "openai": {"timestamp_granularities": ["segment"]}
        })));
        assert!(!metadata_wants_word_timestamps(&json!({})));
    }

    #[test]
    fn lane_is_part_of_the_idempotency_fingerprint() {
        let sha = "abc";
        let mut options = parse_options(&form(&[("lane", "gpu")]).fields).unwrap();
        let gpu = fingerprint(sha, &options, &[]);
        options = parse_options(&form(&[("lane", "cpu")]).fields).unwrap();
        let cpu = fingerprint(sha, &options, &[]);
        assert_ne!(gpu, cpu);
    }

    #[test]
    fn worker_tokens_accept_json_with_punctuation_in_tokens() {
        let tokens =
            parse_worker_tokens_from(Some(r#"{"w1":"a,b:c","mac-cpu":"second"}"#), None, None);
        assert_eq!(tokens.get("w1").unwrap(), "a,b:c");
        assert_eq!(tokens.get("mac-cpu").unwrap(), "second");
    }

    #[test]
    fn worker_tokens_accept_simple_pairs() {
        let tokens = parse_worker_tokens_from(Some("w1:first,mac-cpu:second"), None, None);
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens.get("w1").unwrap(), "first");
        assert_eq!(tokens.get("mac-cpu").unwrap(), "second");
    }

    #[test]
    fn worker_tokens_keep_legacy_single_token_compatible() {
        let tokens = parse_worker_tokens_from(None, Some("legacy"), None);
        assert_eq!(tokens.get("w1").unwrap(), "legacy");

        let tokens = parse_worker_tokens_from(None, Some("legacy"), Some("4070"));
        assert_eq!(tokens.get("4070").unwrap(), "legacy");
    }

    #[test]
    fn worker_tokens_ignore_malformed_grouped_value_but_keep_legacy() {
        let tokens = parse_worker_tokens_from(Some("{not-json"), Some("legacy"), None);
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens.get("w1").unwrap(), "legacy");
    }
}
