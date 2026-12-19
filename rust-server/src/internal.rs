//! worker ↔ server 内部协议（`/internal/v1`）。
//!
//! 这是移植里唯一一块 188 条契约套件**覆盖不到**的地方面：契约套件是黑盒 HTTP 客户端，
//! 它看不到 worker 与 server 之间的 attempt 握手。对这一块的可执行规格在
//! `conformance/internal_sim.py`，它扮演 worker 把一条命令从 begin 走到 complete。
//!
//! 三套凭据（规格 §7）在这里落到代码：
//! - 公开面：`Authorization: Bearer <client token>`
//! - 内部面：`Authorization: Bearer <worker token>` + `X-Worker-Id` + `X-Protocol-Version`
//! - 取源字节：`Authorization: SourceGrant <token>`，绑定 (job_id, attempt_id, source_type) 且带 TTL
//!
//! 错误体形状照规格：`error` 对象 + 额外字段**平铺在顶层**（`job_state`/`command_state`/
//! `action`/`attempt_id`）。worker 侧要靠顶层 `job_state` 做「终态优先」判定，只看 `code`
//! 会把能力不匹配当成可重试，然后无限重投。

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::execution::{AttemptOp, BeginAction, BeginRequest, CommitOutcome, FailOutcome};
use crate::{hex32, AppState};

/// 体上限（规格 §1）。
const INTERNAL_JSON_MAX_BYTES: usize = 65_536;
const SMALL_JSON_MAX_BYTES: usize = 8_192;
const MAX_RESULT_ARTIFACT_BYTES: usize = 8_388_608;

/// 错误体：`error` 对象 + 顶层平铺的额外字段。
fn err(status: u16, code: &str, message: &str, extra: Value) -> Response {
    let mut body = json!({
        "error": {
            "code": code,
            "message": message,
            "retryable": false,
            "request_id": format!("req_{}", hex32()),
        }
    });
    if let (Some(obj), Some(extra_obj)) = (body.as_object_mut(), extra.as_object()) {
        for (k, v) in extra_obj {
            obj.insert(k.clone(), v.clone());
        }
    }
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
        Json(body),
    )
        .into_response()
}

fn invalid(message: &str) -> Response {
    err(400, "invalid_payload", message, json!({}))
}

/// Canonical result v2, the same closed shape the Python gate enforces.
///
/// The Rust server is the production control plane, so it must not accept a v1
/// result (or a malformed v2 one) merely because a Worker asserted it. The
/// validator is deliberately small: it checks the closed key sets and the
/// truthfulness of `alignment_precision`; it does not reinterpret data.
const CANONICAL_RESULT_SCHEMA_VERSION: &str = "2";

fn valid_timing_value(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => true,
        Some(Value::Number(number)) => number.as_f64().map(f64::is_finite).unwrap_or(false),
        Some(_) => false,
    }
}

fn valid_speaker_value(value: Option<&Value>) -> bool {
    matches!(value, None | Some(Value::Null) | Some(Value::String(_)))
}

fn validate_canonical_v2(document: &Value) -> Result<(), &'static str> {
    let object = document.as_object().ok_or("result must be an object")?;
    const TOP_LEVEL: [&str; 7] = [
        "text",
        "language",
        "segments",
        "alignment_precision",
        "backend",
        "model",
        "schema_version",
    ];
    if object.keys().any(|key| !TOP_LEVEL.contains(&key.as_str())) {
        return Err("result has unknown keys");
    }
    for field in TOP_LEVEL {
        if !object.contains_key(field) {
            return Err("result is missing a required field");
        }
    }
    for field in ["text", "language", "backend", "model"] {
        if !object.get(field).map(Value::is_string).unwrap_or(false) {
            return Err("result text/language/backend/model must be strings");
        }
    }
    if object.get("schema_version").and_then(Value::as_str) != Some(CANONICAL_RESULT_SCHEMA_VERSION)
    {
        return Err("result schema_version must be '2'");
    }
    let precision = object
        .get("alignment_precision")
        .and_then(Value::as_str)
        .ok_or("result alignment_precision must be a string")?;
    if !["none", "segment", "word"].contains(&precision) {
        return Err("result alignment_precision is not a known value");
    }
    let segments = object
        .get("segments")
        .and_then(Value::as_array)
        .ok_or("result segments must be an array")?;
    let mut has_timed_word = false;
    for segment in segments {
        let segment = segment
            .as_object()
            .ok_or("result segment must be an object")?;
        if segment
            .keys()
            .any(|key| !["text", "start", "end", "speaker", "words"].contains(&key.as_str()))
        {
            return Err("result segment has unknown keys");
        }
        if !segment.contains_key("text") || !segment.contains_key("speaker") {
            return Err("result segment is missing required keys");
        }
        if !segment.get("text").map(Value::is_string).unwrap_or(false) {
            return Err("result segment text must be a string");
        }
        if !valid_timing_value(segment.get("start")) || !valid_timing_value(segment.get("end")) {
            return Err("result segment timing must be a finite number or null");
        }
        if !valid_speaker_value(segment.get("speaker")) {
            return Err("result segment speaker must be a string or null");
        }
        if let Some(words_value) = segment.get("words") {
            let words = words_value
                .as_array()
                .ok_or("result segment words must be an array")?;
            for word in words {
                let word = word.as_object().ok_or("result word must be an object")?;
                if word
                    .keys()
                    .any(|key| !["text", "start", "end", "speaker"].contains(&key.as_str()))
                {
                    return Err("result word has unknown keys");
                }
                if !word.get("text").map(Value::is_string).unwrap_or(false) {
                    return Err("result word text must be a string");
                }
                let finite = |field: &str| {
                    word.get(field)
                        .and_then(Value::as_f64)
                        .map(f64::is_finite)
                        .unwrap_or(false)
                };
                if !word.contains_key("start")
                    || !word.contains_key("end")
                    || !finite("start")
                    || !finite("end")
                {
                    return Err("result word start and end must be finite numbers");
                }
                if !valid_speaker_value(word.get("speaker")) {
                    return Err("result word speaker must be a string or null");
                }
                has_timed_word = true;
            }
        }
    }
    if precision == "word" && !has_timed_word {
        return Err("alignment_precision word requires a timed word");
    }
    if precision != "word" && has_timed_word {
        return Err("timed words require alignment_precision word");
    }
    Ok(())
}

fn version_unsupported() -> Response {
    err(
        400,
        "version_unsupported",
        "protocol version unsupported",
        json!({}),
    )
}

/// 校验内部面三件套，返回 `X-Worker-Id`。
fn worker_auth(state: &AppState, headers: &HeaderMap) -> Result<String, Response> {
    // 没配任何 worker 凭据时内部面整体不可用：宁可不提供服务，也不要裸奔。
    if state.worker_tokens.is_empty() {
        return Err(err(
            500,
            "internal_error",
            "worker token is not configured",
            json!({}),
        ));
    }
    let worker_id = headers
        .get("x-worker-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if worker_id.is_empty() {
        return Err(invalid("X-Worker-Id is required"));
    }
    let Some(expected) = state.worker_tokens.get(&worker_id) else {
        return Err(err(
            401,
            "unauthorized",
            "unknown worker identity",
            json!({}),
        ));
    };
    let presented = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if !constant_time_eq(presented.as_bytes(), expected.as_bytes()) {
        return Err(err(
            401,
            "unauthorized",
            "worker credential required",
            json!({}),
        ));
    }
    if let Some(version) = headers
        .get("x-protocol-version")
        .and_then(|v| v.to_str().ok())
    {
        if version != "1" {
            return Err(version_unsupported());
        }
    }
    Ok(worker_id)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_version(body: &Value) -> Result<(), Response> {
    match body.get("protocol_version").and_then(|v| v.as_str()) {
        Some("1") => Ok(()),
        _ => Err(version_unsupported()),
    }
}

fn read_json(bytes: &[u8]) -> Result<Value, Response> {
    serde_json::from_slice(bytes).map_err(|_| invalid("body is not valid JSON"))
}

fn str_field(body: &Value, name: &str) -> Result<String, Response> {
    body.get(name)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| invalid(&format!("{name} is required")))
}

fn state_exec(
    state: &AppState,
) -> Result<std::sync::Arc<crate::execution::ExecutionStore>, Response> {
    state.execution.clone().ok_or_else(|| {
        err(
            500,
            "internal_error",
            "execution plane is not enabled (sqlite store required)",
            json!({}),
        )
    })
}

// ---------- source grant ----------

fn base64url(bytes: &[u8]) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    URL_SAFE_NO_PAD.encode(bytes)
}

pub(crate) fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        let mut h = Sha256::new();
        h.update(key);
        let digest = h.finalize();
        k[..32].copy_from_slice(&digest);
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_digest = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    let out = outer.finalize();
    let mut result = [0u8; 32];
    result.copy_from_slice(&out);
    result
}

fn sign_grant(key: &str, job_id: &str, attempt_id: &str, source_type: &str, exp: i64) -> String {
    let payload = format!("{job_id}|{attempt_id}|{source_type}|{exp}");
    let mac = hmac_sha256(key.as_bytes(), payload.as_bytes());
    format!("{}.{}", base64url(&mac), exp)
}

fn verify_grant(
    key: &str,
    token: &str,
    job_id: &str,
    attempt_id: &str,
    source_type: &str,
    now: i64,
) -> bool {
    let Some((mac_b64, exp_raw)) = token.split_once('.') else {
        return false;
    };
    let Ok(exp) = exp_raw.parse::<i64>() else {
        return false;
    };
    if exp < now {
        return false;
    }
    let expected = sign_grant(key, job_id, attempt_id, source_type, exp);
    expected.split('.').next().map(|s| s) == Some(mac_b64)
}

// ---------- handlers ----------

pub async fn begin(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let worker_id = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.len() > INTERNAL_JSON_MAX_BYTES {
        return invalid("body too large");
    }
    let body = match read_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_version(&body) {
        return resp;
    }
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let (command_id, job_id, incarnation, start_request_id) = match (
        str_field(&body, "command_id"),
        str_field(&body, "job_id"),
        str_field(&body, "incarnation"),
        str_field(&body, "start_request_id"),
    ) {
        (Ok(a), Ok(b), Ok(c), Ok(d)) => (a, b, c, d),
        _ => return invalid("command_id/job_id/incarnation/start_request_id are required"),
    };
    let body_worker = body.get("worker_id").and_then(|v| v.as_str()).unwrap_or("");
    if body_worker != worker_id {
        return err(
            401,
            "unauthorized",
            "worker_id does not match X-Worker-Id",
            json!({}),
        );
    }
    let broker = body.get("broker").cloned().unwrap_or(Value::Null);
    let delivery_count = broker
        .get("delivery_count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    if delivery_count < 1 {
        return invalid("broker.delivery_count must be >= 1");
    }
    let redelivered = broker
        .get("redelivered")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    if store.begin_request_reused_for_other_command(
        &worker_id,
        &incarnation,
        &start_request_id,
        &command_id,
    ) {
        return err(
            400,
            "invalid_payload",
            "start_request_id already used for another command",
            json!({"reason": "start_request_id_reused_for_other_command"}),
        );
    }

    let req = BeginRequest {
        command_id: command_id.clone(),
        job_id: job_id.clone(),
        incarnation,
        start_request_id,
        worker_id: worker_id.clone(),
        delivery_count,
        redelivered,
    };
    match store.begin_attempt(&req) {
        Ok(outcome) => {
            let mut payload = json!({
                "protocol_version": "1",
                "action": if outcome.action == BeginAction::Execute { "execute" } else { "skip" },
                "attempt_id": outcome.attempt_id,
                "command_id": outcome.command_id,
                "job_id": outcome.job_id,
                "job_state": outcome.job_state,
                "command_state": outcome.command_state,
                "reason": outcome.reason,
            });
            if outcome.action == BeginAction::Execute {
                let job = state.store.get(&job_id);
                if let Some(job) = job {
                    payload["options"] = json!({
                        "diarize": job.diarize,
                        "min_speakers": job.min_speakers,
                        "max_speakers": job.max_speakers,
                        "model": job.model,
                        "language": job.language,
                    });
                    if let Some(attempt_id) = payload.get("attempt_id").and_then(|v| v.as_str()) {
                        if let Some(source) = build_source(&state, &job, attempt_id) {
                            payload["source"] = source;
                        }
                    }
                }
            }
            (StatusCode::OK, Json(payload)).into_response()
        }
        Err(message) => invalid(&message),
    }
}

/// 组装 `source` 文档。`upload`/`url` 走内容路由 + SourceGrant；`garage` 走预签名 URL。
fn build_source(state: &AppState, job: &crate::storage::Job, attempt_id: &str) -> Option<Value> {
    let grant_ttl = 300i64;
    let exp = crate::execution::epoch_now() as i64 + grant_ttl;
    match job.source_type.as_str() {
        "upload" | "url" => {
            let locator = job.source_locator.clone()?;
            let sha = {
                let mut h = Sha256::new();
                h.update(locator.as_bytes());
                format!("{:x}", h.finalize())
            };
            let token = sign_grant(&state.grant_key, &job.id, attempt_id, &job.source_type, exp);
            Some(json!({
                "type": job.source_type,
                // 相对内部面基址：worker 的客户端把 base_url 拼成 "<server>/internal/v1"，
                // 这里再带一次 /internal/v1 会拼成 /internal/v1/internal/v1/...（实测踩过）。
                "content_url": format!("/attempts/{attempt_id}/source-content"),
                "authorization": {"scheme": "SourceGrant", "token": token},
                "expires_in_seconds": grant_ttl,
                "identity": {"sha256": sha, "size_bytes": job.size_bytes},
            }))
        }
        "garage" => {
            // Garage 源：worker 自己去对象存储取字节，服务端只签发短期 URL。
            let cfg = crate::s3::S3Config::from_env()?;
            let bucket = job.metadata.get("bucket")?.as_str()?;
            let key = job.metadata.get("key")?.as_str()?;
            Some(json!({
                "type": "garage",
                "presigned_url": crate::s3::presign_get(&cfg, bucket, key, 300),
                "expires_in_seconds": 300,
            }))
        }
        _ => None,
    }
}

pub async fn source(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(attempt_id): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let _worker = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.len() > INTERNAL_JSON_MAX_BYTES {
        return invalid("body too large");
    }
    let body = if body.is_empty() {
        Value::Null
    } else {
        match read_json(&body) {
            Ok(v) => v,
            Err(resp) => return resp,
        }
    };
    if !body.is_null() {
        if let Err(resp) = check_version(&body) {
            return resp;
        }
        if let Some(given) = body.get("attempt_id").and_then(|v| v.as_str()) {
            if given != attempt_id {
                return invalid("attempt_id does not match path");
            }
        }
    }
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let Some(view) = attempt_job(&store, &attempt_id) else {
        return err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        );
    };
    let Some(job) = state.store.get(&view) else {
        return err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        );
    };
    match build_source(&state, &job, &attempt_id) {
        Some(source) => (
            StatusCode::OK,
            Json(json!({"protocol_version": "1", "attempt_id": attempt_id, "source": source})),
        )
            .into_response(),
        None => err(
            409,
            "source_unavailable",
            "no source can be issued for this job",
            json!({"attempt_id": attempt_id}),
        ),
    }
}

/// attempt → job id（仅当 attempt 仍是 active）。
fn attempt_job(store: &crate::execution::ExecutionStore, attempt_id: &str) -> Option<String> {
    let view = store.command_view_for_attempt(attempt_id)?;
    if view != "active" {
        return None;
    }
    store.job_of_attempt(attempt_id)
}

pub async fn source_content(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(attempt_id): Path<String>,
) -> Response {
    let presented = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("SourceGrant "))
        .unwrap_or("");
    if presented.is_empty() {
        return err(
            409,
            "source_unavailable",
            "source grant required",
            json!({}),
        );
    }
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let Some(job_id) = store.job_of_attempt(&attempt_id) else {
        return err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        );
    };
    let Some(job) = state.store.get(&job_id) else {
        return err(409, "source_unavailable", "job not found", json!({}));
    };
    if !matches!(job.source_type.as_str(), "upload" | "url") {
        return err(
            409,
            "source_unavailable",
            "garage sources are served by presigned URL",
            json!({}),
        );
    }
    if !verify_grant(
        &state.grant_key,
        presented,
        &job.id,
        &attempt_id,
        &job.source_type,
        crate::execution::epoch_now() as i64,
    ) {
        return err(
            409,
            "source_unavailable",
            "source grant is invalid or expired",
            json!({}),
        );
    }
    let Some(locator) = job.source_locator.clone() else {
        return err(409, "source_unavailable", "no stored source", json!({}));
    };
    let path = state.storage_root.join(&locator);
    match std::fs::read(&path) {
        Ok(bytes) => (
            StatusCode::OK,
            [
                ("content-type", "application/octet-stream"),
                ("cache-control", "no-store"),
            ],
            bytes,
        )
            .into_response(),
        Err(_) => err(
            409,
            "source_unavailable",
            "stored source is unreadable",
            json!({}),
        ),
    }
}

pub async fn progress(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(attempt_id): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let _worker = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.len() > SMALL_JSON_MAX_BYTES {
        return invalid("body too large");
    }
    let body = match read_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_version(&body) {
        return resp;
    }
    let Some(value) = body.get("progress").and_then(|v| v.as_f64()) else {
        return invalid("progress is required");
    };
    if !(0.0..=1.0).contains(&value) {
        return invalid("progress must be within 0..1");
    }
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.record_progress(&attempt_id, value) {
        AttemptOp::Ok => (
            StatusCode::OK,
            Json(json!({"protocol_version": "1", "attempt_id": attempt_id, "progress": value})),
        )
            .into_response(),
        AttemptOp::StaleAttempt => err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        ),
        AttemptOp::TerminalJob => err(
            409,
            "terminal_job",
            "job is already terminal",
            json!({"attempt_id": attempt_id}),
        ),
    }
}

pub async fn result_artifact(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(attempt_id): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let _worker = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.len() > MAX_RESULT_ARTIFACT_BYTES {
        return invalid("result artifact too large");
    }
    let document = match serde_json::from_slice::<Value>(&body) {
        Ok(value) => value,
        Err(_) => return invalid("result artifact must be canonical JSON"),
    };
    if let Err(reason) = validate_canonical_v2(&document) {
        return invalid(reason);
    }
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let Some(job_id) = store.job_of_attempt(&attempt_id) else {
        return err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        );
    };
    let mut hasher = Sha256::new();
    hasher.update(&body);
    let sha = format!("{:x}", hasher.finalize());
    match store.store_artifact(&job_id, &attempt_id, &sha, body.len() as i64) {
        Ok(artifact_id) => {
            // 落盘用 (job_id, artifact_id) 决定的路径，与 complete 时服务端重算的 locator 一致。
            let dir = state.storage_root.join("results").join(&job_id);
            let _ = std::fs::create_dir_all(&dir);
            let path = dir.join(format!("{artifact_id}.json"));
            if std::fs::write(&path, &body).is_err() {
                return err(
                    500,
                    "internal_error",
                    "failed to persist artifact",
                    json!({}),
                );
            }
            (
                StatusCode::OK,
                Json(json!({
                    "protocol_version": "1",
                    "attempt_id": attempt_id,
                    "artifact_id": artifact_id,
                    "sha256": sha,
                    "size_bytes": body.len(),
                })),
            )
                .into_response()
        }
        Err(message) => err(500, "internal_error", &message, json!({})),
    }
}

pub async fn complete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(attempt_id): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let _worker = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.len() > INTERNAL_JSON_MAX_BYTES {
        return invalid("body too large");
    }
    let body = match read_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_version(&body) {
        return resp;
    }
    let has_result = body.get("result").map(|v| !v.is_null()).unwrap_or(false);
    let has_artifact = body.get("artifact").map(|v| !v.is_null()).unwrap_or(false);
    // 规格：二选一。两者都给或都不给都是 400——猜一个的后果是结果被静默丢弃。
    if has_result == has_artifact {
        return invalid("exactly one of result/artifact is required");
    }

    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let Some(job_id) = store.job_of_attempt(&attempt_id) else {
        return err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        );
    };
    if state.store.get(&job_id).is_none() {
        return err(409, "stale_attempt", "job not found", json!({}));
    }

    let (artifact_id, sha, size) = if has_result {
        // 内联结果：worker 把 canonical 文档直接放在 complete 里（短音频走这条路）。
        let result = body.get("result").cloned().unwrap_or(Value::Null);
        if let Err(reason) = validate_canonical_v2(&result) {
            return invalid(reason);
        }
        // serde_json 默认 Map 是 BTreeMap，键本身有序，所以 to_vec 出来的就是 canonical 形态。
        let bytes = match serde_json::to_vec(&result) {
            Ok(b) => b,
            Err(_) => return invalid("result is not serializable"),
        };
        if bytes.len() > state.inline_result_max_bytes {
            return err(
                413,
                "payload_too_large",
                "inline result is too large",
                json!({}),
            );
        }
        let mut hasher = Sha256::new();
        hasher.update(&bytes);
        let sha = format!("{:x}", hasher.finalize());
        let Ok(artifact_id) = store.store_artifact(&job_id, &attempt_id, &sha, bytes.len() as i64)
        else {
            return err(500, "internal_error", "failed to store artifact", json!({}));
        };
        // 先写文件再翻状态：读取路径只认 artifacts 模块的文件名约定。
        let dir = state.storage_root.join("results").join(&job_id);
        let _ = std::fs::create_dir_all(&dir);
        if std::fs::write(dir.join(format!("{artifact_id}.json")), &bytes).is_err() {
            return err(
                500,
                "internal_error",
                "failed to persist artifact",
                json!({}),
            );
        }
        let _ = crate::artifacts::write_all(&state.storage_root, &job_id, &result);
        (artifact_id, sha, bytes.len() as i64)
    } else {
        let Some(artifact) = body.get("artifact") else {
            return invalid("artifact is required");
        };
        let (Some(artifact_id), Some(sha), Some(size)) = (
            artifact.get("artifact_id").and_then(|v| v.as_str()),
            artifact.get("sha256").and_then(|v| v.as_str()),
            artifact.get("size_bytes").and_then(|v| v.as_i64()),
        ) else {
            return invalid("artifact_id/sha256/size_bytes are required");
        };
        (artifact_id.to_string(), sha.to_string(), size)
    };

    // 两段式路径的收尾：result-artifact 只把字节落成 `results/<job>/<artifact_id>.json`，
    // 而公开读路径（/result、/artifact/txt|srt）认的是 artifacts 模块的固定文件名。
    // 不走这一步，任务会显示 completed 但取结果报 "result artifact is missing"——
    // 这正是第一次真机跑两段式时踩到的。
    if has_artifact {
        let path = state
            .storage_root
            .join("results")
            .join(&job_id)
            .join(format!("{artifact_id}.json"));
        if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(document) = serde_json::from_slice::<Value>(&bytes) {
                let _ = crate::artifacts::write_all(&state.storage_root, &job_id, &document);
            }
        }
    }

    match store.commit_artifact(&job_id, &attempt_id, &artifact_id, &sha, size) {
        CommitOutcome::Accepted {
            artifact_id,
            job_state,
            command_state,
        } => (
            StatusCode::OK,
            Json(json!({
                "protocol_version": "1",
                "action": "accepted",
                "attempt_id": attempt_id,
                "job_state": job_state,
                "command_state": command_state,
                "artifact_id": artifact_id,
                "sha256": sha,
                "size_bytes": size,
            })),
        )
            .into_response(),
        CommitOutcome::AlreadyAccepted {
            artifact_id,
            job_state,
            command_state,
        } => (
            StatusCode::OK,
            Json(json!({
                "protocol_version": "1",
                "action": "already_accepted",
                "attempt_id": attempt_id,
                "job_state": job_state,
                "command_state": command_state,
                "artifact_id": artifact_id,
                "sha256": sha,
                "size_bytes": size,
            })),
        )
            .into_response(),
        CommitOutcome::ConflictResult => err(
            409,
            "conflict_result",
            "attempt already committed with a different sha256",
            json!({"attempt_id": attempt_id}),
        ),
        CommitOutcome::Unknown => err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        ),
    }
}

pub async fn fail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(attempt_id): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let _worker = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.len() > INTERNAL_JSON_MAX_BYTES {
        return invalid("body too large");
    }
    let body = match read_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_version(&body) {
        return resp;
    }
    let Ok(error_class) = str_field(&body, "error_class") else {
        return invalid("error_class is required");
    };
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.fail_attempt(&attempt_id, &error_class) {
        FailOutcome::Accepted {
            job_state,
            command_state,
        } => (
            StatusCode::OK,
            Json(json!({
                "protocol_version": "1",
                "action": "accepted",
                "attempt_id": attempt_id,
                "job_state": job_state,
                "command_state": command_state,
            })),
        )
            .into_response(),
        FailOutcome::Exhausted {
            already_settled,
            job_state,
            command_state,
        } => (
            StatusCode::OK,
            Json(json!({
                "protocol_version": "1",
                "action": if already_settled { "skip" } else { "accepted" },
                "attempt_id": attempt_id,
                "job_state": job_state,
                "command_state": command_state,
            })),
        )
            .into_response(),
        FailOutcome::Retry => (
            StatusCode::OK,
            Json(json!({
                "protocol_version": "1",
                "action": "retry",
                "retryable": true,
                "attempt_id": attempt_id,
                "job_state": null,
                "command_state": null,
            })),
        )
            .into_response(),
        FailOutcome::StaleAttempt => err(
            409,
            "stale_attempt",
            "attempt is not current",
            json!({"attempt_id": attempt_id}),
        ),
        FailOutcome::TerminalJob => err(
            409,
            "terminal_job",
            "job is already terminal",
            json!({"attempt_id": attempt_id}),
        ),
    }
}

pub async fn worker_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let worker_id = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.len() > SMALL_JSON_MAX_BYTES {
        return invalid("body too large");
    }
    let body = match read_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_version(&body) {
        return resp;
    }
    let body_worker = body.get("worker_id").and_then(|v| v.as_str()).unwrap_or("");
    if body_worker != worker_id {
        return invalid("worker_id does not match X-Worker-Id");
    }
    let incarnation = body
        .get("incarnation")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if !incarnation.starts_with("inc_") {
        return invalid("incarnation must start with inc_");
    }
    let phase = body.get("phase").and_then(|v| v.as_str()).unwrap_or("");
    if !matches!(phase, "loading" | "idle" | "working" | "error") {
        return invalid("phase must be one of loading/idle/working/error");
    }
    let current = body.get("current_command_id").and_then(|v| v.as_str());
    let error_class = body.get("error_class").and_then(|v| v.as_str());
    if phase == "error" && error_class.is_none() {
        return invalid("error_class is required when phase=error");
    }
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.upsert_worker_status(&worker_id, incarnation, phase, current, error_class) {
        Ok(at) => (
            StatusCode::OK,
            Json(json!({
                "protocol_version": "1",
                "worker_id": worker_id,
                "incarnation": incarnation,
                "phase": phase,
                "last_seen_at": at,
                "current_command_id": current,
            })),
        )
            .into_response(),
        Err(message) => err(500, "internal_error", &message, json!({})),
    }
}

pub async fn command_view(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(command_id): Path<String>,
) -> Response {
    let _worker = match worker_auth(&state, &headers) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.command_view(&command_id) {
        Some(view) => (
            StatusCode::OK,
            Json(json!({
                "protocol_version": "1",
                "command_id": view.command_id,
                "job_id": view.job_id,
                "command_state": view.state,
                "attempts": view.attempts.iter().map(|(id, st)| json!({"attempt_id": id, "state": st})).collect::<Vec<_>>(),
                "accepted_result": view.accepted_result.map(|(id, sha, size)| json!({
                    "artifact_id": id, "sha256": sha, "size_bytes": size
                })),
            })),
        )
            .into_response(),
        None => err(404, "not_found", "command not found", json!({})),
    }
}

/// 测试接缝：只读，仅当 `STT_RUST_ADMIN=1` 时注册。
pub async fn admin_job_command(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    if let Err(resp) = crate::client_of(&headers, &state) {
        return resp.into_response();
    }
    let store = match state_exec(&state) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.latest_command_for_job(&job_id) {
        Some((command_id, command_state, attempts)) => (
            StatusCode::OK,
            Json(json!({
                "job_id": job_id,
                "command_id": command_id,
                "command_state": command_state,
                "attempts": attempts,
            })),
        )
            .into_response(),
        None => err(404, "not_found", "no command for this job", json!({})),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> Value {
        json!({
            "text": "hello world",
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
            "alignment_precision": "word",
            "backend": "synthetic",
            "model": "synthetic-v1",
            "schema_version": "2"
        })
    }

    #[test]
    fn canonical_result_v2_is_accepted() {
        assert_eq!(validate_canonical_v2(&valid()), Ok(()));
    }

    #[test]
    fn canonical_result_v1_is_rejected() {
        let mut document = valid();
        document["schema_version"] = json!("1");
        assert!(validate_canonical_v2(&document).is_err());
    }

    #[test]
    fn word_precision_requires_a_timed_word() {
        let mut document = valid();
        document["alignment_precision"] = json!("segment");
        document["segments"][0]["words"] = json!([]);
        assert_eq!(validate_canonical_v2(&document), Ok(()));

        document["alignment_precision"] = json!("word");
        assert!(validate_canonical_v2(&document).is_err());
    }

    #[test]
    fn word_timing_is_required() {
        let mut document = valid();
        document["segments"][0]["words"][0] = json!({"text": "hello"});
        assert!(validate_canonical_v2(&document).is_err());
        document["segments"][0]["words"][0] = json!({"text": "hello", "start": 0.0, "end": null});
        assert!(validate_canonical_v2(&document).is_err());
    }

    #[test]
    fn unknown_canonical_keys_are_rejected() {
        let mut document = valid();
        document["unexpected"] = json!(true);
        assert!(validate_canonical_v2(&document).is_err());
    }
}
