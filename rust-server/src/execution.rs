//! 执行面存储层：命令 / outbox / attempt / 结果产物 / worker 观测。
//!
//! 这一层只做**状态与判定**，不碰 HTTP、NATS、S3。规格来源见
//! `docs/spec/port-attempts.md`（begin 的四条判定顺序、fail 的三类分类、无租约）
//! 与 `docs/spec/port-nats.md`（outbox 形状、command_id 去重）。
//!
//! 三个刻意的决定（写在 `docs/design/rust-execution-plane.md`）：
//! 1. 执行面只做 sqlite，不做内存后端——内存没有恢复语义，两份逻辑必然分叉。
//! 2. 保留 outbox + 轮询，但自带回收：Python 侧 claim 后崩溃会留下 `processing` 孤儿，
//!    而它的 JetStream publisher 没有任何回收路径。这里的 `reclaim_stale_outbox`
//!    就是补那个缺口。
//! 3. 不实现租约。Python 代码里明确没有 lease/expiry/时钟输入，所以这里也不发明定时器：
//!    「同时只有一个 active」由部分唯一索引保证，「旧 attempt 失效」只由新的已认证
//!    `begin` 触发 supersede。

use std::sync::Mutex;

use rusqlite::{params, Connection, OptionalExtension};

/// `fail` 的永久类集合（规格 §2.7）。落终态、不再重试。
const PERMANENT_FAILURES: [&str; 5] = [
    "unsupported_option",
    "capability_unsupported",
    "invalid_input",
    "source_unavailable",
    "model_load_failed",
];

/// `delivery_exhausted` 不是永久类，它走单独的 settle 路径。
const DELIVERY_EXHAUSTED: &str = "delivery_exhausted";

const DDL: &str = r#"
CREATE TABLE IF NOT EXISTS execution_commands (
  id           TEXT PRIMARY KEY,
  job_id       TEXT NOT NULL,
  state        TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  created_at   TEXT NOT NULL,
  -- 发布成功时记下的 JetStream stream sequence。broker 的 MAX_DELIVERIES
  -- advisory 里只有序号、没有消息体，靠它反查是哪条命令。
  stream_seq   INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS commands_one_per_job ON execution_commands(job_id);

CREATE TABLE IF NOT EXISTS outbox (
  id            TEXT PRIMARY KEY,
  job_id        TEXT,
  command_id    TEXT,
  kind          TEXT NOT NULL,
  payload_json  TEXT NOT NULL,
  attempts      INTEGER NOT NULL DEFAULT 0,
  next_attempt_at REAL,
  status        TEXT NOT NULL,
  last_error    TEXT,
  created_at    TEXT NOT NULL,
  sent_at       TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS outbox_command ON outbox(command_id) WHERE command_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS outbox_due ON outbox(status, next_attempt_at);

CREATE TABLE IF NOT EXISTS attempts (
  id                    TEXT PRIMARY KEY,
  command_id            TEXT NOT NULL,
  job_id                TEXT NOT NULL,
  state                 TEXT NOT NULL,
  worker_id             TEXT NOT NULL,
  incarnation           TEXT NOT NULL,
  start_request_id      TEXT NOT NULL,
  broker_delivery_count INTEGER NOT NULL,
  broker_redelivered    INTEGER NOT NULL,
  reported_progress     REAL,
  last_activity_at      TEXT,
  created_at            TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS attempts_start_request
  ON attempts(worker_id, incarnation, start_request_id);
CREATE UNIQUE INDEX IF NOT EXISTS attempts_one_active
  ON attempts(command_id) WHERE state = 'active';

CREATE TABLE IF NOT EXISTS result_artifacts (
  artifact_id TEXT PRIMARY KEY,
  job_id      TEXT NOT NULL,
  attempt_id  TEXT NOT NULL,
  sha256      TEXT NOT NULL,
  size_bytes  INTEGER NOT NULL,
  committed   INTEGER NOT NULL DEFAULT 0,
  created_at  TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS artifacts_one_committed
  ON result_artifacts(job_id) WHERE committed = 1;

CREATE TABLE IF NOT EXISTS worker_observations (
  worker_id          TEXT PRIMARY KEY,
  incarnation        TEXT NOT NULL,
  phase              TEXT NOT NULL,
  current_command_id TEXT,
  error_class        TEXT,
  last_seen_at       TEXT NOT NULL
);
"#;

#[derive(Debug, Clone)]
pub struct OutboxRow {
    pub id: String,
    pub job_id: String,
    pub command_id: String,
    pub payload_json: String,
    pub attempts: i64,
}

#[derive(Debug, Clone)]
pub struct BeginRequest {
    pub command_id: String,
    pub job_id: String,
    pub incarnation: String,
    pub start_request_id: String,
    pub worker_id: String,
    pub delivery_count: i64,
    pub redelivered: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeginAction {
    Execute,
    Skip,
}

#[derive(Debug, Clone)]
pub struct BeginOutcome {
    pub action: BeginAction,
    /// `terminal` | `replay` | `same_delivery` | `new_delivery`
    pub reason: String,
    pub attempt_id: Option<String>,
    pub command_id: String,
    pub job_id: String,
    pub job_state: String,
    pub command_state: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptOp {
    Ok,
    StaleAttempt,
    TerminalJob,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Accepted {
        artifact_id: String,
        job_state: String,
        command_state: String,
    },
    AlreadyAccepted {
        artifact_id: String,
        job_state: String,
        command_state: String,
    },
    ConflictResult,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailOutcome {
    Accepted {
        job_state: String,
        command_state: String,
    },
    Exhausted {
        already_settled: bool,
        job_state: String,
        command_state: String,
    },
    Retry,
    StaleAttempt,
    TerminalJob,
}

#[derive(Debug, Clone)]
pub struct CommandView {
    pub command_id: String,
    pub job_id: String,
    pub state: String,
    pub attempts: Vec<(String, String)>,
    pub accepted_result: Option<(String, String, i64)>,
}

pub struct ExecutionStore {
    conn: Mutex<Connection>,
}

pub fn now_iso() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    iso(secs)
}

pub fn epoch_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// 供其它模块格式化时间用（s3 的 amz-date 需要）。
pub fn iso_public(epoch: i64) -> String {
    iso(epoch)
}

fn iso(epoch: i64) -> String {
    let days = epoch.div_euclid(86_400);
    let rem = epoch.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y,
        m,
        d,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn hex32() -> String {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    let mut out = String::with_capacity(32);
    for _ in 0..32 {
        out.push(char::from_digit(rng.gen_range(0..16), 16).unwrap());
    }
    out
}

impl ExecutionStore {
    pub fn open(path: &str) -> Result<Self, String> {
        let conn = Connection::open(path).map_err(|e| format!("打开数据库失败: {e}"))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;",
        )
        .map_err(|e| format!("设置 PRAGMA 失败: {e}"))?;
        conn.execute_batch(DDL)
            .map_err(|e| format!("创建执行面表失败: {e}"))?;
        // 老库迁移：stream_seq 是后加的列，IF NOT EXISTS 不会替你补。
        if conn
            .prepare("SELECT stream_seq FROM execution_commands LIMIT 1")
            .is_err()
        {
            let _ =
                conn.execute_batch("ALTER TABLE execution_commands ADD COLUMN stream_seq INTEGER");
        }
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    // ---------- 命令与 outbox ----------

    /// 同一个事务里写「命令意图」与「发送意图」，这样 202 返回前命令一定在库里。
    pub fn create_command(
        &self,
        job_id: &str,
        command_id: &str,
        payload_json: &str,
    ) -> Result<(), String> {
        let mut conn = self.lock();
        let tx = conn
            .transaction()
            .map_err(|e| format!("开启事务失败: {e}"))?;
        let at = now_iso();
        tx.execute(
            "INSERT INTO execution_commands(id, job_id, state, payload_json, created_at)
             VALUES(?1, ?2, 'pending', ?3, ?4)",
            params![command_id, job_id, payload_json, at],
        )
        .map_err(|e| format!("写命令失败: {e}"))?;
        let outbox_id = format!("obx_{}", hex32());
        tx.execute(
            "INSERT INTO outbox(id, job_id, command_id, kind, payload_json, attempts,
                                next_attempt_at, status, created_at)
             VALUES(?1, ?2, ?3, 'command', ?4, 0, NULL, 'pending', ?5)",
            params![outbox_id, job_id, command_id, payload_json, at],
        )
        .map_err(|e| format!("写 outbox 失败: {e}"))?;
        tx.commit().map_err(|e| format!("提交事务失败: {e}"))?;
        Ok(())
    }

    /// 取一批到期待发命令，并在同一事务里把它们标成 `processing`。
    pub fn claim_due_outbox(&self, now_epoch: f64, limit: usize) -> Vec<OutboxRow> {
        let mut conn = self.lock();
        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(_) => return Vec::new(),
        };
        let rows: Vec<OutboxRow> = {
            let mut stmt = match tx.prepare(
                "SELECT id, job_id, command_id, payload_json, attempts
                 FROM outbox
                 WHERE status = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= ?1)
                 ORDER BY created_at LIMIT ?2",
            ) {
                Ok(stmt) => stmt,
                Err(_) => return Vec::new(),
            };
            let mapped = stmt.query_map(params![now_epoch, limit as i64], |row| {
                Ok(OutboxRow {
                    id: row.get(0)?,
                    job_id: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
                    command_id: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                    payload_json: row.get(3)?,
                    attempts: row.get(4)?,
                })
            });
            match mapped {
                Ok(iter) => iter.filter_map(|r| r.ok()).collect(),
                Err(_) => return Vec::new(),
            }
        };
        for row in &rows {
            let _ = tx.execute(
                "UPDATE outbox SET status = 'processing' WHERE id = ?1 AND status = 'pending'",
                params![row.id],
            );
        }
        let _ = tx.commit();
        rows
    }

    /// 发布成功：outbox 收尾 + 命令 `pending → sent`，同一事务。
    pub fn record_publish_ack(
        &self,
        outbox_id: &str,
        command_id: &str,
        stream_seq: u64,
    ) -> Result<(), String> {
        let mut conn = self.lock();
        let tx = conn
            .transaction()
            .map_err(|e| format!("开启事务失败: {e}"))?;
        let at = now_iso();
        tx.execute(
            "UPDATE outbox SET status = 'done', sent_at = ?2, last_error = NULL WHERE id = ?1",
            params![outbox_id, at],
        )
        .map_err(|e| format!("更新 outbox 失败: {e}"))?;
        tx.execute(
            "UPDATE execution_commands SET state = 'sent', stream_seq = ?2
             WHERE id = ?1 AND state = 'pending'",
            params![command_id, stream_seq as i64],
        )
        .map_err(|e| format!("更新命令状态失败: {e}"))?;
        tx.commit().map_err(|e| format!("提交事务失败: {e}"))?;
        Ok(())
    }

    /// 发布失败：回 `pending` 并安排下次重试（退避由调用方算）。
    pub fn mark_publish_failed(
        &self,
        outbox_id: &str,
        error: &str,
        next_attempt_at: f64,
    ) -> Result<(), String> {
        let conn = self.lock();
        conn.execute(
            "UPDATE outbox
             SET status = 'pending', attempts = attempts + 1,
                 next_attempt_at = ?2, last_error = ?3
             WHERE id = ?1",
            params![outbox_id, next_attempt_at, error],
        )
        .map_err(|e| format!("更新 outbox 失败: {e}"))?;
        Ok(())
    }

    /// 把卡在 `processing` 的行放回 `pending`。
    ///
    /// 这是 Python 侧缺的那一步：它们 claim 之后如果进程崩了，那行永远是 `processing`，
    /// 命令既不发也不失败。启动时传 0（进程刚起，不可能有在途），运行中传 now-30s。
    pub fn reclaim_stale_outbox(&self, older_than_epoch: f64) -> usize {
        let conn = self.lock();
        conn.execute(
            "UPDATE outbox SET status = 'pending'
             WHERE status = 'processing' AND created_at <= ?1",
            params![iso(older_than_epoch as i64)],
        )
        .unwrap_or(0)
    }

    /// 命令与任务是否已终态。终态优先：worker 拿到这类消息应当 ACK 而不是重投。
    pub fn terminal_of(&self, command_id: &str) -> Option<(String, String)> {
        let conn = self.lock();
        let command_state: Option<String> = conn
            .query_row(
                "SELECT state FROM execution_commands WHERE id = ?1",
                params![command_id],
                |row| row.get(0),
            )
            .optional()
            .ok()
            .flatten();
        let command_state = command_state?;
        let job_id: Option<String> = conn
            .query_row(
                "SELECT job_id FROM execution_commands WHERE id = ?1",
                params![command_id],
                |row| row.get(0),
            )
            .optional()
            .ok()
            .flatten();
        let job_state = job_id
            .as_deref()
            .and_then(|id| job_status(&conn, id))
            .unwrap_or_else(|| "unknown".to_string());
        Some((command_state, job_state))
    }

    // ---------- attempt ----------

    pub fn begin_request_reused_for_other_command(
        &self,
        worker_id: &str,
        incarnation: &str,
        start_request_id: &str,
        command_id: &str,
    ) -> bool {
        let conn = self.lock();
        let existing: Option<String> = conn
            .query_row(
                "SELECT command_id FROM attempts
                 WHERE worker_id = ?1 AND incarnation = ?2 AND start_request_id = ?3",
                params![worker_id, incarnation, start_request_id],
                |row| row.get(0),
            )
            .optional()
            .ok()
            .flatten();
        matches!(existing, Some(found) if found != command_id)
    }

    /// `begin` 的唯一入口。四条判定顺序**不可重排**（规格 §3）：
    /// 终态 → 同 start_request_id 重放 → 同投递事实 → 新投递（supersede 旧 active）。
    pub fn begin_attempt(&self, req: &BeginRequest) -> Result<BeginOutcome, String> {
        let mut conn = self.lock();
        let tx = conn
            .transaction()
            .map_err(|e| format!("开启事务失败: {e}"))?;
        let at = now_iso();

        let command_state: Option<String> = tx
            .query_row(
                "SELECT state FROM execution_commands WHERE id = ?1",
                params![req.command_id],
                |row| row.get(0),
            )
            .optional()
            .ok()
            .flatten();
        let command_state = command_state.ok_or_else(|| "command 未知".to_string())?;
        let command_job: Option<String> = tx
            .query_row(
                "SELECT job_id FROM execution_commands WHERE id = ?1",
                params![req.command_id],
                |row| row.get(0),
            )
            .optional()
            .ok()
            .flatten();
        if command_job.as_deref() != Some(req.job_id.as_str()) {
            return Err("command 不属于该 job".to_string());
        }
        let job_state = job_status(&tx, &req.job_id).ok_or_else(|| "job 未知".to_string())?;

        // 判定 1：终态优先。
        if is_terminal_job(&job_state) || is_terminal_command(&command_state) {
            tx.commit().map_err(|e| e.to_string())?;
            return Ok(BeginOutcome {
                action: BeginAction::Skip,
                reason: "terminal".to_string(),
                attempt_id: None,
                command_id: req.command_id.clone(),
                job_id: req.job_id.clone(),
                job_state,
                command_state,
            });
        }

        // 判定 2：同 (worker, incarnation, start_request_id) 重放。
        let replay: Option<String> = tx
            .query_row(
                "SELECT id FROM attempts
                 WHERE worker_id = ?1 AND incarnation = ?2 AND start_request_id = ?3",
                params![req.worker_id, req.incarnation, req.start_request_id],
                |row| row.get(0),
            )
            .optional()
            .ok()
            .flatten();
        if let Some(attempt_id) = replay {
            tx.commit().map_err(|e| e.to_string())?;
            return Ok(BeginOutcome {
                action: BeginAction::Skip,
                reason: "replay".to_string(),
                attempt_id: Some(attempt_id),
                command_id: req.command_id.clone(),
                job_id: req.job_id.clone(),
                job_state,
                command_state,
            });
        }

        // 判定 3：已有 active attempt，且 worker/incarnation 与投递事实完全一致。
        let active: Option<(String, String, String, i64, i64)> = tx
            .query_row(
                "SELECT id, worker_id, incarnation, broker_delivery_count, broker_redelivered
                 FROM attempts WHERE command_id = ?1 AND state = 'active'",
                params![req.command_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                },
            )
            .optional()
            .ok()
            .flatten();
        if let Some((attempt_id, worker_id, incarnation, count, redelivered)) = active {
            if worker_id == req.worker_id
                && incarnation == req.incarnation
                && count == req.delivery_count
                && (redelivered != 0) == req.redelivered
            {
                tx.commit().map_err(|e| e.to_string())?;
                return Ok(BeginOutcome {
                    action: BeginAction::Skip,
                    reason: "same_delivery".to_string(),
                    attempt_id: Some(attempt_id),
                    command_id: req.command_id.clone(),
                    job_id: req.job_id.clone(),
                    job_state,
                    command_state,
                });
            }
        }

        // 判定 4：新投递。旧 active 置 superseded，建新 active。
        tx.execute(
            "UPDATE attempts SET state = 'superseded' WHERE command_id = ?1 AND state = 'active'",
            params![req.command_id],
        )
        .map_err(|e| format!("supersede 失败: {e}"))?;
        let attempt_id = format!("att_{}", hex32());
        tx.execute(
            "INSERT INTO attempts(id, command_id, job_id, state, worker_id, incarnation,
                                  start_request_id, broker_delivery_count, broker_redelivered,
                                  reported_progress, last_activity_at, created_at)
             VALUES(?1, ?2, ?3, 'active', ?4, ?5, ?6, ?7, ?8, NULL, ?9, ?9)",
            params![
                attempt_id,
                req.command_id,
                req.job_id,
                req.worker_id,
                req.incarnation,
                req.start_request_id,
                req.delivery_count,
                if req.redelivered { 1 } else { 0 },
                at
            ],
        )
        .map_err(|e| format!("建 attempt 失败: {e}"))?;
        tx.execute(
            "UPDATE execution_commands SET state = 'accepted'
             WHERE id = ?1 AND state IN ('pending', 'sent')",
            params![req.command_id],
        )
        .map_err(|e| format!("更新命令状态失败: {e}"))?;
        set_job_state(&tx, &req.job_id, "processing", &at);
        tx.commit().map_err(|e| format!("提交事务失败: {e}"))?;

        Ok(BeginOutcome {
            action: BeginAction::Execute,
            reason: "new_delivery".to_string(),
            attempt_id: Some(attempt_id),
            command_id: req.command_id.clone(),
            job_id: req.job_id.clone(),
            job_state: "processing".to_string(),
            command_state: "accepted".to_string(),
        })
    }

    /// attempt 是否仍是该 command 的 current active，且 job 未终态。
    fn current_guard(conn: &Connection, attempt_id: &str) -> Result<(String, String), AttemptOp> {
        let row: Option<(String, String, String)> = conn
            .query_row(
                "SELECT a.command_id, a.job_id, a.state FROM attempts a WHERE a.id = ?1",
                params![attempt_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .ok()
            .flatten();
        let (command_id, job_id, state) = row.ok_or(AttemptOp::StaleAttempt)?;
        if state != "active" {
            return Err(AttemptOp::StaleAttempt);
        }
        let job_state = job_status(conn, &job_id).unwrap_or_default();
        if is_terminal_job(&job_state) {
            return Err(AttemptOp::TerminalJob);
        }
        Ok((command_id, job_id))
    }

    pub fn record_progress(&self, attempt_id: &str, progress: f64) -> AttemptOp {
        let conn = self.lock();
        if let Err(op) = Self::current_guard(&conn, attempt_id) {
            return op;
        }
        let at = now_iso();
        let affected = conn
            .execute(
                "UPDATE attempts SET reported_progress = ?2, last_activity_at = ?3 WHERE id = ?1",
                params![attempt_id, progress, at],
            )
            .unwrap_or(0);
        if affected == 0 {
            AttemptOp::StaleAttempt
        } else {
            AttemptOp::Ok
        }
    }

    /// broker 报「这条消息投递耗尽」时，按 stream sequence 落终态。
    ///
    /// Python 侧是订阅 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<consumer>`
    /// 再按 advisory 里的序号去取原消息；这里靠发布时记下的 `stream_seq` 反查，
    /// 省掉一次 `get_msg`（async-nats 0.35 也没有直接可用的按序号取消息 API）。
    ///
    /// 返回 `(是否本来就已终态, job_state, command_state)`；找不到对应命令返回 None。
    pub fn settle_exhausted_by_seq(&self, stream_seq: u64) -> Option<(bool, String, String)> {
        let mut conn = self.lock();
        let row: Option<(String, String)> = conn
            .query_row(
                "SELECT id, job_id FROM execution_commands WHERE stream_seq = ?1",
                params![stream_seq as i64],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        let (command_id, job_id) = row?;
        let command_state = conn
            .query_row(
                "SELECT state FROM execution_commands WHERE id = ?1",
                params![command_id],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten()
            .unwrap_or_default();
        let job_state = job_status(&conn, &job_id).unwrap_or_default();
        if is_terminal_job(&job_state) || is_terminal_command(&command_state) {
            return Some((true, job_state, command_state));
        }
        let tx = conn.transaction().ok()?;
        let at = now_iso();
        let _ = tx.execute(
            "UPDATE attempts SET state = 'failed', last_activity_at = ?2
             WHERE command_id = ?1 AND state = 'active'",
            params![command_id, at],
        );
        let _ = tx.execute(
            "UPDATE execution_commands SET state = 'failed' WHERE id = ?1",
            params![command_id],
        );
        set_job_state(&tx, &job_id, "failed", &at);
        let _ = tx.commit();
        Some((false, "failed".to_string(), "failed".to_string()))
    }

    // ---------- 结果产物 ----------

    pub fn store_artifact(
        &self,
        job_id: &str,
        attempt_id: &str,
        sha256: &str,
        size_bytes: i64,
    ) -> Result<String, String> {
        let conn = self.lock();
        let artifact_id = format!("art_{}", hex32());
        conn.execute(
            "INSERT INTO result_artifacts(artifact_id, job_id, attempt_id, sha256, size_bytes,
                                          committed, created_at)
             VALUES(?1, ?2, ?3, ?4, ?5, 0, ?6)",
            params![
                artifact_id,
                job_id,
                attempt_id,
                sha256,
                size_bytes,
                now_iso()
            ],
        )
        .map_err(|e| format!("写产物失败: {e}"))?;
        Ok(artifact_id)
    }

    /// 两段式收尾的第二段。locator 由调用方按 (job_id, artifact_id) 重算，
    /// 这里只负责「哈希对不上是 400 而不是 409」的判定归属。
    pub fn commit_artifact(
        &self,
        job_id: &str,
        attempt_id: &str,
        artifact_id: &str,
        sha256: &str,
        size_bytes: i64,
    ) -> CommitOutcome {
        let mut conn = self.lock();
        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(_) => return CommitOutcome::Unknown,
        };
        let row: Option<(String, i64, i64, String)> = tx
            .query_row(
                "SELECT sha256, size_bytes, committed, attempt_id FROM result_artifacts
                 WHERE artifact_id = ?1 AND job_id = ?2",
                params![artifact_id, job_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .ok()
            .flatten();
        let Some((stored_sha, stored_size, committed, stored_attempt)) = row else {
            return CommitOutcome::Unknown;
        };
        if stored_attempt != attempt_id || stored_sha != sha256 || stored_size != size_bytes {
            return CommitOutcome::ConflictResult;
        }
        let at = now_iso();
        if committed == 0 {
            let _ = tx.execute(
                "UPDATE result_artifacts SET committed = 1 WHERE artifact_id = ?1",
                params![artifact_id],
            );
            let _ = tx.execute(
                "UPDATE attempts SET state = 'done', last_activity_at = ?2 WHERE id = ?1",
                params![attempt_id, at],
            );
            let _ = tx.execute(
                "UPDATE execution_commands SET state = 'accepted' WHERE job_id = ?1",
                params![job_id],
            );
            set_job_state(&tx, job_id, "completed", &at);
            let _ = tx.commit();
            return CommitOutcome::Accepted {
                artifact_id: artifact_id.to_string(),
                job_state: "completed".to_string(),
                command_state: "accepted".to_string(),
            };
        }
        let _ = tx.commit();
        CommitOutcome::AlreadyAccepted {
            artifact_id: artifact_id.to_string(),
            job_state: job_status(&conn, job_id).unwrap_or_else(|| "unknown".to_string()),
            command_state: "accepted".to_string(),
        }
    }

    // ---------- 失败分类 ----------

    pub fn fail_attempt(&self, attempt_id: &str, error_class: &str) -> FailOutcome {
        let mut conn = self.lock();
        let guard = Self::current_guard(&conn, attempt_id);
        let (command_id, job_id) = match guard {
            Ok(pair) => pair,
            Err(op) => {
                return match op {
                    AttemptOp::StaleAttempt => FailOutcome::StaleAttempt,
                    AttemptOp::TerminalJob => FailOutcome::TerminalJob,
                    AttemptOp::Ok => FailOutcome::Retry,
                }
            }
        };

        let exhausted = error_class == DELIVERY_EXHAUSTED;
        let permanent = PERMANENT_FAILURES.contains(&error_class);
        if !exhausted && !permanent {
            // 瞬时失败：不写任何状态，让 worker 重投。
            return FailOutcome::Retry;
        }

        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(_) => return FailOutcome::Retry,
        };
        let at = now_iso();
        let _ = tx.execute(
            "UPDATE attempts SET state = 'failed', last_activity_at = ?2 WHERE id = ?1",
            params![attempt_id, at],
        );
        let _ = tx.execute(
            "UPDATE execution_commands SET state = 'failed' WHERE id = ?1",
            params![command_id],
        );
        set_job_state(&tx, &job_id, "failed", &at);
        let _ = tx.commit();

        if exhausted {
            FailOutcome::Exhausted {
                already_settled: false,
                job_state: "failed".to_string(),
                command_state: "failed".to_string(),
            }
        } else {
            FailOutcome::Accepted {
                job_state: "failed".to_string(),
                command_state: "failed".to_string(),
            }
        }
    }

    // ---------- worker 观测 ----------

    pub fn upsert_worker_status(
        &self,
        worker_id: &str,
        incarnation: &str,
        phase: &str,
        current_command_id: Option<&str>,
        error_class: Option<&str>,
    ) -> Result<String, String> {
        let conn = self.lock();
        let at = now_iso();
        conn.execute(
            "INSERT INTO worker_observations(worker_id, incarnation, phase, current_command_id,
                                             error_class, last_seen_at)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(worker_id) DO UPDATE SET
               incarnation = excluded.incarnation,
               phase = excluded.phase,
               current_command_id = excluded.current_command_id,
               error_class = excluded.error_class,
               last_seen_at = excluded.last_seen_at",
            params![
                worker_id,
                incarnation,
                phase,
                current_command_id,
                error_class,
                at
            ],
        )
        .map_err(|e| format!("写 worker 观测失败: {e}"))?;
        Ok(at)
    }

    pub fn command_view(&self, command_id: &str) -> Option<CommandView> {
        let conn = self.lock();
        let (job_id, state): (String, String) = conn
            .query_row(
                "SELECT job_id, state FROM execution_commands WHERE id = ?1",
                params![command_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .ok()
            .flatten()?;
        let mut attempts = Vec::new();
        if let Ok(mut stmt) =
            conn.prepare("SELECT id, state FROM attempts WHERE command_id = ?1 ORDER BY created_at")
        {
            if let Ok(iter) = stmt.query_map(params![command_id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            }) {
                attempts = iter.filter_map(|r| r.ok()).collect();
            }
        }
        let accepted = conn
            .query_row(
                "SELECT artifact_id, sha256, size_bytes FROM result_artifacts
                 WHERE job_id = ?1 AND committed = 1",
                params![job_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .ok()
            .flatten();
        Some(CommandView {
            command_id: command_id.to_string(),
            job_id,
            state,
            attempts,
            accepted_result: accepted,
        })
    }
}

impl ExecutionStore {
    /// attempt 所属的 job id（不校验状态）。
    pub fn job_of_attempt(&self, attempt_id: &str) -> Option<String> {
        let conn = self.lock();
        conn.query_row(
            "SELECT job_id FROM attempts WHERE id = ?1",
            params![attempt_id],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    /// attempt 的当前状态（调用方用来判 current）。
    pub fn command_view_for_attempt(&self, attempt_id: &str) -> Option<String> {
        let conn = self.lock();
        conn.query_row(
            "SELECT state FROM attempts WHERE id = ?1",
            params![attempt_id],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    /// 测试接缝：某任务当前的命令与其 attempt 列表。
    pub fn latest_command_for_job(
        &self,
        job_id: &str,
    ) -> Option<(String, String, Vec<serde_json::Value>)> {
        let conn = self.lock();
        let row: Option<(String, String)> = conn
            .query_row(
                "SELECT id, state FROM execution_commands WHERE job_id = ?1",
                params![job_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        let (command_id, state) = row?;
        let mut attempts = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT id, state, worker_id, broker_delivery_count FROM attempts
             WHERE command_id = ?1 ORDER BY created_at",
        ) {
            if let Ok(iter) = stmt.query_map(params![command_id], |r| {
                Ok(serde_json::json!({
                    "attempt_id": r.get::<_, String>(0)?,
                    "state": r.get::<_, String>(1)?,
                    "worker_id": r.get::<_, String>(2)?,
                    "delivery_count": r.get::<_, i64>(3)?,
                }))
            }) {
                attempts = iter.filter_map(|r| r.ok()).collect();
            }
        }
        Some((command_id, state, attempts))
    }
}

// ---------- jobs 表联动 ----------

fn job_status(conn: &Connection, job_id: &str) -> Option<String> {
    conn.query_row(
        "SELECT status FROM jobs WHERE id = ?1",
        params![job_id],
        |r| r.get::<_, String>(0),
    )
    .optional()
    .ok()
    .flatten()
}

/// 同步更新 `jobs.status` 列与 body JSON 里的状态。
///
/// 两处都要写：列给索引和查询用，body 是 `Job` 的权威序列化，读路径只认 body。
fn set_job_state(conn: &Connection, job_id: &str, to: &str, at: &str) -> bool {
    let body: Option<String> = conn
        .query_row(
            "SELECT body FROM jobs WHERE id = ?1",
            params![job_id],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten();
    let Some(body) = body else { return false };
    let mut value: serde_json::Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(_) => return false,
    };
    let obj = match value.as_object_mut() {
        Some(o) => o,
        None => return false,
    };
    obj.insert("status".into(), serde_json::Value::String(to.to_string()));
    obj.insert(
        "updated_at".into(),
        serde_json::Value::String(at.to_string()),
    );
    // 注意：Job 里的 Option 序列化成 null（没有 skip_serializing_if），所以「键不存在」
    // 这个判断永远为假——必须判 null。第一版就是漏了这点，完成任务时 started_at 和
    // completed_at 一直是 null，契约的 job-object-complete 直接红。
    let unset = |v: Option<&serde_json::Value>| match v {
        None => true,
        Some(value) => value.is_null(),
    };
    if to == "processing" && unset(obj.get("started_at")) {
        obj.insert(
            "started_at".into(),
            serde_json::Value::String(at.to_string()),
        );
    }
    if (to == "completed" || to == "failed") && unset(obj.get("completed_at")) {
        obj.insert(
            "completed_at".into(),
            serde_json::Value::String(at.to_string()),
        );
    }
    let serialized = value.to_string();
    conn.execute(
        "UPDATE jobs SET status = ?2, body = ?3 WHERE id = ?1",
        params![job_id, to, serialized],
    )
    .map(|n| n > 0)
    .unwrap_or(false)
}

fn is_terminal_job(state: &str) -> bool {
    matches!(state, "completed" | "failed" | "cancelled")
}

fn is_terminal_command(state: &str) -> bool {
    matches!(state, "failed")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db(tag: &str) -> String {
        let mut path = std::env::temp_dir();
        path.push(format!("exec-test-{}-{}.sqlite", tag, epoch_now() as i64));
        let _ = std::fs::remove_file(&path);
        path.to_string_lossy().to_string()
    }

    fn seed_job(store: &ExecutionStore, job_id: &str, status: &str) {
        let conn = store.lock();
        conn.execute(
            "CREATE TABLE IF NOT EXISTS jobs (
               id TEXT PRIMARY KEY, created_at TEXT NOT NULL,
               status TEXT NOT NULL, owner TEXT NOT NULL DEFAULT '', body TEXT NOT NULL)",
            [],
        )
        .unwrap();
        let body = serde_json::json!({
            "id": job_id, "status": status, "created_at": now_iso(), "updated_at": now_iso()
        })
        .to_string();
        conn.execute(
            "INSERT INTO jobs(id, created_at, status, owner, body) VALUES(?1, ?2, ?3, 'c1', ?4)",
            params![job_id, now_iso(), status, body],
        )
        .unwrap();
    }

    fn fetch_status(store: &ExecutionStore, job_id: &str) -> String {
        let conn = store.lock();
        job_status(&conn, job_id).unwrap_or_default()
    }

    #[test]
    fn begin_four_rules_in_order() {
        let path = temp_db("begin");
        let store = ExecutionStore::open(&path).unwrap();
        seed_job(&store, "tr_a", "queued");
        store
            .create_command("tr_a", "cmd_a", "{\"schema\":\"stt.command\"}")
            .unwrap();

        let base = BeginRequest {
            command_id: "cmd_a".into(),
            job_id: "tr_a".into(),
            incarnation: "inc_1".into(),
            start_request_id: "sr_1".into(),
            worker_id: "w1".into(),
            delivery_count: 1,
            redelivered: false,
        };

        // 规则 4：新投递
        let first = store.begin_attempt(&base).unwrap();
        assert_eq!(first.action, BeginAction::Execute);
        assert_eq!(first.reason, "new_delivery");
        let attempt1 = first.attempt_id.clone().unwrap();
        assert_eq!(fetch_status(&store, "tr_a"), "processing");

        // 规则 2：同 start_request_id 重放
        let replay = store.begin_attempt(&base).unwrap();
        assert_eq!(replay.reason, "replay");
        assert_eq!(replay.attempt_id.as_deref(), Some(attempt1.as_str()));

        // 规则 3：换 start_request_id，但投递事实一致
        let mut same = base.clone();
        same.start_request_id = "sr_2".into();
        let same_out = store.begin_attempt(&same).unwrap();
        assert_eq!(same_out.reason, "same_delivery");
        assert_eq!(same_out.attempt_id.as_deref(), Some(attempt1.as_str()));

        // 规则 4 再来一次：投递次数变了，旧 attempt 必须 superseded
        let mut second = base.clone();
        second.start_request_id = "sr_3".into();
        second.delivery_count = 2;
        second.redelivered = true;
        let new = store.begin_attempt(&second).unwrap();
        assert_eq!(new.reason, "new_delivery");
        let attempt2 = new.attempt_id.clone().unwrap();
        assert_ne!(attempt1, attempt2);
        assert_eq!(
            store.record_progress(&attempt1, 0.5),
            AttemptOp::StaleAttempt
        );
        assert_eq!(store.record_progress(&attempt2, 0.5), AttemptOp::Ok);
    }

    #[test]
    fn begin_is_skip_when_terminal() {
        let path = temp_db("terminal");
        let store = ExecutionStore::open(&path).unwrap();
        seed_job(&store, "tr_b", "completed");
        store.create_command("tr_b", "cmd_b", "{}").unwrap();
        let out = store
            .begin_attempt(&BeginRequest {
                command_id: "cmd_b".into(),
                job_id: "tr_b".into(),
                incarnation: "inc_1".into(),
                start_request_id: "sr_1".into(),
                worker_id: "w1".into(),
                delivery_count: 1,
                redelivered: false,
            })
            .unwrap();
        assert_eq!(out.action, BeginAction::Skip);
        assert_eq!(out.reason, "terminal");
        assert!(out.attempt_id.is_none());
    }

    #[test]
    fn only_one_active_attempt_per_command() {
        let path = temp_db("active");
        let store = ExecutionStore::open(&path).unwrap();
        seed_job(&store, "tr_c", "queued");
        store.create_command("tr_c", "cmd_c", "{}").unwrap();
        let req = BeginRequest {
            command_id: "cmd_c".into(),
            job_id: "tr_c".into(),
            incarnation: "inc_1".into(),
            start_request_id: "sr_1".into(),
            worker_id: "w1".into(),
            delivery_count: 1,
            redelivered: false,
        };
        store.begin_attempt(&req).unwrap();
        // 直接插第二条 active：部分唯一索引必须拒绝，而不是悄悄多出一行。
        let conn = store.lock();
        let err = conn.execute(
            "INSERT INTO attempts(id, command_id, job_id, state, worker_id, incarnation,
                                  start_request_id, broker_delivery_count, broker_redelivered,
                                  created_at)
             VALUES('att_dup', 'cmd_c', 'tr_c', 'active', 'w2', 'inc_2', 'sr_9', 1, 0, '2026-01-01T00:00:00Z')",
            [],
        );
        assert!(err.is_err(), "同一 command 不允许两条 active");
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM attempts WHERE command_id = 'cmd_c' AND state = 'active'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn outbox_is_claimed_once() {
        let path = temp_db("outbox");
        let store = ExecutionStore::open(&path).unwrap();
        seed_job(&store, "tr_d", "queued");
        store.create_command("tr_d", "cmd_d", "{}").unwrap();

        let first = store.claim_due_outbox(epoch_now(), 10);
        assert_eq!(first.len(), 1);
        let second = store.claim_due_outbox(epoch_now(), 10);
        assert!(second.is_empty(), "同一行不能被 claim 两次");

        // 崩在发送中途：回收后能再被 claim。
        let reclaimed = store.reclaim_stale_outbox(epoch_now());
        assert_eq!(reclaimed, 1);
        let third = store.claim_due_outbox(epoch_now(), 10);
        assert_eq!(third.len(), 1);
    }

    #[test]
    fn artifact_commit_is_idempotent_but_hash_mismatch_conflicts() {
        let path = temp_db("artifact");
        let store = ExecutionStore::open(&path).unwrap();
        seed_job(&store, "tr_e", "queued");
        store.create_command("tr_e", "cmd_e", "{}").unwrap();
        let begin = store
            .begin_attempt(&BeginRequest {
                command_id: "cmd_e".into(),
                job_id: "tr_e".into(),
                incarnation: "inc_1".into(),
                start_request_id: "sr_1".into(),
                worker_id: "w1".into(),
                delivery_count: 1,
                redelivered: false,
            })
            .unwrap();
        let attempt = begin.attempt_id.unwrap();
        let sha = "a".repeat(64);
        let artifact_id = store.store_artifact("tr_e", &attempt, &sha, 123).unwrap();

        let first = store.commit_artifact("tr_e", &attempt, &artifact_id, &sha, 123);
        assert!(matches!(first, CommitOutcome::Accepted { .. }));
        assert_eq!(fetch_status(&store, "tr_e"), "completed");

        let again = store.commit_artifact("tr_e", &attempt, &artifact_id, &sha, 123);
        assert!(matches!(again, CommitOutcome::AlreadyAccepted { .. }));

        let bad =
            store.commit_artifact("tr_e", &attempt, &artifact_id, "b".repeat(64).as_str(), 123);
        assert_eq!(bad, CommitOutcome::ConflictResult);
    }

    #[test]
    fn fail_classification_three_ways() {
        let path = temp_db("fail");
        let store = ExecutionStore::open(&path).unwrap();
        seed_job(&store, "tr_f", "queued");
        store.create_command("tr_f", "cmd_f", "{}").unwrap();
        let begin = store
            .begin_attempt(&BeginRequest {
                command_id: "cmd_f".into(),
                job_id: "tr_f".into(),
                incarnation: "inc_1".into(),
                start_request_id: "sr_1".into(),
                worker_id: "w1".into(),
                delivery_count: 1,
                redelivered: false,
            })
            .unwrap();
        let attempt = begin.attempt_id.unwrap();

        // 瞬时：不写状态
        assert_eq!(
            store.fail_attempt(&attempt, "pipeline_stalled"),
            FailOutcome::Retry
        );
        assert_eq!(fetch_status(&store, "tr_f"), "processing");

        // 永久：落终态
        match store.fail_attempt(&attempt, "invalid_input") {
            FailOutcome::Accepted { job_state, .. } => assert_eq!(job_state, "failed"),
            other => panic!("期望 Accepted，实际 {:?}", other),
        }
        assert_eq!(fetch_status(&store, "tr_f"), "failed");

        // 第二次：attempt 已非 active
        assert_eq!(
            store.fail_attempt(&attempt, "invalid_input"),
            FailOutcome::StaleAttempt
        );
    }

    #[test]
    fn worker_status_upserts_and_command_view_reads_back() {
        let path = temp_db("status");
        let store = ExecutionStore::open(&path).unwrap();
        seed_job(&store, "tr_g", "queued");
        store.create_command("tr_g", "cmd_g", "{}").unwrap();

        store
            .upsert_worker_status("w1", "inc_1", "idle", None, None)
            .unwrap();
        store
            .upsert_worker_status("w1", "inc_1", "working", Some("cmd_g"), None)
            .unwrap();
        let view = store.command_view("cmd_g").unwrap();
        assert_eq!(view.job_id, "tr_g");
        assert_eq!(view.state, "pending");
        assert!(view.attempts.is_empty());

        let conn = store.lock();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM worker_observations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1, "同一 worker 只应有一行");
        let phase: String = conn
            .query_row(
                "SELECT phase FROM worker_observations WHERE worker_id = 'w1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(phase, "working");
    }
}
