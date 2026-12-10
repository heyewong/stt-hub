//! 存储接缝：同一个 HTTP 层，两种后端（内存 / SQLite）。
//!
//! 移植时最先变的就是这里。所以把它做成显式 trait，而不是在 handler 里就地改字段：
//! 后端必须能扛住「进程重启后状态还在」和「并发取消与完成竞争」这两件事，
//! 而这恰好是套件能判定的（列表 / 读取 / 取消）。

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;

use rusqlite::{params, Connection, OptionalExtension};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    /// 拥有者 client id。公开视图（job_json）不渲染它——它属于隔离维度，不是契约字段。
    /// `default` 是给老库用的：owner 列是后加的，历史行没有这个字段。
    #[serde(default)]
    pub owner: String,
    pub status: String,
    pub source_type: String,
    pub filename: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub model: Option<String>,
    pub language: Option<String>,
    pub diarize: bool,
    pub min_speakers: Option<i64>,
    pub max_speakers: Option<i64>,
    pub metadata: Value,
    /// 源字节在 storage_root 下的相对路径（upload/url 才有）。公开视图不渲染它。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_locator: Option<String>,
    /// 源字节被 retention 回收的时间。回收后 locator 一并清空，避免留下
    /// “指向一个已经删掉的文件”的假指针。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_cleaned_at: Option<String>,
    /// 结果制品被 retention 回收的时间。公开视图不渲染，但读取路由据此返回 404。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifacts_cleaned_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub cancelled_at: Option<String>,
}

pub enum CancelOutcome {
    /// 本次真的取消了
    Cancelled(Job),
    /// 之前已经取消过：幂等返回，时间戳不变
    Idempotent(Job),
    /// 终态（completed / failed）：409
    InvalidState,
}

pub trait JobStore: Send + Sync {
    fn insert(&self, job: &Job) -> Result<(), String>;
    fn get(&self, id: &str) -> Option<Job>;
    /// 仅当当前状态等于 `from` 时切到 `to`，返回是否生效（用于完成流程的竞争保护）
    fn transition(&self, id: &str, from: &str, to: &str, at: &str, reason: &str) -> bool;
    /// 返回 Err(()) 表示任务不存在
    fn cancel(&self, id: &str, now: &str) -> Result<CancelOutcome, ()>;
    /// 返回最多 `limit` 条，按 (created_at, id) 升序；`after` 为 keyset 游标。
    /// `owner` 为 Some 时只返回该 client 的任务——隔离必须在 SQL/迭代层做，
    /// 不能先取一页再在 handler 里过滤，否则别人的任务会占掉页容量。
    fn list(
        &self,
        owner: Option<&str>,
        status: Option<&str>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Vec<Job>;
    fn idem_get(&self, key: &str) -> Option<(String, String)>;
    fn idem_put(&self, key: &str, fingerprint: &str, job_id: &str);

    /// 启动时回收「上一条命中断在派发/处理中」的任务，返回被回收的 id。
    ///
    /// 不做这件事的后果：进程崩溃或重启后，这些任务永远停在 processing，
    /// 客户端看到的是「一直在处理」，既不会完成也不会失败——线上最难查的形态。
    fn reconcile_stale(&self, _now: &str) -> Vec<String> {
        Vec::new()
    }

    /// 把 owner 为空的历史任务认领给某个 client，返回认领条数。
    ///
    /// 加 owner 之前写下的任务，owner 是空串——而空串不等于任何 client，
    /// 迁移后它们会对**所有人**都变成 404。数据还在，但用户以为丢了。
    fn claim_orphans(&self, _owner: &str) -> usize {
        0
    }

    /// 存储维护（SQLite 的 WAL checkpoint）。内存后端无事可做。
    fn checkpoint(&self) {}

    /// 某任务的状态变更历史（新→旧），用于排障与证据。
    fn events(&self, _job_id: &str) -> Vec<JobEvent> {
        Vec::new()
    }

    /// 所有终态任务。retention 只处理终态，活动任务永远不在回收范围内。
    fn terminal_jobs(&self) -> Vec<Job> {
        let mut out = Vec::new();
        for status in ["completed", "failed", "cancelled"] {
            out.extend(self.list(None, Some(status), None, 100_000));
        }
        out
    }

    /// 记录源字节已回收并清空 locator。返回是否命中该任务。
    fn mark_source_cleaned(&self, _id: &str, _at: &str) -> bool {
        false
    }

    /// 记录结果制品已回收。返回是否命中该任务。
    fn mark_artifacts_cleaned(&self, _id: &str, _at: &str) -> bool {
        false
    }
}

#[derive(Clone, Debug)]
pub struct JobEvent {
    pub from_status: String,
    pub to_status: String,
    pub at: String,
    pub reason: String,
}

// --------------------------------------------------------------------------
// 内存后端：段 2 的参考实现用这个，行为与之前完全一致
// --------------------------------------------------------------------------

#[derive(Default)]
struct Mem {
    jobs: Vec<Job>,
    idem: HashMap<String, (String, String)>,
}

pub struct MemoryStore {
    inner: Mutex<Mem>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Mem::default()),
        }
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Mem> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl JobStore for MemoryStore {
    fn insert(&self, job: &Job) -> Result<(), String> {
        self.lock().jobs.push(job.clone());
        Ok(())
    }

    fn get(&self, id: &str) -> Option<Job> {
        self.lock().jobs.iter().find(|j| j.id == id).cloned()
    }

    fn transition(&self, id: &str, from: &str, to: &str, at: &str, _reason: &str) -> bool {
        let mut mem = self.lock();
        if let Some(job) = mem.jobs.iter_mut().find(|j| j.id == id) {
            if job.status != from {
                return false;
            }
            job.status = to.to_string();
            job.updated_at = at.to_string();
            if to == "processing" {
                job.started_at = Some(at.to_string());
            }
            if to == "completed" {
                job.completed_at = Some(at.to_string());
            }
            return true;
        }
        false
    }

    fn cancel(&self, id: &str, now: &str) -> Result<CancelOutcome, ()> {
        let mut mem = self.lock();
        let job = mem.jobs.iter_mut().find(|j| j.id == id).ok_or(())?;
        match job.status.as_str() {
            "cancelled" => Ok(CancelOutcome::Idempotent(job.clone())),
            "completed" | "failed" => Ok(CancelOutcome::InvalidState),
            _ => {
                job.status = "cancelled".into();
                job.cancelled_at = Some(now.to_string());
                job.updated_at = now.to_string();
                Ok(CancelOutcome::Cancelled(job.clone()))
            }
        }
    }

    fn list(
        &self,
        owner: Option<&str>,
        status: Option<&str>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Vec<Job> {
        let mem = self.lock();
        let mut jobs: Vec<&Job> = mem
            .jobs
            .iter()
            .filter(|j| owner.map(|o| j.owner == o).unwrap_or(true))
            .filter(|j| status.map(|s| j.status == s).unwrap_or(true))
            .collect();
        jobs.sort_by(|a, b| (&a.created_at, &a.id).cmp(&(&b.created_at, &b.id)));
        if let Some((created, id)) = after {
            jobs.retain(|j| (&j.created_at.as_str(), &j.id.as_str()) > (&created, &id));
        }
        jobs.into_iter().take(limit).cloned().collect()
    }

    fn idem_get(&self, key: &str) -> Option<(String, String)> {
        self.lock().idem.get(key).cloned()
    }

    fn idem_put(&self, key: &str, fingerprint: &str, job_id: &str) {
        self.lock().idem.insert(
            key.to_string(),
            (fingerprint.to_string(), job_id.to_string()),
        );
    }

    fn reconcile_stale(&self, now: &str) -> Vec<String> {
        let mut mem = self.lock();
        let mut recovered = Vec::new();
        for job in mem.jobs.iter_mut() {
            if job.status == "submitting" || job.status == "processing" {
                job.status = "queued".to_string();
                job.updated_at = now.to_string();
                recovered.push(job.id.clone());
            }
        }
        recovered
    }

    fn mark_source_cleaned(&self, id: &str, at: &str) -> bool {
        let mut mem = self.lock();
        let Some(job) = mem.jobs.iter_mut().find(|j| j.id == id) else {
            return false;
        };
        job.source_locator = None;
        job.source_cleaned_at = Some(at.to_string());
        true
    }

    fn mark_artifacts_cleaned(&self, id: &str, at: &str) -> bool {
        let mut mem = self.lock();
        let Some(job) = mem.jobs.iter_mut().find(|j| j.id == id) else {
            return false;
        };
        job.artifacts_cleaned_at = Some(at.to_string());
        true
    }
}

// --------------------------------------------------------------------------
// SQLite 后端
// --------------------------------------------------------------------------

/// 表结构带版本号：移植里最容易后悔的就是「schema 一开始没留迁移位」。
const SCHEMA_VERSION: i64 = 1;

const DDL: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
  id         TEXT PRIMARY KEY,
  created_at TEXT NOT NULL,
  status     TEXT NOT NULL,
  owner      TEXT NOT NULL DEFAULT '',
  body       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_order ON jobs(created_at, id);
CREATE INDEX IF NOT EXISTS jobs_status ON jobs(status, created_at, id);
CREATE TABLE IF NOT EXISTS job_events (
  seq        INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id     TEXT NOT NULL,
  from_status TEXT NOT NULL,
  to_status  TEXT NOT NULL,
  at         TEXT NOT NULL,
  reason     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS job_events_job ON job_events(job_id, seq);
CREATE TABLE IF NOT EXISTS idempotency (
  key         TEXT PRIMARY KEY,
  fingerprint TEXT NOT NULL,
  job_id      TEXT NOT NULL
);
"#;

pub struct SqliteStore {
    conn: Mutex<Connection>,
}

impl SqliteStore {
    pub fn open(path: &str) -> Result<Self, String> {
        let conn = Connection::open(path).map_err(|e| format!("打开数据库失败: {e}"))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;",
        )
        .map_err(|e| format!("设置 PRAGMA 失败: {e}"))?;
        conn.execute_batch(DDL)
            .map_err(|e| format!("建表失败: {e}"))?;
        // 老库迁移：owner 是后加的列，已有 jobs 表不会因为 IF NOT EXISTS 得到它。
        // 忽略「列已存在」的错误，其他错误照常暴露。
        let has_owner: bool = conn.prepare("SELECT owner FROM jobs LIMIT 1").is_ok();
        if !has_owner {
            conn.execute_batch("ALTER TABLE jobs ADD COLUMN owner TEXT NOT NULL DEFAULT ''")
                .map_err(|e| format!("迁移 jobs.owner 失败: {e}"))?;
        }
        conn.execute_batch("CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(owner, created_at, id)")
            .map_err(|e| format!("建 owner 索引失败: {e}"))?;
        conn.execute(
            "INSERT INTO meta(key, value) VALUES('schema_version', ?1)
             ON CONFLICT(key) DO NOTHING",
            params![SCHEMA_VERSION.to_string()],
        )
        .map_err(|e| format!("写 schema_version 失败: {e}"))?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn read_body(conn: &Connection, id: &str) -> Option<Job> {
        conn.query_row("SELECT body FROM jobs WHERE id = ?1", params![id], |row| {
            row.get::<_, String>(0)
        })
        .optional()
        .ok()
        .flatten()
        .and_then(|body| serde_json::from_str(&body).ok())
    }

    fn record(conn: &Connection, job_id: &str, from: &str, to: &str, at: &str, reason: &str) {
        let _ = conn.execute(
            "INSERT INTO job_events(job_id, from_status, to_status, at, reason)
             VALUES(?1, ?2, ?3, ?4, ?5)",
            params![job_id, from, to, at, reason],
        );
    }

    fn write_body(conn: &Connection, job: &Job) -> rusqlite::Result<usize> {
        let body = serde_json::to_string(job).unwrap_or_else(|_| "{}".into());
        conn.execute(
            "UPDATE jobs SET status = ?1, body = ?2 WHERE id = ?3",
            params![job.status, body, job.id],
        )
    }

    /// 只改 body、不动 status 列：retention 标记不是状态迁移，不能写 job_events，
    /// 也不能顺手改 updated_at（failed 任务用 updated_at 兜底计算年龄）。
    fn update_body(&self, id: &str, patch: impl FnOnce(&mut Job)) -> bool {
        let mut conn = self.lock();
        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(_) => return false,
        };
        let Some(mut job) = Self::read_body(&tx, id) else {
            return false;
        };
        patch(&mut job);
        let ok = Self::write_body(&tx, &job).is_ok();
        ok && tx.commit().is_ok()
    }
}

impl JobStore for SqliteStore {
    fn insert(&self, job: &Job) -> Result<(), String> {
        let body = serde_json::to_string(job).map_err(|e| e.to_string())?;
        let conn = self.lock();
        conn.execute(
            "INSERT INTO jobs(id, created_at, status, owner, body) VALUES(?1, ?2, ?3, ?4, ?5)",
            params![job.id, job.created_at, job.status, job.owner, body],
        )
        .map_err(|e| format!("写入任务失败: {e}"))?;
        Self::record(&conn, &job.id, "-", &job.status, &job.created_at, "created");
        Ok(())
    }

    fn get(&self, id: &str) -> Option<Job> {
        Self::read_body(&self.lock(), id)
    }

    fn transition(&self, id: &str, from: &str, to: &str, at: &str, reason: &str) -> bool {
        let mut conn = self.lock();
        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(_) => return false,
        };
        let Some(mut job) = Self::read_body(&tx, id) else {
            return false;
        };
        if job.status != from {
            return false;
        }
        job.status = to.to_string();
        job.updated_at = at.to_string();
        if to == "processing" {
            job.started_at = Some(at.to_string());
        }
        if to == "completed" {
            job.completed_at = Some(at.to_string());
        }
        let ok = Self::write_body(&tx, &job).is_ok();
        if ok {
            Self::record(&tx, id, from, to, at, reason);
        }
        if ok && tx.commit().is_ok() {
            true
        } else {
            false
        }
    }

    fn cancel(&self, id: &str, now: &str) -> Result<CancelOutcome, ()> {
        let mut conn = self.lock();
        let tx = conn.transaction().map_err(|_| ())?;
        let job = Self::read_body(&tx, id).ok_or(())?;
        let outcome = match job.status.as_str() {
            "cancelled" => CancelOutcome::Idempotent(job.clone()),
            "completed" | "failed" => CancelOutcome::InvalidState,
            _ => {
                let mut job = job;
                let previous = job.status.clone();
                job.status = "cancelled".into();
                job.cancelled_at = Some(now.to_string());
                job.updated_at = now.to_string();
                Self::write_body(&tx, &job).map_err(|_| ())?;
                Self::record(&tx, id, &previous, "cancelled", now, "cancel");
                CancelOutcome::Cancelled(job)
            }
        };
        tx.commit().map_err(|_| ())?;
        Ok(outcome)
    }

    fn list(
        &self,
        owner: Option<&str>,
        status: Option<&str>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Vec<Job> {
        let conn = self.lock();
        // keyset 用行值比较的展开式，避免依赖 SQLite 版本对 (a,b) > (?,?) 的支持
        // 占位符按实际生效的条件动态生成。固定写 ?1..?5 而只用到其中几个时，
        // 绑定参数的数量会和语句对不上——SQLite 报错，这里吞成空 Vec，
        // 于是 /metrics 悄悄变成「一行样本都没有」。这个坑是靠
        // metrics-jobs-by-status 用例在 SQLite 后端上暴露的：内存后端不走这条路径。
        let mut sql = String::from("SELECT body FROM jobs WHERE 1 = 1");
        let mut bound: Vec<String> = Vec::new();
        if let Some(o) = owner {
            sql.push_str(" AND owner = ?");
            bound.push(o.to_string());
        }
        if let Some(s) = status {
            sql.push_str(" AND status = ?");
            bound.push(s.to_string());
        }
        if let Some((created, id)) = after {
            sql.push_str(" AND (created_at > ? OR (created_at = ? AND id > ?))");
            bound.push(created.to_string());
            bound.push(created.to_string());
            bound.push(id.to_string());
        }
        sql.push_str(" ORDER BY created_at, id LIMIT ?");
        bound.push(limit.to_string());

        let mut stmt = match conn.prepare(&sql) {
            Ok(stmt) => stmt,
            Err(_) => return Vec::new(),
        };
        let refs: Vec<&dyn rusqlite::ToSql> =
            bound.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
        let rows = stmt.query_map(refs.as_slice(), |row| row.get::<_, String>(0));
        match rows {
            Ok(rows) => rows
                .filter_map(|r| r.ok())
                .filter_map(|body| serde_json::from_str::<Job>(&body).ok())
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    fn idem_get(&self, key: &str) -> Option<(String, String)> {
        self.lock()
            .query_row(
                "SELECT fingerprint, job_id FROM idempotency WHERE key = ?1",
                params![key],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .ok()
            .flatten()
    }

    fn idem_put(&self, key: &str, fingerprint: &str, job_id: &str) {
        let _ = self.lock().execute(
            "INSERT INTO idempotency(key, fingerprint, job_id) VALUES(?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET fingerprint = ?2, job_id = ?3",
            params![key, fingerprint, job_id],
        );
    }

    fn reconcile_stale(&self, now: &str) -> Vec<String> {
        let mut conn = self.lock();
        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(_) => return Vec::new(),
        };
        let ids: Vec<String> = {
            let mut stmt = match tx.prepare(
                "SELECT id FROM jobs WHERE status IN ('submitting', 'processing') ORDER BY created_at, id",
            ) {
                Ok(stmt) => stmt,
                Err(_) => return Vec::new(),
            };
            let rows = match stmt.query_map([], |row| row.get::<_, String>(0)) {
                Ok(rows) => rows,
                Err(_) => return Vec::new(),
            };
            let collected: Vec<String> = rows.filter_map(|r| r.ok()).collect();
            collected
        };
        let mut recovered = Vec::new();
        for id in ids {
            if let Some(mut job) = Self::read_body(&tx, &id) {
                let previous = job.status.clone();
                job.status = "queued".to_string();
                job.updated_at = now.to_string();
                if Self::write_body(&tx, &job).is_ok() {
                    Self::record(&tx, &id, &previous, "queued", now, "reconcile");
                    recovered.push(id);
                }
            }
        }
        if tx.commit().is_err() {
            return Vec::new();
        }
        recovered
    }

    fn events(&self, job_id: &str) -> Vec<JobEvent> {
        let conn = self.lock();
        let mut stmt = match conn.prepare(
            "SELECT from_status, to_status, at, reason FROM job_events WHERE job_id = ?1 ORDER BY seq DESC",
        ) {
            Ok(stmt) => stmt,
            Err(_) => return Vec::new(),
        };
        let rows = match stmt.query_map(params![job_id], |row| {
            Ok(JobEvent {
                from_status: row.get(0)?,
                to_status: row.get(1)?,
                at: row.get(2)?,
                reason: row.get(3)?,
            })
        }) {
            Ok(rows) => rows,
            Err(_) => return Vec::new(),
        };
        rows.filter_map(|r| r.ok()).collect()
    }

    fn mark_source_cleaned(&self, id: &str, at: &str) -> bool {
        self.update_body(id, |job| {
            job.source_locator = None;
            job.source_cleaned_at = Some(at.to_string());
        })
    }

    fn mark_artifacts_cleaned(&self, id: &str, at: &str) -> bool {
        self.update_body(id, |job| {
            job.artifacts_cleaned_at = Some(at.to_string());
        })
    }

    fn claim_orphans(&self, owner: &str) -> usize {
        // owner 存了两处：列（供过滤）和 body（结构体的权威来源）。
        // 只改列会得到「列表里有、按 id 读却是 404」——一半生效比不生效更难查。
        let conn = self.lock();
        let mut ids: Vec<(String, String)> = Vec::new();
        if let Ok(mut stmt) = conn.prepare("SELECT id, body FROM jobs WHERE owner = ''") {
            if let Ok(rows) =
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            {
                ids.extend(rows.filter_map(|r| r.ok()));
            }
        }
        let mut claimed = 0;
        for (id, body) in ids {
            let Ok(mut value) = serde_json::from_str::<Value>(&body) else {
                continue;
            };
            value["owner"] = Value::String(owner.to_string());
            let Ok(patched) = serde_json::to_string(&value) else {
                continue;
            };
            if conn
                .execute(
                    "UPDATE jobs SET owner = ?1, body = ?2 WHERE id = ?3",
                    params![owner, patched, id],
                )
                .is_ok()
            {
                claimed += 1;
            }
        }
        claimed
    }

    fn checkpoint(&self) {
        // TRUNCATE：把 WAL 收回主库并把文件缩回去。只 PASSIVE 的话文件会一直留着。
        let _ = self
            .lock()
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_row| Ok(()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 老库（没有 owner 列、body 里也没有 owner 字段）迁移后：
    /// 任务必须能被认领，且**按 id 读**与**列表**看到的是同一个归属。
    ///
    /// 这个测试守的是一个真实踩过的坑：owner 同时存在列和 body 两处，
    /// 只改列会得到「列表里有、按 id 读却 404」——一半生效比不生效更难查。
    #[test]
    fn claiming_orphans_patches_both_the_column_and_the_body() {
        let dir = std::env::temp_dir().join(format!("stt-old-db-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("jobs.db");
        let path_str = path.to_str().unwrap().to_string();

        // 先造一个「加 owner 之前」的库：jobs 表没有 owner 列，body 里也没有 owner 字段
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE jobs (id TEXT PRIMARY KEY, created_at TEXT NOT NULL,
                                    status TEXT NOT NULL, body TEXT NOT NULL);",
            )
            .unwrap();
            let body = r#"{"id":"tr_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","status":"completed",
                "source_type":"upload","filename":"legacy.wav","size_bytes":1024,
                "sha256":"0000000000000000000000000000000000000000000000000000000000000000",
                "model":null,"language":null,"diarize":false,"min_speakers":null,
                "max_speakers":null,"metadata":{},"created_at":"2026-11-01T12:00:00Z",
                "updated_at":"2026-11-01T12:00:00Z","started_at":null,"completed_at":null,
                "cancelled_at":null}"#;
            conn.execute(
                "INSERT INTO jobs(id, created_at, status, body) VALUES(?1, ?2, ?3, ?4)",
                params![
                    "tr_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "2026-11-01T12:00:00Z",
                    "completed",
                    body
                ],
            )
            .unwrap();
        }

        let store = SqliteStore::open(&path_str).unwrap();
        assert_eq!(store.claim_orphans("client-a"), 1, "应当认领 1 条无主任务");

        let job = store
            .get("tr_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .expect("迁移后按 id 必须读得到");
        assert_eq!(job.owner, "client-a", "body 里的 owner 也要被改写");
        let listed = store.list(Some("client-a"), None, None, 10);
        assert_eq!(listed.len(), 1, "列表与按 id 读必须看到同一个归属");
        assert_eq!(store.list(Some("client-b"), None, None, 10).len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cleanup_markers_roundtrip_on_sqlite_without_touching_status() {
        let dir = std::env::temp_dir().join(format!(
            "stt-clean-{}-{}",
            std::process::id(),
            crate::hex32()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = SqliteStore::open(dir.join("jobs.db").to_str().unwrap()).unwrap();
        let at = "2026-12-10T00:00:00Z";
        let job = Job {
            id: "tr_00000000000000000000000000000009".to_string(),
            owner: "client-a".to_string(),
            status: "completed".to_string(),
            source_type: "upload".to_string(),
            filename: "a.wav".to_string(),
            size_bytes: 1,
            sha256: "x".to_string(),
            model: None,
            language: None,
            diarize: false,
            min_speakers: None,
            max_speakers: None,
            metadata: serde_json::json!({}),
            source_locator: Some("sources/tr_00000000000000000000000000000009.bin".to_string()),
            source_cleaned_at: None,
            artifacts_cleaned_at: None,
            created_at: at.to_string(),
            updated_at: at.to_string(),
            started_at: None,
            completed_at: Some(at.to_string()),
            cancelled_at: None,
        };
        store.insert(&job).unwrap();

        assert!(store.mark_source_cleaned(&job.id, at));
        assert!(store.mark_artifacts_cleaned(&job.id, at));
        let got = store.get(&job.id).unwrap();
        assert_eq!(got.status, "completed");
        assert!(got.source_locator.is_none());
        assert_eq!(got.source_cleaned_at.as_deref(), Some(at));
        assert_eq!(got.artifacts_cleaned_at.as_deref(), Some(at));
        assert_eq!(got.updated_at, at, "清理标记不能改 updated_at");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
