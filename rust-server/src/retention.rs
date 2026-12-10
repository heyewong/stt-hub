//! 终态任务的本地存储回收。
//!
//! Rust Server 只把 source 的 locator 和结果制品写进本地存储根：上传音频在
//! `sources/<job>.bin`，结果在 `results/<job>/result.{json,txt,srt}`。没有回收任务，
//! 这两块就只涨不缩——生产上已经因此积到 4.5 GiB。
//!
//! 这里实现的是**重复执行的保留策略**，不是一次性清理脚本：
//!
//! - 只碰终态（completed / failed / cancelled）。活动任务即使文件很旧也不删，
//!   因为 Worker 可能正持有 attempt，删除源字节等于把在飞任务打断。
//! - source 与 result 用各自的时间窗。年龄从终态迁移时刻算起，不是 `created_at`：
//!   一个跑了六天、三小时前才完成的任务，不能因为“创建得早”就被回收。
//! - DB 行永不删除。客户端仍能查询 Job、状态与计数；消失的只是内容。
//! - 回收结果后写 `artifacts_cleaned_at`，读取路由据此返回 404。缺文件本身不能
//!   被解释成 500——清理过的资源是“不存在”，不是“服务坏了”。
//! - 单个文件删除失败只计数并继续。回收任务不是 `readyz` 门禁，不能因为一个
//!   EACCES 让整个控制面退出服务。
//!
//! 时间戳必须是本服务写出的固定宽度 UTC（`YYYY-MM-DDTHH:MM:SSZ`）。解析不了的行
//! 一律跳过：把“读不懂”当成“足够旧”是清理逻辑最危险的默认值。

use std::collections::HashSet;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use crate::storage::{Job, JobStore};

const TERMINAL: [&str; 3] = ["completed", "failed", "cancelled"];

#[derive(Clone, Copy, Debug)]
pub struct RetentionConfig {
    pub input_days: u64,
    pub result_days: u64,
    pub interval: Duration,
    /// 只有显式配置对应保留天数时才回收该类别。这样“只配 input”不会
    /// 意外删掉结果，测试或临时实例也不会因为缺省值扩大删除范围。
    pub delete_inputs: bool,
    pub delete_results: bool,
}

impl RetentionConfig {
    /// 未显式配置保留天数时保持关闭。
    ///
    /// 生产 compose 一直带着 `STT_HUB_*_RETENTION_DAYS`，所以切流后立即生效；
    /// 本地契约套件和临时调试没有这两个变量，不会因为跑一次测试就删掉手里的
    /// fixture。默认值本身仍是 7/30，只是“没有配置”不等于“按默认值开删”。
    pub fn from_env() -> Option<Self> {
        let input = env_u64("STT_HUB_INPUT_RETENTION_DAYS");
        let result = env_u64("STT_HUB_RESULT_RETENTION_DAYS");
        if input.is_none() && result.is_none() {
            return None;
        }
        let interval_seconds = env_u64("STT_HUB_CLEANUP_INTERVAL_SECONDS")
            .unwrap_or(900)
            .max(60);
        Some(Self {
            input_days: sane_days(input, 7),
            result_days: sane_days(result, 30),
            interval: Duration::from_secs(interval_seconds),
            delete_inputs: input.is_some(),
            delete_results: result.is_some(),
        })
    }
}

/// `0` 或异常大的值都不是“更激进/更宽松”的合理配置，而是误配。
///
/// 保留窗最小 1 天、最大 10 年：0 会被当成“所有终态 source 立即删除”，
/// 一个手滑就清空全部暂存；这里回落到默认值，而不是照单执行。
fn sane_days(value: Option<u64>, default: u64) -> u64 {
    match value {
        None | Some(0) => default,
        Some(days) => days.min(3650),
    }
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
}

#[derive(Default, Debug)]
pub struct Report {
    pub inputs_deleted: u64,
    pub input_bytes: u64,
    pub results_deleted: u64,
    pub result_bytes: u64,
    pub skipped_active: u64,
    pub skipped_fresh: u64,
    pub skipped_unknown_time: u64,
    /// 未配置 input/result 保留窗，本轮的对应回收被跳过。
    pub skipped_inputs_disabled: u64,
    pub skipped_results_disabled: u64,
    pub errors: u64,
}

impl Report {
    pub fn bytes_reclaimed(&self) -> u64 {
        self.input_bytes + self.result_bytes
    }
}

pub fn is_terminal(status: &str) -> bool {
    TERMINAL.contains(&status)
}

/// 解析本服务写出的 UTC 时间戳，并用 `iso()` 回写校验（含 2 月 30 日这类假日期）。
pub fn parse_iso_utc(value: &str) -> Option<i64> {
    let bytes = value.as_bytes();
    if bytes.len() != 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'Z'
    {
        return None;
    }
    let number = |start: usize, len: usize| -> Option<i64> {
        let part = value.get(start..start + len)?;
        if !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        part.parse().ok()
    };
    let (year, month, day) = (number(0, 4)?, number(5, 2)?, number(8, 2)?);
    let (hour, minute, second) = (number(11, 2)?, number(14, 2)?, number(17, 2)?);
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let epoch = days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
    (crate::iso(epoch) == value).then_some(epoch)
}

/// Howard Hinnant 的 `days_from_civil`；与 `civil_from_days` 互为逆运算。
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// 终态迁移时刻。`failed` 没有专用列，用 `updated_at` 兜底。
pub fn terminal_epoch(job: &Job) -> Option<i64> {
    job.completed_at
        .as_deref()
        .and_then(parse_iso_utc)
        .or_else(|| job.cancelled_at.as_deref().and_then(parse_iso_utc))
        .or_else(|| parse_iso_utc(&job.updated_at))
}

/// 只允许清理 `sources/` 下的普通相对路径。
///
/// locator 是本服务自己写的，但清理代码是最后一个应该信任它的地方：一个被手工
/// 改坏的 `../` 不该把删除范围带出存储根。
fn safe_source_path(root: &Path, rel: &str) -> Option<PathBuf> {
    let path = Path::new(rel);
    if path.is_absolute() {
        return None;
    }
    let mut components = path.components();
    match components.next() {
        Some(Component::Normal(first)) if first == "sources" => {}
        _ => return None,
    }
    if components.any(|part| !matches!(part, Component::Normal(_))) {
        return None;
    }
    Some(root.join(path))
}

fn file_size(path: &Path) -> u64 {
    fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn remove_file(path: &Path, report: &mut Report) -> bool {
    match fs::remove_file(path) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            report.errors += 1;
            println!("retention: 删除 source 失败 ({})", e.kind());
            false
        }
    }
}

fn directory_bytes(path: &Path) -> u64 {
    let mut total = 0;
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            total += directory_bytes(&path);
        } else {
            total += meta.len();
        }
    }
    total
}

fn remove_dir(path: &Path, report: &mut Report) -> bool {
    match fs::remove_dir_all(path) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            report.errors += 1;
            println!("retention: 删除 result 失败 ({})", e.kind());
            false
        }
    }
}

/// 执行一轮回收。`now` 由调用方注入，测试才能不依赖墙上时钟。
pub fn run_once(store: &dyn JobStore, root: &Path, cfg: RetentionConfig, now: i64) -> Report {
    let mut report = Report::default();
    let now_iso = crate::iso(now);

    for job in store.terminal_jobs() {
        if !is_terminal(&job.status) {
            report.skipped_active += 1;
            continue;
        }
        let Some(epoch) = terminal_epoch(&job) else {
            report.skipped_unknown_time += 1;
            continue;
        };
        let age_days = (now - epoch).max(0) as f64 / 86_400.0;

        if !cfg.delete_inputs {
            report.skipped_inputs_disabled += 1;
        } else if age_days >= cfg.input_days as f64 {
            let mut candidates: HashSet<PathBuf> = HashSet::new();
            candidates.insert(root.join("sources").join(format!("{}.bin", job.id)));
            if let Some(locator) = job.source_locator.as_deref() {
                if let Some(path) = safe_source_path(root, locator) {
                    candidates.insert(path);
                }
            }
            let mut removed = false;
            for path in candidates {
                if !path.is_file() {
                    continue;
                }
                let size = file_size(&path);
                if remove_file(&path, &mut report) {
                    removed = true;
                    report.inputs_deleted += 1;
                    report.input_bytes += size;
                }
            }
            if removed || job.source_locator.is_some() {
                if !store.mark_source_cleaned(&job.id, &now_iso) {
                    report.errors += 1;
                }
            }
        } else {
            report.skipped_fresh += 1;
        }

        if !cfg.delete_results {
            report.skipped_results_disabled += 1;
        } else if age_days >= cfg.result_days as f64 {
            let dir = root.join("results").join(&job.id);
            if dir.is_dir() {
                let size = directory_bytes(&dir);
                if remove_dir(&dir, &mut report) {
                    report.results_deleted += 1;
                    report.result_bytes += size;
                }
            }
            if store
                .get(&job.id)
                .and_then(|j| j.artifacts_cleaned_at)
                .is_none()
                && !store.mark_artifacts_cleaned(&job.id, &now_iso)
            {
                report.errors += 1;
            }
        }
    }

    println!(
        "retention: inputs={} ({} B) results={} ({} B) active={} fresh={} unknown_time={} inputs_disabled={} results_disabled={} errors={}",
        report.inputs_deleted,
        report.input_bytes,
        report.results_deleted,
        report.result_bytes,
        report.skipped_active,
        report.skipped_fresh,
        report.skipped_unknown_time,
        report.skipped_inputs_disabled,
        report.skipped_results_disabled,
        report.errors
    );
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{Job, MemoryStore};
    use serde_json::json;
    use std::sync::Arc;

    fn job(id: &str, status: &str, terminal_at: &str) -> Job {
        Job {
            id: id.to_string(),
            owner: "client-a".to_string(),
            status: status.to_string(),
            source_type: "upload".to_string(),
            filename: "a.wav".to_string(),
            size_bytes: 4,
            sha256: "x".to_string(),
            model: None,
            language: None,
            diarize: false,
            min_speakers: None,
            max_speakers: None,
            metadata: json!({}),
            source_locator: Some(format!("sources/{id}.bin")),
            source_cleaned_at: None,
            artifacts_cleaned_at: None,
            created_at: terminal_at.to_string(),
            updated_at: terminal_at.to_string(),
            started_at: None,
            completed_at: (status == "completed").then(|| terminal_at.to_string()),
            cancelled_at: (status == "cancelled").then(|| terminal_at.to_string()),
        }
    }

    fn temp_root(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "stt-retention-{label}-{}-{}",
            std::process::id(),
            crate::hex32()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parses_only_real_utc_timestamps() {
        assert!(parse_iso_utc("2026-12-10T03:31:07Z").is_some());
        assert!(parse_iso_utc("2026-02-30T00:00:00Z").is_none());
        assert!(parse_iso_utc("2026-12-10T03:31:07+08:00").is_none());
        assert!(parse_iso_utc("not-a-time").is_none());
    }

    #[test]
    fn retention_days_reject_zero_and_absurd_values() {
        assert_eq!(sane_days(None, 7), 7);
        assert_eq!(sane_days(Some(0), 7), 7);
        assert_eq!(sane_days(Some(30), 30), 30);
        assert_eq!(sane_days(Some(99_999), 30), 3650);
    }

    #[test]
    fn rejects_paths_outside_sources() {
        let root = Path::new("/tmp/store");
        assert!(safe_source_path(root, "sources/tr_x.bin").is_some());
        assert!(safe_source_path(root, "../etc/passwd").is_none());
        assert!(safe_source_path(root, "/etc/passwd").is_none());
        assert!(safe_source_path(root, "results/tr_x/result.json").is_none());
        assert!(safe_source_path(root, "sources/../../etc/passwd").is_none());
    }

    #[test]
    fn deletes_only_due_terminal_content_and_keeps_the_job_row() {
        let root = temp_root("due");
        std::fs::create_dir_all(root.join("sources")).unwrap();
        std::fs::create_dir_all(root.join("results")).unwrap();

        let old = "2026-01-01T00:00:00Z";
        let fresh = "2026-12-09T00:00:00Z";
        let jobs = [
            job("tr_00000000000000000000000000000001", "completed", old),
            job("tr_00000000000000000000000000000002", "completed", fresh),
        ];
        let store = Arc::new(MemoryStore::new());
        for job in &jobs {
            std::fs::write(
                root.join("sources").join(format!("{}.bin", job.id)),
                b"abcd",
            )
            .unwrap();
            let dir = root.join("results").join(&job.id);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("result.json"), b"{}").unwrap();
            store.insert(job).unwrap();
        }

        let report = run_once(
            store.as_ref(),
            &root,
            RetentionConfig {
                input_days: 7,
                result_days: 30,
                interval: Duration::from_secs(900),
                delete_inputs: true,
                delete_results: true,
            },
            parse_iso_utc("2026-12-10T00:00:00Z").unwrap(),
        );

        assert_eq!(report.inputs_deleted, 1);
        assert_eq!(report.results_deleted, 1);
        assert!(report.errors == 0);
        assert!(!root
            .join("sources")
            .join(format!("{}.bin", jobs[0].id))
            .exists());
        assert!(!root.join("results").join(&jobs[0].id).exists());
        assert!(root
            .join("sources")
            .join(format!("{}.bin", jobs[1].id))
            .exists());
        let kept = store.get(&jobs[0].id).unwrap();
        assert_eq!(kept.status, "completed");
        assert!(kept.source_locator.is_none());
        assert!(kept.artifacts_cleaned_at.is_some());
    }

    #[test]
    fn keeps_results_when_result_retention_is_not_configured() {
        let root = temp_root("results-disabled");
        std::fs::create_dir_all(root.join("sources")).unwrap();
        let old = "2026-01-01T00:00:00Z";
        let job = job("tr_00000000000000000000000000000003", "completed", old);
        let store = Arc::new(MemoryStore::new());
        std::fs::write(
            root.join("sources").join(format!("{}.bin", job.id)),
            b"abcd",
        )
        .unwrap();
        let dir = root.join("results").join(&job.id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("result.json"), b"{}").unwrap();
        store.insert(&job).unwrap();

        let report = run_once(
            store.as_ref(),
            &root,
            RetentionConfig {
                input_days: 7,
                result_days: 30,
                interval: Duration::from_secs(900),
                delete_inputs: true,
                delete_results: false,
            },
            parse_iso_utc("2026-12-10T00:00:00Z").unwrap(),
        );

        assert_eq!(report.inputs_deleted, 1, "source 仍按 input 窗口回收");
        assert_eq!(report.results_deleted, 0);
        assert_eq!(report.skipped_results_disabled, 1);
        assert!(
            dir.join("result.json").exists(),
            "只配置 input 保留窗时结果不能被删"
        );
        assert!(store.get(&job.id).unwrap().artifacts_cleaned_at.is_none());
    }

    #[test]
    fn result_only_config_does_not_delete_sources() {
        let root = temp_root("inputs-disabled");
        std::fs::create_dir_all(root.join("sources")).unwrap();
        let old = "2026-01-01T00:00:00Z";
        let job = job("tr_00000000000000000000000000000004", "completed", old);
        let store = Arc::new(MemoryStore::new());
        let source = root.join("sources").join(format!("{}.bin", job.id));
        std::fs::write(&source, b"abcd").unwrap();
        let dir = root.join("results").join(&job.id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("result.json"), b"{}").unwrap();
        store.insert(&job).unwrap();

        let report = run_once(
            store.as_ref(),
            &root,
            RetentionConfig {
                input_days: 7,
                result_days: 30,
                interval: Duration::from_secs(900),
                delete_inputs: false,
                delete_results: true,
            },
            parse_iso_utc("2026-12-10T00:00:00Z").unwrap(),
        );

        assert_eq!(report.inputs_deleted, 0);
        assert_eq!(report.results_deleted, 1);
        assert_eq!(report.skipped_inputs_disabled, 1);
        assert!(source.exists(), "只配置 result 保留窗时 source 不能被删");
        assert!(store.get(&job.id).unwrap().source_locator.is_some());
        assert!(store.get(&job.id).unwrap().artifacts_cleaned_at.is_some());
    }
}
