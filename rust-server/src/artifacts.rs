//! 产物落盘：完成时把结果写成三份文件，读取时从磁盘回。
//!
//! 这一步之前，`/result` 与 `/artifact/{fmt}` 都是从任务字段**现算**的——同一个函数、
//! 同一份数据，所以「两个入口不一致」这类问题在结构上不可能发生。
//!
//! 落盘之后就不一样了：写路径（完成时生成）和读路径（HTTP 处理）成了两条独立的代码，
//! 中间靠 `{storage}/results/{job_id}/result.{json,txt,srt}` 这个约定连接。
//! 这正是 DEF-001 那类「声明的链接与真实路由不一致」缺陷的温床。

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

/// job id 会参与路径拼接，所以必须做形状校验（与 Python 的 `_resolve_artifact_path` 同责）。
pub fn valid_job_id(job_id: &str) -> bool {
    let Some(hex) = job_id.strip_prefix("tr_") else {
        return false;
    };
    hex.len() == 32 && hex.chars().all(|c| c.is_ascii_hexdigit())
}

fn job_dir(root: &Path, job_id: &str) -> Option<PathBuf> {
    if !valid_job_id(job_id) {
        return None;
    }
    Some(root.join("results").join(job_id))
}

pub fn srt_body(text: &str, start: f64, end: f64) -> String {
    let stamp = |v: f64| {
        let ms = (v * 1000.0).round() as i64;
        format!(
            "{:02}:{:02}:{:02},{:03}",
            ms / 3_600_000,
            (ms % 3_600_000) / 60_000,
            (ms % 60_000) / 1000,
            ms % 1000
        )
    };
    format!("1\n{} --> {}\n{}\n", stamp(start), stamp(end), text)
}

/// 写下三份产物。返回写入的字节数，便于日志与证据核对。
pub fn write_all(root: &Path, job_id: &str, result: &Value) -> std::io::Result<(u64, u64, u64)> {
    let Some(dir) = job_dir(root, job_id) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "job id 形状非法",
        ));
    };
    fs::create_dir_all(&dir)?;

    let json = serde_json::to_vec(result)?;
    fs::write(dir.join("result.json"), &json)?;

    let text = result
        .get("text")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let txt = format!("{}\n", text);
    fs::write(dir.join("result.txt"), &txt)?;

    let (start, end) = result
        .get("segments")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .map(|s| {
            (
                s.get("start").and_then(|v| v.as_f64()).unwrap_or(0.0),
                s.get("end").and_then(|v| v.as_f64()).unwrap_or(0.0),
            )
        })
        .unwrap_or((0.0, 0.0));
    let srt = srt_body(&text, start, end);
    fs::write(dir.join("result.srt"), &srt)?;

    Ok((json.len() as u64, txt.len() as u64, srt.len() as u64))
}

/// 读一份产物。`fmt` 只接受 json/txt/srt，其他一律 None（由调用方决定错误码）。
pub fn read(root: &Path, job_id: &str, fmt: &str) -> Option<Vec<u8>> {
    let dir = job_dir(root, job_id)?;
    let ext = match fmt {
        "json" | "txt" | "srt" => fmt,
        _ => return None,
    };
    fs::read(dir.join(format!("result.{}", ext))).ok()
}
