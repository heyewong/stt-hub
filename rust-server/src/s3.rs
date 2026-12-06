//! Garage / S3 预签名（SigV4 query 形式）。
//!
//! 只做一件事：给 `source_type="garage"` 的任务签发一个短期可取的 GET URL。
//! 结果字节不走 S3（那是裸字节 HTTP 落本地盘），所以这里不需要对象存储客户端，
//! 只需要把签名算对。
//!
//! 算错的表现不是报错，而是 worker 拿到 403——所以下面的单测直接用 AWS 官方文档里
//! 那个公开的签名样例做对照：签名对不上就是算法错，没有解释空间。

use sha2::{Digest, Sha256};

use crate::internal::hmac_sha256;

#[derive(Clone)]
pub struct S3Config {
    /// 形如 `http://garage.example:3900`，末尾不带斜杠。
    pub endpoint: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    /// 本 facade 被允许读取的桶。客户端指定的 bucket 必须等于它，否则拒绝。
    pub bucket: Option<String>,
}

impl S3Config {
    pub fn from_env() -> Option<Self> {
        let endpoint = std::env::var("STT_RUST_S3_ENDPOINT").ok()?;
        if endpoint.trim().is_empty() {
            return None;
        }
        Some(Self {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            region: std::env::var("STT_RUST_S3_REGION").unwrap_or_else(|_| "garage".to_string()),
            access_key: std::env::var("STT_RUST_S3_ACCESS_KEY").ok()?,
            secret_key: std::env::var("STT_RUST_S3_SECRET_KEY").ok()?,
            bucket: std::env::var("STT_RUST_S3_BUCKET")
                .ok()
                .filter(|s| !s.is_empty()),
        })
    }
}

/// RFC3986 百分号编码。`keep_slash` 用于路径：S3 的 canonical URI 保留层级分隔符。
fn uri_encode(input: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        let c = *byte as char;
        let unreserved = c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~');
        if unreserved || (keep_slash && c == '/') {
            out.push(c);
        } else {
            out.push_str(&format!("%{:02X}", byte));
        }
    }
    out
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    format!("{:x}", hasher.finalize())
}

fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    hmac_sha256(key, data)
}

/// 2023-05-24T00:00:00Z → 20230524T000000Z
fn amz_date(epoch_secs: i64) -> String {
    let iso = crate::execution::iso_public(epoch_secs);
    // iso 形如 2026-11-04T10:17:34Z
    let digits: String = iso
        .chars()
        .filter(|c| c.is_ascii_digit())
        .collect::<String>();
    // yyyymmdd + hhmmss
    format!("{}T{}Z", &digits[0..8], &digits[8..14])
}

/// 低层：按 SigV4 query 形式算签名并拼出完整 URL。
#[allow(clippy::too_many_arguments)]
fn presign_url(
    scheme_host: &str,
    path: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
    amz_date_str: &str,
    expires: u64,
) -> String {
    let date_only = &amz_date_str[0..8];
    let scope = format!("{}/{}/s3/aws4_request", date_only, region);
    let host = scheme_host
        .split("://")
        .nth(1)
        .unwrap_or(scheme_host)
        .to_string();

    // 查询参数按 key 排序；只有 SignedHeaders=host，因为 GET 不带其它头。
    let query = format!(
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={}&X-Amz-Date={}&X-Amz-Expires={}&X-Amz-SignedHeaders=host",
        uri_encode(&format!("{}/{}", access_key, scope), false),
        amz_date_str,
        expires
    );
    let canonical_request = format!(
        "GET\n{}\n{}\nhost:{}\n\nhost\nUNSIGNED-PAYLOAD",
        uri_encode(path, true),
        query,
        host
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date_str,
        scope,
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac(
        format!("AWS4{}", secret_key).as_bytes(),
        date_only.as_bytes(),
    );
    let k_region = hmac(&k_date, region.as_bytes());
    let k_service = hmac(&k_region, b"s3");
    let k_signing = hmac(&k_service, b"aws4_request");
    let signature = {
        let raw = hmac(&k_signing, string_to_sign.as_bytes());
        raw.iter().map(|b| format!("{:02x}", b)).collect::<String>()
    };
    format!(
        "{}{}?{}&X-Amz-Signature={}",
        scheme_host,
        uri_encode(path, true),
        query,
        signature
    )
}

/// 给 `bucket/key` 签一个 GET URL（path-style，Garage 默认）。
pub fn presign_get(cfg: &S3Config, bucket: &str, key: &str, expires_secs: u64) -> String {
    let path = format!(
        "/{}/{}",
        bucket.trim_matches('/'),
        key.trim_start_matches('/')
    );
    let now = crate::execution::epoch_now() as i64;
    presign_url(
        &cfg.endpoint,
        &path,
        &cfg.region,
        &cfg.access_key,
        &cfg.secret_key,
        &amz_date(now),
        expires_secs,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AWS 官方文档「Authenticating Requests: Using Query Parameters (AWS Signature
    /// Version 4)」里的样例。签名对不上就是算法错——这条不看实现、只看输出。
    #[test]
    fn matches_aws_documented_presigned_get() {
        let url = presign_url(
            "https://examplebucket.s3.amazonaws.com",
            "/test.txt",
            "us-east-1",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "20130524T000000Z",
            86400,
        );
        assert!(
            url.ends_with(
                "X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
            ),
            "签名与 AWS 文档样例不一致: {url}"
        );
        assert!(url.contains("X-Amz-Expires=86400"));
        assert!(url.contains("X-Amz-SignedHeaders=host"));
        assert!(url.contains(
            "X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
        ));
    }

    #[test]
    fn encodes_special_characters_in_key() {
        let cfg = S3Config {
            endpoint: "http://garage.local:3900".to_string(),
            region: "garage".to_string(),
            access_key: "gk".to_string(),
            secret_key: "sk".to_string(),
            bucket: Some("stt-media".to_string()),
        };
        let url = presign_get(&cfg, "stt-media", "audio/中文 名.wav", 300);
        assert!(url.starts_with("http://garage.local:3900/stt-media/audio/"));
        // 空格与中文都要被百分号编码，不能原样出现
        assert!(!url.contains(' '));
        assert!(url.contains("%20"));
        assert!(url.contains("%E4%B8%AD"));
        assert!(url.contains("X-Amz-Expires=300"));
    }
}
