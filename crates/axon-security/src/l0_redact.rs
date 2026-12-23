//! Deterministic, zero-new-dependency L0 outbound credential and secret scanner/redactor.
//!
//! Never stores, formats, or returns matched raw secret values in summaries or error diagnostics.

use serde::{Deserialize, Serialize};

/// Policy applied when outbound text matches one or more credential patterns.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboundSecretPolicy {
    /// Block the request pre-send without opening a socket or spawning a subprocess.
    #[default]
    Block,
    /// Replace matched secret spans with `<REDACTED:<category>>` placeholders before sending.
    Redact,
}

impl OutboundSecretPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::Redact => "redact",
        }
    }
}

/// Byte span and rule category of one detected secret (intentionally omits raw secret text).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretMatch {
    pub category: &'static str,
    pub start: usize,
    pub end: usize,
}

/// Result of running L0 outbound secret scanning against text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct L0ScanResult {
    pub hits: usize,
    pub categories: Vec<&'static str>,
    pub redacted_text: Option<String>,
}

impl L0ScanResult {
    pub fn is_clean(&self) -> bool {
        self.hits == 0
    }

    pub fn categories_csv(&self) -> String {
        self.categories.join(",")
    }
}

/// Scan `text` in linear time for common credentials, tokens, headers, and private keys.
pub fn scan_outbound_text(text: &str, policy: OutboundSecretPolicy) -> L0ScanResult {
    let matches = find_secret_matches(text);
    if matches.is_empty() {
        return L0ScanResult {
            hits: 0,
            categories: Vec::new(),
            redacted_text: None,
        };
    }

    let merged = merge_overlapping_matches(matches);
    let mut categories: Vec<&'static str> = Vec::new();
    for m in &merged {
        if !categories.contains(&m.category) {
            categories.push(m.category);
        }
    }
    categories.sort_unstable();

    let redacted_text = match policy {
        OutboundSecretPolicy::Block => None,
        OutboundSecretPolicy::Redact => Some(apply_redactions(text, &merged)),
    };

    L0ScanResult {
        hits: merged.len(),
        categories,
        redacted_text,
    }
}

/// Redact all detected secret spans into `<REDACTED:<category>>` placeholders.
pub fn redact_text_lossless(text: &str) -> (String, usize, Vec<&'static str>) {
    let res = scan_outbound_text(text, OutboundSecretPolicy::Redact);
    let out = res.redacted_text.unwrap_or_else(|| text.to_string());
    (out, res.hits, res.categories)
}

fn apply_redactions(text: &str, merged: &[SecretMatch]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    for m in merged {
        let start = m.start.max(cursor).min(text.len());
        let end = m.end.max(start).min(text.len());
        out.push_str(&text[cursor..start]);
        out.push_str("<REDACTED:");
        out.push_str(m.category);
        out.push('>');
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    out
}

fn merge_overlapping_matches(mut matches: Vec<SecretMatch>) -> Vec<SecretMatch> {
    matches.sort_by_key(|m| (m.start, std::cmp::Reverse(m.end)));
    let mut out: Vec<SecretMatch> = Vec::with_capacity(matches.len());
    for m in matches {
        if let Some(last) = out.last_mut()
            && m.start < last.end
        {
            if m.end > last.end {
                last.end = m.end;
            }
            continue;
        }
        out.push(m);
    }
    out
}

fn find_secret_matches(text: &str) -> Vec<SecretMatch> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();

    // 1. PEM private key blocks.
    scan_pem_private_keys(text, &mut out);

    // 2. HTTP Authorization headers (`Authorization: ...` or `Authorization=...`).
    scan_auth_headers(text, &mut out);

    // 3. `Bearer <token>` (skip already-redacted `<REDACTED...>`).
    scan_bearer_tokens(text, &mut out);

    // 4. Google OAuth URL / query secret params.
    scan_google_oauth_and_query(text, &mut out);

    // 5. Key/value secret assignments (word-boundary guarded to avoid `api_key_env` / Rust types).
    scan_secret_assignments(text, &mut out);

    // 6. Self-identifying token prefixes.
    scan_prefix_tokens(bytes, b"sk-", 12, "openai_api_key", &mut out);
    scan_prefix_tokens(bytes, b"AIza", 20, "google_api_key", &mut out);
    scan_prefix_tokens(bytes, b"4/0", 20, "google_api_key", &mut out);
    scan_aws_access_keys(bytes, &mut out);
    for prefix in [
        &b"ghp_"[..],
        b"gho_",
        b"ghu_",
        b"ghs_",
        b"ghr_",
        b"github_pat_",
    ] {
        scan_prefix_tokens(bytes, prefix, 12, "github_token", &mut out);
    }
    for prefix in [b"xoxb-", b"xoxa-", b"xoxp-", b"xoxr-", b"xoxs-"] {
        scan_prefix_tokens(bytes, prefix, 10, "slack_token", &mut out);
    }
    scan_prefix_tokens(bytes, b"mdcg1.", 6, "axon_internal_token", &mut out);
    scan_prefix_tokens(bytes, b"tk_", 10, "axon_internal_token", &mut out);
    scan_jwt_tokens(bytes, &mut out);

    out
}

fn scan_pem_private_keys(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find("-----begin ") {
        let start = pos + rel;
        let header_end = lower[start..]
            .find('\n')
            .map_or(text.len(), |off| start + off);
        let header = &lower[start..header_end];
        if header.contains("private key") {
            let block_end = lower[header_end..]
                .find("-----end ")
                .and_then(|e_rel| {
                    let end_start = header_end + e_rel;
                    lower[end_start..].find("-----").and_then(|_| {
                        lower[end_start + 9..]
                            .find("-----")
                            .map(|tail| end_start + 9 + tail + 5)
                    })
                })
                .unwrap_or(header_end);
            out.push(SecretMatch {
                category: "pem_private_key",
                start,
                end: block_end,
            });
            pos = block_end;
        } else {
            pos = header_end.saturating_add(1).min(text.len());
        }
    }
}

fn scan_auth_headers(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    for key in ["authorization:", "authorization=", "proxy-authorization:"] {
        let mut pos = 0usize;
        while let Some(rel) = lower[pos..].find(key) {
            let start = pos + rel;
            if start > 0 && is_ident_char(bytes[start - 1]) {
                pos = start + key.len();
                continue;
            }
            let mut i = start + key.len();
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if lower[i..].starts_with("bearer ") {
                i += 7;
                while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                    i += 1;
                }
            } else if lower[i..].starts_with("basic ") {
                i += 6;
                while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                    i += 1;
                }
            }
            if let Some(val_end) = value_token_end(text, i) {
                let val = &text[i..val_end];
                if !is_safe_placeholder(val) {
                    out.push(SecretMatch {
                        category: "authorization_header",
                        start: i,
                        end: val_end,
                    });
                }
                pos = val_end;
            } else {
                pos = i;
            }
        }
    }
}

fn scan_bearer_tokens(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    let needle = "bearer";
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find(needle) {
        let start = pos + rel;
        let after = start + needle.len();
        let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
        let right_ws = after < bytes.len() && matches!(bytes[after], b' ' | b'\t');
        if left_ok && right_ws {
            let mut i = after;
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if let Some(end) = value_token_end(text, i) {
                let val = &text[i..end];
                if val.len() >= 4 && !is_safe_placeholder(val) {
                    out.push(SecretMatch {
                        category: "bearer_token",
                        start: i,
                        end,
                    });
                }
                pos = end;
                continue;
            }
        }
        pos = after;
    }
}

fn scan_google_oauth_and_query(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find("accounts.google.com/") {
        let start = pos + rel;
        let end = bytes[start..]
            .iter()
            .position(|&b| b.is_ascii_whitespace() || matches!(b, b'"' | b'\'' | b')' | b'>'))
            .map_or(bytes.len(), |off| start + off);
        out.push(SecretMatch {
            category: "google_api_key",
            start,
            end,
        });
        pos = end;
    }
    for param in [
        "?code=",
        "&code=",
        "?token=",
        "&token=",
        "?state=",
        "&state=",
        "?api_key=",
        "&api_key=",
    ] {
        let mut p = 0usize;
        while let Some(rel) = lower[p..].find(param) {
            let vstart = p + rel + param.len();
            if let Some(vend) = value_token_end(text, vstart) {
                let val = &text[vstart..vend];
                if !is_safe_placeholder(val) {
                    out.push(SecretMatch {
                        category: "url_secret_query",
                        start: vstart,
                        end: vend,
                    });
                }
                p = vend;
            } else {
                p = vstart;
            }
        }
    }
}

fn scan_secret_assignments(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    let keys = [
        "access_token",
        "refresh_token",
        "client_secret",
        "api_key",
        "api-key",
        "apikey",
        "auth_token",
        "private_key",
        "password",
        "secret",
    ];
    for key in keys {
        let mut pos = 0usize;
        while let Some(rel) = lower[pos..].find(key) {
            let start = pos + rel;
            let after_key = start + key.len();
            let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
            // Do not match `api_key_env`, `api_key_present`, `secret_policy`, etc.
            let right_boundary = after_key < bytes.len() && !is_ident_char(bytes[after_key]);
            if !left_ok || !right_boundary {
                pos = after_key;
                continue;
            }
            let mut i = after_key;
            // Allow closing quote for JSON keys like `"api_key": "..."`.
            if i < bytes.len() && matches!(bytes[i], b'"' | b'\'') {
                i += 1;
            }
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if i >= bytes.len() || !matches!(bytes[i], b'=' | b':') {
                pos = after_key;
                continue;
            }
            // Reject Rust path separator `::`!
            if bytes[i] == b':' && bytes.get(i + 1) == Some(&b':') {
                pos = after_key;
                continue;
            }
            let sep = bytes[i];
            i += 1;
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            let quoted = bytes.get(i).copied().filter(|&b| b == b'"' || b == b'\'');
            let vstart = if quoted.is_some() { i + 1 } else { i };
            let vend = if let Some(q) = quoted {
                bytes[vstart..]
                    .iter()
                    .position(|&b| b == q || b == b'\n' || b == b'\r')
                    .map_or(bytes.len(), |off| vstart + off)
            } else {
                value_token_end(text, vstart).unwrap_or(vstart)
            };
            if vend > vstart {
                let val = &text[vstart..vend];
                // Skip Rust/TS type annotations (`api_key: Option<&str>`, `password: String`)
                // and safe literals (`None`, `null`, `<REDACTED>`).
                let looks_like_type = sep == b':'
                    && quoted.is_none()
                    && (val.starts_with("Option")
                        || val.starts_with("&str")
                        || val.starts_with("String")
                        || val.starts_with("bool")
                        || val.starts_with("u32")
                        || val.starts_with("u64")
                        || val.starts_with("usize")
                        || val.starts_with("string")
                        || val.starts_with("number")
                        || val.starts_with("boolean")
                        || val == "null"
                        || val == "None"
                        || val == "true"
                        || val == "false"
                        || val == "undefined");
                let looks_like_non_secret_literal = val == "None"
                    || val == "null"
                    || val == "true"
                    || val == "false"
                    || is_safe_placeholder(val)
                    || (val.len() < 4 && quoted.is_none());
                if !looks_like_type && !looks_like_non_secret_literal {
                    out.push(SecretMatch {
                        category: "secret_assignment",
                        start: vstart,
                        end: vend,
                    });
                }
            }
            pos = vend.max(after_key);
        }
    }
}

fn scan_prefix_tokens(
    bytes: &[u8],
    prefix: &[u8],
    min_tail: usize,
    category: &'static str,
    out: &mut Vec<SecretMatch>,
) {
    let mut pos = 0usize;
    while pos + prefix.len() <= bytes.len() {
        let Some(rel) = find_bytes(&bytes[pos..], prefix) else {
            break;
        };
        let start = pos + rel;
        let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
        let tail_start = start + prefix.len();
        let mut end = tail_start;
        while end < bytes.len() && is_token_char(bytes[end]) {
            end += 1;
        }
        if left_ok && end - tail_start >= min_tail {
            out.push(SecretMatch {
                category,
                start,
                end,
            });
            pos = end;
        } else {
            pos = tail_start;
        }
    }
}

fn scan_aws_access_keys(bytes: &[u8], out: &mut Vec<SecretMatch>) {
    for prefix in [b"AKIA", b"ASIA"] {
        let mut pos = 0usize;
        while pos + 20 <= bytes.len() {
            let Some(rel) = find_bytes(&bytes[pos..], prefix) else {
                break;
            };
            let start = pos + rel;
            let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
            let end = start + 20;
            let right_ok = end == bytes.len() || !is_ident_char(bytes[end]);
            if left_ok
                && right_ok
                && bytes[start + 4..end]
                    .iter()
                    .all(|&b| b.is_ascii_uppercase() || b.is_ascii_digit())
            {
                out.push(SecretMatch {
                    category: "aws_access_key",
                    start,
                    end,
                });
                pos = end;
            } else {
                pos = start + 4;
            }
        }
    }
}

fn scan_jwt_tokens(bytes: &[u8], out: &mut Vec<SecretMatch>) {
    let mut pos = 0usize;
    while let Some(rel) = find_bytes(&bytes[pos..], b"eyJ") {
        let start = pos + rel;
        let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
        let mut end = start;
        let mut dots = 0usize;
        while end < bytes.len() && is_jwt_char(bytes[end]) {
            if bytes[end] == b'.' {
                dots += 1;
            }
            end += 1;
        }
        if left_ok && dots == 2 && end - start >= 32 {
            out.push(SecretMatch {
                category: "jwt_token",
                start,
                end,
            });
            pos = end;
        } else {
            pos = start + 3;
        }
    }
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn value_token_end(text: &str, start: usize) -> Option<usize> {
    if start >= text.len() {
        return None;
    }
    let bytes = text.as_bytes();
    let mut end = start;
    while end < bytes.len() {
        let b = bytes[end];
        if b.is_ascii_whitespace()
            || matches!(b, b'"' | b'\'' | b',' | b';' | b')' | b']' | b'}' | b'&')
        {
            break;
        }
        end += 1;
    }
    (end > start).then_some(end)
}

fn is_safe_placeholder(val: &str) -> bool {
    let trimmed = val.trim();
    trimmed.is_empty()
        || trimmed.starts_with("<REDACTED")
        || trimmed == "<redacted>"
        || trimmed == "..."
        || trimmed.starts_with("env:")
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')
}

fn is_jwt_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_and_redacts_common_secret_categories_without_false_positives() {
        let clean = r#"
            api_key_env = "OPENAI_API_KEY"
            fn connect(api_key: Option<&str>, password: String) -> bool { false }
            let x = Some(env:OPENAI_API_KEY);
            let already = "<REDACTED:openai_api_key>";
            let auth = "Bearer <REDACTED:bearer_token>";
        "#;
        let res = scan_outbound_text(clean, OutboundSecretPolicy::Block);
        assert!(
            res.is_clean(),
            "unexpected false positive: {:?}",
            res.categories
        );

        let fake_sk = ["sk", "-projFakeSecretValue123456"].concat();
        let fake_aws = ["AKIA", "1234567890ABCDEF"].concat();
        let fake_gh = ["ghp_", "abcdefghijklmnop1234"].concat();
        let fake_pem = [
            "-----BEGIN ",
            "RSA PRIVATE KEY-----\nMIIE...\n-----END ",
            "RSA PRIVATE KEY-----",
        ]
        .concat();
        let dirty = format!(
            "Authorization: Bearer abcDEF123456\nkey={fake_sk}\naws={fake_aws}\ngh={fake_gh}\n{fake_pem}"
        );
        let blocked = scan_outbound_text(&dirty, OutboundSecretPolicy::Block);
        assert!(!blocked.is_clean());
        assert!(blocked.redacted_text.is_none());
        assert!(blocked.categories.contains(&"authorization_header"));
        assert!(blocked.categories.contains(&"openai_api_key"));
        assert!(blocked.categories.contains(&"aws_access_key"));
        assert!(blocked.categories.contains(&"github_token"));
        assert!(blocked.categories.contains(&"pem_private_key"));

        let redacted = scan_outbound_text(&dirty, OutboundSecretPolicy::Redact);
        let text = redacted.redacted_text.unwrap();
        assert!(!text.contains(&fake_sk));
        assert!(!text.contains(&fake_aws));
        assert!(!text.contains(&fake_gh));
        assert!(!text.contains("abcDEF123456"));
        assert!(!text.contains("PRIVATE KEY"));
    }
}
