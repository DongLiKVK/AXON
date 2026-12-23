//! Sanitized negative-result persistence for failed patches and deduplication.
//!
//! `axon-store` intentionally has no dependency on `axon-security`, so all summaries,
//! signatures, and metadata fields written here pass through a built-in defense-in-depth
//! secret redactor and strict UTF-8 byte-boundary truncation before reaching SQLite.

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::pool_ledger::read_only_err;
use crate::schema::table_exists;
use crate::store::SqliteStore;

/// Maximum persisted UTF-8 byte length for `sanitized_summary` and `failure_signature`.
pub const MAX_NEGATIVE_SUMMARY_BYTES: usize = 256;

const MAX_NEGATIVE_META_BYTES: usize = 128;

const NEGATIVE_SELECT_COLS: &str = "id, run_id, logical_task_id, repo_baseline, patch_sha256,
    failure_stage, failure_class, failure_signature, sanitized_summary, slot_id, created_at_ms";

/// Input record persisted into `negative_results`.
#[derive(Debug, Clone)]
pub struct NewNegativeResult<'a> {
    pub run_id: Option<&'a str>,
    pub logical_task_id: Option<&'a str>,
    pub repo_baseline: &'a str,
    pub patch_sha256: &'a str,
    pub failure_stage: &'a str,
    pub failure_class: &'a str,
    pub failure_signature: &'a str,
    pub summary: &'a str,
    pub slot_id: Option<&'a str>,
    pub created_at_ms: u64,
}

/// Sanitized negative-result row loaded from `negative_results`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredNegativeResult {
    pub id: i64,
    pub run_id: Option<String>,
    pub logical_task_id: Option<String>,
    pub repo_baseline: String,
    pub patch_sha256: String,
    pub failure_stage: String,
    pub failure_class: String,
    pub failure_signature: String,
    pub sanitized_summary: String,
    pub slot_id: Option<String>,
    pub created_at_ms: u64,
}

/// Apply defense-in-depth secret redaction, collapse control characters into single ASCII
/// spaces, and truncate strictly on UTF-8 char boundaries to at most `max_bytes` bytes.
pub fn sanitize_and_truncate_summary(raw: &str, max_bytes: usize) -> String {
    let step1 = redact_pem_blocks(raw);
    let step2 = redact_authorization_headers(&step1);
    let step3 = redact_bearer_tokens(&step2);
    let step4 = redact_token_prefixes(&step3);
    let step5 = redact_secret_assignments(&step4);
    let collapsed = collapse_control_and_spaces(&step5);
    truncate_utf8_bytes(&collapsed, max_bytes)
}

impl SqliteStore {
    /// Return true when the `negative_results` table exists (safe read-only).
    pub fn has_negative_results_table(&self) -> Result<bool, StoreError> {
        table_exists(&self.conn, "negative_results")
    }

    /// Persist a sanitized negative result row and return its SQLite rowid.
    pub fn record_negative_result(&self, entry: &NewNegativeResult<'_>) -> Result<i64, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let failure_stage =
            sanitize_and_truncate_summary(entry.failure_stage, MAX_NEGATIVE_META_BYTES);
        let failure_class =
            sanitize_and_truncate_summary(entry.failure_class, MAX_NEGATIVE_META_BYTES);
        let failure_signature =
            sanitize_and_truncate_summary(entry.failure_signature, MAX_NEGATIVE_SUMMARY_BYTES);
        let sanitized_summary =
            sanitize_and_truncate_summary(entry.summary, MAX_NEGATIVE_SUMMARY_BYTES);
        let slot_id = entry
            .slot_id
            .map(|s| sanitize_and_truncate_summary(s, MAX_NEGATIVE_META_BYTES));

        self.conn.execute(
            "INSERT INTO negative_results (
                run_id, logical_task_id, repo_baseline, patch_sha256,
                failure_stage, failure_class, failure_signature, sanitized_summary,
                slot_id, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                entry.run_id,
                entry.logical_task_id,
                entry.repo_baseline,
                entry.patch_sha256,
                failure_stage,
                failure_class,
                failure_signature,
                sanitized_summary,
                slot_id,
                entry.created_at_ms as i64,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Look up the most recent recorded failure for `(repo_baseline, patch_sha256)`.
    /// Safe in read-only mode and returns `Ok(None)` if `negative_results` is absent.
    pub fn find_failed_patch(
        &self,
        repo_baseline: &str,
        patch_sha256: &str,
    ) -> Result<Option<StoredNegativeResult>, StoreError> {
        if !self.has_negative_results_table()? {
            return Ok(None);
        }
        let sql = format!(
            "SELECT {NEGATIVE_SELECT_COLS}
             FROM negative_results
             WHERE repo_baseline = ?1 AND patch_sha256 = ?2
             ORDER BY id DESC
             LIMIT 1"
        );
        self.conn
            .query_row(
                &sql,
                params![repo_baseline, patch_sha256],
                map_negative_result_row,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Fetch up to `limit` most recent negative results for `logical_task_id`.
    /// Safe in read-only mode; returns empty when the table is absent or `limit == 0`.
    pub fn recent_negative_results(
        &self,
        logical_task_id: &str,
        limit: usize,
    ) -> Result<Vec<StoredNegativeResult>, StoreError> {
        if limit == 0 || !self.has_negative_results_table()? {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT {NEGATIVE_SELECT_COLS}
             FROM negative_results
             WHERE logical_task_id = ?1
             ORDER BY id DESC
             LIMIT ?2"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(
            params![logical_task_id, limit as i64],
            map_negative_result_row,
        )?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Query negative results optionally scoped to `run_id`, newest first.
    /// Safe in read-only mode; returns empty when the table is absent or `limit == 0`.
    pub fn query_negative_results(
        &self,
        run_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoredNegativeResult>, StoreError> {
        if limit == 0 || !self.has_negative_results_table()? {
            return Ok(Vec::new());
        }
        match run_id {
            Some(rid) => {
                let sql = format!(
                    "SELECT {NEGATIVE_SELECT_COLS}
                     FROM negative_results
                     WHERE run_id = ?1
                     ORDER BY id DESC
                     LIMIT ?2"
                );
                let mut stmt = self.conn.prepare(&sql)?;
                let rows = stmt.query_map(params![rid, limit as i64], map_negative_result_row)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
            }
            None => {
                let sql = format!(
                    "SELECT {NEGATIVE_SELECT_COLS}
                     FROM negative_results
                     ORDER BY id DESC
                     LIMIT ?1"
                );
                let mut stmt = self.conn.prepare(&sql)?;
                let rows = stmt.query_map(params![limit as i64], map_negative_result_row)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
            }
        }
    }

    /// Count negative results optionally scoped to `run_id`. Safe in read-only mode.
    pub fn count_negative_results(&self, run_id: Option<&str>) -> Result<u64, StoreError> {
        if !self.has_negative_results_table()? {
            return Ok(0);
        }
        let count: i64 = match run_id {
            Some(rid) => self.conn.query_row(
                "SELECT COUNT(*) FROM negative_results WHERE run_id = ?1",
                params![rid],
                |r| r.get(0),
            )?,
            None => self
                .conn
                .query_row("SELECT COUNT(*) FROM negative_results", [], |r| r.get(0))?,
        };
        Ok(count.max(0) as u64)
    }
}

fn map_negative_result_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredNegativeResult> {
    Ok(StoredNegativeResult {
        id: row.get(0)?,
        run_id: row.get(1)?,
        logical_task_id: row.get(2)?,
        repo_baseline: row.get(3)?,
        patch_sha256: row.get(4)?,
        failure_stage: row.get(5)?,
        failure_class: row.get(6)?,
        failure_signature: row.get(7)?,
        sanitized_summary: row.get(8)?,
        slot_id: row.get(9)?,
        created_at_ms: row.get::<_, i64>(10)?.max(0) as u64,
    })
}

fn is_word_boundary_before(bytes: &[u8], idx: usize) -> bool {
    if idx == 0 {
        return true;
    }
    let prev = bytes[idx - 1];
    !(prev.is_ascii_alphanumeric() || prev == b'_')
}

fn is_word_boundary_after(bytes: &[u8], idx: usize) -> bool {
    if idx >= bytes.len() {
        return true;
    }
    let next = bytes[idx];
    !(next.is_ascii_alphanumeric() || next == b'_')
}

fn starts_with_ignore_ascii_case(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.len() >= needle.len() && haystack[..needle.len()].eq_ignore_ascii_case(needle)
}

fn find_subslice_ignore_ascii_case(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack
        .windows(needle.len())
        .position(|w| w.eq_ignore_ascii_case(needle))
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn is_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')
}

fn scan_token_end(bytes: &[u8], start: usize) -> usize {
    let mut end = start;
    while end < bytes.len() && is_token_byte(bytes[end]) {
        end += 1;
    }
    // Avoid swallowing trailing sentence punctuation such as `sk-abcdef.`
    while end > start && bytes[end - 1] == b'.' {
        end -= 1;
    }
    end
}

fn redact_pem_blocks(input: &str) -> String {
    const BEGIN: &[u8] = b"-----begin ";
    const END: &[u8] = b"-----end ";
    const DASHES: &[u8] = b"-----";
    const PRIVATE_KEY: &[u8] = b"private key";
    const PLACEHOLDER: &[u8] = b"<REDACTED:pem_private_key>";

    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        if starts_with_ignore_ascii_case(&bytes[i..], BEGIN) {
            let search_end = (i + BEGIN.len() + 64).min(bytes.len());
            if let Some(rel_close) = find_subslice(&bytes[i + BEGIN.len()..search_end], DASHES) {
                let header_end = i + BEGIN.len() + rel_close + DASHES.len();
                if find_subslice_ignore_ascii_case(&bytes[i + BEGIN.len()..header_end], PRIVATE_KEY)
                    .is_some()
                {
                    let mut j = header_end;
                    let mut found_end = None;
                    while j < bytes.len() {
                        if starts_with_ignore_ascii_case(&bytes[j..], END) {
                            let end_limit = (j + END.len() + 64).min(bytes.len());
                            if let Some(rel_end_close) =
                                find_subslice(&bytes[j + END.len()..end_limit], DASHES)
                            {
                                let trailer_end = j + END.len() + rel_end_close + DASHES.len();
                                if find_subslice_ignore_ascii_case(
                                    &bytes[j + END.len()..trailer_end],
                                    PRIVATE_KEY,
                                )
                                .is_some()
                                {
                                    found_end = Some(trailer_end);
                                    break;
                                }
                            }
                        }
                        j += 1;
                    }
                    out.extend_from_slice(PLACEHOLDER);
                    i = found_end.unwrap_or(bytes.len());
                    continue;
                }
                out.extend_from_slice(&bytes[i..header_end]);
                i = header_end;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }

    String::from_utf8(out).expect("ASCII-bounded PEM redaction preserves valid UTF-8")
}

fn redact_authorization_headers(input: &str) -> String {
    const HEADERS: &[&[u8]] = &[b"proxy-authorization", b"authorization"];
    const PLACEHOLDER: &[u8] = b"<REDACTED:authorization_header>";

    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        let mut matched = false;
        if is_word_boundary_before(bytes, i) {
            for header in HEADERS {
                if starts_with_ignore_ascii_case(&bytes[i..], header) {
                    let after_name = i + header.len();
                    if after_name < bytes.len() && matches!(bytes[after_name], b':' | b'=') {
                        let sep = bytes[after_name];
                        let mut val_start = after_name + 1;
                        if sep == b':' && val_start < bytes.len() && bytes[val_start] == b':' {
                            continue;
                        }
                        while val_start < bytes.len() && matches!(bytes[val_start], b' ' | b'\t') {
                            val_start += 1;
                        }
                        let mut scheme_end = val_start;
                        let mut has_scheme = false;
                        for scheme in [b"bearer ".as_slice(), b"basic ".as_slice()] {
                            if starts_with_ignore_ascii_case(&bytes[val_start..], scheme) {
                                scheme_end = val_start + scheme.len();
                                while scheme_end < bytes.len()
                                    && matches!(bytes[scheme_end], b' ' | b'\t')
                                {
                                    scheme_end += 1;
                                }
                                has_scheme = true;
                                break;
                            }
                        }
                        out.extend_from_slice(&bytes[i..scheme_end]);
                        if starts_with_ignore_ascii_case(&bytes[scheme_end..], b"<redacted") {
                            i = scheme_end;
                            matched = true;
                            break;
                        }
                        let mut val_end = scheme_end;
                        if has_scheme {
                            while val_end < bytes.len()
                                && !matches!(
                                    bytes[val_end],
                                    b' ' | b'\t'
                                        | b'\r'
                                        | b'\n'
                                        | b'\0'
                                        | b','
                                        | b';'
                                        | b'"'
                                        | b'\''
                                )
                            {
                                val_end += 1;
                            }
                        } else {
                            while val_end < bytes.len()
                                && !matches!(bytes[val_end], b'\r' | b'\n' | b'\0' | b';')
                            {
                                val_end += 1;
                            }
                        }
                        if val_end > scheme_end {
                            out.extend_from_slice(PLACEHOLDER);
                        }
                        i = val_end;
                        matched = true;
                        break;
                    }
                }
            }
        }
        if !matched {
            out.push(bytes[i]);
            i += 1;
        }
    }

    String::from_utf8(out).expect("ASCII-bounded header redaction preserves valid UTF-8")
}

fn redact_bearer_tokens(input: &str) -> String {
    const BEARER: &[u8] = b"bearer";
    const PLACEHOLDER: &[u8] = b"<REDACTED:bearer_token>";

    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        if is_word_boundary_before(bytes, i) && starts_with_ignore_ascii_case(&bytes[i..], BEARER) {
            let after_word = i + BEARER.len();
            if after_word < bytes.len() && matches!(bytes[after_word], b' ' | b'\t') {
                let mut tok_start = after_word;
                while tok_start < bytes.len() && matches!(bytes[tok_start], b' ' | b'\t') {
                    tok_start += 1;
                }
                let mut tok_end = tok_start;
                while tok_end < bytes.len()
                    && !matches!(
                        bytes[tok_end],
                        b' ' | b'\t'
                            | b'\r'
                            | b'\n'
                            | b'\0'
                            | b','
                            | b';'
                            | b'"'
                            | b'\''
                            | b')'
                            | b']'
                            | b'}'
                    )
                {
                    tok_end += 1;
                }
                if tok_end > tok_start
                    && !starts_with_ignore_ascii_case(&bytes[tok_start..tok_end], b"<redacted")
                {
                    out.extend_from_slice(&bytes[i..tok_start]);
                    out.extend_from_slice(PLACEHOLDER);
                    i = tok_end;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }

    String::from_utf8(out).expect("ASCII-bounded bearer redaction preserves valid UTF-8")
}

fn redact_token_prefixes(input: &str) -> String {
    const SIMPLE_PREFIXES: &[(&[u8], usize, &[u8])] = &[
        (b"github_pat_", 8, b"<REDACTED:github_token>"),
        (b"mdcg1.", 6, b"<REDACTED:mdcg_token>"),
        (b"xoxb-", 6, b"<REDACTED:slack_token>"),
        (b"xoxa-", 6, b"<REDACTED:slack_token>"),
        (b"xoxp-", 6, b"<REDACTED:slack_token>"),
        (b"xoxr-", 6, b"<REDACTED:slack_token>"),
        (b"xoxs-", 6, b"<REDACTED:slack_token>"),
        (b"ghp_", 8, b"<REDACTED:github_token>"),
        (b"gho_", 8, b"<REDACTED:github_token>"),
        (b"ghu_", 8, b"<REDACTED:github_token>"),
        (b"ghs_", 8, b"<REDACTED:github_token>"),
        (b"ghr_", 8, b"<REDACTED:github_token>"),
        (b"AIza", 16, b"<REDACTED:google_api_key>"),
        (b"sk-", 6, b"<REDACTED:openai_key>"),
        (b"4/0", 16, b"<REDACTED:google_oauth_code>"),
        (b"tk_", 6, b"<REDACTED:token_tk>"),
    ];

    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        if is_word_boundary_before(bytes, i) {
            // AWS access key IDs: AKIA/ASIA followed by 16 uppercase ASCII alphanumerics.
            if (bytes[i..].starts_with(b"AKIA") || bytes[i..].starts_with(b"ASIA"))
                && i + 20 <= bytes.len()
                && bytes[i + 4..i + 20]
                    .iter()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                && is_word_boundary_after(bytes, i + 20)
            {
                out.extend_from_slice(b"<REDACTED:aws_access_key>");
                i += 20;
                continue;
            }

            // JWTs starting with eyJ, at least 2 dots, and total length >= 24.
            if bytes[i..].starts_with(b"eyJ") {
                let mut end = i;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric()
                        || matches!(bytes[end], b'_' | b'-' | b'.' | b'='))
                {
                    end += 1;
                }
                while end > i && bytes[end - 1] == b'.' {
                    end -= 1;
                }
                let tok = &bytes[i..end];
                let dot_count = tok.iter().filter(|&&b| b == b'.').count();
                if tok.len() >= 24 && dot_count >= 2 {
                    out.extend_from_slice(b"<REDACTED:jwt>");
                    i = end;
                    continue;
                }
            }

            let mut matched = false;
            for (prefix, min_tail, placeholder) in SIMPLE_PREFIXES {
                if bytes[i..].starts_with(prefix) {
                    let end = scan_token_end(bytes, i + prefix.len());
                    if end - (i + prefix.len()) >= *min_tail {
                        out.extend_from_slice(placeholder);
                        i = end;
                        matched = true;
                        break;
                    }
                }
            }
            if matched {
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }

    String::from_utf8(out).expect("ASCII-bounded token prefix redaction preserves valid UTF-8")
}

fn is_safe_placeholder(val: &[u8]) -> bool {
    if val.is_empty() {
        return true;
    }
    val.eq_ignore_ascii_case(b"none")
        || val.eq_ignore_ascii_case(b"null")
        || val.eq_ignore_ascii_case(b"true")
        || val.eq_ignore_ascii_case(b"false")
        || starts_with_ignore_ascii_case(val, b"<redacted")
}

fn redact_secret_assignments(input: &str) -> String {
    const KEYS: &[&[u8]] = &[
        b"access_token",
        b"refresh_token",
        b"client_secret",
        b"private_key",
        b"auth_token",
        b"password",
        b"api_key",
        b"api-key",
        b"apikey",
        b"secret",
    ];
    const PLACEHOLDER: &[u8] = b"<REDACTED:secret_assignment>";

    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        let mut matched = false;
        if is_word_boundary_before(bytes, i) {
            for key in KEYS {
                if starts_with_ignore_ascii_case(&bytes[i..], key) {
                    let after_key = i + key.len();
                    // Explicitly skip `api_key_env` and longer identifier names.
                    if after_key < bytes.len()
                        && (bytes[after_key].is_ascii_alphanumeric()
                            || matches!(bytes[after_key], b'_' | b'-'))
                    {
                        continue;
                    }
                    let mut p = after_key;
                    // Handle optional closing quote for JSON keys such as `"api_key": "..."`.
                    if p < bytes.len() && matches!(bytes[p], b'"' | b'\'') {
                        p += 1;
                    }
                    while p < bytes.len() && matches!(bytes[p], b' ' | b'\t') {
                        p += 1;
                    }
                    if p >= bytes.len() || !matches!(bytes[p], b'=' | b':') {
                        continue;
                    }
                    // Skip Rust/C++ scope resolution `::`.
                    if bytes[p] == b':' && p + 1 < bytes.len() && bytes[p + 1] == b':' {
                        continue;
                    }
                    p += 1;
                    while p < bytes.len() && matches!(bytes[p], b' ' | b'\t') {
                        p += 1;
                    }
                    if p >= bytes.len() {
                        continue;
                    }
                    let (val_start, val_end) = if matches!(bytes[p], b'"' | b'\'') {
                        let quote = bytes[p];
                        let vs = p + 1;
                        let mut ve = vs;
                        while ve < bytes.len() {
                            if bytes[ve] == b'\\' && ve + 1 < bytes.len() {
                                ve += 2;
                                continue;
                            }
                            if bytes[ve] == quote || matches!(bytes[ve], b'\r' | b'\n' | b'\0') {
                                break;
                            }
                            ve += 1;
                        }
                        (vs, ve)
                    } else {
                        let vs = p;
                        let mut ve = vs;
                        while ve < bytes.len()
                            && !matches!(
                                bytes[ve],
                                b' ' | b'\t'
                                    | b'\r'
                                    | b'\n'
                                    | b'\0'
                                    | b','
                                    | b';'
                                    | b')'
                                    | b']'
                                    | b'}'
                                    | b'"'
                                    | b'\''
                            )
                        {
                            ve += 1;
                        }
                        (vs, ve)
                    };
                    let val = bytes[val_start..val_end].trim_ascii();
                    if is_safe_placeholder(val) {
                        out.extend_from_slice(&bytes[i..val_end]);
                    } else {
                        out.extend_from_slice(&bytes[i..val_start]);
                        out.extend_from_slice(PLACEHOLDER);
                    }
                    i = val_end;
                    matched = true;
                    break;
                }
            }
        }
        if !matched {
            out.push(bytes[i]);
            i += 1;
        }
    }

    String::from_utf8(out).expect("ASCII-bounded secret assignment redaction preserves valid UTF-8")
}

fn collapse_control_and_spaces(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_space = false;
    for ch in input.chars() {
        let normalized = if matches!(ch, '\r' | '\n' | '\t' | '\0') || ch.is_ascii_control() {
            ' '
        } else {
            ch
        };
        if normalized == ' ' {
            if !prev_space && !out.is_empty() {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(normalized);
            prev_space = false;
        }
    }
    if out.ends_with(' ') {
        out.pop();
    }
    out
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    if max_bytes < 3 {
        let mut end = max_bytes;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        return s[..end].to_string();
    }
    let mut end = max_bytes - 3;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + 3);
    out.push_str(&s[..end]);
    out.push_str("...");
    out
}
