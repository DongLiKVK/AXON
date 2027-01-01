//! Pure validation helpers for AECP V1.0.1-R3 SMS business identity and chunk digests.

use std::collections::BTreeMap;

use super::error::ComputeError;
use super::request::ComputeRequest;
use super::types::CallerSystem;
use crate::sha256_hex;

/// Canonical algorithm identifier for deterministic multi-chunk batch digests.
pub const BATCH_DIGEST_ALGO_V1: &str = "sha256-chunk-map-v1";

/// Maximum permitted UTF-8 byte length for identity metadata fields.
pub const MAX_IDENTITY_FIELD_LEN: usize = 128;

/// Returns `true` iff `s` is an exact lowercase 64-character hexadecimal SHA-256 digest.
#[must_use]
pub fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn has_control_char(s: &str) -> bool {
    s.chars().any(char::is_control)
}

fn check_identity_text(field: &str, value: Option<&str>) -> Result<String, ComputeError> {
    let Some(raw) = value else {
        return Err(ComputeError::InvalidRequest {
            field: field.to_string(),
            reason: "required for caller=sms".to_string(),
        });
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ComputeError::InvalidRequest {
            field: field.to_string(),
            reason: "must not be empty or whitespace".to_string(),
        });
    }
    if raw.len() > MAX_IDENTITY_FIELD_LEN {
        return Err(ComputeError::InvalidRequest {
            field: field.to_string(),
            reason: format!("must not exceed {MAX_IDENTITY_FIELD_LEN} bytes"),
        });
    }
    if has_control_char(raw) {
        return Err(ComputeError::InvalidRequest {
            field: field.to_string(),
            reason: "must not contain control characters".to_string(),
        });
    }
    Ok(trimmed.to_string())
}

fn split_prefix_number(s: &str) -> Option<(&str, u64)> {
    let trimmed = s.trim();
    let idx = trimmed
        .rfind(|c: char| !c.is_ascii_digit())
        .map_or(0, |pos| pos + 1);
    let (prefix, digits) = trimmed.split_at(idx);
    if digits.is_empty() {
        return None;
    }
    let num = digits.parse::<u64>().ok()?;
    Some((prefix, num))
}

fn validate_range_pair(lo_s: &str, hi_s: &str) -> Result<(), String> {
    if lo_s.is_empty() || hi_s.is_empty() {
        return Err("open-ended chunk range is not allowed".to_string());
    }
    if let (Ok(lo), Ok(hi)) = (lo_s.parse::<u64>(), hi_s.parse::<u64>()) {
        if lo > hi {
            return Err(format!("reversed numeric chunk range: {lo} > {hi}"));
        }
        return Ok(());
    }
    if let (Some((p_lo, n_lo)), Some((p_hi, n_hi))) =
        (split_prefix_number(lo_s), split_prefix_number(hi_s))
        && p_lo == p_hi
    {
        if n_lo > n_hi {
            return Err(format!("reversed prefixed chunk range: {lo_s} > {hi_s}"));
        }
        return Ok(());
    }
    Err(format!("invalid chunk range bounds: {lo_s}..{hi_s}"))
}

fn validate_single_range_token(token: &str) -> Result<(), String> {
    if token.is_empty() {
        return Err("empty token in chunk_range".to_string());
    }
    if let Some((lo, hi)) = token.split_once("..") {
        if hi.contains("..") {
            return Err(format!("malformed range token: {token}"));
        }
        return validate_range_pair(lo.trim(), hi.trim());
    }
    if let Some((lo, hi)) = token.split_once('-') {
        let lo_t = lo.trim();
        let hi_t = hi.trim();
        if !lo_t.is_empty()
            && !hi_t.is_empty()
            && lo_t.chars().all(|c| c.is_ascii_digit())
            && hi_t.chars().all(|c| c.is_ascii_digit())
        {
            return validate_range_pair(lo_t, hi_t);
        }
    }
    Ok(())
}

/// Validates a `chunk_range` expression syntax (exact ID, comma list, numeric/prefixed range).
pub fn validate_chunk_range_expr(range: &str) -> Result<(), String> {
    if range.len() > MAX_IDENTITY_FIELD_LEN {
        return Err(format!(
            "chunk_range must not exceed {MAX_IDENTITY_FIELD_LEN} bytes"
        ));
    }
    if has_control_char(range) {
        return Err("chunk_range must not contain control characters".to_string());
    }
    let trimmed = range.trim();
    if trimmed.is_empty() {
        return Err("chunk_range must not be empty".to_string());
    }
    for raw_token in trimmed.split(',') {
        validate_single_range_token(raw_token.trim())?;
    }
    Ok(())
}

fn token_matches_chunk(chunk_id: &str, token: &str) -> bool {
    if chunk_id == token {
        return true;
    }
    let bounds = if let Some((lo, hi)) = token.split_once("..") {
        Some((lo.trim(), hi.trim()))
    } else if let Some((lo, hi)) = token.split_once('-') {
        let lo_t = lo.trim();
        let hi_t = hi.trim();
        if !lo_t.is_empty()
            && !hi_t.is_empty()
            && lo_t.chars().all(|c| c.is_ascii_digit())
            && hi_t.chars().all(|c| c.is_ascii_digit())
        {
            Some((lo_t, hi_t))
        } else {
            None
        }
    } else {
        None
    };
    let Some((lo_s, hi_s)) = bounds else {
        return false;
    };
    if let (Ok(val), Ok(lo), Ok(hi)) = (
        chunk_id.parse::<u64>(),
        lo_s.parse::<u64>(),
        hi_s.parse::<u64>(),
    ) {
        return lo <= val && val <= hi;
    }
    if let (Some((p_c, n_c)), Some((p_lo, n_lo)), Some((p_hi, n_hi))) = (
        split_prefix_number(chunk_id),
        split_prefix_number(lo_s),
        split_prefix_number(hi_s),
    ) {
        return p_c == p_lo && p_c == p_hi && n_lo <= n_c && n_c <= n_hi;
    }
    false
}

/// Checks whether `chunk_id` falls inside a declared `chunk_range` expression.
///
/// Supports exact match, comma-separated lists, inclusive numeric ranges (`0..9`, `0-9`),
/// and prefixed numeric ranges (`chunk-00..chunk-09`).
#[must_use]
pub fn chunk_in_range(chunk_id: &str, range: &str) -> bool {
    let cid = chunk_id.trim();
    let rng = range.trim();
    if cid.is_empty() || rng.is_empty() {
        return false;
    }
    if cid == rng {
        return true;
    }
    rng.split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .any(|token| token_matches_chunk(cid, token))
}

/// Computes the deterministic `sha256-chunk-map-v1` batch digest over a sorted chunk map.
///
/// Entries are concatenated in ascending UTF-8 key order as `"{chunk_id}:{digest}\n"` and hashed
/// with lowercase SHA-256 hex.
#[must_use]
pub fn compute_batch_digest_v1(digests: &BTreeMap<String, String>) -> String {
    let mut buf = String::new();
    for (chunk_id, digest) in digests {
        buf.push_str(chunk_id);
        buf.push(':');
        buf.push_str(digest);
        buf.push('\n');
    }
    sha256_hex(buf.as_bytes())
}

fn validate_chunk_digests(
    digests: &BTreeMap<String, String>,
    batch_digest_algo: Option<&str>,
    chunk_range: &str,
    input_digest: &str,
) -> Result<(), ComputeError> {
    if digests.is_empty() {
        return Err(ComputeError::InvalidRequest {
            field: "chunk_digests".to_string(),
            reason: "must not be empty when provided".to_string(),
        });
    }
    if let Some(algo) = batch_digest_algo
        && algo != BATCH_DIGEST_ALGO_V1
    {
        return Err(ComputeError::InvalidRequest {
            field: "batch_digest_algo".to_string(),
            reason: format!("unsupported algorithm: {algo} (expected {BATCH_DIGEST_ALGO_V1})"),
        });
    }
    for (chunk_id, digest) in digests {
        let cid = chunk_id.trim();
        if cid.is_empty() || chunk_id.len() > MAX_IDENTITY_FIELD_LEN || has_control_char(chunk_id) {
            return Err(ComputeError::InvalidRequest {
                field: "chunk_digests".to_string(),
                reason: format!("invalid chunk_id key: {chunk_id:?}"),
            });
        }
        if !chunk_in_range(cid, chunk_range) {
            return Err(ComputeError::InvalidRequest {
                field: "chunk_digests".to_string(),
                reason: format!("chunk_id {cid} is outside chunk_range {chunk_range}"),
            });
        }
        if !is_valid_sha256_hex(digest) {
            return Err(ComputeError::InvalidRequest {
                field: "chunk_digests".to_string(),
                reason: format!("digest for chunk {cid} must be lowercase 64-hex SHA-256"),
            });
        }
    }
    let expected = compute_batch_digest_v1(digests);
    if expected != input_digest {
        return Err(ComputeError::InvalidRequest {
            field: "input_digest".to_string(),
            reason: format!(
                "batch digest mismatch under {BATCH_DIGEST_ALGO_V1}: expected {expected}, got {input_digest}"
            ),
        });
    }
    Ok(())
}

/// Enforces mandatory R3 business identity checks when `req.caller == CallerSystem::Sms`.
pub fn validate_sms_identity_fields(req: &ComputeRequest) -> Result<(), ComputeError> {
    if req.caller != CallerSystem::Sms {
        return Ok(());
    }
    let _ = check_identity_text("work_id", req.work_id.as_deref())?;
    let _ = check_identity_text("attempt_id", req.attempt_id.as_deref())?;
    let _ = check_identity_text("input_version", req.input_version.as_deref())?;
    let _ = check_identity_text("model_version", req.model_version.as_deref())?;
    let chunk_range = check_identity_text("chunk_range", req.chunk_range.as_deref())?;
    validate_chunk_range_expr(&chunk_range).map_err(|reason| ComputeError::InvalidRequest {
        field: "chunk_range".to_string(),
        reason,
    })?;
    let input_digest = check_identity_text("input_digest", req.input_digest.as_deref())?;
    if !is_valid_sha256_hex(&input_digest) {
        return Err(ComputeError::InvalidRequest {
            field: "input_digest".to_string(),
            reason: "must be lowercase 64-hex SHA-256".to_string(),
        });
    }
    if req.target_store.is_some() {
        let _ = check_identity_text("target_store", req.target_store.as_deref())?;
    }
    if let Some(ref map) = req.chunk_digests {
        validate_chunk_digests(
            map,
            req.batch_digest_algo.as_deref(),
            &chunk_range,
            &input_digest,
        )?;
    }
    Ok(())
}
