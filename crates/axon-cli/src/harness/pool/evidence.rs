//! Output pagination, writer file scope checks, failure rejection, and verbatim evidence verification.

use super::Role;
use crate::harness::{phase, scan, transport};
use serde_json::{Value, json};
use std::{collections::HashSet, path::Path};

const OUTPUT_PAGE_LIMIT: usize = 16_000;
const MAX_OUTPUT_PAGES: usize = 64;
const MAX_OUTPUT_UTF16: u64 = 512 * 1024;
const MAX_OUTPUT_BYTES: usize = 2 * 1024 * 1024;

pub(super) fn classify_phase_error(error: String) -> phase::AttemptError {
    if error.contains("Axon job did not complete")
        || error.contains("no idle native slot available")
        || error.contains("No free slot in the requested lane")
    {
        phase::AttemptError::Retryable(error)
    } else {
        phase::AttemptError::Fatal(error)
    }
}

fn parse_optional_u64(
    obj: &Value,
    key: &str,
    label: &str,
) -> Result<Option<u64>, String> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("Invalid {label} in worker receipt.")),
    }
}

pub(super) fn is_citable_scan_line(line: &str) -> bool {
    if line == "[truncated]" {
        return false;
    }
    let Some((loc, body)) = line.split_once(": ") else {
        return false;
    };
    if body.trim().is_empty() {
        return false;
    }
    let Some((path, line_no)) = loc.rsplit_once(':') else {
        return false;
    };
    !path.trim().is_empty()
        && !line_no.is_empty()
        && line_no.bytes().all(|b| b.is_ascii_digit())
        && line_no.parse::<usize>().is_ok_and(|n| n > 0)
}

fn check_writer_files(
    root: &Path,
    wt: &Value,
    owned_files: &[String],
) -> Result<(), String> {
    let changed = wt.get("changedFiles");
    let untracked = wt.get("untrackedFiles");
    if changed.is_none() && untracked.is_none() {
        return Ok(());
    }
    let mut reported = Vec::new();
    for (label, field) in [("changedFiles", changed), ("untrackedFiles", untracked)] {
        let Some(val) = field else { continue };
        let Some(arr) = val.as_array() else {
            return Err(format!(
                "Malformed worktree.{label} list in writer receipt."
            ));
        };
        for item in arr {
            let Some(raw) = item.as_str().filter(|s| !s.trim().is_empty()) else {
                return Err(format!(
                    "Malformed entry in worktree.{label} in writer receipt."
                ));
            };
            reported.push(raw);
        }
    }
    if reported.is_empty() {
        return Err("Writer receipt reports empty changedFiles and untrackedFiles.".into());
    }
    for raw in reported {
        let normalized = scan::owned_path(root, raw)
            .map_err(|_| format!("Writer modified disallowed or out-of-scope file `{raw}`."))?;
        if !owned_files
            .iter()
            .any(|owned| owned.eq_ignore_ascii_case(&normalized))
        {
            return Err(format!(
                "Writer modified file `{normalized}` outside ownedFiles."
            ));
        }
    }
    Ok(())
}

pub(super) fn reject_failure_evidence(result: &Value, expected_role: Role) -> Result<(), String> {
    if result["ok"] != true {
        return Err("Worker returned a failed receipt".into());
    }
    if let Some(role) = result.get("role").filter(|v| !v.is_null())
        && role.as_str() != Some(expected_role.as_str())
    {
        return Err("Worker receipt role does not match dispatched role.".into());
    }
    reject_status_fields(result, "result")?;
    if let Some(settlement) = result.get("settlement").filter(|v| !v.is_null()) {
        reject_status_fields(settlement, "settlement")?;
    }
    if let Some(brief) = result.get("decisionBrief").filter(|v| !v.is_null()) {
        reject_status_fields(brief, "decisionBrief")?;
        if let Some(metrics) = brief.get("metrics").filter(|v| !v.is_null()) {
            reject_status_fields(metrics, "decisionBrief.metrics")?;
        }
    }
    Ok(())
}

fn reject_status_fields(obj: &Value, context: &str) -> Result<(), String> {
    if obj.get("ok") == Some(&Value::Bool(false)) {
        return Err(format!("Worker receipt {context} indicates ok=false."));
    }
    if obj.get("frozen") == Some(&Value::Bool(true)) {
        return Err(format!("Worker receipt {context} indicates frozen state."));
    }
    if obj.get("verificationPassed") == Some(&Value::Bool(false)) {
        return Err(format!(
            "Worker receipt {context} indicates verificationPassed=false."
        ));
    }
    for key in [
        "status",
        "state",
        "executionStatus",
        "verificationStatus",
        "deliveryStatus",
        "mergeStatus",
    ] {
        if obj
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(is_failure_status)
        {
            return Err(format!("Worker receipt {context} indicates failed {key}."));
        }
    }
    Ok(())
}

fn is_failure_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "failed"
            | "error"
            | "cancelled"
            | "canceled"
            | "timeout"
            | "timed_out"
            | "blocked"
            | "rolled_back"
            | "frozen"
    )
}

pub(super) fn validate_writer_worktree(
    root: &Path,
    r: &Value,
    owned_files: &[String],
) -> Result<String, String> {
    let wt = &r["worktree"];
    let path = wt["worktreePath"]
        .as_str()
        .filter(|s| !s.trim().is_empty());
    if wt["ok"] != true || wt["hasChanges"] != true || path.is_none() {
        return Err("Writer lacks isolated changes. Inspect the worktree before retrying.".into());
    }
    check_writer_files(root, wt, owned_files)?;
    path.map(str::to_owned).ok_or_else(|| {
        "Writer lacks isolated changes. Inspect the worktree before retrying.".into()
    })
}

pub(super) fn resolve_worker_output(port: u16, r: &Value) -> Result<String, String> {
    let inline_text = match r.get("fullText") {
        None | Some(Value::Null) => "",
        Some(v) => v.as_str().ok_or("Invalid fullText in worker receipt.")?,
    };
    let truncated = match r.get("fullTextTruncated") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or("Invalid fullTextTruncated flag in worker receipt.")?,
    };
    let output_total_chars = match r.get("output") {
        None | Some(Value::Null) => None,
        Some(output) if output.is_object() => {
            parse_optional_u64(output, "totalChars", "output.totalChars")?
        }
        Some(_) => return Err("Invalid output object in worker receipt.".into()),
    };
    let full_text_chars = parse_optional_u64(r, "fullTextChars", "fullTextChars")?;
    let inline_utf16 = inline_text.encode_utf16().count() as u64;
    let text = if truncated || inline_text.trim().is_empty() {
        let handle = r["output"]["handle"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                if truncated {
                    "Truncated worker output is missing an output handle.".to_string()
                } else {
                    "Empty worker output is not acceptance evidence.".to_string()
                }
            })?;
        let full = read_full_output(port, handle, output_total_chars)?;
        let full_utf16 = full.encode_utf16().count() as u64;
        if let Some(expected_ftc) = full_text_chars
            && expected_ftc != inline_utf16
            && expected_ftc != full_utf16
        {
            return Err("Mismatched fullTextChars in worker receipt.".into());
        }
        full
    } else {
        if inline_utf16 > MAX_OUTPUT_UTF16 || inline_text.len() > MAX_OUTPUT_BYTES {
            return Err("Worker output exceeded size limit.".into());
        }
        if let Some(expected_total) = output_total_chars
            && inline_utf16 != expected_total
        {
            return Err("Inline worker output length does not match output.totalChars.".into());
        }
        if let Some(expected_ftc) = full_text_chars
            && inline_utf16 != expected_ftc
        {
            return Err("Inline worker output length does not match fullTextChars.".into());
        }
        inline_text.to_owned()
    };
    if text.trim().is_empty() {
        return Err("Empty worker output is not acceptance evidence.".into());
    }
    Ok(text)
}

fn read_full_output(
    port: u16,
    handle: &str,
    expected_total_chars: Option<u64>,
) -> Result<String, String> {
    if let Some(total) = expected_total_chars
        && (total == 0 || total > MAX_OUTPUT_UTF16)
    {
        return Err("Invalid or oversized output.totalChars in worker receipt.".into());
    }
    let mut full = String::new();
    let mut offset: u64 = 0;
    let mut expected_total = expected_total_chars;
    for _ in 0..MAX_OUTPUT_PAGES {
        let page = transport::call(
            port,
            "axon_read_output",
            json!({"handle": handle, "offset": offset, "limit": OUTPUT_PAGE_LIMIT}),
        )?;
        let page_handle = page
            .get("handle")
            .and_then(Value::as_str)
            .ok_or("Missing handle in axon_read_output page.")?;
        if page_handle != handle {
            return Err("Mismatched handle in axon_read_output page.".into());
        }
        let page_offset = page
            .get("offset")
            .and_then(Value::as_u64)
            .ok_or("Missing offset in axon_read_output page.")?;
        if page_offset != offset {
            return Err("Mismatched offset in axon_read_output page.".into());
        }
        let total_chars = page
            .get("totalChars")
            .and_then(Value::as_u64)
            .ok_or("Missing totalChars in axon_read_output page.")?;
        if total_chars == 0 || total_chars > MAX_OUTPUT_UTF16 {
            return Err("Invalid or oversized totalChars in axon_read_output page.".into());
        }
        if let Some(prev_total) = expected_total {
            if total_chars != prev_total {
                return Err("Inconsistent totalChars across axon_read_output pages.".into());
            }
        } else {
            expected_total = Some(total_chars);
        }
        let has_more = page
            .get("hasMore")
            .and_then(Value::as_bool)
            .ok_or("Missing hasMore in axon_read_output page.")?;
        let next_offset_val = page
            .get("nextOffset")
            .ok_or("Missing nextOffset in axon_read_output page.")?;
        let chunk = page
            .get("chunk")
            .and_then(Value::as_str)
            .ok_or("Missing chunk in axon_read_output page.")?;
        let chunk_utf16 = chunk.encode_utf16().count() as u64;
        if chunk_utf16 == 0 {
            return Err("No progress in axon_read_output page.".into());
        }
        let expected_next = offset
            .checked_add(chunk_utf16)
            .ok_or("Output offset overflow.")?;
        if expected_next > total_chars {
            return Err("Chunk exceeds totalChars in axon_read_output page.".into());
        }
        if has_more {
            let next_offset = next_offset_val
                .as_u64()
                .ok_or("Non-final axon_read_output page requires numeric nextOffset.")?;
            if next_offset != expected_next || next_offset >= total_chars {
                return Err("Inconsistent nextOffset in axon_read_output page.".into());
            }
            if full.len().saturating_add(chunk.len()) > MAX_OUTPUT_BYTES {
                return Err("Worker output exceeded size limit.".into());
            }
            full.push_str(chunk);
            offset = next_offset;
        } else {
            if expected_next != total_chars {
                return Err("Final axon_read_output page does not reach totalChars.".into());
            }
            let valid_final_next =
                next_offset_val.is_null() || next_offset_val.as_u64() == Some(total_chars);
            if !valid_final_next {
                return Err("Invalid final nextOffset in axon_read_output page.".into());
            }
            if full.len().saturating_add(chunk.len()) > MAX_OUTPUT_BYTES {
                return Err("Worker output exceeded size limit.".into());
            }
            full.push_str(chunk);
            return Ok(full);
        }
    }
    Err("Worker output exceeded pagination limit.".into())
}

pub(in crate::harness) fn apply_evidence_status(
    report: &mut Value,
    output: &str,
    lines: Option<&HashSet<String>>,
) {
    if let Some(allowed) = lines
        && let Err(reason) = check_evidence(output, allowed)
    {
        report["status"] = json!("needs_evidence");
        report["reason"] = json!(reason);
        report["next"] = json!(
            "Do not accept as completed. Inspect the source excerpts locally or re-dispatch requiring verbatim `Evidence: <path>:<line>: <excerpt>` lines."
        );
    }
}

fn check_evidence(output: &str, allowed: &HashSet<String>) -> Result<(), String> {
    let mut allowed_paths: Vec<&str> = allowed
        .iter()
        .filter_map(|line| {
            let (loc, _) = line.split_once(": ")?;
            let (path, _) = loc.rsplit_once(':')?;
            Some(path)
        })
        .collect();
    allowed_paths.sort_unstable();
    allowed_paths.dedup();
    let allowed_summary = if allowed_paths.is_empty() {
        "none (no citable non-empty excerpt lines attached)".to_owned()
    } else {
        allowed_paths.join(", ")
    };

    let mut matched = 0usize;
    for line in output.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("Evidence:") {
            let Some(cited) = trimmed.strip_prefix("Evidence: ") else {
                return Err(format!(
                    "Worker output contains a malformed Evidence line. Require standalone `Evidence: <path>:<line>: <excerpt>` lines copied verbatim from this task's attached excerpts (allowed files: {allowed_summary})."
                ));
            };
            if !allowed.contains(cited) {
                let cited_path = cited
                    .split_once(": ")
                    .and_then(|(loc, _)| loc.rsplit_once(':'))
                    .map(|(path, _)| path);
                if let Some(path) = cited_path
                    && !allowed_paths.contains(&path)
                {
                    return Err(format!(
                        "Worker output cites Evidence from a file outside this task's attached excerpts (do not reuse upstream dependency citations or unapproved files). Allowed files for this task: {allowed_summary}."
                    ));
                }
                return Err(format!(
                    "Worker output cites unverified or forged Evidence whose line number, UTF-8 text, or leading indentation does not match this task's attached excerpts verbatim. Allowed files: {allowed_summary}."
                ));
            }
            matched += 1;
        }
    }
    if matched == 0 {
        return Err(format!(
            "Worker output is missing verbatim `Evidence: <path>:<line>: <excerpt>` lines from this task's attached excerpts (allowed files: {allowed_summary}). Inspect the files locally or re-dispatch."
        ));
    }
    Ok(())
}
