//! Tool schema definitions, path confinement, and `read_file`/`edit_file`/`run_verify`
//! handlers for the constrained HTTP tool writer.

use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

use super::verify::{
    build_focused_verify_context, execute_verify_command_with_target_dir, first_error_signature,
    floor_char_boundary,
};
use super::{HttpWriterConfig, WriterState, record_redaction};
use crate::worktree::{is_owned_match, normalize_owned_path};
use axon_pool_transport::PoolError;
use axon_pool_transport::http::ToolCall;

pub(super) const MAX_READ_LINES: usize = 400;
const MAX_READ_BYTES: usize = 48 * 1024;
const MAX_FULL_WRITE_EXISTING_LINES: usize = 300;

/// OpenAI function-calling schema for `read_file`.
pub(crate) fn read_file_tool_schema() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a bounded 1-indexed line window from a UTF-8 file inside the worktree.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Repository-relative file path."
                    },
                    "start_line": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "1-indexed inclusive start line (defaults to 1)."
                    },
                    "end_line": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "1-indexed inclusive end line (clamped to 400 lines per call)."
                    }
                },
                "required": ["path"],
                "additionalProperties": false
            }
        }
    })
}

/// Build the OpenAI Function-Calling tool schemas exposed to the constrained HTTP writer.
pub fn build_writer_tools(has_verify: bool) -> Vec<Value> {
    let mut tools = vec![
        read_file_tool_schema(),
        json!({
            "type": "function",
            "function": {
                "name": "edit_file",
                "description": "Edit a file listed in ownedFiles using exact single-occurrence replace or full write.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {
                            "type": "string",
                            "description": "Repository-relative file path inside ownedFiles."
                        },
                        "mode": {
                            "type": "string",
                            "enum": ["replace", "multi_replace", "write"],
                            "description": "Edit mode: 'replace' for one exact replacement, 'multi_replace' for atomic batched replacements, 'write' for new or <=300-line files."
                        },
                        "old_text": {
                            "type": "string",
                            "description": "Exact existing snippet to replace (required when mode='replace')."
                        },
                        "new_text": {
                            "type": "string",
                            "description": "Replacement text (required when mode='replace')."
                        },
                        "edits": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": 20,
                            "description": "Atomic sequential exact replacements (required when mode='multi_replace').",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "old_text": { "type": "string" },
                                    "new_text": { "type": "string" }
                                },
                                "required": ["old_text", "new_text"],
                                "additionalProperties": false
                            }
                        },
                        "content": {
                            "type": "string",
                            "description": "Complete file contents (required when mode='write')."
                        }
                    },
                    "required": ["path", "mode"],
                    "additionalProperties": false
                }
            }
        }),
        super::search::search_text_tool_schema(),
        super::search::list_files_tool_schema(),
        super::symbols::file_outline_tool_schema(),
        super::symbols::find_symbol_tool_schema(),
    ];

    if has_verify {
        tools.push(json!({
            "type": "function",
            "function": {
                "name": "run_verify",
                "description": "Run the caller-supplied verification command inside the isolated worktree (no arguments accepted).",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }
            }
        }));
    }

    tools
}

pub(super) fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

pub(super) fn resolve_safe_worktree_path(
    canon_wt: &Path,
    raw_path: &str,
    must_exist: bool,
) -> Result<(String, PathBuf), String> {
    let norm = normalize_owned_path(raw_path).map_err(|e| e.to_string())?;
    let mut components = Vec::new();
    for comp in Path::new(&norm).components() {
        match comp {
            Component::Normal(seg) => components.push(seg),
            _ => return Err(format!("invalid path component in `{norm}`")),
        }
    }
    if components.is_empty() {
        return Err("path must not be empty".to_string());
    }

    let mut cur = canon_wt.to_path_buf();
    let mut deepest_existing = canon_wt.to_path_buf();
    let mut missing_seen = false;

    for (idx, seg) in components.iter().enumerate() {
        cur.push(seg);
        let is_last = idx + 1 == components.len();
        if missing_seen {
            continue;
        }
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) {
                    return Err(format!(
                        "path `{norm}` traverses a symlink or reparse point"
                    ));
                }
                let ft = meta.file_type();
                if !ft.is_file() && !ft.is_dir() {
                    return Err(format!("path `{norm}` targets a special file"));
                }
                if !is_last && !ft.is_dir() {
                    return Err(format!("path `{norm}` traverses a non-directory"));
                }
                deepest_existing = cur.clone();
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                missing_seen = true;
            }
            Err(err) => {
                return Err(format!("cannot inspect path `{norm}`: {err}"));
            }
        }
    }

    if must_exist {
        if missing_seen || !cur.is_file() {
            return Err(format!("file `{norm}` does not exist"));
        }
        let canon_cur = cur
            .canonicalize()
            .map_err(|e| format!("cannot canonicalize `{norm}`: {e}"))?;
        if !canon_cur.starts_with(canon_wt) {
            return Err(format!("path `{norm}` escapes worktree"));
        }
        Ok((norm, canon_cur))
    } else {
        let canon_anc = deepest_existing
            .canonicalize()
            .map_err(|e| format!("cannot canonicalize ancestor of `{norm}`: {e}"))?;
        if !canon_anc.starts_with(canon_wt) {
            return Err(format!("path `{norm}` escapes worktree"));
        }
        if !missing_seen && cur.is_dir() {
            return Err(format!("path `{norm}` is a directory"));
        }
        Ok((norm, cur))
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_tool_call(
    call: &ToolCall,
    canon_wt: &Path,
    normalized_owned: &[String],
    verify_cmd_opt: Option<&str>,
    cfg: &HttpWriterConfig,
    deadline: Instant,
    cancel: &AtomicBool,
    state: &mut WriterState,
) -> Result<Value, PoolError> {
    let args: Value = match serde_json::from_str(&call.function.arguments) {
        Ok(v) => v,
        Err(err) => {
            return Ok(json!({
                "ok": false,
                "error": format!("invalid tool arguments JSON: {err}")
            }));
        }
    };

    match call.function.name.as_str() {
        "read_file" => {
            let res = handle_read_file(
                canon_wt,
                &args,
                super::effective_readonly_tool_secret_policy(cfg.outbound_secret_policy),
                &mut state.redaction_hits,
                &mut state.redaction_categories,
            );
            Ok(apply_read_delta_cache(
                res,
                &args,
                cfg.read_delta_enabled,
                &mut state.read_cache,
            ))
        }
        "edit_file" => {
            let res = handle_edit_file(canon_wt, normalized_owned, &args);
            if res.get("ok").and_then(Value::as_bool) == Some(true) {
                state.edits_applied += 1;
                state.mutated_worktree = true;
                state.dirty_since_last_verify = true;
                if let Some(edited) = res.get("path").and_then(Value::as_str) {
                    state.read_cache.retain(|(p, _, _), _| p != edited);
                } else {
                    state.read_cache.clear();
                }
            }
            Ok(res)
        }
        "search_text" => Ok(super::search::handle_search_text(
            canon_wt,
            &args,
            super::effective_readonly_tool_secret_policy(cfg.outbound_secret_policy),
            &mut state.redaction_hits,
            &mut state.redaction_categories,
        )),
        "list_files" => Ok(super::search::handle_list_files(canon_wt, &args)),
        "file_outline" => Ok(super::symbols::handle_file_outline(
            canon_wt,
            &args,
            super::effective_readonly_tool_secret_policy(cfg.outbound_secret_policy),
            &mut state.redaction_hits,
            &mut state.redaction_categories,
        )),
        "find_symbol" => Ok(super::symbols::handle_find_symbol(
            canon_wt,
            &args,
            super::effective_readonly_tool_secret_policy(cfg.outbound_secret_policy),
            &mut state.redaction_hits,
            &mut state.redaction_categories,
        )),
        "run_verify" => {
            handle_run_verify_tool(canon_wt, verify_cmd_opt, cfg, deadline, cancel, state)
        }
        other => Ok(json!({
            "ok": false,
            "error": format!("unknown tool `{other}`")
        })),
    }
}

fn handle_run_verify_tool(
    canon_wt: &Path,
    verify_cmd_opt: Option<&str>,
    cfg: &HttpWriterConfig,
    deadline: Instant,
    cancel: &AtomicBool,
    state: &mut WriterState,
) -> Result<Value, PoolError> {
    let Some(vcmd) = verify_cmd_opt else {
        return Ok(json!({
            "ok": false,
            "error": "run_verify is not enabled for this request"
        }));
    };
    let now = Instant::now();
    if now >= deadline {
        return Ok(json!({
            "ok": false,
            "error": "total timeout exceeded before run_verify"
        }));
    }
    let rem_ms = deadline.saturating_duration_since(now).as_millis() as u64;
    let timeout = cfg.verify_timeout_ms.min(rem_ms.max(100));
    let out = execute_verify_command_with_target_dir(
        canon_wt,
        vcmd,
        timeout,
        cfg.cargo_target_dir.as_deref(),
        cancel,
    )?;
    state.verify_runs += 1;
    state.verify_ms = state.verify_ms.saturating_add(out.elapsed_ms);
    state.verify_passed = out.ok;
    state.dirty_since_last_verify = false;
    if out.ok {
        state.last_verify_signature = None;
        state.last_verify_output = None;
    } else {
        state.last_verify_signature = Some(first_error_signature(
            &out.redacted_output,
            out.exit_code,
            out.timed_out,
        ));
        state.last_verify_output = Some(out.redacted_output.clone());
    }
    let mut resp = json!({
        "ok": out.ok,
        "exitCode": out.exit_code,
        "timedOut": out.timed_out,
        "elapsedMs": out.elapsed_ms,
        "output": out.redacted_output
    });
    if !out.ok {
        let focused = build_focused_verify_context(
            canon_wt,
            &out.redacted_output,
            super::effective_readonly_tool_secret_policy(cfg.outbound_secret_policy),
        );
        if !focused.is_empty()
            && let Some(obj) = resp.as_object_mut()
        {
            obj.insert("focusedContext".into(), json!(focused));
        }
    }
    Ok(resp)
}

pub(crate) fn apply_read_delta_cache(
    res: Value,
    args: &Value,
    read_delta_enabled: bool,
    cache: &mut std::collections::BTreeMap<(String, usize, Option<usize>), String>,
) -> Value {
    if !read_delta_enabled || res.get("ok").and_then(Value::as_bool) != Some(true) {
        return res;
    }
    let Some(path) = res.get("path").and_then(Value::as_str) else {
        return res;
    };
    let Some(content) = res.get("content").and_then(Value::as_str) else {
        return res;
    };
    let start_line = res.get("startLine").and_then(Value::as_u64).unwrap_or(1) as usize;
    let req_end = args
        .get("end_line")
        .and_then(Value::as_u64)
        .map(|v| v as usize);
    let end_line = res.get("endLine").and_then(Value::as_u64).unwrap_or(0) as usize;
    let digest = super::sha256_hex(content.as_bytes());
    let key = (path.to_string(), start_line, req_end);
    if cache.get(&key).is_some_and(|prev| prev == &digest) {
        return json!({
            "ok": true,
            "path": path,
            "startLine": start_line,
            "endLine": end_line,
            "totalLines": res.get("totalLines").and_then(Value::as_u64).unwrap_or(0),
            "truncated": false,
            "delta": true,
            "sha256": digest,
            "content": format!("[read_delta: unchanged {path}:{start_line}-{end_line} sha256={}]", &digest[..digest.len().min(12)])
        });
    }
    cache.insert(key, digest);
    res
}

pub(crate) fn handle_read_file(
    canon_wt: &Path,
    args: &Value,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Value {
    let Some(raw_path) = args.get("path").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `path`"});
    };
    let (start_line, end_line_opt) = match parse_read_line_range(args) {
        Ok(range) => range,
        Err(err_json) => return err_json,
    };

    let (norm, target) = match resolve_safe_worktree_path(canon_wt, raw_path, true) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };

    let text = match read_utf8_file(
        &norm,
        &target,
        "failed to read",
        "appears to be a binary file",
    ) {
        Ok(s) => s,
        Err(err_json) => return err_json,
    };

    let lines: Vec<&str> = text.lines().collect();
    let total_lines = lines.len();
    if total_lines == 0 || start_line > total_lines {
        return json!({
            "ok": true,
            "path": norm,
            "startLine": start_line,
            "endLine": 0,
            "totalLines": total_lines,
            "truncated": false,
            "content": ""
        });
    }

    let (mut output, actual_end, truncated) =
        format_bounded_line_window(&lines, start_line, end_line_opt);

    let scan = scan_outbound_text(&output, policy);
    if scan.hits > 0 {
        if scan.is_blocked() {
            return json!({
                "ok": false,
                "error": "read_file blocked by L0 secret guard"
            });
        }
        record_redaction(
            redaction_hits,
            redaction_categories,
            scan.hits,
            &scan.categories,
        );
        if let Some(redacted) = scan.redacted_text {
            output = redacted;
        }
    }

    json!({
        "ok": true,
        "path": norm,
        "startLine": start_line,
        "endLine": actual_end,
        "totalLines": total_lines,
        "truncated": truncated,
        "content": output
    })
}

fn parse_read_line_range(args: &Value) -> Result<(usize, Option<usize>), Value> {
    let start_line: usize = match args.get("start_line") {
        None | Some(Value::Null) => 1,
        Some(v) => match v.as_u64() {
            Some(n) if n >= 1 => n.min(usize::MAX as u64) as usize,
            _ => return Err(json!({"ok": false, "error": "start_line must be an integer >= 1"})),
        },
    };

    let end_line_opt: Option<usize> = match args.get("end_line") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_u64() {
            Some(n) if n >= 1 => Some(n.min(usize::MAX as u64) as usize),
            _ => return Err(json!({"ok": false, "error": "end_line must be an integer >= 1"})),
        },
    };

    if let Some(end_line) = end_line_opt
        && end_line < start_line
    {
        return Err(json!({"ok": false, "error": "end_line must be >= start_line"}));
    }

    Ok((start_line, end_line_opt))
}

fn format_bounded_line_window(
    lines: &[&str],
    start_line: usize,
    end_line_opt: Option<usize>,
) -> (String, usize, bool) {
    let total_lines = lines.len();
    let max_window_end = start_line.saturating_add(MAX_READ_LINES).saturating_sub(1);
    let requested_end = end_line_opt.unwrap_or(max_window_end);
    let clamped_end = requested_end.min(max_window_end).min(total_lines);
    let mut truncated =
        requested_end > max_window_end || (end_line_opt.is_none() && total_lines > clamped_end);

    let mut output = String::new();
    let mut actual_end = start_line.saturating_sub(1);
    for line_no in start_line..=clamped_end {
        let formatted = format!("{line_no}: {}\n", lines[line_no - 1]);
        if !output.is_empty() && output.len() + formatted.len() > MAX_READ_BYTES {
            truncated = true;
            break;
        }
        if output.is_empty() && formatted.len() > MAX_READ_BYTES {
            let cut = floor_char_boundary(&formatted, MAX_READ_BYTES);
            output.push_str(&formatted[..cut]);
            actual_end = line_no;
            truncated = true;
            break;
        }
        output.push_str(&formatted);
        actual_end = line_no;
    }

    (output, actual_end, truncated)
}

fn read_utf8_file(
    norm: &str,
    target: &Path,
    read_err_prefix: &str,
    binary_err_suffix: &str,
) -> Result<String, Value> {
    let bytes = fs::read(target).map_err(
        |err| json!({"ok": false, "error": format!("{read_err_prefix} `{norm}`: {err}")}),
    )?;
    if bytes.contains(&0) {
        return Err(json!({"ok": false, "error": format!("`{norm}` {binary_err_suffix}")}));
    }
    String::from_utf8(bytes)
        .map_err(|_| json!({"ok": false, "error": format!("`{norm}` is not valid UTF-8")}))
}

pub(super) fn handle_edit_file(
    canon_wt: &Path,
    normalized_owned: &[String],
    args: &Value,
) -> Value {
    let Some(raw_path) = args.get("path").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `path`"});
    };
    let Some(mode) = args.get("mode").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `mode`"});
    };

    let norm = match normalize_owned_path(raw_path) {
        Ok(n) => n,
        Err(err) => return json!({"ok": false, "error": err.to_string()}),
    };
    if !is_owned_match(&norm, normalized_owned) {
        return json!({
            "ok": false,
            "error": format!("path `{norm}` is outside ownedFiles")
        });
    }

    let (_, target) = match resolve_safe_worktree_path(canon_wt, &norm, false) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };

    match mode {
        "replace" => edit_file_replace(&norm, &target, args),
        "multi_replace" => edit_file_multi_replace(&norm, &target, args),
        "write" => edit_file_write(&norm, &target, args),
        other => json!({
            "ok": false,
            "error": format!("invalid mode `{other}`; expected 'replace', 'multi_replace', or 'write'")
        }),
    }
}

fn apply_exact_replace_in_memory(
    norm: &str,
    existing: &str,
    old_text: &str,
    new_text: &str,
) -> Result<String, String> {
    if old_text.is_empty() {
        return Err("`old_text` must not be empty".into());
    }
    if old_text.contains('\0') || new_text.contains('\0') {
        return Err("NUL bytes are not allowed in edit_file".into());
    }
    if contains_lazy_placeholder(new_text) {
        return Err("rejected lazy placeholder in `new_text`; write complete code".into());
    }
    let mut eff_old = old_text.to_string();
    let mut eff_new = new_text.to_string();
    let mut count = existing.matches(&eff_old).count();
    if count == 0 && existing.contains("\r\n") && !old_text.contains("\r\n") {
        let crlf_old = normalize_lf_to_crlf(old_text);
        let crlf_count = existing.matches(&crlf_old).count();
        if crlf_count > 0 {
            eff_old = crlf_old;
            eff_new = normalize_lf_to_crlf(new_text);
            count = crlf_count;
        }
    }
    if count == 0 {
        return Err(format!(
            "`old_text` was not found in `{norm}`; call read_file to inspect exact lines"
        ));
    }
    if count > 1 {
        return Err(format!(
            "`old_text` matched {count} locations in `{norm}`; include more surrounding context lines to make it unique"
        ));
    }
    if eff_old == eff_new {
        return Err("no-op replace: `old_text` and `new_text` are identical".into());
    }
    Ok(existing.replacen(&eff_old, &eff_new, 1))
}

fn edit_file_multi_replace(norm: &str, target: &Path, args: &Value) -> Value {
    let Some(edits) = args.get("edits").and_then(Value::as_array) else {
        return json!({"ok": false, "error": "mode='multi_replace' requires array `edits`"});
    };
    if edits.is_empty() || edits.len() > 20 {
        return json!({"ok": false, "error": "`edits` must contain between 1 and 20 items"});
    }
    if !target.is_file() {
        return json!({
            "ok": false,
            "error": format!("file `{norm}` does not exist; use mode='write' to create it")
        });
    }
    let mut working = match read_utf8_file(norm, target, "failed to read", "is a binary file") {
        Ok(s) => s,
        Err(err_json) => return err_json,
    };
    for (idx, item) in edits.iter().enumerate() {
        let Some(old_text) = item.get("old_text").and_then(Value::as_str) else {
            return json!({"ok": false, "error": format!("edit #{idx}: missing string `old_text`")});
        };
        let Some(new_text) = item.get("new_text").and_then(Value::as_str) else {
            return json!({"ok": false, "error": format!("edit #{idx}: missing string `new_text`")});
        };
        match apply_exact_replace_in_memory(norm, &working, old_text, new_text) {
            Ok(updated) => working = updated,
            Err(msg) => return json!({"ok": false, "error": format!("edit #{idx}: {msg}")}),
        }
    }
    if let Err(msg) = atomic_write_file(target, working.as_bytes()) {
        return json!({"ok": false, "error": msg});
    }
    json!({
        "ok": true,
        "path": norm,
        "mode": "multi_replace",
        "editsApplied": edits.len(),
        "totalLines": working.lines().count()
    })
}

fn edit_file_replace(norm: &str, target: &Path, args: &Value) -> Value {
    let Some(old_text) = args.get("old_text").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "mode='replace' requires `old_text`"});
    };
    let Some(new_text) = args.get("new_text").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "mode='replace' requires `new_text`"});
    };
    if old_text.is_empty() {
        return json!({"ok": false, "error": "`old_text` must not be empty"});
    }
    if old_text.contains('\0') || new_text.contains('\0') {
        return json!({"ok": false, "error": "NUL bytes are not allowed in edit_file"});
    }
    if contains_lazy_placeholder(new_text) {
        return json!({
            "ok": false,
            "error": "rejected lazy placeholder in `new_text`; write complete code"
        });
    }
    if !target.is_file() {
        return json!({
            "ok": false,
            "error": format!("file `{norm}` does not exist; use mode='write' to create it")
        });
    }
    let existing = match read_utf8_file(norm, target, "failed to read", "is a binary file") {
        Ok(s) => s,
        Err(err_json) => return err_json,
    };

    let updated = match apply_exact_replace_in_memory(norm, &existing, old_text, new_text) {
        Ok(s) => s,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    if let Err(msg) = atomic_write_file(target, updated.as_bytes()) {
        return json!({"ok": false, "error": msg});
    }
    json!({
        "ok": true,
        "path": norm,
        "mode": "replace",
        "totalLines": updated.lines().count()
    })
}

fn edit_file_write(norm: &str, target: &Path, args: &Value) -> Value {
    let Some(content) = args.get("content").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "mode='write' requires `content`"});
    };
    if content.trim().is_empty() {
        return json!({"ok": false, "error": "`content` must not be blank"});
    }
    if content.contains('\0') {
        return json!({"ok": false, "error": "NUL bytes are not allowed in edit_file"});
    }
    if contains_lazy_placeholder(content) {
        return json!({
            "ok": false,
            "error": "rejected lazy placeholder in `content`; write complete code"
        });
    }
    if target.exists() {
        let existing =
            match read_utf8_file(norm, target, "failed to read existing", "is a binary file") {
                Ok(s) => s,
                Err(err_json) => return err_json,
            };
        let existing_lines = existing.lines().count();
        if existing_lines > MAX_FULL_WRITE_EXISTING_LINES {
            return json!({
                "ok": false,
                "error": format!(
                    "`{norm}` has {existing_lines} lines (> {MAX_FULL_WRITE_EXISTING_LINES}); use mode='replace' instead of full write"
                )
            });
        }
    } else if let Some(parent) = target.parent()
        && let Err(err) = fs::create_dir_all(parent)
    {
        return json!({
            "ok": false,
            "error": format!("failed to create parent directory for `{norm}`: {err}")
        });
    }

    if let Err(msg) = atomic_write_file(target, content.as_bytes()) {
        return json!({"ok": false, "error": msg});
    }
    json!({
        "ok": true,
        "path": norm,
        "mode": "write",
        "totalLines": content.lines().count()
    })
}

pub(super) fn contains_lazy_placeholder(text: &str) -> bool {
    const PHRASES: &[&str] = &[
        "unchanged",
        "omitted",
        "existing code",
        "rest of file",
        "same as before",
        "省略",
        "保持不变",
        "其余不变",
    ];
    for raw_line in text.lines() {
        let trimmed = raw_line.trim();
        if matches!(trimmed, "// ..." | "/* ... */" | "# ..." | "...") {
            return true;
        }
        let is_comment = trimmed.starts_with("//")
            || trimmed.starts_with("/*")
            || trimmed.starts_with('#')
            || trimmed.starts_with("--");
        if is_comment && trimmed.contains("...") {
            let lower = trimmed.to_lowercase();
            if PHRASES.iter().any(|p| lower.contains(p)) {
                return true;
            }
        }
    }
    false
}

fn normalize_lf_to_crlf(s: &str) -> String {
    s.replace("\r\n", "\n").replace('\n', "\r\n")
}

fn atomic_write_file(target: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| "target path has no parent directory".to_string())?;
    let mut tmp =
        NamedTempFile::new_in(parent).map_err(|e| format!("failed to create temp file: {e}"))?;
    tmp.write_all(bytes)
        .map_err(|e| format!("failed to write temp file: {e}"))?;
    tmp.flush()
        .map_err(|e| format!("failed to flush temp file: {e}"))?;
    tmp.persist(target)
        .map_err(|e| format!("failed to persist file: {}", e.error))?;
    Ok(())
}

#[cfg(test)]
mod delta_and_ref_tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn read_delta_cache_stubs_unchanged_reads_and_respects_disable_flag() {
        let mut cache = std::collections::BTreeMap::new();
        let args = json!({"path": "a.rs", "start_line": 1, "end_line": 5});
        let raw = json!({
            "ok": true,
            "path": "a.rs",
            "startLine": 1,
            "endLine": 2,
            "totalLines": 2,
            "truncated": false,
            "content": "fn a() {}\nfn b() {}\n"
        });

        let first = apply_read_delta_cache(raw.clone(), &args, true, &mut cache);
        assert_eq!(first.get("delta"), None);
        assert_eq!(first["content"], raw["content"]);

        let second = apply_read_delta_cache(raw.clone(), &args, true, &mut cache);
        assert_eq!(second["delta"], json!(true));
        assert!(
            second["content"]
                .as_str()
                .unwrap()
                .starts_with("[read_delta: unchanged a.rs:1-2 sha256=")
        );

        let disabled = apply_read_delta_cache(raw.clone(), &args, false, &mut cache);
        assert_eq!(disabled.get("delta"), None);
        assert_eq!(disabled["content"], raw["content"]);

        cache.retain(|(p, _, _), _| p != "a.rs");
        let after_invalidation = apply_read_delta_cache(raw.clone(), &args, true, &mut cache);
        assert_eq!(after_invalidation.get("delta"), None);
        assert_eq!(after_invalidation["content"], raw["content"]);
    }

    #[test]
    fn pack_reference_snapshots_enforces_dynamic_count_and_byte_limits() {
        let dir = TempDir::new().unwrap();
        let canon = dir.path().canonicalize().unwrap();
        fs::write(canon.join("r1.rs"), "pub fn r1() {}\n").unwrap();
        fs::write(canon.join("r2.rs"), "pub fn r2() {}\n").unwrap();
        fs::write(canon.join("r3.rs"), "pub fn r3() {}\n").unwrap();
        let refs = vec!["r1.rs".into(), "r2.rs".into(), "r3.rs".into()];
        let mut hits = 0u32;
        let mut cats = Vec::new();

        let capped_count = super::super::pack_reference_snapshots(
            &canon,
            &[],
            &refs,
            1,
            4096,
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert!(capped_count.contains("[REF] r1.rs"));
        assert!(!capped_count.contains("[REF] r2.rs"));

        let capped_bytes = super::super::pack_reference_snapshots(
            &canon,
            &[],
            &refs,
            8,
            20,
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert!(capped_bytes.contains("[REF] r1.rs"));
        assert!(!capped_bytes.contains("[REF] r2.rs"));
    }
}
