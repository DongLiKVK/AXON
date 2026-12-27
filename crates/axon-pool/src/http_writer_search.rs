//! Read-only worktree-confined `search_text` and `list_files` tools for the HTTP writer.

use std::fs;
use std::path::{Component, Path, PathBuf};

use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};
use serde_json::{Value, json};

use super::record_redaction;
use super::tools::is_symlink_or_reparse;
use super::verify::floor_char_boundary;
use crate::worktree::normalize_owned_path;

/// Default maximum number of matching lines returned by `search_text`.
pub const DEFAULT_SEARCH_MAX_MATCHES: usize = 40;
/// Hard upper bound on `maxMatches` accepted by `search_text`.
pub const MAX_SEARCH_MAX_MATCHES: usize = 100;
/// Default maximum number of file entries returned by `list_files`.
pub const DEFAULT_LIST_MAX_ENTRIES: usize = 100;
/// Hard upper bound on `maxEntries` accepted by `list_files`.
pub const MAX_LIST_MAX_ENTRIES: usize = 300;

const MAX_SEARCH_FILE_BYTES: u64 = 512 * 1024;
const MAX_SEARCH_FILES_VISITED: usize = 5_000;
const MAX_MATCH_LINE_BYTES: usize = 400;
const SKIPPED_DIRS: &[&str] = &[".git", "target", "node_modules", ".venv"];

/// OpenAI function-calling schema for `search_text`.
pub fn search_text_tool_schema() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "search_text",
            "description": "Search for a literal substring inside UTF-8 files in the worktree (read-only; skips .git, target, node_modules, .venv, and binary files).",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Non-empty literal substring to search for (no regex)."
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional worktree-relative subdirectory or file path."
                    },
                    "maxMatches": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_SEARCH_MAX_MATCHES,
                        "description": "Maximum matching lines to return (default 40, clamped to 100)."
                    }
                },
                "required": ["query"],
                "additionalProperties": false
            }
        }
    })
}

/// OpenAI function-calling schema for `list_files`.
pub fn list_files_tool_schema() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "list_files",
            "description": "List regular files inside the worktree in sorted order (read-only; skips .git, target, node_modules, .venv, and symlinks).",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Optional worktree-relative subdirectory path."
                    },
                    "prefix": {
                        "type": "string",
                        "description": "Optional relative path prefix filter."
                    },
                    "maxEntries": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_LIST_MAX_ENTRIES,
                        "description": "Maximum file entries to return (default 100, clamped to 300)."
                    }
                },
                "additionalProperties": false
            }
        }
    })
}

/// Execute the read-only `search_text` tool confined to `canon_wt`.
pub fn handle_search_text(
    canon_wt: &Path,
    args: &Value,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Value {
    let Some(query) = args.get("query").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `query`"});
    };
    if query.is_empty() {
        return json!({"ok": false, "error": "`query` must not be empty"});
    }
    if query.contains('\0') {
        return json!({"ok": false, "error": "NUL bytes are not allowed in `query`"});
    }

    let raw_path = match parse_optional_string(args, "path") {
        Ok(p) => p,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let max_matches = match parse_bounded_limit(
        args,
        "maxMatches",
        "max_matches",
        DEFAULT_SEARCH_MAX_MATCHES,
        MAX_SEARCH_MAX_MATCHES,
    ) {
        Ok(n) => n,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let (scope_norm, scope_target) = match resolve_search_scope(canon_wt, raw_path) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };

    let mut ctx = SearchContext {
        canon_wt,
        query,
        max_matches,
        policy,
        redaction_hits,
        redaction_categories,
        files_visited: 0,
        truncated: false,
        matches: Vec::new(),
    };

    let scan_res = if scope_target.is_file() {
        scan_file_for_matches(&scope_target, &mut ctx)
    } else if scope_target.is_dir() {
        walk_and_search(&scope_target, &mut ctx)
    } else {
        Err(format!("path `{scope_norm}` does not exist"))
    };

    if let Err(msg) = scan_res {
        return json!({"ok": false, "error": msg});
    }

    json!({
        "ok": true,
        "query": query,
        "path": scope_norm,
        "matchCount": ctx.matches.len(),
        "truncated": ctx.truncated,
        "matches": ctx.matches
    })
}

/// Execute the read-only `list_files` tool confined to `canon_wt`.
pub fn handle_list_files(canon_wt: &Path, args: &Value) -> Value {
    let raw_path = match parse_optional_string(args, "path") {
        Ok(p) => p,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let raw_prefix = match parse_optional_string(args, "prefix") {
        Ok(p) => p,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let max_entries = match parse_bounded_limit(
        args,
        "maxEntries",
        "max_entries",
        DEFAULT_LIST_MAX_ENTRIES,
        MAX_LIST_MAX_ENTRIES,
    ) {
        Ok(n) => n,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let (scope_norm, scope_target) = match resolve_search_scope(canon_wt, raw_path) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    if !scope_target.is_dir() {
        return json!({
            "ok": false,
            "error": format!("directory `{scope_norm}` does not exist")
        });
    }

    let prefix = raw_prefix.map(normalize_prefix).unwrap_or_default();
    let mut entries = Vec::new();
    let mut truncated = false;
    walk_and_list(
        canon_wt,
        &scope_target,
        &prefix,
        max_entries,
        &mut entries,
        &mut truncated,
    );

    json!({
        "ok": true,
        "path": scope_norm,
        "count": entries.len(),
        "truncated": truncated,
        "entries": entries
    })
}

struct SearchContext<'a> {
    canon_wt: &'a Path,
    query: &'a str,
    max_matches: usize,
    policy: OutboundSecretPolicy,
    redaction_hits: &'a mut u32,
    redaction_categories: &'a mut Vec<String>,
    files_visited: usize,
    truncated: bool,
    matches: Vec<Value>,
}

fn parse_optional_string<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(format!("parameter `{key}` must be a string")),
    }
}

fn parse_bounded_limit(
    args: &Value,
    primary_key: &str,
    fallback_key: &str,
    default_val: usize,
    hard_max: usize,
) -> Result<usize, String> {
    let val = args.get(primary_key).or_else(|| args.get(fallback_key));
    match val {
        None | Some(Value::Null) => Ok(default_val),
        Some(v) => match v.as_u64() {
            Some(n) if n >= 1 => Ok(n.min(hard_max as u64) as usize),
            _ => Err(format!("parameter `{primary_key}` must be an integer >= 1")),
        },
    }
}

fn normalize_prefix(raw: &str) -> String {
    let mut norm = raw.trim().replace('\\', "/");
    while let Some(rest) = norm.strip_prefix("./") {
        norm = rest.to_string();
    }
    norm
}

fn is_skipped_dir_name(name: &str) -> bool {
    SKIPPED_DIRS
        .iter()
        .any(|skip| name.eq_ignore_ascii_case(skip))
}

fn resolve_search_scope(
    canon_wt: &Path,
    raw_path: Option<&str>,
) -> Result<(String, PathBuf), String> {
    let Some(raw) = raw_path else {
        return Ok((String::new(), canon_wt.to_path_buf()));
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == "./" || trimmed == ".\\" {
        return Ok((String::new(), canon_wt.to_path_buf()));
    }
    if trimmed.starts_with('/') || trimmed.starts_with('\\') {
        return Err(format!("path `{trimmed}` must be relative to the worktree"));
    }
    let without_trailing = trimmed.trim_end_matches(['/', '\\']);
    if without_trailing.is_empty() || without_trailing == "." {
        return Ok((String::new(), canon_wt.to_path_buf()));
    }

    let norm = normalize_owned_path(without_trailing).map_err(|e| e.to_string())?;
    let mut cur = canon_wt.to_path_buf();
    let components: Vec<_> = Path::new(&norm).components().collect();
    if components.is_empty() {
        return Err("path must not be empty".to_string());
    }
    for (idx, comp) in components.iter().enumerate() {
        let Component::Normal(seg) = comp else {
            return Err(format!("invalid path component in `{norm}`"));
        };
        cur.push(seg);
        let is_last = idx + 1 == components.len();
        let meta = fs::symlink_metadata(&cur)
            .map_err(|err| format!("cannot inspect path `{norm}`: {err}"))?;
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
    }

    let canon_target = cur
        .canonicalize()
        .map_err(|e| format!("cannot canonicalize `{norm}`: {e}"))?;
    if !canon_target.starts_with(canon_wt) {
        return Err(format!("path `{norm}` escapes worktree"));
    }
    Ok((norm, canon_target))
}

fn sorted_dir_entries(dir: &Path) -> Vec<(String, PathBuf)> {
    let Ok(read_dir) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut items: Vec<(String, PathBuf)> = read_dir
        .flatten()
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, entry.path())
        })
        .collect();
    items.sort_by(|a, b| a.0.cmp(&b.0));
    items
}

fn rel_posix_path(canon_wt: &Path, canon_file: &Path) -> Option<String> {
    let rel = canon_file.strip_prefix(canon_wt).ok()?;
    let mut parts = Vec::new();
    for comp in rel.components() {
        if let Component::Normal(seg) = comp {
            parts.push(seg.to_string_lossy().into_owned());
        } else {
            return None;
        }
    }
    Some(parts.join("/"))
}

fn walk_and_search(dir: &Path, ctx: &mut SearchContext<'_>) -> Result<(), String> {
    if ctx.truncated {
        return Ok(());
    }
    for (name, path) in sorted_dir_entries(dir) {
        if ctx.truncated {
            return Ok(());
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if is_symlink_or_reparse(&meta) {
            continue;
        }
        let ft = meta.file_type();
        if ft.is_dir() {
            if is_skipped_dir_name(&name) {
                continue;
            }
            let Ok(canon_dir) = path.canonicalize() else {
                continue;
            };
            if !canon_dir.starts_with(ctx.canon_wt) {
                continue;
            }
            walk_and_search(&canon_dir, ctx)?;
        } else if ft.is_file() {
            if ctx.files_visited >= MAX_SEARCH_FILES_VISITED {
                ctx.truncated = true;
                return Ok(());
            }
            if meta.len() > MAX_SEARCH_FILE_BYTES {
                continue;
            }
            let Ok(canon_file) = path.canonicalize() else {
                continue;
            };
            if !canon_file.starts_with(ctx.canon_wt) {
                continue;
            }
            scan_file_for_matches(&canon_file, ctx)?;
        }
    }
    Ok(())
}

fn scan_file_for_matches(canon_file: &Path, ctx: &mut SearchContext<'_>) -> Result<(), String> {
    ctx.files_visited += 1;
    let Ok(meta) = fs::symlink_metadata(canon_file) else {
        return Ok(());
    };
    if is_symlink_or_reparse(&meta) || !meta.file_type().is_file() {
        return Ok(());
    }
    if meta.len() > MAX_SEARCH_FILE_BYTES {
        return Ok(());
    }
    let Ok(bytes) = fs::read(canon_file) else {
        return Ok(());
    };
    if bytes.contains(&0) {
        return Ok(());
    }
    let Ok(content) = String::from_utf8(bytes) else {
        return Ok(());
    };
    let Some(rel_posix) = rel_posix_path(ctx.canon_wt, canon_file) else {
        return Ok(());
    };

    for (line_idx, line) in content.lines().enumerate() {
        if !line.contains(ctx.query) {
            continue;
        }
        let safe_line = sanitize_and_truncate_line(
            line,
            ctx.policy,
            ctx.redaction_hits,
            ctx.redaction_categories,
        )?;
        if ctx.matches.len() >= ctx.max_matches {
            ctx.truncated = true;
            return Ok(());
        }
        ctx.matches.push(json!({
            "path": rel_posix,
            "line": line_idx + 1,
            "text": safe_line
        }));
    }
    Ok(())
}

fn sanitize_and_truncate_line(
    line: &str,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Result<String, String> {
    let scan = scan_outbound_text(line, policy);
    let checked = if scan.hits > 0 {
        match policy {
            OutboundSecretPolicy::Block => {
                return Err("search_text blocked by L0 secret guard".to_string());
            }
            OutboundSecretPolicy::Redact => {
                record_redaction(
                    redaction_hits,
                    redaction_categories,
                    scan.hits,
                    &scan.categories,
                );
                scan.redacted_text.unwrap_or_else(|| line.to_string())
            }
        }
    } else {
        line.to_string()
    };

    if checked.len() > MAX_MATCH_LINE_BYTES {
        let cut = floor_char_boundary(&checked, MAX_MATCH_LINE_BYTES);
        Ok(checked[..cut].to_string())
    } else {
        Ok(checked)
    }
}

fn walk_and_list(
    canon_wt: &Path,
    dir: &Path,
    prefix: &str,
    max_entries: usize,
    entries: &mut Vec<String>,
    truncated: &mut bool,
) {
    if *truncated {
        return;
    }
    for (name, path) in sorted_dir_entries(dir) {
        if *truncated {
            return;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if is_symlink_or_reparse(&meta) {
            continue;
        }
        let ft = meta.file_type();
        if ft.is_dir() {
            if is_skipped_dir_name(&name) {
                continue;
            }
            let Ok(canon_dir) = path.canonicalize() else {
                continue;
            };
            if !canon_dir.starts_with(canon_wt) {
                continue;
            }
            walk_and_list(
                canon_wt,
                &canon_dir,
                prefix,
                max_entries,
                entries,
                truncated,
            );
        } else if ft.is_file() {
            let Ok(canon_file) = path.canonicalize() else {
                continue;
            };
            if !canon_file.starts_with(canon_wt) {
                continue;
            }
            let Some(rel_posix) = rel_posix_path(canon_wt, &canon_file) else {
                continue;
            };
            if !prefix.is_empty() && !rel_posix.starts_with(prefix) {
                continue;
            }
            if entries.len() >= max_entries {
                *truncated = true;
                return;
            }
            entries.push(rel_posix);
        }
    }
}
