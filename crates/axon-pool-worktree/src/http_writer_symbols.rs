//! Read-only, worktree-confined, L0-redacted `file_outline` and `find_symbol` tools
//! for the constrained HTTP writer (`Rust` / `TS` / `JS` / `Python` / `Go`).

use std::fs;
use std::path::Path;

use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};
use serde_json::{Value, json};

use super::record_redaction;
use super::search::{
    is_skipped_dir_name, parse_bounded_limit, parse_optional_string, rel_posix_path,
    resolve_search_scope, sorted_dir_entries,
};
use super::tools::{is_symlink_or_reparse, resolve_safe_worktree_path};
use super::verify::floor_char_boundary;

/// Default maximum symbols returned by `file_outline`.
pub const DEFAULT_OUTLINE_MAX_SYMBOLS: usize = 80;
/// Hard upper bound on `maxSymbols` for `file_outline`.
pub const MAX_OUTLINE_MAX_SYMBOLS: usize = 200;
/// Default maximum results (definitions + callers combined) returned by `find_symbol`.
pub const DEFAULT_FIND_SYMBOL_MAX_RESULTS: usize = 30;
/// Hard upper bound on `maxResults` for `find_symbol`.
pub const MAX_FIND_SYMBOL_MAX_RESULTS: usize = 100;

const MAX_SYMBOL_FILE_BYTES: u64 = 512 * 1024;
const MAX_SYMBOL_FILES_VISITED: usize = 5_000;
const MAX_SIG_BYTES: usize = 400;
const SOURCE_EXTS: &[&str] = &[
    "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "py", "go",
];

/// OpenAI function-calling schema for `file_outline`.
pub fn file_outline_tool_schema() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "file_outline",
            "description": "List top-level and member symbol definitions (kind, visibility, line, normalized signature) in one UTF-8 source file inside the worktree (Rust, TS/JS, Python, Go).",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Repository-relative source file path."
                    },
                    "maxSymbols": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_OUTLINE_MAX_SYMBOLS,
                        "description": "Maximum symbols to return (default 80, clamped to 200)."
                    }
                },
                "required": ["path"],
                "additionalProperties": false
            }
        }
    })
}

/// OpenAI function-calling schema for `find_symbol`.
pub fn find_symbol_tool_schema() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "find_symbol",
            "description": "Locate definitions (with kind, visibility, signature) and optional word-bounded caller/reference lines for an identifier inside the worktree (read-only; skips .git, target, node_modules, .venv, and symlinks).",
            "parameters": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                        "description": "Exact symbol identifier to find (non-empty, no whitespace)."
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional worktree-relative subdirectory or file path to restrict search."
                    },
                    "includeCallers": {
                        "type": "boolean",
                        "default": true,
                        "description": "Whether to include word-bounded reference/caller lines (default true)."
                    },
                    "maxResults": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_FIND_SYMBOL_MAX_RESULTS,
                        "description": "Maximum definitions + callers combined to return (default 30, clamped to 100)."
                    }
                },
                "required": ["name"],
                "additionalProperties": false
            }
        }
    })
}

#[derive(Debug, Clone)]
struct ExtractedSymbol {
    line: usize,
    kind: &'static str,
    name: String,
    visibility: &'static str,
    signature: String,
}

/// Execute the read-only `file_outline` tool confined to `canon_wt`.
pub fn handle_file_outline(
    canon_wt: &Path,
    args: &Value,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Value {
    let Some(raw_path) = args.get("path").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `path`"});
    };
    let max_symbols = match parse_bounded_limit(
        args,
        "maxSymbols",
        "max_symbols",
        DEFAULT_OUTLINE_MAX_SYMBOLS,
        MAX_OUTLINE_MAX_SYMBOLS,
    ) {
        Ok(n) => n,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let (norm, canon_file) = match resolve_safe_worktree_path(canon_wt, raw_path, true) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let Some(content) = read_source_utf8(&canon_file) else {
        return json!({"ok": false, "error": format!("file `{norm}` is unreadable, binary, or exceeds 512 KiB")});
    };
    let ext = file_ext(&canon_file);
    let mut symbols = Vec::new();
    let mut truncated = false;
    for sym in extract_file_symbols(&ext, &content) {
        if symbols.len() >= max_symbols {
            truncated = true;
            break;
        }
        let sig = redact_and_bound(&sym.signature, policy, redaction_hits, redaction_categories);
        symbols.push(json!({
            "line": sym.line,
            "kind": sym.kind,
            "name": sym.name,
            "visibility": sym.visibility,
            "signature": sig,
        }));
    }
    json!({
        "ok": true,
        "path": norm,
        "count": symbols.len(),
        "truncated": truncated,
        "symbols": symbols,
    })
}

/// Execute the read-only `find_symbol` tool confined to `canon_wt`.
pub fn handle_find_symbol(
    canon_wt: &Path,
    args: &Value,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Value {
    let Some(raw_name) = args.get("name").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `name`"});
    };
    let name = raw_name.trim();
    if name.is_empty() || name.contains('\0') || name.chars().any(char::is_whitespace) {
        return json!({"ok": false, "error": "`name` must be a non-empty identifier without whitespace"});
    }
    let raw_path = match parse_optional_string(args, "path") {
        Ok(p) => p,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let include_callers = args
        .get("includeCallers")
        .or_else(|| args.get("include_callers"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let max_results = match parse_bounded_limit(
        args,
        "maxResults",
        "max_results",
        DEFAULT_FIND_SYMBOL_MAX_RESULTS,
        MAX_FIND_SYMBOL_MAX_RESULTS,
    ) {
        Ok(n) => n,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };
    let (scope_norm, scope_target) = match resolve_search_scope(canon_wt, raw_path) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };

    let mut ctx = FindCtx {
        canon_wt,
        name,
        include_callers,
        max_results,
        policy,
        redaction_hits,
        redaction_categories,
        files_visited: 0,
        truncated: false,
        definitions: Vec::new(),
        callers: Vec::new(),
    };
    if scope_target.is_file() {
        scan_file_for_symbol(&scope_target, &mut ctx);
    } else if scope_target.is_dir() {
        walk_for_symbol(&scope_target, &mut ctx);
    } else {
        return json!({"ok": false, "error": format!("path `{scope_norm}` does not exist")});
    }

    json!({
        "ok": true,
        "name": name,
        "path": scope_norm,
        "definitionCount": ctx.definitions.len(),
        "callerCount": ctx.callers.len(),
        "truncated": ctx.truncated,
        "definitions": ctx.definitions,
        "callers": ctx.callers,
    })
}

struct FindCtx<'a> {
    canon_wt: &'a Path,
    name: &'a str,
    include_callers: bool,
    max_results: usize,
    policy: OutboundSecretPolicy,
    redaction_hits: &'a mut u32,
    redaction_categories: &'a mut Vec<String>,
    files_visited: usize,
    truncated: bool,
    definitions: Vec<Value>,
    callers: Vec<Value>,
}

impl FindCtx<'_> {
    fn total_results(&self) -> usize {
        self.definitions.len() + self.callers.len()
    }
}

fn walk_for_symbol(dir: &Path, ctx: &mut FindCtx<'_>) {
    if ctx.truncated {
        return;
    }
    for (name, path) in sorted_dir_entries(dir) {
        if ctx.truncated {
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
            if canon_dir.starts_with(ctx.canon_wt) {
                walk_for_symbol(&canon_dir, ctx);
            }
        } else if ft.is_file() {
            if ctx.files_visited >= MAX_SYMBOL_FILES_VISITED {
                ctx.truncated = true;
                return;
            }
            let ext = file_ext(&path);
            if !SOURCE_EXTS.contains(&ext.as_str()) || meta.len() > MAX_SYMBOL_FILE_BYTES {
                continue;
            }
            let Ok(canon_file) = path.canonicalize() else {
                continue;
            };
            if canon_file.starts_with(ctx.canon_wt) {
                scan_file_for_symbol(&canon_file, ctx);
            }
        }
    }
}

fn scan_file_for_symbol(canon_file: &Path, ctx: &mut FindCtx<'_>) {
    ctx.files_visited += 1;
    let Ok(meta) = fs::symlink_metadata(canon_file) else {
        return;
    };
    if is_symlink_or_reparse(&meta)
        || !meta.file_type().is_file()
        || meta.len() > MAX_SYMBOL_FILE_BYTES
    {
        return;
    }
    let Some(content) = read_source_utf8(canon_file) else {
        return;
    };
    let Some(rel_posix) = rel_posix_path(ctx.canon_wt, canon_file) else {
        return;
    };
    let ext = file_ext(canon_file);
    let mut def_lines = Vec::new();
    for sym in extract_file_symbols(&ext, &content) {
        if sym.name == ctx.name {
            def_lines.push(sym.line);
            if ctx.total_results() >= ctx.max_results {
                ctx.truncated = true;
                return;
            }
            let sig = redact_and_bound(
                &sym.signature,
                ctx.policy,
                ctx.redaction_hits,
                ctx.redaction_categories,
            );
            ctx.definitions.push(json!({
                "path": rel_posix,
                "line": sym.line,
                "kind": sym.kind,
                "visibility": sym.visibility,
                "signature": sig,
            }));
        }
    }
    if !ctx.include_callers {
        return;
    }
    for (idx, line) in content.lines().enumerate() {
        let line_no = idx + 1;
        if def_lines.contains(&line_no) || !contains_ident_word(line, ctx.name) {
            continue;
        }
        if ctx.total_results() >= ctx.max_results {
            ctx.truncated = true;
            return;
        }
        let text = redact_and_bound(
            line.trim(),
            ctx.policy,
            ctx.redaction_hits,
            ctx.redaction_categories,
        );
        ctx.callers.push(json!({
            "path": rel_posix,
            "line": line_no,
            "text": text,
        }));
    }
}

fn read_source_utf8(canon_file: &Path) -> Option<String> {
    let meta = fs::symlink_metadata(canon_file).ok()?;
    if is_symlink_or_reparse(&meta)
        || !meta.file_type().is_file()
        || meta.len() > MAX_SYMBOL_FILE_BYTES
    {
        return None;
    }
    let bytes = fs::read(canon_file).ok()?;
    if bytes.contains(&0) {
        return None;
    }
    String::from_utf8(bytes).ok()
}

fn file_ext(path: &Path) -> String {
    path.extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default()
}

fn redact_and_bound(
    raw: &str,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> String {
    let norm = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let scan = scan_outbound_text(&norm, policy);
    let safe = if scan.blocked {
        record_redaction(redaction_hits, redaction_categories, scan.hits, &scan.categories);
        "[REDACTED_SECRET]".to_string()
    } else if scan.hits > 0 {
        record_redaction(redaction_hits, redaction_categories, scan.hits, &scan.categories);
        scan.redacted_text.unwrap_or(norm)
    } else {
        norm
    };
    if safe.len() <= MAX_SIG_BYTES {
        safe
    } else {
        let cut = floor_char_boundary(&safe, MAX_SIG_BYTES);
        format!("{}...", &safe[..cut])
    }
}

fn extract_file_symbols(ext: &str, content: &str) -> Vec<ExtractedSymbol> {
    let mut out = Vec::new();
    for (idx, raw_line) in content.lines().enumerate() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty()
            || trimmed.starts_with("//")
            || trimmed.starts_with('#')
            || trimmed.starts_with("/*")
            || trimmed.starts_with('*')
        {
            continue;
        }
        let parsed = match ext {
            "rs" => parse_rust_symbol(trimmed),
            "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" => parse_ts_symbol(trimmed),
            "py" => parse_py_symbol(raw_line, trimmed),
            "go" => parse_go_symbol(trimmed),
            _ => None,
        };
        if let Some((kind, name, visibility)) = parsed {
            out.push(ExtractedSymbol {
                line: idx + 1,
                kind,
                name,
                visibility,
                signature: trimmed.to_string(),
            });
        }
    }
    out
}

fn parse_rust_symbol(line: &str) -> Option<(&'static str, String, &'static str)> {
    const TABLE: &[(&str, &str, &str)] = &[
        ("pub(crate) async fn ", "fn", "pub(crate)"),
        ("pub(super) async fn ", "fn", "pub(super)"),
        ("pub async fn ", "fn", "pub"),
        ("async fn ", "fn", "private"),
        ("pub(crate) fn ", "fn", "pub(crate)"),
        ("pub(super) fn ", "fn", "pub(super)"),
        ("pub fn ", "fn", "pub"),
        ("fn ", "fn", "private"),
        ("pub(crate) struct ", "struct", "pub(crate)"),
        ("pub struct ", "struct", "pub"),
        ("struct ", "struct", "private"),
        ("pub(crate) enum ", "enum", "pub(crate)"),
        ("pub enum ", "enum", "pub"),
        ("enum ", "enum", "private"),
        ("pub(crate) trait ", "trait", "pub(crate)"),
        ("pub trait ", "trait", "pub"),
        ("trait ", "trait", "private"),
        ("pub(crate) type ", "type", "pub(crate)"),
        ("pub type ", "type", "pub"),
        ("type ", "type", "private"),
        ("pub(crate) const ", "const", "pub(crate)"),
        ("pub const ", "const", "pub"),
        ("const ", "const", "private"),
        ("pub static ", "static", "pub"),
        ("static ", "static", "private"),
        ("pub mod ", "mod", "pub"),
        ("mod ", "mod", "private"),
    ];
    if let Some((kind, name, vis)) = TABLE.iter().find_map(|(prefix, kind, vis)| {
        line.strip_prefix(prefix)
            .and_then(first_ident)
            .map(|id| (*kind, id, *vis))
    }) {
        return Some((kind, name, vis));
    }
    let rest = line.strip_prefix("impl ")?;
    let target = rest.split(" for ").last().unwrap_or(rest);
    let clean = target.trim_start_matches('<').trim();
    first_ident(clean).map(|id| ("impl", id, "private"))
}

fn parse_ts_symbol(line: &str) -> Option<(&'static str, String, &'static str)> {
    const TABLE: &[(&str, &str, &str)] = &[
        ("export default async function ", "function", "export"),
        ("export default function ", "function", "export"),
        ("export default class ", "class", "export"),
        ("export async function ", "function", "export"),
        ("export function ", "function", "export"),
        ("export class ", "class", "export"),
        ("export interface ", "interface", "export"),
        ("export type ", "type", "export"),
        ("export enum ", "enum", "export"),
        ("export const ", "const", "export"),
        ("export let ", "const", "export"),
        ("async function ", "function", "private"),
        ("function ", "function", "private"),
        ("class ", "class", "private"),
        ("interface ", "interface", "private"),
        ("type ", "type", "private"),
        ("enum ", "enum", "private"),
    ];
    if let Some(hit) = TABLE.iter().find_map(|(prefix, kind, vis)| {
        line.strip_prefix(prefix)
            .and_then(first_ident)
            .map(|id| (*kind, id, *vis))
    }) {
        return Some(hit);
    }
    // Arrow/function expression assigned to const: `const foo = (...) =>`
    if let Some(rest) = line.strip_prefix("const ")
        && line.contains("=>")
    {
        return first_ident(rest).map(|id| ("function", id, "private"));
    }
    None
}

fn parse_py_symbol(raw_line: &str, trimmed: &str) -> Option<(&'static str, String, &'static str)> {
    let (kind, rest) = if let Some(r) = trimmed.strip_prefix("async def ") {
        ("def", r)
    } else if let Some(r) = trimmed.strip_prefix("def ") {
        ("def", r)
    } else if let Some(r) = trimmed.strip_prefix("class ") {
        ("class", r)
    } else {
        return None;
    };
    let name = first_ident(rest)?;
    let vis = if name.starts_with('_') || raw_line.starts_with([' ', '\t']) {
        "private"
    } else {
        "public"
    };
    Some((kind, name, vis))
}

fn parse_go_symbol(line: &str) -> Option<(&'static str, String, &'static str)> {
    if let Some(rest) = line.strip_prefix("func ") {
        let after_recv = if rest.starts_with('(') {
            rest.split_once(')')?.1.trim_start()
        } else {
            rest
        };
        let name = first_ident(after_recv)?;
        let vis = if name.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
            "export"
        } else {
            "private"
        };
        return Some(("func", name, vis));
    }
    if let Some(rest) = line.strip_prefix("type ") {
        let name = first_ident(rest)?;
        let vis = if name.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
            "export"
        } else {
            "private"
        };
        return Some(("type", name, vis));
    }
    None
}

fn first_ident(rest: &str) -> Option<String> {
    let trimmed = rest.trim_start();
    let end = trimmed
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(trimmed.len());
    (end > 0).then(|| trimmed[..end].to_string())
}

fn contains_ident_word(text: &str, ident: &str) -> bool {
    let bytes = text.as_bytes();
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut offset = 0;
    while let Some(pos) = text[offset..].find(ident) {
        let (start, end) = (offset + pos, offset + pos + ident.len());
        if (start == 0 || !is_id(bytes[start - 1])) && (end == bytes.len() || !is_id(bytes[end])) {
            return true;
        }
        offset = start + 1;
    }
    false
}
