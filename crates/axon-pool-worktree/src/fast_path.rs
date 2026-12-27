//! Deterministic `<30ms` single-file `DirectFastPathGate` and `PublicApiHashGuard`.
//!
//! Pure-Rust, zero-LLM 4-step screening that routes safe, low-fan-out single-file edits
//! directly to a worker while handing off risky or high-fan-out changes to the planner.

use axon_core::{path::normalize_owned_path, sha256_hex};
use axon_pool_transport::PoolError;
use axon_store::worktree_git::git_bytes;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Instant;

const MAX_FILE_BYTES: usize = 256 * 1024;
const MAX_SCAN_FILES: usize = 512;
const MAX_FAST_PATH_FAN_OUT: usize = 3;

const PROMPT_EXTS: &[&str] = &[
    ".rs", ".ts", ".tsx", ".js", ".jsx", ".mjs", ".py", ".go", ".toml", ".json", ".md",
];
const SOURCE_EXTS: &[&str] = &[
    "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "py", "go", "java", "kt", "c", "h", "cpp", "hpp",
];
const SKIP_DIRS: &[&str] = &[
    ".git",
    "target",
    "node_modules",
    ".local",
    "dist",
    "build",
    ".axon-worktrees",
];
const BLACKLIST_EXACT: &[&str] = &[
    "cargo.toml",
    "cargo.lock",
    "package.json",
    "lib.rs",
    "mod.rs",
    "main.rs",
    "build.rs",
];
const REJECT_ASCII_KEYWORDS: &[&str] = &[
    "create",
    "new file",
    "delete",
    "remove file",
    "rename",
    "move",
    "across modules",
    "cross-module",
];
const REJECT_CJK_KEYWORDS: &[&str] = &["新建", "创建", "删除", "重命名", "移动", "跨模块"];

/// Snapshot of a target file's exported symbols and normalized signature hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicApiGuard {
    pub file_path: String,
    pub exported_symbols: Vec<String>,
    #[serde(default)]
    pub exported_signatures: Vec<String>,
    pub signature_sha256: String,
}

/// Deterministic fast-path screening outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FastPathDecision {
    Direct {
        file_path: String,
        fan_out: usize,
        api_guard: Option<PublicApiGuard>,
        elapsed_ms: u64,
    },
    RouteToPlanner {
        reason: String,
        candidate_files: Vec<String>,
        fan_out: Option<usize>,
        elapsed_ms: u64,
    },
}

/// Bounded patch handoff produced when a direct attempt escalates to the planner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeedPatchHandoff {
    pub file_path: String,
    pub reason: String,
    pub seed_patch: String,
}

/// Run the 4-step deterministic single-file fast-path gate (pure Rust, zero LLM).
pub fn evaluate_direct_fast_path(
    repo_root: &Path,
    prompt: &str,
    focus_files: &[String],
) -> FastPathDecision {
    let start = Instant::now();
    let candidates = collect_candidates(repo_root, prompt, focus_files);
    if candidates.is_empty() {
        return route_to_planner("no_unique_target_file", candidates, None, start);
    }
    if candidates.len() > 1 {
        return route_to_planner("multiple_target_files", candidates, None, start);
    }
    if has_disallowed_prompt_intent(prompt) {
        return route_to_planner("disallowed_prompt_semantics", candidates, None, start);
    }
    let file_path = candidates[0].clone();
    if is_blacklisted(&file_path) {
        return route_to_planner("high_radiation_blacklist", vec![file_path], None, start);
    }
    let Ok(content) = read_bounded_utf8(&repo_root.join(&file_path), MAX_FILE_BYTES) else {
        return route_to_planner("target_read_failed", vec![file_path], None, start);
    };
    let (exported_symbols, exported_signatures, signature_sha256) =
        extract_public_api(&file_path, &content);
    let fan_out = if exported_symbols.is_empty() {
        0
    } else {
        scan_workspace_fan_out(repo_root, &file_path, &exported_symbols)
    };
    let elapsed_ms = start.elapsed().as_millis() as u64;
    if fan_out == 0 {
        FastPathDecision::Direct {
            file_path,
            fan_out: 0,
            api_guard: None,
            elapsed_ms,
        }
    } else if fan_out <= MAX_FAST_PATH_FAN_OUT {
        let guard = PublicApiGuard {
            file_path: file_path.clone(),
            exported_symbols,
            exported_signatures,
            signature_sha256,
        };
        FastPathDecision::Direct {
            file_path,
            fan_out,
            api_guard: Some(guard),
            elapsed_ms,
        }
    } else {
        route_to_planner("high_fan_out", vec![file_path], Some(fan_out), start)
    }
}

/// Require all original signatures to remain, falling back to hash equality for legacy guards.
pub fn verify_public_api_guard(
    worktree_path: &Path,
    guard: &PublicApiGuard,
) -> Result<bool, PoolError> {
    let norm = normalize_owned_path(&guard.file_path).map_err(PoolError::InvalidRequest)?;
    if !is_safe_regular_file(worktree_path, &norm) {
        return Err(PoolError::InvalidRequest(format!(
            "unsafe guard target: {norm}"
        )));
    }
    let content = read_bounded_utf8(&worktree_path.join(&norm), MAX_FILE_BYTES)?;
    let (_, current_sigs, current_sha) = extract_public_api(&norm, &content);
    if !guard.exported_signatures.is_empty() {
        return Ok(guard
            .exported_signatures
            .iter()
            .all(|sig| current_sigs.contains(sig)));
    }
    Ok(current_sha == guard.signature_sha256)
}

/// Extract a UTF-8-safe bounded `git diff` (or fallback file content) for planner handoff.
pub fn extract_seed_patch(
    worktree_path: &Path,
    file_path: &str,
    reason: &str,
    max_bytes: usize,
) -> Result<SeedPatchHandoff, PoolError> {
    let norm = normalize_owned_path(file_path).map_err(PoolError::InvalidRequest)?;
    let raw = match git_bytes(worktree_path, &["diff", "--", &norm]) {
        Ok(bytes) if !bytes.is_empty() => String::from_utf8_lossy(&bytes).into_owned(),
        _ => {
            if !is_safe_regular_file(worktree_path, &norm) {
                return Err(PoolError::InvalidRequest(format!(
                    "unsafe seed target: {norm}"
                )));
            }
            read_bounded_utf8(&worktree_path.join(&norm), max_bytes.min(MAX_FILE_BYTES))?
        }
    };
    Ok(SeedPatchHandoff {
        file_path: norm,
        reason: reason.to_string(),
        seed_patch: truncate_utf8(&raw, max_bytes),
    })
}

fn route_to_planner(
    reason: &str,
    candidate_files: Vec<String>,
    fan_out: Option<usize>,
    start: Instant,
) -> FastPathDecision {
    FastPathDecision::RouteToPlanner {
        reason: reason.to_string(),
        candidate_files,
        fan_out,
        elapsed_ms: start.elapsed().as_millis() as u64,
    }
}

fn collect_candidates(repo_root: &Path, prompt: &str, focus_files: &[String]) -> Vec<String> {
    let mut unique = BTreeSet::new();
    for raw in focus_files {
        if let Ok(norm) = normalize_owned_path(raw.trim())
            && is_safe_regular_file(repo_root, &norm)
        {
            unique.insert(norm);
        }
    }
    for token in prompt.split_whitespace() {
        let cleaned = token
            .trim_start_matches(['`', '"', '\'', '(', '[', '{', '<'])
            .trim_end_matches([
                '`', '"', '\'', ')', ']', '}', '>', ',', ';', ':', '.', '!', '?',
            ]);
        if cleaned.is_empty() {
            continue;
        }
        let lower = cleaned.to_ascii_lowercase();
        let looks_like_path = cleaned.contains('/')
            || cleaned.contains('\\')
            || PROMPT_EXTS.iter().any(|ext| lower.ends_with(ext));
        if looks_like_path
            && let Ok(norm) = normalize_owned_path(cleaned)
            && is_safe_regular_file(repo_root, &norm)
        {
            unique.insert(norm);
        }
    }
    unique.into_iter().collect()
}

fn contains_ascii_phrase_word_bounded(text: &str, phrase: &str) -> bool {
    let bytes = text.as_bytes();
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut offset = 0;
    while let Some(pos) = text[offset..].find(phrase) {
        let (start, end) = (offset + pos, offset + pos + phrase.len());
        if (start == 0 || !is_id(bytes[start - 1])) && (end == bytes.len() || !is_id(bytes[end])) {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn has_disallowed_prompt_intent(prompt: &str) -> bool {
    let lower = prompt.to_ascii_lowercase();
    REJECT_ASCII_KEYWORDS
        .iter()
        .any(|kw| contains_ascii_phrase_word_bounded(&lower, kw))
        || REJECT_CJK_KEYWORDS.iter().any(|kw| lower.contains(kw))
}

fn is_blacklisted(file_path: &str) -> bool {
    if file_path
        .split('/')
        .any(|s| s.to_ascii_lowercase().starts_with("migrations"))
    {
        return true;
    }
    let base = file_path
        .rsplit('/')
        .next()
        .unwrap_or(file_path)
        .to_ascii_lowercase();
    BLACKLIST_EXACT.contains(&base.as_str())
        || (base.starts_with("tsconfig") && base.ends_with(".json"))
        || base.starts_with("index.")
        || base.starts_with("schema.")
        || base.contains("types")
}

#[cfg(windows)]
fn is_reparse_point(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    meta.file_attributes() & 0x0400 != 0
}

#[cfg(not(windows))]
fn is_reparse_point(_meta: &fs::Metadata) -> bool {
    false
}

fn is_safe_regular_file(repo_root: &Path, norm_rel: &str) -> bool {
    let mut cur = repo_root.to_path_buf();
    let segments: Vec<&str> = norm_rel.split('/').collect();
    for (idx, seg) in segments.iter().enumerate() {
        cur.push(seg);
        let Ok(meta) = fs::symlink_metadata(&cur) else {
            return false;
        };
        if meta.file_type().is_symlink() || is_reparse_point(&meta) {
            return false;
        }
        let is_last = idx + 1 == segments.len();
        if (is_last && !meta.file_type().is_file()) || (!is_last && !meta.file_type().is_dir()) {
            return false;
        }
    }
    true
}

fn read_bounded_utf8(path: &Path, max_bytes: usize) -> Result<String, PoolError> {
    let mut buf = Vec::new();
    File::open(path)?
        .take(max_bytes as u64)
        .read_to_end(&mut buf)?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn extract_public_api(file_path: &str, content: &str) -> (Vec<String>, Vec<String>, String) {
    let ext = Path::new(file_path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let mut symbols = BTreeSet::new();
    let mut sig_lines = Vec::new();
    for raw_line in content.lines() {
        let sym = match ext.as_str() {
            "rs" => extract_rust_symbol(raw_line.trim()),
            "ts" | "tsx" | "js" | "jsx" | "mjs" => extract_ts_symbol(raw_line.trim()),
            "py" => extract_py_symbol(raw_line),
            _ => None,
        };
        if let Some(name) = sym {
            if ext != "rs" || !raw_line.starts_with([' ', '\t']) {
                symbols.insert(name);
            }
            sig_lines.push(raw_line.split_whitespace().collect::<Vec<_>>().join(" "));
        }
    }
    sig_lines.sort();
    let signature_sha256 = sha256_hex(sig_lines.join("\n").as_bytes());
    (symbols.into_iter().collect(), sig_lines, signature_sha256)
}

fn extract_rust_symbol(line: &str) -> Option<String> {
    const PREFIXES: &[&str] = &[
        "pub async fn ",
        "pub(crate) async fn ",
        "pub fn ",
        "pub(crate) fn ",
        "pub struct ",
        "pub enum ",
        "pub trait ",
        "pub type ",
        "pub const ",
        "pub static ",
    ];
    PREFIXES
        .iter()
        .find_map(|p| line.strip_prefix(p).and_then(first_ident))
}

fn extract_ts_symbol(line: &str) -> Option<String> {
    const PREFIXES: &[&str] = &[
        "export async function ",
        "export function ",
        "export class ",
        "export interface ",
        "export type ",
        "export const ",
        "export enum ",
    ];
    if let Some(sym) = PREFIXES
        .iter()
        .find_map(|p| line.strip_prefix(p).and_then(first_ident))
    {
        return Some(sym);
    }
    let rest = line.strip_prefix("export default ")?;
    for sub in ["async function ", "function ", "class "] {
        if let Some(after) = rest.strip_prefix(sub) {
            return first_ident(after);
        }
    }
    first_ident(rest)
}

fn extract_py_symbol(raw_line: &str) -> Option<String> {
    if raw_line.starts_with([' ', '\t']) {
        return None;
    }
    let rest = raw_line
        .strip_prefix("async def ")
        .or_else(|| raw_line.strip_prefix("def "))
        .or_else(|| raw_line.strip_prefix("class "))?;
    first_ident(rest).filter(|id| !id.starts_with('_'))
}

fn first_ident(rest: &str) -> Option<String> {
    let trimmed = rest.trim_start();
    let end = trimmed
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(trimmed.len());
    (end > 0).then(|| trimmed[..end].to_string())
}

fn scan_workspace_fan_out(repo_root: &Path, target_rel: &str, symbols: &[String]) -> usize {
    let mut stack: Vec<(PathBuf, String)> = vec![(repo_root.to_path_buf(), String::new())];
    let (mut scanned, mut fan_out) = (0usize, 0usize);
    while let Some((dir, rel_prefix)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() || is_reparse_point(&meta) {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            let rel = if rel_prefix.is_empty() {
                name.clone()
            } else {
                format!("{rel_prefix}/{name}")
            };
            if meta.file_type().is_dir() {
                if !SKIP_DIRS.contains(&name.as_str()) {
                    stack.push((path, rel));
                }
            } else if meta.file_type().is_file() && rel != target_rel && is_source_file(&path) {
                if scanned >= MAX_SCAN_FILES {
                    return fan_out;
                }
                scanned += 1;
                if let Ok(text) = read_bounded_utf8(&path, MAX_FILE_BYTES)
                    && contains_any_symbol_word(&text, symbols)
                {
                    fan_out += 1;
                    if fan_out > MAX_FAST_PATH_FAN_OUT {
                        return fan_out;
                    }
                }
            }
        }
    }
    fan_out
}

fn is_source_file(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .is_some_and(|e| SOURCE_EXTS.contains(&e.as_str()))
}

fn contains_any_symbol_word(text: &str, symbols: &[String]) -> bool {
    let bytes = text.as_bytes();
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    for sym in symbols {
        let mut offset = 0;
        while let Some(pos) = text[offset..].find(sym.as_str()) {
            let (start, end) = (offset + pos, offset + pos + sym.len());
            if (start == 0 || !is_id(bytes[start - 1]))
                && (end == bytes.len() || !is_id(bytes[end]))
            {
                return true;
            }
            offset = end;
        }
    }
    false
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(root: &Path, rel: &str, body: &str) {
        let p = root.join(rel);
        fs::create_dir_all(p.parent().expect("parent")).expect("mkdir");
        fs::write(p, body).expect("write");
    }

    #[test]
    fn fan_out_zero_routes_direct_without_guard() {
        let tmp = tempfile::tempdir().expect("tmp");
        write(
            tmp.path(),
            "src/leaf.rs",
            "pub fn lonely_calc(x: i32) -> i32 { x + 1 }\n",
        );
        let decision = evaluate_direct_fast_path(tmp.path(), "fix bug in `src/leaf.rs`", &[]);
        assert!(matches!(
            decision,
            FastPathDecision::Direct {
                fan_out: 0,
                api_guard: None,
                ..
            }
        ));
    }

    #[test]
    fn fan_out_one_to_three_attaches_guard_and_detects_sig_change() {
        let tmp = tempfile::tempdir().expect("tmp");
        write(
            tmp.path(),
            "src/util.rs",
            "pub fn compute_sum(a: i32) -> i32 {\n    a\n}\n",
        );
        write(
            tmp.path(),
            "src/a.rs",
            "fn f() { let _ = compute_sum(1); }\n",
        );
        write(
            tmp.path(),
            "src/b.rs",
            "fn g() { let _ = compute_sum(2); }\n",
        );
        let guard = match evaluate_direct_fast_path(tmp.path(), "tune src/util.rs", &[]) {
            FastPathDecision::Direct {
                fan_out: 2,
                api_guard: Some(g),
                ..
            } => g,
            other => panic!("expected Direct with guard, got {other:?}"),
        };
        assert_eq!(guard.exported_symbols, vec!["compute_sum"]);
        assert!(verify_public_api_guard(tmp.path(), &guard).expect("verify unchanged"));
        write(
            tmp.path(),
            "src/util.rs",
            "pub fn compute_sum(a: i32, b: i32) -> i32 {\n    a + b\n}\n",
        );
        assert!(!verify_public_api_guard(tmp.path(), &guard).expect("verify changed"));
    }

    #[test]
    fn public_api_guard_allows_additions_but_rejects_changes_and_removals() {
        let tmp = tempfile::tempdir().expect("tmp");
        let root = tmp.path();
        let original = "export function add(a, b) {}\nexport function subtract(a, b) {}\n";
        write(root, "math.js", original);
        write(root, "app.js", "import { add } from './math.js';");
        let guard = match evaluate_direct_fast_path(root, "edit math.js", &[]) {
            FastPathDecision::Direct {
                api_guard: Some(g), ..
            } => g,
            other => panic!("expected Direct with guard, got {other:?}"),
        };
        let verify = |body: &str| {
            write(root, "math.js", body);
            verify_public_api_guard(root, &guard).expect("verify")
        };
        assert!(verify(&format!(
            "{original}export function multiply(a, b) {{}}"
        )));
        assert!(!verify(&original.replace("subtract(a, b)", "subtract(a)")));
        assert!(!verify("export function add(a, b) {}\n"));
    }

    #[test]
    fn fan_out_above_three_routes_to_planner() {
        let tmp = tempfile::tempdir().expect("tmp");
        write(tmp.path(), "src/core.rs", "pub fn shared_fn() {}\n");
        for i in 0..4 {
            write(
                tmp.path(),
                &format!("src/u{i}.rs"),
                "fn call() { shared_fn(); }\n",
            );
        }
        let decision = evaluate_direct_fast_path(tmp.path(), "edit src/core.rs", &[]);
        assert!(matches!(
            decision,
            FastPathDecision::RouteToPlanner { ref reason, fan_out: Some(n), .. }
                if reason == "high_fan_out" && n > 3
        ));
    }

    #[test]
    fn blacklist_rejects_high_radiation_files() {
        let tmp = tempfile::tempdir().expect("tmp");
        for rel in ["src/lib.rs", "Cargo.toml", "migrations/001.sql"] {
            write(tmp.path(), rel, "pub fn x() {}\n");
            let decision = evaluate_direct_fast_path(tmp.path(), "update", &[rel.to_string()]);
            assert!(matches!(
                decision,
                FastPathDecision::RouteToPlanner { ref reason, .. }
                    if reason == "high_radiation_blacklist"
            ));
        }
    }

    #[test]
    fn rejects_multi_file_rename_and_truncates_seed_patch() {
        let tmp = tempfile::tempdir().expect("tmp");
        write(tmp.path(), "src/a.rs", "pub fn a() {} // 中文测试\n");
        write(tmp.path(), "src/b.rs", "pub fn b() {}\n");
        let multi = evaluate_direct_fast_path(tmp.path(), "edit src/a.rs and src/b.rs", &[]);
        assert!(
            matches!(multi, FastPathDecision::RouteToPlanner { ref reason, .. } if reason == "multiple_target_files")
        );
        let rename = evaluate_direct_fast_path(tmp.path(), "rename src/a.rs symbol", &[]);
        assert!(
            matches!(rename, FastPathDecision::RouteToPlanner { ref reason, .. } if reason == "disallowed_prompt_semantics")
        );
        let handoff = extract_seed_patch(tmp.path(), "src/a.rs", "guard_broken", 20).expect("seed");
        assert!(handoff.seed_patch.len() <= 20 && handoff.file_path == "src/a.rs");
    }

    #[test]
    fn indented_rust_method_keeps_signature_guard_without_fan_out_false_positive() {
        let tmp = tempfile::tempdir().expect("tmp");
        let helper_src = concat!(
            "pub struct Helper;\n",
            "impl Helper {\n",
            "    pub fn detect(raw: &str) -> bool { !raw.is_empty() }\n",
            "}\n",
        );
        write(tmp.path(), "src/helper.rs", helper_src);
        for i in 0..4 {
            write(
                tmp.path(),
                &format!("src/u{i}.rs"),
                "fn call() { detect(\"x\"); }\n",
            );
        }
        let decision = evaluate_direct_fast_path(tmp.path(), "fix src/helper.rs", &[]);
        assert!(matches!(
            decision,
            FastPathDecision::Direct { ref file_path, .. } if file_path == "src/helper.rs"
        ));
        let (symbols, sig_lines, _) = extract_public_api("src/helper.rs", helper_src);
        assert_eq!(symbols, vec!["Helper"]);
        assert!(
            sig_lines.contains(&"pub fn detect(raw: &str) -> bool { !raw.is_empty() }".to_string())
        );
    }

    #[test]
    fn word_bounded_ascii_keywords_allow_remove_substring_and_reject_disallowed_intents() {
        let tmp = tempfile::tempdir().expect("tmp");
        write(tmp.path(), "src/a.rs", "pub fn a() {}\n");

        let allowed = evaluate_direct_fast_path(
            tmp.path(),
            "Fix src/a.rs; do not weaken or remove any existing tests",
            &[],
        );
        assert!(matches!(
            allowed,
            FastPathDecision::Direct { ref file_path, .. } if file_path == "src/a.rs"
        ));

        for prompt in [
            "move src/a.rs to src/b.rs",
            "remove file src/a.rs",
            "rename src/a.rs symbol",
            "移动 src/a.rs",
        ] {
            let decision = evaluate_direct_fast_path(tmp.path(), prompt, &[]);
            assert!(
                matches!(
                    decision,
                    FastPathDecision::RouteToPlanner { ref reason, .. }
                        if reason == "disallowed_prompt_semantics"
                ),
                "expected disallowed_prompt_semantics for `{prompt}`, got {decision:?}"
            );
        }
    }
}
