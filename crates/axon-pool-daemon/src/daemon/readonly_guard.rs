//! Non-blocking guard warnings for `axon_dispatch(role="readonly")` calls that reference
//! local repository paths without providing `referenceFiles` or `contextSymbols`.

use std::collections::BTreeSet;

use serde_json::{Value, json};

const MAX_DISPLAY_PATHS: usize = 4;

const REPO_ROOT_DIRS: &[&str] = &[
    "crates", "src", "tests", "scripts", "docs", "packages", "apps", "lib", "bin", "config",
    ".github", ".agents",
];

const KNOWN_EXTENSIONS: &[&str] = &[
    ".rs", ".toml", ".json", ".yaml", ".yml", ".md", ".txt", ".py", ".js", ".mjs", ".cjs", ".ts",
    ".tsx", ".jsx", ".sh", ".ps1", ".sql", ".html", ".css", ".go", ".java", ".c", ".h", ".cpp",
    ".hpp", ".lean", ".lock", ".cfg", ".ini",
];

const URL_PREFIXES: &[&str] = &[
    "http://", "https://", "ws://", "wss://", "ftp://", "mailto:",
];

const PROSE_SLASH_SKIP: &[&str] = &[
    "and/or",
    "read/write",
    "true/false",
    "yes/no",
    "input/output",
    "async/await",
    "pros/cons",
    "p50/p95",
    "p90/p95",
    "p95/p99",
    "http/1.0",
    "http/1.1",
    "http/2",
    "http/3",
    "i/o",
    "ci/cd",
    "a/b",
    "cpu/gpu",
    "os/arch",
    "cli/http",
    "http/cli",
];

const UNIX_ROOT_PREFIXES: &[&str] = &["/users/", "/home/", "/etc/", "/var/", "/tmp/"];

const INSPECTION_CUES: &[&str] = &[
    "read",
    "inspect",
    "open",
    "check",
    "look at",
    "analyze",
    "in this repo",
    "in the repo",
    "读",
    "查看",
    "检查",
    "打开",
    "分析",
    "仓内",
    "仓库",
    "文件",
];

fn trim_token(raw: &str) -> &str {
    let trim_chars = |c: char| {
        matches!(
            c,
            '`' | '"'
                | '\''
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '<'
                | '>'
                | ','
                | ';'
                | '!'
                | '?'
                | '，'
                | '。'
                | '；'
                | '：'
                | '（'
                | '）'
                | '“'
                | '”'
                | '‘'
                | '’'
                | '、'
        )
    };
    let s = raw.trim_matches(trim_chars);
    let s = s.strip_suffix('.').unwrap_or(s);
    // Trim trailing lone colon (keep Windows drive prefixes like `C:\...` intact).
    if s.len() > 2 && s.ends_with(':') {
        &s[..s.len() - 1]
    } else {
        s
    }
}

fn has_known_extension(lower: &str) -> bool {
    let stripped = lower.split([':', '#']).next().unwrap_or(lower);
    KNOWN_EXTENSIONS.iter().any(|ext| stripped.ends_with(ext))
}

fn is_numeric_or_date_slash(tok: &str) -> bool {
    let parts: Vec<&str> = tok.split('/').collect();
    parts.len() >= 2
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit() || b == b'-'))
}

fn is_windows_drive_path(tok: &str) -> bool {
    let b = tok.as_bytes();
    b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && (b[2] == b'\\' || b[2] == b'/')
}

fn is_repo_relative_path(tok: &str) -> bool {
    let normalized = tok.replace('\\', "/");
    let stripped = normalized
        .strip_prefix("./")
        .or_else(|| normalized.strip_prefix("../"))
        .unwrap_or(&normalized);
    if !stripped.contains('/') {
        return false;
    }
    let parts: Vec<&str> = stripped.split('/').filter(|s| !s.is_empty()).collect();
    if parts.len() < 2 {
        return false;
    }
    let first_lower = parts[0].to_ascii_lowercase();
    let last_lower = parts[parts.len() - 1].to_ascii_lowercase();
    has_known_extension(&last_lower) || REPO_ROOT_DIRS.contains(&first_lower.as_str())
}

fn is_bare_filename(tok: &str) -> bool {
    if tok.contains('/') || tok.contains('\\') || tok.contains("://") {
        return false;
    }
    let lower = tok.to_ascii_lowercase();
    let stem = lower.split([':', '#']).next().unwrap_or(&lower);
    if stem.starts_with('.') || !stem.contains('.') {
        return false;
    }
    let valid_chars = stem
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    valid_chars && has_known_extension(stem)
}

fn has_inspection_cue(prompt_lower: &str) -> bool {
    INSPECTION_CUES.iter().any(|cue| prompt_lower.contains(cue))
}

/// Detect likely local file/repository path references inside a readonly prompt.
pub(super) fn detect_readonly_local_path_references(prompt: &str) -> Vec<String> {
    let prompt_lower = prompt.to_ascii_lowercase();
    let inspection_cue = has_inspection_cue(&prompt_lower);
    let mut strong_hits: Vec<String> = Vec::new();
    let mut seen_strong = BTreeSet::new();
    let mut bare_hits: Vec<String> = Vec::new();
    let mut seen_bare = BTreeSet::new();

    for raw in prompt.split_whitespace() {
        let tok = trim_token(raw);
        if tok.is_empty() {
            continue;
        }
        let lower = tok.to_ascii_lowercase();
        if URL_PREFIXES.iter().any(|p| lower.starts_with(p)) {
            continue;
        }
        if PROSE_SLASH_SKIP.contains(&lower.as_str()) || is_numeric_or_date_slash(tok) {
            continue;
        }
        let is_strong = lower.starts_with("file://")
            || is_windows_drive_path(tok)
            || UNIX_ROOT_PREFIXES.iter().any(|p| lower.starts_with(p))
            || is_repo_relative_path(tok);
        if is_strong {
            if seen_strong.insert(lower) {
                strong_hits.push(tok.to_string());
            }
            continue;
        }
        if is_bare_filename(tok) && seen_bare.insert(lower) {
            bare_hits.push(tok.to_string());
        }
    }

    if bare_hits.len() >= 2 || inspection_cue {
        for item in bare_hits {
            if seen_strong.insert(item.to_ascii_lowercase()) {
                strong_hits.push(item);
            }
        }
    }
    strong_hits.truncate(MAX_DISPLAY_PATHS);
    strong_hits
}

/// Return actionable non-blocking warnings when a `readonly` dispatch references local paths
/// without providing `referenceFiles` or `contextSymbols`.
pub(super) fn build_readonly_no_disk_tools_warnings(
    prompt: &str,
    reference_files: &[String],
    context_symbols: &[String],
) -> Vec<String> {
    if !reference_files.is_empty() || !context_symbols.is_empty() {
        return Vec::new();
    }
    let refs = detect_readonly_local_path_references(prompt);
    if refs.is_empty() {
        return Vec::new();
    }
    vec![format!(
        "readonly slots (especially CLI readonly slots) have no disk/file-reading tools; detected local path reference(s) [{}] with empty referenceFiles and contextSymbols. Pass referenceFiles or contextSymbols (or inline relevant code snippets) so the worker does not return 'cannot read file'.",
        refs.join(", ")
    )]
}

/// Attach non-empty `warnings` to a JSON object response in place.
pub(super) fn attach_warnings(resp: &mut Value, warnings: &[String]) {
    if !warnings.is_empty()
        && let Some(obj) = resp.as_object_mut()
    {
        obj.insert("warnings".into(), json!(warnings));
    }
}
