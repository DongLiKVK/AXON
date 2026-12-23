//! Deterministic sub-millisecond L0 candidate diff preflight run before L1 sandboxes.
//!
//! Checks scope boundaries, empty/no-op edits, byte limits, conflict markers, and lightweight
//! lexical delimiter/literal balance for Rust and JavaScript files without external tools.

use std::collections::{BTreeMap, BTreeSet};

use axon_core::path::normalize_owned_path;
use serde::{Deserialize, Serialize};

/// Deterministic L0 preflight limits and path-scope rules.
#[derive(Debug, Clone)]
pub struct PreflightRules {
    pub read_only_test_files_ci: BTreeSet<String>,
    pub allow_files_ci: Option<BTreeSet<String>>,
    pub max_files: usize,
    pub max_file_bytes: usize,
    pub max_total_bytes: usize,
}

impl Default for PreflightRules {
    fn default() -> Self {
        Self {
            read_only_test_files_ci: BTreeSet::new(),
            allow_files_ci: None,
            max_files: 32,
            max_file_bytes: 512 * 1024,
            max_total_bytes: 2 * 1024 * 1024,
        }
    }
}

/// Structured L0 violation reason (never embeds secret content).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreflightIssue {
    pub code: &'static str,
    pub path: Option<String>,
    pub message: String,
}

/// Outcome returned by [`preflight_candidate_edits`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreflightReport {
    pub ok: bool,
    pub issues: Vec<PreflightIssue>,
}

impl PreflightReport {
    pub fn summary(&self) -> String {
        self.issues
            .iter()
            .map(|i| match &i.path {
                Some(p) => format!("[{}:{}] {}", i.code, p, i.message),
                None => format!("[{}] {}", i.code, i.message),
            })
            .collect::<Vec<_>>()
            .join("; ")
    }
}

/// Validate a candidate edit set deterministically before writing or launching L1 tests.
pub fn preflight_candidate_edits(
    edits: &[(String, String)],
    baseline_contents: &BTreeMap<String, String>,
    rules: &PreflightRules,
) -> PreflightReport {
    let mut issues = Vec::new();
    if edits.is_empty() {
        issues.push(PreflightIssue {
            code: "empty_edits",
            path: None,
            message: "candidate response contained empty edits".into(),
        });
        return PreflightReport { ok: false, issues };
    }
    if edits.len() > rules.max_files {
        issues.push(PreflightIssue {
            code: "too_many_files",
            path: None,
            message: format!(
                "candidate touches {} files (max {})",
                edits.len(),
                rules.max_files
            ),
        });
    }

    let mut seen_ci = BTreeSet::new();
    let mut total_bytes = 0usize;
    let mut effective_changes = 0usize;

    for (raw_path, content) in edits {
        let norm = match normalize_owned_path(raw_path) {
            Ok(p) => p,
            Err(reason) => {
                issues.push(PreflightIssue {
                    code: "unsafe_path",
                    path: Some(raw_path.clone()),
                    message: reason,
                });
                continue;
            }
        };
        let ci = norm.to_ascii_lowercase();
        if !seen_ci.insert(ci.clone()) {
            issues.push(PreflightIssue {
                code: "duplicate_path",
                path: Some(norm),
                message: "duplicate edit path (case-insensitive)".into(),
            });
            continue;
        }
        if rules.read_only_test_files_ci.contains(&ci) {
            issues.push(PreflightIssue {
                code: "readonly_test_file",
                path: Some(norm),
                message: "attempts to overwrite read-only test file".into(),
            });
            continue;
        }
        if let Some(allowed) = &rules.allow_files_ci
            && !allowed.contains(&ci)
        {
            issues.push(PreflightIssue {
                code: "out_of_scope",
                path: Some(norm),
                message: "edit path is outside task allowFiles scope".into(),
            });
            continue;
        }
        if content.contains('\0') {
            issues.push(PreflightIssue {
                code: "binary_nul",
                path: Some(norm),
                message: "candidate content contains NUL byte".into(),
            });
            continue;
        }
        let len = content.len();
        total_bytes = total_bytes.saturating_add(len);
        if len > rules.max_file_bytes {
            issues.push(PreflightIssue {
                code: "file_too_large",
                path: Some(norm),
                message: format!("file size {len} exceeds max {} bytes", rules.max_file_bytes),
            });
            continue;
        }

        let is_noop = baseline_contents
            .get(&norm)
            .or_else(|| {
                baseline_contents
                    .iter()
                    .find(|(k, _)| k.replace('\\', "/").eq_ignore_ascii_case(&norm))
                    .map(|(_, v)| v)
            })
            .is_some_and(|base| base == content);
        if !is_noop {
            effective_changes += 1;
        }

        if let Some(line) = find_conflict_marker(content) {
            issues.push(PreflightIssue {
                code: "conflict_marker",
                path: Some(norm.clone()),
                message: format!("unresolved merge conflict marker at line {line}"),
            });
        }

        let lower = norm.to_ascii_lowercase();
        if lower.ends_with(".rs") {
            if let Err(msg) = check_rust_lexical_balance(content) {
                issues.push(PreflightIssue {
                    code: "rust_syntax",
                    path: Some(norm),
                    message: msg,
                });
            }
        } else if (lower.ends_with(".js")
            || lower.ends_with(".mjs")
            || lower.ends_with(".cjs")
            || lower.ends_with(".jsx"))
            && let Err(msg) = check_js_lexical_balance(content)
        {
            issues.push(PreflightIssue {
                code: "js_syntax",
                path: Some(norm),
                message: msg,
            });
        }
    }

    if total_bytes > rules.max_total_bytes {
        issues.push(PreflightIssue {
            code: "total_too_large",
            path: None,
            message: format!(
                "total candidate size {total_bytes} exceeds max {} bytes",
                rules.max_total_bytes
            ),
        });
    }
    if effective_changes == 0 && !baseline_contents.is_empty() && issues.is_empty() {
        issues.push(PreflightIssue {
            code: "noop_edit",
            path: None,
            message: "candidate edits are byte-identical to baseline (no changes)".into(),
        });
    }

    PreflightReport {
        ok: issues.is_empty(),
        issues,
    }
}

fn find_conflict_marker(src: &str) -> Option<usize> {
    for (idx, line) in src.lines().enumerate() {
        if line.starts_with("<<<<<<<") || line.starts_with(">>>>>>>") {
            return Some(idx + 1);
        }
    }
    None
}

/// Deterministic Rust lexical scanner checking strings (normal/byte/raw), char vs lifetime,
/// `//` and nested `/* */` comments, and balanced `()[]{}`.
pub fn check_rust_lexical_balance(src: &str) -> Result<(), String> {
    let b = src.as_bytes();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut col = 1usize;
    let mut stack: Vec<(u8, usize, usize)> = Vec::new();

    while i < b.len() {
        let ch = b[i];
        if ch == b'\n' {
            line += 1;
            col = 1;
            i += 1;
            continue;
        }
        // Line comment `//`
        if ch == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
                col += 1;
            }
            continue;
        }
        // Nested block comment `/* ... */`
        if ch == b'/' && b.get(i + 1) == Some(&b'*') {
            let (sl, sc) = (line, col);
            i += 2;
            col += 2;
            let mut depth = 1usize;
            while i < b.len() && depth > 0 {
                if b[i] == b'\n' {
                    line += 1;
                    col = 1;
                    i += 1;
                } else if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                    col += 2;
                } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                    col += 2;
                } else {
                    i += 1;
                    col += 1;
                }
            }
            if depth > 0 {
                return Err(format!("unterminated block comment opened at {sl}:{sc}"));
            }
            continue;
        }
        // Raw string `r#"..."#` / `br#"..."#` / `cr#"..."#`
        if (ch == b'r'
            || (ch == b'b' && b.get(i + 1) == Some(&b'r'))
            || (ch == b'c' && b.get(i + 1) == Some(&b'r')))
            && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_'))
        {
            let r_pos = if ch == b'r' { i } else { i + 1 };
            let mut j = r_pos + 1;
            let mut hashes = 0usize;
            while j < b.len() && b[j] == b'#' {
                hashes += 1;
                j += 1;
            }
            if b.get(j) == Some(&b'"') {
                let (sl, sc) = (line, col);
                let step = j + 1 - i;
                i += step;
                col += step;
                let mut closed = false;
                while i < b.len() {
                    if b[i] == b'\n' {
                        line += 1;
                        col = 1;
                        i += 1;
                        continue;
                    }
                    if b[i] == b'"'
                        && i + 1 + hashes <= b.len()
                        && b[i + 1..i + 1 + hashes].iter().all(|&x| x == b'#')
                    {
                        i += 1 + hashes;
                        col += 1 + hashes;
                        closed = true;
                        break;
                    }
                    i += 1;
                    col += 1;
                }
                if !closed {
                    return Err(format!("unterminated raw string opened at {sl}:{sc}"));
                }
                continue;
            }
        }
        // Normal / byte string `"..."` / `b"..."`
        if ch == b'"'
            || (ch == b'b'
                && b.get(i + 1) == Some(&b'"')
                && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_')))
        {
            let (sl, sc) = (line, col);
            let skip = if ch == b'"' { 1 } else { 2 };
            i += skip;
            col += skip;
            let mut closed = false;
            while i < b.len() {
                if b[i] == b'\\' && i + 1 < b.len() {
                    if b[i + 1] == b'\n' {
                        line += 1;
                        col = 1;
                    } else {
                        col += 2;
                    }
                    i += 2;
                    continue;
                }
                if b[i] == b'\n' {
                    line += 1;
                    col = 1;
                    i += 1;
                    continue;
                }
                if b[i] == b'"' {
                    i += 1;
                    col += 1;
                    closed = true;
                    break;
                }
                i += 1;
                col += 1;
            }
            if !closed {
                return Err(format!("unterminated string literal opened at {sl}:{sc}"));
            }
            continue;
        }
        // Char literal vs lifetime (`'a` vs `'a'` vs `'\n'`).
        if ch == b'\'' {
            if b.get(i + 1) == Some(&b'\\') {
                // Escaped char literal.
                let (sl, sc) = (line, col);
                let mut j = i + 2;
                let mut closed = false;
                while j < b.len() && j <= i + 10 && b[j] != b'\n' {
                    if b[j] == b'\'' {
                        closed = true;
                        col += j + 1 - i;
                        i = j + 1;
                        break;
                    }
                    j += 1;
                }
                if !closed {
                    return Err(format!("unterminated char literal at {sl}:{sc}"));
                }
                continue;
            }
            if let Some(&next_b) = b.get(i + 1)
                && next_b != b'\n'
            {
                // Single UTF-8 char literal ends with `'` right after that char.
                let rest = &src[i + 1..];
                if let Some(first_ch) = rest.chars().next() {
                    let after = i + 1 + first_ch.len_utf8();
                    if b.get(after) == Some(&b'\'') {
                        col += after + 1 - i;
                        i = after + 1;
                        continue;
                    }
                }
            }
            // Otherwise treat as lifetime / loop label marker.
            i += 1;
            col += 1;
            continue;
        }

        match ch {
            b'(' | b'[' | b'{' => stack.push((ch, line, col)),
            b')' | b']' | b'}' => {
                let expected = match ch {
                    b')' => b'(',
                    b']' => b'[',
                    _ => b'{',
                };
                match stack.pop() {
                    Some((open, _, _)) if open == expected => {}
                    Some((open, ol, oc)) => {
                        return Err(format!(
                            "mismatched delimiter `{}` at {line}:{col} (expected close for `{}` opened at {ol}:{oc})",
                            ch as char, open as char
                        ));
                    }
                    None => {
                        return Err(format!(
                            "unexpected closing `{}` at {line}:{col}",
                            ch as char
                        ));
                    }
                }
            }
            _ => {}
        }
        i += 1;
        col += 1;
    }

    if let Some((open, ol, oc)) = stack.pop() {
        return Err(format!(
            "unclosed delimiter `{}` opened at {ol}:{oc}",
            open as char
        ));
    }
    Ok(())
}

/// Deterministic JS lexical scanner checking quotes, template literals, comments, and `()[]{}`.
pub fn check_js_lexical_balance(src: &str) -> Result<(), String> {
    let b = src.as_bytes();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut col = 1usize;
    let mut stack: Vec<(u8, usize, usize)> = Vec::new();

    while i < b.len() {
        let ch = b[i];
        if ch == b'\n' {
            line += 1;
            col = 1;
            i += 1;
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
                col += 1;
            }
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'*') {
            let (sl, sc) = (line, col);
            i += 2;
            col += 2;
            let mut closed = false;
            while i < b.len() {
                if b[i] == b'\n' {
                    line += 1;
                    col = 1;
                    i += 1;
                } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    i += 2;
                    col += 2;
                    closed = true;
                    break;
                } else {
                    i += 1;
                    col += 1;
                }
            }
            if !closed {
                return Err(format!("unterminated block comment opened at {sl}:{sc}"));
            }
            continue;
        }
        if matches!(ch, b'\'' | b'"' | b'`') {
            let quote = ch;
            let (sl, sc) = (line, col);
            i += 1;
            col += 1;
            let mut closed = false;
            while i < b.len() {
                if b[i] == b'\\' && i + 1 < b.len() {
                    if b[i + 1] == b'\n' {
                        line += 1;
                        col = 1;
                    } else {
                        col += 2;
                    }
                    i += 2;
                    continue;
                }
                if b[i] == b'\n' {
                    if quote != b'`' {
                        return Err(format!("unterminated string literal opened at {sl}:{sc}"));
                    }
                    line += 1;
                    col = 1;
                    i += 1;
                    continue;
                }
                if b[i] == quote {
                    i += 1;
                    col += 1;
                    closed = true;
                    break;
                }
                i += 1;
                col += 1;
            }
            if !closed {
                return Err(format!(
                    "unterminated {} literal opened at {sl}:{sc}",
                    if quote == b'`' { "template" } else { "string" }
                ));
            }
            continue;
        }
        match ch {
            b'(' | b'[' | b'{' => stack.push((ch, line, col)),
            b')' | b']' | b'}' => {
                let expected = match ch {
                    b')' => b'(',
                    b']' => b'[',
                    _ => b'{',
                };
                match stack.pop() {
                    Some((open, _, _)) if open == expected => {}
                    Some((open, ol, oc)) => {
                        return Err(format!(
                            "mismatched delimiter `{}` at {line}:{col} (expected close for `{}` opened at {ol}:{oc})",
                            ch as char, open as char
                        ));
                    }
                    None => {
                        return Err(format!(
                            "unexpected closing `{}` at {line}:{col}",
                            ch as char
                        ));
                    }
                }
            }
            _ => {}
        }
        i += 1;
        col += 1;
    }

    if let Some((open, ol, oc)) = stack.pop() {
        return Err(format!(
            "unclosed delimiter `{}` opened at {ol}:{oc}",
            open as char
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_and_js_lexical_checks_catch_broken_syntax_and_allow_valid_code() {
        assert!(
            check_rust_lexical_balance(
                r##"
                pub fn foo<'a>(s: &'a str) -> &'static str {
                    let _r = r#"({["#;
                    let _c = '}';
                    /* outer /* nested { */ still comment */
                    s.trim()
                }
                "##
            )
            .is_ok()
        );
        assert!(check_rust_lexical_balance("fn broken() { let s = \"oops; }").is_err());
        assert!(check_rust_lexical_balance("fn broken( { }").is_err());
        assert!(check_js_lexical_balance("export function ok(a) { return `{a}`; }").is_ok());
        assert!(check_js_lexical_balance("function bad( { return 1; }").is_err());
    }
}
