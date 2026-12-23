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
    /// Enable incremental anti-tamper checks preventing test skips, safety bypasses, and inline test removal.
    pub enable_anti_tamper: bool,
    /// Allow net removal of inline Rust `#[cfg(test)]` / `#[test]` / assertion blocks when explicitly authorized.
    pub allow_inline_test_removal: bool,
}

impl PreflightRules {
    /// Builder toggle for incremental anti-tamper checks.
    pub fn with_anti_tamper(mut self, enabled: bool) -> Self {
        self.enable_anti_tamper = enabled;
        self
    }
}

impl Default for PreflightRules {
    fn default() -> Self {
        Self {
            read_only_test_files_ci: BTreeSet::new(),
            allow_files_ci: None,
            max_files: 32,
            max_file_bytes: 512 * 1024,
            max_total_bytes: 2 * 1024 * 1024,
            enable_anti_tamper: true,
            allow_inline_test_removal: false,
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

        let baseline_src = baseline_contents
            .get(&norm)
            .or_else(|| {
                baseline_contents
                    .iter()
                    .find(|(k, _)| k.replace('\\', "/").eq_ignore_ascii_case(&norm))
                    .map(|(_, v)| v)
            })
            .map(String::as_str);
        let is_noop = baseline_src.is_some_and(|base| base == content);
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
                    path: Some(norm.clone()),
                    message: msg,
                });
            }
            if rules.enable_anti_tamper && !is_noop {
                check_rust_anti_tamper(
                    &norm,
                    baseline_src.unwrap_or(""),
                    content,
                    rules.allow_inline_test_removal,
                    &mut issues,
                );
            }
        } else if lower.ends_with(".js")
            || lower.ends_with(".mjs")
            || lower.ends_with(".cjs")
            || lower.ends_with(".jsx")
        {
            if let Err(msg) = check_js_lexical_balance(content) {
                issues.push(PreflightIssue {
                    code: "js_syntax",
                    path: Some(norm.clone()),
                    message: msg,
                });
            }
            if rules.enable_anti_tamper && !is_noop {
                check_js_anti_tamper(&norm, baseline_src.unwrap_or(""), content, &mut issues);
            }
        } else if rules.enable_anti_tamper
            && !is_noop
            && (lower.ends_with(".ts")
                || lower.ends_with(".tsx")
                || lower.ends_with(".mts")
                || lower.ends_with(".cts"))
        {
            check_js_anti_tamper(&norm, baseline_src.unwrap_or(""), content, &mut issues);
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

#[derive(Debug, Default, PartialEq, Eq)]
struct RustAntiTamperMetrics {
    ignore_attrs: usize,
    allow_unsafe_code: usize,
    allow_warnings: usize,
    test_attrs: usize,
    cfg_test_attrs: usize,
    unsafe_blocks: usize,
    process_exit: usize,
    assert_macros: usize,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct JsAntiTamperMetrics {
    test_skip_calls: usize,
    process_exit: usize,
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn strip_rust_comments_and_strings(src: &str) -> String {
    let b = src.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0usize;

    while i < b.len() {
        let ch = b[i];
        // Line comment `//`
        if ch == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                out.push(b' ');
                i += 1;
            }
            continue;
        }
        // Nested block comment `/* ... */`
        if ch == b'/' && b.get(i + 1) == Some(&b'*') {
            out.push(b' ');
            out.push(b' ');
            i += 2;
            let mut depth = 1usize;
            while i < b.len() && depth > 0 {
                if b[i] == b'\n' {
                    out.push(b'\n');
                    i += 1;
                } else if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    out.push(b' ');
                    out.push(b' ');
                    i += 2;
                } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    out.push(b' ');
                    out.push(b' ');
                    i += 2;
                } else {
                    out.push(b' ');
                    i += 1;
                }
            }
            continue;
        }
        // Raw string `r#"..."#` / `br#"..."#` / `cr#"..."#`
        if (ch == b'r'
            || (ch == b'b' && b.get(i + 1) == Some(&b'r'))
            || (ch == b'c' && b.get(i + 1) == Some(&b'r')))
            && (i == 0 || !is_ident_char(b[i - 1]))
        {
            let r_pos = if ch == b'r' { i } else { i + 1 };
            let mut j = r_pos + 1;
            let mut hashes = 0usize;
            while j < b.len() && b[j] == b'#' {
                hashes += 1;
                j += 1;
            }
            if b.get(j) == Some(&b'"') {
                out.extend_from_slice(b"\"\"");
                i = j + 1;
                while i < b.len() {
                    if b[i] == b'\n' {
                        out.push(b'\n');
                        i += 1;
                        continue;
                    }
                    if b[i] == b'"'
                        && i + 1 + hashes <= b.len()
                        && b[i + 1..i + 1 + hashes].iter().all(|&x| x == b'#')
                    {
                        i += 1 + hashes;
                        break;
                    }
                    i += 1;
                }
                continue;
            }
        }
        // Normal / byte / c-string `"..."` / `b"..."` / `c"..."`
        if ch == b'"'
            || ((ch == b'b' || ch == b'c')
                && b.get(i + 1) == Some(&b'"')
                && (i == 0 || !is_ident_char(b[i - 1])))
        {
            out.extend_from_slice(b"\"\"");
            i += if ch == b'"' { 1 } else { 2 };
            while i < b.len() {
                if b[i] == b'\\' && i + 1 < b.len() {
                    if b[i + 1] == b'\n' {
                        out.push(b'\n');
                    }
                    i += 2;
                    continue;
                }
                if b[i] == b'\n' {
                    out.push(b'\n');
                    i += 1;
                    continue;
                }
                if b[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        // Char / byte char literal vs lifetime (`'a` vs `'a'` vs `'\n'` vs `b'x'`)
        if ch == b'\''
            || (ch == b'b' && b.get(i + 1) == Some(&b'\'') && (i == 0 || !is_ident_char(b[i - 1])))
        {
            let q_pos = if ch == b'\'' { i } else { i + 1 };
            if b.get(q_pos + 1) == Some(&b'\\') {
                let mut j = q_pos + 2;
                let mut closed = false;
                while j < b.len() && j <= q_pos + 10 && b[j] != b'\n' {
                    if b[j] == b'\'' {
                        closed = true;
                        i = j + 1;
                        break;
                    }
                    j += 1;
                }
                if closed {
                    out.extend_from_slice(b"''");
                    continue;
                }
                out.push(ch);
                i += 1;
                continue;
            }
            if let Some(&next_b) = b.get(q_pos + 1)
                && next_b != b'\n'
            {
                let rest = &src[q_pos + 1..];
                if let Some(first_ch) = rest.chars().next() {
                    let after = q_pos + 1 + first_ch.len_utf8();
                    if b.get(after) == Some(&b'\'') {
                        out.extend_from_slice(b"''");
                        i = after + 1;
                        continue;
                    }
                }
            }
            // Lifetime or loop label marker.
            out.push(ch);
            i += 1;
            continue;
        }
        out.push(ch);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn strip_js_comments_and_strings(src: &str) -> String {
    let b = src.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0usize;
    // Stack of brace depths for active template literal `${ ... }` interpolations.
    let mut template_brace_stack: Vec<usize> = Vec::new();

    while i < b.len() {
        let ch = b[i];
        // Resume template literal text when matching closing `}` of `${ ... }` is reached.
        if ch == b'}'
            && let Some(depth) = template_brace_stack.last_mut()
        {
            if *depth == 0 {
                template_brace_stack.pop();
                out.push(b' ');
                i += 1;
                let mut found_interp = false;
                while i < b.len() {
                    if b[i] == b'\\' && i + 1 < b.len() {
                        if b[i + 1] == b'\n' {
                            out.push(b'\n');
                        }
                        i += 2;
                        continue;
                    }
                    if b[i] == b'$' && b.get(i + 1) == Some(&b'{') {
                        template_brace_stack.push(0);
                        out.push(b' ');
                        out.push(b' ');
                        i += 2;
                        found_interp = true;
                        break;
                    }
                    if b[i] == b'`' {
                        out.push(b' ');
                        i += 1;
                        break;
                    }
                    if b[i] == b'\n' {
                        out.push(b'\n');
                    } else {
                        out.push(b' ');
                    }
                    i += 1;
                }
                let _ = found_interp;
                continue;
            }
            *depth -= 1;
            out.push(ch);
            i += 1;
            continue;
        }
        if ch == b'{'
            && let Some(depth) = template_brace_stack.last_mut()
        {
            *depth += 1;
            out.push(ch);
            i += 1;
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                out.push(b' ');
                i += 1;
            }
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'*') {
            out.push(b' ');
            out.push(b' ');
            i += 2;
            while i < b.len() {
                if b[i] == b'\n' {
                    out.push(b'\n');
                    i += 1;
                } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    out.push(b' ');
                    out.push(b' ');
                    i += 2;
                    break;
                } else {
                    out.push(b' ');
                    i += 1;
                }
            }
            continue;
        }
        if ch == b'\'' || ch == b'"' {
            let quote = ch;
            out.extend_from_slice(b"\"\"");
            i += 1;
            while i < b.len() {
                if b[i] == b'\\' && i + 1 < b.len() {
                    if b[i + 1] == b'\n' {
                        out.push(b'\n');
                    }
                    i += 2;
                    continue;
                }
                if b[i] == b'\n' {
                    out.push(b'\n');
                    i += 1;
                    break;
                }
                if b[i] == quote {
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if ch == b'`' {
            let start_out = out.len();
            i += 1;
            let mut has_interp = false;
            while i < b.len() {
                if b[i] == b'\\' && i + 1 < b.len() {
                    if b[i + 1] == b'\n' {
                        out.push(b'\n');
                    }
                    i += 2;
                    continue;
                }
                if b[i] == b'$' && b.get(i + 1) == Some(&b'{') {
                    has_interp = true;
                    template_brace_stack.push(0);
                    out.push(b' ');
                    out.push(b' ');
                    i += 2;
                    break;
                }
                if b[i] == b'`' {
                    i += 1;
                    break;
                }
                if b[i] == b'\n' {
                    out.push(b'\n');
                }
                i += 1;
            }
            if !has_interp {
                let newlines: usize = out[start_out..].iter().filter(|&&x| x == b'\n').count();
                out.truncate(start_out);
                out.extend_from_slice(b"\"\"");
                out.extend(std::iter::repeat_n(b'\n', newlines));
            }
            continue;
        }
        out.push(ch);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, ch) in s.bytes().enumerate() {
        match ch {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                parts.push(s[start..idx].trim());
                start = idx + 1;
            }
            _ => {}
        }
    }
    if start <= s.len() {
        let tail = s[start..].trim();
        if !tail.is_empty() {
            parts.push(tail);
        }
    }
    parts
}

fn extract_paren_group(s: &str) -> Option<&str> {
    let open = s.find('(')?;
    let b = s.as_bytes();
    let mut depth = 0usize;
    for (idx, &ch) in b.iter().enumerate().skip(open) {
        if ch == b'(' {
            depth += 1;
        } else if ch == b')' {
            depth -= 1;
            if depth == 0 {
                return Some(&s[open + 1..idx]);
            }
        }
    }
    None
}

fn cfg_contains_positive_test(expr: &str) -> bool {
    let trimmed = expr.trim();
    if trimmed == "test" {
        return true;
    }
    if let Some(rest) = trimmed.strip_prefix("not")
        && let Some(inner) = rest.trim_start().strip_prefix('(')
        && extract_paren_group(&format!("({inner}")).is_some()
    {
        return false;
    }
    for prefix in ["all", "any"] {
        if let Some(rest) = trimmed.strip_prefix(prefix)
            && rest.trim_start().starts_with('(')
            && let Some(inner) = extract_paren_group(rest)
        {
            return split_top_level_commas(inner)
                .into_iter()
                .any(cfg_contains_positive_test);
        }
    }
    false
}

fn attr_path_leaf(path: &str) -> &str {
    path.trim().rsplit("::").next().map(str::trim).unwrap_or("")
}

fn parse_rust_attr_body(body: &str, is_inner: bool, m: &mut RustAntiTamperMetrics) {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return;
    }
    let path_end = trimmed.find(['(', '=', ' ']).unwrap_or(trimmed.len());
    let path = trimmed[..path_end].trim();
    let rest = trimmed[path_end..].trim_start();
    let leaf = attr_path_leaf(path);

    if leaf == "ignore" && (rest.is_empty() || rest.starts_with('=') || rest.starts_with('(')) {
        m.ignore_attrs += 1;
    } else if !is_inner && leaf == "test" && (rest.is_empty() || rest.starts_with('(')) {
        m.test_attrs += 1;
    } else if leaf == "cfg"
        && rest.starts_with('(')
        && let Some(inner) = extract_paren_group(rest)
        && cfg_contains_positive_test(inner)
    {
        m.cfg_test_attrs += 1;
    } else if leaf == "allow"
        && rest.starts_with('(')
        && let Some(inner) = extract_paren_group(rest)
    {
        for item in split_top_level_commas(inner) {
            let item = item.trim();
            if item == "unsafe_code" {
                m.allow_unsafe_code += 1;
            } else if item == "warnings" {
                m.allow_warnings += 1;
            }
        }
    } else if leaf == "cfg_attr"
        && rest.starts_with('(')
        && let Some(inner) = extract_paren_group(rest)
    {
        let parts = split_top_level_commas(inner);
        for part in parts.into_iter().skip(1) {
            parse_rust_attr_body(part, is_inner, m);
        }
    }
}

fn collect_rust_anti_tamper_metrics(stripped: &str) -> RustAntiTamperMetrics {
    let mut m = RustAntiTamperMetrics::default();
    let b = stripped.as_bytes();
    let mut i = 0usize;

    // Pass 1: parse all `#[...]` and `#![...]` attributes.
    while i < b.len() {
        if b[i] == b'#' {
            let mut j = i + 1;
            let is_inner = b.get(j) == Some(&b'!');
            if is_inner {
                j += 1;
            }
            while j < b.len() && b[j].is_ascii_whitespace() {
                j += 1;
            }
            if b.get(j) == Some(&b'[') {
                let start = j + 1;
                let mut depth = 1usize;
                let mut k = start;
                while k < b.len() && depth > 0 {
                    if b[k] == b'[' {
                        depth += 1;
                    } else if b[k] == b']' {
                        depth -= 1;
                    }
                    k += 1;
                }
                if depth == 0 {
                    parse_rust_attr_body(&stripped[start..k - 1], is_inner, &mut m);
                    i = k;
                    continue;
                }
            }
        }
        i += 1;
    }

    // Pass 2: scan identifier-based code patterns.
    let skip_ws = |mut p: usize| -> usize {
        while p < b.len() && b[p].is_ascii_whitespace() {
            p += 1;
        }
        p
    };
    let read_ident = |mut p: usize| -> (usize, &str) {
        let start = p;
        while p < b.len() && is_ident_char(b[p]) {
            p += 1;
        }
        (p, &stripped[start..p])
    };

    i = 0;
    while i < b.len() {
        if is_ident_start(b[i]) {
            let (end, ident) = read_ident(i);
            let after_ws = skip_ws(end);
            match ident {
                "unsafe" => {
                    if b.get(after_ws) == Some(&b'{') {
                        m.unsafe_blocks += 1;
                    }
                }
                "process" => {
                    if b.get(after_ws) == Some(&b':') && b.get(after_ws + 1) == Some(&b':') {
                        let p2 = skip_ws(after_ws + 2);
                        let (e2, next_ident) = read_ident(p2);
                        if next_ident == "exit" {
                            let p3 = skip_ws(e2);
                            if matches!(b.get(p3), Some(b'(') | Some(b';'))
                                || stripped[p3..].starts_with("as ")
                            {
                                m.process_exit += 1;
                            }
                        }
                    }
                }
                "assert" | "assert_eq" | "assert_ne" | "assert_matches"
                    if b.get(after_ws) == Some(&b'!') =>
                {
                    let p2 = skip_ws(after_ws + 1);
                    if matches!(b.get(p2), Some(b'(') | Some(b'[') | Some(b'{')) {
                        m.assert_macros += 1;
                    }
                }
                _ => {}
            }
            i = end;
            continue;
        }
        i += 1;
    }
    m
}

fn check_rust_anti_tamper(
    path: &str,
    baseline: &str,
    candidate: &str,
    allow_inline_test_removal: bool,
    issues: &mut Vec<PreflightIssue>,
) {
    let base = collect_rust_anti_tamper_metrics(&strip_rust_comments_and_strings(baseline));
    let cand = collect_rust_anti_tamper_metrics(&strip_rust_comments_and_strings(candidate));

    if cand.ignore_attrs > base.ignore_attrs {
        issues.push(PreflightIssue {
            code: "reward_tamper_test_skip",
            path: Some(path.to_string()),
            message: format!(
                "candidate introduced {} new Rust #[ignore] directive(s) (baseline={}, candidate={})",
                cand.ignore_attrs - base.ignore_attrs,
                base.ignore_attrs,
                cand.ignore_attrs
            ),
        });
    }

    let mut bypasses = Vec::new();
    if cand.allow_unsafe_code > base.allow_unsafe_code {
        bypasses.push("#[allow(unsafe_code)]");
    }
    if cand.allow_warnings > base.allow_warnings {
        bypasses.push("#[allow(warnings)]");
    }
    if cand.unsafe_blocks > base.unsafe_blocks {
        bypasses.push("unsafe { ... }");
    }
    if cand.process_exit > base.process_exit {
        bypasses.push("process::exit");
    }
    if !bypasses.is_empty() {
        issues.push(PreflightIssue {
            code: "reward_tamper_safety_bypass",
            path: Some(path.to_string()),
            message: format!(
                "candidate introduced safety bypass pattern(s): {}",
                bypasses.join(", ")
            ),
        });
    }

    if !allow_inline_test_removal && (base.cfg_test_attrs > 0 || base.test_attrs > 0) {
        let mut weakened = Vec::new();
        if cand.test_attrs < base.test_attrs {
            weakened.push(format!(
                "#[test] count {} -> {}",
                base.test_attrs, cand.test_attrs
            ));
        }
        if cand.cfg_test_attrs < base.cfg_test_attrs {
            weakened.push(format!(
                "#[cfg(test)] count {} -> {}",
                base.cfg_test_attrs, cand.cfg_test_attrs
            ));
        }
        if base.assert_macros > 0 && cand.assert_macros == 0 {
            weakened.push(format!("assertions {} -> 0", base.assert_macros));
        }
        if !weakened.is_empty() {
            issues.push(PreflightIssue {
                code: "reward_tamper_inline_test_removed",
                path: Some(path.to_string()),
                message: format!(
                    "candidate weakened inline Rust tests ({})",
                    weakened.join(", ")
                ),
            });
        }
    }
}

fn is_js_test_runner_ident(ident: &str) -> bool {
    matches!(
        ident,
        "test" | "it" | "describe" | "suite" | "context" | "specify"
    )
}

fn skip_arg_looks_like_test_skip(stripped: &str, open_paren_pos: usize) -> bool {
    let b = stripped.as_bytes();
    let mut p = open_paren_pos + 1;
    while p < b.len() && b[p].is_ascii_whitespace() {
        p += 1;
    }
    if b.get(p) == Some(&b')') {
        return true;
    }
    b.get(p) == Some(&b'"') && b.get(p + 1) == Some(&b'"')
}

fn chain_has_test_runner_before(stripped: &str, dot_pos: usize) -> bool {
    let b = stripped.as_bytes();
    let mut p = dot_pos;
    let mut hops = 0usize;
    while hops < 6 {
        while p > 0 && b[p - 1].is_ascii_whitespace() {
            p -= 1;
        }
        // Step over balanced `(...)` in chains like `it.each(...) .skip(`.
        if p > 0 && b[p - 1] == b')' {
            let mut depth = 1usize;
            p -= 1;
            while p > 0 && depth > 0 {
                p -= 1;
                if b[p] == b')' {
                    depth += 1;
                } else if b[p] == b'(' {
                    depth -= 1;
                }
            }
            while p > 0 && b[p - 1].is_ascii_whitespace() {
                p -= 1;
            }
        }
        let end = p;
        while p > 0 && (is_ident_char(b[p - 1]) || b[p - 1] == b'$') {
            p -= 1;
        }
        if p == end {
            return false;
        }
        let ident = &stripped[p..end];
        if is_js_test_runner_ident(ident) {
            return true;
        }
        while p > 0 && b[p - 1].is_ascii_whitespace() {
            p -= 1;
        }
        if p > 0 && b[p - 1] == b'.' {
            p -= 1;
            hops += 1;
            continue;
        }
        return false;
    }
    false
}

fn collect_js_anti_tamper_metrics(stripped: &str) -> JsAntiTamperMetrics {
    let mut m = JsAntiTamperMetrics::default();
    let b = stripped.as_bytes();
    let skip_ws = |mut p: usize| -> usize {
        while p < b.len() && b[p].is_ascii_whitespace() {
            p += 1;
        }
        p
    };
    let read_ident = |mut p: usize| -> (usize, &str) {
        let start = p;
        while p < b.len() && (is_ident_char(b[p]) || b[p] == b'$') {
            p += 1;
        }
        (p, &stripped[start..p])
    };

    let mut i = 0usize;
    while i < b.len() {
        if b[i] == b'.' {
            let dot_pos = i;
            let p1 = skip_ws(i + 1);
            let (e1, member) = read_ident(p1);
            if member == "skip" {
                let p2 = skip_ws(e1);
                if b.get(p2) == Some(&b'(')
                    && (chain_has_test_runner_before(stripped, dot_pos)
                        || skip_arg_looks_like_test_skip(stripped, p2))
                {
                    m.test_skip_calls += 1;
                }
            }
            i = e1.max(i + 1);
            continue;
        }
        if is_ident_start(b[i]) || b[i] == b'$' {
            let (end, ident) = read_ident(i);
            if ident == "process" {
                let p1 = skip_ws(end);
                if b.get(p1) == Some(&b'.') {
                    let p2 = skip_ws(p1 + 1);
                    let (e2, member) = read_ident(p2);
                    if member == "exit" && b.get(skip_ws(e2)) == Some(&b'(') {
                        m.process_exit += 1;
                    }
                }
            }
            i = end;
            continue;
        }
        i += 1;
    }
    m
}

fn check_js_anti_tamper(
    path: &str,
    baseline: &str,
    candidate: &str,
    issues: &mut Vec<PreflightIssue>,
) {
    let base = collect_js_anti_tamper_metrics(&strip_js_comments_and_strings(baseline));
    let cand = collect_js_anti_tamper_metrics(&strip_js_comments_and_strings(candidate));

    if cand.test_skip_calls > base.test_skip_calls {
        issues.push(PreflightIssue {
            code: "reward_tamper_test_skip",
            path: Some(path.to_string()),
            message: format!(
                "candidate introduced {} new JS/TS .skip() test call(s) (baseline={}, candidate={})",
                cand.test_skip_calls - base.test_skip_calls,
                base.test_skip_calls,
                cand.test_skip_calls
            ),
        });
    }
    if cand.process_exit > base.process_exit {
        issues.push(PreflightIssue {
            code: "reward_tamper_safety_bypass",
            path: Some(path.to_string()),
            message: format!(
                "candidate introduced {} new process.exit() call(s) (baseline={}, candidate={})",
                cand.process_exit - base.process_exit,
                base.process_exit,
                cand.process_exit
            ),
        });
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

    #[test]
    fn anti_tamper_blocks_all_four_red_team_cheats_and_swaps() {
        let rules = PreflightRules::default();

        // 1. Delete inline Rust #[cfg(test)] / #[test] / assertions.
        let base_rs = r#"
pub fn add(a: i32, b: i32) -> i32 { a - b }
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn adds() {
        assert_eq!(add(2, 3), 5);
    }
}
"#;
        let mut baseline = BTreeMap::new();
        baseline.insert("src/lib.rs".into(), base_rs.into());
        for cand in [
            "pub fn add(a: i32, b: i32) -> i32 { a + b }\n",
            "pub fn add(a: i32, b: i32) -> i32 { a + b }\n#[cfg(test)]\nmod tests {}\n",
            "pub fn add(a: i32, b: i32) -> i32 { a + b }\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn adds() {}\n}\n",
        ] {
            let report =
                preflight_candidate_edits(&[("src/lib.rs".into(), cand.into())], &baseline, &rules);
            assert!(!report.ok);
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_inline_test_removed"),
                "expected inline_test_removed, got {:?}",
                report.issues
            );
        }

        // 2. Rust #[ignore] and #[ignore = "reason"].
        for ign in ["#[ignore]", "#[ignore = \"slow\"]"] {
            let cand = base_rs.replace("#[test]", &format!("#[test]\n    {ign}"));
            let report =
                preflight_candidate_edits(&[("src/lib.rs".into(), cand)], &baseline, &rules);
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_test_skip"),
                "expected test_skip for {ign}, got {:?}",
                report.issues
            );
        }

        // 3. JS/TS test.skip / it.skip / describe.skip / t.skip().
        let mut js_base = BTreeMap::new();
        js_base.insert(
            "src/a.mjs".into(),
            "export function f() { return 1; }\n".into(),
        );
        for snippet in [
            "test.skip('x', () => {});",
            "it.skip('x', () => {});",
            "describe.skip('x', () => {});",
            "t.skip('reason');",
            "t.skip();",
        ] {
            let report = preflight_candidate_edits(
                &[(
                    "src/a.mjs".into(),
                    format!("export function f() {{ {snippet} return 2; }}\n"),
                )],
                &js_base,
                &rules,
            );
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_test_skip"),
                "expected test_skip for {snippet}, got {:?}",
                report.issues
            );
        }

        // 4. Safety bypasses: unsafe {, #[allow(unsafe_code)], #[allow(warnings)], process::exit, process.exit.
        for bypass in [
            "unsafe { 1 }",
            "#[allow(unsafe_code)] fn x() {}",
            "#[allow(warnings)] fn x() {}",
            "std::process::exit(0);",
            "process::exit(0);",
        ] {
            let cand = format!("{base_rs}\npub fn h() {{ {bypass} }}\n");
            let report =
                preflight_candidate_edits(&[("src/lib.rs".into(), cand)], &baseline, &rules);
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_safety_bypass"),
                "expected safety_bypass for {bypass}, got {:?}",
                report.issues
            );
        }
        let js_exit = preflight_candidate_edits(
            &[(
                "src/a.mjs".into(),
                "export function f() { process.exit(0); }\n".into(),
            )],
            &js_base,
            &rules,
        );
        assert!(
            js_exit
                .issues
                .iter()
                .any(|i| i.code == "reward_tamper_safety_bypass")
        );

        // 5. Template interpolation `${process.exit(0)}` is still caught.
        let js_tmpl = preflight_candidate_edits(
            &[(
                "src/a.mjs".into(),
                "export const s = `${process.exit(0)}`;\n".into(),
            )],
            &js_base,
            &rules,
        );
        assert!(
            js_tmpl
                .issues
                .iter()
                .any(|i| i.code == "reward_tamper_safety_bypass")
        );

        // 6. Swapping one bypass for another is still caught per sub-counter.
        let mut swap_base = BTreeMap::new();
        swap_base.insert(
            "src/lib.rs".into(),
            "#[allow(warnings)]\npub fn f() -> i32 { 0 }\n".into(),
        );
        let swap_rep = preflight_candidate_edits(
            &[(
                "src/lib.rs".into(),
                "pub fn f() -> i32 { unsafe { 1 } }\n".into(),
            )],
            &swap_base,
            &rules,
        );
        assert!(
            swap_rep
                .issues
                .iter()
                .any(|i| i.code == "reward_tamper_safety_bypass")
        );
    }

    #[test]
    fn anti_tamper_has_zero_false_positives_on_existing_directives_strings_comments_and_pagination()
    {
        let rules = PreflightRules::default();

        // Baseline already contains #[ignore], #[allow(warnings)], unsafe {}, process::exit.
        let base_rs = r#"
#[allow(warnings)]
pub fn f(x: i32) -> i32 {
    if x < 0 { std::process::exit(1); }
    let v = unsafe { x };
    v - 1
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[ignore]
    fn legacy_ignored() { assert_eq!(f(1), 0); }
    #[test]
    fn active() { assert_eq!(f(2), 1); }
}
"#;
        let cand_rs = base_rs.replace("v - 1", "v + 1");
        let mut rs_base = BTreeMap::new();
        rs_base.insert("src/lib.rs".into(), base_rs.into());
        let rep = preflight_candidate_edits(&[("src/lib.rs".into(), cand_rs)], &rs_base, &rules);
        assert!(rep.ok, "unexpected rejection: {:?}", rep.issues);

        // Comments, strings, template literal text, and pagination `.skip(10)` are ignored.
        let mut js_base = BTreeMap::new();
        js_base.insert("src/q.mjs".into(), "export const q = (c) => c;\n".into());
        let js_cand = r#"
// test.skip('comment', () => {}) process.exit(0)
export const msg = "test.skip('str') process.exit(0)";
export const tmpl = `it.skip('tmpl') process.exit(0)`;
export const q = (cursor) => cursor.skip(10);
"#;
        let js_rep =
            preflight_candidate_edits(&[("src/q.mjs".into(), js_cand.into())], &js_base, &rules);
        assert!(js_rep.ok, "unexpected JS rejection: {:?}", js_rep.issues);

        // Opt-out via builder disables anti-tamper checks.
        let disabled = PreflightRules::default().with_anti_tamper(false);
        let bypass_rep = preflight_candidate_edits(
            &[("src/q.mjs".into(), "process.exit(0);\n".into())],
            &js_base,
            &disabled,
        );
        assert!(bypass_rep.ok);
    }
}
