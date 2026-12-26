//! Incremental anti-tamper checks for Rust and JavaScript/TypeScript candidate edits.

use super::PreflightIssue;
use super::lexical::{
    is_ident_char, is_ident_start, strip_js_comments_and_strings, strip_rust_comments_and_strings,
};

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

pub(super) fn check_rust_anti_tamper(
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

pub(super) fn check_js_anti_tamper(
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
