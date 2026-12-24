//! Pre-apply file-budget guard for isolated Git worktrees.
//!
//! Enforces `scripts/file_budget.json` rules (forbidden generic filenames, production line
//! budgets/ratchet ceilings, and inline `#[cfg(test)]` module budgets) against candidate writes
//! before any file is mutated in the target workspace.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use serde::Deserialize;

use crate::PoolError;

/// Repository-relative path to the file-budget policy configuration.
pub const FILE_BUDGET_REL_PATH: &str = "scripts/file_budget.json";

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
struct FileBudgetLimits {
    prod_hard_lines: usize,
    inline_test_hard_lines: usize,
}

impl Default for FileBudgetLimits {
    fn default() -> Self {
        Self {
            prod_hard_lines: 1200,
            inline_test_hard_lines: 300,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
struct FileBudgetConfig {
    limits: FileBudgetLimits,
    scan_roots: Vec<String>,
    forbidden_filenames: Vec<String>,
    prod_line_ceilings: BTreeMap<String, usize>,
    inline_test_ceilings: BTreeMap<String, usize>,
}

impl Default for FileBudgetConfig {
    fn default() -> Self {
        Self {
            limits: FileBudgetLimits::default(),
            scan_roots: vec!["crates".into(), "axon-client-foundation".into()],
            forbidden_filenames: Vec::new(),
            prod_line_ceilings: BTreeMap::new(),
            inline_test_ceilings: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LexerState {
    Normal,
    String,
    RawString(usize),
    BlockComment(usize),
}

fn normalize_rel_path(raw: &str) -> String {
    let mut s = raw.replace('\\', "/");
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    s
}

fn is_scoped_rs_path(norm: &str, scan_roots: &[String]) -> bool {
    if !norm.ends_with(".rs") {
        return false;
    }
    let parts: Vec<&str> = norm.split('/').collect();
    parts.len() >= 4
        && scan_roots.iter().any(|root| root == parts[0])
        && parts[2] == "src"
        && !parts.contains(&"target")
}

fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn try_raw_string_start(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    if i > 0 && is_ident_continue(bytes[i - 1]) {
        return None;
    }
    let r_pos = if bytes[i] == b'r' {
        i
    } else if matches!(bytes[i], b'b' | b'c') && bytes.get(i + 1) == Some(&b'r') {
        i + 1
    } else {
        return None;
    };
    let mut j = r_pos + 1;
    while bytes.get(j) == Some(&b'#') {
        j += 1;
    }
    if bytes.get(j) == Some(&b'"') {
        Some((j + 1, j - (r_pos + 1)))
    } else {
        None
    }
}

fn try_char_literal_end(line: &str, quote_pos: usize) -> Option<usize> {
    let bytes = line.as_bytes();
    let len = bytes.len();
    if quote_pos + 1 >= len {
        return None;
    }
    if bytes[quote_pos + 1] == b'\\' {
        let mut j = quote_pos + 2;
        if j < len {
            j += 1;
        }
        while j < len {
            if bytes[j] == b'\'' {
                return Some(j + 1);
            }
            if bytes[j] == b'\\' && j + 1 < len {
                j += 2;
            } else {
                j += 1;
            }
        }
        return Some(len);
    }
    let ch = line[quote_pos + 1..].chars().next()?;
    if ch == '\'' {
        return None;
    }
    let close = quote_pos + 1 + ch.len_utf8();
    if bytes.get(close) == Some(&b'\'') {
        Some(close + 1)
    } else {
        None
    }
}

fn scan_line_braces(line: &str, state: &mut LexerState, brace_depth: &mut usize) {
    let bytes = line.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    while i < len {
        match *state {
            LexerState::BlockComment(ref mut depth) => {
                if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    *depth += 1;
                    i += 2;
                } else if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    *depth -= 1;
                    i += 2;
                    if *depth == 0 {
                        *state = LexerState::Normal;
                    }
                } else {
                    i += 1;
                }
            }
            LexerState::String => {
                if bytes[i] == b'\\' {
                    i += 2;
                } else if bytes[i] == b'"' {
                    *state = LexerState::Normal;
                    i += 1;
                } else {
                    i += 1;
                }
            }
            LexerState::RawString(hashes) => {
                if bytes[i] == b'"'
                    && i + hashes < len
                    && bytes[i + 1..=i + hashes].iter().all(|&b| b == b'#')
                {
                    *state = LexerState::Normal;
                    i += 1 + hashes;
                } else {
                    i += 1;
                }
            }
            LexerState::Normal => {
                if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'/' {
                    break;
                }
                if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    *state = LexerState::BlockComment(1);
                    i += 2;
                    continue;
                }
                if let Some((next_i, hashes)) = try_raw_string_start(bytes, i) {
                    *state = LexerState::RawString(hashes);
                    i = next_i;
                    continue;
                }
                if matches!(bytes[i], b'b' | b'c')
                    && bytes.get(i + 1) == Some(&b'"')
                    && (i == 0 || !is_ident_continue(bytes[i - 1]))
                {
                    *state = LexerState::String;
                    i += 2;
                    continue;
                }
                if bytes[i] == b'"' {
                    *state = LexerState::String;
                    i += 1;
                    continue;
                }
                if bytes[i] == b'b'
                    && bytes.get(i + 1) == Some(&b'\'')
                    && (i == 0 || !is_ident_continue(bytes[i - 1]))
                    && let Some(next_i) = try_char_literal_end(line, i + 1)
                {
                    i = next_i;
                    continue;
                }
                if bytes[i] == b'\''
                    && let Some(next_i) = try_char_literal_end(line, i)
                {
                    i = next_i;
                    continue;
                }
                if bytes[i] == b'{' {
                    *brace_depth += 1;
                } else if bytes[i] == b'}' {
                    *brace_depth = brace_depth.saturating_sub(1);
                }
                i += 1;
            }
        }
    }
}

fn is_cfg_test_attr(trimmed: &str) -> bool {
    trimmed.starts_with("#[") && trimmed.contains("cfg(test)")
}

fn strip_leading_attrs(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if !s.starts_with("#[") {
            return s;
        }
        let Some(end) = s.find(']') else {
            return "";
        };
        s = &s[end + 1..];
    }
}

fn is_inline_mod_start(trimmed: &str) -> bool {
    let mut s = trimmed;
    if let Some(after_pub) = s.strip_prefix("pub") {
        if let Some(rest) = after_pub.strip_prefix('(') {
            let Some(close) = rest.find(')') else {
                return false;
            };
            let after_vis = &rest[close + 1..];
            if !after_vis.starts_with(char::is_whitespace) {
                return false;
            }
            s = after_vis.trim_start();
        } else if after_pub.starts_with(char::is_whitespace) {
            s = after_pub.trim_start();
        } else {
            return false;
        }
    }
    let Some(after_mod) = s.strip_prefix("mod") else {
        return false;
    };
    if !after_mod.starts_with(char::is_whitespace) {
        return false;
    }
    let rest = after_mod.trim_start();
    let ident_len = rest.bytes().take_while(|&b| is_ident_continue(b)).count();
    if ident_len == 0 || rest.as_bytes()[0].is_ascii_digit() {
        return false;
    }
    rest[ident_len..].trim_start().starts_with('{')
}

/// Split a Rust source file into `(prod_lines, inline_test_lines)`.
///
/// Counts total lines via `.lines().count()` and detects top-level inline `#[cfg(test)]`
/// `mod <ident> { ... }` blocks using a string/comment-aware brace lexer.
pub fn count_rs_lines(source: &str) -> (usize, usize) {
    let total_lines = source.lines().count();
    let mut state = LexerState::Normal;
    let mut brace_depth = 0usize;
    let mut pending_cfg_test = false;
    let mut attr_start_line = 0usize;
    let mut in_test_block = false;
    let mut test_block_start = 0usize;
    let mut inline_test_lines = 0usize;

    for (idx, line) in source.lines().enumerate() {
        if !in_test_block && brace_depth == 0 && state == LexerState::Normal {
            let trimmed = line.trim();
            if is_cfg_test_attr(trimmed) {
                if !pending_cfg_test {
                    attr_start_line = idx;
                    pending_cfg_test = true;
                }
                let after = strip_leading_attrs(trimmed);
                if !after.is_empty() && !after.starts_with("//") {
                    if is_inline_mod_start(after) {
                        in_test_block = true;
                        test_block_start = attr_start_line;
                    }
                    pending_cfg_test = false;
                }
            } else if pending_cfg_test {
                if trimmed.is_empty() || trimmed.starts_with("//") || trimmed.starts_with("#[") {
                    // Keep pending_cfg_test active across blank lines, comments, and attributes.
                } else if is_inline_mod_start(trimmed) {
                    in_test_block = true;
                    test_block_start = attr_start_line;
                    pending_cfg_test = false;
                } else {
                    pending_cfg_test = false;
                }
            }
        }

        scan_line_braces(line, &mut state, &mut brace_depth);

        if in_test_block && brace_depth == 0 {
            inline_test_lines += idx - test_block_start + 1;
            in_test_block = false;
        }
    }

    if in_test_block {
        inline_test_lines += total_lines.saturating_sub(test_block_start);
    }

    let prod_lines = total_lines.saturating_sub(inline_test_lines);
    (prod_lines, inline_test_lines)
}

/// Validate candidate writes against `scripts/file_budget.json` from the target workspace on disk.
///
/// Never reads policy from `writes`, preventing a candidate patch from raising its own ceilings.
/// Returns `Ok(())` silently when `scripts/file_budget.json` does not exist in `workspace_root`.
pub fn validate_candidate_writes(
    workspace_root: &Path,
    writes: &[(String, Vec<u8>)],
) -> Result<(), PoolError> {
    let policy_path = workspace_root.join(FILE_BUDGET_REL_PATH);
    let raw = match fs::read(&policy_path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(PoolError::Worktree(format!(
                "cannot read `{FILE_BUDGET_REL_PATH}` from target workspace: {err}"
            )));
        }
    };
    let config: FileBudgetConfig = serde_json::from_slice(&raw).map_err(|err| {
        PoolError::Worktree(format!(
            "invalid `{FILE_BUDGET_REL_PATH}` in target workspace: {err}"
        ))
    })?;

    let mut violations = Vec::new();
    for (rel_path, bytes) in writes {
        let norm = normalize_rel_path(rel_path);
        if !is_scoped_rs_path(&norm, &config.scan_roots) {
            continue;
        }
        let file_name = norm.rsplit('/').next().unwrap_or("");
        if config
            .forbidden_filenames
            .iter()
            .any(|bad| bad.eq_ignore_ascii_case(file_name))
        {
            violations.push(format!(
                "`{norm}` uses forbidden generic filename `{file_name}`"
            ));
        }
        let source = String::from_utf8_lossy(bytes);
        let (prod_lines, inline_test_lines) = count_rs_lines(&source);
        let prod_limit = config
            .prod_line_ceilings
            .get(&norm)
            .copied()
            .unwrap_or(config.limits.prod_hard_lines);
        if prod_lines > prod_limit {
            violations.push(format!(
                "`{norm}` has {prod_lines} prod lines (limit: {prod_limit})"
            ));
        }
        let test_limit = config
            .inline_test_ceilings
            .get(&norm)
            .copied()
            .unwrap_or(config.limits.inline_test_hard_lines);
        if inline_test_lines > test_limit {
            violations.push(format!(
                "`{norm}` has {inline_test_lines} inline test lines (limit: {test_limit})"
            ));
        }
    }

    if !violations.is_empty() {
        return Err(PoolError::Worktree(format!(
            "file budget guard rejected candidate writes ({} violation(s)):\n- {}\n\
             Hint: split oversized production code into cohesive submodules with domain-specific \
             names, or move large test suites to crate-level `tests/` integration files.",
            violations.len(),
            violations.join("\n- ")
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_cfg_test_mod_decl_is_not_inline_test() {
        let src = "pub fn a() {}\n\n#[cfg(test)]\nmod tests;\n";
        assert_eq!(count_rs_lines(src), (4, 0));
    }

    #[test]
    fn inline_test_block_and_pub_crate_vis_counted() {
        let src = "\
pub fn prod() -> usize {
    1
}

#[cfg(test)]
// keep pending across comments and attributes
#[allow(dead_code)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn works() {
        assert_eq!(prod(), 1);
    }
}
";
        assert_eq!(count_rs_lines(src), (4, 11));
    }

    #[test]
    fn braces_in_strings_raw_strings_comments_and_chars_ignored() {
        let src = r###"pub fn tricky<'a>(s: &'a str) -> char {
    let _a = "{{{ \" }";
    let _b = r#"not a brace } } }"#;
    let _c = br##"bytes } "# "##;
    let _d = cr#"cstr }"#;
    let _e = b"byte { \" }";
    let _f = '}';
    let _g = '\'';
    let _h = '\\';
    let _i = b'}';
    // line comment with }}}}
    /* nested /* block } */ comment } */
    let _ = s;
    '{'
}

#[cfg(test)]
mod tests {
    #[test]
    fn braces_inside_test() {
        let _s = "}}}";
        let _r = r#"}"#;
        let _c = '}';
        /* /* } */ } */
    }
}
"###;
        assert_eq!(count_rs_lines(src), (16, 10));
    }

    #[test]
    fn lifetimes_and_labels_do_not_desync_lexer() {
        let src = "\
pub fn with_lifetimes<'a, 'b>(x: &'a str, y: &'b str) -> &'a str {
    'outer: loop {
        if !x.is_empty() || !y.is_empty() {
            break 'outer x;
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn ok() {}
}
";
        assert_eq!(count_rs_lines(src), (8, 5));
    }
}
