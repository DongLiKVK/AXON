//! Pre-apply file-budget and referee-protection guard for isolated Git worktrees.
//!
//! Enforces `scripts/file_budget.json` rules (forbidden generic filenames, production line
//! budgets/ratchet ceilings, inline `#[cfg(test)]` module budgets, and production function
//! length budgets) and unified referee read-only protection against candidate writes before
//! any file is mutated in the target workspace.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use serde::Deserialize;

use axon_pool_transport::PoolError;

/// Repository-relative path to the file-budget policy configuration.
pub const FILE_BUDGET_REL_PATH: &str = "scripts/file_budget.json";

/// Exact repository-relative paths physically protected in controlled evolution mode.
pub const PROTECTED_REFEREE_PATHS: &[&str] = &[
    "crates/axon-pool/src/file_budget.rs",
    "crates/axon-pool/src/test_guard.rs",
    "crates/axon-pool-worktree/src/file_budget.rs",
    "crates/axon-pool-worktree/src/test_guard.rs",
    "crates/axon-core/src/kani_proofs.rs",
    "crates/axon-store/tests/protocol_model_check.rs",
    "scripts/check_code_health.py",
    "scripts/file_budget.json",
    "scripts/module_manifest.json",
    "scripts/evolution/select.mjs",
    "scripts/self-repair/trial.mjs",
];

/// Directory prefixes physically protected in controlled evolution mode.
pub const PROTECTED_REFEREE_PREFIXES: &[&str] = &[
    "scripts/self-repair/hidden/",
    "tests/hidden/",
    ".local/hidden-tests/",
];

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
struct FileBudgetLimits {
    fn_hard_lines: usize,
    inline_test_hard_lines: usize,
    prod_hard_lines: usize,
    prod_warn_lines: usize,
}

impl Default for FileBudgetLimits {
    fn default() -> Self {
        Self {
            fn_hard_lines: 120,
            inline_test_hard_lines: 300,
            prod_hard_lines: 1200,
            prod_warn_lines: 800,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
struct LongFnBudget {
    count: usize,
    max_lines: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
struct FileBudgetConfig {
    limits: FileBudgetLimits,
    scan_roots: Vec<String>,
    forbidden_filenames: Vec<String>,
    prod_line_ceilings: BTreeMap<String, usize>,
    inline_test_ceilings: BTreeMap<String, usize>,
    long_fn_budgets: BTreeMap<String, LongFnBudget>,
}

impl Default for FileBudgetConfig {
    fn default() -> Self {
        Self {
            limits: FileBudgetLimits::default(),
            scan_roots: vec!["crates".into(), "axon-client-foundation".into()],
            forbidden_filenames: Vec::new(),
            prod_line_ceilings: BTreeMap::new(),
            inline_test_ceilings: BTreeMap::new(),
            long_fn_budgets: BTreeMap::new(),
        }
    }
}

/// Metadata for a production function exceeding `fn_hard_lines`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LongFnInfo {
    pub name: String,
    pub start_line: usize,
    pub end_line: usize,
    pub lines: usize,
}

/// Pre-write budget warning hint for an owned production `.rs` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileBudgetHint {
    pub path: String,
    pub prod_lines: usize,
    pub ceiling: usize,
    pub headroom: isize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LexedLine {
    code: String,
    depth_before: usize,
    depth_after: usize,
    in_multiline_before: bool,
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

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn push_spaces(out: &mut String, count: usize) {
    for _ in 0..count {
        out.push(' ');
    }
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
        return None;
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

fn lex_normal_step(
    line: &str,
    i: usize,
    state: &mut LexerState,
    brace_depth: &mut usize,
    out: &mut String,
) -> usize {
    let bytes = line.as_bytes();
    let len = bytes.len();
    if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'/' {
        push_spaces(out, len - i);
        return len;
    }
    if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
        *state = LexerState::BlockComment(1);
        out.push_str("  ");
        return i + 2;
    }
    if let Some((next_i, hashes)) = try_raw_string_start(bytes, i) {
        *state = LexerState::RawString(hashes);
        push_spaces(out, next_i - i);
        return next_i;
    }
    if matches!(bytes[i], b'b' | b'c')
        && bytes.get(i + 1) == Some(&b'"')
        && (i == 0 || !is_ident_continue(bytes[i - 1]))
    {
        *state = LexerState::String;
        out.push_str("  ");
        return i + 2;
    }
    if bytes[i] == b'"' {
        *state = LexerState::String;
        out.push(' ');
        return i + 1;
    }
    if bytes[i] == b'b'
        && bytes.get(i + 1) == Some(&b'\'')
        && (i == 0 || !is_ident_continue(bytes[i - 1]))
        && let Some(next_i) = try_char_literal_end(line, i + 1)
    {
        push_spaces(out, next_i - i);
        return next_i;
    }
    if bytes[i] == b'\''
        && let Some(next_i) = try_char_literal_end(line, i)
    {
        push_spaces(out, next_i - i);
        return next_i;
    }
    if bytes[i] == b'{' {
        *brace_depth += 1;
        out.push('{');
        return i + 1;
    }
    if bytes[i] == b'}' {
        *brace_depth = brace_depth.saturating_sub(1);
        out.push('}');
        return i + 1;
    }
    if bytes[i].is_ascii() {
        out.push(bytes[i] as char);
        i + 1
    } else {
        let ch = line[i..].chars().next().unwrap();
        out.push(ch);
        i + ch.len_utf8()
    }
}

fn lex_rust_line(line: &str, state: &mut LexerState, brace_depth: &mut usize) -> LexedLine {
    let depth_before = *brace_depth;
    let in_multiline_before = *state != LexerState::Normal;
    let bytes = line.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0;

    while i < len {
        match *state {
            LexerState::BlockComment(ref mut depth) => {
                if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    *depth += 1;
                    out.push_str("  ");
                    i += 2;
                } else if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    *depth -= 1;
                    out.push_str("  ");
                    i += 2;
                    if *depth == 0 {
                        *state = LexerState::Normal;
                    }
                } else {
                    out.push(' ');
                    i += 1;
                }
            }
            LexerState::String => {
                if bytes[i] == b'\\' && i + 1 < len {
                    out.push_str("  ");
                    i += 2;
                } else if bytes[i] == b'"' {
                    *state = LexerState::Normal;
                    out.push(' ');
                    i += 1;
                } else {
                    out.push(' ');
                    i += 1;
                }
            }
            LexerState::RawString(hashes) => {
                if bytes[i] == b'"'
                    && i + hashes < len
                    && bytes[i + 1..=i + hashes].iter().all(|&b| b == b'#')
                {
                    *state = LexerState::Normal;
                    push_spaces(&mut out, 1 + hashes);
                    i += 1 + hashes;
                } else {
                    out.push(' ');
                    i += 1;
                }
            }
            LexerState::Normal => {
                i = lex_normal_step(line, i, state, brace_depth, &mut out);
            }
        }
    }

    LexedLine {
        code: out,
        depth_before,
        depth_after: *brace_depth,
        in_multiline_before,
    }
}

fn lex_rust_lines(source: &str) -> Vec<LexedLine> {
    let mut state = LexerState::Normal;
    let mut brace_depth = 0usize;
    source
        .lines()
        .map(|line| lex_rust_line(line, &mut state, &mut brace_depth))
        .collect()
}

fn contains_cfg_test_attr(mut s: &str) -> bool {
    while let Some(start) = s.find("#[") {
        let rest = &s[start + 2..];
        let Some(end) = rest.find(']') else {
            break;
        };
        let inner = &rest[..end];
        let bytes = inner.as_bytes();
        let mut idx = 0;
        while idx + 3 <= bytes.len() {
            if &bytes[idx..idx + 3] == b"cfg"
                && (idx == 0 || !is_ident_continue(bytes[idx - 1]))
                && let Some(after_lparen) = inner[idx + 3..].trim_start().strip_prefix('(')
                && let Some(after_test) = after_lparen.trim_start().strip_prefix("test")
                && after_test.trim_start().starts_with(')')
            {
                return true;
            }
            idx += 1;
        }
        s = &rest[end + 1..];
    }
    false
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
    if ident_len == 0 || !is_ident_start(rest.as_bytes()[0]) {
        return false;
    }
    rest[ident_len..].trim_start().starts_with('{')
}

fn detect_inline_test_blocks(lexed: &[LexedLine]) -> Vec<(usize, usize)> {
    let mut blocks = Vec::new();
    let mut pending_cfg_test = false;
    let mut attr_start_line = 0usize;
    let mut in_test_block = false;
    let mut test_block_start = 0usize;

    for (idx, item) in lexed.iter().enumerate() {
        if in_test_block {
            if item.depth_after == 0 {
                blocks.push((test_block_start, idx));
                in_test_block = false;
            }
            continue;
        }
        if item.depth_before != 0 || item.in_multiline_before {
            pending_cfg_test = false;
            continue;
        }
        let stripped = item.code.trim();
        if pending_cfg_test {
            if stripped.is_empty() {
                continue;
            }
            if is_inline_mod_start(stripped) {
                pending_cfg_test = false;
                if item.depth_after == 0 {
                    blocks.push((attr_start_line, idx));
                } else {
                    in_test_block = true;
                    test_block_start = attr_start_line;
                }
                continue;
            }
            if stripped.starts_with("#[") {
                let rem = strip_leading_attrs(stripped).trim();
                if rem.is_empty() {
                    continue;
                }
                if is_inline_mod_start(rem) {
                    pending_cfg_test = false;
                    if item.depth_after == 0 {
                        blocks.push((attr_start_line, idx));
                    } else {
                        in_test_block = true;
                        test_block_start = attr_start_line;
                    }
                    continue;
                }
            }
            pending_cfg_test = false;
        }
        if stripped.starts_with("#[") && contains_cfg_test_attr(stripped) {
            attr_start_line = idx;
            let rem = strip_leading_attrs(stripped).trim();
            if rem.is_empty() {
                pending_cfg_test = true;
            } else if is_inline_mod_start(rem) {
                if item.depth_after == 0 {
                    blocks.push((attr_start_line, idx));
                } else {
                    in_test_block = true;
                    test_block_start = attr_start_line;
                }
            }
        }
    }

    if in_test_block && !lexed.is_empty() {
        blocks.push((test_block_start, lexed.len() - 1));
    }
    blocks
}

/// Split a Rust source file into `(prod_lines, inline_test_lines)`.
///
/// Counts total lines via `.lines().count()` and detects top-level inline `#[cfg(test)]`
/// `mod <ident> { ... }` blocks using a string/comment-aware brace lexer.
pub fn count_rs_lines(source: &str) -> (usize, usize) {
    let lexed = lex_rust_lines(source);
    let total_lines = lexed.len();
    let inline_blocks = detect_inline_test_blocks(&lexed);
    let inline_test_lines: usize = inline_blocks.iter().map(|(s, e)| e - s + 1).sum();
    let prod_lines = total_lines.saturating_sub(inline_test_lines);
    (prod_lines, inline_test_lines)
}

fn find_fn_body_close(bytes: &[u8], mut pos: usize) -> Option<usize> {
    let n = bytes.len();
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut body_open = None;

    while pos < n {
        match bytes[pos] {
            b'(' => paren_depth += 1,
            b')' => paren_depth = paren_depth.saturating_sub(1),
            b'[' => bracket_depth += 1,
            b']' => bracket_depth = bracket_depth.saturating_sub(1),
            b';' if paren_depth == 0 && bracket_depth == 0 => return None,
            b'{' if paren_depth == 0 && bracket_depth == 0 => {
                body_open = Some(pos);
                break;
            }
            _ => {}
        }
        pos += 1;
    }

    let open = body_open?;
    let mut brace_depth = 1usize;
    pos = open + 1;
    while pos < n {
        match bytes[pos] {
            b'{' => brace_depth += 1,
            b'}' => {
                brace_depth -= 1;
                if brace_depth == 0 {
                    return Some(pos);
                }
            }
            _ => {}
        }
        pos += 1;
    }
    None
}

/// Detect production functions whose body spans more than `fn_hard_lines` lines.
///
/// Inline `#[cfg(test)] mod <ident> { ... }` blocks are masked out before scanning.
pub fn detect_long_prod_functions(source: &str, fn_hard_lines: usize) -> Vec<LongFnInfo> {
    let lexed = lex_rust_lines(source);
    let inline_blocks = detect_inline_test_blocks(&lexed);
    let mut is_test_line = vec![false; lexed.len()];
    for (start, end) in inline_blocks {
        for slot in &mut is_test_line[start..=end] {
            *slot = true;
        }
    }

    let mut joined = String::new();
    let mut line_starts = Vec::with_capacity(lexed.len());
    for (idx, item) in lexed.iter().enumerate() {
        if idx > 0 {
            joined.push('\n');
        }
        line_starts.push(joined.len());
        if !is_test_line[idx] {
            joined.push_str(&item.code);
        }
    }

    let bytes = joined.as_bytes();
    let n = bytes.len();
    let mut long_fns = Vec::new();
    let mut i = 0;

    while i + 2 < n {
        if bytes[i] == b'f'
            && bytes[i + 1] == b'n'
            && (i == 0 || !(is_ident_continue(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b':')))
        {
            let mut j = i + 2;
            while j < n && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j > i + 2 && j < n && is_ident_start(bytes[j]) {
                let name_start = j;
                while j < n && is_ident_continue(bytes[j]) {
                    j += 1;
                }
                let name_end = j;
                if let Some(body_close) = find_fn_body_close(bytes, name_end) {
                    let start_line = line_starts.partition_point(|&start| start <= i);
                    let end_line = line_starts.partition_point(|&start| start <= body_close);
                    let lines = end_line - start_line + 1;
                    if lines > fn_hard_lines {
                        long_fns.push(LongFnInfo {
                            name: joined[name_start..name_end].to_string(),
                            start_line,
                            end_line,
                            lines,
                        });
                    }
                }
                i = name_end;
                continue;
            }
        }
        i += 1;
    }

    long_fns
}

/// Returns `true` if `rel_path` targets a physically protected referee/verifier/hidden path.
pub fn is_referee_protected_path(rel_path: &str) -> bool {
    let mut norm = rel_path.replace('\\', "/");
    loop {
        if let Some(rest) = norm.strip_prefix("./") {
            norm = rest.to_string();
        } else if let Some(rest) = norm.strip_prefix('/') {
            norm = rest.to_string();
        } else {
            break;
        }
    }
    let lower = norm.to_ascii_lowercase();
    if PROTECTED_REFEREE_PATHS.iter().any(|&p| p == lower) {
        return true;
    }
    if PROTECTED_REFEREE_PREFIXES
        .iter()
        .any(|&prefix| lower.starts_with(prefix))
    {
        return true;
    }
    if lower.starts_with("verification/") && lower.ends_with(".lean") {
        return true;
    }
    lower.contains("/hidden_tests/")
        || lower.starts_with("hidden_tests/")
        || lower.contains("_hidden_test")
        || lower.contains("hidden_eval")
}

/// Reject any write targeting a protected referee, verifier, budget, or hidden-test path.
pub fn validate_referee_protection(paths: &[String]) -> Result<(), PoolError> {
    let protected: Vec<String> = paths
        .iter()
        .filter(|path| is_referee_protected_path(path))
        .cloned()
        .collect();
    if !protected.is_empty() {
        return Err(PoolError::Worktree(format!(
            "referee protection guard rejected protected path(s) ({} violation(s)):\n- {}\n\
             Hint: referee, verifier, budget, and hidden-test files are physically read-only \
             in controlled evolution mode.",
            protected.len(),
            protected.join("\n- ")
        )));
    }
    Ok(())
}

/// Returns `true` when `AXON_EVOLUTION_MODE` or `AXON_REFEREE_LOCK` enables referee locking.
pub fn is_controlled_evolution_mode() -> bool {
    fn env_flag_enabled(key: &str) -> bool {
        std::env::var(key)
            .ok()
            .map(|val| {
                matches!(
                    val.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes"
                )
            })
            .unwrap_or(false)
    }
    env_flag_enabled("AXON_EVOLUTION_MODE") || env_flag_enabled("AXON_REFEREE_LOCK")
}

fn check_scoped_rs_write(
    norm: &str,
    bytes: &[u8],
    config: &FileBudgetConfig,
    violations: &mut Vec<String>,
) {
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
        .get(norm)
        .copied()
        .unwrap_or(config.limits.prod_hard_lines);
    if prod_lines > prod_limit {
        violations.push(format!(
            "`{norm}` has {prod_lines} prod lines (limit: {prod_limit})"
        ));
    }

    let test_limit = config
        .inline_test_ceilings
        .get(norm)
        .copied()
        .unwrap_or(config.limits.inline_test_hard_lines);
    if inline_test_lines > test_limit {
        violations.push(format!(
            "`{norm}` has {inline_test_lines} inline test lines (limit: {test_limit})"
        ));
    }

    let long_fns = detect_long_prod_functions(&source, config.limits.fn_hard_lines);
    let budget = config
        .long_fn_budgets
        .get(norm)
        .copied()
        .unwrap_or_default();
    let actual_count = long_fns.len();
    let actual_max = long_fns.iter().map(|f| f.lines).max().unwrap_or(0);
    if actual_count > budget.count || actual_max > budget.max_lines {
        let offending: Vec<String> = long_fns
            .iter()
            .map(|f| format!("{}({}L@L{})", f.name, f.lines, f.start_line))
            .collect();
        violations.push(format!(
            "`{norm}` has {actual_count} long prod fn(s) (max {actual_max}L; budget count={}, max_lines={}): {}",
            budget.count,
            budget.max_lines,
            offending.join(", ")
        ));
    }
}

/// Validate candidate writes with explicit referee-lock enforcement mode.
///
/// When `enforce_referee_lock` is `true`, referee protection runs first across ALL paths in
/// `writes` before checking whether `scripts/file_budget.json` exists or filtering to `.rs`.
pub fn validate_candidate_writes_with_mode(
    workspace_root: &Path,
    writes: &[(String, Vec<u8>)],
    enforce_referee_lock: bool,
) -> Result<(), PoolError> {
    if enforce_referee_lock {
        let all_paths: Vec<String> = writes.iter().map(|(p, _)| p.clone()).collect();
        validate_referee_protection(&all_paths)?;
    }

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
        check_scoped_rs_write(&norm, bytes, &config, &mut violations);
    }

    if !violations.is_empty() {
        return Err(PoolError::Worktree(format!(
            "file budget guard rejected candidate writes ({} violation(s)):\n- {}\n\
             Hint: split oversized production code or long functions into cohesive submodules \
             with domain-specific names, or move large test suites to crate-level `tests/` files.",
            violations.len(),
            violations.join("\n- ")
        )));
    }
    Ok(())
}

/// Validate candidate writes against `scripts/file_budget.json` from the target workspace on disk.
///
/// Delegates to [`validate_candidate_writes_with_mode`] using [`is_controlled_evolution_mode`].
pub fn validate_candidate_writes(
    workspace_root: &Path,
    writes: &[(String, Vec<u8>)],
) -> Result<(), PoolError> {
    validate_candidate_writes_with_mode(workspace_root, writes, is_controlled_evolution_mode())
}

/// Inspect existing owned `.rs` files in `workspace_root` that meet or exceed `prod_warn_lines`.
pub fn inspect_owned_file_budgets(
    workspace_root: &Path,
    owned_files: &[String],
) -> Vec<FileBudgetHint> {
    let config = fs::read(workspace_root.join(FILE_BUDGET_REL_PATH))
        .ok()
        .and_then(|raw| serde_json::from_slice::<FileBudgetConfig>(&raw).ok())
        .unwrap_or_default();

    let mut hints = BTreeMap::new();
    for raw_path in owned_files {
        let norm = normalize_rel_path(raw_path);
        if !is_scoped_rs_path(&norm, &config.scan_roots) || hints.contains_key(&norm) {
            continue;
        }
        let full_path = workspace_root.join(&norm);
        if !fs::metadata(&full_path)
            .map(|m| m.is_file())
            .unwrap_or(false)
        {
            continue;
        }
        let Ok(source) = fs::read_to_string(&full_path) else {
            continue;
        };
        let (prod_lines, _) = count_rs_lines(&source);
        if prod_lines >= config.limits.prod_warn_lines {
            let ceiling = config
                .prod_line_ceilings
                .get(&norm)
                .copied()
                .unwrap_or(config.limits.prod_hard_lines);
            let headroom = ceiling as isize - prod_lines as isize;
            hints.insert(
                norm.clone(),
                FileBudgetHint {
                    path: norm,
                    prod_lines,
                    ceiling,
                    headroom,
                },
            );
        }
    }
    hints.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_long_fn(name: &str, body_lines: usize) -> String {
        let mut s = format!("pub fn {name}() -> usize {{\n");
        for i in 0..body_lines {
            s.push_str(&format!("    let _x{i} = {i};\n"));
        }
        s.push_str("    0\n}\n");
        s
    }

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

    #[test]
    fn detect_long_prod_functions_ignores_tests_decls_and_strings() {
        let mut src = String::from("pub trait Foo {\n    fn trait_decl(&self);\n}\n");
        src.push_str("pub fn fake_in_str() { let _ = \"fn not_a_fn() { }\" ; }\n");
        src.push_str(&make_long_fn("big_prod", 10));
        src.push_str("#[cfg(test)]\nmod tests {\n");
        src.push_str(&make_long_fn("big_test", 15));
        src.push_str("}\n");

        let found = detect_long_prod_functions(&src, 10);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].name, "big_prod");
        assert_eq!(found[0].start_line, 5);
        assert_eq!(found[0].end_line, 17);
        assert_eq!(found[0].lines, 13);
    }

    #[test]
    fn referee_protection_matches_normalized_paths_and_patterns() {
        assert!(is_referee_protected_path(
            "./crates\\axon-pool\\src\\file_budget.rs"
        ));
        assert!(is_referee_protected_path("/Scripts/Check_Code_Health.PY"));
        assert!(is_referee_protected_path(
            "scripts/self-repair/hidden/eval.mjs"
        ));
        assert!(is_referee_protected_path("verification/Proof.lean"));
        assert!(is_referee_protected_path("foo/hidden_tests/bar.rs"));
        assert!(is_referee_protected_path("hidden_tests/bar.rs"));
        assert!(is_referee_protected_path("crates/x/foo_hidden_test.rs"));
        assert!(is_referee_protected_path("scripts/hidden_eval_runner.py"));
        assert!(!is_referee_protected_path("crates/axon-pool/src/lib.rs"));
    }

    #[test]
    fn validate_with_mode_blocks_referee_even_without_budget_file() {
        let dir = std::env::temp_dir().join(format!("axon_fb_ref_{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);
        let writes = vec![("scripts/check_code_health.py".into(), b"pass\n".to_vec())];
        let err = validate_candidate_writes_with_mode(&dir, &writes, true).unwrap_err();
        assert!(err.to_string().contains("referee protection guard"));
        assert!(validate_candidate_writes_with_mode(&dir, &writes, false).is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn validate_enforces_long_fn_budget_and_inspect_hints() {
        let dir = std::env::temp_dir().join(format!("axon_fb_budget_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("scripts")).unwrap();
        fs::create_dir_all(dir.join("crates/demo/src")).unwrap();
        let cfg = r#"{
            "limits": {"fn_hard_lines": 5, "inline_test_hard_lines": 50, "prod_hard_lines": 30, "prod_warn_lines": 10},
            "scan_roots": ["crates"],
            "prod_line_ceilings": {"crates/demo/src/a.rs": 25},
            "long_fn_budgets": {}
        }"#;
        fs::write(dir.join("scripts/file_budget.json"), cfg).unwrap();
        let long_src = make_long_fn("too_long", 12);
        fs::write(dir.join("crates/demo/src/a.rs"), &long_src).unwrap();

        let writes = vec![("crates/demo/src/a.rs".into(), long_src.into_bytes())];
        let err = validate_candidate_writes_with_mode(&dir, &writes, false).unwrap_err();
        assert!(err.to_string().contains("too_long(15L@L1)"));

        let hints = inspect_owned_file_budgets(
            &dir,
            &[
                "./crates\\demo\\src\\a.rs".into(),
                "crates/demo/src/a.rs".into(),
                "crates/demo/src/missing.rs".into(),
            ],
        );
        assert_eq!(
            hints,
            vec![FileBudgetHint {
                path: "crates/demo/src/a.rs".into(),
                prod_lines: 15,
                ceiling: 25,
                headroom: 10,
            }]
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
