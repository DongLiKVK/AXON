//! Pure-Rust symbol context packer for writer dispatches (`contextSymbols`).

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::index::{FileIndex, RepoIndex, SymbolDef};
use crate::packer::{ContextMode, pack_context};

pub const DEFAULT_CONTEXT_BUDGET_BYTES: usize = 16 * 1024;
const MIN_CONTEXT_BUDGET_BYTES: usize = 256;
const MAX_CONTEXT_BUDGET_BYTES: usize = 64 * 1024;
const MAX_SCANNED_RS_FILES: usize = 400;
const MAX_SINGLE_FILE_BYTES: u64 = 512 * 1024;
const MAX_CALLERS_PER_SYMBOL: usize = 6;
const MAX_TESTS_PER_SYMBOL: usize = 2;
const MAX_TEST_SNIPPET_LINES: usize = 40;
const MAX_DEF_SNIPPET_BYTES: usize = 4096;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolPackResult {
    pub text: String,
    pub bytes: usize,
    pub matched_symbols: Vec<String>,
    pub missing_symbols: Vec<String>,
    pub caller_count: usize,
    pub test_example_count: usize,
    pub truncated: bool,
    pub redaction_hits: usize,
}

#[derive(Debug, Clone)]
struct ParsedSymbolQuery {
    raw: String,
    ident: String,
    path_hint: Option<String>,
}

pub fn pack_rust_symbols(
    repo_root: &Path,
    owned_files: &[String],
    context_symbols: &[String],
    max_bytes: usize,
) -> SymbolPackResult {
    let queries = normalize_queries(context_symbols);
    if queries.is_empty() {
        return SymbolPackResult::default();
    }
    let effective_budget = clamp_budget(max_bytes);
    let files = collect_candidate_rs_files(repo_root, owned_files);
    let index = build_repo_index(repo_root, &files);

    let mut matched = Vec::new();
    let mut missing = Vec::new();
    let mut def_sections = Vec::new();
    let mut caller_sections = Vec::new();
    let mut test_sections = Vec::new();
    let mut caller_count = 0usize;
    let mut test_example_count = 0usize;

    for q in &queries {
        let Some((file, sym_name)) = find_best_definition(&index, q, owned_files) else {
            missing.push(q.raw.clone());
            continue;
        };
        matched.push(format!("{file}::{sym_name}"));
        let fi = &index.files[&file];
        let sym = &fi.symbols[&sym_name];
        def_sections.push(format_definition_section(&index, fi, sym));
        let callers = collect_caller_signatures(&index, &file, &sym_name, &q.ident);
        caller_count += callers.len();
        caller_sections.extend(callers);
        let tests = collect_minimal_tests(&index, &file, &q.ident, owned_files);
        test_example_count += tests.len();
        test_sections.extend(tests);
    }

    let (text, truncated, redaction_hits) = assemble_within_budget(
        &def_sections,
        &caller_sections,
        &test_sections,
        &missing,
        effective_budget,
    );
    let bytes = text.len();
    SymbolPackResult {
        text,
        bytes,
        matched_symbols: matched,
        missing_symbols: missing,
        caller_count,
        test_example_count,
        truncated,
        redaction_hits,
    }
}

fn clamp_budget(max_bytes: usize) -> usize {
    if max_bytes == 0 {
        DEFAULT_CONTEXT_BUDGET_BYTES
    } else {
        max_bytes.clamp(MIN_CONTEXT_BUDGET_BYTES, MAX_CONTEXT_BUDGET_BYTES)
    }
}

fn normalize_queries(raw_symbols: &[String]) -> Vec<ParsedSymbolQuery> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for raw in raw_symbols {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let cleaned = trimmed.replace('\\', "/");
        let (path_hint, ident) = if let Some((left, right)) = cleaned.rsplit_once("::") {
            let id = right.trim();
            if id.is_empty() {
                continue;
            }
            let hint = left.trim().to_ascii_lowercase();
            ((!hint.is_empty()).then_some(hint), id.to_string())
        } else {
            (None, cleaned)
        };
        let key = format!("{}::{}", path_hint.as_deref().unwrap_or(""), ident);
        if seen.insert(key) {
            out.push(ParsedSymbolQuery {
                raw: trimmed.to_string(),
                ident,
                path_hint,
            });
        }
    }
    out
}

fn collect_candidate_rs_files(repo_root: &Path, owned_files: &[String]) -> Vec<String> {
    let owned_set: BTreeSet<String> = owned_files.iter().map(|p| p.replace('\\', "/")).collect();
    let priority_dirs: Vec<String> = owned_set
        .iter()
        .filter_map(|p| p.rsplit_once('/').map(|(d, _)| d.to_string()))
        .collect();
    let priority_crates: Vec<String> = owned_set
        .iter()
        .filter_map(|p| {
            let mut parts = p.split('/');
            let first = parts.next()?;
            let second = parts.next()?;
            matches!(first, "crates" | "axon-client-foundation")
                .then(|| format!("{first}/{second}/"))
        })
        .collect();
    let mut all = Vec::new();
    walk_rs_files(repo_root, repo_root, &mut all);
    all.sort();
    let mut prioritized = Vec::new();
    let mut same_crate = Vec::new();
    let mut rest = Vec::new();
    for rel in all {
        if owned_set.contains(&rel) || priority_dirs.iter().any(|d| rel.starts_with(d)) {
            prioritized.push(rel);
        } else if priority_crates.iter().any(|c| rel.starts_with(c)) {
            same_crate.push(rel);
        } else {
            rest.push(rel);
        }
    }
    prioritized.extend(same_crate);
    prioritized.extend(rest);
    prioritized.truncate(MAX_SCANNED_RS_FILES);
    prioritized
}

fn walk_rs_files(root: &Path, dir: &Path, out: &mut Vec<String>) {
    if out.len() >= MAX_SCANNED_RS_FILES * 4 {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut children: Vec<_> = entries.filter_map(Result::ok).collect();
    children.sort_by_key(|e| e.file_name());
    for entry in children {
        let name = entry.file_name().to_string_lossy().to_string();
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        let path = entry.path();
        if ft.is_dir() {
            if !matches!(
                name.as_str(),
                ".git" | "target" | "node_modules" | ".local" | "__pycache__"
            ) && !name.starts_with('.')
            {
                walk_rs_files(root, &path, out);
            }
        } else if ft.is_file()
            && name.ends_with(".rs")
            && entry
                .metadata()
                .is_ok_and(|m| m.len() <= MAX_SINGLE_FILE_BYTES)
            && let Ok(rel) = path.strip_prefix(root)
        {
            out.push(rel.to_string_lossy().replace('\\', "/"));
        }
    }
}

fn build_repo_index(repo_root: &Path, rel_files: &[String]) -> RepoIndex {
    let mut index = RepoIndex::new();
    for rel in rel_files {
        if let Ok(content) = fs::read_to_string(repo_root.join(rel)) {
            let _ = index.upsert_file(rel, &content);
        }
    }
    index
}

fn is_test_path(rel: &str) -> bool {
    let lower = rel.to_ascii_lowercase();
    lower.contains("/tests/")
        || lower.starts_with("tests/")
        || lower.ends_with("_test.rs")
        || lower.ends_with("_tests.rs")
        || lower.ends_with("/tests.rs")
}

fn find_best_definition(
    index: &RepoIndex,
    query: &ParsedSymbolQuery,
    owned_files: &[String],
) -> Option<(String, String)> {
    let owned_set: BTreeSet<String> = owned_files.iter().map(|p| p.replace('\\', "/")).collect();
    let mut candidates: Vec<(u8, String, String)> = Vec::new();
    for (file, fi) in &index.files {
        let has_hint = query.path_hint.as_ref().is_none_or(|hint| {
            file.to_ascii_lowercase().contains(hint) || fi.raw_source.contains(hint)
        });
        for sym_name in fi.symbols.keys() {
            let exact = sym_name == &query.ident;
            let suffix = !exact && sym_name.ends_with(&format!("::{}", query.ident));
            if !exact && !suffix {
                continue;
            }
            let score = u8::from(is_test_path(file)) * 4
                + u8::from(!exact) * 2
                + u8::from(!owned_set.contains(file))
                + u8::from(!has_hint) * 2;
            candidates.push((score, file.clone(), sym_name.clone()));
        }
    }
    candidates.sort_by(|a, b| (a.0, &a.1, &a.2).cmp(&(b.0, &b.1, &b.2)));
    candidates.into_iter().next().map(|(_, f, s)| (f, s))
}

fn line_range_for_symbol(source: &str, sym: &SymbolDef) -> (usize, usize) {
    let start = sym.byte_start.min(source.len());
    let end = sym.byte_end.min(source.len());
    let start_line = source[..start].bytes().filter(|&b| b == b'\n').count() + 1;
    let span_lines = source[start..end].bytes().filter(|&b| b == b'\n').count();
    (start_line, start_line + span_lines)
}

fn format_definition_section(index: &RepoIndex, fi: &FileIndex, sym: &SymbolDef) -> String {
    let (start_line, end_line) = line_range_for_symbol(&fi.raw_source, sym);
    let raw_slice = pack_context(index, &fi.path, &sym.name, ContextMode::TargetOnly)
        .ok()
        .and_then(|packed| packed.files.get(&fi.path).cloned())
        .unwrap_or_else(|| sym.source_slice.clone());
    let trimmed = truncate_utf8_with_marker(raw_slice.trim_end(), MAX_DEF_SNIPPET_BYTES);
    format!(
        "### Definition: `{}` ({}:{start_line}..{end_line})\n```rust\n{trimmed}\n```",
        sym.name, fi.path
    )
}

fn extract_signature_line(slice: &str) -> String {
    let mut sig = String::new();
    for line in slice.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with("//") || t.starts_with("#[") {
            continue;
        }
        if !sig.is_empty() {
            sig.push(' ');
        }
        if let Some((before, _)) = t.split_once('{') {
            sig.push_str(before.trim());
            break;
        }
        if let Some((before, _)) = t.split_once(';') {
            sig.push_str(before.trim());
            sig.push(';');
            break;
        }
        sig.push_str(t);
        if sig.len() >= 180 {
            break;
        }
    }
    truncate_utf8_with_marker(&sig, 200)
}

fn collect_caller_signatures(
    index: &RepoIndex,
    def_file: &str,
    def_sym: &str,
    ident: &str,
) -> Vec<String> {
    let mut out = Vec::new();
    for (file, fi) in &index.files {
        if is_test_path(file) {
            continue;
        }
        for (sym_name, sym) in &fi.symbols {
            if file == def_file && sym_name == def_sym {
                continue;
            }
            if sym_name == "tests" || sym.source_slice.contains("#[cfg(test)]") {
                continue;
            }
            if !sym.referenced_identifiers.contains(ident) {
                continue;
            }
            let (line, _) = line_range_for_symbol(&fi.raw_source, sym);
            let sig = extract_signature_line(&sym.source_slice);
            if !sig.is_empty() {
                out.push(format!("- `{file}:{line}` `{sig}`"));
            }
            if out.len() >= MAX_CALLERS_PER_SYMBOL {
                return out;
            }
        }
    }
    out
}

fn collect_minimal_tests(
    index: &RepoIndex,
    def_file: &str,
    ident: &str,
    owned_files: &[String],
) -> Vec<String> {
    let crate_prefix = def_file.split('/').take(2).collect::<Vec<_>>().join("/");
    let owned_set: BTreeSet<String> = owned_files.iter().map(|p| p.replace('\\', "/")).collect();
    let mut candidates: Vec<(u8, usize, String, usize, String)> = Vec::new();
    for (file, fi) in &index.files {
        let same_file = file == def_file;
        let same_crate = !crate_prefix.is_empty() && file.starts_with(&crate_prefix);
        if !same_file && !same_crate && !owned_set.contains(file) {
            continue;
        }
        if !is_test_path(file) && !fi.raw_source.contains("#[test]") {
            continue;
        }
        for (line_no, snippet) in extract_matching_test_fns(&fi.raw_source, ident) {
            let prio = if same_file {
                0
            } else if same_crate {
                1
            } else {
                2
            };
            candidates.push((
                prio,
                snippet.lines().count(),
                file.clone(),
                line_no,
                snippet,
            ));
        }
    }
    candidates.sort_by(|a, b| (a.0, a.1, &a.2, a.3).cmp(&(b.0, b.1, &b.2, b.3)));
    candidates
        .into_iter()
        .take(MAX_TESTS_PER_SYMBOL)
        .map(|(_, _, file, line_no, snippet)| {
            format!("### Test Example: `{file}:{line_no}`\n```rust\n{snippet}\n```")
        })
        .collect()
}

fn extract_matching_test_fns(source: &str, ident: &str) -> Vec<(usize, String)> {
    let lines: Vec<&str> = source.lines().collect();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < lines.len() {
        let t = lines[i].trim();
        if t.starts_with("#[test]") || t.starts_with("#[tokio::test") {
            let start = i;
            let mut depth = 0isize;
            let mut seen_open = false;
            let mut end = i;
            while end < lines.len() {
                for ch in lines[end].chars() {
                    if ch == '{' {
                        depth += 1;
                        seen_open = true;
                    } else if ch == '}' {
                        depth -= 1;
                    }
                }
                if seen_open && depth <= 0 {
                    break;
                }
                end += 1;
                if end - start >= MAX_TEST_SNIPPET_LINES {
                    break;
                }
            }
            let end_clamped = end.min(lines.len().saturating_sub(1));
            let snippet = lines[start..=end_clamped].join("\n");
            if contains_ident(&snippet, ident) {
                out.push((start + 1, snippet));
            }
            i = end_clamped + 1;
            continue;
        }
        i += 1;
    }
    out
}

fn contains_ident(haystack: &str, ident: &str) -> bool {
    let bytes = haystack.as_bytes();
    let needle = ident.as_bytes();
    if needle.is_empty() || bytes.len() < needle.len() {
        return false;
    }
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut off = 0usize;
    while let Some(pos) = haystack[off..].find(ident) {
        let abs = off + pos;
        let left_ok = abs == 0 || !is_id(bytes[abs - 1]);
        let right = abs + needle.len();
        let right_ok = right >= bytes.len() || !is_id(bytes[right]);
        if left_ok && right_ok {
            return true;
        }
        off = abs + needle.len();
    }
    false
}

fn assemble_within_budget(
    defs: &[String],
    callers: &[String],
    tests: &[String],
    missing: &[String],
    max_bytes: usize,
) -> (String, bool, usize) {
    let mut sections: Vec<String> = Vec::new();
    sections.extend(defs.iter().cloned());
    if !callers.is_empty() {
        sections.push(format!(
            "### Direct Caller Signatures\n{}",
            callers.join("\n")
        ));
    }
    sections.extend(tests.iter().cloned());
    if !missing.is_empty() {
        sections.push(format!("### Unresolved Symbols\n{}", missing.join(", ")));
    }
    if sections.is_empty() {
        return (String::new(), false, 0);
    }
    let (scrubbed, hits) = scrub_secret_patterns(&sections.join("\n\n"));
    if scrubbed.len() <= max_bytes {
        return (scrubbed, false, hits);
    }
    let marker = "\n...[context truncated to budget]";
    let keep = max_bytes.saturating_sub(marker.len());
    let mut cut = keep.min(scrubbed.len());
    while cut > 0 && !scrubbed.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = scrubbed[..cut].to_string();
    out.push_str(marker);
    if out.len() > max_bytes {
        let mut hard = max_bytes;
        while hard > 0 && !out.is_char_boundary(hard) {
            hard -= 1;
        }
        out.truncate(hard);
    }
    (out, true, hits)
}

fn truncate_utf8_with_marker(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let marker = "\n...[truncated]";
    if max_bytes < marker.len() {
        let mut out = String::with_capacity(max_bytes);
        for (i, c) in s.chars().enumerate() {
            if i >= s.len() { break; }
            let byte_len = c.len_utf8();
            if out.len() + byte_len > max_bytes {
                break;
            }
            out.push(c);
        }
        return out;
    }
    let mut cut = max_bytes.saturating_sub(marker.len()).min(s.len());
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = s[..cut].to_string();
    out.push_str(marker);
    out
}

pub fn scrub_secret_patterns(input: &str) -> (String, usize) {
    let mut hits = 0usize;
    let mut lines_out = Vec::new();
    let mut in_pem = false;
    let pem_begin = ["-----", "BEGIN "].concat();
    let pem_end = ["-----", "END "].concat();
    let pem_kind = ["PRIVATE ", "KEY", "-----"].concat();

    for line in input.lines() {
        if line.contains(&pem_begin) && line.contains(&pem_kind) {
            in_pem = true;
            hits += 1;
            lines_out.push("[REDACTED_PRIVATE_KEY]".to_string());
            continue;
        }
        if in_pem {
            if line.contains(&pem_end) && line.contains(&pem_kind) {
                in_pem = false;
            }
            continue;
        }
        let (clean, line_hits) = scrub_line_tokens(line);
        hits += line_hits;
        lines_out.push(clean);
    }
    let mut result = lines_out.join("\n");
    if input.ends_with('\n') && !result.is_empty() {
        result.push('\n');
    }
    (result, hits)
}

fn scrub_line_tokens(line: &str) -> (String, usize) {
    let rules = [
        (["s", "k", "-"].concat(), 16usize, true),
        (["g", "h", "p", "_"].concat(), 20usize, false),
        (["A", "K", "I", "A"].concat(), 16usize, false),
        (["A", "I", "z", "a"].concat(), 20usize, true),
        (["md", "cg1", "."].concat(), 10usize, true),
        (["t", "k", "_"].concat(), 12usize, true),
    ];
    let (mut cur, mut hits) = scrub_auth_scheme(line);
    for (prefix, min_tail, allow_dash_dot) in rules {
        let (next, h) = redact_prefixed_token(&cur, &prefix, min_tail, allow_dash_dot);
        cur = next;
        hits += h;
    }
    (cur, hits)
}

fn scrub_auth_scheme(line: &str) -> (String, usize) {
    let needle = ["bea", "rer "].concat();
    let lower = line.to_ascii_lowercase();
    let mut out = String::with_capacity(line.len());
    let mut pos = 0usize;
    let mut hits = 0usize;
    while let Some(rel) = lower[pos..].find(&needle) {
        let start = pos + rel;
        let tok_start = start + needle.len();
        let tok_end = line[tok_start..]
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
            .map_or(line.len(), |i| tok_start + i);
        if tok_end - tok_start >= 16 {
            out.push_str(&line[pos..tok_start]);
            out.push_str("[REDACTED]");
            pos = tok_end;
            hits += 1;
        } else {
            out.push_str(&line[pos..tok_start]);
            pos = tok_start;
        }
    }
    out.push_str(&line[pos..]);
    (out, hits)
}

fn redact_prefixed_token(
    line: &str,
    prefix: &str,
    min_tail: usize,
    allow_dash_dot: bool,
) -> (String, usize) {
    let mut out = String::with_capacity(line.len());
    let mut pos = 0usize;
    let mut hits = 0usize;
    while let Some(rel) = line[pos..].find(prefix) {
        let start = pos + rel;
        let tail_start = start + prefix.len();
        let left_ok = start == 0
            || !line[..start]
                .chars()
                .next_back()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
        let tail_end = line[tail_start..]
            .find(|c: char| {
                !(c.is_ascii_alphanumeric()
                    || c == '_'
                    || (allow_dash_dot && matches!(c, '-' | '.')))
            })
            .map_or(line.len(), |i| tail_start + i);
        if left_ok && tail_end - tail_start >= min_tail {
            out.push_str(&line[pos..start]);
            out.push_str("[REDACTED]");
            pos = tail_end;
            hits += 1;
        } else {
            out.push_str(&line[pos..tail_start]);
            pos = tail_start;
        }
    }
    out.push_str(&line[pos..]);
    (out, hits)
}

#[cfg(test)]
mod r9_public_reg {
    use super::*;
    #[test]
    fn truncate_utf8_with_marker_enforces_small_max_bytes_budget() {
        let s1 = truncate_utf8_with_marker("hello world 1234567890", 8);
        assert!(s1.len() <= 8);
        assert_eq!(truncate_utf8_with_marker("中文超长内容测试", 0), "");
        assert_eq!(truncate_utf8_with_marker("short", 5), "short");
        let s4 = truncate_utf8_with_marker("hello world 1234567890abcdef", 20);
        assert!(s4.len() <= 20 && s4.ends_with("\n...[truncated]"));
    }
}
