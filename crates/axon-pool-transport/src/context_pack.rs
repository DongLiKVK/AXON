//! Bounded context packing helpers for daemon-driven prompts.

use std::collections::BTreeSet;
use std::fmt;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use axon_security::l0_redact::redact_text_lossless;

pub const DEFAULT_CONTEXT_BUDGET_BYTES: usize = 16 * 1024;
pub const MAX_REFERENCE_FILES_PACK: usize = 32;

const MAX_REFERENCE_SOURCE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_REFERENCE_OUTPUT_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceFileSpec {
    pub path: String,
    pub line_range: Option<(usize, usize)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlicedReferenceContent {
    pub actual_range: Option<(usize, usize)>,
    pub total_lines: usize,
    pub clamped: bool,
    pub numbered_body: String,
}

pub type ContextPackFn = Arc<dyn Fn(&Path, &[String], &[String], usize) -> String + Send + Sync>;

pub type OutputFoldFn = Arc<dyn Fn(&str, Option<&str>) -> String + Send + Sync>;

#[derive(Default, Clone)]
pub struct DaemonHooks {
    pub context_packer: Option<ContextPackFn>,
    pub output_folder: Option<OutputFoldFn>,
}

impl fmt::Debug for DaemonHooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DaemonHooks")
            .field("has_context_packer", &self.context_packer.is_some())
            .field("has_output_folder", &self.output_folder.is_some())
            .finish()
    }
}

const MAX_SCAN_FILES: usize = 300;
const MAX_FILE_BYTES: u64 = 512 * 1024;
const MAX_DEF_LINES: usize = 60;
const MAX_CALLERS: usize = 6;
const MAX_TEST_EXAMPLES: usize = 2;
const MAX_TEST_LINES: usize = 16;
const MAX_OWNED_FILES_LISTED: usize = 50;
const MAX_CALLER_CHARS: usize = 120;
const SKIP_DIRS: [&str; 4] = [".git", "target", "node_modules", ".local"];
const DEF_KEYWORDS: &[&str] = &[
    "fn", "struct", "enum", "trait", "type", "const", "static", "mod",
];

#[derive(Default)]
struct SymbolHits {
    definition: Option<(String, Vec<String>)>,
    callers: Vec<String>,
    tests: Vec<String>,
}

impl SymbolHits {
    fn is_complete(&self) -> bool {
        self.definition.is_some()
            && self.callers.len() >= MAX_CALLERS
            && self.tests.len() >= MAX_TEST_EXAMPLES
    }
}

pub fn clamp_context_budget_bytes(max_bytes: usize) -> usize {
    if max_bytes == 0 {
        DEFAULT_CONTEXT_BUDGET_BYTES
    } else {
        max_bytes.clamp(256, 65_536)
    }
}

pub fn append_packed_context_to_prompt(prompt: &str, packed: &str) -> String {
    let trimmed = packed.trim();
    if trimmed.is_empty() {
        return prompt.to_string();
    }
    format!("{prompt}\n\n## Auto-Packed Symbol Context (Read-Only Reference)\n{trimmed}\n")
}

pub fn resolve_packed_context(
    hooks: &DaemonHooks,
    repo_root: &Path,
    owned_files: &[String],
    context_symbols: &[String],
    max_bytes: usize,
) -> String {
    let budget = clamp_context_budget_bytes(max_bytes);
    let raw = match &hooks.context_packer {
        Some(packer) => packer(repo_root, owned_files, context_symbols, budget),
        None => pack_context_symbols_fallback(repo_root, owned_files, context_symbols, budget),
    };
    let (redacted, _, _) = redact_text_lossless(&raw);
    truncate_utf8(&redacted, budget)
}

pub fn pack_context_symbols_fallback(
    repo_root: &Path,
    owned_files: &[String],
    context_symbols: &[String],
    max_bytes: usize,
) -> String {
    let budget = clamp_context_budget_bytes(max_bytes);
    let symbols = normalize_symbols(context_symbols);
    if symbols.is_empty() {
        return String::new();
    }
    let mut hits: Vec<SymbolHits> = symbols.iter().map(|_| SymbolHits::default()).collect();
    for path in collect_rs_files(repo_root) {
        if hits.iter().all(SymbolHits::is_complete) {
            break;
        }
        let Some(lines) = read_source(&path) else {
            continue;
        };
        let tests = test_block_ranges(&lines);
        let label = relative_label(repo_root, &path);
        for (index, symbol) in symbols.iter().enumerate() {
            if hits[index].is_complete() {
                continue;
            }
            scan_symbol(&label, &lines, &tests, symbol, &mut hits[index]);
        }
    }
    let packed = render_pack(&symbols, &hits, owned_files, budget);
    let (redacted, _, _) = redact_text_lossless(&packed);
    truncate_utf8(&redacted, budget)
}

fn collect_rs_files(root: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = Vec::new();
    let mut pending: Vec<PathBuf> = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        if files.len() >= MAX_SCAN_FILES {
            break;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        let children: Vec<PathBuf> = entries.flatten().map(|entry| entry.path()).collect();
        for path in children {
            if files.len() >= MAX_SCAN_FILES {
                break;
            }
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() || name.starts_with('.') {
                continue;
            }
            if meta.is_dir() {
                if !SKIP_DIRS.contains(&name) {
                    pending.push(path);
                }
            } else if meta.is_file() && name.ends_with(".rs") && meta.len() <= MAX_FILE_BYTES {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn read_source(path: &Path) -> Option<Vec<String>> {
    let text = fs::read_to_string(path).ok()?;
    Some(text.lines().map(str::to_owned).collect())
}

fn relative_label(root: &Path, path: &Path) -> String {
    let relative = path.strip_prefix(root).unwrap_or(path);
    relative.to_string_lossy().replace('\\', "/")
}

fn normalize_symbols(context_symbols: &[String]) -> Vec<String> {
    let mut symbols: Vec<String> = Vec::new();
    for raw in context_symbols {
        let name = raw.trim();
        if !name.is_empty() && !symbols.iter().any(|existing| existing == name) {
            symbols.push(name.to_string());
        }
    }
    symbols
}

fn scan_symbol(
    label: &str,
    lines: &[String],
    tests: &[(usize, usize)],
    symbol: &str,
    hit: &mut SymbolHits,
) {
    let call_pattern = format!("{symbol}(");
    let mut def_end = 0usize;
    for (index, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("//") {
            continue;
        }
        if hit.definition.is_none() && is_definition_line(line, symbol) {
            let end = (index + MAX_DEF_LINES).min(lines.len());
            hit.definition = Some((label.to_string(), lines[index..end].to_vec()));
            def_end = end;
            continue;
        }
        if hit.callers.len() < MAX_CALLERS && index >= def_end && line.contains(&call_pattern) {
            let clipped: String = trimmed.chars().take(MAX_CALLER_CHARS).collect();
            let caller = format!("{label}:{}: {clipped}", index + 1);
            if !hit.callers.contains(&caller) {
                hit.callers.push(caller);
            }
        }
    }
    if hit.tests.len() >= MAX_TEST_EXAMPLES {
        return;
    }
    for (start, end) in tests {
        if hit.tests.len() >= MAX_TEST_EXAMPLES {
            break;
        }
        let block = &lines[*start..*end];
        if block.iter().any(|line| line.contains(symbol)) {
            let snippet = block.join("\n");
            if !hit.tests.contains(&snippet) {
                hit.tests.push(snippet);
            }
        }
    }
}

fn is_definition_line(line: &str, symbol: &str) -> bool {
    let mut previous: Option<&str> = None;
    for token in line.split(|ch: char| !(ch.is_alphanumeric() || ch == '_')) {
        if token.is_empty() {
            continue;
        }
        if token == symbol && matches!(previous, Some(keyword) if DEF_KEYWORDS.contains(&keyword)) {
            return true;
        }
        previous = Some(token);
    }
    false
}

fn test_block_ranges(lines: &[String]) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        index += 1;
        if !lines[index - 1].trim_start().starts_with("#[test]") {
            continue;
        }
        let Some(offset) = lines[index..].iter().position(|line| line.contains("fn ")) else {
            break;
        };
        let fn_line = index + offset;
        let end = test_block_end(lines, fn_line);
        ranges.push((index - 1, end));
        index = end;
    }
    ranges
}

fn test_block_end(lines: &[String], fn_line: usize) -> usize {
    let limit = (fn_line + MAX_TEST_LINES).min(lines.len());
    let mut depth = 0i32;
    let mut opened = false;
    let mut cursor = fn_line;
    while cursor < limit {
        depth += brace_delta(&lines[cursor]);
        opened |= depth > 0;
        if opened && depth <= 0 {
            return cursor + 1;
        }
        cursor += 1;
    }
    limit
}

fn brace_delta(line: &str) -> i32 {
    let mut delta = 0i32;
    let mut in_string = false;
    for ch in line.chars() {
        match ch {
            '"' => in_string = !in_string,
            '{' if !in_string => delta += 1,
            '}' if !in_string => delta -= 1,
            _ => {}
        }
    }
    delta
}

fn render_pack(
    symbols: &[String],
    hits: &[SymbolHits],
    owned_files: &[String],
    budget: usize,
) -> String {
    let mut out = String::new();
    if !owned_files.is_empty() {
        out.push_str("## Owned files\n");
        for file in owned_files.iter().take(MAX_OWNED_FILES_LISTED) {
            out.push_str(&format!("- {}\n", file.trim()));
        }
        out.push('\n');
    }
    let mut missing: Vec<&str> = Vec::new();
    for (symbol, hit) in symbols.iter().zip(hits.iter()) {
        let Some((label, lines)) = &hit.definition else {
            missing.push(symbol.as_str());
            continue;
        };
        if out.len() >= budget {
            continue;
        }
        out.push_str(&format!("## {symbol} ({label})\n"));
        for line in lines {
            out.push_str(&format!("{}\n", line.trim_end()));
        }
        if !hit.callers.is_empty() {
            out.push_str("### Callers\n");
            for caller in &hit.callers {
                out.push_str(&format!("- {caller}\n"));
            }
        }
        if !hit.tests.is_empty() {
            out.push_str("### Test examples\n");
            for test in &hit.tests {
                out.push_str(&format!("{}\n", test.trim_end()));
            }
        }
        out.push('\n');
    }
    if !missing.is_empty() {
        out.push_str("## Missing symbols\n");
        for symbol in missing {
            out.push_str(&format!("- {symbol}\n"));
        }
    }
    out
}

fn truncate_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

pub fn parse_reference_file_spec(raw: &str) -> Result<ReferenceFileSpec, String> {
    if raw.is_empty() {
        return Err("referenceFiles entry must not be empty".into());
    }
    let (path_part, line_range) = match raw.rfind(':') {
        None => (raw, None),
        Some(idx) if idx == 1 && raw.as_bytes()[0].is_ascii_alphabetic() => (raw, None),
        Some(idx) => {
            let candidate_path = &raw[..idx];
            if candidate_path.contains(':') {
                return Err(format!("invalid referenceFiles entry `{raw}`"));
            }
            let range = parse_line_range(&raw[idx + 1..], raw)?;
            (candidate_path, Some(range))
        }
    };
    let norm = axon_core::path::normalize_owned_path(path_part)
        .map_err(|e| format!("invalid referenceFiles path `{raw}`: {e}"))?;
    if norm.contains(':') {
        return Err(format!("invalid referenceFiles path `{raw}`"));
    }
    if is_blacklisted_reference_path(&norm) {
        return Err(format!("referenceFiles path `{norm}` is blacklisted"));
    }
    Ok(ReferenceFileSpec {
        path: norm,
        line_range,
    })
}

fn parse_line_range(range_part: &str, raw: &str) -> Result<(usize, usize), String> {
    let Some((start_str, end_str)) = range_part.split_once('-') else {
        return Err(format!("invalid line range in `{raw}`: expected START-END"));
    };
    if start_str.is_empty()
        || end_str.is_empty()
        || !start_str.bytes().all(|b| b.is_ascii_digit())
        || !end_str.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!(
            "invalid line range in `{raw}`: expected positive integers START-END"
        ));
    }
    let start = start_str
        .parse::<usize>()
        .map_err(|_| format!("invalid line range start in `{raw}`"))?;
    let end = end_str
        .parse::<usize>()
        .map_err(|_| format!("invalid line range end in `{raw}`"))?;
    if start < 1 || start > end {
        return Err(format!(
            "invalid line range in `{raw}`: require 1 <= start <= end"
        ));
    }
    Ok((start, end))
}

fn is_blacklisted_reference_path(norm: &str) -> bool {
    let lower = norm.to_ascii_lowercase();
    for seg in lower.split('/') {
        let is_env_template = matches!(seg, ".env.example" | ".env.sample" | ".env.template");
        if (seg == ".env" || seg.starts_with(".env.")) && !is_env_template {
            return true;
        }
    }
    lower.starts_with("scripts/self-repair/hidden/")
        || lower.starts_with("tests/hidden/")
        || lower.starts_with(".local/hidden-tests/")
        || lower.starts_with("hidden_tests/")
        || lower.contains("/hidden_tests/")
        || lower.contains("_hidden_test")
        || lower.contains("hidden_eval")
}

pub fn validate_reference_files(entries: &[String]) -> Result<Vec<ReferenceFileSpec>, String> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    if entries.len() > MAX_REFERENCE_FILES_PACK {
        return Err(format!(
            "referenceFiles supports at most {MAX_REFERENCE_FILES_PACK} entries"
        ));
    }
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(entries.len());
    for raw in entries {
        let spec = parse_reference_file_spec(raw)?;
        let key = (spec.path.to_ascii_lowercase(), spec.line_range);
        if seen.insert(key) {
            out.push(spec);
        }
    }
    Ok(out)
}

pub fn slice_reference_content(
    content: &str,
    line_range: Option<(usize, usize)>,
) -> SlicedReferenceContent {
    let lines: Vec<&str> = content.lines().collect();
    let total_lines = lines.len();
    if total_lines == 0 {
        return SlicedReferenceContent {
            actual_range: None,
            total_lines: 0,
            clamped: line_range.is_some(),
            numbered_body: String::new(),
        };
    }
    let (actual_start, actual_end, clamped) = match line_range {
        Some((req_start, req_end)) => {
            let s = req_start.clamp(1, total_lines);
            let e = req_end.clamp(s, total_lines);
            (s, e, s != req_start || e != req_end)
        }
        None => (1, total_lines, false),
    };
    let mut numbered_body = String::new();
    for (idx, line) in lines[(actual_start - 1)..actual_end].iter().enumerate() {
        numbered_body.push_str(&format!("{}: {line}\n", actual_start + idx));
    }
    SlicedReferenceContent {
        actual_range: Some((actual_start, actual_end)),
        total_lines,
        clamped,
        numbered_body,
    }
}

fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

fn resolve_safe_reference_path(canon_root: &Path, norm_rel: &str) -> Result<PathBuf, String> {
    let mut components = Vec::new();
    for comp in Path::new(norm_rel).components() {
        match comp {
            Component::Normal(seg) => components.push(seg),
            _ => return Err(format!("invalid path component in `{norm_rel}`")),
        }
    }
    if components.is_empty() {
        return Err("referenceFiles path must not be empty".into());
    }
    let mut cur = canon_root.to_path_buf();
    for (idx, seg) in components.iter().enumerate() {
        cur.push(seg);
        let meta = fs::symlink_metadata(&cur)
            .map_err(|e| format!("cannot access reference file `{norm_rel}`: {e}"))?;
        if is_symlink_or_reparse(&meta) {
            return Err(format!(
                "referenceFiles path `{norm_rel}` traverses a symlink or reparse point"
            ));
        }
        let ft = meta.file_type();
        if !ft.is_file() && !ft.is_dir() {
            return Err(format!(
                "referenceFiles path `{norm_rel}` targets a special file"
            ));
        }
        let is_last = idx + 1 == components.len();
        if !is_last && !ft.is_dir() {
            return Err(format!(
                "referenceFiles path `{norm_rel}` traverses a non-directory"
            ));
        }
        if is_last && !ft.is_file() {
            return Err(format!(
                "referenceFiles path `{norm_rel}` is not a regular file"
            ));
        }
    }
    let canon_target = cur
        .canonicalize()
        .map_err(|e| format!("cannot resolve reference file `{norm_rel}`: {e}"))?;
    if !canon_target.starts_with(canon_root) {
        return Err(format!(
            "referenceFiles path `{norm_rel}` escapes repository root"
        ));
    }
    Ok(canon_target)
}

fn format_reference_header(spec: &ReferenceFileSpec, sliced: &SlicedReferenceContent) -> String {
    match (spec.line_range, sliced.actual_range) {
        (Some((req_s, req_e)), None) => format!(
            "--- [REF] {} (empty file; requested {req_s}-{req_e}, total 0 lines) ---\n",
            spec.path
        ),
        (None, None) => format!("--- [REF] {} (empty file) ---\n", spec.path),
        (Some((req_s, req_e)), Some((act_s, act_e))) if sliced.clamped => format!(
            "--- [REF] {}:{act_s}-{act_e} (clamped from {req_s}-{req_e}; total {} lines) ---\n",
            spec.path, sliced.total_lines
        ),
        (Some(_), Some((act_s, act_e))) => format!(
            "--- [REF] {}:{act_s}-{act_e} (total {} lines) ---\n",
            spec.path, sliced.total_lines
        ),
        (None, Some(_)) => format!("--- [REF] {} ---\n", spec.path),
    }
}

pub fn pack_reference_files(
    repo_root: &Path,
    reference_files: &[String],
    max_bytes: usize,
) -> Result<String, String> {
    let specs = validate_reference_files(reference_files)?;
    if specs.is_empty() {
        return Ok(String::new());
    }
    let canon_root = repo_root
        .canonicalize()
        .map_err(|e| format!("cannot resolve repository root: {e}"))?;
    let budget = if max_bytes == 0 {
        DEFAULT_CONTEXT_BUDGET_BYTES
    } else {
        max_bytes.min(MAX_REFERENCE_OUTPUT_BYTES)
    };
    let mut out = String::new();
    for spec in &specs {
        if out.len() >= budget {
            break;
        }
        let target = resolve_safe_reference_path(&canon_root, &spec.path)?;
        let meta = fs::symlink_metadata(&target)
            .map_err(|e| format!("cannot inspect reference file `{}`: {e}", spec.path))?;
        if meta.len() > MAX_REFERENCE_SOURCE_BYTES {
            return Err(format!(
                "reference file `{}` exceeds {} byte source limit",
                spec.path, MAX_REFERENCE_SOURCE_BYTES
            ));
        }
        let bytes = fs::read(&target)
            .map_err(|e| format!("cannot read reference file `{}`: {e}", spec.path))?;
        if bytes.contains(&0) {
            return Err(format!(
                "reference file `{}` appears to be binary",
                spec.path
            ));
        }
        let content = String::from_utf8(bytes)
            .map_err(|_| format!("reference file `{}` is not valid UTF-8", spec.path))?;
        let sliced = slice_reference_content(&content, spec.line_range);
        let (redacted_body, _, _) = redact_text_lossless(&sliced.numbered_body);
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&format_reference_header(spec, &sliced));
        out.push_str(&redacted_body);
    }
    Ok(truncate_utf8(&out, budget))
}

pub fn append_reference_files_to_prompt(prompt: &str, packed_refs: &str) -> String {
    let trimmed = packed_refs.trim();
    if trimmed.is_empty() {
        return prompt.to_string();
    }
    format!("{prompt}\n\n## Read-Only Reference Files\n{trimmed}\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_line_range_reference_specs() {
        assert_eq!(
            parse_reference_file_spec("./crates/axon-pool/src\\worktree.rs").unwrap(),
            ReferenceFileSpec {
                path: "crates/axon-pool/src/worktree.rs".into(),
                line_range: None,
            }
        );
        assert_eq!(
            parse_reference_file_spec("crates/axon-pool/src/worktree.rs:120-260").unwrap(),
            ReferenceFileSpec {
                path: "crates/axon-pool/src/worktree.rs".into(),
                line_range: Some((120, 260)),
            }
        );
        assert_eq!(
            parse_reference_file_spec("web/App.tsx:1-1").unwrap(),
            ReferenceFileSpec {
                path: "web/App.tsx".into(),
                line_range: Some((1, 1)),
            }
        );
        assert_eq!(
            parse_reference_file_spec(".env.example:1-5").unwrap().path,
            ".env.example"
        );
    }

    #[test]
    fn rejects_invalid_ranges_traversal_and_blacklisted_paths() {
        for bad in [
            "",
            "src/lib.rs:0-10",
            "src/lib.rs:30-10",
            "src/lib.rs:10",
            "src/lib.rs:10-",
            "src/lib.rs:-10",
            "src/lib.rs:a-b",
            "src/lib.rs:",
            "src/lib.rs:1-2:3-4",
            "../outside.rs:1-5",
            "src/../secret.rs",
            "/etc/passwd:1-5",
            "C:/Windows/win.ini",
            "C:/Windows/win.ini:1-5",
            ".git/config:1-5",
            ".env:1-5",
            "app/.env.local:1-3",
            "tests/hidden/a.rs:1-5",
            "crates/x/hidden_tests/b.rs:1-5",
            "scripts/self-repair/hidden/eval.mjs:1-5",
            "CON.txt:1-5",
        ] {
            assert!(
                parse_reference_file_spec(bad).is_err(),
                "expected error for `{bad}`"
            );
        }
    }

    #[test]
    fn slices_and_clamps_line_ranges_with_headers() {
        let content = "l1\nl2\nl3\nl4\nl5\n";
        let s1 = slice_reference_content(content, Some((2, 4)));
        assert_eq!(s1.actual_range, Some((2, 4)));
        assert!(!s1.clamped);
        assert_eq!(s1.numbered_body, "2: l2\n3: l3\n4: l4\n");

        let s2 = slice_reference_content(content, Some((4, 99)));
        assert_eq!(s2.actual_range, Some((4, 5)));
        assert!(s2.clamped);
        assert_eq!(s2.numbered_body, "4: l4\n5: l5\n");
        let spec2 = ReferenceFileSpec {
            path: "scripts/a.py".into(),
            line_range: Some((4, 99)),
        };
        assert!(
            format_reference_header(&spec2, &s2)
                .contains("scripts/a.py:4-5 (clamped from 4-99; total 5 lines)")
        );

        let s3 = slice_reference_content(content, Some((20, 30)));
        assert_eq!(s3.actual_range, Some((5, 5)));
        assert!(s3.clamped);
        assert_eq!(s3.numbered_body, "5: l5\n");

        let empty = slice_reference_content("", Some((1, 10)));
        assert_eq!(empty.actual_range, None);
        assert!(empty.clamped);
        let empty_spec = ReferenceFileSpec {
            path: "docs/empty.md".into(),
            line_range: Some((1, 10)),
        };
        assert!(
            format_reference_header(&empty_spec, &empty)
                .contains("empty file; requested 1-10, total 0 lines")
        );
    }
}
