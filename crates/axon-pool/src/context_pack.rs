//! Bounded context packing helpers for daemon-driven prompts.

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axon_security::l0_redact::redact_text_lossless;

pub const DEFAULT_CONTEXT_BUDGET_BYTES: usize = 16 * 1024;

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
        if token == symbol {
            if matches!(previous, Some(keyword) if DEF_KEYWORDS.contains(&keyword)) {
                return true;
            }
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
