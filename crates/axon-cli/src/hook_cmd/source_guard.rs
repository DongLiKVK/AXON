use std::borrow::Cow;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

use super::{
    CONFIG_TOOL_PREFIXES, DEV_EXACT_FILENAMES, DEV_EXTENSIONS, DIRECT_EDIT_PATH_KEYS,
    DIRECT_EDIT_TOOLS, NULL_TARGETS, PS_PATH_FLAGS, PS_VALUE_FLAGS, SHELL_TOOL_NAMES,
    normalize_tool_leaf,
};

// ---------------------------------------------------------------------------
// Strict mode source-edit detection (aligned with Codex gate.cjs, zero regex)
// ---------------------------------------------------------------------------

fn strip_quotes(s: &str) -> &str {
    let trimmed = s.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        return &trimmed[1..trimmed.len() - 1];
    }
    trimmed
}

fn normalize_path_str(raw: &str, from_diff: bool) -> String {
    let mut s = strip_quotes(raw).replace('\r', "").trim().to_string();
    if from_diff {
        if let Some((before_tab, _)) = s.split_once('\t') {
            s = before_tab.trim().to_string();
        }
        s = strip_quotes(&s).to_string();
    }
    s = s.replace('\\', "/");
    if from_diff && let Some(stripped) = s.strip_prefix("a/").or_else(|| s.strip_prefix("b/")) {
        s = stripped.to_string();
    }
    while let Some(stripped) = s.strip_prefix("./") {
        s = stripped.to_string();
    }
    s
}

fn matches_config_filename(base_lower: &str) -> bool {
    if let Some(rest) = base_lower.strip_prefix("tsconfig.")
        && let Some(mid) = rest.strip_suffix(".json")
        && !mid.is_empty()
        && mid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return true;
    }
    if let Some(ext) = base_lower.strip_prefix("dockerfile.")
        && !ext.is_empty()
        && ext
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-')
    {
        return true;
    }
    for prefix in CONFIG_TOOL_PREFIXES {
        if let Some(rest) = base_lower.strip_prefix(prefix)
            && let Some(ext) = rest.strip_prefix(".config.")
            && !ext.is_empty()
            && ext.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return true;
        }
    }
    false
}

fn is_github_workflow_yaml(normalized_lower: &str) -> bool {
    let Some(idx) = normalized_lower
        .strip_prefix(".github/workflows/")
        .or_else(|| {
            normalized_lower
                .find("/.github/workflows/")
                .map(|pos| &normalized_lower[pos + "/.github/workflows/".len()..])
        })
    else {
        return false;
    };
    !idx.is_empty() && !idx.contains('/') && (idx.ends_with(".yml") || idx.ends_with(".yaml"))
}

fn is_ephemeral_scratch_path(lower: &str) -> bool {
    let segs: Vec<&str> = lower.split('/').filter(|s| !s.is_empty()).collect();
    if segs
        .iter()
        .any(|s| matches!(*s, ".." | "worktrees" | ".axon-worktrees"))
    {
        return false;
    }
    for (i, seg) in segs.iter().enumerate() {
        if *seg == ".local"
            && matches!(segs.get(i + 1).copied(), Some("runs" | "scratch" | "tmp"))
            && i + 2 < segs.len()
        {
            return true;
        }
        if *seg == ".gemini"
            && segs.get(i + 1).copied() == Some("antigravity")
            && segs.get(i + 2).copied() == Some("brain")
            && segs.get(i + 3).is_some_and(|s| !s.is_empty())
            && segs.get(i + 4).copied() == Some("scratch")
            && i + 5 < segs.len()
        {
            return true;
        }
    }
    false
}

/// Returns `true` when `raw_path` represents a source, test, or build file.
pub fn is_dev_code_path(raw_path: &str, from_diff: bool) -> bool {
    let normalized = normalize_path_str(raw_path, from_diff);
    if normalized.is_empty() {
        return false;
    }
    let lower = normalized.to_ascii_lowercase();
    if NULL_TARGETS.contains(&lower.as_str()) {
        return false;
    }
    if is_ephemeral_scratch_path(&lower) {
        return false;
    }
    if is_github_workflow_yaml(&lower) {
        return true;
    }
    let base = lower.rsplit('/').next().unwrap_or(&lower);
    if base.is_empty() || base == "." || base == ".." {
        return false;
    }
    if DEV_EXACT_FILENAMES.contains(&base) || matches_config_filename(base) {
        return true;
    }
    if let Some(dot) = base.rfind('.')
        && dot > 0
    {
        let ext = &base[dot..];
        if DEV_EXTENSIONS.contains(&ext) {
            return true;
        }
    }
    false
}

fn is_windows_drive_prefix(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

fn is_windows_drive_or_unc(norm: &str) -> bool {
    norm.starts_with("//") || is_windows_drive_prefix(norm)
}

fn is_abs_normalized(norm: &str) -> bool {
    norm.starts_with('/')
        || (norm.len() >= 3
            && norm.as_bytes()[0].is_ascii_alphabetic()
            && norm.as_bytes()[1] == b':'
            && norm.as_bytes()[2] == b'/')
}

fn lexical_normalize_path(raw: &str) -> String {
    let mut s = raw.replace('\\', "/");
    if let Some(rest) = s.strip_prefix("//?/") {
        if rest.len() >= 4 && rest[..4].eq_ignore_ascii_case("unc/") {
            s = format!("//{}", &rest[4..]);
        } else {
            s = rest.to_string();
        }
    } else if let Some(rest) = s.strip_prefix("//./") {
        s = rest.to_string();
    }

    let (prefix, is_abs, rest): (Cow<'_, str>, bool, &str) =
        if is_windows_drive_prefix(&s) && (s.len() == 2 || s.as_bytes().get(2) == Some(&b'/')) {
            let drive = (s.as_bytes()[0] as char).to_ascii_uppercase();
            let tail = if s.len() > 2 { &s[3..] } else { "" };
            (Cow::Owned(format!("{drive}:/")), true, tail)
        } else if let Some(after_unc) = s.strip_prefix("//") {
            (Cow::Borrowed("//"), true, after_unc.trim_start_matches('/'))
        } else if let Some(after_slash) = s.strip_prefix('/') {
            (
                Cow::Borrowed("/"),
                true,
                after_slash.trim_start_matches('/'),
            )
        } else {
            (Cow::Borrowed(""), false, s.as_str())
        };

    let mut segments: Vec<&str> = Vec::new();
    for seg in rest.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            if is_abs || segments.last().is_some_and(|last| *last != "..") {
                segments.pop();
            } else {
                segments.push("..");
            }
        } else {
            segments.push(seg);
        }
    }

    let joined = segments.join("/");
    if prefix.is_empty() {
        joined
    } else if joined.is_empty() {
        prefix.into_owned()
    } else {
        format!("{prefix}{joined}")
    }
}

pub(super) fn workspace_root_dedup_key(path: &Path) -> String {
    let norm = lexical_normalize_path(&path.to_string_lossy());
    if cfg!(windows) || is_windows_drive_or_unc(&norm) {
        norm.to_ascii_lowercase()
    } else {
        norm
    }
}

fn normalized_path_contains(root: &str, target: &str) -> bool {
    if root.is_empty() || target.is_empty() {
        return false;
    }
    let ci = cfg!(windows) || is_windows_drive_or_unc(root) || is_windows_drive_or_unc(target);
    let (r, t): (Cow<'_, str>, Cow<'_, str>) = if ci {
        (
            Cow::Owned(root.to_ascii_lowercase()),
            Cow::Owned(target.to_ascii_lowercase()),
        )
    } else {
        (Cow::Borrowed(root), Cow::Borrowed(target))
    };

    if r == "/" {
        t.starts_with('/') && !t.starts_with("//")
    } else if r == "//" {
        t.starts_with("//")
    } else if r.ends_with('/') {
        t.starts_with(r.as_ref())
    } else {
        t == r || (t.starts_with(r.as_ref()) && t.as_bytes().get(r.len()) == Some(&b'/'))
    }
}

fn canonicalize_best_effort(path: &Path) -> Option<PathBuf> {
    let mut tail = Vec::new();
    let mut cur = path;
    loop {
        if let Ok(canon) = fs::canonicalize(cur) {
            let mut out = canon;
            for seg in tail.into_iter().rev() {
                out.push(seg);
            }
            return Some(out);
        }
        let name = cur.file_name()?.to_os_string();
        tail.push(name);
        cur = cur.parent()?;
    }
}

fn is_path_in_workspace(
    raw_path: &str,
    from_diff: bool,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> bool {
    if workspace_roots.is_empty() {
        return true;
    }
    let cleaned = normalize_path_str(raw_path, from_diff);
    if cleaned.is_empty() {
        return false;
    }

    let raw_lex = lexical_normalize_path(&cleaned);
    let lex_target = if is_abs_normalized(&raw_lex) {
        raw_lex
    } else {
        let has_parent = cleaned.split('/').any(|seg| seg == "..");
        if !has_parent {
            return true;
        }
        let Some(base_cwd) = cwd.filter(|p| !p.as_os_str().is_empty()) else {
            return true;
        };
        let joined = format!("{}/{}", base_cwd.to_string_lossy(), cleaned);
        lexical_normalize_path(&joined)
    };

    let canon_target = canonicalize_best_effort(Path::new(&lex_target))
        .map(|p| lexical_normalize_path(&p.to_string_lossy()));

    for root in workspace_roots {
        let lex_root = lexical_normalize_path(&root.to_string_lossy());
        if normalized_path_contains(&lex_root, &lex_target) {
            return true;
        }
        if let Some(ref ct) = canon_target
            && normalized_path_contains(&lex_root, ct)
        {
            return true;
        }
        if let Ok(canon_root) = fs::canonicalize(root) {
            let cr_norm = lexical_normalize_path(&canon_root.to_string_lossy());
            if normalized_path_contains(&cr_norm, &lex_target) {
                return true;
            }
            if let Some(ref ct) = canon_target
                && normalized_path_contains(&cr_norm, ct)
            {
                return true;
            }
        }
    }

    false
}

/// Returns `true` when `raw_path` is a dev code file inside any of `workspace_roots`.
pub fn is_dev_code_path_in_workspace(
    raw_path: &str,
    from_diff: bool,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> bool {
    if !is_dev_code_path(raw_path, from_diff) {
        return false;
    }
    is_path_in_workspace(raw_path, from_diff, workspace_roots, cwd)
}

#[cfg(test)]
pub(super) fn inspect_strict_source_edit(
    tool_name: &str,
    tool_args: Option<&Value>,
) -> Option<String> {
    inspect_strict_source_edit_in_workspace(tool_name, tool_args, &[], None)
}

pub(super) fn inspect_strict_source_edit_in_workspace(
    tool_name: &str,
    tool_args: Option<&Value>,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    if tool_name.is_empty() {
        return None;
    }
    let lower = tool_name.trim().to_ascii_lowercase();
    if lower == "apply_patch" || lower.ends_with("__apply_patch") {
        return inspect_apply_patch(tool_args, workspace_roots, cwd);
    }
    let leaf = normalize_tool_leaf(tool_name);
    if SHELL_TOOL_NAMES.contains(&leaf.as_str()) {
        return inspect_shell_tool(tool_args, workspace_roots, cwd);
    }
    if DIRECT_EDIT_TOOLS.contains(&leaf.as_str()) {
        return inspect_direct_edit_tool(tool_args, &leaf, workspace_roots, cwd);
    }
    None
}

fn inspect_direct_edit_tool(
    tool_args: Option<&Value>,
    tool_leaf: &str,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    let map = tool_args.and_then(Value::as_object)?;
    for key in DIRECT_EDIT_PATH_KEYS {
        if let Some(path) = map.get(*key).and_then(Value::as_str)
            && is_dev_code_path_in_workspace(path, false, workspace_roots, cwd)
        {
            return Some(format!(
                "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
            ));
        }
    }
    if let Some(files) = map.get("files").and_then(Value::as_array) {
        for item in files {
            if let Some(path) = item.as_str()
                && is_dev_code_path_in_workspace(path, false, workspace_roots, cwd)
            {
                return Some(format!(
                    "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
                ));
            }
            if let Some(obj) = item.as_object() {
                for key in DIRECT_EDIT_PATH_KEYS {
                    if let Some(path) = obj.get(*key).and_then(Value::as_str)
                        && is_dev_code_path_in_workspace(path, false, workspace_roots, cwd)
                    {
                        return Some(format!(
                            "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
                        ));
                    }
                }
            }
        }
    }
    None
}

#[derive(Debug)]
struct PatchTarget {
    path: String,
    from_diff: bool,
}

fn extract_patch_targets(patch_text: &str) -> Vec<PatchTarget> {
    let mut targets = Vec::new();
    for line in patch_text.lines() {
        if let Some(rest) = line.strip_prefix("*** ") {
            for prefix in ["Update File:", "Add File:", "Delete File:", "Move to:"] {
                if let Some(p) = rest.strip_prefix(prefix) {
                    targets.push(PatchTarget {
                        path: p.trim().to_string(),
                        from_diff: false,
                    });
                    break;
                }
            }
            continue;
        }
        if let Some(p) = line
            .strip_prefix("+++ ")
            .or_else(|| line.strip_prefix("--- "))
        {
            targets.push(PatchTarget {
                path: p.trim().to_string(),
                from_diff: true,
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("diff --git ")
            && let Some((a, b)) = split_two_diff_paths(rest.trim())
        {
            targets.push(PatchTarget {
                path: a.to_string(),
                from_diff: true,
            });
            targets.push(PatchTarget {
                path: b.to_string(),
                from_diff: true,
            });
        }
    }
    targets
}

fn split_two_diff_paths(rest: &str) -> Option<(&str, &str)> {
    let (first, tail) = if let Some(after_quote) = rest.strip_prefix('"') {
        let end = after_quote.find('"')? + 2;
        (&rest[..end], rest[end..].trim_start())
    } else {
        let idx = rest.find(char::is_whitespace)?;
        (&rest[..idx], rest[idx..].trim_start())
    };
    let second = if let Some(after_quote) = tail.strip_prefix('"') {
        let end = after_quote.find('"')? + 2;
        &tail[..end]
    } else {
        tail.split_whitespace().next()?
    };
    Some((first, second))
}

fn inspect_apply_patch(
    tool_args: Option<&Value>,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    let patch_text = match tool_args? {
        Value::String(s) => s.clone(),
        Value::Object(map) => {
            if let Some(s) = map.get("patch").and_then(Value::as_str) {
                s.to_string()
            } else if let Some(s) = map.get("input").and_then(Value::as_str) {
                s.to_string()
            } else if let Some(s) = map.get("command").and_then(Value::as_str) {
                s.to_string()
            } else {
                let arr = map.get("command").and_then(Value::as_array)?;
                arr.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("\n")
            }
        }
        _ => return None,
    };

    for t in extract_patch_targets(&patch_text) {
        if is_dev_code_path_in_workspace(&t.path, t.from_diff, workspace_roots, cwd) {
            return Some(format!(
                "strict 模式禁止直接通过 apply_patch 修改源码、测试或构建脚本（{}）。",
                t.path
            ));
        }
    }
    None
}

#[derive(Debug, Clone)]
struct ShellToken {
    value: String,
    quoted: bool,
    op: bool,
}

fn tokenize_command_segments(cmd: &str) -> Vec<Vec<ShellToken>> {
    let mut segments = Vec::new();
    let mut current: Vec<ShellToken> = Vec::new();
    let mut buf = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut token_quoted = false;

    let chars: Vec<char> = cmd.chars().collect();
    let mut i = 0;

    let flush_buf = |current: &mut Vec<ShellToken>, buf: &mut String, quoted: &mut bool| {
        if !buf.is_empty() || *quoted {
            current.push(ShellToken {
                value: std::mem::take(buf),
                quoted: *quoted,
                op: false,
            });
            *quoted = false;
        }
    };

    while i < chars.len() {
        let ch = chars[i];
        let next = chars.get(i + 1).copied();

        if in_single {
            if ch == '\'' && next == Some('\'') {
                buf.push('\'');
                i += 2;
                continue;
            }
            if ch == '\'' {
                in_single = false;
            } else {
                buf.push(ch);
            }
            i += 1;
            continue;
        }

        if in_double {
            if (ch == '\\' || ch == '`') && next == Some('"') {
                buf.push('"');
                i += 2;
                continue;
            }
            if ch == '"' {
                in_double = false;
            } else {
                buf.push(ch);
            }
            i += 1;
            continue;
        }

        match ch {
            '\'' => {
                in_single = true;
                token_quoted = true;
                i += 1;
            }
            '"' => {
                in_double = true;
                token_quoted = true;
                i += 1;
            }
            '\r' | '\n' | ';' => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 1;
            }
            '&' if next == Some('&') => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 2;
            }
            '|' if next == Some('|') => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 2;
            }
            '|' => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 1;
            }
            c if c.is_whitespace() => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                i += 1;
            }
            '<' => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if next == Some('<') {
                    let op = match chars.get(i + 2).copied() {
                        Some('<') => {
                            i += 3;
                            "<<<"
                        }
                        Some('-') => {
                            i += 3;
                            "<<-"
                        }
                        _ => {
                            i += 2;
                            "<<"
                        }
                    };
                    current.push(ShellToken {
                        value: op.to_string(),
                        quoted: false,
                        op: true,
                    });
                } else {
                    current.push(ShellToken {
                        value: "<".to_string(),
                        quoted: false,
                        op: true,
                    });
                    i += 1;
                }
            }
            '>' => {
                let prefix = if !token_quoted && matches!(buf.as_str(), "1" | "2" | "&" | "*") {
                    std::mem::take(&mut buf)
                } else {
                    flush_buf(&mut current, &mut buf, &mut token_quoted);
                    String::new()
                };
                if next == Some('&')
                    && let Some(digit) = chars.get(i + 2).copied()
                    && digit.is_ascii_digit()
                {
                    current.push(ShellToken {
                        value: format!("{prefix}>&{digit}"),
                        quoted: false,
                        op: true,
                    });
                    i += 3;
                } else if next == Some('>') {
                    current.push(ShellToken {
                        value: format!("{prefix}>>"),
                        quoted: false,
                        op: true,
                    });
                    i += 2;
                } else if next == Some('|') {
                    current.push(ShellToken {
                        value: format!("{prefix}>|"),
                        quoted: false,
                        op: true,
                    });
                    i += 2;
                } else {
                    current.push(ShellToken {
                        value: format!("{prefix}>"),
                        quoted: false,
                        op: true,
                    });
                    i += 1;
                }
            }
            _ => {
                buf.push(ch);
                i += 1;
            }
        }
    }

    flush_buf(&mut current, &mut buf, &mut token_quoted);
    if !current.is_empty() {
        segments.push(current);
    }
    segments
}

fn is_output_redirect_op(tok: &ShellToken) -> bool {
    if !tok.op {
        return false;
    }
    matches!(
        tok.value.as_str(),
        ">" | ">>"
            | ">|"
            | "1>"
            | "1>>"
            | "1>|"
            | "2>"
            | "2>>"
            | "2>|"
            | "&>"
            | "&>>"
            | "&>|"
            | "*>"
            | "*>>"
            | "*>|"
    )
}

fn is_env_assignment(s: &str) -> bool {
    let Some((name, _)) = s.split_once('=') else {
        return false;
    };
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn extract_command_name(value: &str) -> String {
    let normalized = value.replace('\\', "/");
    let leaf = normalized.rsplit('/').next().unwrap_or(&normalized);
    let lower = leaf.to_ascii_lowercase();
    lower.strip_suffix(".exe").unwrap_or(&lower).to_string()
}

fn extract_ps_target_paths(tokens: &[ShellToken], start_idx: usize) -> Vec<&str> {
    let mut targets = Vec::new();
    let mut positional = Vec::new();
    let mut i = start_idx;
    while i < tokens.len() {
        let tok = &tokens[i];
        if tok.op {
            i += 2;
            continue;
        }
        let lower = tok.value.to_ascii_lowercase();
        if lower.starts_with('-')
            && let Some(colon) = lower.find(':')
            && colon > 1
        {
            let flag = &lower[..colon];
            let inline_val = &tok.value[colon + 1..];
            if PS_PATH_FLAGS.contains(&flag) && !inline_val.is_empty() {
                targets.push(inline_val);
            }
            i += 1;
            continue;
        }
        if PS_PATH_FLAGS.contains(&lower.as_str()) {
            if let Some(next) = tokens.get(i + 1)
                && !next.op
            {
                targets.push(next.value.as_str());
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if PS_VALUE_FLAGS.contains(&lower.as_str()) {
            if tokens.get(i + 1).is_some_and(|n| !n.op) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if lower.starts_with('-') {
            i += 1;
            continue;
        }
        positional.push(tok.value.as_str());
        i += 1;
    }
    if targets.is_empty()
        && let Some(first) = positional.first()
    {
        targets.push(first);
    }
    targets
}

fn inspect_inline_write_string(
    script: &str,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> bool {
    if script.is_empty() {
        return false;
    }
    let lower = script.to_ascii_lowercase();
    let has_write_api = [
        "writefilesync",
        "writefile",
        "appendfilesync",
        "appendfile",
        "createwritestream",
        "write_text",
        "write_bytes",
        "::writealltext",
        "::writealllines",
        "::writeallbytes",
        "::appendalltext",
        "::appendalllines",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
        || has_open_write_call(&lower);

    if !has_write_api {
        return false;
    }

    let bytes = script.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let q = bytes[i];
        if q == b'\'' || q == b'"' {
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() && bytes[j] != q && bytes[j] != b'\r' && bytes[j] != b'\n' {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == q && j > start && j - start <= 260 {
                let candidate = &script[start..j];
                if is_dev_code_path_in_workspace(candidate, false, workspace_roots, cwd) {
                    return true;
                }
            }
            i = if j < bytes.len() { j + 1 } else { j };
        } else {
            i += 1;
        }
    }
    false
}

fn has_open_write_call(lower: &str) -> bool {
    let mut search = lower;
    while let Some(pos) = search.find("open") {
        let before_ok = pos == 0
            || !search.as_bytes()[pos - 1].is_ascii_alphanumeric()
                && search.as_bytes()[pos - 1] != b'_';
        let after = &search[pos + 4..];
        let trimmed = after.trim_start();
        if before_ok
            && let Some(inner) = trimmed.strip_prefix('(')
            && let Some(close) = inner.find(')')
        {
            let args = &inner[..close];
            if contains_write_mode_quote(args) {
                return true;
            }
        }
        search = after;
    }
    false
}

fn contains_write_mode_quote(args: &str) -> bool {
    let bytes = args.as_bytes();
    for i in 0..bytes.len().saturating_sub(1) {
        if (bytes[i] == b'\'' || bytes[i] == b'"') && matches!(bytes[i + 1], b'w' | b'a' | b'+') {
            return true;
        }
    }
    false
}

fn inspect_shell_segment(
    tokens: &[ShellToken],
    full_cmd: &str,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    if tokens.is_empty() {
        return None;
    }

    for (idx, tok) in tokens.iter().enumerate() {
        if is_output_redirect_op(tok)
            && let Some(target) = tokens.get(idx + 1)
            && !target.op
            && is_dev_code_path_in_workspace(&target.value, false, workspace_roots, cwd)
        {
            return Some(format!(
                "strict 模式禁止通过 shell 重定向直接写入源码、测试或构建脚本（{}）。",
                target.value
            ));
        }
    }

    let mut cmd_idx = 0;
    while cmd_idx < tokens.len() {
        let tok = &tokens[cmd_idx];
        if !tok.quoted && (tok.value == "&" || tok.value == "." || is_env_assignment(&tok.value)) {
            cmd_idx += 1;
            continue;
        }
        break;
    }
    let cmd_tok = tokens.get(cmd_idx)?;
    let cmd_name = extract_command_name(&cmd_tok.value);

    if matches!(
        cmd_name.as_str(),
        "set-content" | "add-content" | "out-file" | "tee-object"
    ) {
        for p in extract_ps_target_paths(tokens, cmd_idx + 1) {
            if is_dev_code_path_in_workspace(p, false, workspace_roots, cwd) {
                return Some(format!(
                    "strict 模式禁止通过 {} 直接写入源码、测试或构建脚本（{p}）。",
                    cmd_tok.value
                ));
            }
        }
        return None;
    }

    if cmd_name == "new-item" || cmd_name == "ni" {
        let mut is_dir = false;
        let mut is_file_or_value = false;
        let mut i = cmd_idx + 1;
        while i < tokens.len() {
            let lower = tokens[i].value.to_ascii_lowercase();
            if lower == "-itemtype"
                && let Some(next) = tokens.get(i + 1)
            {
                let v = next.value.to_ascii_lowercase();
                if v == "directory" || v == "dir" {
                    is_dir = true;
                }
                if v == "file" {
                    is_file_or_value = true;
                }
                i += 2;
                continue;
            } else if let Some(v) = lower.strip_prefix("-itemtype:") {
                if v == "directory" || v == "dir" {
                    is_dir = true;
                }
                if v == "file" {
                    is_file_or_value = true;
                }
            } else if lower == "-value" || lower.starts_with("-value:") {
                is_file_or_value = true;
            }
            i += 1;
        }
        if !is_dir && is_file_or_value {
            for p in extract_ps_target_paths(tokens, cmd_idx + 1) {
                if is_dev_code_path_in_workspace(p, false, workspace_roots, cwd) {
                    return Some(format!(
                        "strict 模式禁止通过 New-Item 直接创建源码、测试或构建脚本（{p}）。"
                    ));
                }
            }
        }
        return None;
    }

    if cmd_name == "tee" {
        let mut i = cmd_idx + 1;
        while i < tokens.len() {
            let t = &tokens[i];
            if t.op {
                i += 2;
                continue;
            }
            if !t.quoted && t.value.starts_with('-') {
                i += 1;
                continue;
            }
            if is_dev_code_path_in_workspace(&t.value, false, workspace_roots, cwd) {
                return Some(format!(
                    "strict 模式禁止通过 tee 直接写入源码、测试或构建脚本（{}）。",
                    t.value
                ));
            }
            i += 1;
        }
        return None;
    }

    if cmd_name == "sed" || cmd_name == "perl" {
        let in_place = tokens[cmd_idx + 1..].iter().any(|t| {
            !t.quoted
                && t.value.starts_with('-')
                && t.value[1..]
                    .chars()
                    .take_while(|c| c.is_ascii_alphabetic())
                    .any(|c| c == 'i')
        });
        if in_place {
            let mut i = cmd_idx + 1;
            while i < tokens.len() {
                let t = &tokens[i];
                if t.op {
                    i += 2;
                    continue;
                }
                if !t.quoted && t.value.starts_with('-') {
                    i += 1;
                    continue;
                }
                if is_dev_code_path_in_workspace(&t.value, false, workspace_roots, cwd) {
                    return Some(format!(
                        "strict 模式禁止通过 {cmd_name} 原地修改源码、测试或构建脚本（{}）。",
                        t.value
                    ));
                }
                i += 1;
            }
        }
        return None;
    }

    if cmd_name == "apply_patch" {
        for t in extract_patch_targets(full_cmd) {
            if is_dev_code_path_in_workspace(&t.path, t.from_diff, workspace_roots, cwd) {
                return Some(format!(
                    "strict 模式禁止通过 shell 调用 apply_patch 直接修改源码、测试或构建脚本（{}）。",
                    t.path
                ));
            }
        }
        return None;
    }

    if matches!(cmd_name.as_str(), "node" | "python" | "python3" | "py") {
        for i in cmd_idx + 1..tokens.len() {
            let tok = &tokens[i];
            if !tok.quoted
                && matches!(tok.value.as_str(), "-e" | "--eval" | "-c")
                && let Some(script_tok) = tokens.get(i + 1)
                && inspect_inline_write_string(&script_tok.value, workspace_roots, cwd)
            {
                return Some(
                    "strict 模式禁止通过内联脚本直接写入源码、测试或构建脚本。".to_string(),
                );
            }
        }
    }

    None
}

const DOTNET_WRITE_METHODS: &[&str] = &[
    "::writealltext",
    "::writealllines",
    "::writeallbytes",
    "::appendalltext",
    "::appendalllines",
];

fn extract_first_call_arg(s: &str) -> String {
    let trimmed = s.trim_start();
    let bytes = trimmed.as_bytes();
    let Some(&first) = bytes.first() else {
        return String::new();
    };
    if first == b'\'' {
        let mut out = String::new();
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                break;
            }
            out.push(bytes[i] as char);
            i += 1;
        }
        return out;
    }
    if first == b'"' {
        let mut out = String::new();
        let mut i = 1;
        while i < bytes.len() {
            if (bytes[i] == b'`' || bytes[i] == b'\\') && bytes.get(i + 1) == Some(&b'"') {
                out.push('"');
                i += 2;
                continue;
            }
            if bytes[i] == b'"' {
                break;
            }
            out.push(bytes[i] as char);
            i += 1;
        }
        return out;
    }
    let end = trimmed.find([',', ')']).unwrap_or(trimmed.len());
    trimmed[..end].trim().to_string()
}

fn match_dotnet_file_write_prefix(slice: &str) -> Option<usize> {
    let lower = slice.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("[system.io.file]")
        .or_else(|| lower.strip_prefix("[io.file]"))?;
    let prefix_len = lower.len() - rest.len();
    for method in DOTNET_WRITE_METHODS {
        if let Some(after_method) = rest.strip_prefix(method) {
            let ws_len = after_method.len() - after_method.trim_start().len();
            if after_method[ws_len..].starts_with('(') {
                return Some(prefix_len + method.len() + ws_len + 1);
            }
        }
    }
    None
}

fn inspect_dotnet_file_write(
    raw_cmd: &str,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    let mut in_single = false;
    let mut in_double = false;
    let chars: Vec<(usize, char)> = raw_cmd.char_indices().collect();
    let mut idx = 0;

    while idx < chars.len() {
        let (byte_pos, ch) = chars[idx];
        let next = chars.get(idx + 1).map(|&(_, c)| c);
        if in_single {
            if ch == '\'' && next == Some('\'') {
                idx += 2;
                continue;
            }
            if ch == '\'' {
                in_single = false;
            }
            idx += 1;
            continue;
        }
        if in_double {
            if (ch == '\\' || ch == '`') && next == Some('"') {
                idx += 2;
                continue;
            }
            if ch == '"' {
                in_double = false;
            }
            idx += 1;
            continue;
        }
        if ch == '\'' {
            in_single = true;
            idx += 1;
            continue;
        }
        if ch == '"' {
            in_double = true;
            idx += 1;
            continue;
        }
        if ch == '['
            && let Some(arg_offset) = match_dotnet_file_write_prefix(&raw_cmd[byte_pos..])
        {
            let first_arg = extract_first_call_arg(&raw_cmd[byte_pos + arg_offset..]);
            if is_dev_code_path_in_workspace(&first_arg, false, workspace_roots, cwd) {
                return Some(format!(
                    "strict 模式禁止通过 .NET File API 直接写入源码、测试或构建脚本（{first_arg}）。"
                ));
            }
        }
        idx += 1;
    }
    None
}

enum UnwrappedCommand {
    Empty,
    String(String),
    Argv(Vec<ShellToken>, String),
}

fn unwrap_command_array(arr: &[Value]) -> UnwrappedCommand {
    let parts: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
    if parts.is_empty() {
        return UnwrappedCommand::Empty;
    }
    let first = extract_command_name(parts[0]);
    if matches!(
        first.as_str(),
        "pwsh" | "powershell" | "bash" | "sh" | "zsh" | "cmd"
    ) {
        for (i, part) in parts.iter().enumerate().skip(1) {
            let flag = part.to_ascii_lowercase();
            if matches!(flag.as_str(), "-c" | "-lc" | "-command" | "/c") && i + 1 < parts.len() {
                return UnwrappedCommand::String(parts[i + 1..].join(" "));
            }
        }
    }
    let text = parts.join(" ");
    let tokens = parts
        .into_iter()
        .map(|p| ShellToken {
            value: p.to_string(),
            quoted: false,
            op: false,
        })
        .collect();
    UnwrappedCommand::Argv(tokens, text)
}

fn inspect_shell_tool(
    tool_args: Option<&Value>,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    let owned_cmd: String;
    let raw_cmd = match tool_args? {
        Value::String(s) => s.as_str(),
        Value::Object(map) => {
            let val = map
                .get("CommandLine")
                .or_else(|| map.get("command"))
                .or_else(|| map.get("cmd"))
                .or_else(|| map.get("script"))?;
            match val {
                Value::String(s) => s.as_str(),
                Value::Array(arr) => match unwrap_command_array(arr) {
                    UnwrappedCommand::Empty => return None,
                    UnwrappedCommand::Argv(tokens, text) => {
                        return inspect_shell_segment(&tokens, &text, workspace_roots, cwd);
                    }
                    UnwrappedCommand::String(text) => {
                        owned_cmd = text;
                        owned_cmd.as_str()
                    }
                },
                _ => return None,
            }
        }
        _ => return None,
    };

    if raw_cmd.trim().is_empty() {
        return None;
    }
    if let Some(reason) = inspect_dotnet_file_write(raw_cmd, workspace_roots, cwd) {
        return Some(reason);
    }
    for seg in tokenize_command_segments(raw_cmd) {
        if let Some(reason) = inspect_shell_segment(&seg, raw_cmd, workspace_roots, cwd) {
            return Some(reason);
        }
    }
    None
}
