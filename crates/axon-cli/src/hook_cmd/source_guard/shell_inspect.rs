use std::path::{Path, PathBuf};

use serde_json::Value;

use super::super::{PS_PATH_FLAGS, PS_VALUE_FLAGS};
use super::{extract_patch_targets, is_dev_code_path_in_workspace};

#[derive(Debug, Clone)]
struct ShellToken {
    value: String,
    quoted: bool,
    op: bool,
}

fn flush_shell_token(current: &mut Vec<ShellToken>, buf: &mut String, quoted: &mut bool) {
    if !buf.is_empty() || *quoted {
        current.push(ShellToken {
            value: std::mem::take(buf),
            quoted: *quoted,
            op: false,
        });
        *quoted = false;
    }
}

fn push_shell_segment(
    segments: &mut Vec<Vec<ShellToken>>,
    current: &mut Vec<ShellToken>,
    buf: &mut String,
    quoted: &mut bool,
) {
    flush_shell_token(current, buf, quoted);
    if !current.is_empty() {
        segments.push(std::mem::take(current));
    }
}

fn consume_input_redirect(chars: &[char], i: &mut usize, current: &mut Vec<ShellToken>) {
    if chars.get(*i + 1).copied() == Some('<') {
        let op = match chars.get(*i + 2).copied() {
            Some('<') => {
                *i += 3;
                "<<<"
            }
            Some('-') => {
                *i += 3;
                "<<-"
            }
            _ => {
                *i += 2;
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
        *i += 1;
    }
}

fn consume_output_redirect(
    chars: &[char],
    i: &mut usize,
    current: &mut Vec<ShellToken>,
    buf: &mut String,
    token_quoted: &mut bool,
) {
    let next = chars.get(*i + 1).copied();
    let prefix = if !*token_quoted && matches!(buf.as_str(), "1" | "2" | "&" | "*") {
        std::mem::take(buf)
    } else {
        flush_shell_token(current, buf, token_quoted);
        String::new()
    };
    let (value, step) = if next == Some('&')
        && let Some(digit) = chars.get(*i + 2).copied()
        && digit.is_ascii_digit()
    {
        (format!("{prefix}>&{digit}"), 3)
    } else if next == Some('>') {
        (format!("{prefix}>>"), 2)
    } else if next == Some('|') {
        (format!("{prefix}>|"), 2)
    } else {
        (format!("{prefix}>"), 1)
    };
    current.push(ShellToken {
        value,
        quoted: false,
        op: true,
    });
    *i += step;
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
                push_shell_segment(&mut segments, &mut current, &mut buf, &mut token_quoted);
                i += 1;
            }
            '&' if next == Some('&') => {
                push_shell_segment(&mut segments, &mut current, &mut buf, &mut token_quoted);
                i += 2;
            }
            '|' if next == Some('|') => {
                push_shell_segment(&mut segments, &mut current, &mut buf, &mut token_quoted);
                i += 2;
            }
            '|' => {
                push_shell_segment(&mut segments, &mut current, &mut buf, &mut token_quoted);
                i += 1;
            }
            c if c.is_whitespace() => {
                flush_shell_token(&mut current, &mut buf, &mut token_quoted);
                i += 1;
            }
            '<' => {
                flush_shell_token(&mut current, &mut buf, &mut token_quoted);
                consume_input_redirect(&chars, &mut i, &mut current);
            }
            '>' => {
                consume_output_redirect(&chars, &mut i, &mut current, &mut buf, &mut token_quoted);
            }
            _ => {
                buf.push(ch);
                i += 1;
            }
        }
    }

    push_shell_segment(&mut segments, &mut current, &mut buf, &mut token_quoted);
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

fn inspect_new_item_segment(
    tokens: &[ShellToken],
    cmd_idx: usize,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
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
    None
}

fn find_first_dev_target_arg<'a>(
    tokens: &'a [ShellToken],
    start_idx: usize,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<&'a str> {
    let mut i = start_idx;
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
            return Some(&t.value);
        }
        i += 1;
    }
    None
}

fn inspect_inline_script_segment(
    tokens: &[ShellToken],
    cmd_idx: usize,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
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
    None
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
        return inspect_new_item_segment(tokens, cmd_idx, workspace_roots, cwd);
    }

    if cmd_name == "tee" {
        return find_first_dev_target_arg(tokens, cmd_idx + 1, workspace_roots, cwd).map(|target| {
            format!("strict 模式禁止通过 tee 直接写入源码、测试或构建脚本（{target}）。")
        });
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
            return find_first_dev_target_arg(tokens, cmd_idx + 1, workspace_roots, cwd).map(
                |target| {
                    format!(
                        "strict 模式禁止通过 {cmd_name} 原地修改源码、测试或构建脚本（{target}）。"
                    )
                },
            );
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
        return inspect_inline_script_segment(tokens, cmd_idx, workspace_roots, cwd);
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

pub(super) fn inspect_shell_tool(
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
