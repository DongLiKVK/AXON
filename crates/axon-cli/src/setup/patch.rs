//! Comment-preserving localized JSONC and TOML patchers (zero external dependencies).

use std::path::Path;

use serde_json::Value;

const UTF8_BOM: &str = "\u{feff}";

/// Strip `//` line comments and `/* ... */` block comments from JSONC while
/// preserving string literals, escapes, and line breaks for diagnostics.
pub fn strip_jsonc_comments(src: &str) -> Result<String, String> {
    let bytes = src.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0usize;
    let mut in_string = false;

    while i < bytes.len() {
        let ch = bytes[i];
        if in_string {
            if ch == b'\\' && i + 1 < bytes.len() {
                let start = i;
                i += 2;
                out.push_str(&src[start..i]);
                continue;
            }
            if ch == b'"' {
                in_string = false;
            }
            let Some(ch_str) = src[i..].chars().next() else {
                break;
            };
            out.push(ch_str);
            i += ch_str.len_utf8();
            continue;
        }
        if ch == b'"' {
            in_string = true;
            out.push('"');
            i += 1;
            continue;
        }
        if ch == b'/' && bytes.get(i + 1) == Some(&b'/') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                i += 1;
            }
            continue;
        }
        if ch == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    i += 2;
                    closed = true;
                    break;
                }
                if bytes[i] == b'\n' {
                    out.push('\n');
                } else if bytes[i] == b'\r' {
                    out.push('\r');
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated /* block comment in JSONC".to_string());
            }
            continue;
        }
        let Some(ch_str) = src[i..].chars().next() else {
            break;
        };
        out.push(ch_str);
        i += ch_str.len_utf8();
    }
    Ok(out)
}

/// Parse a JSONC file body into a JSON object map (accepting UTF-8 BOM and comments).
pub fn parse_jsonc_object(
    src: &str,
    path: &Path,
) -> Result<serde_json::Map<String, Value>, String> {
    let body = src.strip_prefix(UTF8_BOM).unwrap_or(src);
    let stripped = strip_jsonc_comments(body)
        .map_err(|e| format!("failed parsing JSONC '{}': {e}", path.display()))?;
    if stripped.trim().is_empty() {
        return Ok(serde_json::Map::new());
    }
    let val: Value = serde_json::from_str(&stripped)
        .map_err(|e| format!("invalid JSON in '{}': {e}", path.display()))?;
    match val {
        Value::Object(map) => Ok(map),
        _ => Err(format!("expected JSON object root in '{}'", path.display())),
    }
}

fn skip_ws_and_comments(src: &str, mut i: usize) -> Result<usize, String> {
    let bytes = src.as_bytes();
    while i < bytes.len() {
        match bytes[i] {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        i += 2;
                        closed = true;
                        break;
                    }
                    i += 1;
                }
                if !closed {
                    return Err("unterminated /* block comment".to_string());
                }
            }
            _ => break,
        }
    }
    Ok(i)
}

fn scan_string_end(src: &str, start: usize) -> Result<(usize, String), String> {
    let bytes = src.as_bytes();
    if bytes.get(start) != Some(&b'"') {
        return Err("expected string literal".to_string());
    }
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            i += 2;
            continue;
        }
        if bytes[i] == b'"' {
            let end = i + 1;
            let decoded: String = serde_json::from_str(&src[start..end])
                .map_err(|e| format!("invalid JSON string key: {e}"))?;
            return Ok((end, decoded));
        }
        i += 1;
    }
    Err("unterminated string literal".to_string())
}

fn scan_value_end(src: &str, start: usize) -> Result<usize, String> {
    let bytes = src.as_bytes();
    let i = skip_ws_and_comments(src, start)?;
    if i >= bytes.len() {
        return Err("unexpected EOF while scanning value".to_string());
    }
    match bytes[i] {
        b'"' => Ok(scan_string_end(src, i)?.0),
        b'{' | b'[' => {
            let mut depth = 0usize;
            let mut pos = i;
            while pos < bytes.len() {
                pos = skip_ws_and_comments(src, pos)?;
                if pos >= bytes.len() {
                    break;
                }
                match bytes[pos] {
                    b'"' => pos = scan_string_end(src, pos)?.0,
                    b'{' | b'[' => {
                        depth += 1;
                        pos += 1;
                    }
                    b'}' | b']' => {
                        depth -= 1;
                        pos += 1;
                        if depth == 0 {
                            return Ok(pos);
                        }
                    }
                    _ => pos += 1,
                }
            }
            Err("unterminated JSON container".to_string())
        }
        _ => {
            let mut pos = i;
            while pos < bytes.len() {
                match bytes[pos] {
                    b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n' => break,
                    b'/' if matches!(bytes.get(pos + 1), Some(b'/') | Some(b'*')) => break,
                    _ => pos += 1,
                }
            }
            Ok(pos)
        }
    }
}

struct TopLevelEntry {
    key_start: usize,
    value_start: usize,
    value_end: usize,
    key: String,
}

fn scan_top_level_object(src: &str) -> Result<(usize, usize, Vec<TopLevelEntry>), String> {
    let open = skip_ws_and_comments(src, 0)?;
    if src.as_bytes().get(open) != Some(&b'{') {
        return Err("expected top-level JSONC object".to_string());
    }
    let mut entries = Vec::new();
    let mut pos = skip_ws_and_comments(src, open + 1)?;
    let bytes = src.as_bytes();
    loop {
        pos = skip_ws_and_comments(src, pos)?;
        if pos >= bytes.len() {
            return Err("unterminated top-level JSONC object".to_string());
        }
        if bytes[pos] == b'}' {
            return Ok((open, pos, entries));
        }
        let key_start = pos;
        let (key_end, key) = scan_string_end(src, key_start)?;
        pos = skip_ws_and_comments(src, key_end)?;
        if bytes.get(pos) != Some(&b':') {
            return Err(format!("expected ':' after key '{key}'"));
        }
        let value_start = skip_ws_and_comments(src, pos + 1)?;
        let value_end = scan_value_end(src, value_start)?;
        entries.push(TopLevelEntry {
            key_start,
            value_start,
            value_end,
            key,
        });
        pos = skip_ws_and_comments(src, value_end)?;
        if bytes.get(pos) == Some(&b',') {
            pos += 1;
        }
    }
}

fn indent_value_after_first_line(rendered: &str, indent: &str, eol: &str) -> String {
    let mut lines = rendered.lines();
    let Some(first) = lines.next() else {
        return String::new();
    };
    let mut out = String::from(first);
    for line in lines {
        out.push_str(eol);
        out.push_str(indent);
        out.push_str(line);
    }
    out
}

fn line_indent_at(src: &str, byte_pos: usize) -> String {
    let line_start = src[..byte_pos].rfind('\n').map_or(0, |idx| idx + 1);
    src[line_start..byte_pos]
        .chars()
        .take_while(|c| *c == ' ' || *c == '\t')
        .collect()
}

fn validate_jsonc(candidate: &str) -> Result<(), String> {
    let stripped = strip_jsonc_comments(candidate)?;
    if stripped.trim().is_empty() {
        return Ok(());
    }
    serde_json::from_str::<Value>(&stripped)
        .map(|_| ())
        .map_err(|e| format!("patched JSONC failed validation: {e}"))
}

/// Locally update, insert, or remove a single top-level key in a JSONC object,
/// preserving surrounding comments, whitespace, indentation, and unrelated keys byte-for-byte.
pub fn patch_jsonc_top_level_key(
    original: &str,
    key: &str,
    replacement: Option<&Value>,
) -> Result<String, String> {
    let (bom, body) = if let Some(rest) = original.strip_prefix(UTF8_BOM) {
        (UTF8_BOM, rest)
    } else {
        ("", original)
    };
    let eol = if body.contains("\r\n") { "\r\n" } else { "\n" };
    let stripped = strip_jsonc_comments(body)?;
    if stripped.trim().is_empty() {
        return match replacement {
            None => Ok(original.to_string()),
            Some(val) => {
                let mut map = serde_json::Map::new();
                map.insert(key.to_string(), val.clone());
                let mut rendered =
                    serde_json::to_string_pretty(&Value::Object(map)).map_err(|e| e.to_string())?;
                if eol == "\r\n" {
                    rendered = rendered.replace('\n', "\r\n");
                }
                Ok(format!("{bom}{rendered}{eol}"))
            }
        };
    }

    let (_open, close, entries) = scan_top_level_object(body)?;
    let result = if let Some(idx) = entries.iter().position(|e| e.key == key) {
        let entry = &entries[idx];
        match replacement {
            Some(val) => {
                let indent = line_indent_at(body, entry.key_start);
                let pretty = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
                let indented = indent_value_after_first_line(&pretty, &indent, eol);
                format!(
                    "{}{}{}",
                    &body[..entry.value_start],
                    indented,
                    &body[entry.value_end..]
                )
            }
            None => remove_top_level_entry(body, &entries, idx)?,
        }
    } else {
        match replacement {
            None => return Ok(original.to_string()),
            Some(val) => insert_top_level_entry(body, close, &entries, key, val, eol)?,
        }
    };

    validate_jsonc(&result)?;
    Ok(format!("{bom}{result}"))
}

fn remove_top_level_entry(
    body: &str,
    entries: &[TopLevelEntry],
    idx: usize,
) -> Result<String, String> {
    let entry = &entries[idx];
    let after = skip_ws_and_comments(body, entry.value_end)?;
    let has_trailing_comma = body.as_bytes().get(after) == Some(&b',');
    let mut del_start = entry.key_start;
    let mut del_end = entry.value_end;

    if has_trailing_comma {
        del_end = after + 1;
        let line_start = body[..del_start].rfind('\n').map_or(0, |p| p + 1);
        if body[line_start..del_start]
            .bytes()
            .all(|b| b == b' ' || b == b'\t')
        {
            del_start = line_start;
        }
        let mut line_end = del_end;
        while matches!(body.as_bytes().get(line_end), Some(b' ' | b'\t')) {
            line_end += 1;
        }
        if body.as_bytes().get(line_end) == Some(&b'\r')
            && body.as_bytes().get(line_end + 1) == Some(&b'\n')
        {
            del_end = line_end + 2;
        } else if body.as_bytes().get(line_end) == Some(&b'\n') {
            del_end = line_end + 1;
        }
    } else if idx > 0 {
        let prev_after = skip_ws_and_comments(body, entries[idx - 1].value_end)?;
        if body.as_bytes().get(prev_after) == Some(&b',') {
            let mut out = String::with_capacity(body.len());
            out.push_str(&body[..prev_after]);
            out.push_str(&body[prev_after + 1..entry.key_start]);
            out.push_str(&body[entry.value_end..]);
            return Ok(out);
        }
    }
    Ok(format!("{}{}", &body[..del_start], &body[del_end..]))
}

fn insert_top_level_entry(
    body: &str,
    close: usize,
    entries: &[TopLevelEntry],
    key: &str,
    val: &Value,
    eol: &str,
) -> Result<String, String> {
    let indent = entries
        .first()
        .map(|e| line_indent_at(body, e.key_start))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "  ".to_string());
    let key_json = serde_json::to_string(key).map_err(|e| e.to_string())?;
    let val_pretty = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    let val_indented = indent_value_after_first_line(&val_pretty, &indent, eol);
    let close_indent = line_indent_at(body, close);

    if let Some(last) = entries.last() {
        let after_last = skip_ws_and_comments(body, last.value_end)?;
        let need_comma = body.as_bytes().get(after_last) != Some(&b',');
        let mut out = String::with_capacity(body.len() + val_indented.len() + 32);
        if need_comma {
            out.push_str(&body[..last.value_end]);
            out.push(',');
            out.push_str(&body[last.value_end..close]);
        } else {
            out.push_str(&body[..close]);
        }
        let line_prefix_blank = out
            .rfind('\n')
            .is_some_and(|p| out[p + 1..].bytes().all(|b| b == b' ' || b == b'\t'));
        if line_prefix_blank {
            let cut = out.rfind('\n').map_or(0, |p| p + 1);
            out.truncate(cut);
        } else if !out.ends_with('\n') {
            out.push_str(eol);
        }
        out.push_str(&format!(
            "{indent}{key_json}: {val_indented}{eol}{close_indent}"
        ));
        out.push_str(&body[close..]);
        Ok(out)
    } else {
        let mut out = String::with_capacity(body.len() + val_indented.len() + 32);
        out.push_str(&body[..close]);
        if !out.ends_with('\n') {
            out.push_str(eol);
        }
        out.push_str(&format!(
            "{indent}{key_json}: {val_indented}{eol}{close_indent}"
        ));
        out.push_str(&body[close..]);
        Ok(out)
    }
}

/// Locally update or insert key-value pairs inside a TOML `[section_header]`
/// while preserving all `#` comments, inline comments, and unrelated sections byte-for-byte.
pub fn patch_toml_table_section(
    original: &str,
    section_header: &str,
    kv_updates: &[(&str, String)],
) -> String {
    if kv_updates.is_empty() {
        return original.to_string();
    }
    let eol = if original.contains("\r\n") {
        "\r\n"
    } else {
        "\n"
    };
    let target_header = format!("[{section_header}]");
    let mut lines: Vec<String> = original.split(eol).map(str::to_string).collect();
    if original.ends_with(eol) && lines.last().is_some_and(String::is_empty) {
        lines.pop();
    }

    let sec_start = lines.iter().position(|l| l.trim() == target_header);
    let mut updated_keys = vec![false; kv_updates.len()];

    if let Some(start) = sec_start {
        let sec_end = lines
            .iter()
            .enumerate()
            .skip(start + 1)
            .find(|(_, l)| {
                let t = l.trim();
                t.starts_with('[') && t.ends_with(']')
            })
            .map_or(lines.len(), |(i, _)| i);
        for line in &mut lines[start + 1..sec_end] {
            let trimmed = line.trim_start();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Some((lhs, rhs)) = line.split_once('=') {
                let key = lhs.trim();
                if let Some((idx, (_, new_val))) =
                    kv_updates.iter().enumerate().find(|(_, (k, _))| *k == key)
                {
                    let inline_comment = find_toml_inline_comment(rhs);
                    let suffix = inline_comment.map_or_else(String::new, |c| format!(" {c}"));
                    *line = format!("{lhs}= {new_val}{suffix}");
                    updated_keys[idx] = true;
                }
            }
        }
        let mut insert_at = sec_end;
        while insert_at > start + 1 && lines[insert_at - 1].trim().is_empty() {
            insert_at -= 1;
        }
        for (idx, (k, v)) in kv_updates.iter().enumerate() {
            if !updated_keys[idx] {
                lines.insert(insert_at, format!("{k} = {v}"));
                insert_at += 1;
            }
        }
    } else {
        if !lines.is_empty() && !lines.last().is_some_and(|l| l.trim().is_empty()) {
            lines.push(String::new());
        }
        lines.push(target_header);
        for (k, v) in kv_updates {
            lines.push(format!("{k} = {v}"));
        }
    }

    let mut out = lines.join(eol);
    if !out.is_empty() && (original.ends_with(eol) || original.is_empty()) {
        out.push_str(eol);
    }
    out
}

fn find_toml_inline_comment(rhs: &str) -> Option<&str> {
    let mut in_single = false;
    let mut in_double = false;
    let bytes = rhs.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if in_double && i + 1 < bytes.len() => i += 2,
            b'\'' if !in_double => {
                in_single = !in_single;
                i += 1;
            }
            b'"' if !in_single => {
                in_double = !in_double;
                i += 1;
            }
            b'#' if !in_single && !in_double => return Some(rhs[i..].trim_end()),
            _ => i += 1,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn jsonc_patch_preserves_comments_on_update_insert_and_delete() {
        let src = "{\n  // keep header comment\n  \"theme\": \"dark\", /* inline */\n  \"keep\": \"https://example.com//not-a-comment\"\n}\n";
        let updated = patch_jsonc_top_level_key(src, "theme", Some(&json!("light"))).unwrap();
        assert!(updated.contains("// keep header comment"));
        assert!(updated.contains("/* inline */"));
        assert!(updated.contains("\"theme\": \"light\""));
        assert!(updated.contains("https://example.com//not-a-comment"));

        let inserted =
            patch_jsonc_top_level_key(&updated, "hooks", Some(&json!({"Pre": []}))).unwrap();
        assert!(inserted.contains("// keep header comment"));
        assert!(inserted.contains("\"hooks\""));
        assert!(inserted.contains("\"theme\": \"light\""));

        let deleted = patch_jsonc_top_level_key(&inserted, "theme", None).unwrap();
        assert!(deleted.contains("// keep header comment"));
        assert!(!deleted.contains("\"theme\""));
        assert!(deleted.contains("\"hooks\""));
    }

    #[test]
    fn jsonc_patch_handles_empty_and_crlf() {
        let created = patch_jsonc_top_level_key("", "hooks", Some(&json!({"a": 1}))).unwrap();
        let map = parse_jsonc_object(&created, Path::new("hooks.json")).unwrap();
        assert!(map.contains_key("hooks"));

        let crlf = "{\r\n  // c\r\n  \"a\": 1\r\n}\r\n";
        let patched = patch_jsonc_top_level_key(crlf, "b", Some(&json!(2))).unwrap();
        assert!(patched.contains("\r\n"));
        assert!(patched.contains("// c"));
    }

    #[test]
    fn toml_patch_preserves_comments_and_sections() {
        let src = "# top comment\n[other]\nkey = \"stay\" # keep\n\n[mcp.axon]\nurl = \"http://127.0.0.1:4771/mcp\" # endpoint\n";
        let patched = patch_toml_table_section(
            src,
            "mcp.axon",
            &[
                ("url", "\"http://127.0.0.1:4772/mcp\"".into()),
                ("enabled", "true".into()),
            ],
        );
        assert!(patched.contains("# top comment"));
        assert!(patched.contains("key = \"stay\" # keep"));
        assert!(patched.contains("url = \"http://127.0.0.1:4772/mcp\" # endpoint"));
        assert!(patched.contains("enabled = true"));

        let appended = patch_toml_table_section(&patched, "new_sec", &[("x", "1".into())]);
        assert!(appended.contains("[new_sec]\nx = 1\n"));
    }
}
