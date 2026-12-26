//! Lightweight deterministic lexical stripping and delimiter balance scanners for Rust and JS.

pub(super) fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

pub(super) fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn strip_rust_block_comment(b: &[u8], i: &mut usize, out: &mut Vec<u8>) {
    out.push(b' ');
    out.push(b' ');
    *i += 2;
    let mut depth = 1usize;
    while *i < b.len() && depth > 0 {
        if b[*i] == b'\n' {
            out.push(b'\n');
            *i += 1;
        } else if b[*i] == b'/' && b.get(*i + 1) == Some(&b'*') {
            depth += 1;
            out.push(b' ');
            out.push(b' ');
            *i += 2;
        } else if b[*i] == b'*' && b.get(*i + 1) == Some(&b'/') {
            depth -= 1;
            out.push(b' ');
            out.push(b' ');
            *i += 2;
        } else {
            out.push(b' ');
            *i += 1;
        }
    }
}

fn try_strip_rust_raw_string(b: &[u8], i: &mut usize, out: &mut Vec<u8>) -> bool {
    let ch = b[*i];
    let r_pos = if ch == b'r' { *i } else { *i + 1 };
    let mut j = r_pos + 1;
    let mut hashes = 0usize;
    while j < b.len() && b[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if b.get(j) != Some(&b'"') {
        return false;
    }
    out.extend_from_slice(b"\"\"");
    *i = j + 1;
    while *i < b.len() {
        if b[*i] == b'\n' {
            out.push(b'\n');
            *i += 1;
            continue;
        }
        if b[*i] == b'"'
            && *i + 1 + hashes <= b.len()
            && b[*i + 1..*i + 1 + hashes].iter().all(|&x| x == b'#')
        {
            *i += 1 + hashes;
            break;
        }
        *i += 1;
    }
    true
}

fn strip_rust_quoted_string(b: &[u8], i: &mut usize, out: &mut Vec<u8>) {
    let ch = b[*i];
    out.extend_from_slice(b"\"\"");
    *i += if ch == b'"' { 1 } else { 2 };
    while *i < b.len() {
        if b[*i] == b'\\' && *i + 1 < b.len() {
            if b[*i + 1] == b'\n' {
                out.push(b'\n');
            }
            *i += 2;
            continue;
        }
        if b[*i] == b'\n' {
            out.push(b'\n');
            *i += 1;
            continue;
        }
        if b[*i] == b'"' {
            *i += 1;
            break;
        }
        *i += 1;
    }
}

fn strip_rust_char_or_lifetime(src: &str, b: &[u8], i: &mut usize, out: &mut Vec<u8>) {
    let ch = b[*i];
    let q_pos = if ch == b'\'' { *i } else { *i + 1 };
    if b.get(q_pos + 1) == Some(&b'\\') {
        let mut j = q_pos + 2;
        let mut closed = false;
        while j < b.len() && j <= q_pos + 10 && b[j] != b'\n' {
            if b[j] == b'\'' {
                closed = true;
                *i = j + 1;
                break;
            }
            j += 1;
        }
        if closed {
            out.extend_from_slice(b"''");
            return;
        }
        out.push(ch);
        *i += 1;
        return;
    }
    if let Some(&next_b) = b.get(q_pos + 1)
        && next_b != b'\n'
    {
        let rest = &src[q_pos + 1..];
        if let Some(first_ch) = rest.chars().next() {
            let after = q_pos + 1 + first_ch.len_utf8();
            if b.get(after) == Some(&b'\'') {
                out.extend_from_slice(b"''");
                *i = after + 1;
                return;
            }
        }
    }
    // Lifetime or loop label marker.
    out.push(ch);
    *i += 1;
}

pub(super) fn strip_rust_comments_and_strings(src: &str) -> String {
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
            strip_rust_block_comment(b, &mut i, &mut out);
            continue;
        }
        // Raw string `r#"..."#` / `br#"..."#` / `cr#"..."#`
        if (ch == b'r'
            || (ch == b'b' && b.get(i + 1) == Some(&b'r'))
            || (ch == b'c' && b.get(i + 1) == Some(&b'r')))
            && (i == 0 || !is_ident_char(b[i - 1]))
            && try_strip_rust_raw_string(b, &mut i, &mut out)
        {
            continue;
        }
        // Normal / byte / c-string `"..."` / `b"..."` / `c"..."`
        if ch == b'"'
            || ((ch == b'b' || ch == b'c')
                && b.get(i + 1) == Some(&b'"')
                && (i == 0 || !is_ident_char(b[i - 1])))
        {
            strip_rust_quoted_string(b, &mut i, &mut out);
            continue;
        }
        // Char / byte char literal vs lifetime (`'a` vs `'a'` vs `'\n'` vs `b'x'`)
        if ch == b'\''
            || (ch == b'b' && b.get(i + 1) == Some(&b'\'') && (i == 0 || !is_ident_char(b[i - 1])))
        {
            strip_rust_char_or_lifetime(src, b, &mut i, &mut out);
            continue;
        }
        out.push(ch);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn strip_js_template_continuation(
    b: &[u8],
    i: &mut usize,
    out: &mut Vec<u8>,
    template_brace_stack: &mut Vec<usize>,
) {
    out.push(b' ');
    *i += 1;
    let mut found_interp = false;
    while *i < b.len() {
        if b[*i] == b'\\' && *i + 1 < b.len() {
            if b[*i + 1] == b'\n' {
                out.push(b'\n');
            }
            *i += 2;
            continue;
        }
        if b[*i] == b'$' && b.get(*i + 1) == Some(&b'{') {
            template_brace_stack.push(0);
            out.push(b' ');
            out.push(b' ');
            *i += 2;
            found_interp = true;
            break;
        }
        if b[*i] == b'`' {
            out.push(b' ');
            *i += 1;
            break;
        }
        if b[*i] == b'\n' {
            out.push(b'\n');
        } else {
            out.push(b' ');
        }
        *i += 1;
    }
    let _ = found_interp;
}

fn strip_js_block_comment(b: &[u8], i: &mut usize, out: &mut Vec<u8>) {
    out.push(b' ');
    out.push(b' ');
    *i += 2;
    while *i < b.len() {
        if b[*i] == b'\n' {
            out.push(b'\n');
            *i += 1;
        } else if b[*i] == b'*' && b.get(*i + 1) == Some(&b'/') {
            out.push(b' ');
            out.push(b' ');
            *i += 2;
            break;
        } else {
            out.push(b' ');
            *i += 1;
        }
    }
}

fn strip_js_quoted_string(b: &[u8], i: &mut usize, out: &mut Vec<u8>) {
    let quote = b[*i];
    out.extend_from_slice(b"\"\"");
    *i += 1;
    while *i < b.len() {
        if b[*i] == b'\\' && *i + 1 < b.len() {
            if b[*i + 1] == b'\n' {
                out.push(b'\n');
            }
            *i += 2;
            continue;
        }
        if b[*i] == b'\n' {
            out.push(b'\n');
            *i += 1;
            break;
        }
        if b[*i] == quote {
            *i += 1;
            break;
        }
        *i += 1;
    }
}

fn strip_js_template_start(
    b: &[u8],
    i: &mut usize,
    out: &mut Vec<u8>,
    template_brace_stack: &mut Vec<usize>,
) {
    let start_out = out.len();
    *i += 1;
    let mut has_interp = false;
    while *i < b.len() {
        if b[*i] == b'\\' && *i + 1 < b.len() {
            if b[*i + 1] == b'\n' {
                out.push(b'\n');
            }
            *i += 2;
            continue;
        }
        if b[*i] == b'$' && b.get(*i + 1) == Some(&b'{') {
            has_interp = true;
            template_brace_stack.push(0);
            out.push(b' ');
            out.push(b' ');
            *i += 2;
            break;
        }
        if b[*i] == b'`' {
            *i += 1;
            break;
        }
        if b[*i] == b'\n' {
            out.push(b'\n');
        }
        *i += 1;
    }
    if !has_interp {
        let newlines: usize = out[start_out..].iter().filter(|&&x| x == b'\n').count();
        out.truncate(start_out);
        out.extend_from_slice(b"\"\"");
        out.extend(std::iter::repeat_n(b'\n', newlines));
    }
}

pub(super) fn strip_js_comments_and_strings(src: &str) -> String {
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
                strip_js_template_continuation(b, &mut i, &mut out, &mut template_brace_stack);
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
            strip_js_block_comment(b, &mut i, &mut out);
            continue;
        }
        if ch == b'\'' || ch == b'"' {
            strip_js_quoted_string(b, &mut i, &mut out);
            continue;
        }
        if ch == b'`' {
            strip_js_template_start(b, &mut i, &mut out, &mut template_brace_stack);
            continue;
        }
        out.push(ch);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(super) fn find_conflict_marker(src: &str) -> Option<usize> {
    for (idx, line) in src.lines().enumerate() {
        if line.starts_with("<<<<<<<") || line.starts_with(">>>>>>>") {
            return Some(idx + 1);
        }
    }
    None
}

struct LexCursor {
    i: usize,
    line: usize,
    col: usize,
}

impl LexCursor {
    fn new() -> Self {
        Self {
            i: 0,
            line: 1,
            col: 1,
        }
    }

    fn advance_newline(&mut self) {
        self.line += 1;
        self.col = 1;
        self.i += 1;
    }

    fn advance_cols(&mut self, n: usize) {
        self.i += n;
        self.col += n;
    }
}

fn check_delimiter_byte(
    ch: u8,
    line: usize,
    col: usize,
    stack: &mut Vec<(u8, usize, usize)>,
) -> Result<(), String> {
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
    Ok(())
}

fn check_unclosed_delimiter(stack: &mut Vec<(u8, usize, usize)>) -> Result<(), String> {
    if let Some((open, ol, oc)) = stack.pop() {
        return Err(format!(
            "unclosed delimiter `{}` opened at {ol}:{oc}",
            open as char
        ));
    }
    Ok(())
}

fn scan_rust_block_comment(b: &[u8], cur: &mut LexCursor) -> Result<(), String> {
    let (sl, sc) = (cur.line, cur.col);
    cur.advance_cols(2);
    let mut depth = 1usize;
    while cur.i < b.len() && depth > 0 {
        if b[cur.i] == b'\n' {
            cur.advance_newline();
        } else if b[cur.i] == b'/' && b.get(cur.i + 1) == Some(&b'*') {
            depth += 1;
            cur.advance_cols(2);
        } else if b[cur.i] == b'*' && b.get(cur.i + 1) == Some(&b'/') {
            depth -= 1;
            cur.advance_cols(2);
        } else {
            cur.advance_cols(1);
        }
    }
    if depth > 0 {
        return Err(format!("unterminated block comment opened at {sl}:{sc}"));
    }
    Ok(())
}

fn try_scan_rust_raw_string(b: &[u8], cur: &mut LexCursor) -> Result<bool, String> {
    let ch = b[cur.i];
    let r_pos = if ch == b'r' { cur.i } else { cur.i + 1 };
    let mut j = r_pos + 1;
    let mut hashes = 0usize;
    while j < b.len() && b[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if b.get(j) != Some(&b'"') {
        return Ok(false);
    }
    let (sl, sc) = (cur.line, cur.col);
    cur.advance_cols(j + 1 - cur.i);
    let mut closed = false;
    while cur.i < b.len() {
        if b[cur.i] == b'\n' {
            cur.advance_newline();
            continue;
        }
        if b[cur.i] == b'"'
            && cur.i + 1 + hashes <= b.len()
            && b[cur.i + 1..cur.i + 1 + hashes].iter().all(|&x| x == b'#')
        {
            cur.advance_cols(1 + hashes);
            closed = true;
            break;
        }
        cur.advance_cols(1);
    }
    if !closed {
        return Err(format!("unterminated raw string opened at {sl}:{sc}"));
    }
    Ok(true)
}

fn scan_rust_quoted_string(b: &[u8], cur: &mut LexCursor) -> Result<(), String> {
    let ch = b[cur.i];
    let (sl, sc) = (cur.line, cur.col);
    cur.advance_cols(if ch == b'"' { 1 } else { 2 });
    let mut closed = false;
    while cur.i < b.len() {
        if b[cur.i] == b'\\' && cur.i + 1 < b.len() {
            if b[cur.i + 1] == b'\n' {
                cur.line += 1;
                cur.col = 1;
            } else {
                cur.col += 2;
            }
            cur.i += 2;
            continue;
        }
        if b[cur.i] == b'\n' {
            cur.advance_newline();
            continue;
        }
        if b[cur.i] == b'"' {
            cur.advance_cols(1);
            closed = true;
            break;
        }
        cur.advance_cols(1);
    }
    if !closed {
        return Err(format!("unterminated string literal opened at {sl}:{sc}"));
    }
    Ok(())
}

fn scan_rust_char_or_lifetime(src: &str, b: &[u8], cur: &mut LexCursor) -> Result<(), String> {
    if b.get(cur.i + 1) == Some(&b'\\') {
        let (sl, sc) = (cur.line, cur.col);
        let mut j = cur.i + 2;
        let mut closed = false;
        while j < b.len() && j <= cur.i + 10 && b[j] != b'\n' {
            if b[j] == b'\'' {
                closed = true;
                cur.advance_cols(j + 1 - cur.i);
                break;
            }
            j += 1;
        }
        if !closed {
            return Err(format!("unterminated char literal at {sl}:{sc}"));
        }
        return Ok(());
    }
    if let Some(&next_b) = b.get(cur.i + 1)
        && next_b != b'\n'
    {
        // Single UTF-8 char literal ends with `'` right after that char.
        let rest = &src[cur.i + 1..];
        if let Some(first_ch) = rest.chars().next() {
            let after = cur.i + 1 + first_ch.len_utf8();
            if b.get(after) == Some(&b'\'') {
                cur.advance_cols(after + 1 - cur.i);
                return Ok(());
            }
        }
    }
    // Otherwise treat as lifetime / loop label marker.
    cur.advance_cols(1);
    Ok(())
}

/// Deterministic Rust lexical scanner checking strings (normal/byte/raw), char vs lifetime,
/// `//` and nested `/* */` comments, and balanced `()[]{}`.
pub fn check_rust_lexical_balance(src: &str) -> Result<(), String> {
    let b = src.as_bytes();
    let mut cur = LexCursor::new();
    let mut stack: Vec<(u8, usize, usize)> = Vec::new();

    while cur.i < b.len() {
        let ch = b[cur.i];
        if ch == b'\n' {
            cur.advance_newline();
            continue;
        }
        if ch == b'/' && b.get(cur.i + 1) == Some(&b'/') {
            while cur.i < b.len() && b[cur.i] != b'\n' {
                cur.advance_cols(1);
            }
            continue;
        }
        if ch == b'/' && b.get(cur.i + 1) == Some(&b'*') {
            scan_rust_block_comment(b, &mut cur)?;
            continue;
        }
        if (ch == b'r'
            || (ch == b'b' && b.get(cur.i + 1) == Some(&b'r'))
            || (ch == b'c' && b.get(cur.i + 1) == Some(&b'r')))
            && (cur.i == 0 || !is_ident_char(b[cur.i - 1]))
            && try_scan_rust_raw_string(b, &mut cur)?
        {
            continue;
        }
        if ch == b'"'
            || (ch == b'b'
                && b.get(cur.i + 1) == Some(&b'"')
                && (cur.i == 0 || !is_ident_char(b[cur.i - 1])))
        {
            scan_rust_quoted_string(b, &mut cur)?;
            continue;
        }
        if ch == b'\'' {
            scan_rust_char_or_lifetime(src, b, &mut cur)?;
            continue;
        }
        check_delimiter_byte(ch, cur.line, cur.col, &mut stack)?;
        cur.advance_cols(1);
    }

    check_unclosed_delimiter(&mut stack)
}

fn scan_js_block_comment(b: &[u8], cur: &mut LexCursor) -> Result<(), String> {
    let (sl, sc) = (cur.line, cur.col);
    cur.advance_cols(2);
    let mut closed = false;
    while cur.i < b.len() {
        if b[cur.i] == b'\n' {
            cur.advance_newline();
        } else if b[cur.i] == b'*' && b.get(cur.i + 1) == Some(&b'/') {
            cur.advance_cols(2);
            closed = true;
            break;
        } else {
            cur.advance_cols(1);
        }
    }
    if !closed {
        return Err(format!("unterminated block comment opened at {sl}:{sc}"));
    }
    Ok(())
}

fn scan_js_string_or_template(b: &[u8], cur: &mut LexCursor) -> Result<(), String> {
    let quote = b[cur.i];
    let (sl, sc) = (cur.line, cur.col);
    cur.advance_cols(1);
    let mut closed = false;
    while cur.i < b.len() {
        if b[cur.i] == b'\\' && cur.i + 1 < b.len() {
            if b[cur.i + 1] == b'\n' {
                cur.line += 1;
                cur.col = 1;
            } else {
                cur.col += 2;
            }
            cur.i += 2;
            continue;
        }
        if b[cur.i] == b'\n' {
            if quote != b'`' {
                return Err(format!("unterminated string literal opened at {sl}:{sc}"));
            }
            cur.advance_newline();
            continue;
        }
        if b[cur.i] == quote {
            cur.advance_cols(1);
            closed = true;
            break;
        }
        cur.advance_cols(1);
    }
    if !closed {
        return Err(format!(
            "unterminated {} literal opened at {sl}:{sc}",
            if quote == b'`' { "template" } else { "string" }
        ));
    }
    Ok(())
}

/// Deterministic JS lexical scanner checking quotes, template literals, comments, and `()[]{}`.
pub fn check_js_lexical_balance(src: &str) -> Result<(), String> {
    let b = src.as_bytes();
    let mut cur = LexCursor::new();
    let mut stack: Vec<(u8, usize, usize)> = Vec::new();

    while cur.i < b.len() {
        let ch = b[cur.i];
        if ch == b'\n' {
            cur.advance_newline();
            continue;
        }
        if ch == b'/' && b.get(cur.i + 1) == Some(&b'/') {
            while cur.i < b.len() && b[cur.i] != b'\n' {
                cur.advance_cols(1);
            }
            continue;
        }
        if ch == b'/' && b.get(cur.i + 1) == Some(&b'*') {
            scan_js_block_comment(b, &mut cur)?;
            continue;
        }
        if matches!(ch, b'\'' | b'"' | b'`') {
            scan_js_string_or_template(b, &mut cur)?;
            continue;
        }
        check_delimiter_byte(ch, cur.line, cur.col, &mut stack)?;
        cur.advance_cols(1);
    }

    check_unclosed_delimiter(&mut stack)
}
