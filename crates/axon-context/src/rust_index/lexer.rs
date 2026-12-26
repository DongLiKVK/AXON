//! Lexer and token-navigation helpers for the Rust source indexer.

use std::collections::BTreeSet;

#[derive(Debug, Clone)]
pub(super) struct RustTok {
    pub(super) text: String,
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) is_string: bool,
}

pub(super) fn lex_rust_top_tokens(src: &str) -> Vec<RustTok> {
    let b = src.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < b.len() {
        let ch = b[i];
        if ch.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'/') {
            i = skip_line_comment(b, i);
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'*') {
            i = skip_block_comment(b, i);
            continue;
        }
        if let Some((tok, next)) = try_lex_raw_string(b, i) {
            out.push(tok);
            i = next;
            continue;
        }
        if ch == b'"' || (ch == b'b' && b.get(i + 1) == Some(&b'"')) {
            let (tok, next) = lex_quoted_string(b, i);
            out.push(tok);
            i = next;
            continue;
        }
        if ch == b'\'' {
            let (tok, next) = lex_char_or_lifetime(src, b, i);
            out.push(tok);
            i = next;
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == b'_' {
            let (tok, next) = lex_ident(src, b, i);
            out.push(tok);
            i = next;
            continue;
        }
        let next_end = src[i..]
            .chars()
            .next()
            .map(|c| i + c.len_utf8())
            .unwrap_or(i + 1);
        out.push(RustTok {
            text: src[i..next_end].to_string(),
            start: i,
            end: next_end,
            is_string: false,
        });
        i = next_end;
    }
    out
}

fn skip_line_comment(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && b[i] != b'\n' {
        i += 1;
    }
    i
}

fn skip_block_comment(b: &[u8], mut i: usize) -> usize {
    i += 2;
    let mut depth = 1usize;
    while i < b.len() && depth > 0 {
        if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
        } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

fn try_lex_raw_string(b: &[u8], i: usize) -> Option<(RustTok, usize)> {
    let ch = b[i];
    let is_prefix = ch == b'r'
        || (ch == b'b' && b.get(i + 1) == Some(&b'r'))
        || (ch == b'c' && b.get(i + 1) == Some(&b'r'));
    if !is_prefix || (i > 0 && (b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_')) {
        return None;
    }
    let r_pos = if ch == b'r' { i } else { i + 1 };
    let mut j = r_pos + 1;
    let mut hashes = 0usize;
    while j < b.len() && b[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if b.get(j) != Some(&b'"') {
        return None;
    }
    let mut cur = j + 1;
    while cur < b.len() {
        if b[cur] == b'"'
            && cur + 1 + hashes <= b.len()
            && b[cur + 1..cur + 1 + hashes].iter().all(|&x| x == b'#')
        {
            cur += 1 + hashes;
            break;
        }
        cur += 1;
    }
    Some((
        RustTok {
            text: String::new(),
            start: i,
            end: cur,
            is_string: true,
        },
        cur,
    ))
}

fn lex_quoted_string(b: &[u8], start: usize) -> (RustTok, usize) {
    let mut i = start + if b[start] == b'"' { 1 } else { 2 };
    while i < b.len() {
        if b[i] == b'\\' {
            i = (i + 2).min(b.len());
            continue;
        }
        if b[i] == b'"' {
            i += 1;
            break;
        }
        i += 1;
    }
    (
        RustTok {
            text: String::new(),
            start,
            end: i,
            is_string: true,
        },
        i,
    )
}

fn lex_char_or_lifetime(src: &str, b: &[u8], start: usize) -> (RustTok, usize) {
    if b.get(start + 1) == Some(&b'\\') {
        let mut i = start + 2;
        while i < b.len() && i <= start + 10 && b[i] != b'\'' {
            i += 1;
        }
        if i < b.len() && b[i] == b'\'' {
            i += 1;
        }
        return (
            RustTok {
                text: "'".into(),
                start,
                end: i,
                is_string: false,
            },
            i,
        );
    }
    if let Some(first_ch) = src[start + 1..].chars().next() {
        let after = start + 1 + first_ch.len_utf8();
        if b.get(after) == Some(&b'\'') {
            let end = after + 1;
            return (
                RustTok {
                    text: "'".into(),
                    start,
                    end,
                    is_string: false,
                },
                end,
            );
        }
    }
    let end = start + 1;
    (
        RustTok {
            text: "'".into(),
            start,
            end,
            is_string: false,
        },
        end,
    )
}

fn lex_ident(src: &str, b: &[u8], start: usize) -> (RustTok, usize) {
    let mut i = start + 1;
    while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
        i += 1;
    }
    (
        RustTok {
            text: src[start..i].to_string(),
            start,
            end: i,
            is_string: false,
        },
        i,
    )
}

pub(super) fn collect_idents_in_slice(slice: &str) -> BTreeSet<String> {
    let mut idents = BTreeSet::new();
    let bytes = slice.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let ch = bytes[i];
        // Skip comments and strings quickly.
        if ch == b'/' && bytes.get(i + 1) == Some(&b'/') {
            i = skip_line_comment(bytes, i);
            continue;
        }
        if ch == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i = skip_block_comment(bytes, i);
            continue;
        }
        if ch == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i += 2;
                    continue;
                }
                if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &slice[start..i];
            if !is_rust_keyword(word) {
                idents.insert(word.to_string());
            }
            continue;
        }
        i += 1;
    }
    idents
}

fn is_rust_keyword(w: &str) -> bool {
    matches!(
        w,
        "as" | "async"
            | "await"
            | "break"
            | "const"
            | "continue"
            | "crate"
            | "dyn"
            | "else"
            | "enum"
            | "extern"
            | "false"
            | "fn"
            | "for"
            | "if"
            | "impl"
            | "in"
            | "let"
            | "loop"
            | "match"
            | "mod"
            | "move"
            | "mut"
            | "pub"
            | "ref"
            | "return"
            | "self"
            | "Self"
            | "static"
            | "struct"
            | "super"
            | "trait"
            | "true"
            | "type"
            | "unsafe"
            | "use"
            | "where"
            | "while"
    )
}

pub(super) fn is_ident_like(s: &str) -> bool {
    let mut bytes = s.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub(super) fn find_matching_delim(
    tokens: &[RustTok],
    open_idx: usize,
    open: &str,
    close: &str,
) -> Option<usize> {
    let mut depth = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(open_idx) {
        if tok.text == open {
            depth += 1;
        } else if tok.text == close {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

pub(super) fn find_semi_top(tokens: &[RustTok], start: usize) -> Option<usize> {
    let mut brace = 0usize;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(start) {
        match tok.text.as_str() {
            "{" => brace += 1,
            "}" => brace = brace.saturating_sub(1),
            "(" => paren += 1,
            ")" => paren = paren.saturating_sub(1),
            "[" => bracket += 1,
            "]" => bracket = bracket.saturating_sub(1),
            ";" if brace == 0 && paren == 0 && bracket == 0 => return Some(i),
            _ => {}
        }
    }
    None
}

pub(super) fn find_next_top_token(tokens: &[RustTok], start: usize, needle: &str) -> Option<usize> {
    let mut paren = 0usize;
    let mut bracket = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(start) {
        if paren == 0 && bracket == 0 && tok.text == needle {
            return Some(i);
        }
        match tok.text.as_str() {
            "(" => paren += 1,
            ")" => paren = paren.saturating_sub(1),
            "[" => bracket += 1,
            "]" => bracket = bracket.saturating_sub(1),
            ";" if paren == 0 && bracket == 0 => return None,
            _ => {}
        }
    }
    None
}

pub(super) fn find_item_end(tokens: &[RustTok], start: usize, kw: &str) -> Option<usize> {
    let needs_semi = matches!(kw, "type" | "const" | "static");
    let mut paren = 0usize;
    let mut bracket = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(start) {
        match tok.text.as_str() {
            "(" => paren += 1,
            ")" => paren = paren.saturating_sub(1),
            "[" => bracket += 1,
            "]" => bracket = bracket.saturating_sub(1),
            ";" if paren == 0 && bracket == 0 => return Some(i),
            "{" if paren == 0 && bracket == 0 && !needs_semi => {
                return find_matching_delim(tokens, i, "{", "}");
            }
            _ => {}
        }
    }
    None
}
