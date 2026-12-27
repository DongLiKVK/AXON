//! Deterministic, zero-new-dependency L0 outbound credential and secret scanner/redactor.
//!
//! Never stores, formats, or returns matched raw secret values in summaries or error diagnostics.

use serde::{Deserialize, Serialize};

/// Confidence tier assigned to a detected secret span.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretConfidence {
    /// Low-entropy test fixture, placeholder literal, or regex/pattern definition.
    LowPlaceholder,
    /// High-confidence credential, private key, or high-entropy token.
    High,
}

/// Policy applied when outbound text matches one or more credential patterns.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboundSecretPolicy {
    /// Block the request pre-send without opening a socket or spawning a subprocess.
    #[default]
    Block,
    /// Replace matched secret spans with `<REDACTED:<category>>` placeholders before sending.
    Redact,
    /// Block on `SecretConfidence::High`; redact only `SecretConfidence::LowPlaceholder`
    /// spans into `[REDACTED_PLACEHOLDER:<category>]` and allow with audit counts.
    TieredRedact,
}

impl OutboundSecretPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::Redact => "redact",
            Self::TieredRedact => "tiered_redact",
        }
    }
}

/// Byte span, confidence tier, and rule category of one detected secret (omits raw value).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretMatch {
    pub category: &'static str,
    pub confidence: SecretConfidence,
    pub start: usize,
    pub end: usize,
}

/// Result of running L0 outbound secret scanning against text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct L0ScanResult {
    pub hits: usize,
    pub categories: Vec<&'static str>,
    pub redacted_text: Option<String>,
    pub blocked: bool,
    pub high_hits: usize,
    pub placeholder_redacted_hits: usize,
}

impl L0ScanResult {
    pub fn is_clean(&self) -> bool {
        self.hits == 0
    }
    pub fn is_blocked(&self) -> bool {
        self.blocked
    }
    pub fn categories_csv(&self) -> String {
        self.categories.join(",")
    }
}

/// Ready-to-act outbound gating decision for upper layers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundGateDecision {
    AllowOriginal,
    AllowRedacted { text: String, scan: L0ScanResult },
    Block { scan: L0ScanResult },
}

/// Evaluate `text` under `policy` and return a ready-to-act gating decision.
pub fn evaluate_outbound_text(text: &str, policy: OutboundSecretPolicy) -> OutboundGateDecision {
    let scan = scan_outbound_text(text, policy);
    if scan.is_clean() {
        return OutboundGateDecision::AllowOriginal;
    }
    if scan.blocked {
        return OutboundGateDecision::Block { scan };
    }
    let text = scan.redacted_text.clone().unwrap_or_else(|| text.into());
    OutboundGateDecision::AllowRedacted { text, scan }
}

/// Return `true` when `policy` requires blocking `text` before outbound send.
pub fn should_block_outbound(text: &str, policy: OutboundSecretPolicy) -> bool {
    scan_outbound_text(text, policy).blocked
}

/// Scan `text` in linear time for common credentials, tokens, headers, and private keys.
pub fn scan_outbound_text(text: &str, policy: OutboundSecretPolicy) -> L0ScanResult {
    let matches = find_secret_matches(text);
    if matches.is_empty() {
        return L0ScanResult {
            hits: 0,
            categories: Vec::new(),
            redacted_text: None,
            blocked: false,
            high_hits: 0,
            placeholder_redacted_hits: 0,
        };
    }

    let merged = merge_overlapping_matches(matches);
    let mut categories: Vec<&'static str> = Vec::new();
    for m in &merged {
        if !categories.contains(&m.category) {
            categories.push(m.category);
        }
    }
    categories.sort_unstable();

    let high_hits = merged
        .iter()
        .filter(|m| m.confidence == SecretConfidence::High)
        .count();
    let low_hits = merged.len() - high_hits;

    let (blocked, redacted_text, placeholder_redacted_hits) = match policy {
        OutboundSecretPolicy::Block => (true, None, 0),
        OutboundSecretPolicy::Redact => (
            false,
            Some(apply_redactions(text, &merged, "<REDACTED:", ">")),
            0,
        ),
        OutboundSecretPolicy::TieredRedact if high_hits > 0 => (true, None, 0),
        OutboundSecretPolicy::TieredRedact => {
            let s = apply_redactions(text, &merged, "[REDACTED_PLACEHOLDER:", "]");
            (false, Some(s), low_hits)
        }
    };

    L0ScanResult {
        hits: merged.len(),
        categories,
        redacted_text,
        blocked,
        high_hits,
        placeholder_redacted_hits,
    }
}

/// Redact all detected secret spans into `<REDACTED:<category>>` placeholders.
pub fn redact_text_lossless(text: &str) -> (String, usize, Vec<&'static str>) {
    let res = scan_outbound_text(text, OutboundSecretPolicy::Redact);
    let out = res.redacted_text.unwrap_or_else(|| text.to_string());
    (out, res.hits, res.categories)
}

fn apply_redactions(text: &str, merged: &[SecretMatch], prefix: &str, suffix: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    for m in merged {
        let start = m.start.max(cursor).min(text.len());
        let end = m.end.max(start).min(text.len());
        out.push_str(&text[cursor..start]);
        out.push_str(prefix);
        out.push_str(m.category);
        out.push_str(suffix);
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    out
}

fn merge_overlapping_matches(mut matches: Vec<SecretMatch>) -> Vec<SecretMatch> {
    matches.sort_by_key(|m| (m.start, std::cmp::Reverse(m.end)));
    let mut out: Vec<SecretMatch> = Vec::with_capacity(matches.len());
    for m in matches {
        if let Some(last) = out.last_mut()
            && m.start < last.end
        {
            if m.end > last.end {
                last.end = m.end;
            }
            if m.confidence > last.confidence
                || (m.confidence == last.confidence
                    && last.category == "secret_assignment"
                    && m.category != "secret_assignment")
            {
                last.confidence = m.confidence;
                last.category = m.category;
            }
            continue;
        }
        out.push(m);
    }
    out
}

fn find_secret_matches(text: &str) -> Vec<SecretMatch> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    scan_pem_private_keys(text, &mut out);
    scan_auth_headers(text, &mut out);
    scan_bearer_tokens(text, &mut out);
    scan_google_oauth_and_query(text, &mut out);
    scan_secret_assignments(text, &mut out);
    scan_prefix_tokens(bytes, b"sk-", 12, "openai_api_key", &mut out);
    scan_prefix_tokens(bytes, b"AIza", 20, "google_api_key", &mut out);
    scan_prefix_tokens(bytes, b"4/0", 20, "google_api_key", &mut out);
    scan_aws_access_keys(bytes, &mut out);
    for p in "ghp_ gho_ ghu_ ghs_ ghr_ github_pat_".split(' ') {
        scan_prefix_tokens(bytes, p.as_bytes(), 12, "github_token", &mut out);
    }
    for p in "xoxb- xoxa- xoxp- xoxr- xoxs-".split(' ') {
        scan_prefix_tokens(bytes, p.as_bytes(), 10, "slack_token", &mut out);
    }
    scan_prefix_tokens(bytes, b"mdcg1.", 6, "axon_internal_token", &mut out);
    scan_prefix_tokens(bytes, b"tk_", 10, "axon_internal_token", &mut out);
    scan_jwt_tokens(bytes, &mut out);
    out
}

fn scan_pem_private_keys(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find("-----begin ") {
        let start = pos + rel;
        let header_end = lower[start..]
            .find('\n')
            .map_or(text.len(), |off| start + off);
        let header = &lower[start..header_end];
        if header.contains("private key") {
            let block_end = lower[header_end..]
                .find("-----end ")
                .and_then(|e_rel| {
                    let end_start = header_end + e_rel;
                    lower[end_start..].find("-----").and_then(|_| {
                        lower[end_start + 9..]
                            .find("-----")
                            .map(|tail| end_start + 9 + tail + 5)
                    })
                })
                .unwrap_or(header_end);
            out.push(SecretMatch {
                category: "pem_private_key",
                confidence: classify_pem_confidence(text, start, block_end),
                start,
                end: block_end,
            });
            pos = block_end;
        } else {
            pos = header_end.saturating_add(1).min(text.len());
        }
    }
}

fn scan_auth_headers(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    for key in ["authorization:", "authorization=", "proxy-authorization:"] {
        let mut pos = 0usize;
        while let Some(rel) = lower[pos..].find(key) {
            let start = pos + rel;
            if start > 0 && is_ident_char(bytes[start - 1]) {
                pos = start + key.len();
                continue;
            }
            let mut i = start + key.len();
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if lower[i..].starts_with("bearer ") {
                i += 7;
                while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                    i += 1;
                }
            } else if lower[i..].starts_with("basic ") {
                i += 6;
                while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                    i += 1;
                }
            }
            if let Some(val_end) = value_token_end(text, i) {
                let val = &text[i..val_end];
                if !is_safe_placeholder(val) {
                    out.push(SecretMatch {
                        category: "authorization_header",
                        confidence: classify_contextual_confidence(text, i, val_end),
                        start: i,
                        end: val_end,
                    });
                }
                pos = val_end;
            } else {
                pos = i;
            }
        }
    }
}

fn scan_bearer_tokens(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    let needle = "bearer";
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find(needle) {
        let start = pos + rel;
        let after = start + needle.len();
        let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
        let right_ws = after < bytes.len() && matches!(bytes[after], b' ' | b'\t');
        if left_ok && right_ws {
            let mut i = after;
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if let Some(end) = value_token_end(text, i) {
                let val = &text[i..end];
                if val.len() >= 4 && !is_safe_placeholder(val) {
                    out.push(SecretMatch {
                        category: "bearer_token",
                        confidence: classify_contextual_confidence(text, i, end),
                        start: i,
                        end,
                    });
                }
                pos = end;
                continue;
            }
        }
        pos = after;
    }
}

fn scan_google_oauth_and_query(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find("accounts.google.com/") {
        let start = pos + rel;
        let end = bytes[start..]
            .iter()
            .position(|&b| b.is_ascii_whitespace() || matches!(b, b'"' | b'\'' | b')' | b'>'))
            .map_or(bytes.len(), |off| start + off);
        out.push(SecretMatch {
            category: "google_api_key",
            confidence: SecretConfidence::High,
            start,
            end,
        });
        pos = end;
    }
    for param in [
        "?code=",
        "&code=",
        "?token=",
        "&token=",
        "?state=",
        "&state=",
        "?api_key=",
        "&api_key=",
    ] {
        let mut p = 0usize;
        while let Some(rel) = lower[p..].find(param) {
            let vstart = p + rel + param.len();
            if let Some(vend) = value_token_end(text, vstart) {
                let val = &text[vstart..vend];
                if !is_safe_placeholder(val) {
                    out.push(SecretMatch {
                        category: "url_secret_query",
                        confidence: classify_contextual_confidence(text, vstart, vend),
                        start: vstart,
                        end: vend,
                    });
                }
                p = vend;
            } else {
                p = vstart;
            }
        }
    }
}

fn scan_secret_assignments(text: &str, out: &mut Vec<SecretMatch>) {
    let lower = text.to_ascii_lowercase();
    let bytes = text.as_bytes();
    let keys = [
        "access_token",
        "refresh_token",
        "client_secret",
        "api_key",
        "api-key",
        "apikey",
        "auth_token",
        "private_key",
        "password",
        "secret",
        "token",
    ];
    for key in keys {
        let mut pos = 0usize;
        while let Some(rel) = lower[pos..].find(key) {
            let start = pos + rel;
            let after_key = start + key.len();
            let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
            // Do not match `api_key_env`, `api_key_present`, `secret_policy`, etc.
            let right_boundary = after_key < bytes.len() && !is_ident_char(bytes[after_key]);
            if !left_ok || !right_boundary {
                pos = after_key;
                continue;
            }
            let mut i = after_key;
            // Allow closing quote for JSON keys like `"api_key": "..."`.
            if i < bytes.len() && matches!(bytes[i], b'"' | b'\'') {
                i += 1;
            }
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if i >= bytes.len() || !matches!(bytes[i], b'=' | b':') {
                pos = after_key;
                continue;
            }
            // Reject Rust path separator `::`!
            if bytes[i] == b':' && bytes.get(i + 1) == Some(&b':') {
                pos = after_key;
                continue;
            }
            let sep = bytes[i];
            i += 1;
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            let quoted = bytes.get(i).copied().filter(|&b| b == b'"' || b == b'\'');
            let vstart = if quoted.is_some() { i + 1 } else { i };
            let vend = if let Some(q) = quoted {
                bytes[vstart..]
                    .iter()
                    .position(|&b| b == q || b == b'\n' || b == b'\r')
                    .map_or(bytes.len(), |off| vstart + off)
            } else {
                value_token_end(text, vstart).unwrap_or(vstart)
            };
            if vend > vstart {
                let val = &text[vstart..vend];
                if !should_skip_assignment_value(key, sep, quoted, val) {
                    out.push(SecretMatch {
                        category: "secret_assignment",
                        confidence: classify_contextual_confidence(text, vstart, vend),
                        start: vstart,
                        end: vend,
                    });
                }
            }
            pos = vend.max(after_key);
        }
    }
}

fn scan_prefix_tokens(
    bytes: &[u8],
    prefix: &[u8],
    min_tail: usize,
    category: &'static str,
    out: &mut Vec<SecretMatch>,
) {
    let mut pos = 0usize;
    while pos + prefix.len() <= bytes.len() {
        let Some(rel) = find_bytes(&bytes[pos..], prefix) else {
            break;
        };
        let start = pos + rel;
        let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
        let tail_start = start + prefix.len();
        let mut end = tail_start;
        while end < bytes.len() && is_token_char(bytes[end]) {
            end += 1;
        }
        if left_ok && end - tail_start >= min_tail {
            out.push(SecretMatch {
                category,
                confidence: SecretConfidence::High,
                start,
                end,
            });
            pos = end;
        } else {
            pos = tail_start;
        }
    }
}

fn scan_aws_access_keys(bytes: &[u8], out: &mut Vec<SecretMatch>) {
    for prefix in [b"AKIA", b"ASIA"] {
        let mut pos = 0usize;
        while pos + 20 <= bytes.len() {
            let Some(rel) = find_bytes(&bytes[pos..], prefix) else {
                break;
            };
            let start = pos + rel;
            let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
            let end = start + 20;
            let right_ok = end == bytes.len() || !is_ident_char(bytes[end]);
            if left_ok
                && right_ok
                && bytes[start + 4..end]
                    .iter()
                    .all(|&b| b.is_ascii_uppercase() || b.is_ascii_digit())
            {
                out.push(SecretMatch {
                    category: "aws_access_key",
                    confidence: SecretConfidence::High,
                    start,
                    end,
                });
                pos = end;
            } else {
                pos = start + 4;
            }
        }
    }
}

fn scan_jwt_tokens(bytes: &[u8], out: &mut Vec<SecretMatch>) {
    let mut pos = 0usize;
    while let Some(rel) = find_bytes(&bytes[pos..], b"eyJ") {
        let start = pos + rel;
        let left_ok = start == 0 || !is_ident_char(bytes[start - 1]);
        let mut end = start;
        let mut dots = 0usize;
        while end < bytes.len() && is_jwt_char(bytes[end]) {
            if bytes[end] == b'.' {
                dots += 1;
            }
            end += 1;
        }
        if left_ok && dots == 2 && end - start >= 32 {
            out.push(SecretMatch {
                category: "jwt_token",
                confidence: classify_jwt_confidence(bytes, start, end),
                start,
                end,
            });
            pos = end;
        } else {
            pos = start + 3;
        }
    }
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn value_token_end(text: &str, start: usize) -> Option<usize> {
    if start >= text.len() {
        return None;
    }
    let bytes = text.as_bytes();
    let mut end = start;
    while end < bytes.len() {
        let b = bytes[end];
        if b.is_ascii_whitespace()
            || matches!(b, b'"' | b'\'' | b',' | b';' | b')' | b']' | b'}' | b'&')
        {
            break;
        }
        end += 1;
    }
    (end > start).then_some(end)
}

fn is_safe_placeholder(val: &str) -> bool {
    let trimmed = val.trim();
    trimmed.is_empty()
        || trimmed.starts_with("<REDACTED")
        || trimmed.starts_with("[REDACTED_PLACEHOLDER:")
        || trimmed == "<redacted>"
        || trimmed == "..."
        || trimmed.starts_with("env:")
}

fn should_skip_assignment_value(key: &str, sep: u8, quoted: Option<u8>, val: &str) -> bool {
    const TYPES: &str = "Option &str String bool u32 u64 usize string number boolean";
    let unquoted = quoted.is_none();
    let is_lit = matches!(val, "None" | "null" | "true" | "false");
    let is_type = sep == b':'
        && unquoted
        && (val == "undefined" || TYPES.split(' ').any(|p| val.starts_with(p)));
    if is_type || is_lit || is_safe_placeholder(val) || (unquoted && val.len() < 4) {
        return true;
    }
    if key != "token" || !unquoted {
        return false;
    }
    let expr = val.starts_with("self.")
        || val.contains("::")
        || val.contains("->")
        || val.bytes().any(|b| b"(){}[]".contains(&b));
    expr || (sep == b':'
        && val.len() < 20
        && !has_high_confidence_prefix(val)
        && val.as_bytes()[0].is_ascii_uppercase())
}

fn classify_pem_confidence(text: &str, start: usize, end: usize) -> SecretConfidence {
    let s = &text[start..end];
    if !s.contains('\n') && looks_like_regex_pattern(s) && is_regex_def_at(text, start) {
        SecretConfidence::LowPlaceholder
    } else {
        SecretConfidence::High
    }
}

fn classify_jwt_confidence(bytes: &[u8], start: usize, end: usize) -> SecretConfidence {
    let Ok(val) = std::str::from_utf8(&bytes[start..end]) else {
        return SecretConfidence::High;
    };
    let Some(sig) = (!looks_like_regex_pattern(val))
        .then(|| val.rsplit('.').next())
        .flatten()
    else {
        return SecretConfidence::LowPlaceholder;
    };
    let low = sig.len() < 16
        || is_placeholder_literal(sig)
        || unique_ascii_bytes(sig) <= 5
        || shannon_entropy(sig) < 2.8
        || is_trivial_sequence(sig);
    if low {
        SecretConfidence::LowPlaceholder
    } else {
        SecretConfidence::High
    }
}

fn classify_contextual_confidence(text: &str, start: usize, end: usize) -> SecretConfidence {
    let val = &text[start..end];
    if has_high_confidence_prefix(val) {
        return SecretConfidence::High;
    }
    if val.starts_with("eyJ") && val.len() >= 32 && val.bytes().filter(|&b| b == b'.').count() == 2
    {
        return classify_jwt_confidence(text.as_bytes(), start, end);
    }
    let rx_line = is_regex_def_at(text, start) && val.bytes().any(|b| b"|\\*+?^$".contains(&b));
    if looks_like_regex_pattern(val) || rx_line || is_placeholder_literal(val) {
        SecretConfidence::LowPlaceholder
    } else {
        SecretConfidence::High
    }
}

fn has_high_confidence_prefix(val: &str) -> bool {
    const P: &str = "sk- AIza 4/0 AKIA ASIA ghp_ gho_ ghu_ ghs_ ghr_ github_pat_ xoxb- xoxa- xoxp- xoxr- xoxs- mdcg1. tk_";
    P.split(' ')
        .any(|p| val.len() > p.len() && val.starts_with(p))
}

fn looks_like_regex_pattern(val: &str) -> bool {
    const M: &str = r"\s \S \w \W \d \D .* .+ (?: (?P< (?i) [A-Z [a-z [0-9";
    M.split(' ').any(|m| val.contains(m))
        || (val.contains('[') && val.bytes().any(|b| b"]+*{}".contains(&b)))
}

fn is_regex_def_at(text: &str, pos: usize) -> bool {
    const H: &str = "Regex::new( RegexBuilder::new( re.compile( regexp.MustCompile( regexp.Compile( Pattern.compile( regex! _RE _REGEX _PATTERN";
    let (b, p) = (text.as_bytes(), pos.min(text.len()));
    let s = b[..p]
        .iter()
        .rposition(|&c| c == b'\n')
        .map_or(0, |i| i + 1);
    let e = b[p..]
        .iter()
        .position(|&c| c == b'\n')
        .map_or(b.len(), |o| p + o);
    let line = &text[s..e];
    line.contains("new RegExp(") || H.split(' ').any(|h| line.contains(h))
}

fn is_placeholder_literal(val: &str) -> bool {
    let v = val.trim();
    if v.is_empty() {
        return true;
    }
    let env = v.len() >= 3
        && v.starts_with('$')
        && v[1..]
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    let tpl = env
        || (v.starts_with('<') && v.ends_with('>'))
        || (v.starts_with("${") && v.ends_with('}'))
        || (v.starts_with("{{") && v.ends_with("}}"))
        || (v.len() >= 3 && v.starts_with('%') && v.ends_with('%'));
    if tpl
        || unique_ascii_bytes(v) <= 2
        || shannon_entropy(v) < 1.8
        || is_trivial_sequence(v)
        || (v.len() < 8 && char_class_count(v) <= 1 && shannon_entropy(v) < 2.6)
    {
        return true;
    }
    let mut segs = v
        .split(|c: char| "_-./: \t".contains(c))
        .filter(|s| !s.is_empty())
        .peekable();
    segs.peek().is_some() && segs.all(is_placeholder_segment)
}

fn is_placeholder_segment(seg: &str) -> bool {
    const STEMS: &str = "test testing dummy fake mock example sample placeholder stub fixture \
        demo foo bar baz qux abc xyz xxx changeme replaceme redacted masked invalid expired todo \
        tbd unset empty none null your my default local dev debug sandbox staging secret token \
        key api apikey password passwd pass pwd auth bearer cred credential value val here temp \
        tmp not set used real valid good bad ok err old new client access refresh private public \
        sig signature";
    let mask = seg.bytes().fold(0u8, |a, b| {
        a | if b.is_ascii_uppercase() {
            1
        } else if b.is_ascii_lowercase() {
            2
        } else if b.is_ascii_digit() {
            4
        } else {
            0
        }
    });
    if mask == 7 {
        return false;
    }
    let lower = seg.to_ascii_lowercase();
    let base = lower.trim_end_matches(|c: char| c.is_ascii_digit());
    if base.is_empty() {
        return seg.len() <= 4 || is_trivial_sequence(seg) || unique_ascii_bytes(seg) <= 2;
    }
    let digits = &lower[base.len()..];
    (digits.len() <= 4 || is_trivial_sequence(digits)) && STEMS.split(' ').any(|s| s == base)
}

fn unique_ascii_bytes(s: &str) -> usize {
    let mut seen = [false; 256];
    s.bytes()
        .filter(|&b| !std::mem::replace(&mut seen[b as usize], true))
        .count()
}

fn char_class_count(s: &str) -> u8 {
    s.bytes()
        .fold(0u8, |a, b| {
            a | match b {
                b'a'..=b'z' => 1,
                b'A'..=b'Z' => 2,
                b'0'..=b'9' => 4,
                _ => 8,
            }
        })
        .count_ones() as u8
}

fn is_trivial_sequence(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 4 || !b.iter().all(u8::is_ascii_alphanumeric) {
        return false;
    }
    let lo: Vec<u8> = b.iter().map(u8::to_ascii_lowercase).collect();
    lo.windows(2).all(|w| w[1] == w[0].wrapping_add(1))
        || lo.windows(2).all(|w| w[0] == w[1].wrapping_add(1))
}

fn shannon_entropy(s: &str) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    let mut c = [0usize; 256];
    s.bytes().for_each(|b| c[b as usize] += 1);
    let n = s.len() as f64;
    c.into_iter()
        .filter(|&k| k > 0)
        .fold(0.0, |h, k| h - (k as f64 / n) * (k as f64 / n).log2())
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')
}

fn is_jwt_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_and_redacts_common_secret_categories_without_false_positives() {
        let clean = r#"
            api_key_env = "OPENAI_API_KEY"
            fn connect(api_key: Option<&str>, password: String) -> bool { false }
            let x = Some(env:OPENAI_API_KEY);
            let already = "<REDACTED:openai_api_key>";
            let auth = "Bearer <REDACTED:bearer_token>";
        "#;
        let res = scan_outbound_text(clean, OutboundSecretPolicy::Block);
        assert!(
            res.is_clean(),
            "unexpected false positive: {:?}",
            res.categories
        );

        let fake_sk = ["sk", "-projFakeSecretValue123456"].concat();
        let fake_aws = ["AKIA", "1234567890ABCDEF"].concat();
        let fake_gh = ["ghp_", "abcdefghijklmnop1234"].concat();
        let fake_pem = [
            "-----BEGIN ",
            "RSA PRIVATE KEY-----\nMIIE...\n-----END ",
            "RSA PRIVATE KEY-----",
        ]
        .concat();
        let dirty = format!(
            "Authorization: Bearer abcDEF123456\nkey={fake_sk}\naws={fake_aws}\ngh={fake_gh}\n{fake_pem}"
        );
        let blocked = scan_outbound_text(&dirty, OutboundSecretPolicy::Block);
        assert!(!blocked.is_clean());
        assert!(blocked.redacted_text.is_none());
        assert!(blocked.categories.contains(&"authorization_header"));
        assert!(blocked.categories.contains(&"openai_api_key"));
        assert!(blocked.categories.contains(&"aws_access_key"));
        assert!(blocked.categories.contains(&"github_token"));
        assert!(blocked.categories.contains(&"pem_private_key"));

        let redacted = scan_outbound_text(&dirty, OutboundSecretPolicy::Redact);
        let text = redacted.redacted_text.unwrap();
        assert!(!text.contains(&fake_sk));
        assert!(!text.contains(&fake_aws));
        assert!(!text.contains(&fake_gh));
        assert!(!text.contains("abcDEF123456"));
        assert!(!text.contains("PRIVATE KEY"));
    }
}
