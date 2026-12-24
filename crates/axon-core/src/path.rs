//! Pure, zero-IO repository-relative path normalization and overlap validation.

/// Maximum number of owned files permitted per isolated writer task.
pub const MAX_OWNED_FILES: usize = 32;

fn path_error(prefix: &str, raw: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + raw.len() + 2);
    out.push_str(prefix);
    out.push('`');
    out.push_str(raw);
    out.push('`');
    out
}

/// Zero-allocation validation error for repository-relative owned paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnedPathError {
    UnsafeControlChar,
    InvalidOwnedPath,
    InvalidSegment,
    DisallowedSegment,
    ReservedDeviceName,
}

impl OwnedPathError {
    pub fn into_message(self, raw: &str) -> String {
        match self {
            Self::UnsafeControlChar => "unsafe control char in path".into(),
            Self::InvalidOwnedPath => path_error("invalid owned path ", raw),
            Self::InvalidSegment => path_error("invalid segment in path ", raw),
            Self::DisallowedSegment => path_error("disallowed segment in path ", raw),
            Self::ReservedDeviceName => path_error("reserved device name in path ", raw),
        }
    }
}

fn contains_control_byte(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b < 0x20 || b == 0x7F {
            return true;
        }
        if b == 0xC2 && i + 1 < bytes.len() && (0x80..=0x9F).contains(&bytes[i + 1]) {
            return true;
        }
        i += 1;
    }
    false
}

fn is_reserved_device_bytes(seg: &[u8]) -> bool {
    let mut len = 0;
    while len < seg.len() && seg[len] != b'.' {
        len += 1;
    }
    if len == 3 {
        let b0 = seg[0].to_ascii_uppercase();
        let b1 = seg[1].to_ascii_uppercase();
        let b2 = seg[2].to_ascii_uppercase();
        matches!(
            (b0, b1, b2),
            (b'N', b'U', b'L') | (b'P', b'R', b'N') | (b'A', b'U', b'X') | (b'C', b'O', b'N')
        )
    } else if len == 4 {
        let b0 = seg[0].to_ascii_uppercase();
        let b1 = seg[1].to_ascii_uppercase();
        let b2 = seg[2].to_ascii_uppercase();
        matches!((b0, b1, b2), (b'C', b'O', b'M') | (b'L', b'P', b'T')) && seg[3].is_ascii_digit()
    } else {
        false
    }
}

fn is_dot_git_bytes(seg: &[u8]) -> bool {
    seg.len() == 4
        && seg[0] == b'.'
        && seg[1].eq_ignore_ascii_case(&b'G')
        && seg[2].eq_ignore_ascii_case(&b'I')
        && seg[3].eq_ignore_ascii_case(&b'T')
}

/// Zero-allocation byte-level validator for one repository-relative `ownedFiles` entry.
///
/// Returns the byte offset past any leading `./` or `.\` prefixes on success.
pub fn validate_owned_path_bytes(bytes: &[u8]) -> Result<usize, OwnedPathError> {
    if contains_control_byte(bytes) {
        return Err(OwnedPathError::UnsafeControlChar);
    }
    let mut start = 0;
    while start + 1 < bytes.len()
        && bytes[start] == b'.'
        && (bytes[start + 1] == b'/' || bytes[start + 1] == b'\\')
    {
        start += 2;
    }
    let trimmed = &bytes[start..];
    if trimmed.is_empty()
        || trimmed[0] == b'/'
        || trimmed[0] == b'\\'
        || trimmed[trimmed.len() - 1] == b'/'
        || trimmed[trimmed.len() - 1] == b'\\'
        || (trimmed.len() >= 2 && trimmed[0].is_ascii_alphabetic() && trimmed[1] == b':')
    {
        return Err(OwnedPathError::InvalidOwnedPath);
    }
    let mut seg_start = 0;
    let mut i = 0;
    while i <= trimmed.len() {
        if i == trimmed.len() || trimmed[i] == b'/' || trimmed[i] == b'\\' {
            let seg = &trimmed[seg_start..i];
            if seg.is_empty() || seg == b"." || seg == b".." {
                return Err(OwnedPathError::InvalidSegment);
            }
            if seg[seg.len() - 1] == b'.' || seg[seg.len() - 1] == b' ' || is_dot_git_bytes(seg) {
                return Err(OwnedPathError::DisallowedSegment);
            }
            if is_reserved_device_bytes(seg) {
                return Err(OwnedPathError::ReservedDeviceName);
            }
            seg_start = i + 1;
        }
        i += 1;
    }
    Ok(start)
}

/// Normalize and strictly validate one repository-relative `ownedFiles` entry.
pub fn normalize_owned_path(raw: &str) -> Result<String, String> {
    let start = validate_owned_path_bytes(raw.as_bytes()).map_err(|e| e.into_message(raw))?;
    let mut out = String::with_capacity(raw.len() - start);
    for ch in raw[start..].chars() {
        out.push(if ch == '\\' { '/' } else { ch });
    }
    Ok(out)
}

/// Return true if two repository-relative paths are equal or parent/child (case-insensitive).
pub fn paths_overlap(a: &str, b: &str) -> bool {
    let al = a
        .replace('\\', "/")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    let bl = b
        .replace('\\', "/")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    if al.is_empty() || bl.is_empty() {
        return al == bl;
    }
    al == bl
        || al
            .strip_prefix(&bl)
            .is_some_and(|rest| rest.starts_with('/'))
        || bl
            .strip_prefix(&al)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Validate `1..=MAX_OWNED_FILES` non-overlapping normalized `ownedFiles` paths.
pub fn validate_owned_files(owned: &[String]) -> Result<Vec<String>, String> {
    if owned.is_empty() || owned.len() > MAX_OWNED_FILES {
        return Err(format!(
            "ownedFiles must contain 1 to {MAX_OWNED_FILES} paths"
        ));
    }
    let mut out = Vec::with_capacity(owned.len());
    for raw in owned {
        let norm = normalize_owned_path(raw)?;
        if out
            .iter()
            .any(|existing: &String| paths_overlap(existing, &norm))
        {
            return Err(format!(
                "ownedFiles contains duplicate or overlapping path `{norm}`"
            ));
        }
        out.push(norm);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_valid_paths_and_rejects_escape_and_devices() {
        assert_eq!(normalize_owned_path("./src\\lib.rs").unwrap(), "src/lib.rs");
        assert_eq!(
            normalize_owned_path("././crates/axon-core/src/lib.rs").unwrap(),
            "crates/axon-core/src/lib.rs"
        );
        for bad in [
            "",
            "../x.rs",
            "a/../b.rs",
            "/abs/x.rs",
            "a/",
            "C:/x.rs",
            "c:\\x.rs",
            "a//b.rs",
            ".git/config",
            "src/.GiT/HEAD",
            "aux.txt",
            "COM1.rs",
            "LPT9",
            "nul",
            "prn.log",
            "foo.",
            "foo ",
            "a\0b",
            "a\nb",
        ] {
            assert!(
                normalize_owned_path(bad).is_err(),
                "expected error for `{bad}`"
            );
        }
    }

    #[test]
    fn detects_exact_and_parent_child_overlaps_case_insensitively() {
        assert!(paths_overlap("src/lib.rs", "SRC/LIB.RS"));
        assert!(paths_overlap("src", "src/lib.rs"));
        assert!(paths_overlap("src/a/", "SRC/A/b.rs"));
        assert!(!paths_overlap("src/a.rs", "src/ab.rs"));
        assert!(validate_owned_files(&[]).is_err());
        assert!(validate_owned_files(&["a".into(), "A/b.rs".into()]).is_err());
        assert!(validate_owned_files(&["src/lib.rs".into(), "src/main.rs".into()]).is_ok());
        let too_many: Vec<String> = (0..=MAX_OWNED_FILES).map(|i| format!("f{i}.rs")).collect();
        assert!(validate_owned_files(&too_many).is_err());
    }

    #[test]
    fn control_byte_matches_unicode_is_control_exhaustively() {
        let mut buf = [0u8; 4];
        for c in '\u{0000}'..=char::MAX {
            let encoded = c.encode_utf8(&mut buf);
            assert_eq!(
                contains_control_byte(encoded.as_bytes()),
                c.is_control(),
                "mismatch for U+{:04X}",
                c as u32
            );
        }
    }

    #[test]
    fn normalizes_utf8_and_rejects_c1_controls() {
        assert_eq!(
            normalize_owned_path("文档/测试\\说明.md").unwrap(),
            "文档/测试/说明.md"
        );
        assert_eq!(
            normalize_owned_path("a\u{0085}b"),
            Err("unsafe control char in path".to_string())
        );
    }
}
