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

/// Normalize and strictly validate one repository-relative `ownedFiles` entry.
pub fn normalize_owned_path(raw: &str) -> Result<String, String> {
    if raw.bytes().any(|b| b == 0) || raw.chars().any(char::is_control) {
        return Err("unsafe control char in path".into());
    }
    let mut replaced = String::with_capacity(raw.len());
    for ch in raw.chars() {
        replaced.push(if ch == '\\' { '/' } else { ch });
    }
    let mut trimmed = replaced.as_str();
    while let Some(rest) = trimmed.strip_prefix("./") {
        trimmed = rest;
    }
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.ends_with('/')
        || (trimmed.len() >= 2
            && trimmed.as_bytes()[0].is_ascii_alphabetic()
            && trimmed.as_bytes()[1] == b':')
    {
        return Err(path_error("invalid owned path ", raw));
    }
    let mut parts = Vec::new();
    for part in trimmed.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(path_error("invalid segment in path ", raw));
        }
        if part.ends_with('.') || part.ends_with(' ') || part.eq_ignore_ascii_case(".git") {
            return Err(path_error("disallowed segment in path ", raw));
        }
        let upper = part.to_ascii_uppercase();
        let device = upper.split('.').next().unwrap_or_default();
        if matches!(device, "NUL" | "PRN" | "AUX" | "CON")
            || ((device.starts_with("COM") || device.starts_with("LPT"))
                && device.len() == 4
                && device.as_bytes()[3].is_ascii_digit())
        {
            return Err(path_error("reserved device name in path ", raw));
        }
        parts.push(part);
    }
    Ok(parts.join("/"))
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
}
