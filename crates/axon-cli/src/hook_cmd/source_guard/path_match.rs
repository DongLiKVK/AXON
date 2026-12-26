use std::borrow::Cow;
use std::fs;
use std::path::{Path, PathBuf};

use super::super::{CONFIG_TOOL_PREFIXES, DEV_EXACT_FILENAMES, DEV_EXTENSIONS, NULL_TARGETS};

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

pub(crate) fn workspace_root_dedup_key(path: &Path) -> String {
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
