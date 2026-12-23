use std::fs;
use std::io::Read;
use std::path::{Component, Path, PathBuf};

const MAX_EXPLICIT_FILES: usize = 10;
const MAX_OUT_BYTES: usize = 8 * 1024;
const MAX_FILE_BYTES: u64 = 256 * 1024;
const MAX_TOTAL_READ_BYTES: u64 = 2 * 1024 * 1024;
const MAX_ENTRIES: usize = 2000;
const MAX_LINE_BYTES: usize = 400;
const HEAD_LINES: usize = 30;
const TRUNC_NOTE: &str = "[truncated]\n";

pub(super) fn scan(root: &Path, query: &str, files: &[String]) -> Result<String, String> {
    let canon_root = root
        .canonicalize()
        .map_err(|e| format!("invalid workspace root: {e}"))?;
    if !canon_root.is_dir() {
        return Err("workspace root is not a directory".into());
    }
    let mut out = Out {
        buf: String::new(),
        truncated: false,
        total_read: 0,
    };
    if !files.is_empty() {
        if files.len() > MAX_EXPLICIT_FILES {
            return Err(format!(
                "too many explicit files (max {MAX_EXPLICIT_FILES})"
            ));
        }
        let resolved: Vec<(PathBuf, String)> = files
            .iter()
            .map(|r| resolve_explicit(&canon_root, r))
            .collect::<Result<_, _>>()?;
        for (path, rel) in resolved {
            match read_text_file(&path, &mut out.total_read)? {
                Some(text) if !emit_file_lines(&rel, &text, query, &mut out) => break,
                None => {
                    out.truncated = true;
                    break;
                }
                _ => {}
            }
        }
    } else {
        walk_root(&canon_root, query, &mut out);
    }
    if out.buf.is_empty() {
        if out.truncated {
            return Err("Scan limit reached. Narrow files or query.".into());
        }
        return Err(if query.is_empty() {
            "no readable files found".into()
        } else if files.is_empty() {
            format!(
                "no matches for `{query}` (case-sensitive UTF-8 literal search across workspace). Check exact casing, CJK text, or leading indentation; shorten query or specify files."
            )
        } else {
            format!(
                "no matches for `{query}` (case-sensitive UTF-8 literal search across {} approved file(s): {}). Check exact casing, CJK text, or leading indentation; shorten query or omit query to read the approved files directly.",
                files.len(),
                files.join(", ")
            )
        });
    }
    if out.truncated {
        out.buf.push_str(TRUNC_NOTE);
    }
    Ok(out.buf)
}

struct Out {
    buf: String,
    truncated: bool,
    total_read: u64,
}

impl Out {
    fn push_line(&mut self, line: &str) -> bool {
        if self.buf.len() + line.len() + 1 > MAX_OUT_BYTES - TRUNC_NOTE.len() {
            self.truncated = true;
            return false;
        }
        self.buf.push_str(line);
        self.buf.push('\n');
        true
    }
}

pub(super) fn owned_path(root: &Path, raw: &str) -> Result<String, String> {
    if raw.contains(['*', '?', '[', ']']) {
        return Err("ownedFiles must be literal filenames".into());
    }
    checked_path(root, raw, true).map(|(_, rel)| rel)
}

fn resolve_explicit(canon_root: &Path, raw: &str) -> Result<(PathBuf, String), String> {
    checked_path(canon_root, raw, false)
}

fn checked_path(canon_root: &Path, raw: &str, new_file: bool) -> Result<(PathBuf, String), String> {
    let rel = axon_bench::validate_relative_path(raw)?;
    let (mut cursor, mut parts) = (canon_root.to_path_buf(), Vec::new());
    let comps: Vec<_> = rel.components().collect();
    for (idx, comp) in comps.iter().enumerate() {
        let Component::Normal(os) = comp else {
            return Err(format!("disallowed component in `{raw}`"));
        };
        let name = os
            .to_str()
            .ok_or_else(|| format!("non-UTF-8 path `{raw}`"))?;
        let is_leaf = idx + 1 == comps.len();
        if name.starts_with('.')
            || (!is_leaf && is_skipped_dir(name))
            || (is_leaf && is_credential_file(name))
        {
            return Err(format!("forbidden path `{raw}`"));
        }
        cursor.push(os);
        parts.push(name);
        let meta = match fs::symlink_metadata(&cursor) {
            Ok(m) => m,
            Err(e) if new_file && e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("invalid file: {e}")),
        };
        if is_leaf && !meta.is_file() {
            return Err("Expected a regular file".into());
        }
        if is_symlink_or_reparse(&meta) {
            return Err(format!("symlink/reparse forbidden: `{raw}`"));
        }
        if !is_leaf && !meta.is_dir() {
            return Err(format!("not a directory in `{raw}`"));
        }
    }
    if new_file {
        return Ok((cursor, parts.join("/")));
    }
    let canon = cursor
        .canonicalize()
        .map_err(|e| format!("canonicalize failed for `{raw}`: {e}"))?;
    if !canon.starts_with(canon_root) {
        return Err(format!("path escapes workspace root: `{raw}`"));
    }
    Ok((canon, parts.join("/")))
}

fn walk_root(canon_root: &Path, query: &str, out: &mut Out) {
    let (mut stack, mut visited) = (vec![(canon_root.to_path_buf(), String::new())], 0usize);
    while let Some((dir, prefix)) = stack.pop() {
        let Ok(rd) = fs::read_dir(&dir) else { continue };
        let mut entries: Vec<_> = rd
            .take(MAX_ENTRIES - visited + 1)
            .filter_map(Result::ok)
            .collect();
        entries.sort_by_key(|e| e.file_name());
        let mut subdirs = Vec::new();
        for entry in entries {
            visited += 1;
            if visited > MAX_ENTRIES {
                out.truncated = true;
                return;
            }
            let os = entry.file_name();
            let Some(name) = os.to_str() else { continue };
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if is_symlink_or_reparse(&meta) {
                continue;
            }
            let rel = if prefix.is_empty() {
                name.to_string()
            } else {
                format!("{prefix}/{name}")
            };
            if meta.is_dir() {
                if !is_skipped_dir(name) {
                    subdirs.push((path, rel));
                }
            } else if meta.is_file() && !is_credential_file(name) && meta.len() <= MAX_FILE_BYTES {
                if query.is_empty() {
                    if !out.push_line(&rel) {
                        return;
                    }
                } else if let Ok(maybe) = read_text_file(&path, &mut out.total_read) {
                    match maybe {
                        Some(text) if !emit_file_lines(&rel, &text, query, out) => return,
                        None => {
                            out.truncated = true;
                            return;
                        }
                        _ => {}
                    }
                }
            }
        }
        stack.extend(subdirs.into_iter().rev());
    }
}

fn emit_file_lines(rel: &str, text: &str, query: &str, out: &mut Out) -> bool {
    if query.is_empty() && text.is_empty() {
        return out.push_line(&format!("{rel}: (empty)"));
    }
    for (idx, line) in text.lines().enumerate() {
        if query.is_empty() {
            if idx >= HEAD_LINES {
                out.truncated = true;
                break;
            }
        } else if !line.contains(query) {
            continue;
        }
        let mut end = line.len().min(MAX_LINE_BYTES);
        while !line.is_char_boundary(end) {
            end -= 1;
        }
        let suffix = if end < line.len() {
            out.truncated = true;
            "..."
        } else {
            ""
        };
        if !out.push_line(&format!("{rel}:{}: {}{suffix}", idx + 1, &line[..end])) {
            return false;
        }
    }
    true
}

fn read_text_file(path: &Path, total_read: &mut u64) -> Result<Option<String>, String> {
    let meta = fs::symlink_metadata(path).map_err(|e| format!("stat failed: {e}"))?;
    if is_symlink_or_reparse(&meta) || !meta.is_file() {
        return Err("not a regular non-symlink file".into());
    }
    if meta.len() > MAX_FILE_BYTES {
        return Err("file exceeds size limit".into());
    }
    if *total_read + meta.len() > MAX_TOTAL_READ_BYTES {
        return Ok(None);
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    let file = fs::File::open(path).map_err(|e| format!("open failed: {e}"))?;
    let opened = file.metadata().map_err(|_| "cannot inspect opened file")?;
    if !opened.is_file()
        || opened.len() != meta.len()
        || fs::symlink_metadata(path).is_ok_and(|m| is_symlink_or_reparse(&m))
    {
        return Err("file changed during scan".into());
    }
    file.take(meta.len() + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("read failed: {e}"))?;
    if bytes.len() as u64 != meta.len() {
        return Err("file changed during scan".into());
    }
    *total_read += bytes.len() as u64;
    if bytes.contains(&0) {
        return Err("non-text binary file".into());
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| "non-UTF-8 file".into())
}

fn is_skipped_dir(name: &str) -> bool {
    is_credential_file(name)
        || name.eq_ignore_ascii_case("target")
        || name.eq_ignore_ascii_case("node_modules")
}

fn is_credential_file(name: &str) -> bool {
    if name.starts_with('.') {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    matches!(
        Path::new(&lower).extension().and_then(|e| e.to_str()),
        Some("pem" | "key" | "p12" | "pfx" | "p8" | "ppk" | "kdbx" | "jks" | "keystore" | "env")
    ) || ["id_rsa", "id_ed25519", "id_ecdsa", "id_dsa"]
        .iter()
        .any(|p| lower.starts_with(p))
        || [
            "credential",
            "secret",
            ".env.",
            "kubeconfig",
            ".tfstate",
            "password",
            "access_token",
            "auth_token",
            "private_key",
        ]
        .iter()
        .any(|p| lower.contains(p))
        || matches!(
            lower.as_str(),
            "htpasswd" | "netrc" | "npmrc" | "pypirc" | "pgpass"
        )
}

fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if (meta.file_attributes() & 0x0400) != 0 {
            return true;
        }
    }
    meta.file_type().is_symlink()
}
