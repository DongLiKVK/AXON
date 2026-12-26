use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};

use super::super::backup::SnapshotRecorder;
use tempfile::Builder;

const MANAGED_MARKER_PREFIX: &str = "<!-- AXON:SETUP:MANAGED:";
const MANAGED_START_MARKER: &str = "<!-- AXON:SETUP:MANAGED:BEGIN v1 -->";
const MANAGED_END_MARKER: &str = "<!-- AXON:SETUP:MANAGED:END v1 -->";

const UTF8_BOM: &str = "\u{feff}";

const MANAGED_RULE_LINES: &[&str] = &[
    "# Axon 主控模式受管规则",
    "",
    "- 本规则块由用户通过 `axon setup` 明确授权并受管，请勿手工修改起止标记及区块内容。",
    "- 适用范围：所有工程调查、开发与审查任务（包括单文件改动与检查）均纳入主控模式。",
    "- 职责边界：主控只给出目标与验收标准，由 Axon 自行编排执行；主控须核实证据、真实差异与测试结果。",
    "- 严格禁止：禁止主控自写代码、禁止递归派工、禁止绕过钩子或安全限制。",
    "- 路由与外发安全：优先使用当前可信工作区的 Axon；若当前工作区未接入或无可用编排能力，应明确提示用户，禁止静默外发，也不允许代用户授权外发。",
];

pub(super) fn apply_markdown_file(
    rec: &mut SnapshotRecorder,
    anchor: &Path,
    parent_dir: &Path,
    target_file: &Path,
    enable: bool,
) -> Result<(), String> {
    if enable {
        validate_existing_dir_chain(anchor, parent_dir)?;
        let existing = read_optional_utf8_file(target_file)?;
        let next_content = plan_enable_markdown(existing.as_deref(), target_file)?;

        ensure_safe_dir_chain(anchor, parent_dir)?;

        if let Some(updated) = next_content {
            let perms = existing_permissions(target_file)?;
            atomic_write_file(rec, target_file, updated.as_bytes(), perms)?;
        }
        Ok(())
    } else {
        if !validate_existing_dir_chain(anchor, parent_dir)? {
            return Ok(());
        }
        let existing = read_optional_utf8_file(target_file)?;
        match plan_disable_markdown(existing.as_deref(), target_file)? {
            DisablePlan::NoOp => Ok(()),
            DisablePlan::Write(updated) => {
                let perms = existing_permissions(target_file)?;
                atomic_write_file(rec, target_file, updated.as_bytes(), perms)
            }
            DisablePlan::Remove => safe_remove_regular_file(rec, target_file),
        }
    }
}

pub(super) fn resolve_home_dir() -> Result<PathBuf, String> {
    #[cfg(windows)]
    let candidates = ["USERPROFILE", "HOME"];
    #[cfg(not(windows))]
    let candidates = ["HOME", "USERPROFILE"];

    for var in candidates {
        if let Some(raw) = env::var_os(var)
            && !raw.is_empty()
        {
            let path = PathBuf::from(raw);
            return validate_absolute_env_path(var, path);
        }
    }

    Err("unable to resolve home directory: neither USERPROFILE nor HOME is set".to_string())
}

pub(super) fn resolve_optional_env_dir(env_var: &str) -> Result<Option<PathBuf>, String> {
    if let Some(raw) = env::var_os(env_var)
        && !raw.is_empty()
    {
        return Ok(Some(validate_absolute_env_path(
            env_var,
            PathBuf::from(raw),
        )?));
    }
    Ok(None)
}

fn validate_absolute_env_path(var_name: &str, path: PathBuf) -> Result<PathBuf, String> {
    if !path.is_absolute() {
        return Err(format!(
            "environment variable {var_name} must be an absolute path"
        ));
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(format!(
            "environment variable {var_name} must not contain parent directory traversal ('..')"
        ));
    }
    Ok(path)
}

#[cfg(windows)]
fn is_symlink_or_reparse_point(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    meta.file_type().is_symlink() || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
}

#[cfg(not(windows))]
fn is_symlink_or_reparse_point(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink()
}

pub(super) fn validate_existing_dir_chain(
    anchor: &Path,
    target_dir: &Path,
) -> Result<bool, String> {
    let rel = target_dir.strip_prefix(anchor).map_err(|_| {
        format!(
            "internal path error: '{}' is not inside '{}'",
            target_dir.display(),
            anchor.display()
        )
    })?;

    let mut current = anchor.to_path_buf();
    if !check_dir_if_exists(&current)? {
        return Ok(false);
    }

    for component in rel.components() {
        match component {
            Component::Normal(seg) => {
                current.push(seg);
                if !check_dir_if_exists(&current)? {
                    return Ok(false);
                }
            }
            Component::CurDir => {}
            _ => {
                return Err(format!(
                    "refusing invalid path component in '{}'",
                    target_dir.display()
                ));
            }
        }
    }

    Ok(true)
}

fn check_dir_if_exists(dir: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if is_symlink_or_reparse_point(&meta) {
                return Err(format!(
                    "refusing to traverse symlink or reparse point: '{}'",
                    dir.display()
                ));
            }
            if !meta.is_dir() {
                return Err(format!(
                    "expected directory but found non-directory: '{}'",
                    dir.display()
                ));
            }
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(format!(
            "failed to inspect directory '{}': {}",
            dir.display(),
            err.kind()
        )),
    }
}

pub(super) fn ensure_safe_dir_chain(anchor: &Path, target_dir: &Path) -> Result<(), String> {
    let rel = target_dir.strip_prefix(anchor).map_err(|_| {
        format!(
            "internal path error: '{}' is not inside '{}'",
            target_dir.display(),
            anchor.display()
        )
    })?;

    let mut current = anchor.to_path_buf();
    ensure_single_safe_dir(&current)?;

    for component in rel.components() {
        match component {
            Component::Normal(seg) => {
                current.push(seg);
                ensure_single_safe_dir(&current)?;
            }
            Component::CurDir => {}
            _ => {
                return Err(format!(
                    "refusing invalid path component in '{}'",
                    target_dir.display()
                ));
            }
        }
    }

    Ok(())
}

fn ensure_single_safe_dir(dir: &Path) -> Result<(), String> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if is_symlink_or_reparse_point(&meta) {
                return Err(format!(
                    "refusing to use symlink or reparse point directory: '{}'",
                    dir.display()
                ));
            }
            if !meta.is_dir() {
                return Err(format!(
                    "expected directory but found non-directory: '{}'",
                    dir.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            match fs::create_dir(dir) {
                Ok(()) => {}
                Err(create_err) if create_err.kind() == io::ErrorKind::AlreadyExists => {}
                Err(create_err) => {
                    return Err(format!(
                        "failed to create directory '{}': {}",
                        dir.display(),
                        create_err.kind()
                    ));
                }
            }
            let meta = fs::symlink_metadata(dir).map_err(|meta_err| {
                format!(
                    "failed to verify created directory '{}': {}",
                    dir.display(),
                    meta_err.kind()
                )
            })?;
            if is_symlink_or_reparse_point(&meta) || !meta.is_dir() {
                return Err(format!(
                    "refusing unsafe directory after creation: '{}'",
                    dir.display()
                ));
            }
            Ok(())
        }
        Err(err) => Err(format!(
            "failed to inspect directory '{}': {}",
            dir.display(),
            err.kind()
        )),
    }
}

pub(super) fn validate_regular_file_if_exists(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if is_symlink_or_reparse_point(&meta) {
                return Err(format!(
                    "refusing to operate on symlink or reparse point: '{}'",
                    path.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "expected regular file but found non-file: '{}'",
                    path.display()
                ));
            }
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(format!(
            "failed to inspect file '{}': {}",
            path.display(),
            err.kind()
        )),
    }
}

pub(super) fn read_optional_utf8_file(path: &Path) -> Result<Option<String>, String> {
    if !validate_regular_file_if_exists(path)? {
        return Ok(None);
    }

    let mut file = File::open(path)
        .map_err(|err| format!("failed to open file '{}': {}", path.display(), err.kind()))?;
    let opened_meta = file.metadata().map_err(|err| {
        format!(
            "failed to inspect opened file '{}': {}",
            path.display(),
            err.kind()
        )
    })?;
    if !opened_meta.is_file() {
        return Err(format!("refusing non-regular file '{}'", path.display()));
    }

    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|err| format!("failed to read file '{}': {}", path.display(), err.kind()))?;

    let text = String::from_utf8(bytes)
        .map_err(|_| format!("refusing to modify non-UTF-8 file '{}'", path.display()))?;

    Ok(Some(text))
}

pub(super) fn existing_permissions(path: &Path) -> Result<Option<fs::Permissions>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if is_symlink_or_reparse_point(&meta) || !meta.is_file() {
                return Err(format!("refusing unsafe target file '{}'", path.display()));
            }
            Ok(Some(meta.permissions()))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(format!(
            "failed to inspect permissions for '{}': {}",
            path.display(),
            err.kind()
        )),
    }
}

pub(super) fn atomic_write_file(
    rec: &mut SnapshotRecorder,
    path: &Path,
    content: &[u8],
    permissions: Option<fs::Permissions>,
) -> Result<(), String> {
    rec.record_before_write(path)?;
    let parent = path
        .parent()
        .ok_or_else(|| format!("cannot determine parent directory for '{}'", path.display()))?;

    let mut temp = Builder::new()
        .prefix(".axon-setup-")
        .suffix(".tmp")
        .tempfile_in(parent)
        .map_err(|err| {
            format!(
                "failed to create temporary file in '{}': {}",
                parent.display(),
                err.kind()
            )
        })?;

    temp.write_all(content).map_err(|err| {
        format!(
            "failed to write temporary file for '{}': {}",
            path.display(),
            err.kind()
        )
    })?;
    temp.flush().map_err(|err| {
        format!(
            "failed to flush temporary file for '{}': {}",
            path.display(),
            err.kind()
        )
    })?;

    if let Some(perms) = permissions {
        temp.as_file().set_permissions(perms).map_err(|err| {
            format!(
                "failed to preserve file permissions for '{}': {}",
                path.display(),
                err.kind()
            )
        })?;
    }

    let _ = validate_regular_file_if_exists(path)?;

    temp.persist(path).map_err(|err| {
        format!(
            "failed to atomically persist file '{}': {}",
            path.display(),
            err.error.kind()
        )
    })?;

    Ok(())
}

pub(super) fn safe_remove_regular_file(
    rec: &mut SnapshotRecorder,
    path: &Path,
) -> Result<(), String> {
    if !validate_regular_file_if_exists(path)? {
        return Ok(());
    }
    rec.record_before_write(path)?;
    fs::remove_file(path)
        .map_err(|err| format!("failed to remove file '{}': {}", path.display(), err.kind()))
}

pub(super) fn remove_dir_if_empty(dir: &Path) -> Result<(), String> {
    if !check_dir_if_exists(dir)? {
        return Ok(());
    }
    match fs::remove_dir(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Ok(()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ManagedSpan {
    start: usize,
    end: usize,
}

pub(super) enum DisablePlan {
    NoOp,
    Write(String),
    Remove,
}

fn canonical_managed_block(eol: &str) -> String {
    let body = MANAGED_RULE_LINES.join(eol);
    format!("{MANAGED_START_MARKER}{eol}{body}{eol}{MANAGED_END_MARKER}")
}

fn find_validated_managed_span(content: &str, path: &Path) -> Result<Option<ManagedSpan>, String> {
    let prefix_count = content.matches(MANAGED_MARKER_PREFIX).count();
    let starts: Vec<usize> = content
        .match_indices(MANAGED_START_MARKER)
        .map(|(idx, _)| idx)
        .collect();
    let ends: Vec<usize> = content
        .match_indices(MANAGED_END_MARKER)
        .map(|(idx, _)| idx)
        .collect();

    if prefix_count == 0 && starts.is_empty() && ends.is_empty() {
        return Ok(None);
    }

    if prefix_count != starts.len() + ends.len() {
        return Err(format!(
            "corrupted Axon managed marker detected; refusing to overwrite '{}'",
            path.display()
        ));
    }

    if starts.len() > 1 || ends.len() > 1 {
        return Err(format!(
            "duplicate Axon managed markers detected; refusing to overwrite '{}'",
            path.display()
        ));
    }

    if starts.len() != 1 || ends.len() != 1 {
        return Err(format!(
            "unpaired Axon managed marker detected; refusing to overwrite '{}'",
            path.display()
        ));
    }

    let start = starts[0];
    let end_marker_start = ends[0];
    if start >= end_marker_start {
        return Err(format!(
            "out-of-order Axon managed markers detected; refusing to overwrite '{}'",
            path.display()
        ));
    }

    let before_start = &content[..start];
    if !before_start.is_empty() && before_start != UTF8_BOM && !before_start.ends_with('\n') {
        return Err(format!(
            "Axon managed start marker is not isolated on its own line; refusing to overwrite '{}'",
            path.display()
        ));
    }

    let end = end_marker_start + MANAGED_END_MARKER.len();
    let after_end = &content[end..];
    if !after_end.is_empty() && !after_end.starts_with('\n') && !after_end.starts_with("\r\n") {
        return Err(format!(
            "Axon managed end marker has unexpected trailing content on its line; refusing to overwrite '{}'",
            path.display()
        ));
    }

    let block_slice = &content[start..end];
    let normalized = block_slice.replace("\r\n", "\n");
    if normalized != canonical_managed_block("\n") {
        return Err(format!(
            "Axon managed block content has been modified; refusing to overwrite '{}'",
            path.display()
        ));
    }

    Ok(Some(ManagedSpan { start, end }))
}

fn detect_eol(existing: &str) -> &'static str {
    if existing.ends_with("\r\n") {
        "\r\n"
    } else if existing.ends_with('\n') {
        "\n"
    } else if existing.contains("\r\n") {
        "\r\n"
    } else {
        "\n"
    }
}

pub(super) fn plan_enable_markdown(
    existing: Option<&str>,
    path: &Path,
) -> Result<Option<String>, String> {
    let existing_str = existing.unwrap_or("");
    if find_validated_managed_span(existing_str, path)?.is_some() {
        return Ok(None);
    }

    let eol = detect_eol(existing_str);
    let block = canonical_managed_block(eol);

    let updated = if existing_str.is_empty() {
        format!("{block}{eol}")
    } else if existing_str == UTF8_BOM {
        format!("{UTF8_BOM}{block}")
    } else if existing_str.ends_with('\n') {
        format!("{existing_str}{block}{eol}")
    } else {
        format!("{existing_str}{eol}{block}")
    };

    Ok(Some(updated))
}

pub(super) fn plan_disable_markdown(
    existing: Option<&str>,
    path: &Path,
) -> Result<DisablePlan, String> {
    let Some(existing_str) = existing else {
        return Ok(DisablePlan::NoOp);
    };

    let Some(span) = find_validated_managed_span(existing_str, path)? else {
        return Ok(DisablePlan::NoOp);
    };

    let after = &existing_str[span.end..];
    let (remove_start, remove_end) = if after.starts_with("\r\n") {
        (span.start, span.end + 2)
    } else if after.starts_with('\n') {
        (span.start, span.end + 1)
    } else {
        let before = &existing_str[..span.start];
        if before.ends_with("\r\n") {
            (span.start - 2, span.end)
        } else if before.ends_with('\n') {
            (span.start - 1, span.end)
        } else {
            (span.start, span.end)
        }
    };

    let mut remaining = String::with_capacity(existing_str.len() - (remove_end - remove_start));
    remaining.push_str(&existing_str[..remove_start]);
    remaining.push_str(&existing_str[remove_end..]);

    if remaining.is_empty() {
        Ok(DisablePlan::Remove)
    } else {
        Ok(DisablePlan::Write(remaining))
    }
}
