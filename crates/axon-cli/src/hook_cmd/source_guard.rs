mod path_match;
mod shell_inspect;

use std::path::{Path, PathBuf};

use serde_json::Value;

pub use path_match::{is_dev_code_path, is_dev_code_path_in_workspace};
pub(super) use path_match::workspace_root_dedup_key;
use shell_inspect::inspect_shell_tool;

use super::{DIRECT_EDIT_PATH_KEYS, DIRECT_EDIT_TOOLS, SHELL_TOOL_NAMES, normalize_tool_leaf};

// ---------------------------------------------------------------------------
// Strict mode source-edit detection (aligned with Codex gate.cjs, zero regex)
// ---------------------------------------------------------------------------

#[cfg(test)]
pub(super) fn inspect_strict_source_edit(
    tool_name: &str,
    tool_args: Option<&Value>,
) -> Option<String> {
    inspect_strict_source_edit_in_workspace(tool_name, tool_args, &[], None)
}

pub(super) fn inspect_strict_source_edit_in_workspace(
    tool_name: &str,
    tool_args: Option<&Value>,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    if tool_name.is_empty() {
        return None;
    }
    let lower = tool_name.trim().to_ascii_lowercase();
    if lower == "apply_patch" || lower.ends_with("__apply_patch") {
        return inspect_apply_patch(tool_args, workspace_roots, cwd);
    }
    let leaf = normalize_tool_leaf(tool_name);
    if SHELL_TOOL_NAMES.contains(&leaf.as_str()) {
        return inspect_shell_tool(tool_args, workspace_roots, cwd);
    }
    if DIRECT_EDIT_TOOLS.contains(&leaf.as_str()) {
        return inspect_direct_edit_tool(tool_args, &leaf, workspace_roots, cwd);
    }
    None
}

fn inspect_direct_edit_tool(
    tool_args: Option<&Value>,
    tool_leaf: &str,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    let map = tool_args.and_then(Value::as_object)?;
    for key in DIRECT_EDIT_PATH_KEYS {
        if let Some(path) = map.get(*key).and_then(Value::as_str)
            && is_dev_code_path_in_workspace(path, false, workspace_roots, cwd)
        {
            return Some(format!(
                "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
            ));
        }
    }
    if let Some(files) = map.get("files").and_then(Value::as_array) {
        for item in files {
            if let Some(path) = item.as_str()
                && is_dev_code_path_in_workspace(path, false, workspace_roots, cwd)
            {
                return Some(format!(
                    "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
                ));
            }
            if let Some(obj) = item.as_object() {
                for key in DIRECT_EDIT_PATH_KEYS {
                    if let Some(path) = obj.get(*key).and_then(Value::as_str)
                        && is_dev_code_path_in_workspace(path, false, workspace_roots, cwd)
                    {
                        return Some(format!(
                            "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
                        ));
                    }
                }
            }
        }
    }
    None
}

#[derive(Debug)]
struct PatchTarget {
    path: String,
    from_diff: bool,
}

fn extract_patch_targets(patch_text: &str) -> Vec<PatchTarget> {
    let mut targets = Vec::new();
    for line in patch_text.lines() {
        if let Some(rest) = line.strip_prefix("*** ") {
            for prefix in ["Update File:", "Add File:", "Delete File:", "Move to:"] {
                if let Some(p) = rest.strip_prefix(prefix) {
                    targets.push(PatchTarget {
                        path: p.trim().to_string(),
                        from_diff: false,
                    });
                    break;
                }
            }
            continue;
        }
        if let Some(p) = line
            .strip_prefix("+++ ")
            .or_else(|| line.strip_prefix("--- "))
        {
            targets.push(PatchTarget {
                path: p.trim().to_string(),
                from_diff: true,
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("diff --git ")
            && let Some((a, b)) = split_two_diff_paths(rest.trim())
        {
            targets.push(PatchTarget {
                path: a.to_string(),
                from_diff: true,
            });
            targets.push(PatchTarget {
                path: b.to_string(),
                from_diff: true,
            });
        }
    }
    targets
}

fn split_two_diff_paths(rest: &str) -> Option<(&str, &str)> {
    let (first, tail) = if let Some(after_quote) = rest.strip_prefix('"') {
        let end = after_quote.find('"')? + 2;
        (&rest[..end], rest[end..].trim_start())
    } else {
        let idx = rest.find(char::is_whitespace)?;
        (&rest[..idx], rest[idx..].trim_start())
    };
    let second = if let Some(after_quote) = tail.strip_prefix('"') {
        let end = after_quote.find('"')? + 2;
        &tail[..end]
    } else {
        tail.split_whitespace().next()?
    };
    Some((first, second))
}

fn inspect_apply_patch(
    tool_args: Option<&Value>,
    workspace_roots: &[PathBuf],
    cwd: Option<&Path>,
) -> Option<String> {
    let patch_text = match tool_args? {
        Value::String(s) => s.clone(),
        Value::Object(map) => {
            if let Some(s) = map.get("patch").and_then(Value::as_str) {
                s.to_string()
            } else if let Some(s) = map.get("input").and_then(Value::as_str) {
                s.to_string()
            } else if let Some(s) = map.get("command").and_then(Value::as_str) {
                s.to_string()
            } else {
                let arr = map.get("command").and_then(Value::as_array)?;
                arr.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("\n")
            }
        }
        _ => return None,
    };

    for t in extract_patch_targets(&patch_text) {
        if is_dev_code_path_in_workspace(&t.path, t.from_diff, workspace_roots, cwd) {
            return Some(format!(
                "strict 模式禁止直接通过 apply_patch 修改源码、测试或构建脚本（{}）。",
                t.path
            ));
        }
    }
    None
}
