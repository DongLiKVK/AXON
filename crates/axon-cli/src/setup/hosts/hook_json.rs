use std::path::Path;

use super::super::backup::SnapshotRecorder;
use super::super::patch::{parse_jsonc_object, patch_jsonc_top_level_key};
use super::fs_safety::{
    DisablePlan, atomic_write_file, existing_permissions, read_optional_utf8_file,
    safe_remove_regular_file, validate_regular_file_if_exists,
};
use axon_cli::hook_cmd::HookMode;
use serde_json::{Map, Value, json};

pub(super) const ANTIGRAVITY_FILL_POOL_PRE_MATCHER: &str = "invoke_subagent";
pub(super) const ANTIGRAVITY_STRICT_PRE_MATCHER: &str = "invoke_subagent|edit_file|write_file|write_to_file|replace_file_content|multi_replace_file_content|run_command";
pub(super) const ANTIGRAVITY_POST_MATCHER: &str =
    "call_mcp_tool|invoke_subagent|axon_dispatch|axon_job_status|axon_phase";

const CLAUDE_FILL_POOL_PRE_MATCHER: &str = "Agent|Task";
pub(super) const CLAUDE_STRICT_PRE_MATCHER: &str =
    "Agent|Task|Write|Edit|MultiEdit|NotebookEdit|Bash";
const CLAUDE_POST_MATCHER: &str = "Agent|Task|mcp__.*axon.*";

pub(super) const DSH_BRIDGE_DIR_NAME: &str = "axon-hook-bridge";

// ---------------------------------------------------------------------------
// Hook command formatting and managed-entry matching
// ---------------------------------------------------------------------------

fn normalize_exe_path_for_command(exe_path: &Path) -> String {
    let raw = exe_path.to_string_lossy();
    let stripped = if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{unc}")
    } else if let Some(plain) = raw.strip_prefix(r"\\?\") {
        plain.to_string()
    } else {
        raw.to_string()
    };
    stripped.replace('\\', "/")
}

fn format_hook_command(exe_path: &Path, host: &str, mode: HookMode) -> String {
    let normalized = normalize_exe_path_for_command(exe_path);
    let escaped = normalized.replace('"', r#"\""#);
    format!("\"{escaped}\" hook --host {host} --mode {}", mode.as_str())
}

fn split_command_tokens(command: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut buf = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_token = false;
    let mut chars = command.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_single {
            if ch == '\'' {
                in_single = false;
            } else {
                buf.push(ch);
            }
            continue;
        }
        if in_double {
            if ch == '\\'
                && let Some(&next) = chars.peek()
                && next == '"'
            {
                buf.push('"');
                let _ = chars.next();
                continue;
            }
            if ch == '"' {
                in_double = false;
            } else {
                buf.push(ch);
            }
            continue;
        }
        match ch {
            '\'' => {
                in_single = true;
                in_token = true;
            }
            '"' => {
                in_double = true;
                in_token = true;
            }
            c if c.is_whitespace() => {
                if in_token {
                    tokens.push(std::mem::take(&mut buf));
                    in_token = false;
                }
            }
            _ => {
                buf.push(ch);
                in_token = true;
            }
        }
    }
    if in_token {
        tokens.push(buf);
    }
    tokens
}

fn is_axon_managed_hook_command(command: &str, host: &str) -> bool {
    let tokens = split_command_tokens(command);
    if tokens.len() < 3 {
        return false;
    }
    let exe_leaf = tokens[0]
        .replace('\\', "/")
        .rsplit('/')
        .next()
        .unwrap_or(&tokens[0])
        .to_ascii_lowercase();
    if !exe_leaf.contains("axon") {
        return false;
    }
    if !tokens[1].eq_ignore_ascii_case("hook") {
        return false;
    }
    let mut i = 2;
    while i < tokens.len() {
        if tokens[i] == "--host" {
            if let Some(val) = tokens.get(i + 1)
                && val.eq_ignore_ascii_case(host)
            {
                return true;
            }
            i += 2;
            continue;
        }
        if let Some(val) = tokens[i].strip_prefix("--host=")
            && val.eq_ignore_ascii_case(host)
        {
            return true;
        }
        i += 1;
    }
    false
}

fn is_legacy_gate_command(command: &str) -> bool {
    command.to_ascii_lowercase().contains("gate.cjs")
}

fn strip_matching_commands_from_events<F>(events_obj: &mut Map<String, Value>, predicate: F) -> bool
where
    F: Fn(&str) -> bool,
{
    let mut changed = false;
    let keys: Vec<String> = events_obj.keys().cloned().collect();
    for event_key in keys {
        let remove_key = match events_obj.get_mut(&event_key) {
            Some(Value::Array(groups)) => {
                let mut kept_groups = Vec::with_capacity(groups.len());
                for group in std::mem::take(groups) {
                    if let Value::Object(mut group_obj) = group {
                        if let Some(Value::Array(inner_hooks)) = group_obj.get_mut("hooks") {
                            let orig_len = inner_hooks.len();
                            inner_hooks.retain(|entry| {
                                let cmd =
                                    entry.get("command").and_then(Value::as_str).unwrap_or("");
                                !predicate(cmd)
                            });
                            if inner_hooks.len() != orig_len {
                                changed = true;
                            }
                            if inner_hooks.is_empty() {
                                continue;
                            }
                        } else if let Some(cmd) = group_obj.get("command").and_then(Value::as_str)
                            && predicate(cmd)
                        {
                            changed = true;
                            continue;
                        }
                        kept_groups.push(Value::Object(group_obj));
                    } else {
                        kept_groups.push(group);
                    }
                }
                let is_empty = kept_groups.is_empty();
                *groups = kept_groups;
                is_empty
            }
            _ => false,
        };
        if remove_key {
            events_obj.remove(&event_key);
        }
    }
    changed
}

fn events_object_contains_command<F>(events_obj: &Map<String, Value>, predicate: F) -> bool
where
    F: Fn(&str) -> bool,
{
    for value in events_obj.values() {
        let Some(groups) = value.as_array() else {
            continue;
        };
        for group in groups {
            if let Some(hooks) = group.get("hooks").and_then(Value::as_array) {
                for entry in hooks {
                    if let Some(cmd) = entry.get("command").and_then(Value::as_str)
                        && predicate(cmd)
                    {
                        return true;
                    }
                }
            } else if let Some(cmd) = group.get("command").and_then(Value::as_str)
                && predicate(cmd)
            {
                return true;
            }
        }
    }
    false
}

fn append_hook_group(events_obj: &mut Map<String, Value>, event_name: &str, group: Value) {
    let entry = events_obj
        .entry(event_name.to_string())
        .or_insert_with(|| Value::Array(Vec::new()));
    if let Value::Array(arr) = entry {
        arr.push(group);
    }
}

fn cmd_hook(command: &str) -> Value {
    json!({ "type": "command", "command": command, "timeout": 5 })
}

fn read_json_object_or_empty(path: &Path) -> Result<(Option<String>, Map<String, Value>), String> {
    let Some(raw) = read_optional_utf8_file(path)? else {
        return Ok((None, Map::new()));
    };
    let obj = parse_jsonc_object(&raw, path)?;
    Ok((Some(raw), obj))
}

fn ensure_child_object<'a>(
    root: &'a mut Map<String, Value>,
    key: &str,
    path: &Path,
) -> Result<&'a mut Map<String, Value>, String> {
    root.entry(key)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| {
            format!(
                "existing '{key}' field is not a JSON object; refusing to overwrite '{}'",
                path.display()
            )
        })
}

// ---------------------------------------------------------------------------
// Per-host hook installation / revocation and manifests
// ---------------------------------------------------------------------------

pub(super) fn plan_enable_antigravity_hooks(
    hooks_path: &Path,
    exe_path: &Path,
    mode: HookMode,
) -> Result<String, String> {
    let (raw, mut root) = read_json_object_or_empty(hooks_path)?;
    let plugin_hooks = ensure_child_object(&mut root, "axon-controller", hooks_path)?;
    let _ = strip_matching_commands_from_events(plugin_hooks, |cmd| {
        is_axon_managed_hook_command(cmd, "antigravity")
    });

    let command = format_hook_command(exe_path, "antigravity", mode);
    let pre_matcher = match mode {
        HookMode::FillPool => ANTIGRAVITY_FILL_POOL_PRE_MATCHER,
        HookMode::Strict => ANTIGRAVITY_STRICT_PRE_MATCHER,
    };
    append_hook_group(
        plugin_hooks,
        "PreToolUse",
        json!({ "matcher": pre_matcher, "hooks": [cmd_hook(&command)] }),
    );
    append_hook_group(
        plugin_hooks,
        "PostToolUse",
        json!({ "matcher": ANTIGRAVITY_POST_MATCHER, "hooks": [cmd_hook(&command)] }),
    );
    append_hook_group(plugin_hooks, "Stop", cmd_hook(&command));
    patch_jsonc_top_level_key(
        raw.as_deref().unwrap_or(""),
        "axon-controller",
        root.get("axon-controller"),
    )
}

pub(super) fn plan_disable_antigravity_hooks(hooks_path: &Path) -> Result<DisablePlan, String> {
    let (raw, mut root) = read_json_object_or_empty(hooks_path)?;
    if raw.is_none() {
        return Ok(DisablePlan::NoOp);
    }
    let Some(Value::Object(plugin_hooks)) = root.get_mut("axon-controller") else {
        return Ok(DisablePlan::NoOp);
    };
    let changed = strip_matching_commands_from_events(plugin_hooks, |cmd| {
        is_axon_managed_hook_command(cmd, "antigravity")
    });
    if !changed {
        return Ok(DisablePlan::NoOp);
    }
    if plugin_hooks.is_empty() {
        root.remove("axon-controller");
    }
    if root.is_empty() {
        Ok(DisablePlan::Remove)
    } else {
        Ok(DisablePlan::Write(patch_jsonc_top_level_key(
            raw.as_deref().unwrap_or(""),
            "axon-controller",
            root.get("axon-controller"),
        )?))
    }
}

fn expected_antigravity_manifest() -> Value {
    json!({
        "name": "axon-controller",
        "version": "1.0.0",
        "description": "Axon setup managed controller rules for Antigravity",
        "managedBy": "axon-setup",
        "rules": [
            "rules/AGENTS.md"
        ]
    })
}

pub(super) fn serialize_antigravity_manifest() -> Result<String, String> {
    let pretty = serde_json::to_string_pretty(&expected_antigravity_manifest())
        .map_err(|_| "failed to serialize Antigravity plugin manifest".to_string())?;
    Ok(format!("{pretty}\n"))
}

pub(super) fn validate_antigravity_manifest(manifest_path: &Path) -> Result<bool, String> {
    let Some(raw) = read_optional_utf8_file(manifest_path)? else {
        return Ok(false);
    };

    let parsed: Value = serde_json::from_str(&raw).map_err(|_| {
        format!(
            "existing Antigravity plugin manifest is not valid JSON; refusing to overwrite '{}'",
            manifest_path.display()
        )
    })?;

    if parsed != expected_antigravity_manifest() {
        return Err(format!(
            "existing Antigravity plugin manifest conflicts with managed version; refusing to overwrite '{}'",
            manifest_path.display()
        ));
    }

    Ok(true)
}

pub(super) fn enable_codex_hooks(
    rec: &mut SnapshotRecorder,
    hooks_path: &Path,
    bak_path: &Path,
    exe_path: &Path,
    mode: HookMode,
) -> Result<(), String> {
    let (raw_opt, mut root) = read_json_object_or_empty(hooks_path)?;
    let hooks_obj = ensure_child_object(&mut root, "hooks", hooks_path)?;

    if let Some(raw) = raw_opt.as_deref()
        && events_object_contains_command(hooks_obj, is_legacy_gate_command)
    {
        if !validate_regular_file_if_exists(bak_path)? {
            let perms = existing_permissions(hooks_path)?;
            atomic_write_file(rec, bak_path, raw.as_bytes(), perms)?;
        }
        let _ = strip_matching_commands_from_events(hooks_obj, is_legacy_gate_command);
    }

    let _ = strip_matching_commands_from_events(hooks_obj, |cmd| {
        is_axon_managed_hook_command(cmd, "codex")
    });

    let command = format_hook_command(exe_path, "codex", mode);
    let group = json!({ "hooks": [cmd_hook(&command)] });
    append_hook_group(hooks_obj, "PreToolUse", group.clone());
    append_hook_group(hooks_obj, "PostToolUse", group.clone());
    append_hook_group(hooks_obj, "Stop", group);

    let next =
        patch_jsonc_top_level_key(raw_opt.as_deref().unwrap_or(""), "hooks", root.get("hooks"))?;
    let perms = existing_permissions(hooks_path)?;
    atomic_write_file(rec, hooks_path, next.as_bytes(), perms)
}

pub(super) fn disable_codex_hooks(
    rec: &mut SnapshotRecorder,
    hooks_path: &Path,
    bak_path: &Path,
) -> Result<(), String> {
    let _ = validate_regular_file_if_exists(hooks_path)?;
    if validate_regular_file_if_exists(bak_path)? {
        let backup_raw = read_optional_utf8_file(bak_path)?.unwrap_or_default();
        let perms = existing_permissions(bak_path)?;
        atomic_write_file(rec, hooks_path, backup_raw.as_bytes(), perms)?;
        safe_remove_regular_file(rec, bak_path)?;
        return Ok(());
    }

    let (raw_opt, mut root) = read_json_object_or_empty(hooks_path)?;
    if raw_opt.is_none() {
        return Ok(());
    }
    let Some(Value::Object(hooks_obj)) = root.get_mut("hooks") else {
        return Ok(());
    };
    let changed = strip_matching_commands_from_events(hooks_obj, |cmd| {
        is_axon_managed_hook_command(cmd, "codex")
    });
    if !changed {
        return Ok(());
    }
    if hooks_obj.is_empty() {
        root.remove("hooks");
    }
    if root.is_empty() {
        safe_remove_regular_file(rec, hooks_path)
    } else {
        let next = patch_jsonc_top_level_key(
            raw_opt.as_deref().unwrap_or(""),
            "hooks",
            root.get("hooks"),
        )?;
        let perms = existing_permissions(hooks_path)?;
        atomic_write_file(rec, hooks_path, next.as_bytes(), perms)
    }
}

pub(super) fn enable_claude_hooks(
    rec: &mut SnapshotRecorder,
    settings_path: &Path,
    exe_path: &Path,
    mode: HookMode,
) -> Result<(), String> {
    let (raw_opt, mut root) = read_json_object_or_empty(settings_path)?;
    let hooks_obj = ensure_child_object(&mut root, "hooks", settings_path)?;
    let _ = strip_matching_commands_from_events(hooks_obj, |cmd| {
        is_axon_managed_hook_command(cmd, "claude")
    });

    let command = format_hook_command(exe_path, "claude", mode);
    let pre_matcher = match mode {
        HookMode::FillPool => CLAUDE_FILL_POOL_PRE_MATCHER,
        HookMode::Strict => CLAUDE_STRICT_PRE_MATCHER,
    };
    append_hook_group(
        hooks_obj,
        "PreToolUse",
        json!({ "matcher": pre_matcher, "hooks": [cmd_hook(&command)] }),
    );
    append_hook_group(
        hooks_obj,
        "PostToolUse",
        json!({ "matcher": CLAUDE_POST_MATCHER, "hooks": [cmd_hook(&command)] }),
    );
    append_hook_group(hooks_obj, "Stop", json!({ "hooks": [cmd_hook(&command)] }));

    let next =
        patch_jsonc_top_level_key(raw_opt.as_deref().unwrap_or(""), "hooks", root.get("hooks"))?;
    let perms = existing_permissions(settings_path)?;
    atomic_write_file(rec, settings_path, next.as_bytes(), perms)
}

pub(super) fn disable_claude_hooks(
    rec: &mut SnapshotRecorder,
    settings_path: &Path,
) -> Result<(), String> {
    let (raw_opt, mut root) = read_json_object_or_empty(settings_path)?;
    if raw_opt.is_none() {
        return Ok(());
    }
    let Some(Value::Object(hooks_obj)) = root.get_mut("hooks") else {
        return Ok(());
    };
    let changed = strip_matching_commands_from_events(hooks_obj, |cmd| {
        is_axon_managed_hook_command(cmd, "claude")
    });
    if !changed {
        return Ok(());
    }
    if hooks_obj.is_empty() {
        root.remove("hooks");
    }
    if root.is_empty() {
        safe_remove_regular_file(rec, settings_path)
    } else {
        let next = patch_jsonc_top_level_key(
            raw_opt.as_deref().unwrap_or(""),
            "hooks",
            root.get("hooks"),
        )?;
        let perms = existing_permissions(settings_path)?;
        atomic_write_file(rec, settings_path, next.as_bytes(), perms)
    }
}

pub(super) fn serialize_dsh_bridge_manifest(
    exe_path: &Path,
    mode: HookMode,
) -> Result<String, String> {
    let command = format_hook_command(exe_path, "dsh", mode);
    let manifest = json!({
        "name": DSH_BRIDGE_DIR_NAME,
        "version": "1.0.0",
        "description": "Optional thin DSH bridge forwarding hook events to native axon hook",
        "managedBy": "axon-setup",
        "host": "dsh",
        "hookMode": mode.as_str(),
        "entry": "bridge.mjs",
        "command": command,
    });
    let pretty = serde_json::to_string_pretty(&manifest)
        .map_err(|_| "failed to serialize DSH hook bridge manifest".to_string())?;
    Ok(format!("{pretty}\n"))
}

pub(super) fn validate_dsh_bridge_manifest(manifest_path: &Path) -> Result<bool, String> {
    let Some(raw) = read_optional_utf8_file(manifest_path)? else {
        return Ok(false);
    };
    let parsed: Value = serde_json::from_str(&raw).map_err(|_| {
        format!(
            "existing DSH bridge manifest is not valid JSON; refusing to overwrite '{}'",
            manifest_path.display()
        )
    })?;
    let name_ok = parsed.get("name").and_then(Value::as_str) == Some(DSH_BRIDGE_DIR_NAME);
    let managed_ok = parsed.get("managedBy").and_then(Value::as_str) == Some("axon-setup");
    if !name_ok || !managed_ok {
        return Err(format!(
            "existing DSH bridge manifest conflicts with managed version; refusing to overwrite '{}'",
            manifest_path.display()
        ));
    }
    Ok(true)
}

pub(super) fn render_dsh_bridge_js(exe_path: &Path, mode: HookMode) -> String {
    let exe = normalize_exe_path_for_command(exe_path);
    let exe_json = serde_json::to_string(&exe).unwrap_or_else(|_| "\"axon\"".to_string());
    let mode_json =
        serde_json::to_string(mode.as_str()).unwrap_or_else(|_| "\"fill-pool\"".to_string());
    format!(
        r#"// Managed by `axon setup` — optional fail-open bridge to native `axon hook --host dsh`.
import {{ spawn }} from 'node:child_process';

const AXON_EXE = {exe_json};
const HOOK_MODE = {mode_json};
const TIMEOUT_MS = 5000;

export function evaluateDshHookEvent(event) {{
  return new Promise((resolve) => {{
    const fallback = {{ allow: true }};
    let settled = false;
    const finish = (value) => {{
      if (!settled) {{
        settled = true;
        resolve(value);
      }}
    }};

    let child;
    try {{
      child = spawn(AXON_EXE, ['hook', '--host', 'dsh', '--mode', HOOK_MODE], {{
        stdio: ['pipe', 'pipe', 'ignore'],
        windowsHide: true,
      }});
    }} catch {{
      finish(fallback);
      return;
    }}

    const timer = setTimeout(() => {{
      try {{ child.kill(); }} catch {{}}
      finish(fallback);
    }}, TIMEOUT_MS);

    let stdout = '';
    child.stdout.on('data', (chunk) => {{ stdout += chunk.toString('utf8'); }});
    child.on('error', () => {{ clearTimeout(timer); finish(fallback); }});
    child.on('close', (code) => {{
      clearTimeout(timer);
      if (code !== 0) {{
        finish(fallback);
        return;
      }}
      try {{
        const parsed = JSON.parse(stdout.trim());
        if (parsed && typeof parsed.allow === 'boolean') {{
          finish(parsed);
          return;
        }}
      }} catch {{}}
      finish(fallback);
    }});

    try {{
      child.stdin.end(JSON.stringify(event ?? {{}}));
    }} catch {{
      clearTimeout(timer);
      finish(fallback);
    }}
  }});
}}
"#
    )
}

pub(super) fn render_dsh_bridge_readme(exe_path: &Path, mode: HookMode) -> String {
    let cmd = format_hook_command(exe_path, "dsh", mode);
    format!(
        r#"# Axon DSH Hook Bridge

本目录由 `axon setup` 按用户明确授权生成，用于将 DSH 插件事件转发给原生 `axon hook --host dsh` 命令。

## 调用命令

```text
{cmd}
```

## 输入输出契约

- 输入（stdin）：单条 JSON 事件（≤ 2 MiB），支持标准 `PreToolUse` / `PostToolUse` 以及 `{{"event":"subagent","phase":"before"|"after",...}}`。
- 输出（stdout）：单行 JSON：`{{"allow": true}}` 或 `{{"allow": false, "reason": "..."}}`。
- 异常、超时、守护进程未就绪或槽位打满时严格 **Fail-Open** 返回 `{{"allow": true}}`。
- 临时旁路：设置环境变量 `AXON_HOOK_OFF=1`；子任务防递归：`AXON_WORKER=1` 或事件携带 `isSubagent: true`。

## 接入方式

在 DSH 插件中按需导入 `./bridge.mjs` 并调用 `evaluateDshHookEvent(event)`。无需时重新运行 `axon setup` 选择 DSH 并点击「撤销主控模式」即可自动移除。
"#
    )
}
