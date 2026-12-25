use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};

use super::backup::SnapshotRecorder;
use super::patch::{parse_jsonc_object, patch_jsonc_top_level_key};
use axon_cli::hook_cmd::HookMode;
use serde_json::{Map, Value, json};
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

const ANTIGRAVITY_FILL_POOL_PRE_MATCHER: &str = "invoke_subagent";
const ANTIGRAVITY_STRICT_PRE_MATCHER: &str = "invoke_subagent|edit_file|write_file|write_to_file|replace_file_content|multi_replace_file_content|run_command";
const ANTIGRAVITY_POST_MATCHER: &str =
    "call_mcp_tool|invoke_subagent|axon_dispatch|axon_job_status|axon_phase";

const CLAUDE_FILL_POOL_PRE_MATCHER: &str = "Agent|Task";
const CLAUDE_STRICT_PRE_MATCHER: &str = "Agent|Task|Write|Edit|MultiEdit|NotebookEdit|Bash";
const CLAUDE_POST_MATCHER: &str = "Agent|Task|mcp__.*axon.*";

const DSH_BRIDGE_DIR_NAME: &str = "axon-hook-bridge";

#[derive(Debug, Clone)]
struct SetupContext {
    home: PathBuf,
    codex_home: Option<PathBuf>,
    dsh_home: Option<PathBuf>,
    claude_home: Option<PathBuf>,
    exe_path: PathBuf,
}

impl SetupContext {
    fn from_process() -> Result<Self, String> {
        let home = resolve_home_dir()?;
        let codex_home = resolve_optional_env_dir("CODEX_HOME")?;
        let dsh_home = resolve_optional_env_dir("DSH_HOME")?;
        let claude_home = resolve_optional_env_dir("CLAUDE_CONFIG_DIR")?;
        let exe_path = env::current_exe()
            .map_err(|err| format!("failed to resolve current axon executable path: {err}"))?;
        Ok(Self {
            home,
            codex_home,
            dsh_home,
            claude_home,
            exe_path,
        })
    }

    fn resolve_subdir(
        &self,
        override_dir: Option<&Path>,
        default_subdir: &str,
    ) -> (PathBuf, PathBuf) {
        if let Some(dir) = override_dir {
            (dir.to_path_buf(), dir.to_path_buf())
        } else {
            (self.home.clone(), self.home.join(default_subdir))
        }
    }
}

/// Applies or revokes the managed Axon controller rules and optional native hooks
/// for a supported host (`"codex"`, `"dsh"`, `"antigravity"`, or `"claude"`).
pub(super) fn apply(host: &str, enable: bool, hook_mode: Option<HookMode>) -> Result<(), String> {
    let ctx = SetupContext::from_process()?;
    apply_with_context(&ctx, host, enable, hook_mode)
}

fn apply_with_context(
    ctx: &SetupContext,
    host: &str,
    enable: bool,
    hook_mode: Option<HookMode>,
) -> Result<(), String> {
    let mut rec = SnapshotRecorder::new(host)?;
    let res = match host {
        "codex" => apply_codex(ctx, &mut rec, enable, hook_mode),
        "dsh" => apply_dsh(ctx, &mut rec, enable, hook_mode),
        "antigravity" => apply_antigravity(ctx, &mut rec, enable, hook_mode),
        "claude" => apply_claude(ctx, &mut rec, enable, hook_mode),
        _ => Err(format!(
            "unsupported host '{host}': expected one of \"codex\", \"dsh\", \"antigravity\", or \"claude\""
        )),
    };
    let _ = rec.finalize()?;
    res
}

fn apply_codex(
    ctx: &SetupContext,
    rec: &mut SnapshotRecorder,
    enable: bool,
    hook_mode: Option<HookMode>,
) -> Result<(), String> {
    let (anchor, codex_home) = ctx.resolve_subdir(ctx.codex_home.as_deref(), ".codex");
    // Codex prioritizes `AGENTS.override.md` over `AGENTS.md` when present.
    let override_path = codex_home.join("AGENTS.override.md");
    let target_file = match fs::symlink_metadata(&override_path) {
        Ok(_) => override_path,
        Err(err) if err.kind() == io::ErrorKind::NotFound => codex_home.join("AGENTS.md"),
        Err(err) => {
            return Err(format!(
                "failed to inspect Codex override rules path '{}': {}",
                override_path.display(),
                err.kind()
            ));
        }
    };

    apply_markdown_file(rec, &anchor, &codex_home, &target_file, enable)?;

    let hooks_path = codex_home.join("hooks.json");
    let bak_path = codex_home.join("hooks.json.bak");
    if enable {
        if let Some(mode) = hook_mode {
            ensure_safe_dir_chain(&anchor, &codex_home)?;
            enable_codex_hooks(rec, &hooks_path, &bak_path, &ctx.exe_path, mode)?;
        }
    } else if validate_existing_dir_chain(&anchor, &codex_home)? {
        disable_codex_hooks(rec, &hooks_path, &bak_path)?;
    }

    Ok(())
}

fn apply_claude(
    ctx: &SetupContext,
    rec: &mut SnapshotRecorder,
    enable: bool,
    hook_mode: Option<HookMode>,
) -> Result<(), String> {
    let (anchor, claude_home) = ctx.resolve_subdir(ctx.claude_home.as_deref(), ".claude");
    let rules_file = claude_home.join("CLAUDE.md");
    apply_markdown_file(rec, &anchor, &claude_home, &rules_file, enable)?;

    let settings_path = claude_home.join("settings.json");
    if enable {
        if let Some(mode) = hook_mode {
            ensure_safe_dir_chain(&anchor, &claude_home)?;
            enable_claude_hooks(rec, &settings_path, &ctx.exe_path, mode)?;
        }
    } else if validate_existing_dir_chain(&anchor, &claude_home)? {
        disable_claude_hooks(rec, &settings_path)?;
    }

    Ok(())
}

fn apply_dsh(
    ctx: &SetupContext,
    rec: &mut SnapshotRecorder,
    enable: bool,
    hook_mode: Option<HookMode>,
) -> Result<(), String> {
    let (anchor, dsh_home) = ctx.resolve_subdir(ctx.dsh_home.as_deref(), ".dsh");
    let target_file = dsh_home.join("AGENTS.md");
    apply_markdown_file(rec, &anchor, &dsh_home, &target_file, enable)?;

    let plugins_dir = dsh_home.join("plugins");
    let bridge_dir = plugins_dir.join(DSH_BRIDGE_DIR_NAME);
    if enable {
        if let Some(mode) = hook_mode {
            validate_existing_dir_chain(&anchor, &bridge_dir)?;
            let manifest_path = bridge_dir.join("plugin.json");
            let _ = validate_dsh_bridge_manifest(&manifest_path)?;
            ensure_safe_dir_chain(&anchor, &bridge_dir)?;

            let manifest = serialize_dsh_bridge_manifest(&ctx.exe_path, mode)?;
            let bridge_js = render_dsh_bridge_js(&ctx.exe_path, mode);
            let readme = render_dsh_bridge_readme(&ctx.exe_path, mode);
            atomic_write_file(rec, &manifest_path, manifest.as_bytes(), None)?;
            atomic_write_file(
                rec,
                &bridge_dir.join("bridge.mjs"),
                bridge_js.as_bytes(),
                None,
            )?;
            atomic_write_file(rec, &bridge_dir.join("README.md"), readme.as_bytes(), None)?;
        }
    } else if validate_existing_dir_chain(&anchor, &bridge_dir)? {
        let manifest_path = bridge_dir.join("plugin.json");
        if validate_dsh_bridge_manifest(&manifest_path)? {
            safe_remove_regular_file(rec, &bridge_dir.join("bridge.mjs"))?;
            safe_remove_regular_file(rec, &bridge_dir.join("README.md"))?;
            safe_remove_regular_file(rec, &manifest_path)?;
            remove_dir_if_empty(&bridge_dir)?;
            remove_dir_if_empty(&plugins_dir)?;
        }
    }

    Ok(())
}

fn apply_antigravity(
    ctx: &SetupContext,
    rec: &mut SnapshotRecorder,
    enable: bool,
    hook_mode: Option<HookMode>,
) -> Result<(), String> {
    let home = &ctx.home;
    let plugin_dir = home
        .join(".gemini")
        .join("config")
        .join("plugins")
        .join("axon-controller");
    let manifest_path = plugin_dir.join("plugin.json");
    let rules_dir = plugin_dir.join("rules");
    let rules_path = rules_dir.join("AGENTS.md");
    let hooks_path = plugin_dir.join("hooks.json");

    if enable {
        validate_existing_dir_chain(home, &rules_dir)?;
        let manifest_exists = validate_antigravity_manifest(&manifest_path)?;
        let existing_rules = read_optional_utf8_file(&rules_path)?;
        let next_rules = plan_enable_markdown(existing_rules.as_deref(), &rules_path)?;

        // Validate hooks.json before creating/modifying anything if hooks were requested.
        let planned_hooks = match hook_mode {
            Some(mode) => Some(plan_enable_antigravity_hooks(
                &hooks_path,
                &ctx.exe_path,
                mode,
            )?),
            None => None,
        };

        ensure_safe_dir_chain(home, &rules_dir)?;

        if !manifest_exists {
            let manifest_bytes = serialize_antigravity_manifest()?;
            atomic_write_file(rec, &manifest_path, manifest_bytes.as_bytes(), None)?;
        }

        if let Some(updated) = next_rules {
            let perms = existing_permissions(&rules_path)?;
            atomic_write_file(rec, &rules_path, updated.as_bytes(), perms)?;
        }

        if let Some(hooks_json) = planned_hooks {
            let perms = existing_permissions(&hooks_path)?;
            atomic_write_file(rec, &hooks_path, hooks_json.as_bytes(), perms)?;
        }

        eprintln!(
            "Axon Antigravity plugin installed at '{}'. Please enable the \"axon-controller\" plugin in Antigravity.",
            plugin_dir.display()
        );
        Ok(())
    } else {
        if !validate_existing_dir_chain(home, &plugin_dir)? {
            return Ok(());
        }
        let manifest_exists = validate_antigravity_manifest(&manifest_path)?;

        let rules_dir_exists = validate_existing_dir_chain(&plugin_dir, &rules_dir)?;
        let rules_action = if rules_dir_exists {
            let existing_rules = read_optional_utf8_file(&rules_path)?;
            plan_disable_markdown(existing_rules.as_deref(), &rules_path)?
        } else {
            DisablePlan::NoOp
        };

        let hooks_action = plan_disable_antigravity_hooks(&hooks_path)?;

        match rules_action {
            DisablePlan::NoOp => {}
            DisablePlan::Write(updated) => {
                let perms = existing_permissions(&rules_path)?;
                atomic_write_file(rec, &rules_path, updated.as_bytes(), perms)?;
            }
            DisablePlan::Remove => {
                safe_remove_regular_file(rec, &rules_path)?;
            }
        }

        match hooks_action {
            DisablePlan::NoOp => {}
            DisablePlan::Write(updated) => {
                let perms = existing_permissions(&hooks_path)?;
                atomic_write_file(rec, &hooks_path, updated.as_bytes(), perms)?;
            }
            DisablePlan::Remove => {
                safe_remove_regular_file(rec, &hooks_path)?;
            }
        }

        if manifest_exists {
            safe_remove_regular_file(rec, &manifest_path)?;
        }

        if rules_dir_exists {
            remove_dir_if_empty(&rules_dir)?;
        }
        remove_dir_if_empty(&plugin_dir)?;
        Ok(())
    }
}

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
// Per-host hook installation / revocation
// ---------------------------------------------------------------------------

fn plan_enable_antigravity_hooks(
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

fn plan_disable_antigravity_hooks(hooks_path: &Path) -> Result<DisablePlan, String> {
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

fn enable_codex_hooks(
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

fn disable_codex_hooks(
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

fn enable_claude_hooks(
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

fn disable_claude_hooks(rec: &mut SnapshotRecorder, settings_path: &Path) -> Result<(), String> {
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

fn serialize_dsh_bridge_manifest(exe_path: &Path, mode: HookMode) -> Result<String, String> {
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

fn validate_dsh_bridge_manifest(manifest_path: &Path) -> Result<bool, String> {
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

fn render_dsh_bridge_js(exe_path: &Path, mode: HookMode) -> String {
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

fn render_dsh_bridge_readme(exe_path: &Path, mode: HookMode) -> String {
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

// ---------------------------------------------------------------------------
// Shared safe filesystem helpers and managed Markdown rule handling
// ---------------------------------------------------------------------------

fn apply_markdown_file(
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

fn resolve_home_dir() -> Result<PathBuf, String> {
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

fn resolve_optional_env_dir(env_var: &str) -> Result<Option<PathBuf>, String> {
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

fn validate_existing_dir_chain(anchor: &Path, target_dir: &Path) -> Result<bool, String> {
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

fn ensure_safe_dir_chain(anchor: &Path, target_dir: &Path) -> Result<(), String> {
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

fn validate_regular_file_if_exists(path: &Path) -> Result<bool, String> {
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

fn read_optional_utf8_file(path: &Path) -> Result<Option<String>, String> {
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

fn existing_permissions(path: &Path) -> Result<Option<fs::Permissions>, String> {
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

fn atomic_write_file(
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

fn safe_remove_regular_file(rec: &mut SnapshotRecorder, path: &Path) -> Result<(), String> {
    if !validate_regular_file_if_exists(path)? {
        return Ok(());
    }
    rec.record_before_write(path)?;
    fs::remove_file(path)
        .map_err(|err| format!("failed to remove file '{}': {}", path.display(), err.kind()))
}

fn remove_dir_if_empty(dir: &Path) -> Result<(), String> {
    if !check_dir_if_exists(dir)? {
        return Ok(());
    }
    match fs::remove_dir(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Ok(()),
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

fn serialize_antigravity_manifest() -> Result<String, String> {
    let pretty = serde_json::to_string_pretty(&expected_antigravity_manifest())
        .map_err(|_| "failed to serialize Antigravity plugin manifest".to_string())?;
    Ok(format!("{pretty}\n"))
}

fn validate_antigravity_manifest(manifest_path: &Path) -> Result<bool, String> {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ManagedSpan {
    start: usize,
    end: usize,
}

enum DisablePlan {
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

fn plan_enable_markdown(existing: Option<&str>, path: &Path) -> Result<Option<String>, String> {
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

fn plan_disable_markdown(existing: Option<&str>, path: &Path) -> Result<DisablePlan, String> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn test_ctx(home: &Path) -> SetupContext {
        SetupContext {
            home: home.to_path_buf(),
            codex_home: Some(home.join("codex")),
            dsh_home: Some(home.join("dsh")),
            claude_home: Some(home.join("claude")),
            exe_path: PathBuf::from(r"C:\Program Files\Axon\axon.exe"),
        }
    }

    #[test]
    fn consent_boundary_writes_no_hooks_when_unchecked() {
        let dir = tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        for host in ["antigravity", "codex", "claude", "dsh"] {
            apply_with_context(&ctx, host, true, None).unwrap();
        }
        assert!(
            !dir.path()
                .join(".gemini/config/plugins/axon-controller/hooks.json")
                .exists()
        );
        assert!(!dir.path().join("codex/hooks.json").exists());
        assert!(!dir.path().join("claude/settings.json").exists());
        assert!(!dir.path().join("dsh/plugins/axon-hook-bridge").exists());
    }

    #[test]
    fn antigravity_hooks_preserve_axon_rs_and_revoke_idempotently() {
        let dir = tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        let axon_rs_hooks = dir.path().join(".gemini/config/plugins/axon-rs/hooks.json");
        fs::create_dir_all(axon_rs_hooks.parent().unwrap()).unwrap();
        let untouched = r#"{"axon-rs":{"PreToolUse":[]}}"#;
        fs::write(&axon_rs_hooks, untouched).unwrap();

        apply_with_context(&ctx, "antigravity", true, Some(HookMode::FillPool)).unwrap();
        let controller_dir = dir.path().join(".gemini/config/plugins/axon-controller");
        assert!(controller_dir.join("plugin.json").exists());
        assert!(controller_dir.join("rules/AGENTS.md").exists());
        let hooks: Value =
            serde_json::from_str(&fs::read_to_string(controller_dir.join("hooks.json")).unwrap())
                .unwrap();
        assert_eq!(
            hooks["axon-controller"]["PreToolUse"][0]["matcher"],
            ANTIGRAVITY_FILL_POOL_PRE_MATCHER
        );
        assert_eq!(
            hooks["axon-controller"]["PostToolUse"][0]["matcher"],
            ANTIGRAVITY_POST_MATCHER
        );
        let stop_fill = hooks["axon-controller"]["Stop"].as_array().unwrap();
        assert_eq!(stop_fill.len(), 1);
        assert_eq!(stop_fill[0]["type"], "command");
        assert!(stop_fill[0].get("hooks").is_none());
        assert!(
            stop_fill[0]["command"]
                .as_str()
                .unwrap()
                .contains("hook --host antigravity --mode fill-pool")
        );

        // Re-enable in strict mode replaces in place without duplicating entries.
        apply_with_context(&ctx, "antigravity", true, Some(HookMode::Strict)).unwrap();
        let hooks_strict: Value =
            serde_json::from_str(&fs::read_to_string(controller_dir.join("hooks.json")).unwrap())
                .unwrap();
        assert_eq!(
            hooks_strict["axon-controller"]["PreToolUse"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            hooks_strict["axon-controller"]["PreToolUse"][0]["matcher"],
            ANTIGRAVITY_STRICT_PRE_MATCHER
        );
        let stop_strict = hooks_strict["axon-controller"]["Stop"].as_array().unwrap();
        assert_eq!(stop_strict.len(), 1);
        assert_eq!(stop_strict[0]["type"], "command");
        assert!(stop_strict[0].get("hooks").is_none());
        assert!(
            stop_strict[0]["command"]
                .as_str()
                .unwrap()
                .contains("--mode strict")
        );
        assert_eq!(fs::read_to_string(&axon_rs_hooks).unwrap(), untouched);

        // Disable twice is idempotent and leaves sibling axon-rs untouched.
        apply_with_context(&ctx, "antigravity", false, None).unwrap();
        assert!(!controller_dir.exists());
        apply_with_context(&ctx, "antigravity", false, None).unwrap();
        assert_eq!(fs::read_to_string(&axon_rs_hooks).unwrap(), untouched);
    }

    #[test]
    fn codex_backs_up_gate_cjs_and_restores_on_disable() {
        let dir = tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        let codex_dir = ctx.codex_home.as_ref().unwrap();
        fs::create_dir_all(codex_dir).unwrap();
        let original = serde_json::to_string_pretty(&json!({
            "hooks": {
                "PreToolUse": [
                    {
                        "hooks": [
                            { "type": "command", "command": "node C:/old/gate.cjs", "timeout": 8 },
                            { "type": "command", "command": "node C:/other/keep.mjs", "timeout": 5 }
                        ]
                    }
                ],
                "Stop": [
                    {
                        "hooks": [
                            { "type": "command", "command": "node C:/old/gate.cjs", "timeout": 8 }
                        ]
                    }
                ]
            }
        }))
        .unwrap();
        let hooks_path = codex_dir.join("hooks.json");
        let bak_path = codex_dir.join("hooks.json.bak");
        fs::write(&hooks_path, &original).unwrap();

        apply_with_context(&ctx, "codex", true, Some(HookMode::FillPool)).unwrap();
        assert_eq!(fs::read_to_string(&bak_path).unwrap(), original);
        let active: Value =
            serde_json::from_str(&fs::read_to_string(&hooks_path).unwrap()).unwrap();
        let pre_str = active["hooks"]["PreToolUse"].to_string();
        assert!(!pre_str.contains("gate.cjs"));
        assert!(pre_str.contains("keep.mjs"));
        assert!(pre_str.contains("hook --host codex --mode fill-pool"));
        let stop_str = active["hooks"]["Stop"].to_string();
        assert!(!stop_str.contains("gate.cjs"));
        assert!(stop_str.contains("hook --host codex --mode fill-pool"));

        // Switching to strict mode preserves original .bak.
        apply_with_context(&ctx, "codex", true, Some(HookMode::Strict)).unwrap();
        assert_eq!(fs::read_to_string(&bak_path).unwrap(), original);
        let strict: Value =
            serde_json::from_str(&fs::read_to_string(&hooks_path).unwrap()).unwrap();
        let strict_pre = strict["hooks"]["PreToolUse"].to_string();
        assert!(strict_pre.contains("--mode strict"));
        assert!(!strict_pre.contains("--mode fill-pool"));
        let strict_stop = strict["hooks"]["Stop"].to_string();
        assert!(strict_stop.contains("--mode strict"));
        assert!(!strict_stop.contains("--mode fill-pool"));

        // Disable restores exact original bytes and deletes .bak.
        apply_with_context(&ctx, "codex", false, None).unwrap();
        assert!(!bak_path.exists());
        assert_eq!(fs::read_to_string(&hooks_path).unwrap(), original);

        // Second disable is a pure no-op.
        apply_with_context(&ctx, "codex", false, None).unwrap();
        assert_eq!(fs::read_to_string(&hooks_path).unwrap(), original);
    }

    #[test]
    fn codex_clean_enable_disable_without_gate_cjs() {
        let dir = tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        let hooks_path = ctx.codex_home.as_ref().unwrap().join("hooks.json");
        let bak_path = ctx.codex_home.as_ref().unwrap().join("hooks.json.bak");

        apply_with_context(&ctx, "codex", true, Some(HookMode::FillPool)).unwrap();
        assert!(hooks_path.exists());
        assert!(!bak_path.exists());

        apply_with_context(&ctx, "codex", false, None).unwrap();
        assert!(!hooks_path.exists());
        apply_with_context(&ctx, "codex", false, None).unwrap();
    }

    #[test]
    fn claude_merges_settings_json_incrementally_and_preserves_other_fields() {
        let dir = tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        let claude_dir = ctx.claude_home.as_ref().unwrap();
        fs::create_dir_all(claude_dir).unwrap();
        let settings_path = claude_dir.join("settings.json");
        fs::write(
            &settings_path,
            serde_json::to_string_pretty(&json!({
                "model": "claude-sonnet",
                "env": { "FOO": "bar" },
                "hooks": {
                    "PreToolUse": [
                        {
                            "matcher": "Bash",
                            "hooks": [{ "type": "command", "command": "echo user-hook", "timeout": 3 }]
                        }
                    ]
                }
            }))
            .unwrap(),
        )
        .unwrap();

        apply_with_context(&ctx, "claude", true, Some(HookMode::FillPool)).unwrap();
        apply_with_context(&ctx, "claude", true, Some(HookMode::Strict)).unwrap();
        let updated: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).unwrap()).unwrap();
        assert_eq!(updated["model"], "claude-sonnet");
        assert_eq!(updated["env"]["FOO"], "bar");
        let pre = updated["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(pre.len(), 2);
        assert_eq!(pre[0]["hooks"][0]["command"], "echo user-hook");
        assert_eq!(pre[1]["matcher"], CLAUDE_STRICT_PRE_MATCHER);
        let stop = updated["hooks"]["Stop"].as_array().unwrap();
        assert_eq!(stop.len(), 1);
        assert!(stop[0].to_string().contains("--mode strict"));

        apply_with_context(&ctx, "claude", false, None).unwrap();
        let after: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).unwrap()).unwrap();
        assert_eq!(after["model"], "claude-sonnet");
        assert_eq!(after["env"]["FOO"], "bar");
        assert_eq!(after["hooks"]["PreToolUse"].as_array().unwrap().len(), 1);
        assert_eq!(after["hooks"]["PreToolUse"][0]["matcher"], "Bash");
        assert!(after["hooks"].get("PostToolUse").is_none());
        assert!(after["hooks"].get("Stop").is_none());

        // Second disable is idempotent.
        apply_with_context(&ctx, "claude", false, None).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&fs::read_to_string(&settings_path).unwrap()).unwrap(),
            after
        );
    }

    #[test]
    fn dsh_bridge_generation_revocation_and_conflict_refusal() {
        let dir = tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        let bridge_dir = ctx
            .dsh_home
            .as_ref()
            .unwrap()
            .join("plugins")
            .join(DSH_BRIDGE_DIR_NAME);

        apply_with_context(&ctx, "dsh", true, Some(HookMode::FillPool)).unwrap();
        let manifest: Value =
            serde_json::from_str(&fs::read_to_string(bridge_dir.join("plugin.json")).unwrap())
                .unwrap();
        assert_eq!(manifest["managedBy"], "axon-setup");
        assert!(
            manifest["command"]
                .as_str()
                .unwrap()
                .contains("hook --host dsh --mode fill-pool")
        );
        assert!(bridge_dir.join("bridge.mjs").exists());
        assert!(bridge_dir.join("README.md").exists());

        apply_with_context(&ctx, "dsh", false, None).unwrap();
        assert!(!bridge_dir.exists());
        apply_with_context(&ctx, "dsh", false, None).unwrap();

        // Refuse to overwrite an unmanaged manifest.
        fs::create_dir_all(&bridge_dir).unwrap();
        fs::write(bridge_dir.join("plugin.json"), r#"{"name":"custom"}"#).unwrap();
        assert!(apply_with_context(&ctx, "dsh", true, Some(HookMode::FillPool)).is_err());
    }

    #[test]
    fn claude_jsonc_comments_survive_enable_and_disable() {
        let dir = tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        let claude_dir = ctx.claude_home.as_ref().unwrap();
        fs::create_dir_all(claude_dir).unwrap();
        let settings_path = claude_dir.join("settings.json");
        let original = "{\n  // preserve user header comment\n  \"model\": \"claude-sonnet\" /* inline */\n}\n";
        fs::write(&settings_path, original).unwrap();

        apply_with_context(&ctx, "claude", true, Some(HookMode::FillPool)).unwrap();
        let enabled = fs::read_to_string(&settings_path).unwrap();
        assert!(enabled.contains("// preserve user header comment"));
        assert!(enabled.contains("/* inline */"));
        assert!(enabled.contains("\"hooks\""));

        apply_with_context(&ctx, "claude", false, None).unwrap();
        let disabled = fs::read_to_string(&settings_path).unwrap();
        assert!(disabled.contains("// preserve user header comment"));
        assert!(disabled.contains("/* inline */"));
        assert!(!disabled.contains("\"hooks\""));
    }
}
