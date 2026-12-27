use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::backup::SnapshotRecorder;
use axon_cli::hook_cmd::HookMode;
#[cfg(test)]
use serde_json::{Value, json};

mod fs_safety;
mod hook_json;

use fs_safety::{
    DisablePlan, apply_markdown_file, atomic_write_file, ensure_safe_dir_chain,
    existing_permissions, plan_disable_markdown, plan_enable_markdown, read_optional_utf8_file,
    remove_dir_if_empty, resolve_home_dir, resolve_optional_env_dir, safe_remove_regular_file,
    validate_existing_dir_chain,
};
#[cfg(test)]
use hook_json::{
    ANTIGRAVITY_FILL_POOL_PRE_MATCHER, ANTIGRAVITY_POST_MATCHER, ANTIGRAVITY_STRICT_PRE_MATCHER,
    CLAUDE_STRICT_PRE_MATCHER,
};
use hook_json::{
    DSH_BRIDGE_DIR_NAME, disable_claude_hooks, disable_codex_hooks, enable_claude_hooks,
    enable_codex_hooks, plan_disable_antigravity_hooks, plan_enable_antigravity_hooks,
    render_dsh_bridge_js, render_dsh_bridge_readme, serialize_antigravity_manifest,
    serialize_dsh_bridge_manifest, validate_antigravity_manifest, validate_dsh_bridge_manifest,
};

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
        let bridge = fs::read_to_string(bridge_dir.join("bridge.mjs")).unwrap();
        assert!(bridge.contains("windowsHide: true"));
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
