//! Pure-Rust `restrictedScopes` policy projection and MCP tool-call preflight enforcement.

use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

/// Structured violation returned when an MCP tool declaration or call exceeds `restrictedScopes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopeViolation {
    pub code: &'static str,
    pub scope: String,
    pub tool_name: String,
    pub message: String,
}

impl fmt::Display for ScopeViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {} ({})", self.code, self.message, self.scope)
    }
}

/// Compiled projection of `restrictedScopes` used both for MCP `tools/list` narrowing
/// and strict `tools/call` preflight interception.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopePolicyProjection {
    pub restricted_scopes: Vec<String>,
    pub blocked_tools: BTreeSet<String>,
    pub denied_path_prefixes: Vec<String>,
    pub readonly_only: bool,
    pub no_apply: bool,
    pub no_mission: bool,
    pub no_paid_tier: bool,
    pub no_verify_command: bool,
}

/// Normalize scope tokens (trim, lowercase, sort, dedup, drop empty).
pub fn normalize_restricted_scopes(raw: &[String]) -> Vec<String> {
    let mut out: Vec<String> = raw
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    out.sort();
    out.dedup();
    out
}

fn normalize_path_token(raw: &str) -> String {
    let mut norm = raw.trim().replace('\\', "/").to_ascii_lowercase();
    while let Some(rest) = norm.strip_prefix("./") {
        norm = rest.to_string();
    }
    norm.trim_matches('/').to_string()
}

/// Compile raw `restrictedScopes` strings into an enforceable [`ScopePolicyProjection`].
pub fn compile_scope_projection(restricted_scopes: &[String]) -> ScopePolicyProjection {
    let normalized = normalize_restricted_scopes(restricted_scopes);
    let mut proj = ScopePolicyProjection {
        restricted_scopes: normalized.clone(),
        ..ScopePolicyProjection::default()
    };
    for scope in normalized {
        match scope.as_str() {
            "readonly_only" | "no_writer" => {
                proj.readonly_only = true;
                proj.blocked_tools.insert("axon_apply_worktree".into());
                proj.blocked_tools.insert("axon_apply_batch".into());
                proj.blocked_tools.insert("axon_retry".into());
            }
            "no_apply" => {
                proj.no_apply = true;
                proj.blocked_tools.insert("axon_apply_worktree".into());
                proj.blocked_tools.insert("axon_apply_batch".into());
            }
            "no_mission" => {
                proj.no_mission = true;
                proj.blocked_tools.insert("axon_mission".into());
                proj.blocked_tools.insert("axon_mission_watch".into());
            }
            "no_paid_tier" => {
                proj.no_paid_tier = true;
            }
            "no_verify_command" => {
                proj.no_verify_command = true;
            }
            other => {
                if let Some(tool) = other.strip_prefix("tool:") {
                    let t = tool.trim();
                    if !t.is_empty() {
                        proj.blocked_tools.insert(t.to_string());
                    }
                } else if let Some(prefix) = other.strip_prefix("path_deny:") {
                    let norm = normalize_path_token(prefix);
                    if !norm.is_empty() && !proj.denied_path_prefixes.contains(&norm) {
                        proj.denied_path_prefixes.push(norm);
                    }
                }
            }
        }
    }
    proj
}

impl ScopePolicyProjection {
    /// Returns true when no scope restrictions are active.
    pub fn is_unrestricted(&self) -> bool {
        self.restricted_scopes.is_empty()
    }

    /// Check whether `tool_name` may be exposed or invoked under this projection.
    pub fn is_tool_allowed(&self, tool_name: &str) -> Result<(), ScopeViolation> {
        let lower = tool_name.trim().to_ascii_lowercase();
        if self.blocked_tools.contains(&lower) {
            let scope = if self.no_mission && lower.starts_with("axon_mission") {
                "no_mission".to_string()
            } else if self.no_apply
                && matches!(lower.as_str(), "axon_apply_worktree" | "axon_apply_batch")
            {
                "no_apply".to_string()
            } else if self.readonly_only
                && matches!(
                    lower.as_str(),
                    "axon_apply_worktree" | "axon_apply_batch" | "axon_retry"
                )
            {
                "readonly_only".to_string()
            } else {
                format!("tool:{lower}")
            };
            return Err(ScopeViolation {
                code: "scope_tool_blocked",
                scope,
                tool_name: tool_name.to_string(),
                message: format!("tool `{tool_name}` is blocked by restrictedScopes"),
            });
        }
        Ok(())
    }

    /// Allowed `axon_dispatch.role` enum values after projection.
    pub fn allowed_dispatch_roles(&self) -> &'static [&'static str] {
        if self.readonly_only {
            &["readonly"]
        } else {
            &["readonly", "writer"]
        }
    }

    /// Allowed `maxCostTier` enum values after projection.
    pub fn allowed_cost_tiers(&self) -> &'static [&'static str] {
        if self.no_paid_tier {
            &["free_pool"]
        } else {
            &["free_pool", "paid_low", "paid_mid", "paid_high"]
        }
    }

    /// Strictly validate one MCP tool call against the projected scope boundaries.
    pub fn check_tool_call(
        &self,
        tool_name: &str,
        role: Option<&str>,
        max_cost_tier: Option<&str>,
        has_verify_command: bool,
        paths: &[String],
        mission_action: Option<&str>,
    ) -> Result<(), ScopeViolation> {
        self.is_tool_allowed(tool_name)?;
        let lower_tool = tool_name.trim().to_ascii_lowercase();

        if self.readonly_only
            && lower_tool == "axon_dispatch"
            && role.is_some_and(|r| !r.trim().eq_ignore_ascii_case("readonly"))
        {
            return Err(ScopeViolation {
                code: "scope_writer_forbidden",
                scope: "readonly_only".into(),
                tool_name: tool_name.to_string(),
                message: "writer role is forbidden under readonly_only restrictedScopes".into(),
            });
        }

        if self.readonly_only
            && lower_tool == "axon_mission"
            && mission_action.is_some_and(|a| {
                let act = a.trim().to_ascii_lowercase();
                !matches!(act.as_str(), "status" | "watch")
            })
        {
            return Err(ScopeViolation {
                code: "scope_writer_forbidden",
                scope: "readonly_only".into(),
                tool_name: tool_name.to_string(),
                message: "mutating axon_mission actions are forbidden under readonly_only".into(),
            });
        }

        if self.no_paid_tier
            && max_cost_tier.is_some_and(|t| !t.trim().eq_ignore_ascii_case("free_pool"))
        {
            return Err(ScopeViolation {
                code: "scope_paid_tier_forbidden",
                scope: "no_paid_tier".into(),
                tool_name: tool_name.to_string(),
                message: "paid maxCostTier is forbidden under no_paid_tier restrictedScopes".into(),
            });
        }

        if self.no_verify_command && has_verify_command {
            return Err(ScopeViolation {
                code: "scope_verify_cmd_forbidden",
                scope: "no_verify_command".into(),
                tool_name: tool_name.to_string(),
                message: "verifyCommand is forbidden under no_verify_command restrictedScopes"
                    .into(),
            });
        }

        if !self.denied_path_prefixes.is_empty() {
            for raw_path in paths {
                let norm = normalize_path_token(raw_path);
                if let Some(pref) = self
                    .denied_path_prefixes
                    .iter()
                    .find(|pref| norm == **pref || norm.starts_with(&format!("{pref}/")))
                {
                    return Err(ScopeViolation {
                        code: "scope_path_denied",
                        scope: format!("path_deny:{pref}"),
                        tool_name: tool_name.to_string(),
                        message: format!(
                            "path `{raw_path}` is denied by restrictedScopes prefix `{pref}`"
                        ),
                    });
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_and_deduplicates_scopes() {
        let norm = normalize_restricted_scopes(&[
            "  No_Paid_Tier ".into(),
            "".into(),
            "no_paid_tier".into(),
            "READONLY_ONLY".into(),
        ]);
        assert_eq!(norm, vec!["no_paid_tier", "readonly_only"]);
    }

    #[test]
    fn readonly_only_blocks_apply_retry_and_writer_roles() {
        let proj = compile_scope_projection(&["readonly_only".into()]);
        assert_eq!(proj.allowed_dispatch_roles(), &["readonly"]);
        assert!(proj.is_tool_allowed("axon_apply_worktree").is_err());
        assert!(proj.is_tool_allowed("axon_apply_batch").is_err());
        assert!(proj.is_tool_allowed("axon_retry").is_err());
        assert!(proj.is_tool_allowed("axon_dispatch").is_ok());

        let err = proj
            .check_tool_call("axon_dispatch", Some("writer"), None, false, &[], None)
            .unwrap_err();
        assert_eq!(err.code, "scope_writer_forbidden");
        assert!(
            proj.check_tool_call("axon_dispatch", Some("readonly"), None, false, &[], None)
                .is_ok()
        );
        let m_err = proj
            .check_tool_call("axon_mission", None, None, false, &[], Some("run"))
            .unwrap_err();
        assert_eq!(m_err.code, "scope_writer_forbidden");
    }

    #[test]
    fn enforces_no_paid_no_verify_no_mission_and_tool_deny() {
        let proj = compile_scope_projection(&[
            "no_paid_tier".into(),
            "no_verify_command".into(),
            "no_mission".into(),
            "tool:axon_status".into(),
        ]);
        assert_eq!(proj.allowed_cost_tiers(), &["free_pool"]);
        assert_eq!(
            proj.check_tool_call(
                "axon_dispatch",
                Some("readonly"),
                Some("paid_low"),
                false,
                &[],
                None
            )
            .unwrap_err()
            .code,
            "scope_paid_tier_forbidden"
        );
        assert_eq!(
            proj.check_tool_call(
                "axon_dispatch",
                Some("readonly"),
                Some("free_pool"),
                true,
                &[],
                None
            )
            .unwrap_err()
            .code,
            "scope_verify_cmd_forbidden"
        );
        assert_eq!(
            proj.is_tool_allowed("axon_mission").unwrap_err().code,
            "scope_tool_blocked"
        );
        assert_eq!(
            proj.is_tool_allowed("axon_status").unwrap_err().code,
            "scope_tool_blocked"
        );
    }

    #[test]
    fn enforces_case_insensitive_path_deny_prefixes() {
        let proj = compile_scope_projection(&["path_deny:./Crates\\Axon-Core/".into()]);
        assert_eq!(
            proj.check_tool_call(
                "axon_dispatch",
                Some("writer"),
                None,
                false,
                &["crates/axon-core/src/state.rs".into()],
                None,
            )
            .unwrap_err()
            .code,
            "scope_path_denied"
        );
        assert!(
            proj.check_tool_call(
                "axon_dispatch",
                Some("writer"),
                None,
                false,
                &["crates/axon-core-extra/src/lib.rs".into()],
                None,
            )
            .is_ok()
        );
    }
}
