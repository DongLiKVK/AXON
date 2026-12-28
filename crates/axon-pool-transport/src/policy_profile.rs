//! Runtime policy profile state, strict schema validation, canonical SHA-256,
//! and bounded atomic rollback history aligned with `scripts/evolution/policy-evo.mjs`.

use std::collections::VecDeque;
use std::fmt::{self, Write as _};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Maximum number of previous policy snapshots retained for atomic rollback.
pub const MAX_POLICY_HISTORY: usize = 16;

fn default_true() -> bool {
    true
}

/// Policy parameters strictly aligned with `POLICY_PARAM_SCHEMA` in `scripts/evolution/policy-evo.mjs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PolicyProfile {
    pub tail_p95_window_min_samples: u64,
    pub tail_p95_degrade_ratio: f64,
    pub hedge_delay_ms: u64,
    pub cooldown_base_ms: u64,
    pub cooldown_max_ms: u64,
    pub recovery_probe_interval: u64,
    pub symbol_pack_budget_ratio: f64,
    pub reference_files_max_count: u64,
    pub reference_files_max_bytes: u64,
    pub output_fold_min_lines: u64,
    pub read_delta_enabled: bool,
    #[serde(default)]
    pub hedge_enabled_for_cli: bool,
    #[serde(default)]
    pub hedge_allow_half_open: bool,
    #[serde(default = "default_true")]
    pub strict_model_rewrite: bool,
    #[serde(default = "default_true")]
    pub failure_domain_isolation_enabled: bool,
    #[serde(default = "default_true")]
    pub retain_dirty_timeout_artifacts: bool,
}

impl Default for PolicyProfile {
    fn default() -> Self {
        Self {
            tail_p95_window_min_samples: 5,
            tail_p95_degrade_ratio: 1.5,
            hedge_delay_ms: 12_000,
            cooldown_base_ms: 5_000,
            cooldown_max_ms: 120_000,
            recovery_probe_interval: 20,
            symbol_pack_budget_ratio: 0.45,
            reference_files_max_count: 8,
            reference_files_max_bytes: 65_536,
            output_fold_min_lines: 80,
            read_delta_enabled: true,
            hedge_enabled_for_cli: false,
            hedge_allow_half_open: false,
            strict_model_rewrite: true,
            failure_domain_isolation_enabled: true,
            retain_dirty_timeout_artifacts: true,
        }
    }
}

fn check_u64_range(errors: &mut Vec<String>, name: &str, val: u64, min: u64, max: u64) {
    if val < min || val > max {
        errors.push(format!("{name} must be within [{min}, {max}] (got {val})"));
    }
}

fn check_f64_range(errors: &mut Vec<String>, name: &str, val: f64, min: f64, max: f64) {
    if !val.is_finite() {
        errors.push(format!("{name} must be a finite number (got {val})"));
        return;
    }
    if val < min || val > max {
        errors.push(format!("{name} must be within [{min}, {max}] (got {val})"));
    }
}

fn format_canonical_f64(val: f64) -> String {
    if !val.is_finite() {
        return "null".to_string();
    }
    let normalized = if val == 0.0 { 0.0 } else { val };
    if normalized.fract() == 0.0 && normalized.abs() < 1e20 {
        format!("{normalized:.0}")
    } else {
        serde_json::to_string(&normalized).unwrap_or_else(|_| "null".to_string())
    }
}

fn normalize_opt_text(value: Option<String>) -> Option<String> {
    value
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

impl PolicyProfile {
    /// Return `(max_count, max_total_bytes)` limits for `referenceFiles` snapshots.
    pub fn reference_file_limits(&self) -> (usize, usize) {
        (
            self.reference_files_max_count as usize,
            self.reference_files_max_bytes as usize,
        )
    }

    /// Map this profile onto a live `OnlineRoutingPolicy` without mutating unrelated fields.
    ///
    /// At default values (`tailP95WindowMinSamples=5`, `tailP95DegradeRatio=1.5`,
    /// `recoveryProbeInterval=20`), every mapped field equals `base` identically.
    pub fn apply_to_online_policy(
        &self,
        base: &axon_router::OnlineRoutingPolicy,
    ) -> axon_router::OnlineRoutingPolicy {
        let mut out = base.clone();
        out.min_samples_for_tail_penalty = self.tail_p95_window_min_samples as usize;
        out.tail_recovery_probe_every_n_dispatches = self.recovery_probe_interval;
        let scaled_threshold =
            (base.tail_latency_p95_threshold_ms as f64) * (self.tail_p95_degrade_ratio / 1.5);
        if scaled_threshold.is_finite() {
            out.tail_latency_p95_threshold_ms =
                scaled_threshold.round().clamp(5_000.0, 120_000.0) as u64;
        }
        out
    }

    /// Compute the effective byte budget for auto-packed `contextSymbols`.
    ///
    /// Explicit caller budgets always take precedence (clamped). When omitted,
    /// `symbolPackBudgetRatio` scales `DEFAULT_CONTEXT_BUDGET_BYTES` relative to `0.45`.
    pub fn effective_symbol_pack_budget(&self, explicit_budget: Option<usize>) -> usize {
        if let Some(explicit) = explicit_budget {
            return crate::context_pack::clamp_context_budget_bytes(explicit);
        }
        let default_bytes = crate::context_pack::DEFAULT_CONTEXT_BUDGET_BYTES as f64;
        let scaled = (default_bytes * (self.symbol_pack_budget_ratio / 0.45)).round();
        let bytes = if scaled.is_finite() && scaled > 0.0 {
            scaled as usize
        } else {
            crate::context_pack::DEFAULT_CONTEXT_BUDGET_BYTES
        };
        crate::context_pack::clamp_context_budget_bytes(bytes)
    }

    /// Return `true` when diagnostic output meets the configured line threshold for folding.
    pub fn should_fold_output(&self, raw: &str) -> bool {
        raw.lines().count() >= self.output_fold_min_lines as usize
    }

    /// Resolve effective hedge delay, preserving explicit `pool.toml` overrides (including `0`).
    pub fn effective_default_hedge_ms(&self, config_default: Option<u64>) -> Option<u64> {
        config_default.or(Some(self.hedge_delay_ms))
    }

    /// Validate all parameter bounds, finiteness, and cross-field constraints.
    pub fn validate(&self) -> Result<(), String> {
        let mut errors = Vec::new();
        check_u64_range(
            &mut errors,
            "tailP95WindowMinSamples",
            self.tail_p95_window_min_samples,
            5,
            30,
        );
        check_f64_range(
            &mut errors,
            "tailP95DegradeRatio",
            self.tail_p95_degrade_ratio,
            1.05,
            3.0,
        );
        check_u64_range(
            &mut errors,
            "hedgeDelayMs",
            self.hedge_delay_ms,
            6_000,
            24_000,
        );
        check_u64_range(
            &mut errors,
            "cooldownBaseMs",
            self.cooldown_base_ms,
            1_000,
            60_000,
        );
        check_u64_range(
            &mut errors,
            "cooldownMaxMs",
            self.cooldown_max_ms,
            5_000,
            600_000,
        );
        check_u64_range(
            &mut errors,
            "recoveryProbeInterval",
            self.recovery_probe_interval,
            5,
            100,
        );
        check_f64_range(
            &mut errors,
            "symbolPackBudgetRatio",
            self.symbol_pack_budget_ratio,
            0.1,
            0.9,
        );
        check_u64_range(
            &mut errors,
            "referenceFilesMaxCount",
            self.reference_files_max_count,
            0,
            32,
        );
        check_u64_range(
            &mut errors,
            "referenceFilesMaxBytes",
            self.reference_files_max_bytes,
            4_096,
            524_288,
        );
        check_u64_range(
            &mut errors,
            "outputFoldMinLines",
            self.output_fold_min_lines,
            20,
            400,
        );
        if self.cooldown_max_ms < self.cooldown_base_ms {
            errors.push(format!(
                "cooldownMaxMs ({}) must be >= cooldownBaseMs ({})",
                self.cooldown_max_ms, self.cooldown_base_ms
            ));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    /// Emit deterministic compact JSON with ASCII-sorted keys matching `policy-evo.mjs`.
    ///
    /// Preserves the exact legacy 11-field digest when all P0 reliability switches are at their
    /// default values, and emits the full 16-field sorted JSON whenever any P0 flag is overridden.
    pub fn canonical_json(&self) -> String {
        let is_default_p0 = !self.hedge_enabled_for_cli
            && !self.hedge_allow_half_open
            && self.strict_model_rewrite
            && self.failure_domain_isolation_enabled
            && self.retain_dirty_timeout_artifacts;
        if is_default_p0 {
            format!(
                "{{\"cooldownBaseMs\":{},\"cooldownMaxMs\":{},\"hedgeDelayMs\":{},\"outputFoldMinLines\":{},\"readDeltaEnabled\":{},\"recoveryProbeInterval\":{},\"referenceFilesMaxBytes\":{},\"referenceFilesMaxCount\":{},\"symbolPackBudgetRatio\":{},\"tailP95DegradeRatio\":{},\"tailP95WindowMinSamples\":{}}}",
                self.cooldown_base_ms,
                self.cooldown_max_ms,
                self.hedge_delay_ms,
                self.output_fold_min_lines,
                self.read_delta_enabled,
                self.recovery_probe_interval,
                self.reference_files_max_bytes,
                self.reference_files_max_count,
                format_canonical_f64(self.symbol_pack_budget_ratio),
                format_canonical_f64(self.tail_p95_degrade_ratio),
                self.tail_p95_window_min_samples,
            )
        } else {
            format!(
                "{{\"cooldownBaseMs\":{},\"cooldownMaxMs\":{},\"failureDomainIsolationEnabled\":{},\"hedgeAllowHalfOpen\":{},\"hedgeDelayMs\":{},\"hedgeEnabledForCli\":{},\"outputFoldMinLines\":{},\"readDeltaEnabled\":{},\"recoveryProbeInterval\":{},\"referenceFilesMaxBytes\":{},\"referenceFilesMaxCount\":{},\"retainDirtyTimeoutArtifacts\":{},\"strictModelRewrite\":{},\"symbolPackBudgetRatio\":{},\"tailP95DegradeRatio\":{},\"tailP95WindowMinSamples\":{}}}",
                self.cooldown_base_ms,
                self.cooldown_max_ms,
                self.failure_domain_isolation_enabled,
                self.hedge_allow_half_open,
                self.hedge_delay_ms,
                self.hedge_enabled_for_cli,
                self.output_fold_min_lines,
                self.read_delta_enabled,
                self.recovery_probe_interval,
                self.reference_files_max_bytes,
                self.reference_files_max_count,
                self.retain_dirty_timeout_artifacts,
                self.strict_model_rewrite,
                format_canonical_f64(self.symbol_pack_budget_ratio),
                format_canonical_f64(self.tail_p95_degrade_ratio),
                self.tail_p95_window_min_samples,
            )
        }
    }

    /// Compute lowercase 64-hex SHA-256 digest of the canonical JSON representation.
    pub fn canonical_sha256(&self) -> String {
        let digest = Sha256::digest(self.canonical_json().as_bytes());
        let mut hex = String::with_capacity(64);
        for byte in digest {
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    }
}

/// Errors returned by `PolicyProfileStore` operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyProfileError {
    Validation(String),
    NoPreviousPolicy,
}

impl PolicyProfileError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation(_) => "invalid_policy_profile",
            Self::NoPreviousPolicy => "no_previous_policy",
        }
    }
}

impl fmt::Display for PolicyProfileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => f.write_str(msg),
            Self::NoPreviousPolicy => f.write_str("no_previous_policy"),
        }
    }
}

impl std::error::Error for PolicyProfileError {}

/// Public read-only snapshot of the currently active policy profile.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyProfileSnapshot {
    pub profile: PolicyProfile,
    pub policy_sha256: String,
    pub version: u64,
    pub can_rollback: bool,
    pub previous_policy_sha256: Option<String>,
    pub last_source_cycle_id: Option<String>,
    pub last_reason: Option<String>,
}

/// Result of a validated hot-reload update.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyUpdateOutcome {
    pub previous_policy_sha256: String,
    pub active: PolicyProfileSnapshot,
}

/// Result of an atomic rollback to the immediately preceding snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyRollbackOutcome {
    pub rolled_back_from_sha256: String,
    pub active: PolicyProfileSnapshot,
}

#[derive(Debug, Clone)]
struct PolicyEntry {
    profile: PolicyProfile,
    policy_sha256: String,
    version: u64,
    last_source_cycle_id: Option<String>,
    last_reason: Option<String>,
}

#[derive(Debug)]
struct PolicyProfileInner {
    active: PolicyEntry,
    history: VecDeque<PolicyEntry>,
    max_history: usize,
}

impl PolicyProfileInner {
    fn snapshot(&self) -> PolicyProfileSnapshot {
        PolicyProfileSnapshot {
            profile: self.active.profile.clone(),
            policy_sha256: self.active.policy_sha256.clone(),
            version: self.active.version,
            can_rollback: !self.history.is_empty(),
            previous_policy_sha256: self.history.back().map(|e| e.policy_sha256.clone()),
            last_source_cycle_id: self.active.last_source_cycle_id.clone(),
            last_reason: self.active.last_reason.clone(),
        }
    }
}

/// Thread-safe in-memory store holding the active `PolicyProfile` and a bounded rollback stack.
#[derive(Debug)]
pub struct PolicyProfileStore {
    inner: Mutex<PolicyProfileInner>,
}

impl Default for PolicyProfileStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PolicyProfileStore {
    pub fn new() -> Self {
        let profile = PolicyProfile::default();
        let policy_sha256 = profile.canonical_sha256();
        Self {
            inner: Mutex::new(PolicyProfileInner {
                active: PolicyEntry {
                    profile,
                    policy_sha256,
                    version: 1,
                    last_source_cycle_id: None,
                    last_reason: None,
                },
                history: VecDeque::new(),
                max_history: MAX_POLICY_HISTORY,
            }),
        }
    }

    pub fn snapshot(&self) -> PolicyProfileSnapshot {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.snapshot()
    }

    pub fn history_len(&self) -> usize {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.history.len()
    }

    pub fn apply_update(
        &self,
        next: PolicyProfile,
        source_cycle_id: Option<String>,
        reason: Option<String>,
    ) -> Result<PolicyUpdateOutcome, PolicyProfileError> {
        // Fail closed before touching shared state.
        next.validate().map_err(PolicyProfileError::Validation)?;
        let next_sha = next.canonical_sha256();
        let source_cycle_id = normalize_opt_text(source_cycle_id);
        let reason = normalize_opt_text(reason);

        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let next_version = guard.active.version.saturating_add(1);
        let previous = std::mem::replace(
            &mut guard.active,
            PolicyEntry {
                profile: next,
                policy_sha256: next_sha,
                version: next_version,
                last_source_cycle_id: source_cycle_id,
                last_reason: reason,
            },
        );
        let previous_policy_sha256 = previous.policy_sha256.clone();
        guard.history.push_back(previous);
        while guard.history.len() > guard.max_history {
            guard.history.pop_front();
        }
        let active = guard.snapshot();
        Ok(PolicyUpdateOutcome {
            previous_policy_sha256,
            active,
        })
    }

    pub fn rollback(&self) -> Result<PolicyRollbackOutcome, PolicyProfileError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(previous) = guard.history.pop_back() else {
            return Err(PolicyProfileError::NoPreviousPolicy);
        };
        let rolled_back_from_sha256 = guard.active.policy_sha256.clone();
        guard.active = previous;
        let active = guard.snapshot();
        Ok(PolicyRollbackOutcome {
            rolled_back_from_sha256,
            active,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_validates_and_matches_js_canonical_sha256() {
        let default = PolicyProfile::default();
        assert!(default.validate().is_ok());
        assert_eq!(
            default.canonical_sha256(),
            "35f8ffbcaa48426cc92d5b251111dbf241b1e9e10b45ea782601835729009a3e"
        );
        assert_eq!(default.canonical_sha256(), default.canonical_sha256());

        let int_float = PolicyProfile {
            tail_p95_degrade_ratio: 2.0,
            ..PolicyProfile::default()
        };
        assert_eq!(
            int_float.canonical_sha256(),
            "6902294e979df90f6a2fded9e8f57fe9d392ee8a5f47e9138024f1d3910d85a6"
        );

        let max_ratio = PolicyProfile {
            tail_p95_degrade_ratio: 3.0,
            symbol_pack_budget_ratio: 0.9,
            ..PolicyProfile::default()
        };
        assert_eq!(
            max_ratio.canonical_sha256(),
            "d89ba51738b0032fd6a47ebbed7d5042b91a24834e93ae550135e9fd36f19945"
        );
    }

    #[test]
    fn validates_exact_bounds_and_cross_field_constraint() {
        let min_ok = PolicyProfile {
            tail_p95_window_min_samples: 5,
            tail_p95_degrade_ratio: 1.05,
            hedge_delay_ms: 6_000,
            cooldown_base_ms: 1_000,
            cooldown_max_ms: 5_000,
            recovery_probe_interval: 5,
            symbol_pack_budget_ratio: 0.1,
            reference_files_max_count: 0,
            reference_files_max_bytes: 4_096,
            output_fold_min_lines: 20,
            read_delta_enabled: false,
            ..PolicyProfile::default()
        };
        assert!(min_ok.validate().is_ok());

        let max_ok = PolicyProfile {
            tail_p95_window_min_samples: 30,
            tail_p95_degrade_ratio: 3.0,
            hedge_delay_ms: 24_000,
            cooldown_base_ms: 60_000,
            cooldown_max_ms: 600_000,
            recovery_probe_interval: 100,
            symbol_pack_budget_ratio: 0.9,
            reference_files_max_count: 32,
            reference_files_max_bytes: 524_288,
            output_fold_min_lines: 400,
            read_delta_enabled: true,
            ..PolicyProfile::default()
        };
        assert!(max_ok.validate().is_ok());

        let bad_int = PolicyProfile {
            tail_p95_window_min_samples: 4,
            ..PolicyProfile::default()
        };
        assert!(bad_int.validate().is_err());

        let bad_cross = PolicyProfile {
            cooldown_base_ms: 20_000,
            cooldown_max_ms: 10_000,
            ..PolicyProfile::default()
        };
        let err = bad_cross.validate().unwrap_err();
        assert!(err.contains("cooldownMaxMs"));
        assert!(err.contains("cooldownBaseMs"));
    }

    #[test]
    fn rejects_nan_and_inf_and_unknown_or_missing_json_fields() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let p1 = PolicyProfile {
                tail_p95_degrade_ratio: bad,
                ..PolicyProfile::default()
            };
            assert!(p1.validate().is_err());
            let p2 = PolicyProfile {
                symbol_pack_budget_ratio: bad,
                ..PolicyProfile::default()
            };
            assert!(p2.validate().is_err());
        }

        let unknown = r#"{"tailP95WindowMinSamples":5,"tailP95DegradeRatio":1.5,"hedgeDelayMs":12000,"cooldownBaseMs":5000,"cooldownMaxMs":120000,"recoveryProbeInterval":20,"symbolPackBudgetRatio":0.45,"referenceFilesMaxCount":8,"referenceFilesMaxBytes":65536,"outputFoldMinLines":80,"readDeltaEnabled":true,"extra":1}"#;
        assert!(serde_json::from_str::<PolicyProfile>(unknown).is_err());

        let missing = r#"{"tailP95WindowMinSamples":5}"#;
        assert!(serde_json::from_str::<PolicyProfile>(missing).is_err());
    }

    #[test]
    fn store_failed_update_is_noop_and_rollback_is_bounded_to_16() {
        let store = PolicyProfileStore::new();
        let initial = store.snapshot();
        assert_eq!(initial.version, 1);
        assert!(!initial.can_rollback);
        assert_eq!(store.rollback(), Err(PolicyProfileError::NoPreviousPolicy));

        let invalid = PolicyProfile {
            hedge_delay_ms: 5_999,
            ..PolicyProfile::default()
        };
        assert!(matches!(
            store.apply_update(invalid, Some("cyc-bad".into()), Some("bad".into())),
            Err(PolicyProfileError::Validation(_))
        ));
        assert_eq!(store.snapshot(), initial);
        assert_eq!(store.history_len(), 0);

        let mut seen_shas = vec![initial.policy_sha256.clone()];
        for i in 0..20u64 {
            let next = PolicyProfile {
                hedge_delay_ms: 6_000 + i * 500,
                ..PolicyProfile::default()
            };
            let outcome = store
                .apply_update(next, Some(format!("cyc-{i}")), Some(format!("r-{i}")))
                .expect("valid update");
            assert_eq!(outcome.active.version, i + 2);
            assert_eq!(outcome.previous_policy_sha256, *seen_shas.last().unwrap());
            assert!(outcome.active.can_rollback);
            seen_shas.push(outcome.active.policy_sha256);
        }

        assert_eq!(store.history_len(), MAX_POLICY_HISTORY);
        for _ in 0..MAX_POLICY_HISTORY {
            let expected_from = seen_shas.pop().unwrap();
            let expected_to = seen_shas.last().unwrap().clone();
            let rb = store.rollback().expect("rollback within cap");
            assert_eq!(rb.rolled_back_from_sha256, expected_from);
            assert_eq!(rb.active.policy_sha256, expected_to);
        }
        assert_eq!(store.history_len(), 0);
        assert!(!store.snapshot().can_rollback);
        assert_eq!(store.rollback(), Err(PolicyProfileError::NoPreviousPolicy));
    }

    #[test]
    fn legacy_11_field_json_deserializes_with_p0_defaults_and_flag_flip_changes_sha() {
        let legacy = r#"{"tailP95WindowMinSamples":5,"tailP95DegradeRatio":1.5,"hedgeDelayMs":12000,"cooldownBaseMs":5000,"cooldownMaxMs":120000,"recoveryProbeInterval":20,"symbolPackBudgetRatio":0.45,"referenceFilesMaxCount":8,"referenceFilesMaxBytes":65536,"outputFoldMinLines":80,"readDeltaEnabled":true}"#;
        let parsed: PolicyProfile = serde_json::from_str(legacy).expect("legacy JSON compat");
        assert!(!parsed.hedge_enabled_for_cli);
        assert!(!parsed.hedge_allow_half_open);
        assert!(parsed.strict_model_rewrite);
        assert!(parsed.failure_domain_isolation_enabled);
        assert!(parsed.retain_dirty_timeout_artifacts);

        let flipped = PolicyProfile {
            hedge_enabled_for_cli: true,
            ..parsed.clone()
        };
        assert_ne!(parsed.canonical_sha256(), flipped.canonical_sha256());
    }
}
