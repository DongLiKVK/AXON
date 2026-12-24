//! Pure-Rust compute pool CLI subcommands (`axon pool status|import-legacy|dispatch|verify-feedback`).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use axon_pool::legacy_import::default_legacy_preferences_path;
use axon_pool::{
    CostTier, DispatchBudgetSpec, DispatchRequest, PoolConfig, PoolLedger, PoolScheduler,
    StoredDispatchVerification, VerificationOutcome, default_config_path, default_ledger_path,
    import_legacy_preferences, load_config, save_config, wall_now_ms,
};
use clap::Subcommand;

#[derive(Debug, Subcommand)]
pub(crate) enum PoolAction {
    /// Inspect configured slots, cost ceiling, env key presence, and SQLite ledger summary.
    Status {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        db: Option<PathBuf>,
        /// Live-probe CLI accounts via standalone dispatch.mjs.
        #[arg(long)]
        probe: bool,
        #[arg(long)]
        json: bool,
    },
    /// Read legacy ~/.axon/preferences.json strictly read-only and emit a sanitized pool.toml.
    ImportLegacy {
        #[arg(long)]
        from: Option<PathBuf>,
        #[arg(long)]
        out: Option<PathBuf>,
        /// Persist the sanitized pool.toml to disk (defaults to dry-run preview).
        #[arg(long)]
        write: bool,
        #[arg(long)]
        json: bool,
    },
    /// Dispatch a single OpenAI-compatible request through the cost-capped Rust scheduler.
    Dispatch {
        #[arg(long)]
        prompt: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        family: Option<String>,
        #[arg(long = "task-profile")]
        task_profile: Option<String>,
        #[arg(long = "max-cost-tier", default_value = "free_pool")]
        max_cost_tier: String,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long = "timeout-ms")]
        timeout_ms: Option<u64>,
        #[arg(long)]
        json: bool,
    },
    /// Record verifier-grounded outcome truth for a completed dispatch request.
    VerifyFeedback {
        #[arg(long = "request-id")]
        request_id: String,
        #[arg(long)]
        outcome: String,
        #[arg(long = "failure-signature")]
        failure_signature: Option<String>,
        #[arg(long = "tests-run")]
        tests_run: Option<u32>,
        #[arg(long = "baseline-tests-run")]
        baseline_tests_run: Option<u32>,
        #[arg(long = "verify-ms")]
        verify_ms: Option<u64>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
}

pub(crate) fn run(action: PoolAction) -> Result<bool, String> {
    match action {
        PoolAction::Status {
            config,
            db,
            probe,
            json,
        } => {
            let cfg_path = config.unwrap_or_else(default_config_path);
            let db_path = db.unwrap_or_else(default_ledger_path);
            let cfg = if cfg_path.is_file() {
                load_config(&cfg_path).map_err(|e| format!("{}: {e}", cfg_path.display()))?
            } else {
                PoolConfig::default()
            };
            let ledger =
                PoolLedger::open(&db_path).map_err(|e| format!("{}: {e}", db_path.display()))?;
            let secrets = Arc::new(
                axon_pool::SecretStore::load_or_create(axon_pool::secrets_path_for_config(
                    &cfg_path,
                ))
                .map_err(|e| e.to_string())?,
            );
            let scheduler = PoolScheduler::new(cfg, ledger)
                .map_err(|e| e.to_string())?
                .with_secret_store(secrets);
            let report = scheduler
                .status_with_probe(wall_now_ms(), probe)
                .map_err(|e| e.to_string())?;
            if json {
                super::print_json(&report);
            } else {
                println!(
                    "pool mode={} config={} max_cost_tier={} ready={} eligible_openai={} eligible_cli_read={} eligible_cli_write={} eligible_http_write={} script_found={} ledger_total={}",
                    report.mode,
                    cfg_path.display(),
                    report.max_cost_tier.as_str(),
                    report.ready_for_dispatch,
                    report.eligible_openai_slots,
                    report.eligible_cli_readonly_slots,
                    report.eligible_cli_writer_slots,
                    report.eligible_http_writer_slots,
                    report.cli_dispatch_script_found,
                    report.ledger.total_dispatches
                );
            }
            Ok(true)
        }
        PoolAction::ImportLegacy {
            from,
            out,
            write,
            json,
        } => {
            let src = from.unwrap_or_else(default_legacy_preferences_path);
            let dest = out.unwrap_or_else(default_config_path);
            let (cfg, summary) =
                import_legacy_preferences(&src).map_err(|e| format!("{}: {e}", src.display()))?;
            if write {
                save_config(&dest, &cfg).map_err(|e| format!("{}: {e}", dest.display()))?;
            }
            if json {
                let payload = serde_json::json!({
                    "ok": true,
                    "written": write,
                    "outputPath": dest.display().to_string(),
                    "summary": summary,
                });
                super::print_json(&payload);
            } else {
                println!(
                    "import-legacy written={} out={} endpoints={} skipped={} cli_accounts={} dropped_secrets={} dropped_headers={} max_cost_tier={}",
                    write,
                    dest.display(),
                    summary.imported_endpoints,
                    summary.skipped_endpoints.len(),
                    summary.imported_cli_accounts,
                    summary.dropped_inline_secrets,
                    summary.dropped_sensitive_headers,
                    summary.imported_max_cost_tier
                );
            }
            Ok(true)
        }
        PoolAction::Dispatch {
            prompt,
            model,
            family,
            task_profile,
            max_cost_tier,
            config,
            db,
            timeout_ms,
            json,
        } => {
            let tier = CostTier::parse(&max_cost_tier).ok_or_else(|| {
                format!(
                    "invalid --max-cost-tier `{max_cost_tier}` (expected free_pool|paid_low|paid_mid|paid_high)"
                )
            })?;
            let cfg_path = config.unwrap_or_else(default_config_path);
            let db_path = db.unwrap_or_else(default_ledger_path);
            let cfg = load_config(&cfg_path).map_err(|e| format!("{}: {e}", cfg_path.display()))?;
            let ledger =
                PoolLedger::open(&db_path).map_err(|e| format!("{}: {e}", db_path.display()))?;
            let secrets = Arc::new(
                axon_pool::SecretStore::load_or_create(axon_pool::secrets_path_for_config(
                    &cfg_path,
                ))
                .map_err(|e| e.to_string())?,
            );
            let scheduler = PoolScheduler::new(cfg, ledger)
                .map_err(|e| e.to_string())?
                .with_secret_store(secrets);
            let mut req = DispatchRequest::simple(prompt, tier);
            req.model = model;
            req.family = family;
            req.task_profile_key = task_profile;
            req.timeout_ms = timeout_ms;
            let req_id = req.request_id.clone();
            req.logical_task_id = Some(format!("ltask_{req_id}"));
            req.budget = Some(DispatchBudgetSpec::logical_default(&req_id));
            let cancel = AtomicBool::new(false);
            let receipt = scheduler
                .dispatch_openai(&req, &cancel)
                .map_err(|e| e.to_string())?;
            if json {
                super::print_json(&receipt);
            } else {
                println!(
                    "dispatch ok slot={} model={} cost_tier={} latency_ms={} bytes={}",
                    receipt.slot_id,
                    receipt.model,
                    receipt.cost_tier.as_str(),
                    receipt.latency_ms,
                    receipt.text.len()
                );
            }
            Ok(true)
        }
        PoolAction::VerifyFeedback {
            request_id,
            outcome,
            failure_signature,
            tests_run,
            baseline_tests_run,
            verify_ms,
            db,
            json,
        } => {
            let trimmed_id = request_id.trim();
            if trimmed_id.is_empty() {
                return Err("--request-id must not be empty".to_string());
            }
            let parsed = VerificationOutcome::parse(&outcome).ok_or_else(|| {
                format!(
                    "invalid --outcome `{outcome}` (expected unverified|verified_ok|verify_failed|reward_tamper|rollback_failed)"
                )
            })?;
            let db_path = db.unwrap_or_else(default_ledger_path);
            let ledger =
                PoolLedger::open(&db_path).map_err(|e| format!("{}: {e}", db_path.display()))?;
            let updated = ledger
                .record_verification(
                    trimmed_id,
                    &StoredDispatchVerification {
                        outcome: parsed,
                        failure_signature: failure_signature.as_deref(),
                        tests_run,
                        baseline_tests_run,
                        verify_ms,
                    },
                )
                .map_err(|e| e.to_string())?;
            if json {
                let payload = serde_json::json!({
                    "ok": updated,
                    "updated": updated,
                    "requestId": trimmed_id,
                    "outcome": parsed.as_str(),
                });
                super::print_json(&payload);
            } else {
                println!(
                    "verify-feedback updated={updated} request_id={trimmed_id} outcome={}",
                    parsed.as_str()
                );
            }
            Ok(updated)
        }
    }
}
