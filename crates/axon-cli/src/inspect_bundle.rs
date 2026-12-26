//! Strictly read-only, redacted trace diagnostic bundle assembly (`axon inspect --trace-bundle`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use axon_store::{
    LogicalTaskDeliveryCost, SqliteStore, StoredDispatchRow, accumulate_logical_task_cost,
};
use serde::Serialize;

use super::redact_secrets;

/// Nearest-rank p50/p95 millisecond latencies for one dispatch timing stage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PercentilePair {
    pub p50_ms: Option<u64>,
    pub p95_ms: Option<u64>,
}

/// Per-stage latency percentile breakdown for a task profile group.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StageTimingPercentiles {
    pub queue_wait: PercentilePair,
    pub worktree: PercentilePair,
    pub llm_wait: PercentilePair,
    pub verify: PercentilePair,
    pub teardown: PercentilePair,
}

/// Aggregated failure signature cluster inside [`TraceDiagnosticBundle`].
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureClusterEntry {
    pub failure_signature: String,
    pub failure_class: String,
    pub count: u64,
    pub sample_slots: Vec<String>,
}

/// Generation-success vs verification-truth divergence summary and alert status.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyGapSummary {
    pub total_dispatches: u64,
    pub generation_ok_count: u64,
    pub verified_ok_count: u64,
    pub verify_failed_count: u64,
    pub reward_tamper_count: u64,
    pub rollback_failed_count: u64,
    pub unverified_count: u64,
    pub proxy_gap_bps: Option<u32>,
    pub alert_triggered: bool,
    pub alert_reason: Option<String>,
}

/// Prefix-hash reuse and three-segment token/cache metrics (unknown splits stay `None`).
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenAndCacheSummary {
    pub dispatches_with_prefix_hash: u64,
    pub unique_prefix_hashes: u64,
    pub prefix_hash_reuse_count: u64,
    pub prefix_hash_reuse_rate_bps: Option<u32>,
    pub uncached_prompt_tokens: Option<u64>,
    pub cached_prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub known_cache_split_rows: u64,
    pub unknown_cache_split_rows: u64,
}

/// Per-profile logical task cost roll-ups and stage latency percentiles.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileTraceSummary {
    pub task_profile_key: String,
    pub dispatch_count: u64,
    pub logical_task_costs: Vec<LogicalTaskDeliveryCost>,
    pub stage_timings: StageTimingPercentiles,
}

/// Redacted digest of one persisted `negative_results` row.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NegativeResultDigest {
    pub id: i64,
    pub run_id: Option<String>,
    pub logical_task_id: Option<String>,
    pub patch_sha256_short: String,
    pub failure_stage: String,
    pub failure_class: String,
    pub failure_signature: String,
    pub sanitized_summary: String,
    pub slot_id: Option<String>,
    pub created_at_ms: u64,
}

/// Counts and recent redacted digests loaded from `negative_results`.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NegativeResultsSummary {
    pub total_count: u64,
    pub by_stage: BTreeMap<String, u64>,
    pub by_class: BTreeMap<String, u64>,
    pub recent: Vec<NegativeResultDigest>,
}

/// Strictly read-only, redacted trace diagnostic bundle emitted by `axon inspect --trace-bundle`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceDiagnosticBundle {
    pub schema_version: u32,
    pub ok: bool,
    pub read_only: bool,
    pub run_id_filter: Option<String>,
    pub has_pool_tables: bool,
    pub has_negative_results_table: bool,
    pub failure_clusters: Vec<FailureClusterEntry>,
    pub proxy_gap: ProxyGapSummary,
    pub token_and_cache: TokenAndCacheSummary,
    pub profiles: BTreeMap<String, ProfileTraceSummary>,
    pub negative_results: NegativeResultsSummary,
    pub warnings: Vec<String>,
}

fn compute_percentiles(values: &mut [u64]) -> PercentilePair {
    if values.is_empty() {
        return PercentilePair::default();
    }
    values.sort_unstable();
    let p50_idx = ((values.len() - 1) * 50 + 50) / 100;
    let p95_idx = ((values.len() - 1) * 95 + 50) / 100;
    PercentilePair {
        p50_ms: Some(values[p50_idx]),
        p95_ms: Some(values[p95_idx]),
    }
}

/// Open `db_path` strictly read-only (`PRAGMA query_only = ON`) and assemble a redacted
/// diagnostic bundle across the full database or filtered to `run_id`.
pub fn build_trace_bundle(db_path: &Path, run_id: Option<&str>) -> TraceDiagnosticBundle {
    let mut bundle = TraceDiagnosticBundle {
        schema_version: 1,
        ok: false,
        read_only: true,
        run_id_filter: run_id.map(redact_secrets),
        has_pool_tables: false,
        has_negative_results_table: false,
        failure_clusters: Vec::new(),
        proxy_gap: ProxyGapSummary::default(),
        token_and_cache: TokenAndCacheSummary::default(),
        profiles: BTreeMap::new(),
        negative_results: NegativeResultsSummary::default(),
        warnings: Vec::new(),
    };

    let store = match SqliteStore::open_read_only(db_path) {
        Ok(s) => s,
        Err(e) => {
            bundle
                .warnings
                .push(redact_secrets(&format!("failed to open DB read-only: {e}")));
            return bundle;
        }
    };

    bundle.ok = true;
    match store.has_pool_tables() {
        Ok(v) => bundle.has_pool_tables = v,
        Err(e) => bundle
            .warnings
            .push(redact_secrets(&format!("has_pool_tables degraded: {e}"))),
    }
    match store.has_negative_results_table() {
        Ok(v) => bundle.has_negative_results_table = v,
        Err(e) => bundle.warnings.push(redact_secrets(&format!(
            "has_negative_results_table degraded: {e}"
        ))),
    }

    let rows = match store.query_dispatch_logs(run_id) {
        Ok(r) => r,
        Err(e) => {
            bundle.warnings.push(redact_secrets(&format!(
                "query_dispatch_logs degraded: {e}"
            )));
            Vec::new()
        }
    };

    bundle.failure_clusters = build_failure_clusters(&rows);
    bundle.proxy_gap = build_proxy_gap_summary(&rows);
    bundle.token_and_cache = build_token_and_cache_summary(&rows);
    bundle.profiles = build_profile_summaries(&rows);
    if bundle.has_negative_results_table {
        bundle.negative_results =
            load_negative_results_summary(&store, run_id, &mut bundle.warnings);
    }

    bundle
}

fn build_failure_clusters(rows: &[StoredDispatchRow]) -> Vec<FailureClusterEntry> {
    let mut cluster_map: BTreeMap<(String, String), (u64, BTreeSet<String>)> = BTreeMap::new();
    for row in rows {
        let outcome = row.verification_outcome.as_str();
        let is_outcome_failure = matches!(
            outcome,
            "verify_failed" | "reward_tamper" | "rollback_failed"
        );
        let is_status_failure = matches!(
            row.status.as_str(),
            "failed" | "timeout" | "empty_output" | "truncated" | "blocked_l0"
        );
        if row.failure_signature.is_some()
            || row.failure_reason.is_some()
            || is_outcome_failure
            || is_status_failure
        {
            let raw_sig = row
                .failure_signature
                .as_deref()
                .filter(|s| !s.is_empty())
                .or_else(|| row.failure_reason.as_deref().filter(|s| !s.is_empty()))
                .or_else(|| row.error_code.as_deref().filter(|s| !s.is_empty()))
                .unwrap_or(row.status.as_str());
            let sig = redact_secrets(raw_sig);
            let cls = if outcome == "reward_tamper" {
                "reward_tamper".to_string()
            } else if outcome == "rollback_failed" {
                "rollback_failed".to_string()
            } else {
                redact_secrets(row.failure_class.as_deref().unwrap_or("unknown"))
            };
            let slot = redact_secrets(&row.slot_id);
            let entry = cluster_map
                .entry((sig, cls))
                .or_insert_with(|| (0, BTreeSet::new()));
            entry.0 = entry.0.saturating_add(1);
            entry.1.insert(slot);
            if entry.1.len() > 5 {
                entry.1.pop_last();
            }
        }
    }

    let mut failure_clusters: Vec<FailureClusterEntry> = cluster_map
        .into_iter()
        .map(
            |((failure_signature, failure_class), (count, slots))| FailureClusterEntry {
                failure_signature,
                failure_class,
                count,
                sample_slots: slots.into_iter().collect(),
            },
        )
        .collect();
    failure_clusters.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.failure_signature.cmp(&b.failure_signature))
            .then_with(|| a.failure_class.cmp(&b.failure_class))
    });
    failure_clusters.truncate(20);
    failure_clusters
}

fn build_proxy_gap_summary(rows: &[StoredDispatchRow]) -> ProxyGapSummary {
    let mut proxy_gap = ProxyGapSummary {
        total_dispatches: rows.len() as u64,
        ..ProxyGapSummary::default()
    };
    let mut gen_ok_and_verified_denom: u64 = 0;
    let mut gen_ok_but_failed: u64 = 0;

    for row in rows {
        let gen_ok = row.status == "completed" && !row.empty_output;
        if gen_ok {
            proxy_gap.generation_ok_count = proxy_gap.generation_ok_count.saturating_add(1);
        }
        match row.verification_outcome.as_str() {
            "verified_ok" => {
                proxy_gap.verified_ok_count = proxy_gap.verified_ok_count.saturating_add(1);
                if gen_ok {
                    gen_ok_and_verified_denom = gen_ok_and_verified_denom.saturating_add(1);
                }
            }
            "verify_failed" => {
                proxy_gap.verify_failed_count = proxy_gap.verify_failed_count.saturating_add(1);
                if gen_ok {
                    gen_ok_and_verified_denom = gen_ok_and_verified_denom.saturating_add(1);
                    gen_ok_but_failed = gen_ok_but_failed.saturating_add(1);
                }
            }
            "reward_tamper" => {
                proxy_gap.reward_tamper_count = proxy_gap.reward_tamper_count.saturating_add(1);
                if gen_ok {
                    gen_ok_and_verified_denom = gen_ok_and_verified_denom.saturating_add(1);
                    gen_ok_but_failed = gen_ok_but_failed.saturating_add(1);
                }
            }
            "rollback_failed" => {
                proxy_gap.rollback_failed_count = proxy_gap.rollback_failed_count.saturating_add(1);
                if gen_ok {
                    gen_ok_and_verified_denom = gen_ok_and_verified_denom.saturating_add(1);
                    gen_ok_but_failed = gen_ok_but_failed.saturating_add(1);
                }
            }
            "unverified" => {
                proxy_gap.unverified_count = proxy_gap.unverified_count.saturating_add(1);
            }
            _ => {}
        }
    }

    proxy_gap.proxy_gap_bps = (gen_ok_and_verified_denom > 0)
        .then(|| ((gen_ok_but_failed.saturating_mul(10_000)) / gen_ok_and_verified_denom) as u32);
    proxy_gap.alert_triggered = proxy_gap.reward_tamper_count > 0
        || proxy_gap.rollback_failed_count > 0
        || proxy_gap.proxy_gap_bps.is_some_and(|bps| bps >= 2_000);
    if proxy_gap.alert_triggered {
        let mut reasons = Vec::new();
        if proxy_gap.reward_tamper_count > 0 {
            reasons.push(format!("reward_tamper={}", proxy_gap.reward_tamper_count));
        }
        if proxy_gap.rollback_failed_count > 0 {
            reasons.push(format!(
                "rollback_failed={}",
                proxy_gap.rollback_failed_count
            ));
        }
        if let Some(bps) = proxy_gap.proxy_gap_bps
            && bps >= 2_000
        {
            reasons.push(format!("proxy_gap_bps={bps}>=2000"));
        }
        proxy_gap.alert_reason = Some(reasons.join(", "));
    }
    proxy_gap
}

fn build_token_and_cache_summary(rows: &[StoredDispatchRow]) -> TokenAndCacheSummary {
    let mut prefix_set: BTreeSet<&str> = BTreeSet::new();
    let mut summary = TokenAndCacheSummary::default();

    for row in rows {
        if let Some(ph) = row.prefix_hash.as_deref().filter(|s| !s.is_empty()) {
            summary.dispatches_with_prefix_hash =
                summary.dispatches_with_prefix_hash.saturating_add(1);
            prefix_set.insert(ph);
        }
        if let (Some(prompt), Some(cached)) = (row.prompt_tokens, row.cached_prompt_tokens) {
            let uncached = prompt.saturating_sub(cached);
            summary.uncached_prompt_tokens = Some(
                summary
                    .uncached_prompt_tokens
                    .unwrap_or(0)
                    .saturating_add(uncached),
            );
            summary.cached_prompt_tokens = Some(
                summary
                    .cached_prompt_tokens
                    .unwrap_or(0)
                    .saturating_add(cached),
            );
            summary.known_cache_split_rows = summary.known_cache_split_rows.saturating_add(1);
        } else {
            summary.unknown_cache_split_rows = summary.unknown_cache_split_rows.saturating_add(1);
            if let Some(cached) = row.cached_prompt_tokens {
                summary.cached_prompt_tokens = Some(
                    summary
                        .cached_prompt_tokens
                        .unwrap_or(0)
                        .saturating_add(cached),
                );
            }
        }
        if let Some(completion) = row.completion_tokens {
            summary.completion_tokens = Some(
                summary
                    .completion_tokens
                    .unwrap_or(0)
                    .saturating_add(completion),
            );
        }
    }

    summary.unique_prefix_hashes = prefix_set.len() as u64;
    summary.prefix_hash_reuse_count = summary
        .dispatches_with_prefix_hash
        .saturating_sub(summary.unique_prefix_hashes);
    summary.prefix_hash_reuse_rate_bps = (summary.dispatches_with_prefix_hash > 0).then(|| {
        ((summary.prefix_hash_reuse_count.saturating_mul(10_000))
            / summary.dispatches_with_prefix_hash) as u32
    });
    summary
}

fn build_profile_summaries(rows: &[StoredDispatchRow]) -> BTreeMap<String, ProfileTraceSummary> {
    let mut profile_groups: BTreeMap<String, Vec<&StoredDispatchRow>> = BTreeMap::new();
    for row in rows {
        let raw_profile = row
            .task_profile_key
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("unspecified");
        profile_groups
            .entry(redact_secrets(raw_profile))
            .or_default()
            .push(row);
    }

    let mut profiles = BTreeMap::new();
    for (profile_key, group_rows) in profile_groups {
        let mut by_ltask: BTreeMap<String, Vec<StoredDispatchRow>> = BTreeMap::new();
        let mut queue_wait = Vec::with_capacity(group_rows.len());
        let mut worktree = Vec::with_capacity(group_rows.len());
        let mut llm_wait = Vec::with_capacity(group_rows.len());
        let mut verify = Vec::with_capacity(group_rows.len());
        let mut teardown = Vec::with_capacity(group_rows.len());
        for row in &group_rows {
            let raw_ltask = row
                .logical_task_id
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(row.request_id.as_str());
            by_ltask
                .entry(redact_secrets(raw_ltask))
                .or_default()
                .push((*row).clone());
            queue_wait.push(row.timings.queue_wait_ms);
            worktree.push(row.timings.worktree_ms);
            llm_wait.push(row.timings.llm_wait_ms);
            verify.push(row.timings.verify_ms);
            teardown.push(row.timings.teardown_ms);
        }
        let logical_task_costs = by_ltask
            .into_iter()
            .map(|(ltask_id, lrows)| accumulate_logical_task_cost(&ltask_id, &lrows))
            .collect();
        let stage_timings = StageTimingPercentiles {
            queue_wait: compute_percentiles(&mut queue_wait),
            worktree: compute_percentiles(&mut worktree),
            llm_wait: compute_percentiles(&mut llm_wait),
            verify: compute_percentiles(&mut verify),
            teardown: compute_percentiles(&mut teardown),
        };
        profiles.insert(
            profile_key.clone(),
            ProfileTraceSummary {
                task_profile_key: profile_key,
                dispatch_count: group_rows.len() as u64,
                logical_task_costs,
                stage_timings,
            },
        );
    }
    profiles
}

fn load_negative_results_summary(
    store: &SqliteStore,
    run_id: Option<&str>,
    warnings: &mut Vec<String>,
) -> NegativeResultsSummary {
    let mut negative_results = NegativeResultsSummary::default();
    match store.count_negative_results(run_id) {
        Ok(cnt) => negative_results.total_count = cnt,
        Err(e) => warnings.push(redact_secrets(&format!(
            "count_negative_results degraded: {e}"
        ))),
    }
    match store.query_negative_results(run_id, 100) {
        Ok(neg_rows) => {
            for nr in neg_rows {
                let stage = redact_secrets(&nr.failure_stage);
                let class = redact_secrets(&nr.failure_class);
                *negative_results.by_stage.entry(stage.clone()).or_insert(0) += 1;
                *negative_results.by_class.entry(class.clone()).or_insert(0) += 1;
                if negative_results.recent.len() < 20 {
                    let patch_sha256_short: String = nr.patch_sha256.chars().take(12).collect();
                    negative_results.recent.push(NegativeResultDigest {
                        id: nr.id,
                        run_id: nr.run_id.map(|s| redact_secrets(&s)),
                        logical_task_id: nr.logical_task_id.map(|s| redact_secrets(&s)),
                        patch_sha256_short,
                        failure_stage: stage,
                        failure_class: class,
                        failure_signature: redact_secrets(&nr.failure_signature),
                        sanitized_summary: redact_secrets(&nr.sanitized_summary),
                        slot_id: nr.slot_id.map(|s| redact_secrets(&s)),
                        created_at_ms: nr.created_at_ms,
                    });
                }
            }
            if negative_results.total_count > 100 {
                warnings.push(format!(
                    "negative_results byStage/byClass aggregated over latest 100 of {} rows",
                    negative_results.total_count
                ));
            }
        }
        Err(e) => warnings.push(redact_secrets(&format!(
            "query_negative_results degraded: {e}"
        ))),
    }
    negative_results
}
