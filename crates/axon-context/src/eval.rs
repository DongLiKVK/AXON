//! Real `node --test` comparison of full vs target-only vs static-pruned vs dynamic-fallback context.

use std::collections::BTreeMap;

use axon_bench::{BenchConfig, run_task_variant};
use serde::{Deserialize, Serialize};

use crate::index::{ContextError, RepoIndex};
use crate::packer::{ContextMode, pack_context};

/// Single context-mode evaluation result with strictly separated cost/token/quota metrics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextModeEval {
    pub mode: String,
    pub input_bytes: usize,
    pub byte_reduction_vs_full_pct: f64,
    pub reported_tokens: Option<u64>,
    pub known_cost: Option<u64>,
    pub visible_plan_quota: String,
    pub quota_savings_claim_allowed: bool,
    pub tests_passed: bool,
    pub exit_code: Option<i32>,
    pub fallback_triggered: bool,
    pub fallback_reason: Option<String>,
}

/// Evaluation results for one target (static multi-file or dynamic dispatch).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetEvalResult {
    pub target_name: String,
    pub target_file: String,
    pub target_symbol: String,
    pub full_context_bytes: usize,
    pub modes: Vec<ContextModeEval>,
}

/// Combined offline context evaluation report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextEvalReport {
    pub ok: bool,
    pub cache_hits: u64,
    pub cache_invalidations: u64,
    pub disclaimer: String,
    pub static_target: TargetEvalResult,
    pub dynamic_target: TargetEvalResult,
}

/// Build the embedded multi-file JS evaluation repository fixture.
pub fn builtin_context_fixture() -> (
    BTreeMap<String, String>,
    BTreeMap<String, String>,
    BTreeMap<String, String>,
) {
    let mut unused_pad = String::from("// Unrelated utility module for realistic repo bloat.\n");
    for i in 0..40 {
        unused_pad.push_str(&format!(
            "export function unrelatedHelper{i}(x) {{ return x * {} + {} }}\n",
            i + 2,
            i * 3
        ));
    }

    let files = BTreeMap::from([
        (
            "src/math.mjs".into(),
            "export function round2(n) {\n  return Math.round((n + Number.EPSILON) * 100) / 100\n}\nexport function clampNonNegative(n) {\n  return n < 0 ? 0 : n\n}\nexport function unusedStats(arr) {\n  return arr.reduce((a, b) => a + b, 0)\n}\n".into(),
        ),
        (
            "src/format.mjs".into(),
            "export function formatCurrency(n) {\n  return '$' + n.toFixed(2)\n}\n".into(),
        ),
        ("src/unused_big.mjs".into(), unused_pad),
        (
            "src/invoice.mjs".into(),
            "import { round2, clampNonNegative } from './math.mjs'\nimport { formatCurrency } from './format.mjs'\nexport function buildInvoice({ subtotal, discount = 0, taxPct = 0 }) {\n  const net = clampNonNegative(subtotal - discount)\n  const tax = round2(net * (taxPct / 100))\n  const total = round2(net + tax)\n  return { net, tax, total, label: formatCurrency(total) }\n}\n".into(),
        ),
        (
            "src/plugins.mjs".into(),
            "globalThis.__axonDemoOps = {\n  add: (a, b) => a + b,\n  mul: (a, b) => a * b,\n}\n".into(),
        ),
        (
            "src/dispatch.mjs".into(),
            "import './plugins.mjs'\nexport function runDynamicOp(name, a, b) {\n  const fn = globalThis.__axonDemoOps?.[name]\n  if (typeof fn !== 'function') throw new Error('missing handler: ' + name)\n  return fn(a, b)\n}\n".into(),
        ),
    ]);

    let static_tests = BTreeMap::from([(
        "test/invoice.test.mjs".into(),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { buildInvoice } from '../src/invoice.mjs'\ntest('buildInvoice composes static helpers', () => {\n  assert.deepEqual(buildInvoice({ subtotal: 100, discount: 20, taxPct: 10 }), { net: 80, tax: 8, total: 88, label: '$88.00' })\n})\n".into(),
    )]);

    let dynamic_tests = BTreeMap::from([(
        "test/dispatch.test.mjs".into(),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { runDynamicOp } from '../src/dispatch.mjs'\ntest('runDynamicOp invokes globalThis handler', () => {\n  assert.equal(runDynamicOp('add', 3, 4), 7)\n  assert.equal(runDynamicOp('mul', 3, 4), 12)\n})\n".into(),
    )]);

    (files, static_tests, dynamic_tests)
}

/// Execute real `node --test` checks across context modes for both static and dynamic targets.
pub fn run_context_eval() -> Result<ContextEvalReport, ContextError> {
    let (files, static_tests, dynamic_tests) = builtin_context_fixture();
    let mut index = RepoIndex::new();
    for (p, src) in &files {
        index.upsert_file(p, src)?;
    }
    // Re-upsert one unchanged file to verify cache hit accounting.
    let _ = index.upsert_file("src/math.mjs", &files["src/math.mjs"])?;

    let cfg = BenchConfig::default();
    let static_target = eval_target(
        &index,
        "static_invoice",
        "src/invoice.mjs",
        "buildInvoice",
        &static_tests,
        &[
            ContextMode::FullContext,
            ContextMode::TargetOnly,
            ContextMode::StaticDepsPruned,
        ],
        &cfg,
    )?;
    let dynamic_target = eval_target(
        &index,
        "dynamic_dispatch",
        "src/dispatch.mjs",
        "runDynamicOp",
        &dynamic_tests,
        &[
            ContextMode::FullContext,
            ContextMode::StaticDepsPruned,
            ContextMode::StaticWithDynamicFallback,
        ],
        &cfg,
    )?;

    let ok = static_target
        .modes
        .iter()
        .any(|m| m.mode == "full_context" && m.tests_passed)
        && static_target
            .modes
            .iter()
            .any(|m| m.mode == "target_only" && !m.tests_passed)
        && static_target.modes.iter().any(|m| {
            m.mode == "static_deps_pruned"
                && m.tests_passed
                && m.input_bytes < static_target.full_context_bytes
        })
        && dynamic_target
            .modes
            .iter()
            .any(|m| m.mode == "static_deps_pruned" && !m.tests_passed)
        && dynamic_target.modes.iter().any(|m| {
            m.mode == "static_with_dynamic_fallback" && m.tests_passed && m.fallback_triggered
        });

    Ok(ContextEvalReport {
        ok,
        cache_hits: index.cache_hits,
        cache_invalidations: index.cache_invalidations,
        disclaimer: "Byte reduction measures local source UTF-8 bytes only. reportedTokens, knownCost, and visiblePlanQuota remain unknown offline; never equate byte drop with subscription quota savings.".into(),
        static_target,
        dynamic_target,
    })
}

fn eval_target(
    index: &RepoIndex,
    name: &str,
    file: &str,
    symbol: &str,
    tests: &BTreeMap<String, String>,
    modes: &[ContextMode],
    cfg: &BenchConfig,
) -> Result<TargetEvalResult, ContextError> {
    let full = pack_context(index, file, symbol, ContextMode::FullContext)?;
    let full_bytes = full.input_bytes;
    let mut results = Vec::new();
    for mode in modes {
        let packed = pack_context(index, file, symbol, *mode)?;
        let outcome = run_task_variant(&packed.files, tests, cfg);
        let reduction = if full_bytes > 0 {
            let delta = full_bytes as f64 - packed.input_bytes as f64;
            ((delta * 10_000.0) / (full_bytes as f64)).round() / 100.0
        } else {
            0.0
        };
        results.push(ContextModeEval {
            mode: mode.as_str().to_string(),
            input_bytes: packed.input_bytes,
            byte_reduction_vs_full_pct: reduction,
            reported_tokens: None,
            known_cost: None,
            visible_plan_quota: "unknown_offline".into(),
            quota_savings_claim_allowed: false,
            tests_passed: outcome.passed && outcome.infra_error.is_none(),
            exit_code: outcome.exit_code,
            fallback_triggered: packed.fallback_triggered,
            fallback_reason: packed.fallback_reason,
        });
    }
    Ok(TargetEvalResult {
        target_name: name.into(),
        target_file: file.into(),
        target_symbol: symbol.into(),
        full_context_bytes: full_bytes,
        modes: results,
    })
}

/// Specification for one target in a multi-file context comparison run.
#[derive(Debug, Clone)]
pub struct MultiFileTargetSpec {
    pub name: String,
    pub file: String,
    pub symbol: String,
    pub tests: BTreeMap<String, String>,
}

/// Summary comparing `FullContext`, `StaticDepsPruned`, and `StaticWithDynamicFallback` across
/// multiple targets with regressions, bytes, elapsed ms, and honest unknown token/quota labels.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MultiFileComparisonReport {
    pub ok: bool,
    pub targets: Vec<TargetEvalResult>,
    pub regressions: Vec<String>,
    pub total_full_bytes: usize,
    pub total_pruned_bytes: usize,
    pub total_fallback_bytes: usize,
    pub reported_tokens: Option<u64>,
    pub visible_plan_quota: String,
    pub quota_savings_claim_allowed: bool,
    pub elapsed_ms: u64,
}

/// Compare context modes across multiple targets against a live or cached [`RepoIndex`].
pub fn run_multi_file_comparison(
    index: &RepoIndex,
    specs: &[MultiFileTargetSpec],
    cfg: &BenchConfig,
) -> Result<MultiFileComparisonReport, ContextError> {
    let t0 = std::time::Instant::now();
    let mut targets = Vec::with_capacity(specs.len());
    let mut regressions = Vec::new();
    let mut total_full_bytes = 0usize;
    let mut total_pruned_bytes = 0usize;
    let mut total_fallback_bytes = 0usize;

    for spec in specs {
        let res = eval_target(
            index,
            &spec.name,
            &spec.file,
            &spec.symbol,
            &spec.tests,
            &[
                ContextMode::FullContext,
                ContextMode::StaticDepsPruned,
                ContextMode::StaticWithDynamicFallback,
            ],
            cfg,
        )?;
        let full_ok = res
            .modes
            .iter()
            .find(|m| m.mode == "full_context")
            .is_some_and(|m| m.tests_passed);
        let pruned = res.modes.iter().find(|m| m.mode == "static_deps_pruned");
        let fallback = res
            .modes
            .iter()
            .find(|m| m.mode == "static_with_dynamic_fallback");
        total_full_bytes += res.full_context_bytes;
        total_pruned_bytes += pruned.map_or(0, |m| m.input_bytes);
        total_fallback_bytes += fallback.map_or(0, |m| m.input_bytes);
        if full_ok && fallback.is_some_and(|m| !m.tests_passed) {
            regressions.push(format!(
                "target `{}` passed full_context but failed static_with_dynamic_fallback",
                spec.name
            ));
        }
        targets.push(res);
    }

    Ok(MultiFileComparisonReport {
        ok: regressions.is_empty() && !targets.is_empty(),
        targets,
        regressions,
        total_full_bytes,
        total_pruned_bytes,
        total_fallback_bytes,
        reported_tokens: None,
        visible_plan_quota: "unknown_offline".into(),
        quota_savings_claim_allowed: false,
        elapsed_ms: t0.elapsed().as_millis() as u64,
    })
}
