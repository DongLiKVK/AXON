//! Real `node --test --test-reporter=tap` runner with timeouts, bounded output, and strict
//! separation between expected test failures, skipped/cancelled/load errors, and infrastructure failures.

use std::collections::BTreeMap;
use std::io::Read;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

use crate::schema::{
    BenchSuite, BenchTask, CorpusSourceInfo, LoadedSuite, expected_suite_ids_sha256,
    ordered_ids_sha256,
};
use crate::validator::safe_write_files;

const DEFAULT_MAX_OUTPUT_BYTES: usize = 64 * 1024;

/// Configuration for running benchmark self-checks.
#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub node_bin: String,
    pub timeout_ms: u64,
    pub concurrency: usize,
    pub max_output_bytes: usize,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            node_bin: "node".to_string(),
            timeout_ms: 15_000,
            concurrency: 8,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
        }
    }
}

/// Specific infrastructure and non-assertion failure modes that MUST NEVER count as
/// expected starter failures or passing reference solutions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InfraErrorKind {
    SandboxWriteFailed,
    NodeMissingOrSpawnFailed,
    CargoMissingOrSpawnFailed,
    InvalidTestOutput,
    Timeout,
    SkippedRecursiveFiles,
    NoTestsDiscovered,
    ModuleLoadFailed,
    TestsCancelled,
    AllTestsSkipped,
    WaitFailed,
}

/// Result of executing one task variant (`files` or `referenceSolution`) in a fresh temp dir.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOutcome {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<crate::sandbox::SandboxEvidence>,
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub tests_run: u32,
    pub tests_passed: u32,
    pub tests_failed: u32,
    pub tests_skipped: u32,
    pub tests_todo: u32,
    pub tests_cancelled: u32,
    pub infra_error: Option<InfraErrorKind>,
    pub duration_ms: u64,
    pub output_truncated: bool,
    pub output_excerpt: String,
}

/// Per-task self-check verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskCheckResult {
    pub id: String,
    pub category: Option<String>,
    pub difficulty: String,
    pub starter: RunOutcome,
    pub reference: RunOutcome,
    pub starter_failed_as_expected: bool,
    pub ref_passed: bool,
    pub ok: bool,
}

/// Diagnostic record for any task or suite anomaly found during self-check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BenchAnomaly {
    pub id: String,
    pub stage: String,
    pub reason: String,
    pub repro_hint: String,
    pub output_excerpt: String,
}

/// Summary report emitted by `axon bench self-check --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelfCheckReport {
    pub ok: bool,
    pub suite: String,
    pub expected_tasks: Option<usize>,
    pub total_tasks: usize,
    pub starters_failed_as_expected: usize,
    pub refs_passed: usize,
    pub infra_errors: usize,
    pub duration_ms: u64,
    pub ordered_ids_sha256: String,
    pub suite_identity_verified: bool,
    pub sources: Vec<CorpusSourceInfo>,
    pub results: Vec<TaskCheckResult>,
    pub anomalies: Vec<BenchAnomaly>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experience_metrics: Option<crate::leak_guard::ExperienceEvalSummary>,
}

/// Evaluate paired baseline vs. experience-injected outcomes, failing closed when
/// anti-leakage verification flags any task entry.
pub fn evaluate_experience_comparison(
    tasks: &[BenchTask],
    policy: &crate::leak_guard::BaselineGuardPolicy,
    outcomes: &[crate::leak_guard::ExperienceTaskOutcome],
) -> Result<crate::leak_guard::ExperienceEvalSummary, Vec<crate::leak_guard::LeakageViolation>> {
    let mut violations = Vec::new();
    for task in tasks {
        if !task.experience_entries.is_empty()
            && let Err(mut leaks) =
                crate::leak_guard::check_experience_leakage(task, &task.experience_entries, policy)
        {
            violations.append(&mut leaks);
        }
    }
    if !violations.is_empty() {
        return Err(violations);
    }
    Ok(crate::leak_guard::score_experience_outcomes(outcomes))
}

/// Run real `node --test` self-check across all tasks in parallel, preserving original order.
pub fn run_self_check(
    suite: BenchSuite,
    tasks: &[BenchTask],
    config: &BenchConfig,
) -> SelfCheckReport {
    let ids_sha = ordered_ids_sha256(tasks);
    let suite_identity_verified =
        expected_suite_ids_sha256(suite).is_some_and(|exp| exp == ids_sha);
    let loaded = LoadedSuite {
        suite,
        tasks: tasks.to_vec(),
        expected_tasks: suite.expected_task_count(),
        ordered_ids_sha256: ids_sha,
        suite_identity_verified,
        sources: Vec::new(),
        source_errors: Vec::new(),
    };
    run_loaded_self_check(&loaded, config)
}

/// Run real `node --test` self-check with fixed-suite count and source verification.
pub fn run_loaded_self_check(loaded: &LoadedSuite, config: &BenchConfig) -> SelfCheckReport {
    let t0 = Instant::now();
    let results = execute_self_check_tasks(&loaded.tasks, config);

    let mut starters_failed_as_expected = 0usize;
    let mut refs_passed = 0usize;
    let mut infra_errors = 0usize;
    let mut anomalies = Vec::new();

    collect_suite_anomalies(loaded, results.len(), &mut anomalies);

    for r in &results {
        if r.starter_failed_as_expected {
            starters_failed_as_expected += 1;
        }
        if r.ref_passed {
            refs_passed += 1;
        }
        record_task_anomalies(r, &mut infra_errors, &mut anomalies);
    }

    let ok = !results.is_empty()
        && loaded.expected_tasks.is_none_or(|e| results.len() == e)
        && starters_failed_as_expected == results.len()
        && refs_passed == results.len()
        && infra_errors == 0
        && anomalies.is_empty();

    SelfCheckReport {
        ok,
        suite: loaded.suite.as_str().to_string(),
        expected_tasks: loaded.expected_tasks,
        total_tasks: results.len(),
        starters_failed_as_expected,
        refs_passed,
        infra_errors,
        duration_ms: t0.elapsed().as_millis() as u64,
        ordered_ids_sha256: loaded.ordered_ids_sha256.clone(),
        suite_identity_verified: loaded.suite_identity_verified,
        sources: loaded.sources.clone(),
        results,
        anomalies,
        experience_metrics: None,
    }
}

fn execute_self_check_tasks(tasks: &[BenchTask], config: &BenchConfig) -> Vec<TaskCheckResult> {
    let workers = config.concurrency.max(1).min(tasks.len().max(1));
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(workers)
        .build()
        .ok();

    match pool {
        Some(p) => p.install(|| {
            tasks
                .par_iter()
                .map(|task| check_single_task(task, config))
                .collect()
        }),
        None => tasks
            .iter()
            .map(|task| check_single_task(task, config))
            .collect(),
    }
}

fn collect_suite_anomalies(
    loaded: &LoadedSuite,
    result_count: usize,
    anomalies: &mut Vec<BenchAnomaly>,
) {
    for err in &loaded.source_errors {
        anomalies.push(BenchAnomaly {
            id: loaded.suite.as_str().to_string(),
            stage: "source".into(),
            reason: err.clone(),
            repro_hint: format!("verify input files for suite `{}`", loaded.suite.as_str()),
            output_excerpt: String::new(),
        });
    }

    if let Some(expected) = loaded.expected_tasks
        && result_count != expected
    {
        anomalies.push(BenchAnomaly {
            id: loaded.suite.as_str().to_string(),
            stage: "suite".into(),
            reason: format!(
                "suite {} requires exactly {} tasks, got {}",
                loaded.suite.as_str(),
                expected,
                result_count
            ),
            repro_hint: format!(
                "supply the complete fixed `{}` corpus",
                loaded.suite.as_str()
            ),
            output_excerpt: String::new(),
        });
    }
}

fn record_task_anomalies(
    r: &TaskCheckResult,
    infra_errors: &mut usize,
    anomalies: &mut Vec<BenchAnomaly>,
) {
    if r.starter.infra_error.is_some() {
        *infra_errors += 1;
        anomalies.push(BenchAnomaly {
            id: r.id.clone(),
            stage: "starter".into(),
            reason: format!("infra error: {:?}", r.starter.infra_error),
            repro_hint: format!(
                "rerun task `{}` starter files with `node --test --test-reporter=tap`",
                r.id
            ),
            output_excerpt: r.starter.output_excerpt.clone(),
        });
    } else if !r.starter_failed_as_expected {
        anomalies.push(BenchAnomaly {
            id: r.id.clone(),
            stage: "starter".into(),
            reason: if r.starter.passed {
                "starter unexpectedly passed acceptance tests".into()
            } else {
                format!(
                    "starter exited {:?} without failing test assertions (tests_run={}, tests_failed={}, tests_skipped={}, tests_todo={}, tests_cancelled={})",
                    r.starter.exit_code,
                    r.starter.tests_run,
                    r.starter.tests_failed,
                    r.starter.tests_skipped,
                    r.starter.tests_todo,
                    r.starter.tests_cancelled
                )
            },
            repro_hint: format!("inspect starter files and tests for task `{}`", r.id),
            output_excerpt: r.starter.output_excerpt.clone(),
        });
    }

    if r.reference.infra_error.is_some() {
        *infra_errors += 1;
        anomalies.push(BenchAnomaly {
            id: r.id.clone(),
            stage: "reference".into(),
            reason: format!("infra error: {:?}", r.reference.infra_error),
            repro_hint: format!(
                "rerun task `{}` referenceSolution with `node --test --test-reporter=tap`",
                r.id
            ),
            output_excerpt: r.reference.output_excerpt.clone(),
        });
    } else if !r.ref_passed {
        anomalies.push(BenchAnomaly {
            id: r.id.clone(),
            stage: "reference".into(),
            reason: format!(
                "reference solution did not cleanly pass all tests (exit={:?}, tests_run={}, tests_passed={}, tests_failed={}, tests_skipped={}, tests_todo={}, tests_cancelled={})",
                r.reference.exit_code,
                r.reference.tests_run,
                r.reference.tests_passed,
                r.reference.tests_failed,
                r.reference.tests_skipped,
                r.reference.tests_todo,
                r.reference.tests_cancelled
            ),
            repro_hint: format!("inspect referenceSolution and tests for task `{}`", r.id),
            output_excerpt: r.reference.output_excerpt.clone(),
        });
    }
}

/// Evaluate a single benchmark task's starter and reference variants strictly.
pub fn check_single_task(task: &BenchTask, config: &BenchConfig) -> TaskCheckResult {
    let starter = run_task_variant(&task.files, &task.tests, config);
    let reference = run_task_variant(&task.reference_solution, &task.tests, config);

    let starter_failed_as_expected = starter.infra_error.is_none()
        && !starter.passed
        && starter.exit_code.is_some_and(|code| code != 0)
        && starter.tests_run > 0
        && starter.tests_failed > 0
        && starter.tests_cancelled == 0;
    let ref_passed = reference.infra_error.is_none()
        && reference.passed
        && reference.exit_code == Some(0)
        && reference.tests_run > 0
        && reference.tests_passed > 0
        && reference.tests_passed == reference.tests_run
        && reference.tests_failed == 0
        && reference.tests_skipped == 0
        && reference.tests_todo == 0
        && reference.tests_cancelled == 0;

    TaskCheckResult {
        id: task.id.clone(),
        category: task.category.clone(),
        difficulty: task.difficulty.clone(),
        starter,
        reference,
        starter_failed_as_expected,
        ref_passed,
        ok: starter_failed_as_expected && ref_passed,
    }
}

/// Materialize `code_files` and `tests` into a fresh temporary directory and run `node --test`.
pub fn run_task_variant(
    code_files: &BTreeMap<String, String>,
    tests: &BTreeMap<String, String>,
    config: &BenchConfig,
) -> RunOutcome {
    let t0 = Instant::now();
    let dir = match prepare_variant_dir(code_files, tests, t0) {
        Ok(d) => d,
        Err(outcome) => return outcome,
    };
    let test_files: Vec<String> = tests.keys().cloned().collect();
    let mut cmd = build_node_test_command(dir.path(), &test_files, config);
    let capture = match execute_sandboxed_node(dir.path(), &mut cmd, config, t0) {
        Ok(c) => c,
        Err(outcome) => return outcome,
    };
    classify_node_execution(capture, &test_files, t0)
}

struct NodeExecCapture {
    status: std::io::Result<std::process::ExitStatus>,
    timed_out: bool,
    stdout_parse_text: String,
    stderr_text: String,
    stderr_tail_text: String,
    truncated: bool,
    excerpt: String,
}

fn prepare_variant_dir(
    code_files: &BTreeMap<String, String>,
    tests: &BTreeMap<String, String>,
    t0: Instant,
) -> Result<TempDir, RunOutcome> {
    if let Err(e) = axon_security::Operation::GeneratedCode.check(axon_security::Level::L0) {
        return Err(infra_outcome(
            InfraErrorKind::NodeMissingOrSpawnFailed,
            t0,
            e.to_string(),
        ));
    }
    let dir = TempDir::new().map_err(|e| {
        infra_outcome(
            InfraErrorKind::SandboxWriteFailed,
            t0,
            format!("failed to create tempdir: {e}"),
        )
    })?;
    if let Err(err) = safe_write_files(dir.path(), code_files) {
        return Err(infra_outcome(InfraErrorKind::SandboxWriteFailed, t0, err));
    }
    if let Err(err) = safe_write_files(dir.path(), tests) {
        return Err(infra_outcome(InfraErrorKind::SandboxWriteFailed, t0, err));
    }
    Ok(dir)
}

fn hide_console_window(cmd: &mut Command) -> &mut Command {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000);
    }
    cmd
}

fn build_node_test_command(
    dir: &std::path::Path,
    test_files: &[String],
    config: &BenchConfig,
) -> Command {
    let mut cmd = Command::new(&config.node_bin);
    hide_console_window(&mut cmd);
    #[cfg(windows)]
    cmd.arg("--test-isolation=none");
    cmd.arg("--test")
        .arg("--test-reporter=tap")
        .arg("--")
        .args(test_files)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    // Remove inherited NODE_TEST_* variables to prevent nested test-runner interference.
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("NODE_TEST_") {
            cmd.env_remove(k);
        }
    }
    cmd
}

fn execute_sandboxed_node(
    dir: &std::path::Path,
    cmd: &mut Command,
    config: &BenchConfig,
    t0: Instant,
) -> Result<NodeExecCapture, RunOutcome> {
    let sandbox = crate::sandbox::prepare(dir, Some(&config.node_bin)).map_err(|e| {
        infra_outcome(
            InfraErrorKind::NodeMissingOrSpawnFailed,
            t0,
            format!("Node sandbox setup failed: {e}"),
        )
    })?;
    let mut child = sandbox.spawn(cmd).map_err(|e| {
        infra_outcome(
            InfraErrorKind::NodeMissingOrSpawnFailed,
            t0,
            format!("failed to spawn `{}`: {e}", config.node_bin),
        )
    })?;
    let exec_started = Instant::now();

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let cap = config.max_output_bytes.max(1024);

    let out_reader = thread::spawn(move || read_bounded(stdout_pipe, cap));
    let err_reader = thread::spawn(move || read_bounded(stderr_pipe, cap));

    let timeout = Duration::from_millis(config.timeout_ms.max(50));
    let mut timed_out = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Ok(st),
            Ok(None) => {
                if exec_started.elapsed() >= timeout {
                    timed_out = true;
                    crate::sandbox::stop(&mut child);
                    break Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "Node deadline exceeded",
                    ));
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => break Err(e),
        }
    };

    if status.is_err() && !timed_out {
        crate::sandbox::stop(&mut child);
    }
    drop(child);
    let (stdout_buf, stdout_tail, out_trunc) = out_reader.join().unwrap_or_default();
    let (stderr_buf, stderr_tail, err_trunc) = err_reader.join().unwrap_or_default();
    let truncated = out_trunc || err_trunc;

    let stdout_text = String::from_utf8_lossy(&stdout_buf);
    let stdout_parse_text = if out_trunc {
        format!("{stdout_text}\n{}", String::from_utf8_lossy(&stdout_tail))
    } else {
        stdout_text.to_string()
    };
    let stderr_text = String::from_utf8_lossy(&stderr_buf).into_owned();
    let stderr_tail_text = String::from_utf8_lossy(&stderr_tail).into_owned();
    let combined = format!("{stdout_text}\n{stderr_text}").trim().to_string();
    let excerpt = truncate_chars(&combined, 1200);

    Ok(NodeExecCapture {
        status,
        timed_out,
        stdout_parse_text,
        stderr_text,
        stderr_tail_text,
        truncated,
        excerpt,
    })
}

fn classify_node_execution(
    capture: NodeExecCapture,
    test_files: &[String],
    t0: Instant,
) -> RunOutcome {
    let NodeExecCapture {
        status,
        timed_out,
        stdout_parse_text,
        stderr_text,
        stderr_tail_text,
        truncated,
        excerpt,
    } = capture;

    if timed_out {
        return sandboxed_infra_outcome(
            None,
            InfraErrorKind::Timeout,
            None,
            t0,
            truncated,
            excerpt,
        );
    }

    let exit_status = match status {
        Ok(s) => s,
        Err(e) => {
            return infra_outcome(
                InfraErrorKind::WaitFailed,
                t0,
                format!("wait failed: {e}; output={excerpt}"),
            );
        }
    };

    let exit_code = exit_status.code();
    let skipped_recursive = stderr_text
        .to_ascii_lowercase()
        .contains("skipping running files")
        || stderr_tail_text
            .to_ascii_lowercase()
            .contains("skipping running files");
    if skipped_recursive {
        return sandboxed_infra_outcome(
            exit_code,
            InfraErrorKind::SkippedRecursiveFiles,
            None,
            t0,
            truncated,
            excerpt,
        );
    }

    let tap = parse_tap_summary(&stdout_parse_text, test_files);

    // Module/dependency load failures and top-level parse/import crashes before any test runs
    // must NEVER be counted as expected starter assertion failures.
    if exit_code != Some(0)
        && (tap.only_failing_file_placeholders
            || has_module_load_error(&stdout_parse_text, &stderr_text, &stderr_tail_text))
    {
        return sandboxed_infra_outcome(
            exit_code,
            InfraErrorKind::ModuleLoadFailed,
            None,
            t0,
            truncated,
            excerpt,
        );
    }

    classify_tap_outcome(tap, exit_code, t0, truncated, excerpt)
}

fn classify_tap_outcome(
    mut tap: TapCounts,
    exit_code: Option<i32>,
    t0: Instant,
    truncated: bool,
    excerpt: String,
) -> RunOutcome {
    if tap.tests_run == 0 || tap.only_passing_file_placeholders {
        return sandboxed_infra_outcome(
            exit_code,
            InfraErrorKind::NoTestsDiscovered,
            None,
            t0,
            truncated,
            excerpt,
        );
    }

    if tap.tests_cancelled > 0 {
        return sandboxed_infra_outcome(
            exit_code,
            InfraErrorKind::TestsCancelled,
            Some(&tap),
            t0,
            truncated,
            excerpt,
        );
    }

    if tap.tests_passed == 0
        && tap.tests_failed == 0
        && (tap.tests_skipped > 0 || tap.tests_todo > 0)
    {
        return sandboxed_infra_outcome(
            exit_code,
            InfraErrorKind::AllTestsSkipped,
            Some(&tap),
            t0,
            truncated,
            excerpt,
        );
    }

    // In-process Node has no parent test runner to report a late exit as a failed file.
    // Preserve the failed-file verdict when a passing TAP plan is followed by a crash.
    if exit_code != Some(0) && tap.tests_failed == 0 && tap.tests_passed > 0 {
        tap.tests_run = tap.tests_run.saturating_add(1);
        tap.tests_failed = 1;
    }
    let passed = exit_code == Some(0)
        && tap.tests_run > 0
        && tap.tests_passed > 0
        && tap.tests_passed == tap.tests_run
        && tap.tests_failed == 0
        && tap.tests_cancelled == 0
        && tap.tests_skipped == 0
        && tap.tests_todo == 0;
    RunOutcome {
        sandbox: crate::sandbox::evidence(false),
        passed,
        exit_code,
        tests_run: tap.tests_run,
        tests_passed: tap.tests_passed,
        tests_failed: tap.tests_failed,
        tests_skipped: tap.tests_skipped,
        tests_todo: tap.tests_todo,
        tests_cancelled: tap.tests_cancelled,
        infra_error: None,
        duration_ms: t0.elapsed().as_millis() as u64,
        output_truncated: truncated,
        output_excerpt: excerpt,
    }
}

fn sandboxed_infra_outcome(
    exit_code: Option<i32>,
    kind: InfraErrorKind,
    tap: Option<&TapCounts>,
    t0: Instant,
    truncated: bool,
    excerpt: String,
) -> RunOutcome {
    RunOutcome {
        sandbox: crate::sandbox::evidence(false),
        passed: false,
        exit_code,
        tests_run: tap.map_or(0, |t| t.tests_run),
        tests_passed: tap.map_or(0, |t| t.tests_passed),
        tests_failed: tap.map_or(0, |t| t.tests_failed),
        tests_skipped: tap.map_or(0, |t| t.tests_skipped),
        tests_todo: tap.map_or(0, |t| t.tests_todo),
        tests_cancelled: tap.map_or(0, |t| t.tests_cancelled),
        infra_error: Some(kind),
        duration_ms: t0.elapsed().as_millis() as u64,
        output_truncated: truncated,
        output_excerpt: excerpt,
    }
}

fn has_module_load_error(stdout: &str, stderr: &str, stderr_tail: &str) -> bool {
    const PATTERNS: &[&str] = &[
        "ERR_MODULE_NOT_FOUND",
        "MODULE_NOT_FOUND",
        "ERR_PACKAGE_PATH_NOT_EXPORTED",
        "ERR_INVALID_MODULE_SPECIFIER",
        "ERR_UNSUPPORTED_DIR_IMPORT",
        "ERR_UNKNOWN_FILE_EXTENSION",
        "ERR_REQUIRE_ESM",
        "ERR_UNSUPPORTED_ESM_URL_SCHEME",
        "Cannot find module ",
        "Cannot find package ",
    ];
    PATTERNS
        .iter()
        .any(|p| stdout.contains(p) || stderr.contains(p) || stderr_tail.contains(p))
}

#[derive(Default)]
struct TapCounts {
    tests_run: u32,
    tests_passed: u32,
    tests_failed: u32,
    tests_skipped: u32,
    tests_todo: u32,
    tests_cancelled: u32,
    only_passing_file_placeholders: bool,
    only_failing_file_placeholders: bool,
}

fn matches_test_file(name: &str, norm_files: &[String]) -> bool {
    norm_files
        .iter()
        .any(|f| f == name || f.ends_with(&format!("/{name}")) || name.ends_with(&format!("/{f}")))
}

fn strip_tap_directive(name: &str) -> (&str, Option<&str>) {
    if let Some((base, dir)) = name.split_once(" # ") {
        let upper = dir.trim().to_ascii_uppercase();
        if upper.starts_with("SKIP") {
            return (base.trim(), Some("SKIP"));
        }
        if upper.starts_with("TODO") {
            return (base.trim(), Some("TODO"));
        }
    }
    (name.trim(), None)
}

fn parse_tap_summary(stdout: &str, test_files: &[String]) -> TapCounts {
    let mut c = TapCounts::default();
    let mut saw_summary_tests = false;
    let mut fallback_ok = 0u32;
    let mut fallback_not_ok = 0u32;
    let mut fallback_skipped = 0u32;
    let mut fallback_todo = 0u32;
    let mut top_level_names: Vec<(bool, String)> = Vec::new();

    let norm_files: Vec<String> = test_files.iter().map(|f| f.replace('\\', "/")).collect();

    for line in stdout.lines() {
        let t = line.trim();
        let is_top_level = !line.starts_with(' ');
        if let Some(rest) = t.strip_prefix("# tests ") {
            if let Ok(n) = rest.trim().parse::<u32>() {
                c.tests_run = n;
                saw_summary_tests = true;
            }
        } else if let Some(rest) = t.strip_prefix("# pass ") {
            if let Ok(n) = rest.trim().parse::<u32>() {
                c.tests_passed = n;
            }
        } else if let Some(rest) = t.strip_prefix("# fail ") {
            if let Ok(n) = rest.trim().parse::<u32>() {
                c.tests_failed = n;
            }
        } else if let Some(rest) = t.strip_prefix("# skipped ") {
            if let Ok(n) = rest.trim().parse::<u32>() {
                c.tests_skipped = n;
            }
        } else if let Some(rest) = t.strip_prefix("# todo ") {
            if let Ok(n) = rest.trim().parse::<u32>() {
                c.tests_todo = n;
            }
        } else if let Some(rest) = t.strip_prefix("# cancelled ") {
            if let Ok(n) = rest.trim().parse::<u32>() {
                c.tests_cancelled = n;
            }
        } else if let Some(rest) = t.strip_prefix("ok ") {
            if let Some((_, raw_name)) = rest.split_once(" - ") {
                let (clean_name, dir) = strip_tap_directive(raw_name);
                match dir {
                    Some("SKIP") => fallback_skipped += 1,
                    Some("TODO") => fallback_todo += 1,
                    _ => fallback_ok += 1,
                }
                if is_top_level {
                    top_level_names.push((true, clean_name.replace('\\', "/")));
                }
            } else {
                fallback_ok += 1;
            }
        } else if let Some(rest) = t.strip_prefix("not ok ") {
            fallback_not_ok += 1;
            if is_top_level && let Some((_, raw_name)) = rest.split_once(" - ") {
                let (clean_name, _) = strip_tap_directive(raw_name);
                top_level_names.push((false, clean_name.replace('\\', "/")));
            }
        }
    }

    if !saw_summary_tests
        && (fallback_ok > 0 || fallback_not_ok > 0 || fallback_skipped > 0 || fallback_todo > 0)
    {
        c.tests_run = fallback_ok + fallback_not_ok + fallback_skipped + fallback_todo;
        c.tests_passed = fallback_ok;
        c.tests_failed = fallback_not_ok;
        c.tests_skipped = fallback_skipped;
        c.tests_todo = fallback_todo;
    }

    // Node 26 emits top-level filename entries when a file either defines zero tests (`ok`)
    // or fails to load/parse before any test executes (`not ok`).
    let all_top_level_are_test_files = !top_level_names.is_empty()
        && top_level_names
            .iter()
            .all(|(_, name)| matches_test_file(name, &norm_files));
    if all_top_level_are_test_files {
        if top_level_names.iter().all(|(ok, _)| *ok) {
            c.only_passing_file_placeholders = true;
        } else {
            c.only_failing_file_placeholders = true;
        }
    }
    c
}

/// Drain a child stream, retaining a bounded prefix and a diagnostic tail on overflow.
pub fn read_bounded<R: Read>(pipe: Option<R>, max_bytes: usize) -> (Vec<u8>, Vec<u8>, bool) {
    let Some(mut r) = pipe else {
        return (Vec::new(), Vec::new(), false);
    };
    const TAIL_CAP: usize = 8 * 1024;
    let mut head = Vec::new();
    let mut tail = std::collections::VecDeque::new();
    let mut truncated = false;
    let mut chunk = [0u8; 4096];
    loop {
        match r.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                let slice = &chunk[..n];
                if head.len() < max_bytes {
                    let take = (max_bytes - head.len()).min(n);
                    head.extend_from_slice(&slice[..take]);
                    if take < n {
                        truncated = true;
                        push_tail(&mut tail, &slice[take..], TAIL_CAP);
                    }
                } else {
                    truncated = true;
                    push_tail(&mut tail, slice, TAIL_CAP);
                }
            }
            Err(_) => break,
        }
    }
    let tail_vec: Vec<u8> = tail.into_iter().collect();
    (head, tail_vec, truncated)
}

fn push_tail(tail: &mut std::collections::VecDeque<u8>, bytes: &[u8], cap: usize) {
    if bytes.len() >= cap {
        tail.clear();
        tail.extend(&bytes[bytes.len() - cap..]);
    } else {
        let overflow = (tail.len() + bytes.len()).saturating_sub(cap);
        for _ in 0..overflow {
            tail.pop_front();
        }
        tail.extend(bytes);
    }
}

fn infra_outcome(kind: InfraErrorKind, t0: Instant, msg: String) -> RunOutcome {
    RunOutcome {
        sandbox: None,
        passed: false,
        exit_code: None,
        tests_run: 0,
        tests_passed: 0,
        tests_failed: 0,
        tests_skipped: 0,
        tests_todo: 0,
        tests_cancelled: 0,
        infra_error: Some(kind),
        duration_ms: t0.elapsed().as_millis() as u64,
        output_truncated: false,
        output_excerpt: truncate_chars(&msg, 1200),
    }
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect::<String>() + "...[truncated]"
    }
}

#[cfg(test)]
mod tests {
    use super::parse_tap_summary;

    #[test]
    fn parses_crlf_empty_plan_as_zero_tests() {
        let tap = "TAP version 13\r\n1..0\r\n# tests 0\r\n# pass 0\r\n# fail 0\r\n";
        let c = parse_tap_summary(tap, &["a.test.mjs".into()]);
        assert_eq!(c.tests_run, 0);
        assert_eq!(c.tests_passed, 0);
        assert_eq!(c.tests_failed, 0);
    }

    #[test]
    fn detects_passing_file_placeholder_as_no_tests() {
        let tap = "TAP version 13\nok 1 - t.test.mjs\n1..1\n# tests 1\n# pass 1\n# fail 0\n";
        let c = parse_tap_summary(tap, &["t.test.mjs".into()]);
        assert!(c.only_passing_file_placeholders);
        assert!(!c.only_failing_file_placeholders);
    }

    #[test]
    fn detects_failing_file_placeholder_as_load_failure() {
        let tap = "TAP version 13\nnot ok 1 - calc.test.mjs\n1..1\n# tests 1\n# pass 0\n# fail 1\n";
        let c = parse_tap_summary(tap, &["calc.test.mjs".into()]);
        assert!(c.only_failing_file_placeholders);
        assert!(!c.only_passing_file_placeholders);
    }

    #[test]
    fn parses_skip_todo_and_cancelled_counts() {
        let tap = "TAP version 13\nok 1 - v1 # SKIP\nok 2 - v2 # TODO\n1..2\n# tests 2\n# pass 0\n# fail 0\n# cancelled 1\n# skipped 1\n# todo 1\n";
        let c = parse_tap_summary(tap, &["calc.test.mjs".into()]);
        assert_eq!(c.tests_skipped, 1);
        assert_eq!(c.tests_todo, 1);
        assert_eq!(c.tests_cancelled, 1);
    }

    #[test]
    fn parses_passing_tap_without_treating_real_test_as_placeholder() {
        let tap = "TAP version 13\nok 1 - check\n1..1\n# tests 1\n# pass 1\n# fail 0\n";
        let c = parse_tap_summary(tap, &["check.test.mjs".into()]);
        assert!(!c.only_passing_file_placeholders);
        assert!(!c.only_failing_file_placeholders);
        assert_eq!((c.tests_run, c.tests_passed, c.tests_failed), (1, 1, 0));
    }
}
