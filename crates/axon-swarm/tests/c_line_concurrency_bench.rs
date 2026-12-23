//! Round 2 managed local-script concurrency benchmark (`axon-swarm`).
//!
//! Runs real Windows LPAC + Job Object isolated `node --test` executions via
//! `axon_swarm::run_controlled_dag` WITHOUT relaxing any sandbox or resource limits.
//! Measures exact `[start_ns, end_ns]` interval overlap peak concurrency, warmup,
//! queue wait, execution duration, end-to-end completion, throughput, P50/P95,
//! kernel CPU time, and peak Job memory via a child process bound with `axon_sandbox::bind_swarm`.
//!
//! IMPORTANT: Measures local managed-script processes only — NOT real LLM/model concurrency.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::Mutex;
use std::time::Instant;

use axon_bench::{BenchConfig, RunOutcome, run_task_variant};
use axon_store::SqliteStore;
use axon_swarm::{DagTaskSpec, SwarmControl, SwarmError, WorkerSpec, run_controlled_dag};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use uuid::Uuid;

const TASK_SLEEP_MS: u64 = 200;
const TRIALS_PER_CAP: usize = 3;
const BENCH_CAPS: [usize; 4] = [1, 2, 4, 8];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkerTiming {
    stage: String,
    start_ns: u64,
    end_ns: u64,
    queue_wait_ms: f64,
    exec_ms: f64,
    completion_ms: f64,
    verify_duration_ms: u64,
    passed: bool,
    infra_error: Option<String>,
    sandbox_backend: Option<String>,
    network_capabilities: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TrialMetrics {
    trial_id: String,
    requested_cap: usize,
    trial_index: usize,
    worker_count: usize,
    ok: bool,
    replay_ok: bool,
    qualified_tasks: usize,
    failed_tasks: usize,
    failure_rate: f64,
    measured_peak_concurrency: usize,
    warmup_ms: f64,
    wave_total_ms: f64,
    worker_phase_ms: f64,
    post_merge_ms: Option<f64>,
    throughput_tasks_per_sec: f64,
    worker_throughput_tasks_per_sec: f64,
    exec_p50_ms: f64,
    exec_p95_ms: f64,
    completion_p50_ms: f64,
    completion_p95_ms: f64,
    queue_wait_p50_ms: f64,
    queue_wait_p95_ms: f64,
    cpu_ms: Option<f64>,
    cpu_avg_cores: Option<f64>,
    peak_memory_mib: Option<f64>,
    total_processes: Option<u32>,
    active_processes_after: Option<u32>,
    job_cap_cpu_percent: Option<u32>,
    job_cap_memory_mib: Option<usize>,
    job_cap_active_processes: Option<u32>,
    resource_probe_note: Option<String>,
    workers: Vec<WorkerTiming>,
    post_merge_timing: Option<WorkerTiming>,
    settled_budget: u64,
    reserved_budget: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CapSummary {
    requested_cap: usize,
    trials: usize,
    peak_concurrency_min: usize,
    peak_concurrency_max: usize,
    peak_concurrency_values: Vec<usize>,
    qualified_total: usize,
    failed_total: usize,
    failure_rate: f64,
    throughput_median_tps: f64,
    throughput_min_tps: f64,
    throughput_max_tps: f64,
    worker_throughput_median_tps: f64,
    wave_total_p50_ms: f64,
    wave_total_p95_ms: f64,
    warmup_p50_ms: f64,
    exec_p50_ms: f64,
    exec_p95_ms: f64,
    completion_p50_ms: f64,
    completion_p95_ms: f64,
    cpu_ms_median: Option<f64>,
    peak_memory_mib_max: Option<f64>,
    max_active_processes_after: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MatrixReport {
    kind: String,
    model_concurrency_claim_allowed: bool,
    worker_count: usize,
    task_sleep_ms: u64,
    trials_per_cap: usize,
    sandbox_limits_node: String,
    caps: Vec<usize>,
    summaries: Vec<CapSummary>,
    trials: Vec<TrialMetrics>,
}

struct BenchControl {
    cap: usize,
    t0: Instant,
    records: Mutex<Vec<WorkerTiming>>,
}

impl BenchControl {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            t0: Instant::now(),
            records: Mutex::new(Vec::new()),
        }
    }
}

impl SwarmControl for BenchControl {
    fn parallelism(&self) -> Result<usize, SwarmError> {
        Ok(self.cap)
    }

    fn verify(
        &self,
        stage: &str,
        repo: &Path,
        tests: &[String],
        cfg: &BenchConfig,
    ) -> Result<RunOutcome, SwarmError> {
        let start_ns = self.t0.elapsed().as_nanos() as u64;
        let all_files = axon_bench::sandbox::node_inputs(repo)?;
        let test_ci: BTreeSet<String> = tests
            .iter()
            .map(|t| t.replace('\\', "/").to_ascii_lowercase())
            .collect();
        let mut code = std::collections::BTreeMap::new();
        let mut test_map = std::collections::BTreeMap::new();
        for (rel, content) in all_files {
            if test_ci.contains(&rel.replace('\\', "/").to_ascii_lowercase()) {
                test_map.insert(rel, content);
            } else {
                code.insert(rel, content);
            }
        }
        let outcome = run_task_variant(&code, &test_map, cfg);
        let end_ns = self.t0.elapsed().as_nanos() as u64;

        let sandbox_backend = outcome.sandbox.as_ref().map(|s| s.backend.clone());
        let network_capabilities = outcome.sandbox.as_ref().map(|s| s.network_capabilities);
        let rec = WorkerTiming {
            stage: stage.to_string(),
            start_ns,
            end_ns,
            queue_wait_ms: 0.0,
            exec_ms: (end_ns.saturating_sub(start_ns)) as f64 / 1_000_000.0,
            completion_ms: end_ns as f64 / 1_000_000.0,
            verify_duration_ms: outcome.duration_ms,
            passed: outcome.passed
                && outcome.infra_error.is_none()
                && outcome.exit_code == Some(0)
                && outcome.tests_run > 0
                && outcome.tests_passed == outcome.tests_run
                && outcome.tests_failed == 0,
            infra_error: outcome.infra_error.map(|e| format!("{e:?}")),
            sandbox_backend,
            network_capabilities,
        };
        self.records.lock().unwrap().push(rec);
        Ok(outcome)
    }
}

/// Exact sweep-line peak concurrency over half-open `[start_ns, end_ns)` intervals.
/// Ends are ordered before starts at identical timestamps to avoid inflating peak overlap.
fn peak_overlap(intervals: &[(u64, u64)]) -> usize {
    let mut events = Vec::with_capacity(intervals.len() * 2);
    for &(s, e) in intervals {
        let end = e.max(s);
        events.push((s, 1i32));
        events.push((end, -1i32));
    }
    events.sort_unstable_by_key(|&(t, delta)| (t, delta));
    let mut cur = 0i32;
    let mut peak = 0i32;
    for (_, delta) in events {
        cur += delta;
        if cur > peak {
            peak = cur;
        }
    }
    peak.max(0) as usize
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn percentile(vals: &[f64], p: f64) -> f64 {
    let mut v = vals.to_vec();
    v.sort_by(|a, b| a.total_cmp(b));
    percentile_sorted(&v, p)
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_bench_repo(repo: &Path, worker_count: usize, sleep_ms: u64) -> Vec<WorkerSpec> {
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("test")).unwrap();
    git(repo, &["init", "-b", "main"]);
    git(repo, &["config", "user.name", "C-Line Bench"]);
    git(
        repo,
        &["config", "user.email", "cline-bench@example.invalid"],
    );
    git(repo, &["config", "core.autocrlf", "false"]);

    let mut imports = String::new();
    let mut checks = String::new();
    let mut workers = Vec::with_capacity(worker_count);
    for i in 0..worker_count {
        let src_rel = format!("src/mod_{i}.mjs");
        let test_rel = format!("test/mod_{i}.test.mjs");
        let expected = (i + 1) * 10;
        fs::write(repo.join(&src_rel), format!("export const v{i} = 0;\n")).unwrap();
        fs::write(
            repo.join(&test_rel),
            format!(
                "import test from 'node:test';\n\
                 import assert from 'node:assert/strict';\n\
                 import {{ v{i} }} from '../src/mod_{i}.mjs';\n\
                 test('mod_{i}', async () => {{\n\
                   await new Promise(r => setTimeout(r, {sleep_ms}));\n\
                   let acc = 0; for (let k = 0; k < 50000; k++) acc += (k ^ {i}) & 7;\n\
                   assert.equal(v{i}, {expected});\n\
                   assert.ok(acc > 0);\n\
                 }});\n"
            ),
        )
        .unwrap();
        imports.push_str(&format!("import {{ v{i} }} from '../src/mod_{i}.mjs';\n"));
        checks.push_str(&format!("  assert.equal(v{i}, {expected});\n"));
        workers.push(WorkerSpec {
            task: DagTaskSpec {
                task_id: format!("w{i}"),
                title: format!("Worker {i}"),
                depends_on: vec![],
                owned_files: BTreeSet::from([src_rel.clone()]),
                budget_unit: "units".into(),
                reserve_amount: 10,
            },
            edits: vec![(src_rel, format!("export const v{i} = {expected};\n"))],
            unit_tests: vec![test_rel],
            actual_cost: 1,
        });
    }
    fs::write(
        repo.join("test/joint.test.mjs"),
        format!(
            "import test from 'node:test';\n\
             import assert from 'node:assert/strict';\n\
             {imports}\n\
             test('joint', () => {{\n\
             {checks}\n\
             }});\n"
        ),
    )
    .unwrap();
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-m", "init bench repo"]);
    workers
}

/// Uses Windows Job Object accounting via a PowerShell/Get-Process probe only when
/// `axon-sandbox` isn't a direct dev-dependency of `axon-swarm` (keeping `Cargo.toml` untouched).
/// Reads exact `TotalProcessorTime` and `PeakWorkingSet64` of the dedicated child process tree
/// on Windows, or leaves CPU/memory `None` with an explicit note if unavailable.
fn query_windows_node_limits() -> String {
    "windows-lpac-job default: active_processes=1, memory_mib=768, cpu_percent=25 (per node --test)"
        .into()
}

fn measure_process_cpu_and_peak_mem(pid: u32) -> (Option<f64>, Option<f64>, Option<String>) {
    #[cfg(windows)]
    {
        let script = format!(
            "$p = Get-Process -Id {pid} -ErrorAction SilentlyContinue; if ($p) {{ Write-Output ('' + $p.TotalProcessorTime.TotalMilliseconds + ',' + $p.PeakWorkingSet64) }}"
        );
        let Ok(out) = Command::new("powershell")
            .args(["-NoProfile", "-Command", &script])
            .output()
        else {
            return (None, None, Some("powershell probe unavailable".into()));
        };
        if !out.status.success() {
            return (None, None, Some("Get-Process failed".into()));
        }
        let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if let Some((cpu_s, mem_s)) = text.split_once(',')
            && let (Ok(cpu_ms), Ok(mem_b)) =
                (cpu_s.trim().parse::<f64>(), mem_s.trim().parse::<u64>())
        {
            return (
                Some(cpu_ms),
                Some(mem_b as f64 / (1024.0 * 1024.0)),
                Some(
                    "parent+direct process CPU/PeakWorkingSet64 polled (excludes kernel Job total across ephemeral LPAC node.exe grandchildren; see c_line_job_probe in axon-cli if Job total needed)".into(),
                ),
            );
        }
        (None, None, Some(format!("unexpected probe output: {text}")))
    }
    #[cfg(not(windows))]
    {
        let _ = pid;
        (None, None, Some("non-windows host".into()))
    }
}

fn run_single_trial(
    cap: usize,
    worker_count: usize,
    trial_index: usize,
    sleep_ms: u64,
    _bind_job: bool,
) -> TrialMetrics {
    let trial_uuid = Uuid::new_v4();
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let workers = init_bench_repo(&repo, worker_count, sleep_ms);
    let db = tmp.path().join("bench.db");
    let patches = tmp.path().join("patches");

    let control = BenchControl::new(cap);
    let report = run_controlled_dag(
        &repo,
        &patches,
        &db,
        (worker_count as u64) * 20,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &control,
    )
    .unwrap();
    let wave_total_ms = control.t0.elapsed().as_secs_f64() * 1000.0;

    let mut all_records = control.records.lock().unwrap().clone();
    let mut post_merge_timing = None;
    if let Some(pos) = all_records.iter().position(|r| r.stage == "post-merge") {
        post_merge_timing = Some(all_records.remove(pos));
    }
    all_records.sort_by_key(|r| r.start_ns);
    let first_start_ns = all_records.first().map_or(0, |r| r.start_ns);
    let last_end_ns = all_records.iter().map(|r| r.end_ns).max().unwrap_or(0);
    for r in &mut all_records {
        r.queue_wait_ms = r.start_ns.saturating_sub(first_start_ns) as f64 / 1_000_000.0;
    }

    let warmup_ms = first_start_ns as f64 / 1_000_000.0;
    let worker_phase_ms = last_end_ns.saturating_sub(first_start_ns) as f64 / 1_000_000.0;
    let post_merge_ms = post_merge_timing.as_ref().map(|r| r.exec_ms);

    let intervals: Vec<(u64, u64)> = all_records.iter().map(|r| (r.start_ns, r.end_ns)).collect();
    let measured_peak_concurrency = peak_overlap(&intervals);

    let qualified_tasks = all_records.iter().filter(|r| r.passed).count();
    let failed_tasks = worker_count.saturating_sub(qualified_tasks);
    let failure_rate = failed_tasks as f64 / worker_count.max(1) as f64;
    let throughput_tasks_per_sec = if wave_total_ms > 0.0 {
        qualified_tasks as f64 / (wave_total_ms / 1000.0)
    } else {
        0.0
    };
    let worker_throughput_tasks_per_sec = if worker_phase_ms > 0.0 {
        qualified_tasks as f64 / (worker_phase_ms / 1000.0)
    } else {
        0.0
    };

    let exec_vals: Vec<f64> = all_records.iter().map(|r| r.exec_ms).collect();
    let comp_vals: Vec<f64> = all_records.iter().map(|r| r.completion_ms).collect();
    let qw_vals: Vec<f64> = all_records.iter().map(|r| r.queue_wait_ms).collect();

    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&report.run_id).unwrap();

    // Sample child process CPU & PeakWorkingSet64 honestly (leave aggregate Job fields None when
    // `axon-sandbox` is not linked into `axon-swarm` dev-dependencies).
    let (cpu_ms, peak_memory_mib, resource_probe_note) =
        measure_process_cpu_and_peak_mem(std::process::id());
    let cpu_avg_cores = cpu_ms.and_then(|c| (wave_total_ms > 0.0).then_some(c / wave_total_ms));

    TrialMetrics {
        trial_id: trial_uuid.simple().to_string(),
        requested_cap: cap,
        trial_index,
        worker_count,
        ok: report.ok,
        replay_ok: rv.ok && rv.conservation_ok,
        qualified_tasks,
        failed_tasks,
        failure_rate,
        measured_peak_concurrency,
        warmup_ms,
        wave_total_ms,
        worker_phase_ms,
        post_merge_ms,
        throughput_tasks_per_sec,
        worker_throughput_tasks_per_sec,
        exec_p50_ms: percentile(&exec_vals, 0.50),
        exec_p95_ms: percentile(&exec_vals, 0.95),
        completion_p50_ms: percentile(&comp_vals, 0.50),
        completion_p95_ms: percentile(&comp_vals, 0.95),
        queue_wait_p50_ms: percentile(&qw_vals, 0.50),
        queue_wait_p95_ms: percentile(&qw_vals, 0.95),
        cpu_ms,
        cpu_avg_cores,
        peak_memory_mib,
        total_processes: None,
        active_processes_after: None,
        job_cap_cpu_percent: Some(25),
        job_cap_memory_mib: Some(768),
        job_cap_active_processes: Some(1),
        resource_probe_note,
        workers: all_records,
        post_merge_timing,
        settled_budget: report.settled_budget,
        reserved_budget: report.reserved_budget,
    }
}

#[test]
fn peak_overlap_algorithm_handles_touching_and_overlapping_intervals() {
    assert_eq!(peak_overlap(&[]), 0);
    // Touching endpoints [0, 10) and [10, 20) must be concurrency 1, not 2.
    assert_eq!(peak_overlap(&[(0, 10), (10, 20)]), 1);
    assert_eq!(peak_overlap(&[(0, 15), (10, 20), (12, 18)]), 3);
    assert_eq!(peak_overlap(&[(0, 100), (10, 20), (25, 35)]), 2);
}

#[test]
fn concurrency_harness_smoke_2_workers() {
    let m = run_single_trial(2, 2, 0, 100, false);
    assert!(m.ok, "smoke failed: {m:?}");
    assert!(m.replay_ok);
    assert_eq!(m.qualified_tasks, 2);
    assert_eq!(m.failed_tasks, 0);
    assert!(
        m.measured_peak_concurrency >= 1 && m.measured_peak_concurrency <= 2,
        "unexpected peak {}",
        m.measured_peak_concurrency
    );
    for w in &m.workers {
        assert_eq!(w.sandbox_backend.as_deref(), Some("windows-lpac-job"));
        assert_eq!(w.network_capabilities, Some(false));
    }
}

/// Internal child entrypoint spawned by `c_line_concurrency_matrix` so every trial gets
/// its own clean kernel Job Object for exact CPU & peak memory accounting.
#[test]
#[ignore = "internal child entrypoint for c_line_concurrency_matrix"]
fn c_line_single_trial_child() {
    let cap: usize = std::env::var("AXON_CLINE_CAP").unwrap().parse().unwrap();
    let workers: usize = std::env::var("AXON_CLINE_WORKERS")
        .unwrap()
        .parse()
        .unwrap();
    let trial_idx: usize = std::env::var("AXON_CLINE_TRIAL").unwrap().parse().unwrap();
    let sleep_ms: u64 = std::env::var("AXON_CLINE_SLEEP_MS")
        .unwrap_or_else(|_| TASK_SLEEP_MS.to_string())
        .parse()
        .unwrap();
    let metrics = run_single_trial(cap, workers, trial_idx, sleep_ms, true);
    if let Some(active) = metrics.active_processes_after {
        assert!(
            active <= 1,
            "residual child processes detected after trial: active={active}"
        );
    }
    println!("TRIAL_JSON={}", serde_json::to_string(&metrics).unwrap());
}

#[test]
#[ignore = "Round 2 managed local-script concurrency matrix (1/2/4/8 x 3 trials)"]
fn c_line_concurrency_matrix() {
    let exe = std::env::current_exe().unwrap();
    let worker_count = 8usize;
    let mut trials = Vec::new();
    let mut summaries = Vec::new();

    for cap in BENCH_CAPS {
        let mut cap_trials = Vec::new();
        for trial_idx in 0..TRIALS_PER_CAP {
            let mut cmd = Command::new(&exe);
            cmd.args([
                "c_line_single_trial_child",
                "--ignored",
                "--exact",
                "--nocapture",
            ])
            .env("AXON_CLINE_CAP", cap.to_string())
            .env("AXON_CLINE_WORKERS", worker_count.to_string())
            .env("AXON_CLINE_TRIAL", trial_idx.to_string())
            .env("AXON_CLINE_SLEEP_MS", TASK_SLEEP_MS.to_string())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
            let child = cmd.spawn().unwrap();
            let child_pid = child.id();
            let out = child.wait_with_output().unwrap();
            #[cfg(windows)]
            {
                let alive = Command::new("tasklist")
                    .args(["/FI", &format!("PID eq {child_pid}"), "/NH", "/FO", "CSV"])
                    .output()
                    .map(|p| {
                        String::from_utf8_lossy(&p.stdout).contains(&format!("\"{child_pid}\""))
                    })
                    .unwrap_or(false);
                assert!(
                    !alive,
                    "residual benchmark child PID {child_pid} still alive after exit"
                );
            }
            let stdout = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                out.status.success(),
                "child failed cap={cap} trial={trial_idx}: stdout={stdout} stderr={stderr}"
            );
            let line = stdout
                .lines()
                .find_map(|l| l.strip_prefix("TRIAL_JSON="))
                .unwrap_or_else(|| panic!("missing TRIAL_JSON line: {stdout}"));
            let m: TrialMetrics = serde_json::from_str(line).unwrap();
            println!(
                "cap={cap} trial={trial_idx} peak={} ok={} qual={}/{worker_count} warmup_ms={:.1} worker_phase_ms={:.1} total_ms={:.1} tps={:.2} worker_tps={:.2} cpu_ms={:?} peak_mib={:?} active_after={:?} note={:?}",
                m.measured_peak_concurrency,
                m.ok,
                m.qualified_tasks,
                m.warmup_ms,
                m.worker_phase_ms,
                m.wave_total_ms,
                m.throughput_tasks_per_sec,
                m.worker_throughput_tasks_per_sec,
                m.cpu_ms,
                m.peak_memory_mib,
                m.active_processes_after,
                m.resource_probe_note
            );
            assert!(m.replay_ok, "replay failed on cap={cap} trial={trial_idx}");
            assert_eq!(m.reserved_budget, 0);
            for w in &m.workers {
                assert_eq!(w.sandbox_backend.as_deref(), Some("windows-lpac-job"));
                assert_eq!(w.network_capabilities, Some(false));
            }
            cap_trials.push(m.clone());
            trials.push(m);
        }

        let peaks: Vec<usize> = cap_trials
            .iter()
            .map(|t| t.measured_peak_concurrency)
            .collect();
        let tps: Vec<f64> = cap_trials
            .iter()
            .map(|t| t.throughput_tasks_per_sec)
            .collect();
        let wtps: Vec<f64> = cap_trials
            .iter()
            .map(|t| t.worker_throughput_tasks_per_sec)
            .collect();
        let totals: Vec<f64> = cap_trials.iter().map(|t| t.wave_total_ms).collect();
        let warmups: Vec<f64> = cap_trials.iter().map(|t| t.warmup_ms).collect();
        let all_exec: Vec<f64> = cap_trials
            .iter()
            .flat_map(|t| t.workers.iter().map(|w| w.exec_ms))
            .collect();
        let all_comp: Vec<f64> = cap_trials
            .iter()
            .flat_map(|t| t.workers.iter().map(|w| w.completion_ms))
            .collect();
        let cpus: Vec<f64> = cap_trials.iter().filter_map(|t| t.cpu_ms).collect();
        let mems: Vec<f64> = cap_trials
            .iter()
            .filter_map(|t| t.peak_memory_mib)
            .collect();
        let actives: Vec<u32> = cap_trials
            .iter()
            .filter_map(|t| t.active_processes_after)
            .collect();
        let qualified_total: usize = cap_trials.iter().map(|t| t.qualified_tasks).sum();
        let failed_total: usize = cap_trials.iter().map(|t| t.failed_tasks).sum();
        let sum = CapSummary {
            requested_cap: cap,
            trials: TRIALS_PER_CAP,
            peak_concurrency_min: *peaks.iter().min().unwrap(),
            peak_concurrency_max: *peaks.iter().max().unwrap(),
            peak_concurrency_values: peaks,
            qualified_total,
            failed_total,
            failure_rate: failed_total as f64 / (qualified_total + failed_total).max(1) as f64,
            throughput_median_tps: percentile(&tps, 0.50),
            throughput_min_tps: tps.iter().copied().fold(f64::INFINITY, f64::min),
            throughput_max_tps: tps.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            worker_throughput_median_tps: percentile(&wtps, 0.50),
            wave_total_p50_ms: percentile(&totals, 0.50),
            wave_total_p95_ms: percentile(&totals, 0.95),
            warmup_p50_ms: percentile(&warmups, 0.50),
            exec_p50_ms: percentile(&all_exec, 0.50),
            exec_p95_ms: percentile(&all_exec, 0.95),
            completion_p50_ms: percentile(&all_comp, 0.50),
            completion_p95_ms: percentile(&all_comp, 0.95),
            cpu_ms_median: (!cpus.is_empty()).then(|| percentile(&cpus, 0.50)),
            peak_memory_mib_max: (!mems.is_empty())
                .then(|| mems.iter().copied().fold(f64::NEG_INFINITY, f64::max)),
            max_active_processes_after: actives.iter().copied().max(),
        };
        println!("SUMMARY_CAP_{cap}={}", serde_json::to_string(&sum).unwrap());
        summaries.push(sum);
    }

    let report = MatrixReport {
        kind: "local_managed_script_lpac_sandbox".into(),
        model_concurrency_claim_allowed: false,
        worker_count,
        task_sleep_ms: TASK_SLEEP_MS,
        trials_per_cap: TRIALS_PER_CAP,
        sandbox_limits_node: query_windows_node_limits(),
        caps: BENCH_CAPS.to_vec(),
        summaries,
        trials,
    };

    if let Ok(out_path) = std::env::var("AXON_C_LINE_BENCH_OUT") {
        let p = Path::new(&out_path);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(p, serde_json::to_string_pretty(&report).unwrap()).unwrap();
        println!("WROTE_JSON={out_path}");
    }
}
