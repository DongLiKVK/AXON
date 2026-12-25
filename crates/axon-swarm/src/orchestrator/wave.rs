#[path = "wave_exec.rs"]
mod wave_exec;
#[path = "wave_merge.rs"]
mod wave_merge;

use crate::dag::{DagTaskSpec, SwarmError, norm_ci};
use crate::worktree::{WorkspaceIdentity, commit_all, head_commit, init_temp_git_repo};
use axon_bench::{BenchConfig, RunOutcome, run_task_variant};
use axon_core::Command;
use axon_store::SqliteStore;
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use tempfile::TempDir;

use super::{SwarmDemoReport, WorkerOutcomeSummary, WorkerSpec, settle_or_mark_unknown};

struct WaveRunCtx<'a> {
    repo_dir: &'a Path,
    patch_dir: &'a Path,
    initial_budget: u64,
    budget_unit: &'a str,
    workers: &'a [WorkerSpec],
    post_merge_tests: &'a [String],
}

struct WaveRunState {
    baseline_ws: WorkspaceIdentity,
    pre_swarm_head: String,
    run_id: String,
    store: SqliteStore,
    ts: u64,
    current_state: axon_core::KernelState,
}

impl WaveRunState {
    fn next_ts(&mut self) -> u64 {
        self.ts += 50;
        self.ts
    }

    fn exec_cmd(&mut self, key: &str, cmd: Command) -> Result<(), SwarmError> {
        let ts = self.next_ts();
        let out = self
            .store
            .execute_command(&self.run_id, Some(key), ts, cmd)?;
        self.current_state = out.state;
        Ok(())
    }

    fn settle(
        &mut self,
        budget_unit: &str,
        res_id: &str,
        reserved: u64,
        actual: u64,
        note: &str,
    ) -> Result<(u64, bool, Option<String>), SwarmError> {
        let ts_ref = &mut self.ts;
        let mut next_ts = || {
            *ts_ref += 50;
            *ts_ref
        };
        settle_or_mark_unknown(
            &mut self.store,
            &self.run_id,
            res_id,
            budget_unit,
            reserved,
            actual,
            note,
            &mut next_ts,
            &mut self.current_state,
        )
    }

    fn finalize_report(
        &mut self,
        ok_when_verified: bool,
        final_head: String,
        post_merge_passed: bool,
        rolled_back: bool,
        workers: Vec<WorkerOutcomeSummary>,
    ) -> Result<SwarmDemoReport, SwarmError> {
        let ts = self.next_ts();
        self.store.save_checkpoint(&self.run_id, ts)?;
        self.store.checkpoint_wal()?;
        let verify = self.store.replay_verify(&self.run_id)?;
        let acct = &verify.budgets[0];
        Ok(SwarmDemoReport {
            ok: verify.ok && ok_when_verified,
            run_id: self.run_id.clone(),
            pre_swarm_head: self.pre_swarm_head.clone(),
            final_head,
            post_merge_passed,
            rolled_back,
            user_wip_intact: true,
            user_untracked_intact: true,
            workers,
            budget_unit: acct.unit.clone(),
            initial_budget: acct.initial,
            available_budget: acct.available,
            settled_budget: acct.settled,
            reserved_budget: acct.reserved,
        })
    }
}

/// Execute a single concurrent wave of isolated worktree workers against `repo_dir`,
/// enforcing ownership, baseline-drift detection, post-merge verification, and safe targeted rollback.
#[allow(clippy::too_many_arguments)]
pub fn run_swarm_wave(
    repo_dir: &Path,
    patch_dir: &Path,
    db_path: &Path,
    initial_budget: u64,
    budget_unit: &str,
    workers: &[WorkerSpec],
    post_merge_tests: &[String],
    inject_before_merge: Option<&dyn Fn(&Path)>,
) -> Result<SwarmDemoReport, SwarmError> {
    let ctx = WaveRunCtx {
        repo_dir,
        patch_dir,
        initial_budget,
        budget_unit,
        workers,
        post_merge_tests,
    };
    wave_exec::validate_wave_inputs(&ctx)?;
    let mut state = wave_exec::init_wave_state(&ctx, db_path)?;
    if let Some(rejected) = wave_exec::check_wave_admission(&ctx, &mut state)? {
        return Ok(rejected);
    }
    wave_exec::reserve_all_workers(&ctx, &mut state)?;

    let cfg = BenchConfig::default();
    let (prepared, is_overrun) = wave_exec::dispatch_wave_workers(&ctx, &mut state, &cfg)?;
    if is_overrun {
        return wave_exec::handle_wave_overrun(&ctx, &mut state, &prepared);
    }

    // Optional fault/drift injection right before merging.
    if let Some(hook) = inject_before_merge {
        hook(repo_dir);
    }

    let mut merge = wave_merge::apply_prepared_workers(&ctx, &mut state, &prepared)?;
    let (post_merge_passed, rolled_back) =
        wave_merge::run_post_merge_phase(&ctx, &mut state, &mut merge, &cfg)?;

    let final_head = head_commit(repo_dir)?;
    merge.summaries.sort_by(|a, b| a.task_id.cmp(&b.task_id));
    let ok_when_verified = !rolled_back && !merge.any_failed_or_blocked && post_merge_passed;
    state.finalize_report(
        ok_when_verified,
        final_head,
        post_merge_passed,
        rolled_back,
        merge.summaries,
    )
}

fn setup_demo_repo(repo: &Path, wip_expected: &str, note_expected: &str) -> Result<(), SwarmError> {
    fs::create_dir_all(repo.join("src"))?;
    fs::create_dir_all(repo.join("test"))?;
    init_temp_git_repo(repo)?;

    fs::write(
        repo.join("src/alpha.mjs"),
        "export function alpha(x) { return x - 1 }\n",
    )?;
    fs::write(
        repo.join("src/beta.mjs"),
        "export function beta(x) { return x + 1 }\n",
    )?;
    fs::write(
        repo.join("src/user_wip.mjs"),
        "export const wip = 'committed'\n",
    )?;
    fs::write(
        repo.join("test/alpha.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\ntest('alpha doubles', () => assert.equal(alpha(4), 8))\n",
    )?;
    fs::write(
        repo.join("test/beta.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { beta } from '../src/beta.mjs'\ntest('beta triples', () => assert.equal(beta(4), 12))\n",
    )?;
    fs::write(
        repo.join("test/integration.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\nimport { beta } from '../src/beta.mjs'\ntest('alpha + beta', () => assert.equal(alpha(4) + beta(4), 20))\n",
    )?;
    let _ = commit_all(repo, "chore: initial multi-worker demo repo")?;

    // Uncommitted tracked user edit + untracked user note (must remain byte-for-byte intact!).
    fs::write(repo.join("src/user_wip.mjs"), wip_expected)?;
    fs::write(repo.join("USER_NOTES.txt"), note_expected)?;
    Ok(())
}

fn demo_workers() -> Vec<WorkerSpec> {
    vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "worker-alpha".into(),
                title: "Fix alpha()".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/alpha.mjs".into()]),
                budget_unit: "demo_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/alpha.mjs".into(),
                "export function alpha(x) { return x * 2 }\n".into(),
            )],
            unit_tests: vec!["test/alpha.test.mjs".into()],
            actual_cost: 11,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "worker-beta".into(),
                title: "Fix beta()".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/beta.mjs".into()]),
                budget_unit: "demo_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/beta.mjs".into(),
                "export function beta(x) { return x * 3 }\n".into(),
            )],
            unit_tests: vec!["test/beta.test.mjs".into()],
            actual_cost: 13,
        },
    ]
}

/// Self-contained 2-worker concurrent delivery demo with uncommitted tracked & untracked user files.
pub fn run_concurrent_demo(db_path: &Path) -> Result<SwarmDemoReport, SwarmError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let sandbox = TempDir::new()?;
    let repo = sandbox.path().join("repo");
    let wip_expected = "export const wip = 'user-unsaved-edit'\n";
    let note_expected = "user notes must never be lost\n";
    setup_demo_repo(&repo, wip_expected, note_expected)?;

    let workers = demo_workers();
    let patch_dir = sandbox.path().join("patches");
    let mut report = run_swarm_wave(
        &repo,
        &patch_dir,
        db_path,
        100,
        "demo_logical_units",
        &workers,
        &[
            "test/alpha.test.mjs".into(),
            "test/beta.test.mjs".into(),
            "test/integration.test.mjs".into(),
        ],
        None,
    )?;

    report.user_wip_intact = fs::read_to_string(repo.join("src/user_wip.mjs"))? == wip_expected;
    report.user_untracked_intact =
        fs::read_to_string(repo.join("USER_NOTES.txt"))? == note_expected;
    report.ok = report.ok && report.user_wip_intact && report.user_untracked_intact;
    Ok(report)
}

pub(crate) fn run_repo_tests(
    repo_dir: &Path,
    test_files: &[String],
    cfg: &BenchConfig,
) -> Result<RunOutcome, SwarmError> {
    let all_files = axon_bench::sandbox::node_inputs(repo_dir)?;
    let test_ci: BTreeSet<String> = test_files.iter().map(|t| norm_ci(t)).collect();
    let mut code = std::collections::BTreeMap::new();
    let mut tests = std::collections::BTreeMap::new();
    for (rel, content) in all_files {
        if test_ci.contains(&norm_ci(&rel)) {
            tests.insert(rel, content);
        } else {
            code.insert(rel, content);
        }
    }
    for rel in test_files {
        if !tests.keys().any(|k| norm_ci(k) == norm_ci(rel)) {
            return Err(SwarmError::Invariant(format!(
                "missing protected sandbox test {rel}"
            )));
        }
    }
    Ok(run_task_variant(&code, &tests, cfg))
}
