//! Verification-evidence contradiction and post-merge error regression tests.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

use axon_bench::{BenchConfig, RunOutcome};
use axon_core::{DeliveryStatus, MergeStatus};
use axon_store::SqliteStore;
use axon_swarm::{
    DagTaskSpec, DagWorkerStatus, SwarmControl, SwarmDagReport, SwarmError, WorkerSpec,
    run_controlled_dag,
};
use tempfile::TempDir;

const UP_BASE: &str = "up-base\n";
const UP_UPDATED: &str = "up-updated\n";
const DOWN_BASE: &str = "down-base\n";
const DOWN_UPDATED: &str = "down-updated\n";

fn git(dir: &Path, args: &[&str]) -> String {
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
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.name", "AXON Evidence Test"],
        &["config", "user.email", "evidence@example.invalid"],
        &["config", "core.autocrlf", "false"],
    ] {
        git(dir, args);
    }
    fs::write(dir.join("src/up.txt"), UP_BASE).unwrap();
    fs::write(dir.join("src/down.txt"), DOWN_BASE).unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "init evidence repo"]);
    git(dir, &["rev-parse", "HEAD"])
}

fn worker(
    id: &str,
    dep: Option<&str>,
    file: &str,
    body: &str,
    test: &str,
    cost: u64,
) -> WorkerSpec {
    WorkerSpec {
        task: DagTaskSpec {
            task_id: id.into(),
            title: id.into(),
            depends_on: dep.into_iter().map(Into::into).collect(),
            owned_files: BTreeSet::from([file.into()]),
            budget_unit: "units".into(),
            reserve_amount: 20,
        },
        edits: vec![(file.into(), body.into())],
        unit_tests: vec![test.into()],
        actual_cost: cost,
    }
}

fn two_wave_workers() -> Vec<WorkerSpec> {
    vec![
        worker("w-up", None, "src/up.txt", UP_UPDATED, "test/up.test", 5),
        worker(
            "w-down",
            Some("w-up"),
            "src/down.txt",
            DOWN_UPDATED,
            "test/down.test",
            6,
        ),
    ]
}

fn passing_outcome() -> RunOutcome {
    RunOutcome {
        passed: true,
        exit_code: Some(0),
        tests_run: 2,
        tests_passed: 2,
        tests_failed: 0,
        ..RunOutcome::default()
    }
}

fn contradictory_outcomes() -> [(&'static str, RunOutcome); 8] {
    let ok = passing_outcome();
    [
        (
            "zero_tests_run",
            RunOutcome {
                tests_run: 0,
                tests_passed: 0,
                ..ok.clone()
            },
        ),
        (
            "nonzero_exit_code",
            RunOutcome {
                exit_code: Some(1),
                ..ok.clone()
            },
        ),
        (
            "missing_exit_code",
            RunOutcome {
                exit_code: None,
                ..ok.clone()
            },
        ),
        (
            "nonzero_tests_failed",
            RunOutcome {
                tests_passed: 1,
                tests_failed: 1,
                ..ok.clone()
            },
        ),
        (
            "passed_less_than_run",
            RunOutcome {
                tests_passed: 1,
                ..ok.clone()
            },
        ),
        (
            "passed_greater_than_run",
            RunOutcome {
                tests_passed: 3,
                ..ok.clone()
            },
        ),
        (
            "nonzero_tests_cancelled",
            RunOutcome {
                tests_cancelled: 1,
                ..ok.clone()
            },
        ),
        (
            "nonzero_tests_todo",
            RunOutcome {
                tests_todo: 1,
                ..ok
            },
        ),
    ]
}

enum MockReply {
    Outcome(RunOutcome),
    Err(String),
}

struct MockControl {
    pre_merge: MockReply,
    post_merge: MockReply,
    stages: Mutex<Vec<String>>,
}

impl SwarmControl for MockControl {
    fn verify(
        &self,
        stage: &str,
        _repo: &Path,
        _tests: &[String],
        _cfg: &BenchConfig,
    ) -> Result<RunOutcome, SwarmError> {
        self.stages.lock().unwrap().push(stage.to_owned());
        let reply = if stage == "post-merge" {
            &self.post_merge
        } else {
            &self.pre_merge
        };
        match reply {
            MockReply::Outcome(outcome) => Ok(outcome.clone()),
            MockReply::Err(msg) => Err(SwarmError::Invariant(msg.clone())),
        }
    }
}

struct CaseRun {
    _tmp: TempDir,
    repo: PathBuf,
    db: PathBuf,
    base_head: String,
    report: SwarmDagReport,
    stages: Vec<String>,
}

impl CaseRun {
    fn run(case: &str, pre_merge: MockReply, post_merge: MockReply) -> Self {
        let tmp = TempDir::new().unwrap();
        let repo = tmp.path().join("repo");
        let base_head = init_repo(&repo);
        let db = tmp.path().join("dag.db");
        let control = MockControl {
            pre_merge,
            post_merge,
            stages: Mutex::default(),
        };
        let report = run_controlled_dag(
            &repo,
            &tmp.path().join("patches"),
            &db,
            100,
            "units",
            &two_wave_workers(),
            &["test/joint.test".into()],
            None,
            None,
            &control,
        )
        .unwrap_or_else(|e| panic!("case={case} returned Err instead of report: {e}"));
        let stages = control.stages.lock().unwrap().clone();
        Self {
            _tmp: tmp,
            repo,
            db,
            base_head,
            report,
            stages,
        }
    }

    fn assert_repo(&self, case: &str, head: &str, up: &str, down: &str) {
        assert_eq!(self.report.final_head, head, "case={case}");
        assert_eq!(git(&self.repo, &["rev-parse", "HEAD"]), head, "case={case}");
        assert_eq!(
            fs::read_to_string(self.repo.join("src/up.txt")).unwrap(),
            up,
            "case={case}"
        );
        assert_eq!(
            fs::read_to_string(self.repo.join("src/down.txt")).unwrap(),
            down,
            "case={case}"
        );
    }

    fn assert_ledger(&self, case: &str, expect_delivered: bool) {
        let rv = SqliteStore::open_read_only(&self.db)
            .unwrap()
            .replay_verify(&self.report.run_id)
            .unwrap();
        assert!(rv.ok, "case={case}");
        assert!(
            rv.tasks
                .iter()
                .all(|t| (t.delivery_status == "delivered") == expect_delivered),
            "case={case} tasks={:?}",
            rv.tasks
        );
    }

    fn assert_failed_upstream(&self, case: &str, post_merge_failed: bool) {
        assert!(!self.report.ok, "case={case} report={:?}", self.report);
        assert_eq!(self.report.rolled_back, post_merge_failed, "case={case}");
        assert!(self.report.replay_ok, "case={case}");
        self.assert_repo(case, &self.base_head, UP_BASE, DOWN_BASE);
        assert_eq!(self.report.waves.len(), 2, "case={case}");
        assert_eq!(
            self.report.waves[0].rolled_back, post_merge_failed,
            "case={case}"
        );

        let up = &self.report.waves[0].workers[0];
        assert_eq!(up.task_id, "w-up", "case={case}");
        if post_merge_failed {
            assert_eq!(
                self.report.waves[0].post_merge_passed,
                Some(false),
                "case={case}"
            );
            assert_eq!(up.status, DagWorkerStatus::RolledBack, "case={case}");
            assert_eq!(up.merge_status, MergeStatus::RolledBack, "case={case}");
            assert_eq!(
                up.delivery_status,
                DeliveryStatus::RolledBack,
                "case={case}"
            );
        } else {
            assert!(
                self.report.waves[0].post_merge_passed.is_none(),
                "case={case}"
            );
            assert_eq!(up.status, DagWorkerStatus::Failed, "case={case}");
            assert_eq!(up.merge_status, MergeStatus::NotApplicable, "case={case}");
            assert_ne!(up.delivery_status, DeliveryStatus::Delivered, "case={case}");
        }

        let down = &self.report.waves[1].workers[0];
        assert_eq!(down.task_id, "w-down", "case={case}");
        assert_eq!(
            down.status,
            DagWorkerStatus::SkippedUpstreamFailed,
            "case={case}"
        );
        assert_ne!(
            down.delivery_status,
            DeliveryStatus::Delivered,
            "case={case}"
        );

        let ran = |s: &str| self.stages.iter().any(|x| x == s);
        assert!(ran("w-up"), "case={case} stages={:?}", self.stages);
        assert_eq!(
            ran("post-merge"),
            post_merge_failed,
            "case={case} stages={:?}",
            self.stages
        );
        assert!(!ran("w-down"), "case={case} stages={:?}", self.stages);
        self.assert_ledger(case, false);
    }
}

#[test]
fn pre_merge_contradictory_pass_fails_without_merging_or_running_downstream() {
    for (case, bad) in contradictory_outcomes() {
        let run = CaseRun::run(
            case,
            MockReply::Outcome(bad),
            MockReply::Outcome(passing_outcome()),
        );
        run.assert_failed_upstream(case, false);
    }
}

#[test]
fn post_merge_contradictory_pass_rolls_back_and_skips_downstream() {
    for (case, bad) in contradictory_outcomes() {
        let run = CaseRun::run(
            case,
            MockReply::Outcome(passing_outcome()),
            MockReply::Outcome(bad),
        );
        run.assert_failed_upstream(case, true);
    }
}

#[test]
fn post_merge_verify_error_returns_rolled_back_report_and_skips_downstream() {
    let err_msg = "post-merge verifier unavailable";
    let run = CaseRun::run(
        "post_merge_verify_error",
        MockReply::Outcome(passing_outcome()),
        MockReply::Err(err_msg.into()),
    );
    run.assert_failed_upstream("post_merge_verify_error", true);
    let diag = run.report.waves[0].workers[0]
        .diagnostic
        .as_deref()
        .unwrap_or_default();
    assert!(
        diag.contains(err_msg),
        "expected error preserved in diagnostic, got: {diag:?}"
    );
}

#[test]
fn consistent_passing_evidence_delivers_all_waves() {
    let cases = [
        ("all_passed", passing_outcome()),
        // Cargo CLI lists `ignored` separately without counting them in `tests_run`.
        (
            "with_ignored_tests",
            RunOutcome {
                tests_skipped: 3,
                ..passing_outcome()
            },
        ),
    ];
    for (case, outcome) in cases {
        let run = CaseRun::run(
            case,
            MockReply::Outcome(outcome.clone()),
            MockReply::Outcome(outcome),
        );
        assert!(run.report.ok, "case={case} report={:?}", run.report);
        assert!(!run.report.rolled_back, "case={case}");
        assert!(run.report.replay_ok, "case={case}");
        assert_eq!(run.report.waves.len(), 2, "case={case}");
        assert_ne!(run.report.final_head, run.base_head, "case={case}");
        run.assert_repo(case, &run.report.final_head, UP_UPDATED, DOWN_UPDATED);

        for (wave_idx, expected_id) in [(0, "w-up"), (1, "w-down")] {
            assert_eq!(
                run.report.waves[wave_idx].post_merge_passed,
                Some(true),
                "case={case}"
            );
            assert!(!run.report.waves[wave_idx].rolled_back, "case={case}");
            let worker = &run.report.waves[wave_idx].workers[0];
            assert_eq!(worker.task_id, expected_id, "case={case}");
            assert_eq!(worker.status, DagWorkerStatus::Delivered, "case={case}");
            assert_eq!(worker.merge_status, MergeStatus::Applied, "case={case}");
            assert_eq!(
                worker.delivery_status,
                DeliveryStatus::Delivered,
                "case={case}"
            );
        }

        for stage in ["w-up", "w-down", "post-merge"] {
            assert!(
                run.stages.iter().any(|s| s == stage),
                "case={case} stages={:?}",
                run.stages
            );
        }
        run.assert_ledger(case, true);
    }
}
