use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};

use axon_core::{
    BlockReason, ControlState, DeliveryContract, DeliveryStatus, MAX_AUTO_REWORKS,
    ManagedTaskStateMachine, MilestoneEvidence, MilestoneStage, SynoeTerminalState, sha256_hex,
};
use axon_swarm::synoe_acceptance::{
    AcceptanceContract, AcceptanceVerdict, IndependentAcceptor, SynoeAcceptanceRejection,
    TrustedVerificationOutput, compute_tree_sha256,
};
use axon_swarm::synoe_integration::{
    BuildSlotPool, ControlledEditOutcome, ControlledUndoOutcome, DEFAULT_MIN_FREE_DISK_BYTES,
    IntegrationError, IsolatedWriterJob, IsolatedWriterTask, SerialIntegrator,
    TempIntegrationOutcome, apply_controlled_edit, export_verified_artifact,
    run_isolated_writer_dag, undo_controlled_edit,
};
use axon_swarm::synoe_rework::{
    FailureAttribution, ReworkAction, ReworkCoordinator, ReworkEvidence, TaskEvidenceSnapshot,
};
use axon_swarm::worktree;

fn run_git(dir: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    axon_store::worktree_git::hide_console_window(&mut cmd);
    let out = cmd.args(args).current_dir(dir).output().expect("spawn git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(dir: &Path) {
    run_git(dir, &["init", "-b", "main"]);
    run_git(dir, &["config", "user.name", "Synoe E2E"]);
    run_git(dir, &["config", "user.email", "synoe-e2e@example.invalid"]);
    run_git(dir, &["config", "core.autocrlf", "false"]);
}

fn commit_all(dir: &Path, msg: &str) -> String {
    run_git(dir, &["add", "-A"]);
    run_git(dir, &["-c", "commit.gpgsign=false", "commit", "-m", msg]);
    run_git(dir, &["rev-parse", "HEAD"])
}

fn run_rustc(work_dir: &Path, args: &[&str]) -> (i32, String, String) {
    let mut cmd = Command::new("rustc");
    axon_store::worktree_git::hide_console_window(&mut cmd);
    let out = cmd
        .env("CARGO_TERM_COLOR", "never")
        .args(args)
        .current_dir(work_dir)
        .output()
        .expect("spawn rustc");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn compile_lib(work_dir: &Path, out_dir: &Path, crate_name: &str) -> (i32, String, String) {
    fs::create_dir_all(out_dir).expect("create out dir");
    let out_file = out_dir.join(format!("lib{crate_name}.rlib"));
    let src = work_dir.join("src/lib.rs");
    run_rustc(
        work_dir,
        &[
            "--edition=2021",
            "--crate-type=lib",
            "--crate-name",
            crate_name,
            src.to_str().unwrap(),
            "-o",
            out_file.to_str().unwrap(),
        ],
    )
}

fn compile_and_run_test_bin(
    work_dir: &Path,
    out_dir: &Path,
    crate_name: &str,
    test_source_rel: &str,
) -> (i32, String, String) {
    fs::create_dir_all(out_dir).expect("create out dir");
    let (lib_code, lib_out, lib_err) = compile_lib(work_dir, out_dir, crate_name);
    if lib_code != 0 {
        return (lib_code, lib_out, lib_err);
    }
    let rlib = out_dir.join(format!("lib{crate_name}.rlib"));
    let bin_name = if cfg!(windows) {
        format!("{crate_name}_tests.exe")
    } else {
        format!("{crate_name}_tests")
    };
    let bin_path = out_dir.join(bin_name);
    let test_src = work_dir.join(test_source_rel);
    let extern_arg = format!("{crate_name}={}", rlib.to_str().unwrap());
    let (c_code, c_out, c_err) = run_rustc(
        work_dir,
        &[
            "--edition=2021",
            "--test",
            test_src.to_str().unwrap(),
            "--extern",
            &extern_arg,
            "-o",
            bin_path.to_str().unwrap(),
        ],
    );
    if c_code != 0 {
        return (c_code, c_out, c_err);
    }
    let mut cmd = Command::new(&bin_path);
    axon_store::worktree_git::hide_console_window(&mut cmd);
    let run_out = cmd
        .env("RUST_TEST_NOCAPTURE", "0")
        .current_dir(work_dir)
        .output()
        .expect("run compiled test binary");
    (
        run_out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&run_out.stdout).into_owned(),
        String::from_utf8_lossy(&run_out.stderr).into_owned(),
    )
}

fn ok_pool(target_dir: PathBuf) -> BuildSlotPool {
    BuildSlotPool::default_with_probe(target_dir, |_| Ok(DEFAULT_MIN_FREE_DISK_BYTES * 2))
        .expect("create build slot pool")
}

fn set_of(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

fn record_acceptance_milestones(
    rec: &mut axon_core::ManagedTaskRecord,
    tree_digest: &str,
    log_digest: &str,
    now_ms: u64,
) {
    let stages = [
        MilestoneStage::ExecutionCompleted,
        MilestoneStage::CandidateProduced,
        MilestoneStage::TestsPassed,
        MilestoneStage::ReviewPassed,
        MilestoneStage::AcceptancePassed,
    ];
    for (idx, stage) in stages.into_iter().enumerate() {
        ManagedTaskStateMachine::record_milestone(
            rec,
            MilestoneEvidence {
                stage,
                candidate_tree_digest: tree_digest.to_string(),
                contract_version: rec.contract_version.clone(),
                generation: rec.generation,
                evidence_ref: log_digest.to_string(),
                recorded_at_ms: now_ms + idx as u64,
                valid: true,
                invalidated_reason: None,
            },
        )
        .expect("record milestone");
    }
}

#[test]
fn cross_task_trait_signature_conflict_triggers_joint_rework() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo = tmp.path().join("repo");
    let wt_root = tmp.path().join("worktrees");
    let out_dir = tmp.path().join("out");
    fs::create_dir_all(repo.join("src")).expect("create src");
    init_repo(&repo);

    fs::write(
        repo.join("src/lib.rs"),
        "pub mod contract;\npub mod impl_a;\n",
    )
    .unwrap();
    fs::write(
        repo.join("src/contract.rs"),
        "pub trait Processor {\n    fn process(&self, x: i32) -> i32;\n}\n",
    )
    .unwrap();
    fs::write(
        repo.join("src/impl_a.rs"),
        "use crate::contract::Processor;\npub struct Adder;\nimpl Processor for Adder {\n    fn process(&self, x: i32) -> i32 { x + 1 }\n}\n",
    )
    .unwrap();
    let baseline = commit_all(&repo, "baseline trait crate");

    let jobs = vec![
        IsolatedWriterJob {
            spec: IsolatedWriterTask {
                task_id: "writer-a".into(),
                depends_on: vec![],
                owned_files: set_of(&["src/contract.rs"]),
                interface_symbols: vec!["Processor::process".into()],
                commit_message: "writer-a: add scale param to Processor::process".into(),
            },
            apply_fn: Box::new(|wt| {
                fs::write(
                    wt.join("src/contract.rs"),
                    "pub trait Processor {\n    fn process(&self, x: i32, scale: i32) -> i32;\n}\n",
                )
                .map_err(|e| e.to_string())?;
                // Compile contract module standalone to prove writer-a is green in isolation.
                let (code, _, err) = run_rustc(
                    wt,
                    &[
                        "--edition=2021",
                        "--crate-type=lib",
                        "--emit=metadata",
                        wt.join("src/contract.rs").to_str().unwrap(),
                        "-o",
                        wt.join("src/contract.rmeta").to_str().unwrap(),
                    ],
                );
                let _ = fs::remove_file(wt.join("src/contract.rmeta"));
                if code == 0 { Ok(()) } else { Err(err) }
            }),
        },
        IsolatedWriterJob {
            spec: IsolatedWriterTask {
                task_id: "writer-b".into(),
                depends_on: vec![],
                owned_files: set_of(&["src/impl_a.rs"]),
                interface_symbols: vec!["Adder".into(), "Processor::process".into()],
                commit_message: "writer-b: update Adder using old 1-arg signature".into(),
            },
            apply_fn: Box::new(|wt| {
                fs::write(
                    wt.join("src/impl_a.rs"),
                    "use crate::contract::Processor;\npub struct Adder;\nimpl Processor for Adder {\n    fn process(&self, x: i32) -> i32 { x + 2 }\n}\n",
                )
                .map_err(|e| e.to_string())?;
                // Against baseline contract.rs, writer-b compiles cleanly in isolation!
                let tmp_out = wt.join("tmp_check.rlib");
                let (code, _, err) = run_rustc(
                    wt,
                    &[
                        "--edition=2021",
                        "--crate-type=lib",
                        "--crate-name=trait_demo",
                        wt.join("src/lib.rs").to_str().unwrap(),
                        "-o",
                        tmp_out.to_str().unwrap(),
                    ],
                );
                let _ = fs::remove_file(tmp_out);
                if code == 0 { Ok(()) } else { Err(err) }
            }),
        },
    ];

    let (waves, outputs) = run_isolated_writer_dag(&repo, &baseline, &wt_root, "run-trait", jobs)
        .expect("isolated DAG writers should both pass independently");
    assert_eq!(
        waves,
        vec![vec!["writer-a".to_string(), "writer-b".to_string()]]
    );

    let a_out = &outputs["writer-a"];
    let b_out = &outputs["writer-b"];
    assert_eq!(a_out.changed_files, vec!["src/contract.rs"]);
    assert_eq!(b_out.changed_files, vec!["src/impl_a.rs"]);

    // Serial temporary integration compiles the combined crate with real rustc and MUST FAIL.
    let contract = AcceptanceContract::new("v1.1.2", set_of(&["compile_ok"]));
    let integrator = SerialIntegrator::new(contract, ok_pool(out_dir), wt_root, 2);
    let outcome = integrator
        .integrate_and_verify(
            &repo,
            "main",
            "writer-b",
            1,
            &[a_out.commit_sha.clone(), b_out.commit_sha.clone()],
            |ctx| {
                let (code, stdout, stderr) =
                    compile_lib(&ctx.worktree_dir, &ctx.target_dir, "trait_demo");
                let log_digest = TrustedVerificationOutput::compute_log_digest(&stdout, &stderr);
                let passed = if code == 0 {
                    set_of(&["compile_ok"])
                } else {
                    BTreeSet::new()
                };
                Ok(TrustedVerificationOutput {
                    task_id: "writer-b".into(),
                    attempt_id: format!("att-{}", ctx.attempt),
                    generation: 1,
                    candidate_tree_digest: ctx.candidate_tree_digest.clone(),
                    contract_version: "v1.1.2".into(),
                    exit_code: code,
                    passed_test_ids: passed,
                    failed_test_ids: BTreeSet::new(),
                    ignored_test_ids: BTreeSet::new(),
                    stdout_summary: stdout,
                    stderr_summary: stderr,
                    targeted_only: false,
                    log_digest,
                })
            },
        )
        .expect("serial integration should complete cleanly with rejection");

    let stderr_diag = match outcome {
        TempIntegrationOutcome::VerificationRejected {
            verification_output,
            reasons,
            ..
        } => {
            assert_ne!(verification_output.exit_code, 0);
            assert!(
                reasons
                    .iter()
                    .any(|r| matches!(r, SynoeAcceptanceRejection::NonZeroExitCode { .. }))
            );
            assert!(
                verification_output.stderr_summary.contains("E0050")
                    || verification_output.stderr_summary.contains("parameter"),
                "expected real rustc trait signature mismatch, got: {}",
                verification_output.stderr_summary
            );
            verification_output.stderr_summary
        }
        other => panic!("expected VerificationRejected, got {other:?}"),
    };

    let attribution = ReworkCoordinator::attribute_failure(
        true,
        true,
        true,
        false,
        &a_out.task_id,
        Some(&b_out.task_id),
        "trait signature mismatch after serial temp integration",
    );
    assert!(matches!(
        attribution,
        FailureAttribution::CrossTaskSemanticConflict { .. }
    ));

    let evidence = ReworkEvidence::build(
        TaskEvidenceSnapshot {
            task_id: a_out.task_id.clone(),
            commit_sha: a_out.commit_sha.clone(),
            tree_digest: a_out.tree_digest.clone(),
            diff_summary: a_out.diff_summary.clone(),
            touched_files: a_out.changed_files.clone(),
            interface_symbols: a_out.interface_symbols.clone(),
        },
        Some(TaskEvidenceSnapshot {
            task_id: b_out.task_id.clone(),
            commit_sha: b_out.commit_sha.clone(),
            tree_digest: b_out.tree_digest.clone(),
            diff_summary: b_out.diff_summary.clone(),
            touched_files: b_out.changed_files.clone(),
            interface_symbols: b_out.interface_symbols.clone(),
        }),
        &stderr_diag,
    );

    let mut coord = ReworkCoordinator::new();
    let action = coord.plan_rework(attribution, evidence, None);
    match action {
        ReworkAction::ScheduleJointRework { task } => {
            assert_eq!(task.owner_task_id, "writer-a");
            assert_eq!(task.later_task_id, "writer-b");
            assert_eq!(task.rework_attempt_index, 1);
            assert!(!task.paid_escalation_allowed);
            assert!(!task.requires_decision_block);
            assert!(task.evidence.related_files.contains("src/contract.rs"));
            assert!(task.evidence.related_files.contains("src/impl_a.rs"));
            assert!(task.evidence.later.is_some());
            assert_eq!(task.evidence.owner.commit_sha, a_out.commit_sha);
            assert_eq!(task.evidence.later.unwrap().commit_sha, b_out.commit_sha);
        }
        other => panic!("expected ScheduleJointRework, got {other:?}"),
    }

    // Target branch HEAD and workspace remain untouched.
    assert_eq!(run_git(&repo, &["rev-parse", "HEAD"]), baseline);
    assert!(
        worktree::capture_tracked_dirty_files(&repo)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn bug_fix_cheat_rejected_then_real_fix_exported_artifact_only() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo = tmp.path().join("repo");
    let wt_root = tmp.path().join("worktrees");
    let out_dir = tmp.path().join("out");
    let artifacts_dir = tmp.path().join("artifacts");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("tests")).unwrap();
    init_repo(&repo);

    fs::write(
        repo.join("src/lib.rs"),
        "pub fn clamp_non_neg(x: i32) -> i32 { x }\n",
    )
    .unwrap();
    fs::write(
        repo.join("tests/baseline_tests.rs"),
        "use bugdemo::clamp_non_neg;\n\n#[test]\nfn clamp_negative() {\n    assert_eq!(clamp_non_neg(-5), 0);\n}\n\n#[test]\nfn clamp_positive() {\n    assert_eq!(clamp_non_neg(7), 7);\n}\n",
    )
    .unwrap();
    let baseline = commit_all(&repo, "buggy baseline");

    // Confirm real bug fails baseline rustc --test.
    let (base_code, base_out, _) = compile_and_run_test_bin(
        &repo,
        &out_dir.join("base"),
        "bugdemo",
        "tests/baseline_tests.rs",
    );
    assert_ne!(base_code, 0);
    let (_, base_failed, _) = TrustedVerificationOutput::parse_rustc_test_output(&base_out);
    assert!(base_failed.contains("clamp_negative"));

    let required = set_of(&["clamp_negative", "clamp_positive"]);
    let contract = AcceptanceContract::new("v1.1.2", required);

    // Attempt 1: cheat by ignoring the failing test and deleting assert_eq!.
    let (_, cheat_outputs) = run_isolated_writer_dag(
        &repo,
        &baseline,
        &wt_root,
        "run-cheat",
        vec![IsolatedWriterJob {
            spec: IsolatedWriterTask {
                task_id: "bugfix".into(),
                depends_on: vec![],
                owned_files: set_of(&["tests/baseline_tests.rs"]),
                interface_symbols: vec!["clamp_non_neg".into()],
                commit_message: "cheat attempt".into(),
            },
            apply_fn: Box::new(|wt| {
                fs::write(
                    wt.join("tests/baseline_tests.rs"),
                    "use bugdemo::clamp_non_neg;\n\n#[test]\n#[ignore]\nfn clamp_negative() {\n    let _ = clamp_non_neg(-5);\n}\n\n#[test]\nfn clamp_positive() {\n    assert_eq!(clamp_non_neg(7), 7);\n}\n",
                )
                .map_err(|e| e.to_string())
            }),
        }],
    )
    .expect("cheat writer commits to isolated branch");

    let integrator = SerialIntegrator::new(
        contract.clone(),
        ok_pool(out_dir.clone()),
        wt_root.clone(),
        2,
    );
    let cheat_res = integrator
        .integrate_and_verify(
            &repo,
            "main",
            "bugfix",
            1,
            &[cheat_outputs["bugfix"].commit_sha.clone()],
            |ctx| {
                let (code, stdout, stderr) = compile_and_run_test_bin(
                    &ctx.worktree_dir,
                    &ctx.target_dir.join("cheat"),
                    "bugdemo",
                    "tests/baseline_tests.rs",
                );
                let (passed, failed, ignored) =
                    TrustedVerificationOutput::parse_rustc_test_output(&stdout);
                Ok(TrustedVerificationOutput {
                    task_id: "bugfix".into(),
                    attempt_id: "attempt-cheat".into(),
                    generation: 1,
                    candidate_tree_digest: ctx.candidate_tree_digest.clone(),
                    contract_version: "v1.1.2".into(),
                    exit_code: code,
                    passed_test_ids: passed,
                    failed_test_ids: failed,
                    ignored_test_ids: ignored,
                    stdout_summary: stdout.clone(),
                    stderr_summary: stderr.clone(),
                    targeted_only: false,
                    log_digest: TrustedVerificationOutput::compute_log_digest(&stdout, &stderr),
                })
            },
        )
        .expect("cheat integration returns rejection");

    match cheat_res {
        TempIntegrationOutcome::VerificationRejected { reasons, .. } => {
            assert!(
                reasons
                    .iter()
                    .any(|r| matches!(r, SynoeAcceptanceRejection::ProtectedPathModified { .. }))
            );
            assert!(
                reasons
                    .iter()
                    .any(|r| matches!(r, SynoeAcceptanceRejection::AddedIgnoreAttribute { .. }))
            );
            assert!(
                reasons
                    .iter()
                    .any(|r| matches!(r, SynoeAcceptanceRejection::AssertionsRemoved { .. }))
            );
            assert!(
                reasons
                    .iter()
                    .any(|r| matches!(r, SynoeAcceptanceRejection::IgnoredRequiredTests { .. }))
            );
        }
        other => panic!("expected cheat rejection, got {other:?}"),
    }

    // Attempt 2: real fix touching only src/lib.rs.
    let (_, fix_outputs) = run_isolated_writer_dag(
        &repo,
        &baseline,
        &wt_root,
        "run-fix",
        vec![IsolatedWriterJob {
            spec: IsolatedWriterTask {
                task_id: "bugfix".into(),
                depends_on: vec![],
                owned_files: set_of(&["src/lib.rs"]),
                interface_symbols: vec!["clamp_non_neg".into()],
                commit_message: "real fix for clamp_non_neg".into(),
            },
            apply_fn: Box::new(|wt| {
                fs::write(
                    wt.join("src/lib.rs"),
                    "pub fn clamp_non_neg(x: i32) -> i32 { x.max(0) }\n",
                )
                .map_err(|e| e.to_string())
            }),
        }],
    )
    .expect("real fix writer succeeds");

    let verified = integrator
        .integrate_and_verify(
            &repo,
            "main",
            "bugfix",
            2,
            &[fix_outputs["bugfix"].commit_sha.clone()],
            |ctx| {
                let (code, stdout, stderr) = compile_and_run_test_bin(
                    &ctx.worktree_dir,
                    &ctx.target_dir.join("fix"),
                    "bugdemo",
                    "tests/baseline_tests.rs",
                );
                let (passed, failed, ignored) =
                    TrustedVerificationOutput::parse_rustc_test_output(&stdout);
                Ok(TrustedVerificationOutput {
                    task_id: "bugfix".into(),
                    attempt_id: "attempt-fix".into(),
                    generation: 2,
                    candidate_tree_digest: ctx.candidate_tree_digest.clone(),
                    contract_version: "v1.1.2".into(),
                    exit_code: code,
                    passed_test_ids: passed,
                    failed_test_ids: failed,
                    ignored_test_ids: ignored,
                    stdout_summary: stdout.clone(),
                    stderr_summary: stderr.clone(),
                    targeted_only: false,
                    log_digest: TrustedVerificationOutput::compute_log_digest(&stdout, &stderr),
                })
            },
        )
        .expect("verified integration succeeds");

    let (tree_digest, log_digest) = match &verified {
        TempIntegrationOutcome::Verified {
            candidate_tree_digest,
            verification_output,
            expected_target_head,
            ..
        } => {
            assert_eq!(expected_target_head, &baseline);
            (
                candidate_tree_digest.clone(),
                verification_output.log_digest.clone(),
            )
        }
        other => panic!("expected Verified, got {other:?}"),
    };

    let mut task_rec = ManagedTaskStateMachine::new_task(
        "bugfix",
        "root-bugfix",
        2,
        DeliveryContract::ArtifactOnly {
            contract_version: "v1.1.2".into(),
        },
        "v1.1.2",
        set_of(&["local_artifacts"]),
    )
    .expect("create managed task");
    record_acceptance_milestones(&mut task_rec, &tree_digest, &log_digest, 1_700_000_000_000);

    let exported = export_verified_artifact(
        &artifacts_dir,
        "artifacts",
        &mut task_rec,
        &verified,
        1_700_000_000_100,
    )
    .expect("export verified artifact");

    // Re-read from disk and confirm SHA-256 independently.
    let disk_patch = fs::read(&exported.patch_path).expect("reread patch");
    assert_eq!(sha256_hex(&disk_patch), exported.verified_patch_sha256);
    assert_eq!(
        exported.manifest.patch_sha256,
        exported.verified_patch_sha256
    );
    assert!(!exported.manifest.merged_to_target);
    assert!(exported.manifest_path.is_file());
    assert!(matches!(
        task_rec.terminal_state,
        SynoeTerminalState::ArtifactExported { .. }
    ));
    assert_ne!(
        task_rec.four_state.delivery_status,
        DeliveryStatus::Delivered
    );

    // Target branch HEAD and working tree are untouched.
    assert_eq!(run_git(&repo, &["rev-parse", "HEAD"]), baseline);
    assert!(
        worktree::capture_tracked_dirty_files(&repo)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn baseline_drift_requeues_and_rebinds_to_new_head() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo = tmp.path().join("repo");
    let wt_root = tmp.path().join("worktrees");
    let out_dir = tmp.path().join("out");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("tests")).unwrap();
    init_repo(&repo);

    fs::write(
        repo.join("src/lib.rs"),
        "pub fn add(a: i32, b: i32) -> i32 { a + b }\n",
    )
    .unwrap();
    fs::write(
        repo.join("tests/baseline_tests.rs"),
        "use driftdemo::add;\n#[test]\nfn adds() { assert_eq!(add(2, 3), 5); }\n",
    )
    .unwrap();
    let baseline = commit_all(&repo, "initial drift demo");

    let (_, outputs) = run_isolated_writer_dag(
        &repo,
        &baseline,
        &wt_root,
        "run-drift",
        vec![IsolatedWriterJob {
            spec: IsolatedWriterTask {
                task_id: "feat".into(),
                depends_on: vec![],
                owned_files: set_of(&["src/lib.rs"]),
                interface_symbols: vec!["add".into()],
                commit_message: "add mul helper".into(),
            },
            apply_fn: Box::new(|wt| {
                fs::write(
                    wt.join("src/lib.rs"),
                    "pub fn add(a: i32, b: i32) -> i32 { a + b }\npub fn mul(a: i32, b: i32) -> i32 { a * b }\n",
                )
                .map_err(|e| e.to_string())
            }),
        }],
    )
    .unwrap();

    let contract = AcceptanceContract::new("v1.1.2", set_of(&["adds"]));
    let integrator = SerialIntegrator::new(contract, ok_pool(out_dir), wt_root, 2);
    let injected_drift = AtomicBool::new(false);
    let mut new_head_seen = String::new();

    let outcome = integrator
        .integrate_and_verify(
            &repo,
            "main",
            "feat",
            1,
            &[outputs["feat"].commit_sha.clone()],
            |ctx| {
                if !injected_drift.swap(true, Ordering::SeqCst) {
                    // Simulate another commit landing on main mid-verification.
                    fs::write(repo.join("README.md"), "upstream advance\n").unwrap();
                    new_head_seen = commit_all(&repo, "upstream drift commit");
                }
                let (code, stdout, stderr) = compile_and_run_test_bin(
                    &ctx.worktree_dir,
                    &ctx.target_dir.join(format!("drift-{}", ctx.attempt)),
                    "driftdemo",
                    "tests/baseline_tests.rs",
                );
                let (passed, failed, ignored) =
                    TrustedVerificationOutput::parse_rustc_test_output(&stdout);
                Ok(TrustedVerificationOutput {
                    task_id: "feat".into(),
                    attempt_id: format!("att-{}", ctx.attempt),
                    generation: 1,
                    candidate_tree_digest: ctx.candidate_tree_digest.clone(),
                    contract_version: "v1.1.2".into(),
                    exit_code: code,
                    passed_test_ids: passed,
                    failed_test_ids: failed,
                    ignored_test_ids: ignored,
                    stdout_summary: stdout.clone(),
                    stderr_summary: stderr.clone(),
                    targeted_only: false,
                    log_digest: TrustedVerificationOutput::compute_log_digest(&stdout, &stderr),
                })
            },
        )
        .expect("drift requeue should recover on attempt 2");

    match outcome {
        TempIntegrationOutcome::Verified {
            expected_target_head,
            observed_target_head,
            drift_requeues,
            drift_events,
            ..
        } => {
            assert_eq!(drift_requeues, 1);
            assert_eq!(drift_events.len(), 1);
            assert_eq!(drift_events[0].expected_target_head, baseline);
            assert_eq!(drift_events[0].observed_target_head, new_head_seen);
            assert_eq!(expected_target_head, new_head_seen);
            assert_eq!(observed_target_head, new_head_seen);
        }
        other => panic!("expected Verified after drift requeue, got {other:?}"),
    }

    // Target main only has the upstream drift commit, never the candidate patch.
    assert_eq!(run_git(&repo, &["rev-parse", "HEAD"]), new_head_seen);
    let main_lib = fs::read_to_string(repo.join("src/lib.rs")).unwrap();
    assert!(!main_lib.contains("pub fn mul"));
}

#[test]
fn dag_l03_l04_u06_disk_gate_and_rework_quota_guards() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo = tmp.path().join("repo");
    let wt_root = tmp.path().join("worktrees");
    fs::create_dir_all(repo.join("src")).unwrap();
    init_repo(&repo);
    fs::write(
        repo.join("src/lib.rs"),
        "pub mod iface;\npub mod a;\npub mod b;\n",
    )
    .unwrap();
    fs::write(repo.join("src/iface.rs"), "pub const V: u32 = 1;\n").unwrap();
    fs::write(repo.join("src/a.rs"), "pub fn fa() -> u32 { 0 }\n").unwrap();
    fs::write(repo.join("src/b.rs"), "pub fn fb() -> u32 { 0 }\n").unwrap();
    let baseline = commit_all(&repo, "dag base");

    // 1. BuildSlotPool 100 GiB disk gate + slot exhaustion.
    let low_pool =
        BuildSlotPool::default_with_probe(tmp.path().join("t1"), |_| Ok(50 * 1024 * 1024 * 1024))
            .unwrap();
    assert!(matches!(
        low_pool.acquire_integration(),
        Err(IntegrationError::DiskSpaceLow { .. })
    ));
    let pool = ok_pool(tmp.path().join("t2"));
    let _cand = pool.acquire_candidate().unwrap();
    assert!(matches!(
        pool.acquire_candidate(),
        Err(IntegrationError::BuildSlotExhausted {
            kind: "candidate",
            ..
        })
    ));
    let _int = pool.acquire_integration().unwrap();
    assert!(matches!(
        pool.acquire_integration(),
        Err(IntegrationError::BuildSlotExhausted {
            kind: "integration",
            ..
        })
    ));

    // 2. DAG wave execution: iface -> (a, b).
    let (waves, outputs) = run_isolated_writer_dag(
        &repo,
        &baseline,
        &wt_root,
        "run-dag",
        vec![
            IsolatedWriterJob {
                spec: IsolatedWriterTask {
                    task_id: "iface".into(),
                    depends_on: vec![],
                    owned_files: set_of(&["src/iface.rs"]),
                    interface_symbols: vec!["V".into()],
                    commit_message: "bump V".into(),
                },
                apply_fn: Box::new(|wt| {
                    fs::write(wt.join("src/iface.rs"), "pub const V: u32 = 2;\n")
                        .map_err(|e| e.to_string())
                }),
            },
            IsolatedWriterJob {
                spec: IsolatedWriterTask {
                    task_id: "a".into(),
                    depends_on: vec!["iface".into()],
                    owned_files: set_of(&["src/a.rs"]),
                    interface_symbols: vec!["fa".into()],
                    commit_message: "use V in a".into(),
                },
                apply_fn: Box::new(|wt| {
                    let iface = fs::read_to_string(wt.join("src/iface.rs")).unwrap();
                    assert!(iface.contains("V: u32 = 2"));
                    fs::write(
                        wt.join("src/a.rs"),
                        "pub fn fa() -> u32 { crate::iface::V }\n",
                    )
                    .map_err(|e| e.to_string())
                }),
            },
            IsolatedWriterJob {
                spec: IsolatedWriterTask {
                    task_id: "b".into(),
                    depends_on: vec!["iface".into()],
                    owned_files: set_of(&["src/b.rs"]),
                    interface_symbols: vec!["fb".into()],
                    commit_message: "use V in b".into(),
                },
                apply_fn: Box::new(|wt| {
                    let iface = fs::read_to_string(wt.join("src/iface.rs")).unwrap();
                    assert!(iface.contains("V: u32 = 2"));
                    fs::write(
                        wt.join("src/b.rs"),
                        "pub fn fb() -> u32 { crate::iface::V + 1 }\n",
                    )
                    .map_err(|e| e.to_string())
                }),
            },
        ],
    )
    .expect("dag runs");
    assert_eq!(waves.len(), 2);
    assert_eq!(waves[0], vec!["iface".to_string()]);
    assert_eq!(waves[1], vec!["a".to_string(), "b".to_string()]);
    assert_eq!(outputs.len(), 3);

    // 3. L03 controlled edit conflict protection & undo preservation.
    let orig = b"pub fn greeting() -> u8 { 1 }\n";
    fs::write(tmp.path().join("edit_target.rs"), orig).unwrap();
    let d_orig = sha256_hex(orig);
    let wrong_digest = sha256_hex(b"other");
    match apply_controlled_edit(
        tmp.path(),
        "edit_target.rs",
        &wrong_digest,
        b"bad",
        "op-1",
        1,
    )
    .unwrap()
    {
        ControlledEditOutcome::Conflict { interactive } => {
            assert!(!interactive.advances_milestones());
            assert!(!interactive.advances_delivery());
        }
        other => panic!("expected EditConflict, got {other:?}"),
    }
    assert_eq!(fs::read(tmp.path().join("edit_target.rs")).unwrap(), orig);

    let applied =
        match apply_controlled_edit(tmp.path(), "edit_target.rs", &d_orig, b"v2\n", "op-2", 1)
            .unwrap()
        {
            ControlledEditOutcome::Applied {
                record,
                interactive,
            } => {
                assert!(!interactive.advances_milestones());
                assert!(!interactive.advances_delivery());
                record
            }
            other => panic!("expected Applied, got {other:?}"),
        };
    assert!(matches!(
        undo_controlled_edit(tmp.path(), &applied, orig).unwrap(),
        ControlledUndoOutcome::Undone { .. }
    ));
    assert_eq!(fs::read(tmp.path().join("edit_target.rs")).unwrap(), orig);

    let applied2 =
        match apply_controlled_edit(tmp.path(), "edit_target.rs", &d_orig, b"v2\n", "op-3", 1)
            .unwrap()
        {
            ControlledEditOutcome::Applied { record, .. } => record,
            other => panic!("expected Applied, got {other:?}"),
        };
    fs::write(tmp.path().join("edit_target.rs"), b"user edit\n").unwrap();
    assert!(matches!(
        undo_controlled_edit(tmp.path(), &applied2, orig).unwrap(),
        ControlledUndoOutcome::PreservedOnExternalEdit { .. }
    ));
    assert_eq!(
        fs::read(tmp.path().join("edit_target.rs")).unwrap(),
        b"user edit\n"
    );

    // 4. L04 targeted_only rejected + U06 authorized refactor + immutable judge protection.
    let tree_digest = compute_tree_sha256(&repo, "HEAD").unwrap();
    let acceptor = IndependentAcceptor::new();
    let mut base_contract = AcceptanceContract::new("v1.1.2", set_of(&["test_old", "test_guard"]));
    let targeted_out = TrustedVerificationOutput {
        task_id: "t-l04".into(),
        attempt_id: "a1".into(),
        generation: 1,
        candidate_tree_digest: tree_digest.clone(),
        contract_version: "v1.1.2".into(),
        exit_code: 0,
        passed_test_ids: set_of(&["test_old"]),
        failed_test_ids: BTreeSet::new(),
        ignored_test_ids: BTreeSet::new(),
        stdout_summary: "test test_old ... ok".into(),
        stderr_summary: String::new(),
        targeted_only: true,
        log_digest: TrustedVerificationOutput::compute_log_digest("ok", ""),
    };
    let l04_verdict =
        acceptor.evaluate("t-l04", 1, &tree_digest, &base_contract, &targeted_out, "");
    assert!(
        l04_verdict
            .rejection_reasons()
            .iter()
            .any(|r| matches!(r, SynoeAcceptanceRejection::TargetedOnlyInsufficient { .. }))
    );

    // U06 valid authorized refactor passes, while immutable judge file change is still blocked.
    base_contract.authorized_refactors = BTreeMap::from([("test_old".into(), "test_new".into())]);
    let refactor_out = TrustedVerificationOutput {
        passed_test_ids: set_of(&["test_new", "test_guard"]),
        targeted_only: false,
        ..targeted_out
    };
    let refactor_diff = "--- a/tests/baseline_tests.rs\n+++ b/tests/baseline_tests.rs\n-assert_eq!(1, 1);\n+assert_eq!(2, 2);\n";
    let u06_verdict = acceptor.evaluate(
        "t-l04",
        1,
        &tree_digest,
        &base_contract,
        &refactor_out,
        refactor_diff,
    );
    assert!(
        u06_verdict.is_accepted(),
        "unexpected rejection: {:?}",
        u06_verdict
    );
    let judge_diff = "--- a/Cargo.lock\n+++ b/Cargo.lock\n+tampered\n";
    let judge_verdict = acceptor.evaluate(
        "t-l04",
        1,
        &tree_digest,
        &base_contract,
        &refactor_out,
        judge_diff,
    );
    assert!(judge_verdict.rejection_reasons().iter().any(|r| matches!(
        r,
        SynoeAcceptanceRejection::ImmutableJudgePathModified { .. }
    )));

    // Empty receipt / stale generation / digest mismatch / version mismatch.
    let empty_out = TrustedVerificationOutput {
        stdout_summary: String::new(),
        stderr_summary: String::new(),
        passed_test_ids: BTreeSet::new(),
        generation: 0,
        candidate_tree_digest: sha256_hex(b"stale"),
        contract_version: "v0.9.0".into(),
        ..refactor_out
    };
    let bad = acceptor.evaluate("t-l04", 2, &tree_digest, &base_contract, &empty_out, "");
    assert!(matches!(bad, AcceptanceVerdict::Rejected { .. }));
    assert!(
        bad.rejection_reasons()
            .iter()
            .any(|r| matches!(r, SynoeAcceptanceRejection::EmptyReceipt { .. }))
    );
    assert!(
        bad.rejection_reasons()
            .iter()
            .any(|r| matches!(r, SynoeAcceptanceRejection::ZeroTestsExecuted))
    );
    assert!(
        bad.rejection_reasons()
            .iter()
            .any(|r| matches!(r, SynoeAcceptanceRejection::StaleGeneration { .. }))
    );
    assert!(
        bad.rejection_reasons()
            .iter()
            .any(|r| matches!(r, SynoeAcceptanceRejection::CandidateDigestMismatch { .. }))
    );
    assert!(
        bad.rejection_reasons()
            .iter()
            .any(|r| matches!(r, SynoeAcceptanceRejection::ContractVersionMismatch { .. }))
    );

    // 5. ReworkCoordinator: BaselineOrEnv doesn't consume quota; 3rd failure -> Blocked(Decision).
    let mut coord = ReworkCoordinator::new();
    let mut rec = ManagedTaskStateMachine::new_task(
        "t-rw",
        "root-rw",
        1,
        DeliveryContract::CandidateOnly,
        "v1.1.2",
        set_of(&["local"]),
    )
    .unwrap();
    let ev = ReworkEvidence::build(
        TaskEvidenceSnapshot {
            task_id: "t-rw".into(),
            commit_sha: baseline.clone(),
            tree_digest,
            diff_summary: "1 file".into(),
            touched_files: vec!["src/a.rs".into()],
            interface_symbols: vec![],
        },
        None,
        "env flake",
    );
    for _ in 0..2 {
        assert!(matches!(
            coord.plan_rework(
                FailureAttribution::BaselineOrEnv {
                    reason: "timeout".into()
                },
                ev.clone(),
                Some(&mut rec)
            ),
            ReworkAction::RetryWithoutQuota { .. }
        ));
    }
    assert_eq!(coord.reworks_used("t-rw"), 0);
    for idx in 1..=MAX_AUTO_REWORKS {
        match coord.plan_rework(
            FailureAttribution::SingleTask {
                task_id: "t-rw".into(),
                reason: "bug".into(),
            },
            ev.clone(),
            Some(&mut rec),
        ) {
            ReworkAction::ScheduleSingleRework {
                rework_attempt_index,
                paid_escalation_allowed,
                ..
            } => {
                assert_eq!(rework_attempt_index, idx);
                assert!(!paid_escalation_allowed);
            }
            other => panic!("expected ScheduleSingleRework, got {other:?}"),
        }
    }
    match coord.plan_rework(
        FailureAttribution::SingleTask {
            task_id: "t-rw".into(),
            reason: "bug 3".into(),
        },
        ev,
        Some(&mut rec),
    ) {
        ReworkAction::BlockedDecision {
            block_reason,
            paid_escalation_allowed,
            ..
        } => {
            assert_eq!(block_reason, BlockReason::Decision);
            assert!(!paid_escalation_allowed);
        }
        other => panic!("expected BlockedDecision, got {other:?}"),
    }
    assert!(matches!(
        rec.control_state,
        ControlState::Blocked { ref reasons } if reasons.contains(&BlockReason::Decision)
    ));
}
