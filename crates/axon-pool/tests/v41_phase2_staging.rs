use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use axon_pool::staging::ref_exists;
use axon_pool::{
    BuildCachePool, MergeLandingOutcome, MergeLandingRequest, MissionCheckpointRow, PoolLedger,
    RepoMergeQueueRegistry, UndoOutcome, UndoTarget, WaveLeaseAcquisition,
    archive_and_reset_staging, commit_wave_to_staging, default_protected_branches,
    init_staging_ref, land_staging_mission, mission_branch_name, safe_undo_mission,
    staging_ref_name, undo_branch_name,
};
use tempfile::TempDir;

fn git_cmd(dir: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_COMMON_DIR")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args);
    let out = cmd.output().expect("spawn git");
    assert!(
        out.status.success(),
        "git {:?} failed in {}:\nstdout: {}\nstderr: {}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(files: &[(&str, &str)]) -> (TempDir, PathBuf, PathBuf, String) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo_root = tmp.path().join("repo");
    let wt_base = tmp.path().join("worktrees");
    fs::create_dir_all(&repo_root).expect("create repo dir");
    fs::create_dir_all(&wt_base).expect("create wt base dir");

    git_cmd(&repo_root, &["init", "-b", "main"]);
    git_cmd(&repo_root, &["config", "core.autocrlf", "false"]);
    for (rel, content) in files {
        let full = repo_root.join(rel);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&full, content).expect("write initial file");
    }
    git_cmd(&repo_root, &["add", "-A"]);
    git_cmd(&repo_root, &["commit", "-m", "initial commit"]);
    let head = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);
    (tmp, repo_root, wt_base, head)
}

fn create_worker_worktree(repo_root: &Path, wt_base: &Path, name: &str, rev: &str) -> PathBuf {
    let wt_dir = wt_base.join(name);
    let wt_str = wt_dir.to_string_lossy().into_owned();
    git_cmd(
        repo_root,
        &["worktree", "add", "--detach", "--quiet", &wt_str, rev],
    );
    wt_dir
}

fn remove_worker_worktree(repo_root: &Path, wt_dir: &Path) {
    let wt_str = wt_dir.to_string_lossy().into_owned();
    let _ = Command::new("git")
        .current_dir(repo_root)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_COMMON_DIR")
        .args(["worktree", "remove", "--force", &wt_str])
        .output();
}

fn diff_cached_is_empty(repo_root: &Path) -> bool {
    git_cmd(repo_root, &["diff", "--cached", "--name-only"]).is_empty()
}

fn landing_request(
    mission_id: &str,
    repo_root: &Path,
    wt_base: &Path,
    base_head: &str,
    commit_message: &str,
    now_ms: u64,
) -> MergeLandingRequest {
    MergeLandingRequest {
        mission_id: mission_id.to_string(),
        repo_root: repo_root.to_path_buf(),
        worktree_base_dir: wt_base.to_path_buf(),
        base_head: base_head.to_string(),
        commit_message: commit_message.to_string(),
        protected_branches: default_protected_branches(),
        verify_command: None,
        verify_timeout_ms: 15_000,
        cargo_target_dir: None,
        now_ms,
        skip_sync_map: false,
    }
}

#[test]
fn dual_concurrent_sessions_auto_rebase_and_ff_only_preserve_user_wip() {
    let (_tmp, repo_root, wt_base, base_head) = init_repo(&[
        ("a.txt", "a-initial\n"),
        ("b.txt", "b-initial\n"),
        ("user_wip.txt", "wip-initial\n"),
    ]);

    // Leave uncommitted edits in user_wip.txt on the main working tree.
    fs::write(repo_root.join("user_wip.txt"), "wip-uncommitted-edit\n").expect("write user_wip");

    // Initialize private staging refs for both concurrent missions from the same base_head.
    let ref_a = init_staging_ref(&repo_root, "m_a", &base_head).expect("init m_a staging");
    let ref_b = init_staging_ref(&repo_root, "m_b", &base_head).expect("init m_b staging");
    assert_eq!(ref_a, staging_ref_name("m_a").unwrap());
    assert_eq!(ref_b, staging_ref_name("m_b").unwrap());

    // Commit a.txt change in isolated worktree -> staging for m_a.
    let wt_a = create_worker_worktree(&repo_root, &wt_base, "worker_a", &base_head);
    fs::write(wt_a.join("a.txt"), "a-from-mission-a\n").expect("write a.txt");
    let wave_a = commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_a",
        &wt_a,
        &["a.txt".to_string()],
        "wave m_a: update a.txt",
    )
    .expect("commit wave m_a");
    assert_eq!(wave_a.changed_files, vec!["a.txt"]);
    remove_worker_worktree(&repo_root, &wt_a);

    // Commit b.txt change in isolated worktree -> staging for m_b.
    let wt_b = create_worker_worktree(&repo_root, &wt_base, "worker_b", &base_head);
    fs::write(wt_b.join("b.txt"), "b-from-mission-b\n").expect("write b.txt");
    let wave_b = commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_b",
        &wt_b,
        &["b.txt".to_string()],
        "wave m_b: update b.txt",
    )
    .expect("commit wave m_b");
    assert_eq!(wave_b.changed_files, vec!["b.txt"]);
    remove_worker_worktree(&repo_root, &wt_b);

    let registry = RepoMergeQueueRegistry::new();

    // Land m_a onto main via ff-only.
    let req_a = landing_request("m_a", &repo_root, &wt_base, &base_head, "land m_a", 1_000);
    let outcome_a = land_staging_mission(&registry, &req_a, None).expect("land m_a");
    match outcome_a {
        MergeLandingOutcome::Merged {
            changed_files,
            branch,
            ..
        } => {
            assert_eq!(branch, "main");
            assert_eq!(changed_files, vec!["a.txt"]);
        }
        other => panic!("expected Merged for m_a, got {other:?}"),
    }
    assert_eq!(
        fs::read_to_string(repo_root.join("user_wip.txt")).unwrap(),
        "wip-uncommitted-edit\n"
    );
    assert!(
        diff_cached_is_empty(&repo_root),
        "index must remain clean after landing m_a"
    );

    // Land m_b (originally based on base_head, now behind main) -> auto 3-way squash + ff-only.
    let req_b = landing_request("m_b", &repo_root, &wt_base, &base_head, "land m_b", 2_000);
    let outcome_b = land_staging_mission(&registry, &req_b, None).expect("land m_b");
    match outcome_b {
        MergeLandingOutcome::Merged {
            changed_files,
            branch,
            ..
        } => {
            assert_eq!(branch, "main");
            assert_eq!(changed_files, vec!["b.txt"]);
        }
        other => panic!("expected Merged for m_b, got {other:?}"),
    }

    assert_eq!(
        fs::read_to_string(repo_root.join("a.txt")).unwrap(),
        "a-from-mission-a\n"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("b.txt")).unwrap(),
        "b-from-mission-b\n"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("user_wip.txt")).unwrap(),
        "wip-uncommitted-edit\n"
    );
    assert!(
        diff_cached_is_empty(&repo_root),
        "index must remain clean after landing m_b"
    );
}

#[test]
fn dirty_overlapping_file_falls_back_to_branch_without_overwriting() {
    let (_tmp, repo_root, wt_base, base_head) = init_repo(&[("target.txt", "target-initial\n")]);

    // Modify target.txt uncommitted in the user's main working tree.
    fs::write(repo_root.join("target.txt"), "user-uncommitted-target\n").expect("write dirty");

    init_staging_ref(&repo_root, "m_dirty", &base_head).expect("init staging");
    let wt = create_worker_worktree(&repo_root, &wt_base, "worker_dirty", &base_head);
    fs::write(wt.join("target.txt"), "mission-dirty-change\n").expect("write worker target");
    commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_dirty",
        &wt,
        &["target.txt".to_string()],
        "wave m_dirty: edit target.txt",
    )
    .expect("commit wave m_dirty");
    remove_worker_worktree(&repo_root, &wt);

    let registry = RepoMergeQueueRegistry::new();
    let req = landing_request(
        "m_dirty",
        &repo_root,
        &wt_base,
        &base_head,
        "land m_dirty",
        3_000,
    );
    let outcome = land_staging_mission(&registry, &req, None).expect("land m_dirty");

    let expected_branch = mission_branch_name("m_dirty").unwrap();
    assert_eq!(expected_branch, "axon/mission-m_dirty");
    match outcome {
        MergeLandingOutcome::LandedOnBranch {
            branch,
            reason,
            changed_files,
            ..
        } => {
            assert_eq!(reason, "dirty_main_overlap");
            assert_eq!(branch, expected_branch);
            assert_eq!(changed_files, vec!["target.txt"]);
        }
        other => panic!("expected LandedOnBranch, got {other:?}"),
    }

    // Main working tree file must remain untouched and fallback branch must exist.
    assert_eq!(
        fs::read_to_string(repo_root.join("target.txt")).unwrap(),
        "user-uncommitted-target\n"
    );
    assert!(
        ref_exists(&repo_root, "refs/heads/axon/mission-m_dirty")
            .expect("check branch ref")
            .is_some(),
        "fallback branch refs/heads/axon/mission-m_dirty must exist"
    );
}

#[test]
fn wave_lease_contention_checkpoint_release_and_stale_epoch_reap() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo_root = tmp.path().join("repo");
    fs::create_dir_all(&repo_root).expect("create repo dir");

    let mut ledger = PoolLedger::open_in_memory().expect("open in-memory ledger");

    // Mission m1 acquires ["src/b.rs", "src/a.rs"] under epoch-1; stored sorted lexicographically.
    let acq1 = ledger
        .acquire_wave_leases_atomic(
            &repo_root,
            &["src/b.rs".to_string(), "src/a.rs".to_string()],
            "m1",
            1,
            "epoch-1",
            1_000,
        )
        .expect("m1 acquire");
    match acq1 {
        WaveLeaseAcquisition::Acquired(records) => {
            let paths: Vec<&str> = records.iter().map(|r| r.norm_path.as_str()).collect();
            assert_eq!(paths, vec!["src/a.rs", "src/b.rs"]);
        }
        other => panic!("expected Acquired for m1, got {other:?}"),
    }

    // Mission m2 attempts ["src/c.rs", "src/a.rs"] under epoch-1 -> Contended on src/a.rs.
    let acq2 = ledger
        .acquire_wave_leases_atomic(
            &repo_root,
            &["src/c.rs".to_string(), "src/a.rs".to_string()],
            "m2",
            1,
            "epoch-1",
            1_100,
        )
        .expect("m2 acquire");
    match acq2 {
        WaveLeaseAcquisition::Contended {
            conflicting_path,
            held_by_mission,
            held_by_wave,
        } => {
            assert_eq!(conflicting_path, "src/a.rs");
            assert_eq!(held_by_mission, "m1");
            assert_eq!(held_by_wave, 1);
        }
        other => panic!("expected Contended for m2, got {other:?}"),
    }

    // Verify src/c.rs was NOT partially acquired (deadlock-free all-or-nothing).
    let active_after_contention = ledger
        .list_active_leases(Some(&repo_root))
        .expect("list active leases");
    assert_eq!(active_after_contention.len(), 2);
    assert!(
        active_after_contention
            .iter()
            .all(|r| r.mission_id == "m1" && r.norm_path != "src/c.rs")
    );

    // Save checkpoint for m1 and atomically release its 2 leases.
    let cp = MissionCheckpointRow {
        mission_id: "m1".to_string(),
        session_id: "sess-1".to_string(),
        repo_root: repo_root.to_string_lossy().into_owned(),
        state_json: r#"{"wave":1,"status":"paused"}"#.to_string(),
        status: "paused".to_string(),
        updated_at_ms: 1_200,
    };
    let released = ledger
        .save_mission_checkpoint_and_release_leases(&cp, "epoch-1")
        .expect("save checkpoint and release leases");
    assert_eq!(released, 2);
    assert_eq!(
        ledger.load_mission_checkpoint("m1").expect("load cp"),
        Some(cp)
    );

    // Now m2 can atomically acquire ["src/c.rs", "src/a.rs"].
    let acq2_retry = ledger
        .acquire_wave_leases_atomic(
            &repo_root,
            &["src/c.rs".to_string(), "src/a.rs".to_string()],
            "m2",
            1,
            "epoch-1",
            1_300,
        )
        .expect("m2 retry acquire");
    match acq2_retry {
        WaveLeaseAcquisition::Acquired(records) => {
            let paths: Vec<&str> = records.iter().map(|r| r.norm_path.as_str()).collect();
            assert_eq!(paths, vec!["src/a.rs", "src/c.rs"]);
        }
        other => panic!("expected Acquired for m2 after m1 release, got {other:?}"),
    }

    // Reap stale epoch-1 leases on daemon restart with epoch-2.
    let reaped = ledger
        .reap_stale_epoch_leases("epoch-2")
        .expect("reap stale epoch leases");
    assert_eq!(reaped, 2);
    assert!(
        ledger
            .list_active_leases(Some(&repo_root))
            .expect("list active leases after reap")
            .is_empty()
    );
}

#[test]
fn safe_undo_preserves_other_session_commit_and_handles_conflict_branch() {
    let (_tmp, repo_root, wt_base, base_head) = init_repo(&[
        ("a.txt", "a-v0\n"),
        ("b.txt", "b-v0\n"),
        ("conflict.txt", "line1-v0\nline2-v0\n"),
    ]);

    let registry = RepoMergeQueueRegistry::new();

    // Land mission m_a modifying a.txt.
    init_staging_ref(&repo_root, "m_a", &base_head).expect("init m_a");
    let wt_a = create_worker_worktree(&repo_root, &wt_base, "undo_wt_a", &base_head);
    fs::write(wt_a.join("a.txt"), "a-v1-from-m_a\n").expect("write a.txt");
    commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_a",
        &wt_a,
        &["a.txt".to_string()],
        "m_a wave",
    )
    .expect("commit m_a");
    remove_worker_worktree(&repo_root, &wt_a);

    let req_a = landing_request("m_a", &repo_root, &wt_base, &base_head, "land m_a", 4_000);
    let c_a = match land_staging_mission(&registry, &req_a, None).expect("land m_a") {
        MergeLandingOutcome::Merged { commit_sha, .. } => commit_sha,
        other => panic!("expected Merged for m_a, got {other:?}"),
    };

    // Land mission m_b modifying b.txt.
    init_staging_ref(&repo_root, "m_b", &c_a).expect("init m_b");
    let wt_b = create_worker_worktree(&repo_root, &wt_base, "undo_wt_b", &c_a);
    fs::write(wt_b.join("b.txt"), "b-v1-from-m_b\n").expect("write b.txt");
    commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_b",
        &wt_b,
        &["b.txt".to_string()],
        "m_b wave",
    )
    .expect("commit m_b");
    remove_worker_worktree(&repo_root, &wt_b);

    let req_b = landing_request("m_b", &repo_root, &wt_base, &c_a, "land m_b", 5_000);
    let c_b = match land_staging_mission(&registry, &req_b, None).expect("land m_b") {
        MergeLandingOutcome::Merged { commit_sha, .. } => commit_sha,
        other => panic!("expected Merged for m_b, got {other:?}"),
    };

    // Simulate steer(restart) on m_a with an active staging ref: archive_and_reset_staging
    // must preserve c_b on main and create the archived ref.
    init_staging_ref(&repo_root, "m_a", &c_a).expect("re-init m_a staging for restart test");
    let (archived_ref, reset_ref) =
        archive_and_reset_staging(&repo_root, "m_a", 5_500, &c_b).expect("archive and reset");
    let archived_ref = archived_ref.expect("archived ref must be returned");
    assert!(
        ref_exists(&repo_root, &archived_ref)
            .expect("check archived ref")
            .is_some(),
        "archived staging ref must exist"
    );
    assert_eq!(
        ref_exists(&repo_root, &reset_ref).expect("check reset ref"),
        Some(c_b.clone())
    );
    assert_eq!(
        git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]),
        c_b
    );

    // Safe undo m_a via git revert --no-edit: reverts a.txt while preserving m_b's b.txt.
    let undo_a = safe_undo_mission(
        &registry,
        &repo_root,
        &wt_base,
        "m_a",
        &UndoTarget::MergedCommit {
            commit_sha: c_a.clone(),
        },
        None,
        15_000,
        None,
        6_000,
    )
    .expect("safe undo m_a");
    match undo_a {
        UndoOutcome::RevertedOnMain {
            target_commit_sha, ..
        } => {
            assert_eq!(target_commit_sha, c_a);
        }
        other => panic!("expected RevertedOnMain for m_a, got {other:?}"),
    }
    assert_eq!(
        fs::read_to_string(repo_root.join("a.txt")).unwrap(),
        "a-v0\n"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("b.txt")).unwrap(),
        "b-v1-from-m_b\n"
    );
    assert!(
        diff_cached_is_empty(&repo_root),
        "index must remain clean after safe_undo_mission"
    );

    // Revert conflict scenario: land m_c editing line 1 of conflict.txt, then commit a manual
    // conflicting edit to line 1 of conflict.txt on main.
    let head_before_c = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);
    init_staging_ref(&repo_root, "m_c", &head_before_c).expect("init m_c");
    let wt_c = create_worker_worktree(&repo_root, &wt_base, "undo_wt_c", &head_before_c);
    fs::write(wt_c.join("conflict.txt"), "line1-from-m_c\nline2-v0\n").expect("write conflict.txt");
    commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_c",
        &wt_c,
        &["conflict.txt".to_string()],
        "m_c wave",
    )
    .expect("commit m_c");
    remove_worker_worktree(&repo_root, &wt_c);

    let req_c = landing_request(
        "m_c",
        &repo_root,
        &wt_base,
        &head_before_c,
        "land m_c",
        7_000,
    );
    let c_c = match land_staging_mission(&registry, &req_c, None).expect("land m_c") {
        MergeLandingOutcome::Merged { commit_sha, .. } => commit_sha,
        other => panic!("expected Merged for m_c, got {other:?}"),
    };

    // Commit a manual conflicting edit on line 1 of conflict.txt directly on main.
    fs::write(
        repo_root.join("conflict.txt"),
        "line1-manual-override\nline2-v0\n",
    )
    .expect("write manual conflict edit");
    git_cmd(&repo_root, &["add", "conflict.txt"]);
    git_cmd(&repo_root, &["commit", "-m", "manual edit to conflict.txt"]);
    let head_after_manual = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);

    let undo_c = safe_undo_mission(
        &registry,
        &repo_root,
        &wt_base,
        "m_c",
        &UndoTarget::MergedCommit { commit_sha: c_c },
        None,
        15_000,
        None,
        8_000,
    )
    .expect("safe undo m_c conflict");
    let expected_undo_branch = undo_branch_name("m_c").unwrap();
    match undo_c {
        UndoOutcome::UndoBranchCreated {
            branch,
            conflict_files,
            reason,
        } => {
            assert_eq!(branch, expected_undo_branch);
            assert_eq!(reason, "revert_conflict");
            assert!(
                conflict_files.iter().any(|f| f == "conflict.txt"),
                "conflict_files should mention conflict.txt, got {conflict_files:?}"
            );
        }
        other => panic!("expected UndoBranchCreated, got {other:?}"),
    }

    // Main HEAD and manual conflict edit must remain completely intact.
    assert_eq!(
        git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]),
        head_after_manual
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("conflict.txt")).unwrap(),
        "line1-manual-override\nline2-v0\n"
    );
    assert!(
        ref_exists(&repo_root, &format!("refs/heads/{expected_undo_branch}"))
            .expect("check undo branch ref")
            .is_some()
    );
}

#[test]
fn build_cache_pool_slots_and_cargo_target_dir_injection() {
    let (_tmp, repo_root, wt_base, base_head) = init_repo(&[("verify.txt", "v0\n")]);
    let cache_dir = wt_base.join("build-cache");
    let pool = BuildCachePool::new(cache_dir, 2);

    // Acquire 2 distinct slots (slot-0 and slot-1); 3rd try_acquire returns None.
    let g0 = pool
        .try_acquire(&repo_root)
        .expect("acquire slot 0")
        .expect("slot 0 available");
    let g1 = pool
        .try_acquire(&repo_root)
        .expect("acquire slot 1")
        .expect("slot 1 available");
    assert_eq!(g0.slot_index(), 0);
    assert_eq!(g1.slot_index(), 1);
    assert_ne!(g0.cargo_target_dir(), g1.cargo_target_dir());
    assert!(g0.cargo_target_dir().ends_with("slot-0"));
    assert!(g1.cargo_target_dir().ends_with("slot-1"));
    assert!(g0.cargo_target_dir().is_dir());
    assert!(g1.cargo_target_dir().is_dir());
    assert!(
        pool.try_acquire(&repo_root)
            .expect("try_acquire when full")
            .is_none()
    );

    // Drop slot 0 and verify it is released and re-acquirable.
    drop(g0);
    let g0_reused = pool
        .try_acquire(&repo_root)
        .expect("re-acquire slot 0")
        .expect("slot 0 released on drop");
    assert_eq!(g0_reused.slot_index(), 0);

    // Land a mission with cargo_target_dir injected and a cross-platform verify_command.
    init_staging_ref(&repo_root, "m_verify", &base_head).expect("init m_verify");
    let wt = create_worker_worktree(&repo_root, &wt_base, "worker_verify", &base_head);
    fs::write(wt.join("verify.txt"), "v1-verified\n").expect("write verify.txt");
    commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_verify",
        &wt,
        &["verify.txt".to_string()],
        "m_verify wave",
    )
    .expect("commit m_verify");
    remove_worker_worktree(&repo_root, &wt);

    let registry = RepoMergeQueueRegistry::new();
    let mut req = landing_request(
        "m_verify",
        &repo_root,
        &wt_base,
        &base_head,
        "land m_verify",
        9_000,
    );
    req.verify_command = Some("git --version".to_string());
    req.cargo_target_dir = Some(g0_reused.cargo_target_dir().to_path_buf());

    let outcome = land_staging_mission(&registry, &req, None).expect("land m_verify");
    match outcome {
        MergeLandingOutcome::Merged {
            changed_files,
            branch,
            ..
        } => {
            assert_eq!(branch, "main");
            assert_eq!(changed_files, vec!["verify.txt"]);
        }
        other => panic!("expected Merged for m_verify, got {other:?}"),
    }
    assert_eq!(
        fs::read_to_string(repo_root.join("verify.txt")).unwrap(),
        "v1-verified\n"
    );

    drop(g0_reused);
    drop(g1);
    assert_eq!(pool.in_use_count(), 0);
}
