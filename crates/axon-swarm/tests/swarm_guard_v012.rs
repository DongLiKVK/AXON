//! Permanent v0.1.2 swarm worktree safety tests (ignored recreation, late save, branch switch).

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;

use axon_swarm::{
    SwarmError, SwarmMergeOutcome, create_owned_worktree, merge_branch_safely_with_hook,
    remove_owned_worktree, targeted_rollback,
};
use tempfile::TempDir;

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

fn setup_repo() -> (TempDir, std::path::PathBuf, String) {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["config", "user.name", "Swarm Test"]);
    git(&repo, &["config", "user.email", "swarm@example.invalid"]);
    git(&repo, &["config", "core.autocrlf", "false"]);
    fs::write(repo.join("shared.txt"), "baseline").unwrap();
    fs::write(repo.join("other.txt"), "other-base").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-m", "baseline"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);
    (sandbox, repo, base)
}

#[test]
fn v012_swarm_rollback_preserves_ignored_recreation_and_supports_clean_control() {
    let (sandbox, repo, base) = setup_repo();
    git(&repo, &["checkout", "-b", "cand-del"]);
    fs::remove_file(repo.join("shared.txt")).unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-m", "delete shared"]);
    git(&repo, &["checkout", "main"]);

    let patch = sandbox.path().join("del.patch");
    let SwarmMergeOutcome::Applied { merged_commit } =
        merge_branch_safely_with_hook(&repo, &base, &base, "cand-del", &patch, "merge del", None)
            .unwrap()
    else {
        panic!("expected swarm delete merge to apply");
    };

    fs::write(repo.join(".git/info/exclude"), "shared.txt\n").unwrap();
    fs::write(repo.join("shared.txt"), "new local copy").unwrap();
    let owned = BTreeSet::from(["shared.txt".to_string()]);
    let err = targeted_rollback(&repo, &base, &merged_commit, &owned).unwrap_err();
    assert!(matches!(err, SwarmError::UserEditOverlap { .. }));
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "new local copy"
    );
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), merged_commit);

    // Normal control: remove ignored file -> rollback succeeds.
    fs::remove_file(repo.join("shared.txt")).unwrap();
    targeted_rollback(&repo, &base, &merged_commit, &owned).unwrap();
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "baseline"
    );
}

#[test]
fn v012_swarm_merge_rejects_late_same_file_save_and_same_commit_branch_switch() {
    let (sandbox, repo, base) = setup_repo();
    git(&repo, &["branch", "alt", &base]);
    git(&repo, &["checkout", "-b", "cand"]);
    fs::write(repo.join("shared.txt"), "candidate").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-m", "cand"]);
    git(&repo, &["checkout", "main"]);

    // Late same-file save -> Conflict.
    let p1 = sandbox.path().join("p1.patch");
    let hook_save = |r: &Path| {
        fs::write(r.join("shared.txt"), "pending user edit").unwrap();
    };
    let out1 = merge_branch_safely_with_hook(
        &repo,
        &base,
        &base,
        "cand",
        &p1,
        "merge cand",
        Some(&hook_save),
    )
    .unwrap();
    assert!(matches!(out1, SwarmMergeOutcome::Conflict { .. }));
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "pending user edit"
    );
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);

    // Restore and test same-commit branch switch -> Drifted.
    fs::write(repo.join("shared.txt"), "baseline").unwrap();
    let p2 = sandbox.path().join("p2.patch");
    let hook_switch = |r: &Path| {
        git(r, &["checkout", "alt"]);
    };
    let out2 = merge_branch_safely_with_hook(
        &repo,
        &base,
        &base,
        "cand",
        &p2,
        "merge cand",
        Some(&hook_switch),
    )
    .unwrap();
    assert!(matches!(out2, SwarmMergeOutcome::Drifted { .. }));
    assert_eq!(git(&repo, &["symbolic-ref", "--short", "HEAD"]), "alt");
    assert_eq!(git(&repo, &["status", "--porcelain"]), "");
    assert_eq!(git(&repo, &["rev-parse", "refs/heads/main"]), base);
}

#[test]
fn round4_swarm_owned_worktree_refuses_removing_hijacked_path() {
    let (sandbox, repo, base) = setup_repo();
    let wt = sandbox.path().join("wt-owned");
    let owner = create_owned_worktree(&repo, &wt, "axon-swarm/r4/t1", &base, "r4", "t1").unwrap();
    assert!(remove_owned_worktree(&repo, &owner, true).unwrap());
    assert!(!wt.exists());

    // Recreate a user worktree on the exact same path on branch `notes` with local edits.
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "notes",
            wt.to_str().unwrap(),
            "HEAD",
        ],
    );
    fs::write(wt.join("draft.txt"), "user draft").unwrap();
    assert!(!remove_owned_worktree(&repo, &owner, true).unwrap());
    assert!(wt.exists());
    assert_eq!(
        fs::read_to_string(wt.join("draft.txt")).unwrap(),
        "user draft"
    );
    assert_eq!(git(&wt, &["branch", "--show-current"]), "notes");
}
