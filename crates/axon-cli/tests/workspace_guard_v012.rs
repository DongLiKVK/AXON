//! Permanent v0.1.2 workspace safety tests (late edits, branch switch, ignored recreation).

use std::fs;

use axon_cli::git_ops::{
    GitOpError, MergeOutcome, commit_all, git, head_commit, init_temp_git_repo,
    merge_branch_safely, merge_branch_safely_with_hook, rollback_merge_with_artifacts,
};
use tempfile::TempDir;

fn setup_shared_repo() -> (TempDir, std::path::PathBuf, String) {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_temp_git_repo(&repo).unwrap();
    fs::write(repo.join("shared.txt"), "baseline").unwrap();
    fs::write(repo.join("other.txt"), "other-base").unwrap();
    let base = commit_all(&repo, "baseline").unwrap();
    (sandbox, repo, base)
}

#[test]
fn v012_preserves_late_same_file_edit_and_allows_unrelated_late_edit() {
    let (sandbox, repo, base) = setup_shared_repo();
    git(&repo, &["checkout", "-b", "candidate"]).unwrap();
    fs::write(repo.join("shared.txt"), "candidate").unwrap();
    commit_all(&repo, "cand").unwrap();
    git(&repo, &["checkout", "main"]).unwrap();

    // Negative path: late save to the same target file must be rejected with bytes intact.
    let patch_same = sandbox.path().join("same.patch");
    let hook_same = |r: &std::path::Path| {
        fs::write(r.join("shared.txt"), "pending user edit").unwrap();
    };
    let outcome = merge_branch_safely_with_hook(
        &repo,
        &base,
        "candidate",
        &patch_same,
        "merge cand",
        Some(&hook_same),
    )
    .unwrap();
    assert!(
        matches!(outcome, MergeOutcome::Conflict { .. }),
        "expected Conflict on late same-file save, got {outcome:?}"
    );
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "pending user edit"
    );
    assert_eq!(head_commit(&repo).unwrap(), base);
    assert_eq!(
        git(&repo, &["symbolic-ref", "--short", "HEAD"]).unwrap(),
        "main"
    );
    assert!(patch_same.exists());

    // Normal control: restore shared.txt, late edit hits unrelated file -> merge succeeds cleanly.
    fs::write(repo.join("shared.txt"), "baseline").unwrap();
    let patch_other = sandbox.path().join("other.patch");
    let hook_other = |r: &std::path::Path| {
        fs::write(r.join("other.txt"), "pending user edit").unwrap();
    };
    let ok = merge_branch_safely_with_hook(
        &repo,
        &base,
        "candidate",
        &patch_other,
        "merge cand",
        Some(&hook_other),
    )
    .unwrap();
    assert!(
        matches!(ok, MergeOutcome::Applied { .. }),
        "expected Applied for unrelated late edit, got {ok:?}"
    );
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "candidate"
    );
    assert_eq!(
        fs::read_to_string(repo.join("other.txt")).unwrap(),
        "pending user edit"
    );
}

#[test]
fn v012_rejects_same_commit_branch_switch_after_preflight() {
    let (_sandbox, repo, base) = setup_shared_repo();
    git(&repo, &["branch", "unrelated", &base]).unwrap();
    git(&repo, &["checkout", "-b", "candidate"]).unwrap();
    fs::write(repo.join("shared.txt"), "candidate").unwrap();
    commit_all(&repo, "cand").unwrap();
    git(&repo, &["checkout", "main"]).unwrap();

    // Pass a patch path inside the repo worktree and verify it is redirected to .git/axon-recovery
    // so the switched branch's `git status --porcelain` stays completely clean.
    let patch = repo.join("switch.patch");
    let hook = |r: &std::path::Path| {
        git(r, &["checkout", "unrelated"]).unwrap();
    };
    let outcome =
        merge_branch_safely_with_hook(&repo, &base, "candidate", &patch, "merge cand", Some(&hook))
            .unwrap();
    let MergeOutcome::Drifted { patch_path, .. } = outcome else {
        panic!("expected Drifted on branch switch at same commit, got {outcome:?}");
    };
    assert_eq!(
        git(&repo, &["symbolic-ref", "--short", "HEAD"]).unwrap(),
        "unrelated"
    );
    assert_eq!(git(&repo, &["status", "--porcelain"]).unwrap(), "");
    assert_eq!(git(&repo, &["rev-parse", "refs/heads/main"]).unwrap(), base);
    assert_eq!(
        git(&repo, &["rev-parse", "refs/heads/unrelated"]).unwrap(),
        base
    );
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "baseline"
    );
    assert!(!patch.exists());
    assert!(std::path::Path::new(&patch_path).exists());
}

#[test]
fn v012_rollback_preserves_ignored_and_visible_recreation_with_normal_control() {
    let (sandbox, repo, base) = setup_shared_repo();
    git(&repo, &["checkout", "-b", "deleter"]).unwrap();
    fs::remove_file(repo.join("shared.txt")).unwrap();
    commit_all(&repo, "delete shared").unwrap();
    git(&repo, &["checkout", "main"]).unwrap();

    let patch = sandbox.path().join("del.patch");
    let MergeOutcome::Applied { merged_commit } =
        merge_branch_safely(&repo, &base, "deleter", &patch, "merge delete").unwrap()
    else {
        panic!("expected merge delete to apply");
    };
    assert!(!repo.join("shared.txt").exists());

    // Recreate as git-ignored local file via .git/info/exclude.
    let exclude = repo.join(".git/info/exclude");
    fs::write(&exclude, "shared.txt\n").unwrap();
    fs::write(repo.join("shared.txt"), "new local copy").unwrap();
    let st = git(&repo, &["status", "--porcelain=v1", "--ignored"]).unwrap();
    assert!(
        st.contains("!! shared.txt"),
        "expected ignored status, got {st}"
    );

    let rec_ignored = sandbox.path().join("rec-ignored");
    let err = rollback_merge_with_artifacts(&repo, &base, &merged_commit, Some(&rec_ignored))
        .unwrap_err();
    assert!(matches!(err, GitOpError::RollbackRefused { .. }));
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "new local copy"
    );
    assert_eq!(head_commit(&repo).unwrap(), merged_commit);
    assert!(rec_ignored.join("merged.patch").exists());
    assert!(rec_ignored.join("diagnostic.txt").exists());

    // Visible untracked recreation must also be refused.
    fs::write(&exclude, "").unwrap();
    let rec_visible = sandbox.path().join("rec-visible");
    let err2 = rollback_merge_with_artifacts(&repo, &base, &merged_commit, Some(&rec_visible))
        .unwrap_err();
    assert!(matches!(err2, GitOpError::RollbackRefused { .. }));
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "new local copy"
    );

    // Normal control: remove recreated file -> rollback succeeds cleanly to baseline.
    fs::remove_file(repo.join("shared.txt")).unwrap();
    let rec_ok = sandbox.path().join("rec-ok");
    rollback_merge_with_artifacts(&repo, &base, &merged_commit, Some(&rec_ok)).unwrap();
    assert_eq!(head_commit(&repo).unwrap(), base);
    assert_eq!(
        fs::read_to_string(repo.join("shared.txt")).unwrap(),
        "baseline"
    );
}
