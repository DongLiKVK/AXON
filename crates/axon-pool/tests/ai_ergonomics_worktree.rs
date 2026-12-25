use std::fs;
use std::path::Path;
use std::process::Command;

use axon_pool::{IsolatedWorktree, apply_candidate_worktree};
use tempfile::tempdir;

fn run_git(repo: &Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(repo)
        .args(args)
        .output()
        .expect("git command should run");
    assert!(
        out.status.success(),
        "git {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_test_repo(dir: &Path) -> String {
    run_git(dir, &["init", "-b", "main"]);
    run_git(dir, &["config", "user.name", "axon-test"]);
    run_git(dir, &["config", "user.email", "axon-test@local.invalid"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "pub fn base() -> i32 { 1 }\n").unwrap();
    fs::write(dir.join("src/other.rs"), "pub fn other() -> i32 { 2 }\n").unwrap();
    fs::write(
        dir.join("src/unrelated.rs"),
        "pub fn unrelated() -> i32 { 3 }\n",
    )
    .unwrap();
    fs::write(dir.join(".gitignore"), "*.log\nbuild_cache/\n").unwrap();
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
    let head = Command::new("git")
        .current_dir(dir)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    String::from_utf8(head.stdout).unwrap().trim().to_string()
}

#[test]
fn worktree_ignores_and_cleans_pycache_and_pytest_cache_artifacts() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wts");
    fs::create_dir_all(&repo).unwrap();
    let head = init_test_repo(&repo);

    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &["src/lib.rs".into()]).unwrap();
    let wt_root = wt.worktree_path();
    fs::write(wt_root.join("src/lib.rs"), "pub fn base() -> i32 { 42 }\n").unwrap();
    fs::create_dir_all(wt_root.join("scripts/foo/__pycache__")).unwrap();
    fs::write(wt_root.join("scripts/foo/__pycache__/bar.pyc"), b"pyc").unwrap();
    fs::create_dir_all(wt_root.join(".pytest_cache/v/cache")).unwrap();
    fs::write(wt_root.join(".pytest_cache/v/cache/nodeids"), b"[]").unwrap();

    let report = wt.inspect_changes(&["src/lib.rs".into()]).unwrap();
    assert_eq!(report.changed_files, vec!["src/lib.rs".to_string()]);
    assert!(report.untracked_files.is_empty());
    assert!(!wt_root.join("scripts/foo/__pycache__/bar.pyc").exists());

    let applied = apply_candidate_worktree(
        &repo,
        wt_root,
        &wt_base,
        &["src/lib.rs".into()],
        Some(&head),
        true,
    )
    .unwrap();
    assert!(applied.ok);
    assert_eq!(applied.applied_files, vec!["src/lib.rs".to_string()]);
    assert!(!repo.join("scripts/foo/__pycache__/bar.pyc").exists());
    assert!(!repo.join(".pytest_cache").exists());
    assert_eq!(applied.verify_status, "skipped_no_command");
}

#[test]
fn worktree_still_rejects_unowned_real_source_files() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wts");
    fs::create_dir_all(&repo).unwrap();
    let head = init_test_repo(&repo);

    for (rel, body) in [
        ("src/extra.rs", "pub fn bad() {}\n"),
        ("scripts/extra.py", "x = 1\n"),
        ("src/other.rs", "pub fn other() -> i32 { 99 }\n"),
    ] {
        let wt =
            IsolatedWorktree::create_for_owned(&repo, &wt_base, &["src/lib.rs".into()]).unwrap();
        let wt_root = wt.worktree_path();
        fs::write(wt_root.join("src/lib.rs"), "pub fn base() -> i32 { 10 }\n").unwrap();
        let target = wt_root.join(rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(target, body).unwrap();

        let inspect_err = wt
            .inspect_changes(&["src/lib.rs".into()])
            .unwrap_err()
            .to_string();
        assert!(
            inspect_err.contains("out-of-scope"),
            "expected out-of-scope for {rel}: {inspect_err}"
        );
        let apply_err = apply_candidate_worktree(
            &repo,
            wt_root,
            &wt_base,
            &["src/lib.rs".into()],
            Some(&head),
            true,
        )
        .unwrap_err()
        .to_string();
        assert!(
            apply_err.contains("out-of-scope"),
            "expected apply out-of-scope for {rel}: {apply_err}"
        );
    }
}

#[test]
fn overlay_uncommitted_false_rejects_and_true_overlays_and_applies_safely() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wts");
    fs::create_dir_all(&repo).unwrap();
    let head = init_test_repo(&repo);

    let owned = vec!["src/lib.rs".to_string(), "src/wip.rs".to_string()];
    let lib_wip = "pub fn base() -> i32 { 2 }\n// uncommitted wip\n";
    let wip_initial = "pub fn wip() -> i32 { 1 }\n";
    let unrelated_wip = "pub fn unrelated() -> i32 { 333 }\n";
    fs::write(repo.join("src/lib.rs"), lib_wip).unwrap();
    fs::write(repo.join("src/wip.rs"), wip_initial).unwrap();
    fs::write(repo.join("src/unrelated.rs"), unrelated_wip).unwrap();

    let reject = IsolatedWorktree::create_for_attempt_with_overlay(
        &repo, &wt_base, &owned, "ltask_1", "att_0", None, None, None, 1_000, false,
    )
    .unwrap_err()
    .to_string();
    assert!(
        reject.contains("uncommitted edits overlap ownedFiles"),
        "unexpected error: {reject}"
    );

    let referee_err = IsolatedWorktree::create_for_attempt_with_overlay(
        &repo,
        &wt_base,
        &["scripts/file_budget.json".to_string()],
        "ltask_ref",
        "att_ref",
        None,
        None,
        None,
        1_000,
        true,
    )
    .unwrap_err()
    .to_string();
    assert!(
        referee_err.contains("referee protection"),
        "expected referee protection rejection: {referee_err}"
    );

    let wt = IsolatedWorktree::create_for_attempt_with_overlay(
        &repo, &wt_base, &owned, "ltask_2", "att_1", None, None, None, 2_000, true,
    )
    .unwrap();
    wt.assert_clean_fresh().unwrap();
    assert_eq!(
        fs::read_to_string(wt.worktree_path().join("src/lib.rs")).unwrap(),
        lib_wip
    );
    assert_eq!(
        fs::read_to_string(wt.worktree_path().join("src/wip.rs")).unwrap(),
        wip_initial
    );
    assert_eq!(
        fs::read_to_string(wt.worktree_path().join("src/unrelated.rs"))
            .unwrap()
            .replace("\r\n", "\n"),
        "pub fn unrelated() -> i32 { 3 }\n"
    );

    let lib_final = format!("{lib_wip}// incremental edit\n");
    let wip_final = format!("{wip_initial}// incremental wip\n");
    fs::write(wt.worktree_path().join("src/lib.rs"), &lib_final).unwrap();
    fs::write(wt.worktree_path().join("src/wip.rs"), &wip_final).unwrap();

    let report = wt.inspect_changes(&owned).unwrap();
    assert!(report.overlay_uncommitted);
    assert_eq!(
        report.changed_files,
        vec!["src/lib.rs".to_string(), "src/wip.rs".to_string()]
    );
    let preview = report.diff_preview.expect("expected diff_preview");
    assert!(
        preview.contains("+// incremental edit"),
        "missing incremental line: {preview}"
    );
    assert!(
        !preview.contains("+// uncommitted wip"),
        "must not replay base wip line: {preview}"
    );

    // CAS rejection when main workspace diverges after snapshot.
    fs::write(repo.join("src/lib.rs"), "pub fn base() -> i32 { 999 }\n").unwrap();
    let cas_err = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap_err()
    .to_string();
    assert!(
        cas_err.contains("changed after overlayUncommitted snapshot"),
        "unexpected CAS err: {cas_err}"
    );

    // Restore exact snapshot bytes -> apply succeeds and preserves unrelated dirty file.
    fs::write(repo.join("src/lib.rs"), lib_wip).unwrap();
    let applied = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        true,
    )
    .unwrap();
    assert!(applied.ok);
    assert_eq!(applied.verify_status, "skipped_no_command");
    assert_eq!(
        fs::read_to_string(repo.join("src/lib.rs")).unwrap(),
        lib_final
    );
    assert_eq!(
        fs::read_to_string(repo.join("src/wip.rs")).unwrap(),
        wip_final
    );
    assert_eq!(
        fs::read_to_string(repo.join("src/unrelated.rs")).unwrap(),
        unrelated_wip
    );
}
