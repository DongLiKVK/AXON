use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;

use axon_pool_worktree::retry_support::{
    DEFAULT_FAILED_WORKTREE_TTL_MS, sweep_expired_failed_worktrees,
};
use axon_pool_worktree::worktree::{
    IsolatedWorktree, WORKTREE_OWNER_STAMP_FILE, WorktreeOwnerStamp,
};
use axon_pool_worktree::worktree_artifact_manifest::{
    ARTIFACT_MANIFEST_FILE, DIRTY_FAILED_MAX_BYTES, DIRTY_FAILED_MAX_TREES,
    DIRTY_FAILED_RETENTION_TTL_MS, apply_failed_worktree_retention,
    failed_worktree_retention_ttl_ms, read_artifact_manifest, should_retain_failed_worktree,
    sweep_dirty_failed_worktrees_lru,
};
use tempfile::TempDir;

fn init_git_repo(dir: &Path) {
    let run = |args: &[&str]| {
        let status = Command::new("git")
            .current_dir(dir)
            .args(args)
            .status()
            .expect("git command");
        assert!(status.success(), "git {args:?} failed");
    };
    run(&["init", "-b", "main"]);
    run(&["config", "user.name", "axon-test"]);
    run(&["config", "user.email", "axon-test@local.invalid"]);
    fs::write(
        dir.join("src.rs"),
        "fn main() {\n    println!(\"v1\");\n}\n",
    )
    .unwrap();
    run(&["add", "-A"]);
    run(&["commit", "-m", "init"]);
}

fn write_fake_failed_wrapper(
    base: &Path,
    name: &str,
    until_ms: Option<u64>,
    retained_completed: bool,
    payload_bytes: usize,
) -> std::path::PathBuf {
    let wrapper = base.join(name);
    let repo_dir = wrapper.join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    if payload_bytes > 0 {
        fs::write(repo_dir.join("artifact.bin"), vec![b'x'; payload_bytes]).unwrap();
    }
    let stamp = WorktreeOwnerStamp {
        logical_task_id: format!("lt-{name}"),
        attempt_id: format!("att-{name}"),
        run_id: None,
        task_id: None,
        reservation_id: None,
        slot_id: Some("slot-a".into()),
        repo_root: base.join("nonexistent-repo").to_string_lossy().into_owned(),
        worktree_path: repo_dir.to_string_lossy().into_owned(),
        base_head: "0123456789abcdef0123456789abcdef01234567".into(),
        owner_pid: 999_999,
        created_at_ms: 1_000,
        dispatched: true,
        retained_completed,
        retained_failed_until_ms: until_ms,
        overlay_uncommitted: false,
        overlay_source_hashes: BTreeMap::new(),
    };
    fs::write(
        wrapper.join(WORKTREE_OWNER_STAMP_FILE),
        serde_json::to_vec_pretty(&stamp).unwrap(),
    )
    .unwrap();
    wrapper
}

#[test]
fn retention_policy_constants_and_decisions() {
    assert_eq!(DIRTY_FAILED_RETENTION_TTL_MS, 24 * 60 * 60 * 1000);
    assert_eq!(DIRTY_FAILED_MAX_TREES, 20);
    assert_eq!(DIRTY_FAILED_MAX_BYTES, 2 * 1024 * 1024 * 1024);

    // Clean/empty failed trees NEVER retain, regardless of switch.
    assert!(!should_retain_failed_worktree(false, true));
    assert!(!should_retain_failed_worktree(false, false));
    assert_eq!(failed_worktree_retention_ttl_ms(false, true), None);
    assert_eq!(failed_worktree_retention_ttl_ms(false, false), None);

    // Dirty failed trees retain 24h when enabled, fallback to 30m when disabled.
    assert!(should_retain_failed_worktree(true, true));
    assert!(!should_retain_failed_worktree(true, false));
    assert_eq!(
        failed_worktree_retention_ttl_ms(true, true),
        Some(DIRTY_FAILED_RETENTION_TTL_MS)
    );
    assert_eq!(
        failed_worktree_retention_ttl_ms(true, false),
        Some(DEFAULT_FAILED_WORKTREE_TTL_MS)
    );
}

#[test]
fn dirty_failed_worktree_writes_manifest_and_retains_24h_while_clean_releases_immediately() {
    let repo_tmp = TempDir::new().unwrap();
    let wt_base = TempDir::new().unwrap();
    init_git_repo(repo_tmp.path());

    let owned = vec!["src.rs".to_string(), "new_file.txt".to_string()];
    let wt = IsolatedWorktree::create_for_attempt(
        repo_tmp.path(),
        wt_base.path(),
        &owned,
        "lt-s03",
        "att-dirty",
        None,
        None,
        Some("http-writer-1"),
        10_000,
    )
    .unwrap();

    // Case 1: clean worktree -> no manifest, no retention (releases immediately).
    let clean_until = apply_failed_worktree_retention(
        wt.worktree_path(),
        "job-clean",
        Some("http-writer-1"),
        wt.base_head(),
        "timeout",
        false,
        true,
        100_000,
    );
    assert_eq!(clean_until, None);
    assert!(read_artifact_manifest(wt.worktree_path()).is_none());
    assert!(!wt.parent_dir().join(ARTIFACT_MANIFEST_FILE).exists());

    // Case 2: dirty worktree -> writes manifest + marks 24h retention in owner stamp.
    fs::write(
        wt.worktree_path().join("src.rs"),
        "fn main() {\n    println!(\"v2\");\n    println!(\"extra\");\n}\n",
    )
    .unwrap();
    fs::write(
        wt.worktree_path().join("new_file.txt"),
        "line1\nline2\nline3\n",
    )
    .unwrap();

    let dirty_until = apply_failed_worktree_retention(
        wt.worktree_path(),
        "job-dirty",
        Some("http-writer-1"),
        wt.base_head(),
        "timeout_after_edit",
        true,
        true,
        200_000,
    );
    assert_eq!(dirty_until, Some(200_000 + DIRTY_FAILED_RETENTION_TTL_MS));

    let manifest = read_artifact_manifest(wt.worktree_path()).expect("manifest written");
    assert_eq!(manifest.job_id, "job-dirty");
    assert_eq!(manifest.slot_id.as_deref(), Some("http-writer-1"));
    assert_eq!(manifest.base_head, wt.base_head());
    assert_eq!(manifest.failure_reason, "timeout_after_edit");
    assert_eq!(manifest.captured_at_ms, 200_000);
    assert!(manifest.dirty);
    assert_eq!(manifest.changed_files.len(), 2);

    let new_stat = manifest
        .changed_files
        .iter()
        .find(|f| f.path == "new_file.txt")
        .unwrap();
    assert_eq!(new_stat.added_lines, 3);
    assert_eq!(new_stat.deleted_lines, 0);
    assert_eq!(new_stat.size_bytes, 18);

    let src_stat = manifest
        .changed_files
        .iter()
        .find(|f| f.path == "src.rs")
        .unwrap();
    assert_eq!(src_stat.added_lines, 2);
    assert_eq!(src_stat.deleted_lines, 1);
    assert!(manifest.total_bytes > new_stat.size_bytes);

    let stamp: WorktreeOwnerStamp =
        serde_json::from_slice(&fs::read(wt.parent_dir().join(WORKTREE_OWNER_STAMP_FILE)).unwrap())
            .unwrap();
    assert_eq!(
        stamp.retained_failed_until_ms,
        Some(200_000 + DIRTY_FAILED_RETENTION_TTL_MS)
    );

    // Case 3: legacy fallback when switch disabled (30m TTL).
    let fallback_until = apply_failed_worktree_retention(
        wt.worktree_path(),
        "job-fallback",
        Some("http-writer-1"),
        wt.base_head(),
        "timeout",
        true,
        false,
        300_000,
    );
    assert_eq!(
        fallback_until,
        Some(300_000 + DEFAULT_FAILED_WORKTREE_TTL_MS)
    );

    // Keep compiler happy with mut binding if unused.
    wt.cleanup();
}

#[test]
fn lru_sweep_enforces_20_tree_cap_and_preserves_completed_and_active_trees() {
    let base = TempDir::new().unwrap();
    let now_ms = 1_000_000u64;

    let completed = write_fake_failed_wrapper(
        base.path(),
        "completed_keep",
        Some(now_ms - 5_000),
        true,
        64,
    );
    let active = write_fake_failed_wrapper(base.path(), "active_keep", None, false, 64);
    let expired =
        write_fake_failed_wrapper(base.path(), "expired_drop", Some(now_ms - 1_000), false, 64);

    let mut failed_wrappers = Vec::new();
    for i in 0..23u64 {
        let w = write_fake_failed_wrapper(
            base.path(),
            &format!("failed_{i:02}"),
            Some(now_ms + 10_000 + i * 1_000),
            false,
            128,
        );
        failed_wrappers.push(w);
    }

    let report = sweep_dirty_failed_worktrees_lru(
        base.path(),
        now_ms,
        DIRTY_FAILED_MAX_TREES,
        DIRTY_FAILED_MAX_BYTES,
    );
    assert_eq!(report.expired_removed, 1);
    assert_eq!(report.lru_count_removed, 3);
    assert_eq!(report.lru_bytes_removed, 0);
    assert_eq!(report.remaining_trees, 20);

    assert!(
        completed.exists(),
        "retained_completed must never be deleted"
    );
    assert!(active.exists(), "active tree must never be deleted");
    assert!(!expired.exists(), "expired tree must be deleted");

    for (i, w) in failed_wrappers.iter().enumerate() {
        if i < 3 {
            assert!(!w.exists(), "oldest failed tree {i} should be evicted");
        } else {
            assert!(w.exists(), "newer failed tree {i} should remain");
        }
    }
}

#[test]
fn lru_sweep_enforces_byte_cap_evicting_oldest_first() {
    let base = TempDir::new().unwrap();
    let now_ms = 5_000_000u64;

    let oldest =
        write_fake_failed_wrapper(base.path(), "wt_oldest", Some(now_ms + 10_000), false, 4096);
    let middle =
        write_fake_failed_wrapper(base.path(), "wt_middle", Some(now_ms + 20_000), false, 4096);
    let newest =
        write_fake_failed_wrapper(base.path(), "wt_newest", Some(now_ms + 30_000), false, 4096);

    let report = sweep_dirty_failed_worktrees_lru(base.path(), now_ms, 20, 9_500);
    assert_eq!(report.expired_removed, 0);
    assert_eq!(report.lru_count_removed, 0);
    assert_eq!(report.lru_bytes_removed, 1);
    assert_eq!(report.remaining_trees, 2);
    assert!(report.remaining_bytes <= 9_500);

    assert!(
        !oldest.exists(),
        "oldest tree should be evicted for byte cap"
    );
    assert!(middle.exists());
    assert!(newest.exists());

    // Also verify retry_support::sweep_expired_failed_worktrees integrates LRU sweep.
    let total_removed = sweep_expired_failed_worktrees(base.path(), now_ms + 25_000);
    assert_eq!(total_removed, 1);
    assert!(!middle.exists());
    assert!(newest.exists());
}
