use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use axon_pool::worktree::IsolatedWorktree;

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run_git(dir: &Path, args: &[&str]) {
    let output = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .expect("failed to launch git");
    assert!(
        output.status.success(),
        "git {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn make_temp_root() -> TempDirGuard {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "axon-pool-wt-concurrent-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&root).expect("create temp root");
    TempDirGuard(root)
}

#[test]
fn concurrent_worktree_add_succeeds_for_four_threads() {
    let temp = make_temp_root();
    let repo_path = temp.0.join("repo");
    let base_dir = temp.0.join("worktrees");
    fs::create_dir_all(&repo_path).expect("create repo dir");
    fs::create_dir_all(&base_dir).expect("create worktree base dir");

    run_git(&repo_path, &["init"]);
    run_git(&repo_path, &["config", "user.name", "Axon Test"]);
    run_git(&repo_path, &["config", "user.email", "axon@example.com"]);
    fs::write(repo_path.join("README.md"), "hello concurrent worktrees\n").expect("write readme");
    run_git(&repo_path, &["add", "README.md"]);
    run_git(&repo_path, &["commit", "-m", "initial commit"]);

    const THREADS: usize = 4;
    let barrier = Arc::new(Barrier::new(THREADS));
    let mut handles = Vec::with_capacity(THREADS);

    for _ in 0..THREADS {
        let repo = repo_path.clone();
        let base = base_dir.clone();
        let start = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            start.wait();
            IsolatedWorktree::create(&repo, &base)
        }));
    }

    let mut worktrees = Vec::with_capacity(THREADS);
    for handle in handles {
        let wt = handle
            .join()
            .expect("worker thread panicked")
            .expect("concurrent IsolatedWorktree::create should succeed");
        worktrees.push(wt);
    }

    let mut distinct_paths = BTreeSet::new();
    for wt in &worktrees {
        let wt_path = wt.worktree_path().to_path_buf();
        assert!(
            wt_path.join(".git").exists(),
            "expected .git inside worktree {}",
            wt_path.display()
        );
        assert!(
            distinct_paths.insert(wt_path),
            "concurrent worktrees must have distinct paths"
        );
    }
    assert_eq!(distinct_paths.len(), THREADS);

    for wt in &worktrees {
        wt.cleanup();
        assert!(
            !wt.worktree_path().exists(),
            "worktree {} should be removed after cleanup",
            wt.worktree_path().display()
        );
    }
}
