//! Wave 1.3 tests: Zero-object-write conflict evidence cache in `axon-swarm`.

use std::path::Path;
use std::process::Command;

use axon_swarm::worktree_conflict_cache::{ConflictProbeOutcome, WorktreeConflictCache};
use tempfile::TempDir;

fn git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(repo)
        .args(args)
        .output()
        .expect("git spawn");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn swarm_conflict_cache_detects_conflict_and_caps_evidence() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path();
    git(repo, &["init", "-b", "main"]);
    git(repo, &["config", "user.name", "t"]);
    git(repo, &["config", "user.email", "t@example.invalid"]);
    git(repo, &["config", "core.autocrlf", "false"]);

    for i in 0..6 {
        std::fs::write(repo.join(format!("f{i}.txt")), "base\n").unwrap();
    }
    git(repo, &["add", "."]);
    git(repo, &["commit", "-m", "base"]);

    git(repo, &["checkout", "-b", "br"]);
    for i in 0..6 {
        std::fs::write(repo.join(format!("f{i}.txt")), "branch\n").unwrap();
    }
    git(repo, &["commit", "-am", "br"]);
    let br = git(repo, &["rev-parse", "HEAD"]);

    git(repo, &["checkout", "main"]);
    for i in 0..6 {
        std::fs::write(repo.join(format!("f{i}.txt")), "main\n").unwrap();
    }
    git(repo, &["commit", "-am", "main"]);
    let main = git(repo, &["rev-parse", "HEAD"]);

    let cache = WorktreeConflictCache::new();
    match cache.probe_conflict(repo, &main, &br).unwrap() {
        ConflictProbeOutcome::Conflict {
            evidence_files,
            cache_hit,
            ..
        } => {
            assert!(!cache_hit);
            assert!(evidence_files.len() <= 4);
            assert!(!evidence_files.is_empty());
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
}
