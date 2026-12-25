//! Wave 1.3 tests: Zero-object-write conflict evidence cache in `axon-pool`.

use std::path::Path;
use std::process::Command;

use axon_pool::worktree_conflict_cache::{
    ConflictProbeOutcome, MAX_CACHED_EVIDENCE_FILES, MAX_INTERSECTION_PROBE_FILES,
    WorktreeConflictCache,
};
use tempfile::TempDir;

fn git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(repo)
        .args(args)
        .output()
        .expect("git spawn");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(dir: &Path) {
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "t"]);
    git(dir, &["config", "user.email", "t@example.invalid"]);
    git(dir, &["config", "core.autocrlf", "false"]);
}

fn count_git_objects(repo: &Path) -> usize {
    let obj_dir = repo.join(".git/objects");
    let mut count = 0usize;
    if let Ok(entries) = std::fs::read_dir(obj_dir) {
        for e in entries.flatten() {
            let name = e.file_name();
            let s = name.to_string_lossy();
            if s.len() == 2 && s.bytes().all(|b| b.is_ascii_hexdigit()) && e.path().is_dir() {
                count += std::fs::read_dir(e.path())
                    .map(|rd| rd.filter_map(Result::ok).count())
                    .unwrap_or(0);
            }
        }
    }
    count
}

#[test]
fn zero_object_write_cache_reuse_invalidation_and_legacy_fallback() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path();
    init_repo(repo);

    std::fs::write(repo.join("shared.txt"), "line1\nline2\nline3\n").unwrap();
    std::fs::write(repo.join("other.txt"), "base\n").unwrap();
    git(repo, &["add", "."]);
    git(repo, &["commit", "-m", "base"]);

    git(repo, &["checkout", "-b", "branch"]);
    std::fs::write(repo.join("shared.txt"), "branch-edit\nline2\nline3\n").unwrap();
    git(repo, &["commit", "-am", "branch edit"]);
    let branch_sha = git(repo, &["rev-parse", "HEAD"]);

    git(repo, &["checkout", "main"]);
    std::fs::write(repo.join("shared.txt"), "main-edit\nline2\nline3\n").unwrap();
    git(repo, &["commit", "-am", "main edit"]);
    let base1 = git(repo, &["rev-parse", "HEAD"]);

    let objects_before = count_git_objects(repo);
    let cache = WorktreeConflictCache::new();
    let first = cache.probe_conflict(repo, &base1, &branch_sha).unwrap();
    let objects_after = count_git_objects(repo);
    assert_eq!(
        objects_before, objects_after,
        "probe must write ZERO git objects"
    );

    match first {
        ConflictProbeOutcome::Conflict {
            evidence_files,
            cache_hit,
            ..
        } => {
            assert!(!cache_hit);
            assert_eq!(evidence_files.len(), 1);
            assert_eq!(evidence_files[0].path, "shared.txt");
            assert!(evidence_files.len() <= MAX_CACHED_EVIDENCE_FILES);
        }
        other => panic!("expected Conflict, got {other:?}"),
    }

    // Exact cache hit.
    match cache.probe_conflict(repo, &base1, &branch_sha).unwrap() {
        ConflictProbeOutcome::Conflict { cache_hit, .. } => assert!(cache_hit),
        other => panic!("expected cached Conflict, got {other:?}"),
    }

    // Base advances on unrelated file; .gitattributes and evidence file unchanged -> reuse!
    std::fs::write(repo.join("other.txt"), "updated\n").unwrap();
    git(repo, &["commit", "-am", "unrelated advance"]);
    let base2 = git(repo, &["rev-parse", "HEAD"]);
    match cache.probe_conflict(repo, &base2, &branch_sha).unwrap() {
        ConflictProbeOutcome::Conflict { cache_hit, .. } => assert!(cache_hit),
        other => panic!("expected reused Conflict across base advance, got {other:?}"),
    }

    // Legacy fallback mode works and writes zero git objects.
    let obj_before_leg = count_git_objects(repo);
    let fresh = WorktreeConflictCache::new();
    match fresh
        .probe_with_mode(repo, &base2, &branch_sha, true)
        .unwrap()
    {
        ConflictProbeOutcome::Conflict {
            used_legacy_fallback,
            ..
        } => assert!(used_legacy_fallback),
        other => panic!("expected legacy fallback Conflict, got {other:?}"),
    }
    assert_eq!(obj_before_leg, count_git_objects(repo));

    // .gitattributes change with merge=union invalidates cache and yields NeedsFullMergeCheck.
    std::fs::write(repo.join(".gitattributes"), "shared.txt merge=union\n").unwrap();
    git(repo, &["add", ".gitattributes"]);
    git(repo, &["commit", "-m", "add union attr"]);
    let base3 = git(repo, &["rev-parse", "HEAD"]);
    match cache.probe_conflict(repo, &base3, &branch_sha).unwrap() {
        ConflictProbeOutcome::NeedsFullMergeCheck {
            skipped_merge_attr, ..
        } => {
            assert_eq!(skipped_merge_attr, vec!["shared.txt"]);
        }
        other => panic!("expected NeedsFullMergeCheck after merge=union, got {other:?}"),
    }
    assert_eq!(MAX_INTERSECTION_PROBE_FILES, 16);
}
