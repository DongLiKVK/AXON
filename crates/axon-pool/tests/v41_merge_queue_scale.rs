use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use axon_pool::{
    BuildCachePool, MergeLandingOutcome, MergeLandingRequest, RepoMergeQueueRegistry,
    commit_wave_to_staging, default_protected_branches, init_staging_ref,
    land_staging_batch_with_report, land_staging_mission,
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

fn build_verify_script(counter_path: &Path) -> String {
    let counter_fwd = counter_path.to_string_lossy().replace('\\', "/");
    let counter_json = serde_json::to_string(&counter_fwd).expect("serialize counter path");
    format!(
        r#"import fs from "node:fs";
import path from "node:path";

const counterPath = {counter_json};
let count = 0;
if (fs.existsSync(counterPath)) {{
  const raw = fs.readFileSync(counterPath, "utf8").trim();
  if (raw.length > 0) {{
    count = Number.parseInt(raw, 10) || 0;
  }}
}}
fs.writeFileSync(counterPath, String(count + 1), "utf8");

for (const dir of [".", "src"]) {{
  if (!fs.existsSync(dir)) continue;
  for (const entry of fs.readdirSync(dir, {{ withFileTypes: true }})) {{
    if (entry.isFile() && entry.name.endsWith(".txt")) {{
      const full = path.join(dir, entry.name);
      const text = fs.readFileSync(full, "utf8");
      if (text.includes("BROKEN")) {{
        process.stderr.write(`BROKEN marker found in ${{full}}\n`);
        process.exit(1);
      }}
    }}
  }}
}}
process.exit(0);
"#
    )
}

fn init_repo_with_verify(
    extra_files: &[(&str, &str)],
) -> (TempDir, PathBuf, PathBuf, String, PathBuf) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo_root = tmp.path().join("repo");
    let wt_base = tmp.path().join("worktrees");
    let counter_path = tmp.path().join("verify_counter.txt");
    fs::create_dir_all(&repo_root).expect("create repo dir");
    fs::create_dir_all(&wt_base).expect("create wt base dir");

    git_cmd(&repo_root, &["init", "-b", "main"]);
    git_cmd(&repo_root, &["config", "core.autocrlf", "false"]);
    fs::write(
        repo_root.join("verify.mjs"),
        build_verify_script(&counter_path),
    )
    .expect("write verify.mjs");

    for (rel, content) in extra_files {
        let full = repo_root.join(rel);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&full, content).expect("write initial file");
    }
    git_cmd(&repo_root, &["add", "-A"]);
    git_cmd(&repo_root, &["commit", "-m", "initial commit"]);
    let head = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);
    (tmp, repo_root, wt_base, head, counter_path)
}

fn read_verify_counter(counter_path: &Path) -> usize {
    fs::read_to_string(counter_path)
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .unwrap_or(0)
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

fn create_staging_change(
    repo_root: &Path,
    wt_base: &Path,
    base_head: &str,
    mission_id: &str,
    file_rel: &str,
    content: &str,
    verify_cmd: Option<&str>,
) -> MergeLandingRequest {
    init_staging_ref(repo_root, mission_id, base_head).expect("init staging ref");
    let wt_dir = create_worker_worktree(repo_root, wt_base, &format!("wt_{mission_id}"), base_head);
    let full = wt_dir.join(file_rel);
    if let Some(parent) = full.parent() {
        fs::create_dir_all(parent).expect("create parent dir");
    }
    fs::write(&full, content).expect("write staging change");
    commit_wave_to_staging(
        repo_root,
        wt_base,
        mission_id,
        &wt_dir,
        &[file_rel.to_string()],
        &format!("wave {mission_id}: {file_rel}"),
    )
    .expect("commit wave to staging");
    remove_worker_worktree(repo_root, &wt_dir);

    MergeLandingRequest {
        mission_id: mission_id.to_string(),
        repo_root: repo_root.to_path_buf(),
        worktree_base_dir: wt_base.to_path_buf(),
        base_head: base_head.to_string(),
        commit_message: format!("land {mission_id}"),
        protected_branches: default_protected_branches(),
        verify_command: verify_cmd.map(str::to_string),
        verify_timeout_ms: 30_000,
        cargo_target_dir: None,
        now_ms: 1_000,
        skip_sync_map: false,
    }
}

fn count_worktrees(repo_root: &Path) -> usize {
    git_cmd(repo_root, &["worktree", "list", "--porcelain"])
        .lines()
        .filter(|line| line.starts_with("worktree "))
        .count()
}

#[test]
fn mission_build_cache_decoupled_for_non_verify_missions() {
    let (_tmp, repo_root, wt_base, base_head) = init_repo(&[("readme.txt", "base\n")]);
    let pool = BuildCachePool::new(wt_base.join("build-cache"), 1);

    let guard = pool
        .try_acquire(&repo_root)
        .expect("acquire sole slot")
        .expect("slot 0 available");
    assert_eq!(pool.in_use_count(), 1);

    let req = create_staging_change(
        &repo_root,
        &wt_base,
        &base_head,
        "m_no_verify",
        "notes.txt",
        "non-verify mission payload\n",
        None,
    );
    assert!(req.verify_command.is_none());
    assert!(req.cargo_target_dir.is_none());

    let registry = RepoMergeQueueRegistry::new();
    let outcome = land_staging_mission(&registry, &req, None).expect("land non-verify mission");
    assert!(
        matches!(outcome, MergeLandingOutcome::Merged { .. }),
        "expected Merged without waiting on build cache, got {outcome:?}"
    );
    assert!(
        pool.try_acquire(&repo_root)
            .expect("try_acquire while sole slot held")
            .is_none(),
        "sole build cache slot should still be held"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("notes.txt")).expect("read notes.txt"),
        "non-verify mission payload\n"
    );

    drop(guard);
    assert_eq!(pool.in_use_count(), 0);
    assert_eq!(count_worktrees(&repo_root), 1);
}

#[test]
fn batch_landing_20_disjoint_missions_single_verify_and_preserves_wip() {
    let (_tmp, repo_root, wt_base, base_head, counter_path) =
        init_repo_with_verify(&[("user_wip.txt", "wip-initial\n")]);

    let dirty_wip = b"wip-dirty-local-edit\nline2\n";
    let untracked_payload = b"untracked-binary-safe-payload\n";
    fs::write(repo_root.join("user_wip.txt"), dirty_wip).expect("write dirty user_wip.txt");
    fs::write(repo_root.join("untracked.tmp"), untracked_payload).expect("write untracked.tmp");

    let reqs: Vec<MergeLandingRequest> = (0..20)
        .map(|i| {
            create_staging_change(
                &repo_root,
                &wt_base,
                &base_head,
                &format!("m_{i:02}"),
                &format!("f{i:02}.txt"),
                &format!("mission {i:02} ok\n"),
                Some("node verify.mjs"),
            )
        })
        .collect();

    let registry = RepoMergeQueueRegistry::new();
    let report = land_staging_batch_with_report(&registry, &reqs).expect("batch land 20");

    assert_eq!(report.items.len(), 20);
    for item in &report.items {
        assert!(
            matches!(item.outcome, MergeLandingOutcome::Merged { .. }),
            "expected Merged for {}, got {:?}",
            item.mission_id,
            item.outcome
        );
    }
    assert_eq!(report.verify_invocations, 1);
    assert_eq!(read_verify_counter(&counter_path), 1);
    assert!(!report.bisected);
    assert_eq!(report.batch_merged_count, 20);

    assert_eq!(
        fs::read(repo_root.join("user_wip.txt")).expect("read user_wip.txt"),
        dirty_wip
    );
    assert_eq!(
        fs::read(repo_root.join("untracked.tmp")).expect("read untracked.tmp"),
        untracked_payload
    );
    assert_eq!(count_worktrees(&repo_root), 1);

    let metrics = registry.metrics_snapshot(&repo_root);
    assert_eq!(metrics.merged_count, 20);
    assert_eq!(metrics.batch_runs, 1);
    assert_eq!(metrics.batch_merged_count, 20);
    assert_eq!(metrics.current_in_queue, 0);
}

#[test]
fn batch_landing_bisects_failing_mission_and_merges_healthy_peers() {
    let (_tmp, repo_root, wt_base, base_head, _counter_path) = init_repo_with_verify(&[]);

    let reqs: Vec<MergeLandingRequest> = (0..8)
        .map(|i| {
            let content = if i == 4 {
                "BROKEN\n".to_string()
            } else {
                format!("healthy mission {i}\n")
            };
            create_staging_change(
                &repo_root,
                &wt_base,
                &base_head,
                &format!("m{i}"),
                &format!("m{i}.txt"),
                &content,
                Some("node verify.mjs"),
            )
        })
        .collect();

    let registry = RepoMergeQueueRegistry::new();
    let report = land_staging_batch_with_report(&registry, &reqs).expect("batch land with bisect");

    assert!(report.bisected, "expected bisection to run");
    assert_eq!(report.items.len(), 8);
    assert!(
        report.verify_invocations < 8,
        "expected verify_invocations < 8 via bisection, got {}",
        report.verify_invocations
    );

    let mut merged = 0usize;
    let mut failed_m4 = false;
    for item in &report.items {
        match &item.outcome {
            MergeLandingOutcome::Merged { .. } => {
                assert_ne!(item.mission_id, "m4", "m4 must not merge onto main");
                merged += 1;
            }
            MergeLandingOutcome::LandedOnBranch { reason, .. } => {
                assert_eq!(item.mission_id, "m4");
                assert_eq!(reason, "post_merge_verify_failed");
                failed_m4 = true;
            }
        }
    }
    assert_eq!(merged, 7);
    assert!(failed_m4, "expected m4 to fall back to branch");
    assert!(
        !repo_root.join("m4.txt").exists(),
        "broken m4.txt must not be present on main"
    );

    let metrics = registry.metrics_snapshot(&repo_root);
    assert!(
        metrics.batch_bisections >= 1,
        "expected batch_bisections >= 1, got {}",
        metrics.batch_bisections
    );
    assert_eq!(metrics.verify_failed_count, 1);
    assert_eq!(count_worktrees(&repo_root), 1);
}

#[test]
fn batch_landing_overlapping_files_zero_conflict_misallowance() {
    let (_tmp, repo_root, wt_base, base_head) = init_repo(&[("shared.txt", "base\n")]);

    let reqs = vec![
        create_staging_change(
            &repo_root,
            &wt_base,
            &base_head,
            "m_a",
            "shared.txt",
            "a\n",
            None,
        ),
        create_staging_change(
            &repo_root,
            &wt_base,
            &base_head,
            "m_b",
            "shared.txt",
            "b\n",
            None,
        ),
        create_staging_change(
            &repo_root, &wt_base, &base_head, "m_c", "c.txt", "c\n", None,
        ),
        create_staging_change(
            &repo_root, &wt_base, &base_head, "m_d", "d.txt", "d\n", None,
        ),
    ];

    let registry = RepoMergeQueueRegistry::new();
    let report = land_staging_batch_with_report(&registry, &reqs).expect("batch land overlap");

    assert_eq!(report.items.len(), 4);
    for item in &report.items {
        match item.mission_id.as_str() {
            "m_a" | "m_c" | "m_d" => {
                assert!(
                    matches!(item.outcome, MergeLandingOutcome::Merged { .. }),
                    "expected Merged for {}, got {:?}",
                    item.mission_id,
                    item.outcome
                );
            }
            "m_b" => match &item.outcome {
                MergeLandingOutcome::LandedOnBranch { reason, .. } => {
                    assert_eq!(reason, "merge_conflict");
                }
                other => {
                    panic!("expected LandedOnBranch(merge_conflict) for m_b, got {other:?}")
                }
            },
            other => panic!("unexpected mission_id in report: {other}"),
        }
    }

    assert_eq!(
        fs::read_to_string(repo_root.join("shared.txt")).expect("read shared.txt"),
        "a\n"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("c.txt")).expect("read c.txt"),
        "c\n"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("d.txt")).expect("read d.txt"),
        "d\n"
    );

    let metrics = registry.metrics_snapshot(&repo_root);
    assert!(
        metrics.conflict_fallback_count >= 1,
        "expected conflict_fallback_count >= 1, got {}",
        metrics.conflict_fallback_count
    );
    assert_eq!(count_worktrees(&repo_root), 1);
}

#[test]
fn concurrent_20_threads_merge_queue_telemetry_and_zero_leaks() {
    let (_tmp, repo_root, wt_base, base_head) = init_repo(&[("user_wip.txt", "wip-base\n")]);

    let reqs: Vec<MergeLandingRequest> = (0..20)
        .map(|i| {
            create_staging_change(
                &repo_root,
                &wt_base,
                &base_head,
                &format!("t{i:02}"),
                &format!("t{i:02}.txt"),
                &format!("thread {i:02} ok\n"),
                None,
            )
        })
        .collect();

    let dirty_wip = b"wip-concurrent-uncommitted\n";
    fs::write(repo_root.join("user_wip.txt"), dirty_wip).expect("write dirty user_wip.txt");

    let registry = Arc::new(RepoMergeQueueRegistry::new());
    let barrier = Arc::new(Barrier::new(20));

    let mut handles = Vec::with_capacity(20);
    for req in reqs {
        let reg = Arc::clone(&registry);
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            bar.wait();
            land_staging_mission(&reg, &req, None)
        }));
    }

    for (idx, handle) in handles.into_iter().enumerate() {
        let outcome = handle
            .join()
            .expect("worker thread panicked")
            .unwrap_or_else(|e| panic!("thread {idx} failed to land: {e}"));
        assert!(
            matches!(outcome, MergeLandingOutcome::Merged { .. }),
            "expected Merged for thread {idx}, got {outcome:?}"
        );
    }

    let metrics = registry.metrics_snapshot(&repo_root);
    assert_eq!(metrics.total_landings, 20);
    assert_eq!(metrics.merged_count, 20);
    assert!(
        metrics.peak_in_queue >= 2,
        "expected peak_in_queue >= 2 under 20-thread contention, got {}",
        metrics.peak_in_queue
    );
    assert_eq!(metrics.current_in_queue, 0);
    assert_eq!(count_worktrees(&repo_root), 1);
    assert_eq!(
        fs::read(repo_root.join("user_wip.txt")).expect("read user_wip.txt"),
        dirty_wip
    );
}

#[test]
fn batch_landing_50_disjoint_workers_single_verify_throughput() {
    let (_tmp, repo_root, wt_base, base_head, counter_path) = init_repo_with_verify(&[]);

    let reqs: Vec<MergeLandingRequest> = (0..50)
        .map(|i| {
            create_staging_change(
                &repo_root,
                &wt_base,
                &base_head,
                &format!("w{i:02}"),
                &format!("w{i:02}.txt"),
                &format!("worker {i:02} ok\n"),
                Some("node verify.mjs"),
            )
        })
        .collect();

    let registry = RepoMergeQueueRegistry::new();
    let start = Instant::now();
    let report = land_staging_batch_with_report(&registry, &reqs).expect("batch land 50");
    let elapsed = start.elapsed();

    assert_eq!(report.items.len(), 50);
    for item in &report.items {
        assert!(
            matches!(item.outcome, MergeLandingOutcome::Merged { .. }),
            "expected Merged for {}, got {:?}",
            item.mission_id,
            item.outcome
        );
    }
    assert_eq!(report.verify_invocations, 1);
    assert_eq!(read_verify_counter(&counter_path), 1);
    assert_eq!(count_worktrees(&repo_root), 1);

    let elapsed_ms = elapsed.as_millis();
    let merges_per_sec = 50.0 / elapsed.as_secs_f64().max(1e-6);
    let metrics = registry.metrics_snapshot(&repo_root);
    println!(
        "BATCH_50_THROUGHPUT elapsed_ms={elapsed_ms} merges_per_sec={merges_per_sec:.2} metrics={metrics:?}"
    );
}
