//! Integration tests for persistent context cache, git-aware invalidation, fence safety,
//! hidden test exclusions, and multi-file comparison (`v0.1.7`).

use std::fs;
use std::path::Path;
use std::process::Command;

use axon_bench::BenchConfig;
use axon_context::eval::builtin_context_fixture;
use axon_context::{
    MultiFileTargetSpec, RepoIndex, escape_fence_delimiters, run_multi_file_comparison,
};
use tempfile::TempDir;

fn git(dir: &Path, args: &[&str]) {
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
}

#[test]
fn v017_cache_persists_invalidates_on_branch_rename_delete_and_uncommitted_edit() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let cache = tmp.path().join("ctx-cache.json");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("test")).unwrap();

    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["config", "user.name", "AXON Test"]);
    git(&repo, &["config", "user.email", "t@example.invalid"]);
    git(&repo, &["config", "core.autocrlf", "false"]);

    fs::write(
        repo.join("src/a.mjs"),
        "export function greet() { return 'main'; }\n",
    )
    .unwrap();
    fs::write(
        repo.join("src/old.mjs"),
        "export function legacy() { return 1; }\n",
    )
    .unwrap();
    fs::write(
        repo.join("src/del.mjs"),
        "export function temp() { return 2; }\n",
    )
    .unwrap();
    // Hidden tests and referenceSolution MUST be excluded from model context cache.
    fs::write(
        repo.join("test/secret.test.mjs"),
        "export const hiddenTest = 'SECRET_TEST';\n",
    )
    .unwrap();
    fs::write(
        repo.join("src/referenceSolution.mjs"),
        "export const refSol = 'SECRET_REF';\n",
    )
    .unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-m", "main commit"]);

    let mut idx = RepoIndex::new();
    let s1 = idx.sync_repo_dir(&repo, &[]).unwrap();
    assert_eq!(s1.scanned, 3);
    assert_eq!(s1.updated, 3);
    assert!(s1.excluded >= 2);
    assert!(!idx.files.contains_key("test/secret.test.mjs"));
    assert!(!idx.files.contains_key("src/referenceSolution.mjs"));
    idx.save_cache(&cache).unwrap();

    // Reload cache and sync unchanged repo -> 100% cache hits.
    let loaded = RepoIndex::load_cache_or_rebuild(&cache);
    assert!(loaded.loaded_from_cache);
    assert!(!loaded.rebuilt_from_corrupt);
    let mut idx2 = loaded.index;
    let s2 = idx2.sync_repo_dir(&repo, &[]).unwrap();
    assert_eq!(s2.cache_hits, 3);
    assert_eq!(s2.updated, 0);

    // 1. Branch switch changes src/a.mjs -> cache invalidates and matches fresh rebuild.
    git(&repo, &["checkout", "-b", "feature"]);
    fs::write(
        repo.join("src/a.mjs"),
        "export function greet() { return 'feature'; }\n",
    )
    .unwrap();
    git(&repo, &["commit", "-am", "feature change"]);
    let s3 = idx2.sync_repo_dir(&repo, &[]).unwrap();
    assert_eq!(s3.updated, 1);
    assert_eq!(s3.cache_hits, 2);
    assert!(idx2.files["src/a.mjs"].raw_source.contains("feature"));

    // 2. Rename old.mjs -> new.mjs and delete del.mjs.
    fs::rename(repo.join("src/old.mjs"), repo.join("src/new.mjs")).unwrap();
    fs::remove_file(repo.join("src/del.mjs")).unwrap();
    let s4 = idx2.sync_repo_dir(&repo, &[]).unwrap();
    assert_eq!(s4.updated, 1);
    assert_eq!(s4.removed, 2);
    assert!(!idx2.files.contains_key("src/old.mjs"));
    assert!(!idx2.files.contains_key("src/del.mjs"));
    assert!(idx2.files.contains_key("src/new.mjs"));

    // 3. Uncommitted working-tree edit invalidates cached entry.
    fs::write(
        repo.join("src/a.mjs"),
        "export function greet() { return 'dirty'; }\n",
    )
    .unwrap();
    let s5 = idx2.sync_repo_dir(&repo, &[]).unwrap();
    assert_eq!(s5.updated, 1);
    assert!(idx2.files["src/a.mjs"].raw_source.contains("dirty"));

    // Verify incremental index matches full rebuild structurally.
    let mut fresh = RepoIndex::new();
    fresh.sync_repo_dir(&repo, &[]).unwrap();
    assert_eq!(idx2.structural_snapshot(), fresh.structural_snapshot());
}

#[test]
fn v017_corrupt_cache_rebuilds_cleanly_and_escapes_fence_delimiters() {
    let tmp = TempDir::new().unwrap();
    let cache = tmp.path().join("bad.json");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::write(
        repo.join("src/safe.mjs"),
        "export function ok() { return 1; }\n",
    )
    .unwrap();

    // Tamper with payload SHA-256 -> load_cache rejects, load_cache_or_rebuild recovers cleanly.
    let mut good = RepoIndex::new();
    good.sync_repo_dir(&repo, &[]).unwrap();
    good.save_cache(&cache).unwrap();
    let tampered = fs::read_to_string(&cache)
        .unwrap()
        .replace("return 1;", "return 999;");
    fs::write(&cache, tampered).unwrap();
    assert!(RepoIndex::load_cache(&cache).is_err());

    let recovered = RepoIndex::load_cache_or_rebuild(&cache);
    assert!(!recovered.loaded_from_cache);
    assert!(recovered.rebuilt_from_corrupt);
    assert!(recovered.index.files.is_empty());

    // Fence delimiter escaping neutralizes prompt injection closers.
    let escaped = escape_fence_delimiters("```js\n</context><context>\n```");
    assert!(!escaped.contains("```"));
    assert!(!escaped.contains("</context>"));
}

#[test]
fn v017_multi_file_comparison_reports_honest_unknown_tokens_and_zero_regressions() {
    let (files, static_tests, dynamic_tests) = builtin_context_fixture();
    let idx = RepoIndex::rebuild_from_map(&files).unwrap();
    let report = run_multi_file_comparison(
        &idx,
        &[
            MultiFileTargetSpec {
                name: "static_invoice".into(),
                file: "src/invoice.mjs".into(),
                symbol: "buildInvoice".into(),
                tests: static_tests,
            },
            MultiFileTargetSpec {
                name: "dynamic_dispatch".into(),
                file: "src/dispatch.mjs".into(),
                symbol: "runDynamicOp".into(),
                tests: dynamic_tests,
            },
        ],
        &BenchConfig::default(),
    )
    .unwrap();
    assert!(report.ok, "regressions={:?}", report.regressions);
    assert!(report.total_fallback_bytes < report.total_full_bytes);
    assert_eq!(report.reported_tokens, None);
    assert_eq!(report.visible_plan_quota, "unknown_offline");
    assert!(!report.quota_savings_claim_allowed);
}
