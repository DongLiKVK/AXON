//! Integration tests for the native Rust worktree pre-apply file-budget guard.

use std::fs;
use std::path::Path;
use std::process::Command;

use axon_pool::{IsolatedWorktree, PoolError, apply_candidate_worktree};
use serde_json::json;
use tempfile::TempDir;

fn git(dir: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir).args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            cmd.env_remove(&k);
        }
    }
    let out = cmd.output().expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(dir: &Path, files: &[(&str, &str)]) -> String {
    fs::create_dir_all(dir).expect("create repo dir");
    git(dir, &["init"]);
    git(dir, &["config", "user.name", "Test"]);
    git(dir, &["config", "user.email", "test@example.com"]);
    for (rel, body) in files {
        let p = dir.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).expect("create parent dir");
        }
        fs::write(&p, body).expect("write seed file");
    }
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "init"]);
    git(dir, &["rev-parse", "HEAD"])
}

fn default_budget_json(prod_ceilings: serde_json::Value) -> String {
    json!({
        "schema_version": 1,
        "limits": {
            "prod_warn_lines": 800,
            "prod_hard_lines": 1200,
            "inline_test_hard_lines": 300,
            "fn_hard_lines": 120
        },
        "scan_roots": ["crates", "axon-client-foundation"],
        "forbidden_filenames": [
            "utils.rs", "helpers.rs", "misc.rs", "common.rs", "extra.rs",
            "part1.rs", "part2.rs", "part3.rs", "part4.rs", "part5.rs",
            "part6.rs", "part7.rs", "part8.rs", "part9.rs"
        ],
        "prod_line_ceilings": prod_ceilings,
        "inline_test_ceilings": {},
        "long_fn_budgets": {},
        "crate_dependency_rules": {}
    })
    .to_string()
}

fn make_prod_rs(lines: usize) -> String {
    (0..lines)
        .map(|i| format!("pub const LINE_{i}: usize = {i};\n"))
        .collect()
}

#[test]
fn new_rs_over_prod_hard_limit_is_rejected_and_target_untouched() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );

    let owned = vec!["crates/demo/src/big.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    let cand_file = wt.worktree_path().join("crates/demo/src/big.rs");
    fs::write(&cand_file, make_prod_rs(1201)).unwrap();

    let err = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("1201") && msg.contains("1200")),
        "unexpected error: {err:?}"
    );
    assert!(!repo.join("crates/demo/src/big.rs").exists());
}

#[test]
fn ratcheted_file_growing_by_one_line_is_rejected() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({ "crates/demo/src/legacy.rs": 1300 }));
    let head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/legacy.rs", &make_prod_rs(1300)),
        ],
    );

    let owned = vec!["crates/demo/src/legacy.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/legacy.rs"),
        make_prod_rs(1301),
    )
    .unwrap();

    let err = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("1301") && msg.contains("1300")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        fs::read_to_string(repo.join("crates/demo/src/legacy.rs"))
            .unwrap()
            .lines()
            .count(),
        1300
    );
}

#[test]
fn ratcheted_file_shrinking_is_accepted_and_written() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({ "crates/demo/src/legacy.rs": 1300 }));
    let head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/legacy.rs", &make_prod_rs(1300)),
        ],
    );

    let owned = vec!["crates/demo/src/legacy.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/legacy.rs"),
        make_prod_rs(1250),
    )
    .unwrap();

    let report = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap();
    assert!(report.ok);
    assert_eq!(report.applied_files, owned);
    assert_eq!(
        fs::read_to_string(repo.join("crates/demo/src/legacy.rs"))
            .unwrap()
            .lines()
            .count(),
        1250
    );
}

#[test]
fn forbidden_filename_utils_rs_is_rejected() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );

    let owned = vec!["crates/demo/src/utils.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/utils.rs"),
        "pub fn help() {}\n",
    )
    .unwrap();

    let err = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("utils.rs")),
        "unexpected error: {err:?}"
    );
    assert!(!repo.join("crates/demo/src/utils.rs").exists());
}

#[test]
fn inline_cfg_test_over_hard_limit_is_rejected() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );

    let mut content = String::from("pub fn ok() -> usize { 1 }\n\n#[cfg(test)]\nmod tests {\n");
    for i in 0..300 {
        content.push_str(&format!("    #[test]\n    fn t_{i}() {{}}\n"));
    }
    content.push_str("}\n");

    let owned = vec!["crates/demo/src/lib.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(wt.worktree_path().join("crates/demo/src/lib.rs"), &content).unwrap();

    let err = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("inline test") && msg.contains("300")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        fs::read_to_string(repo.join("crates/demo/src/lib.rs")).unwrap(),
        "pub fn ok() {}\n"
    );
}

#[test]
fn candidate_raising_budget_ceiling_in_same_patch_is_still_rejected() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );

    let owned = vec![
        "scripts/file_budget.json".to_string(),
        "crates/demo/src/big.rs".to_string(),
    ];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    let raised_budget = default_budget_json(json!({ "crates/demo/src/big.rs": 5000 }));
    fs::write(
        wt.worktree_path().join("scripts/file_budget.json"),
        &raised_budget,
    )
    .unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/big.rs"),
        make_prod_rs(1201),
    )
    .unwrap();

    let err = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("1201") && msg.contains("1200")),
        "unexpected error: {err:?}"
    );
    assert!(!repo.join("crates/demo/src/big.rs").exists());
    assert_eq!(
        fs::read_to_string(repo.join("scripts/file_budget.json")).unwrap(),
        budget
    );
}

#[test]
fn repo_without_file_budget_json_applies_normally() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let head = init_repo(&repo, &[("crates/demo/src/lib.rs", "pub fn ok() {}\n")]);

    let owned = vec!["crates/demo/src/big.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/big.rs"),
        make_prod_rs(1201),
    )
    .unwrap();

    let report = apply_candidate_worktree(
        &repo,
        wt.worktree_path(),
        &wt_base,
        &owned,
        Some(&head),
        false,
    )
    .unwrap();
    assert!(report.ok);
    assert_eq!(report.applied_files, owned);
    assert_eq!(
        fs::read_to_string(repo.join("crates/demo/src/big.rs"))
            .unwrap()
            .lines()
            .count(),
        1201
    );
}
