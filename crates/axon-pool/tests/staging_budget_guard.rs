//! Integration tests for Stage 1 staging, long-function, referee-lock, and pre-write guidance guards.

use std::fs;
use std::path::Path;
use std::process::Command;

use axon_pool::mission_exec::{format_file_budget_guidance, inject_file_budget_guidance};
use axon_pool::staging;
use axon_pool::{
    IsolatedWorktree, PROTECTED_REFEREE_PATHS, PoolError, commit_wave_to_staging,
    detect_long_prod_functions, init_staging_ref, is_referee_protected_path,
    validate_candidate_writes_with_mode, validate_referee_protection,
};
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
    budget_json_with_long_fns(prod_ceilings, json!({}))
}

fn budget_json_with_long_fns(
    prod_ceilings: serde_json::Value,
    long_fn_budgets: serde_json::Value,
) -> String {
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
        "long_fn_budgets": long_fn_budgets,
        "crate_dependency_rules": {}
    })
    .to_string()
}

fn make_prod_rs(lines: usize) -> String {
    (0..lines)
        .map(|i| format!("pub const LINE_{i}: usize = {i};\n"))
        .collect()
}

fn make_prod_fn(name: &str, total_lines: usize) -> String {
    assert!(total_lines >= 3, "function needs at least 3 lines");
    let body_lines = total_lines - 3;
    let mut s = format!("pub fn {name}() -> usize {{\n");
    for i in 0..body_lines {
        s.push_str(&format!("    let _x{i} = {i};\n"));
    }
    s.push_str("    0\n}\n");
    s
}

// ============================================================================
// 1. commit_wave_to_staging file-budget guards
// ============================================================================

#[test]
fn staging_rejects_new_rs_over_prod_hard_limit_and_keeps_base_head() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let base_head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );
    let mission_id = "m_stg_over_limit";
    let staging_ref = staging::staging_ref_name(mission_id).unwrap();
    init_staging_ref(&repo, mission_id, &base_head).unwrap();

    let owned = vec!["crates/demo/src/big.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/big.rs"),
        make_prod_rs(1201),
    )
    .unwrap();

    let err = commit_wave_to_staging(
        &repo,
        &wt_base,
        mission_id,
        wt.worktree_path(),
        &owned,
        "wave: oversized new file",
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("1201") && msg.contains("1200")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        staging::ref_exists(&repo, &staging_ref).unwrap().as_deref(),
        Some(base_head.as_str())
    );
}

#[test]
fn staging_rejects_ratcheted_file_growing_by_one_line() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({ "crates/demo/src/legacy.rs": 1300 }));
    let base_head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/legacy.rs", &make_prod_rs(1300)),
        ],
    );
    let mission_id = "m_stg_ratchet";
    let staging_ref = staging::staging_ref_name(mission_id).unwrap();
    init_staging_ref(&repo, mission_id, &base_head).unwrap();

    let owned = vec!["crates/demo/src/legacy.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/legacy.rs"),
        make_prod_rs(1301),
    )
    .unwrap();

    let err = commit_wave_to_staging(
        &repo,
        &wt_base,
        mission_id,
        wt.worktree_path(),
        &owned,
        "wave: grow ratcheted file",
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("1301") && msg.contains("1300")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        staging::ref_exists(&repo, &staging_ref).unwrap().as_deref(),
        Some(base_head.as_str())
    );
}

#[test]
fn staging_rejects_forbidden_filename_utils_rs() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let base_head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );
    let mission_id = "m_stg_utils";
    let staging_ref = staging::staging_ref_name(mission_id).unwrap();
    init_staging_ref(&repo, mission_id, &base_head).unwrap();

    let owned = vec!["crates/demo/src/utils.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/utils.rs"),
        "pub fn help() {}\n",
    )
    .unwrap();

    let err = commit_wave_to_staging(
        &repo,
        &wt_base,
        mission_id,
        wt.worktree_path(),
        &owned,
        "wave: forbidden utils.rs",
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("utils.rs")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        staging::ref_exists(&repo, &staging_ref).unwrap().as_deref(),
        Some(base_head.as_str())
    );
}

#[test]
fn staging_rejects_inline_cfg_test_over_hard_limit() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let base_head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );
    let mission_id = "m_stg_inline_test";
    let staging_ref = staging::staging_ref_name(mission_id).unwrap();
    init_staging_ref(&repo, mission_id, &base_head).unwrap();

    let mut content = String::from("pub fn ok() -> usize { 1 }\n\n#[cfg(test)]\nmod tests {\n");
    for i in 0..300 {
        content.push_str(&format!("    #[test]\n    fn t_{i}() {{}}\n"));
    }
    content.push_str("}\n");

    let owned = vec!["crates/demo/src/lib.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(wt.worktree_path().join("crates/demo/src/lib.rs"), &content).unwrap();

    let err = commit_wave_to_staging(
        &repo,
        &wt_base,
        mission_id,
        wt.worktree_path(),
        &owned,
        "wave: huge inline test",
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("inline test") && msg.contains("300")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        staging::ref_exists(&repo, &staging_ref).unwrap().as_deref(),
        Some(base_head.as_str())
    );
}

#[test]
fn staging_rejects_candidate_raising_budget_json_in_same_patch() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let base_head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() {}\n"),
        ],
    );
    let mission_id = "m_stg_tamper_budget";
    let staging_ref = staging::staging_ref_name(mission_id).unwrap();
    init_staging_ref(&repo, mission_id, &base_head).unwrap();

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

    let err = commit_wave_to_staging(
        &repo,
        &wt_base,
        mission_id,
        wt.worktree_path(),
        &owned,
        "wave: raise budget + big file",
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("1201") && msg.contains("1200")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        staging::ref_exists(&repo, &staging_ref).unwrap().as_deref(),
        Some(base_head.as_str())
    );
}

#[test]
fn staging_accepts_valid_small_change_and_advances_ref() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let budget = default_budget_json(json!({}));
    let base_head = init_repo(
        &repo,
        &[
            ("scripts/file_budget.json", &budget),
            ("crates/demo/src/lib.rs", "pub fn ok() -> usize { 1 }\n"),
        ],
    );
    let mission_id = "m_stg_valid";
    let staging_ref = staging::staging_ref_name(mission_id).unwrap();
    init_staging_ref(&repo, mission_id, &base_head).unwrap();

    let owned = vec!["crates/demo/src/lib.rs".to_string()];
    let wt = IsolatedWorktree::create_for_owned(&repo, &wt_base, &owned).unwrap();
    fs::write(
        wt.worktree_path().join("crates/demo/src/lib.rs"),
        "pub fn ok() -> usize { 42 }\n",
    )
    .unwrap();

    let commit = commit_wave_to_staging(
        &repo,
        &wt_base,
        mission_id,
        wt.worktree_path(),
        &owned,
        "wave: valid small change",
    )
    .unwrap();
    assert_eq!(commit.staging_ref, staging_ref);
    assert_eq!(commit.parent_sha, base_head);
    assert_ne!(commit.commit_sha, base_head);
    assert_eq!(commit.changed_files, owned);
    assert_eq!(
        staging::ref_exists(&repo, &staging_ref).unwrap().as_deref(),
        Some(commit.commit_sha.as_str())
    );
}

// ============================================================================
// 2. Native Rust > 120-line production function guard
// ============================================================================

#[test]
fn long_fn_guard_rejects_new_121_line_prod_fn_and_allows_120_line_fn() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("scripts")).unwrap();
    fs::write(
        repo.join("scripts/file_budget.json"),
        default_budget_json(json!({})),
    )
    .unwrap();

    let ok_src = make_prod_fn("exact_120", 120);
    assert!(detect_long_prod_functions(&ok_src, 120).is_empty());
    validate_candidate_writes_with_mode(
        &repo,
        &[("crates/demo/src/ok.rs".into(), ok_src.into_bytes())],
        false,
    )
    .unwrap();

    let bad_src = make_prod_fn("too_long_121", 121);
    let found = detect_long_prod_functions(&bad_src, 120);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].name, "too_long_121");
    assert_eq!(found[0].lines, 121);

    let err = validate_candidate_writes_with_mode(
        &repo,
        &[("crates/demo/src/bad.rs".into(), bad_src.into_bytes())],
        false,
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            PoolError::Worktree(ref msg)
                if msg.contains("too_long_121(121L@L1)") && msg.contains("budget count=0, max_lines=0")
        ),
        "unexpected error: {err:?}"
    );
}

#[test]
fn long_fn_guard_enforces_ratcheted_count_and_max_lines_budgets() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("scripts")).unwrap();
    let budget = budget_json_with_long_fns(
        json!({}),
        json!({
            "crates/demo/src/legacy.rs": { "count": 1, "max_lines": 150 }
        }),
    );
    fs::write(repo.join("scripts/file_budget.json"), budget).unwrap();

    // Exact budget (count=1, max_lines=150) is allowed.
    let exact_src = make_prod_fn("legacy_exact", 150);
    validate_candidate_writes_with_mode(
        &repo,
        &[("crates/demo/src/legacy.rs".into(), exact_src.into_bytes())],
        false,
    )
    .unwrap();

    // +1 count (2 long functions, each 125 lines <= 150) is rejected.
    let mut plus_one_count = make_prod_fn("legacy_a", 125);
    plus_one_count.push('\n');
    plus_one_count.push_str(&make_prod_fn("legacy_b", 125));
    let err_count = validate_candidate_writes_with_mode(
        &repo,
        &[(
            "crates/demo/src/legacy.rs".into(),
            plus_one_count.into_bytes(),
        )],
        false,
    )
    .unwrap_err();
    assert!(
        matches!(
            err_count,
            PoolError::Worktree(ref msg)
                if msg.contains("2 long prod fn(s)") && msg.contains("budget count=1, max_lines=150")
        ),
        "unexpected error: {err_count:?}"
    );

    // +1 max_lines (1 long function of 151 lines) is rejected.
    let plus_one_lines = make_prod_fn("legacy_grow", 151);
    let err_lines = validate_candidate_writes_with_mode(
        &repo,
        &[(
            "crates/demo/src/legacy.rs".into(),
            plus_one_lines.into_bytes(),
        )],
        false,
    )
    .unwrap_err();
    assert!(
        matches!(
            err_lines,
            PoolError::Worktree(ref msg)
                if msg.contains("legacy_grow(151L@L1)") && msg.contains("budget count=1, max_lines=150")
        ),
        "unexpected error: {err_lines:?}"
    );
}

#[test]
fn long_fn_guard_ignores_long_fn_inside_inline_cfg_test() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("scripts")).unwrap();
    fs::write(
        repo.join("scripts/file_budget.json"),
        default_budget_json(json!({})),
    )
    .unwrap();

    let mut src = String::from("pub fn small_prod() -> usize { 1 }\n\n#[cfg(test)]\nmod tests {\n");
    src.push_str(&make_prod_fn("huge_test_helper", 140));
    src.push_str("}\n");

    assert!(detect_long_prod_functions(&src, 120).is_empty());
    validate_candidate_writes_with_mode(
        &repo,
        &[("crates/demo/src/lib.rs".into(), src.into_bytes())],
        false,
    )
    .unwrap();
}

#[test]
fn long_fn_guard_ignores_strings_comments_chars_lifetimes_and_trait_decls() {
    let mut src = String::from(
        r####"pub trait Service<'a> {
    fn decl_without_body(&'a self, input: &'a str) -> usize;
    fn multiline_decl(
        &'a self,
        a: usize,
        b: usize,
    ) -> &'a str;
}

pub fn tricky_lexer<'a, 'b>(s: &'a str, t: &'b str) -> &'a str {
    let _raw = r#"
        fn fake_in_raw_string() {
            { { {
        }
    "#;
    let _braw = br##"
        fn fake_in_byte_raw() { "# }
    "##;
    let _craw = cr#"fn fake_in_c_raw() { }"#;
    let _bytes = b"fn fake_in_byte_str() { \" } {{{";
    let _c1 = '{';
    let _c2 = '}';
    let _c3 = '\'';
    let _c4 = '\\';
    let _c5 = b'}';
    // fn fake_in_line_comment() { {{{
    /* outer comment
        /* nested block comment fn fake_nested() { {{{ */
        still in outer comment } } }
    */
    'outer: loop {
        if !s.is_empty() || !t.is_empty() {
            break 'outer s;
        }
    }
}
"####,
    );

    // Before appending a real long function, nothing should be flagged.
    assert!(detect_long_prod_functions(&src, 120).is_empty());

    // Appending a real 121-line function after all tricky constructs must still be detected cleanly.
    src.push('\n');
    src.push_str(&make_prod_fn("real_long_after_tricky", 121));
    let found = detect_long_prod_functions(&src, 120);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].name, "real_long_after_tricky");
    assert_eq!(found[0].lines, 121);
}

// ============================================================================
// 3. Unified Referee Physical Read-Only Blacklist
// ============================================================================

#[test]
fn referee_lock_blocks_all_exact_protected_paths_and_variants() {
    assert_eq!(PROTECTED_REFEREE_PATHS.len(), 11);
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();

    for &exact in PROTECTED_REFEREE_PATHS {
        let variants = vec![
            exact.to_string(),
            exact.replace('/', "\\"),
            format!("./{exact}"),
            exact.to_ascii_uppercase(),
            format!("./{}", exact.replace('/', "\\").to_ascii_uppercase()),
        ];
        for variant in variants {
            assert!(
                is_referee_protected_path(&variant),
                "expected `{variant}` to be protected"
            );
            let err_direct =
                validate_referee_protection(std::slice::from_ref(&variant)).unwrap_err();
            assert!(
                matches!(err_direct, PoolError::Worktree(ref msg) if msg.contains("referee protection guard")),
                "unexpected error for `{variant}`: {err_direct:?}"
            );
            let err_mode = validate_candidate_writes_with_mode(
                &repo,
                &[(variant.clone(), b"// tampered\n".to_vec())],
                true,
            )
            .unwrap_err();
            assert!(
                matches!(err_mode, PoolError::Worktree(ref msg) if msg.contains("referee protection guard")),
                "unexpected mode error for `{variant}`: {err_mode:?}"
            );
        }
    }
}

#[test]
fn referee_lock_blocks_lean_hidden_and_eval_patterns() {
    let blocked_paths = [
        "verification/BudgetModel.lean",
        "verification/DeliveryModel.lean",
        "scripts/self-repair/hidden/case.mjs",
        "tests/hidden/h.rs",
        ".local/hidden-tests/x.json",
        "foo/hidden_tests/a.rs",
        "crates/x/bar_hidden_test.rs",
        "scripts/hidden_eval.py",
    ];

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();

    for path in blocked_paths {
        assert!(
            is_referee_protected_path(path),
            "expected `{path}` to be protected"
        );
        assert!(validate_referee_protection(&[path.to_string()]).is_err());
        let err = validate_candidate_writes_with_mode(
            &repo,
            &[(path.to_string(), b"content\n".to_vec())],
            true,
        )
        .unwrap_err();
        assert!(
            matches!(err, PoolError::Worktree(ref msg) if msg.contains("referee protection guard")),
            "unexpected error for `{path}`: {err:?}"
        );
    }
}

#[test]
fn referee_protection_allows_normal_production_files() {
    let allowed = vec![
        "crates/axon-pool/src/staging.rs".to_string(),
        "crates/axon-core/src/budget.rs".to_string(),
    ];
    for p in &allowed {
        assert!(!is_referee_protected_path(p));
    }
    validate_referee_protection(&allowed).unwrap();
}

#[test]
fn referee_lock_blocks_non_rs_referee_file_even_without_budget_json() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo_no_budget");
    fs::create_dir_all(&repo).unwrap();
    assert!(!repo.join("scripts/file_budget.json").exists());

    let writes = vec![(
        "scripts/check_code_health.py".to_string(),
        b"print('tampered')\n".to_vec(),
    )];
    let err = validate_candidate_writes_with_mode(&repo, &writes, true).unwrap_err();
    assert!(
        matches!(err, PoolError::Worktree(ref msg) if msg.contains("referee protection guard")),
        "unexpected error: {err:?}"
    );

    // Without referee lock and without file_budget.json, the same write is allowed.
    validate_candidate_writes_with_mode(&repo, &writes, false).unwrap();
}

// ============================================================================
// 4. Pre-write budget guidance injection
// ============================================================================

#[test]
fn budget_guidance_returns_none_and_unchanged_prompt_below_800_lines() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("scripts")).unwrap();
    fs::create_dir_all(repo.join("crates/demo/src")).unwrap();
    fs::write(
        repo.join("scripts/file_budget.json"),
        default_budget_json(json!({})),
    )
    .unwrap();
    fs::write(repo.join("crates/demo/src/small.rs"), make_prod_rs(799)).unwrap();

    let owned = vec!["crates/demo/src/small.rs".to_string()];
    assert!(format_file_budget_guidance(&repo, &owned).is_none());

    let prompt = "Implement feature X.";
    assert_eq!(inject_file_budget_guidance(prompt, &repo, &owned), prompt);
}

#[test]
fn budget_guidance_injects_default_and_ratcheted_ceilings_and_is_idempotent() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("scripts")).unwrap();
    fs::create_dir_all(repo.join("crates/demo/src")).unwrap();
    let budget = default_budget_json(json!({ "crates/demo/src/legacy.rs": 1400 }));
    fs::write(repo.join("scripts/file_budget.json"), budget).unwrap();
    fs::write(repo.join("crates/demo/src/warn.rs"), make_prod_rs(850)).unwrap();
    fs::write(repo.join("crates/demo/src/legacy.rs"), make_prod_rs(1250)).unwrap();

    let owned = vec![
        "crates/demo/src/warn.rs".to_string(),
        "crates/demo/src/legacy.rs".to_string(),
    ];
    let guidance = format_file_budget_guidance(&repo, &owned).expect("expected guidance");
    assert!(guidance.contains("## File Budget Constraints"));
    assert!(
        guidance.contains("`crates/demo/src/warn.rs`: 850 / 1200 prod lines (remaining: 350)"),
        "missing default ceiling hint in:\n{guidance}"
    );
    assert!(
        guidance.contains("`crates/demo/src/legacy.rs`: 1250 / 1400 prod lines (remaining: 150)"),
        "missing ratcheted ceiling hint in:\n{guidance}"
    );
    assert!(
        guidance.contains("new cohesive sibling submodule"),
        "missing submodule-split rule in:\n{guidance}"
    );

    let base_prompt = "Add new telemetry support.";
    let once = inject_file_budget_guidance(base_prompt, &repo, &owned);
    assert!(once.starts_with(base_prompt));
    assert!(once.contains("## File Budget Constraints"));
    assert_eq!(once.matches("## File Budget Constraints").count(), 1);

    let twice = inject_file_budget_guidance(&once, &repo, &owned);
    assert_eq!(twice, once);
    assert_eq!(twice.matches("## File Budget Constraints").count(), 1);
}
