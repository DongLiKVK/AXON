//! Integration tests for Tree-sitter incremental index, static pruning, dynamic fallback,
//! sandboxed native tools, and honest metric separation.

use std::fs;

use axon_context::{
    ContextMode, RepoIndex, list_files, pack_context, read_slice, run_context_eval, search_symbol,
};
use tempfile::TempDir;

#[test]
fn incremental_index_matches_full_rebuild_across_edits_renames_and_reverts() {
    let mut files = std::collections::BTreeMap::from([
        (
            "src/a.mjs".to_string(),
            "export function alpha(x) { return beta(x) + 1 }\nfunction beta(y) { return y * 2 }\n"
                .to_string(),
        ),
        (
            "src/b.mjs".to_string(),
            "import { alpha } from './a.mjs'\nexport function gamma(z) { return alpha(z) }\n"
                .to_string(),
        ),
    ]);

    let mut inc = RepoIndex::rebuild_from_map(&files).unwrap();
    let initial_a = files["src/a.mjs"].clone();

    // Unchanged upsert records a cache hit.
    let changed = inc.upsert_file("src/a.mjs", &initial_a).unwrap();
    assert!(!changed);
    assert_eq!(inc.cache_hits, 1);

    // 20 mutations including rename, add, delete, and revert.
    for i in 0..20 {
        let updated = if i == 19 {
            initial_a.clone()
        } else {
            format!(
                "export function alpha{i}(x) {{ return beta(x) + {i} }}\nfunction beta(y) {{ return y * 2 }}\n"
            )
        };
        files.insert("src/a.mjs".into(), updated.clone());
        inc.upsert_file("src/a.mjs", &updated).unwrap();

        if i == 5 {
            let extra = "export const tmpVal = 42\n".to_string();
            files.insert("src/tmp.mjs".into(), extra.clone());
            inc.upsert_file("src/tmp.mjs", &extra).unwrap();
        }
        if i == 12 {
            files.remove("src/tmp.mjs");
            assert!(inc.remove_file("src/tmp.mjs"));
        }

        let full = RepoIndex::rebuild_from_map(&files).unwrap();
        assert_eq!(
            inc.structural_snapshot(),
            full.structural_snapshot(),
            "incremental mismatch at step {i}"
        );
    }
    assert!(inc.cache_invalidations >= 20);
}

#[test]
fn real_node_test_context_eval_static_pruning_and_dynamic_fallback() {
    let report = run_context_eval().unwrap();
    assert!(report.ok, "context eval failed: {report:?}");
    assert!(report.cache_hits >= 1);
    assert!(report.cache_invalidations >= 6);

    for m in report
        .static_target
        .modes
        .iter()
        .chain(report.dynamic_target.modes.iter())
    {
        assert_eq!(m.reported_tokens, None);
        assert_eq!(m.known_cost, None);
        assert_eq!(m.visible_plan_quota, "unknown_offline");
        assert!(!m.quota_savings_claim_allowed);
    }

    let pruned = report
        .static_target
        .modes
        .iter()
        .find(|m| m.mode == "static_deps_pruned")
        .unwrap();
    assert!(pruned.tests_passed);
    assert!(pruned.byte_reduction_vs_full_pct > 50.0);

    let dyn_fallback = report
        .dynamic_target
        .modes
        .iter()
        .find(|m| m.mode == "static_with_dynamic_fallback")
        .unwrap();
    assert!(dyn_fallback.fallback_triggered);
    assert!(dyn_fallback.tests_passed);
}

#[test]
fn native_tools_work_and_block_traversal() {
    let dir = TempDir::new().unwrap();
    fs::create_dir_all(dir.path().join("src")).unwrap();
    fs::write(
        dir.path().join("src/mod.mjs"),
        "export function helperOne() { return 1 }\nexport function helperTwo() { return helperOne() + 1 }\n",
    )
    .unwrap();
    fs::create_dir_all(dir.path().join(".git")).unwrap();
    fs::write(dir.path().join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();

    let listed = list_files(dir.path()).unwrap();
    assert_eq!(listed, vec!["src/mod.mjs"]);

    let slice = read_slice(dir.path(), "src/mod.mjs", 2, 2).unwrap();
    assert!(slice.contains("helperTwo"));
    assert!(!slice.contains("function helperOne"));

    assert!(read_slice(dir.path(), "../escape.mjs", 1, 1).is_err());
    assert!(read_slice(dir.path(), "/etc/passwd", 1, 1).is_err());

    let mut idx = RepoIndex::new();
    idx.upsert_file(
        "src/mod.mjs",
        &fs::read_to_string(dir.path().join("src/mod.mjs")).unwrap(),
    )
    .unwrap();
    let hits = search_symbol(&idx, "Two");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].symbol, "helperTwo");

    let packed = pack_context(
        &idx,
        "src/mod.mjs",
        "helperTwo",
        ContextMode::StaticDepsPruned,
    )
    .unwrap();
    assert!(packed.files["src/mod.mjs"].contains("helperOne"));
}
