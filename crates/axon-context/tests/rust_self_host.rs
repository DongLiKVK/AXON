//! Round 4 tests for deterministic Rust self-hosting indexing on `axon-core` and `axon-router`,
//! SHA-256 incremental caching, pruning byte savings, and dynamic fallback safety.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use axon_context::{ContextMode, RepoIndex, SourceLanguage, pack_context};
use tempfile::TempDir;

fn load_crate_rs(dir: &Path, prefix: &str, out: &mut BTreeMap<String, String>) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_dir() {
            load_crate_rs(&path, prefix, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let rel = path
                .strip_prefix(dir)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let key = format!("{prefix}/{rel}");
            out.insert(key, fs::read_to_string(&path).unwrap());
        }
    }
}

#[test]
fn self_hosts_on_axon_core_and_router_with_incremental_cache_and_zero_missing_deps() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let ws_root = manifest_dir.parent().unwrap().parent().unwrap();

    let mut sources = BTreeMap::new();
    load_crate_rs(
        &ws_root.join("crates/axon-core/src"),
        "crates/axon-core/src",
        &mut sources,
    );
    load_crate_rs(
        &ws_root.join("crates/axon-router/src"),
        "crates/axon-router/src",
        &mut sources,
    );
    assert!(sources.len() >= 10);

    let full_rebuild = RepoIndex::rebuild_from_map(&sources).unwrap();
    for fi in full_rebuild.files.values() {
        assert_eq!(fi.language, SourceLanguage::Rust);
    }

    // Incremental cache persistence + reload + hit/invalidation check.
    let tmp = TempDir::new().unwrap();
    let cache_path = tmp.path().join("rust_index_cache.json");
    full_rebuild.save_cache(&cache_path).unwrap();

    let mut reloaded = RepoIndex::load_cache(&cache_path).unwrap();
    for (p, src) in &sources {
        let changed = reloaded.upsert_file(p, src).unwrap();
        assert!(!changed, "unchanged file {p} should be cache hit");
    }
    assert_eq!(reloaded.cache_hits as usize, sources.len());
    assert_eq!(
        reloaded.structural_snapshot(),
        full_rebuild.structural_snapshot()
    );

    // Single-file mutation invalidates only that file.
    let mut mutated = sources.clone();
    let target_key = "crates/axon-core/src/budget.rs".to_string();
    mutated
        .get_mut(&target_key)
        .unwrap()
        .push_str("\n// touch\n");
    let changed = reloaded
        .upsert_file(&target_key, &mutated[&target_key])
        .unwrap();
    assert!(changed);
    assert_eq!(reloaded.cache_invalidations, 1);
    let rebuilt_after = RepoIndex::rebuild_from_map(&mutated).unwrap();
    assert_eq!(
        reloaded.structural_snapshot(),
        rebuilt_after.structural_snapshot()
    );

    // Pack real symbols from axon-core & axon-router and confirm either clean closure or fallback.
    let cases = [
        (
            "crates/axon-core/src/budget.rs",
            "BudgetAccount",
            "CoreError",
        ),
        (
            "crates/axon-core/src/budget.rs",
            "decide_settlement",
            "SettlementHold",
        ),
        (
            "crates/axon-core/src/types.rs",
            "FourState",
            "DeliveryStatus",
        ),
        (
            "crates/axon-router/src/engine.rs",
            "evaluate_strategy",
            "RouterPolicy",
        ),
    ];
    for (file, sym, required_dep) in cases {
        let full = pack_context(&full_rebuild, file, sym, ContextMode::FullContext).unwrap();
        let packed = pack_context(
            &full_rebuild,
            file,
            sym,
            ContextMode::StaticWithDynamicFallback,
        )
        .unwrap();
        let combined: String = packed.files.values().map(String::as_str).collect();
        assert!(
            combined.contains(sym),
            "packed context for {file}::{sym} missing target symbol"
        );
        assert!(
            combined.contains(required_dep),
            "packed context for {file}::{sym} missing required dep `{required_dep}` (fallback={})",
            packed.fallback_triggered
        );
        if !packed.fallback_triggered {
            assert!(
                packed.input_bytes < full.input_bytes,
                "expected byte reduction for {file}::{sym}: pruned={} full={}",
                packed.input_bytes,
                full.input_bytes
            );
        }
    }
}

#[test]
fn rust_dynamic_include_and_glob_trigger_automatic_fallback() {
    let mut sources = BTreeMap::new();
    sources.insert(
        "src/lib.rs".into(),
        "mod dyn_mod;\npub fn entry() -> u32 { crate::dyn_mod::val() }\n".into(),
    );
    sources.insert(
        "src/dyn_mod.rs".into(),
        "pub fn val() -> u32 { include!(\"generated.rs\") }\n".into(),
    );
    sources.insert(
        "src/other.rs".into(),
        "pub fn unrelated() -> u32 { 42 }\n".into(),
    );
    let idx = RepoIndex::rebuild_from_map(&sources).unwrap();
    let packed = pack_context(
        &idx,
        "src/dyn_mod.rs",
        "val",
        ContextMode::StaticWithDynamicFallback,
    )
    .unwrap();
    assert!(packed.fallback_triggered, "include! must trigger fallback");
    assert_eq!(packed.files.len(), 3);

    let mut glob_sources = BTreeMap::new();
    glob_sources.insert(
        "src/lib.rs".into(),
        "mod a;\nuse crate::a::*;\npub fn f() -> u32 { helper() }\n".into(),
    );
    glob_sources.insert("src/a.rs".into(), "pub fn helper() -> u32 { 7 }\n".into());
    let glob_idx = RepoIndex::rebuild_from_map(&glob_sources).unwrap();
    let glob_packed = pack_context(
        &glob_idx,
        "src/lib.rs",
        "f",
        ContextMode::StaticWithDynamicFallback,
    )
    .unwrap();
    assert!(
        glob_packed.fallback_triggered,
        "glob use must trigger fallback"
    );
    assert!(glob_packed.files.contains_key("src/a.rs"));
}
