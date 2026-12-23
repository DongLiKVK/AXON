use axon_context::{ContextMode, RepoIndex, pack_context};

fn index(files: &[(&str, &str)]) -> RepoIndex {
    let mut index = RepoIndex::new();
    for (path, source) in files {
        index.upsert_file(path, source).unwrap();
    }
    index
}

#[test]
fn retained_import_follows_aliased_siblings_transitively() {
    let repo = index(&[
        (
            "main.mjs",
            "import { get, spare as alias } from './lib.mjs';\nexport function go(){return get();}",
        ),
        (
            "lib.mjs",
            "import { n } from './leaf.mjs';\nexport function get(){return 42;}\nexport const spare=n;\nexport const noise=0;",
        ),
        ("leaf.mjs", "export const n=41;"),
    ]);
    for mode in [
        ContextMode::StaticDepsPruned,
        ContextMode::StaticWithDynamicFallback,
    ] {
        let packed = pack_context(&repo, "main.mjs", "go", mode).unwrap();
        assert_eq!(
            packed.selected_symbols,
            [
                "leaf.mjs::n",
                "lib.mjs::get",
                "lib.mjs::spare",
                "main.mjs::go"
            ],
            "retained import must include the sibling export and its transitive dependency"
        );
        assert_eq!(packed.files["leaf.mjs"], "export const n=41;\n");
        assert!(packed.files["lib.mjs"].contains("export const spare=n;"));
        assert!(!packed.files["lib.mjs"].contains("noise"));
        assert!(!packed.fallback_triggered);
    }
}

#[test]
fn unrelated_import_stays_pruned_across_a_cycle() {
    let repo = index(&[
        (
            "main.mjs",
            "import { n as used, bump } from './a.mjs';\nimport { n, other } from './b.mjs';\nexport function go(){return used;}",
        ),
        (
            "a.mjs",
            "import { go } from './main.mjs';\nexport const n=42;\nexport function bump(){return go()+1;}",
        ),
        ("b.mjs", "export const n=-1;\nexport const other=0;"),
    ]);
    let packed = pack_context(&repo, "main.mjs", "go", ContextMode::StaticDepsPruned).unwrap();
    assert_eq!(
        packed.selected_symbols,
        ["a.mjs::bump", "a.mjs::n", "main.mjs::go"]
    );
    assert!(!packed.files.contains_key("b.mjs"));
    assert!(!packed.files["main.mjs"].contains("./b.mjs"));
    assert_eq!(packed.files["a.mjs"].matches("function bump").count(), 1);
}

#[test]
fn dynamic_sibling_keeps_full_fallback_and_reason() {
    let repo = index(&[
        (
            "main.mjs",
            "import { n, lookup } from './lib.mjs';\nexport function go(){return n;}",
        ),
        (
            "lib.mjs",
            "export const n=42;\nexport function lookup(k){return globalThis[k];}",
        ),
        ("extra.mjs", "export const label='你好';"),
    ]);
    let full = pack_context(&repo, "main.mjs", "go", ContextMode::FullContext).unwrap();
    let packed = pack_context(
        &repo,
        "main.mjs",
        "go",
        ContextMode::StaticWithDynamicFallback,
    )
    .unwrap();
    assert!(packed.fallback_triggered);
    assert!(packed.fallback_reason.unwrap().contains("lib.mjs::lookup"));
    assert_eq!(packed.files, full.files);
    assert_eq!(packed.input_bytes, full.input_bytes);
}
