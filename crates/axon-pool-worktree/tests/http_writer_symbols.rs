use std::fs;

use axon_pool_worktree::http_writer::symbols::{handle_file_outline, handle_find_symbol};
use axon_pool_worktree::build_writer_tools;
use axon_security::l0_redact::OutboundSecretPolicy;
use serde_json::json;
use tempfile::TempDir;

#[test]
fn writer_tools_include_symbol_navigation() {
    let tools = build_writer_tools(true);
    let names: Vec<&str> = tools
        .iter()
        .filter_map(|t| t["function"]["name"].as_str())
        .collect();
    assert!(names.contains(&"file_outline"));
    assert!(names.contains(&"find_symbol"));
    assert!(names.contains(&"run_verify"));
}

#[test]
fn file_outline_extracts_rust_ts_python_and_go() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/lib.rs"),
        "pub struct Config { pub n: usize }\n\
         fn helper(x: i32) -> i32 { x + 1 }\n\
         pub async fn run_job(cfg: &Config) -> bool { helper(cfg.n as i32) > 0 }\n\
         impl Config { pub fn new() -> Self { Self { n: 1 } } }\n",
    )
    .unwrap();
    fs::write(
        root.join("src/util.ts"),
        "export interface Item { id: string }\n\
         export async function fetchItem(id: string) { return id; }\n\
         const formatTag = (s: string) => s.trim();\n",
    )
    .unwrap();
    fs::write(
        root.join("src/app.py"),
        "class Worker:\n\
             def _internal(self):\n\
                 pass\n\
         async def run_worker(x):\n\
             return x\n",
    )
    .unwrap();
    fs::write(
        root.join("src/main.go"),
        "type Service struct{}\n\
         func (s *Service) Handle(x int) int { return x }\n\
         func localHelper() {}\n",
    )
    .unwrap();

    let mut hits = 0u32;
    let mut cats = Vec::new();

    let rs = handle_file_outline(
        &root,
        &json!({"path": "src/lib.rs"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(rs["ok"], true);
    let rs_names: Vec<&str> = rs["symbols"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["name"].as_str())
        .collect();
    assert!(rs_names.contains(&"Config"));
    assert!(rs_names.contains(&"helper"));
    assert!(rs_names.contains(&"run_job"));

    let ts = handle_file_outline(
        &root,
        &json!({"path": "src/util.ts"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(ts["ok"], true);
    let ts_names: Vec<&str> = ts["symbols"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["name"].as_str())
        .collect();
    assert!(ts_names.contains(&"Item"));
    assert!(ts_names.contains(&"fetchItem"));
    assert!(ts_names.contains(&"formatTag"));

    let py = handle_file_outline(
        &root,
        &json!({"path": "src/app.py"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(py["ok"], true);
    let py_syms = py["symbols"].as_array().unwrap();
    assert!(py_syms.iter().any(|s| s["name"] == "Worker" && s["visibility"] == "public"));
    assert!(py_syms.iter().any(|s| s["name"] == "_internal" && s["visibility"] == "private"));
    assert!(py_syms.iter().any(|s| s["name"] == "run_worker" && s["kind"] == "def"));

    let go = handle_file_outline(
        &root,
        &json!({"path": "src/main.go"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(go["ok"], true);
    let go_syms = go["symbols"].as_array().unwrap();
    assert!(go_syms.iter().any(|s| s["name"] == "Handle" && s["visibility"] == "export"));
    assert!(go_syms.iter().any(|s| s["name"] == "localHelper" && s["visibility"] == "private"));
}

#[test]
fn find_symbol_returns_definitions_and_callers_and_respects_bounds() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::create_dir_all(root.join("target")).unwrap();

    fs::write(
        root.join("src/math.rs"),
        "pub fn compute_total(a: i32, b: i32) -> i32 { a + b }\n\
         pub fn compute_total_extra(a: i32) -> i32 { a }\n",
    )
    .unwrap();
    fs::write(
        root.join("src/caller.rs"),
        "pub fn main_flow() -> i32 { compute_total(1, 2) + compute_total_extra(3) }\n",
    )
    .unwrap();
    // Should be skipped inside target/
    fs::write(
        root.join("target/ignored.rs"),
        "fn ignored() { compute_total(9, 9); }\n",
    )
    .unwrap();

    let mut hits = 0u32;
    let mut cats = Vec::new();
    let res = handle_find_symbol(
        &root,
        &json!({"name": "compute_total", "includeCallers": true}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(res["ok"], true);
    assert_eq!(res["definitionCount"], 1);
    assert_eq!(res["definitions"][0]["path"], "src/math.rs");
    assert_eq!(res["definitions"][0]["line"], 1);
    assert_eq!(res["callerCount"], 1);
    assert_eq!(res["callers"][0]["path"], "src/caller.rs");
    assert_eq!(res["callers"][0]["line"], 1);

    let trunc = handle_file_outline(
        &root,
        &json!({"path": "src/math.rs", "maxSymbols": 1}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(trunc["count"], 1);
    assert_eq!(trunc["truncated"], true);

    let no_callers = handle_find_symbol(
        &root,
        &json!({"name": "compute_total", "includeCallers": false}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(no_callers["definitionCount"], 1);
    assert_eq!(no_callers["callerCount"], 0);
}

#[test]
fn symbol_tools_reject_traversal_and_redact_secrets() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::create_dir_all(root.join("src")).unwrap();

    let secret = ["sk-", "proj-", "1234567890abcdefghijklmnop"].concat();
    fs::write(
        root.join("src/secret.rs"),
        format!("pub const API_KEY: &str = \"{secret}\";\npub fn use_key() {{ let _ = API_KEY; }}\n"),
    )
    .unwrap();

    let mut hits = 0u32;
    let mut cats = Vec::new();
    let trav = handle_file_outline(
        &root,
        &json!({"path": "../outside.rs"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(trav["ok"], false);

    let trav_sym = handle_find_symbol(
        &root,
        &json!({"name": "API_KEY", "path": "../outside"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(trav_sym["ok"], false);

    let outline = handle_file_outline(
        &root,
        &json!({"path": "src/secret.rs"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(outline["ok"], true);
    let dumped = outline.to_string();
    assert!(!dumped.contains(&secret), "secret leaked in outline: {dumped}");
    assert!(hits > 0, "expected redaction hit for secret literal");

    let mut hits2 = 0u32;
    let mut cats2 = Vec::new();
    let found = handle_find_symbol(
        &root,
        &json!({"name": "API_KEY"}),
        OutboundSecretPolicy::TieredRedact,
        &mut hits2,
        &mut cats2,
    );
    assert_eq!(found["ok"], true);
    assert!(!found.to_string().contains(&secret));
    assert!(hits2 > 0);
}
