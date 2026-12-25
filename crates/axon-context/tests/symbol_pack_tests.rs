use std::fs;

use axon_context::{pack_rust_symbols, scrub_secret_patterns};
use tempfile::tempdir;

#[test]
fn packs_definition_caller_and_minimal_test() {
    let dir = tempdir().unwrap();
    let src_dir = dir.path().join("crates/demo/src");
    let tests_dir = dir.path().join("crates/demo/tests");
    fs::create_dir_all(&src_dir).unwrap();
    fs::create_dir_all(&tests_dir).unwrap();
    fs::write(
        src_dir.join("lib.rs"),
        r#"pub fn compute_widget_score(base: i32) -> i32 {
    base * 2 + 1
}

pub fn render_widget(x: i32) -> String {
    format!("{}", compute_widget_score(x))
}
"#,
    )
    .unwrap();
    fs::write(
        tests_dir.join("widget_tests.rs"),
        r#"#[test]
fn widget_score_works() {
    assert_eq!(compute_widget_score(3), 7);
}
"#,
    )
    .unwrap();

    let res = pack_rust_symbols(
        dir.path(),
        &["crates/demo/src/lib.rs".into()],
        &["compute_widget_score".into()],
        16_384,
    );
    assert!(
        res.matched_symbols
            .iter()
            .any(|m| m.ends_with("::compute_widget_score")),
        "matched={:?}",
        res.matched_symbols
    );
    assert!(res.missing_symbols.is_empty());
    assert!(res.text.contains("pub fn compute_widget_score"));
    assert!(res.text.contains("render_widget"), "text={}", res.text);
    assert!(res.caller_count >= 1);
    assert!(res.test_example_count >= 1);
    assert!(res.bytes == res.text.len());
    assert!(res.bytes <= 16_384);
}

#[test]
fn enforces_byte_budget_and_truncates_cleanly() {
    let dir = tempdir().unwrap();
    let src_dir = dir.path().join("src");
    fs::create_dir_all(&src_dir).unwrap();
    let mut big = String::from("pub fn huge_symbol() -> usize {\n");
    for i in 0..120 {
        big.push_str(&format!("    let val_{i} = {i}usize;\n"));
    }
    big.push_str("    0\n}\n");
    fs::write(src_dir.join("lib.rs"), big).unwrap();

    let res = pack_rust_symbols(
        dir.path(),
        &["src/lib.rs".into()],
        &["huge_symbol".into()],
        300,
    );
    assert!(res.bytes <= 300, "bytes={} > 300", res.bytes);
    assert_eq!(res.bytes, res.text.len());
    assert!(res.truncated);
}

#[test]
fn scrubs_secret_patterns_without_leaking() {
    let fake_sk = ["s", "k", "-", "0123456789abcdefghij"].concat();
    let fake_bearer = ["Bea", "rer ", "abcdefghijklmnop1234"].concat();
    let pem_hdr = ["-----", "BEGIN ", "PRIVATE ", "KEY", "-----"].concat();
    let pem_ftr = ["-----", "END ", "PRIVATE ", "KEY", "-----"].concat();
    let sample = format!(
        "let k = \"{fake_sk}\";\nlet h = \"{fake_bearer}\";\n{pem_hdr}\nSECRET_DATA\n{pem_ftr}\n"
    );

    let (clean, hits) = scrub_secret_patterns(&sample);
    assert!(hits >= 3, "hits={hits}, clean={clean}");
    assert!(!clean.contains(&fake_sk));
    assert!(!clean.contains("abcdefghijklmnop1234"));
    assert!(!clean.contains("SECRET_DATA"));
    assert!(clean.contains("[REDACTED]"));
    assert!(clean.contains("[REDACTED_PRIVATE_KEY]"));
}

#[test]
fn degrades_gracefully_for_missing_symbols() {
    let dir = tempdir().unwrap();
    let src_dir = dir.path().join("src");
    fs::create_dir_all(&src_dir).unwrap();
    fs::write(src_dir.join("lib.rs"), "pub fn existing() {}\n").unwrap();

    let res = pack_rust_symbols(
        dir.path(),
        &["src/lib.rs".into()],
        &["does_not_exist_anywhere".into()],
        4096,
    );
    assert!(res.matched_symbols.is_empty());
    assert_eq!(res.missing_symbols, vec!["does_not_exist_anywhere"]);
    assert!(res.text.contains("does_not_exist_anywhere"));
}
