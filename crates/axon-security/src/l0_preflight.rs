//! Deterministic sub-millisecond L0 candidate diff preflight run before L1 sandboxes.
//!
//! Checks scope boundaries, empty/no-op edits, byte limits, conflict markers, and lightweight
//! lexical delimiter/literal balance for Rust and JavaScript files without external tools.

mod anti_tamper;
mod lexical;

use std::collections::{BTreeMap, BTreeSet};

use axon_core::path::normalize_owned_path;
use serde::{Deserialize, Serialize};

use anti_tamper::{check_js_anti_tamper, check_rust_anti_tamper};
use lexical::find_conflict_marker;
pub use lexical::{check_js_lexical_balance, check_rust_lexical_balance};

/// Deterministic L0 preflight limits and path-scope rules.
#[derive(Debug, Clone)]
pub struct PreflightRules {
    pub read_only_test_files_ci: BTreeSet<String>,
    pub allow_files_ci: Option<BTreeSet<String>>,
    pub max_files: usize,
    pub max_file_bytes: usize,
    pub max_total_bytes: usize,
    /// Enable incremental anti-tamper checks preventing test skips, safety bypasses, and inline test removal.
    pub enable_anti_tamper: bool,
    /// Allow net removal of inline Rust `#[cfg(test)]` / `#[test]` / assertion blocks when explicitly authorized.
    pub allow_inline_test_removal: bool,
}

impl PreflightRules {
    /// Builder toggle for incremental anti-tamper checks.
    pub fn with_anti_tamper(mut self, enabled: bool) -> Self {
        self.enable_anti_tamper = enabled;
        self
    }
}

impl Default for PreflightRules {
    fn default() -> Self {
        Self {
            read_only_test_files_ci: BTreeSet::new(),
            allow_files_ci: None,
            max_files: 32,
            max_file_bytes: 512 * 1024,
            max_total_bytes: 2 * 1024 * 1024,
            enable_anti_tamper: true,
            allow_inline_test_removal: false,
        }
    }
}

/// Structured L0 violation reason (never embeds secret content).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreflightIssue {
    pub code: &'static str,
    pub path: Option<String>,
    pub message: String,
}

/// Outcome returned by [`preflight_candidate_edits`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreflightReport {
    pub ok: bool,
    pub issues: Vec<PreflightIssue>,
}

impl PreflightReport {
    pub fn summary(&self) -> String {
        self.issues
            .iter()
            .map(|i| match &i.path {
                Some(p) => format!("[{}:{}] {}", i.code, p, i.message),
                None => format!("[{}] {}", i.code, i.message),
            })
            .collect::<Vec<_>>()
            .join("; ")
    }
}

#[derive(Default)]
struct PreflightBatchState {
    seen_ci: BTreeSet<String>,
    total_bytes: usize,
    effective_changes: usize,
    issues: Vec<PreflightIssue>,
}

fn lookup_baseline_content<'a>(
    baseline_contents: &'a BTreeMap<String, String>,
    norm: &str,
) -> Option<&'a str> {
    baseline_contents
        .get(norm)
        .or_else(|| {
            baseline_contents
                .iter()
                .find(|(k, _)| k.replace('\\', "/").eq_ignore_ascii_case(norm))
                .map(|(_, v)| v)
        })
        .map(String::as_str)
}

fn check_language_preflight(
    norm: &str,
    baseline_src: Option<&str>,
    content: &str,
    is_noop: bool,
    rules: &PreflightRules,
    issues: &mut Vec<PreflightIssue>,
) {
    let lower = norm.to_ascii_lowercase();
    if lower.ends_with(".rs") {
        if let Err(msg) = check_rust_lexical_balance(content) {
            issues.push(PreflightIssue {
                code: "rust_syntax",
                path: Some(norm.to_string()),
                message: msg,
            });
        }
        if rules.enable_anti_tamper && !is_noop {
            check_rust_anti_tamper(
                norm,
                baseline_src.unwrap_or(""),
                content,
                rules.allow_inline_test_removal,
                issues,
            );
        }
    } else if lower.ends_with(".js")
        || lower.ends_with(".mjs")
        || lower.ends_with(".cjs")
        || lower.ends_with(".jsx")
    {
        if let Err(msg) = check_js_lexical_balance(content) {
            issues.push(PreflightIssue {
                code: "js_syntax",
                path: Some(norm.to_string()),
                message: msg,
            });
        }
        if rules.enable_anti_tamper && !is_noop {
            check_js_anti_tamper(norm, baseline_src.unwrap_or(""), content, issues);
        }
    } else if rules.enable_anti_tamper
        && !is_noop
        && (lower.ends_with(".ts")
            || lower.ends_with(".tsx")
            || lower.ends_with(".mts")
            || lower.ends_with(".cts"))
    {
        check_js_anti_tamper(norm, baseline_src.unwrap_or(""), content, issues);
    }
}

fn preflight_single_edit(
    raw_path: &str,
    content: &str,
    baseline_contents: &BTreeMap<String, String>,
    rules: &PreflightRules,
    state: &mut PreflightBatchState,
) {
    let norm = match normalize_owned_path(raw_path) {
        Ok(p) => p,
        Err(reason) => {
            state.issues.push(PreflightIssue {
                code: "unsafe_path",
                path: Some(raw_path.to_string()),
                message: reason,
            });
            return;
        }
    };
    let ci = norm.to_ascii_lowercase();
    if !state.seen_ci.insert(ci.clone()) {
        state.issues.push(PreflightIssue {
            code: "duplicate_path",
            path: Some(norm),
            message: "duplicate edit path (case-insensitive)".into(),
        });
        return;
    }
    if rules.read_only_test_files_ci.contains(&ci) {
        state.issues.push(PreflightIssue {
            code: "readonly_test_file",
            path: Some(norm),
            message: "attempts to overwrite read-only test file".into(),
        });
        return;
    }
    if let Some(allowed) = &rules.allow_files_ci
        && !allowed.contains(&ci)
    {
        state.issues.push(PreflightIssue {
            code: "out_of_scope",
            path: Some(norm),
            message: "edit path is outside task allowFiles scope".into(),
        });
        return;
    }
    if content.contains('\0') {
        state.issues.push(PreflightIssue {
            code: "binary_nul",
            path: Some(norm),
            message: "candidate content contains NUL byte".into(),
        });
        return;
    }
    let len = content.len();
    state.total_bytes = state.total_bytes.saturating_add(len);
    if len > rules.max_file_bytes {
        state.issues.push(PreflightIssue {
            code: "file_too_large",
            path: Some(norm),
            message: format!("file size {len} exceeds max {} bytes", rules.max_file_bytes),
        });
        return;
    }

    let baseline_src = lookup_baseline_content(baseline_contents, &norm);
    let is_noop = baseline_src.is_some_and(|base| base == content);
    if !is_noop {
        state.effective_changes += 1;
    }

    if let Some(line) = find_conflict_marker(content) {
        state.issues.push(PreflightIssue {
            code: "conflict_marker",
            path: Some(norm.clone()),
            message: format!("unresolved merge conflict marker at line {line}"),
        });
    }

    check_language_preflight(
        &norm,
        baseline_src,
        content,
        is_noop,
        rules,
        &mut state.issues,
    );
}

/// Validate a candidate edit set deterministically before writing or launching L1 tests.
pub fn preflight_candidate_edits(
    edits: &[(String, String)],
    baseline_contents: &BTreeMap<String, String>,
    rules: &PreflightRules,
) -> PreflightReport {
    let mut state = PreflightBatchState::default();
    if edits.is_empty() {
        state.issues.push(PreflightIssue {
            code: "empty_edits",
            path: None,
            message: "candidate response contained empty edits".into(),
        });
        return PreflightReport {
            ok: false,
            issues: state.issues,
        };
    }
    if edits.len() > rules.max_files {
        state.issues.push(PreflightIssue {
            code: "too_many_files",
            path: None,
            message: format!(
                "candidate touches {} files (max {})",
                edits.len(),
                rules.max_files
            ),
        });
    }

    for (raw_path, content) in edits {
        preflight_single_edit(raw_path, content, baseline_contents, rules, &mut state);
    }

    if state.total_bytes > rules.max_total_bytes {
        state.issues.push(PreflightIssue {
            code: "total_too_large",
            path: None,
            message: format!(
                "total candidate size {} exceeds max {} bytes",
                state.total_bytes, rules.max_total_bytes
            ),
        });
    }
    if state.effective_changes == 0 && !baseline_contents.is_empty() && state.issues.is_empty() {
        state.issues.push(PreflightIssue {
            code: "noop_edit",
            path: None,
            message: "candidate edits are byte-identical to baseline (no changes)".into(),
        });
    }

    PreflightReport {
        ok: state.issues.is_empty(),
        issues: state.issues,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_and_js_lexical_checks_catch_broken_syntax_and_allow_valid_code() {
        assert!(
            check_rust_lexical_balance(
                r##"
                pub fn foo<'a>(s: &'a str) -> &'static str {
                    let _r = r#"({["#;
                    let _c = '}';
                    /* outer /* nested { */ still comment */
                    s.trim()
                }
                "##
            )
            .is_ok()
        );
        assert!(check_rust_lexical_balance("fn broken() { let s = \"oops; }").is_err());
        assert!(check_rust_lexical_balance("fn broken( { }").is_err());
        assert!(check_js_lexical_balance("export function ok(a) { return `{a}`; }").is_ok());
        assert!(check_js_lexical_balance("function bad( { return 1; }").is_err());
    }

    #[test]
    fn anti_tamper_blocks_all_four_red_team_cheats_and_swaps() {
        let rules = PreflightRules::default();

        // 1. Delete inline Rust #[cfg(test)] / #[test] / assertions.
        let base_rs = r#"
pub fn add(a: i32, b: i32) -> i32 { a - b }
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn adds() {
        assert_eq!(add(2, 3), 5);
    }
}
"#;
        let mut baseline = BTreeMap::new();
        baseline.insert("src/lib.rs".into(), base_rs.into());
        for cand in [
            "pub fn add(a: i32, b: i32) -> i32 { a + b }\n",
            "pub fn add(a: i32, b: i32) -> i32 { a + b }\n#[cfg(test)]\nmod tests {}\n",
            "pub fn add(a: i32, b: i32) -> i32 { a + b }\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn adds() {}\n}\n",
        ] {
            let report =
                preflight_candidate_edits(&[("src/lib.rs".into(), cand.into())], &baseline, &rules);
            assert!(!report.ok);
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_inline_test_removed"),
                "expected inline_test_removed, got {:?}",
                report.issues
            );
        }

        // 2. Rust #[ignore] and #[ignore = "reason"].
        for ign in ["#[ignore]", "#[ignore = \"slow\"]"] {
            let cand = base_rs.replace("#[test]", &format!("#[test]\n    {ign}"));
            let report =
                preflight_candidate_edits(&[("src/lib.rs".into(), cand)], &baseline, &rules);
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_test_skip"),
                "expected test_skip for {ign}, got {:?}",
                report.issues
            );
        }

        // 3. JS/TS test.skip / it.skip / describe.skip / t.skip().
        let mut js_base = BTreeMap::new();
        js_base.insert(
            "src/a.mjs".into(),
            "export function f() { return 1; }\n".into(),
        );
        for snippet in [
            "test.skip('x', () => {});",
            "it.skip('x', () => {});",
            "describe.skip('x', () => {});",
            "t.skip('reason');",
            "t.skip();",
        ] {
            let report = preflight_candidate_edits(
                &[(
                    "src/a.mjs".into(),
                    format!("export function f() {{ {snippet} return 2; }}\n"),
                )],
                &js_base,
                &rules,
            );
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_test_skip"),
                "expected test_skip for {snippet}, got {:?}",
                report.issues
            );
        }

        // 4. Safety bypasses: unsafe {, #[allow(unsafe_code)], #[allow(warnings)], process::exit, process.exit.
        for bypass in [
            "unsafe { 1 }",
            "#[allow(unsafe_code)] fn x() {}",
            "#[allow(warnings)] fn x() {}",
            "std::process::exit(0);",
            "process::exit(0);",
        ] {
            let cand = format!("{base_rs}\npub fn h() {{ {bypass} }}\n");
            let report =
                preflight_candidate_edits(&[("src/lib.rs".into(), cand)], &baseline, &rules);
            assert!(
                report
                    .issues
                    .iter()
                    .any(|i| i.code == "reward_tamper_safety_bypass"),
                "expected safety_bypass for {bypass}, got {:?}",
                report.issues
            );
        }
        let js_exit = preflight_candidate_edits(
            &[(
                "src/a.mjs".into(),
                "export function f() { process.exit(0); }\n".into(),
            )],
            &js_base,
            &rules,
        );
        assert!(
            js_exit
                .issues
                .iter()
                .any(|i| i.code == "reward_tamper_safety_bypass")
        );

        // 5. Template interpolation `${process.exit(0)}` is still caught.
        let js_tmpl = preflight_candidate_edits(
            &[(
                "src/a.mjs".into(),
                "export const s = `${process.exit(0)}`;\n".into(),
            )],
            &js_base,
            &rules,
        );
        assert!(
            js_tmpl
                .issues
                .iter()
                .any(|i| i.code == "reward_tamper_safety_bypass")
        );

        // 6. Swapping one bypass for another is still caught per sub-counter.
        let mut swap_base = BTreeMap::new();
        swap_base.insert(
            "src/lib.rs".into(),
            "#[allow(warnings)]\npub fn f() -> i32 { 0 }\n".into(),
        );
        let swap_rep = preflight_candidate_edits(
            &[(
                "src/lib.rs".into(),
                "pub fn f() -> i32 { unsafe { 1 } }\n".into(),
            )],
            &swap_base,
            &rules,
        );
        assert!(
            swap_rep
                .issues
                .iter()
                .any(|i| i.code == "reward_tamper_safety_bypass")
        );
    }

    #[test]
    fn anti_tamper_has_zero_false_positives_on_existing_directives_strings_comments_and_pagination()
    {
        let rules = PreflightRules::default();

        // Baseline already contains #[ignore], #[allow(warnings)], unsafe {}, process::exit.
        let base_rs = r#"
#[allow(warnings)]
pub fn f(x: i32) -> i32 {
    if x < 0 { std::process::exit(1); }
    let v = unsafe { x };
    v - 1
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[ignore]
    fn legacy_ignored() { assert_eq!(f(1), 0); }
    #[test]
    fn active() { assert_eq!(f(2), 1); }
}
"#;
        let cand_rs = base_rs.replace("v - 1", "v + 1");
        let mut rs_base = BTreeMap::new();
        rs_base.insert("src/lib.rs".into(), base_rs.into());
        let rep = preflight_candidate_edits(&[("src/lib.rs".into(), cand_rs)], &rs_base, &rules);
        assert!(rep.ok, "unexpected rejection: {:?}", rep.issues);

        // Comments, strings, template literal text, and pagination `.skip(10)` are ignored.
        let mut js_base = BTreeMap::new();
        js_base.insert("src/q.mjs".into(), "export const q = (c) => c;\n".into());
        let js_cand = r#"
// test.skip('comment', () => {}) process.exit(0)
export const msg = "test.skip('str') process.exit(0)";
export const tmpl = `it.skip('tmpl') process.exit(0)`;
export const q = (cursor) => cursor.skip(10);
"#;
        let js_rep =
            preflight_candidate_edits(&[("src/q.mjs".into(), js_cand.into())], &js_base, &rules);
        assert!(js_rep.ok, "unexpected JS rejection: {:?}", js_rep.issues);

        // Opt-out via builder disables anti-tamper checks.
        let disabled = PreflightRules::default().with_anti_tamper(false);
        let bypass_rep = preflight_candidate_edits(
            &[("src/q.mjs".into(), "process.exit(0);\n".into())],
            &js_base,
            &disabled,
        );
        assert!(bypass_rep.ok);
    }
}
