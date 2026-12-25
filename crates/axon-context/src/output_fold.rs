//! Deterministic lossless CLI output folding for tool/command logs.

use serde::{Deserialize, Serialize};

const CARGO_NOISE: &[&str] = &[
    "Compiling ",
    "Checking ",
    "Downloading ",
    "Downloaded ",
    "Updating ",
    "Locking ",
    "Fresh ",
    "Blocking waiting for file lock",
    "Documenting ",
    "Packaging ",
];
const CARGO_PROTECTED: &[&str] = &[
    "error",
    "warning:",
    "FAILED",
    "panicked",
    "Running ",
    "Finished ",
    "test result:",
    "--> ",
    "note:",
    "help:",
];
const LOCKFILES: &[&str] = &[
    "Cargo.lock",
    "package-lock.json",
    "pnpm-lock.yaml",
    "yarn.lock",
];
const TEST_HINTS: &[&str] = &[
    "pytest",
    "npm test",
    "pnpm test",
    "node --test",
    "vitest",
    "jest",
    "mocha",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputFoldProfile {
    Auto,
    Cargo,
    Git,
    TestRunner,
    Generic,
}

impl OutputFoldProfile {
    pub fn detect(command_hint: Option<&str>, raw: &str) -> Self {
        command_hint
            .and_then(detect_from_hint)
            .unwrap_or_else(|| detect_from_raw(raw))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FoldReport {
    pub profile: OutputFoldProfile,
    pub raw_lines: usize,
    pub kept_lines: usize,
    pub folded_lines: usize,
    pub raw_bytes: usize,
    pub folded_bytes: usize,
    pub approx_tokens_saved: usize,
    pub raw_bypassed: bool,
    pub raw_log_path: Option<String>,
    pub text: String,
}

pub fn fold_cli_output(
    raw: &str,
    profile: OutputFoldProfile,
    command_hint: Option<&str>,
    raw_bypass: bool,
) -> FoldReport {
    let effective = if profile == OutputFoldProfile::Auto {
        OutputFoldProfile::detect(command_hint, raw)
    } else {
        profile
    };
    let lines: Vec<&str> = raw.lines().collect();
    let (raw_lines, raw_bytes) = (lines.len(), raw.len());

    let (text, kept_lines, folded_lines, folded_bytes, approx_tokens_saved) = if raw_bypass {
        (raw.to_string(), raw_lines, 0, raw_bytes, 0)
    } else {
        let out = match effective {
            OutputFoldProfile::Cargo => fold_cargo(&lines),
            OutputFoldProfile::Git => fold_git(&lines),
            OutputFoldProfile::TestRunner => fold_test_runner(&lines),
            OutputFoldProfile::Generic | OutputFoldProfile::Auto => fold_generic(&lines),
        };
        let mut text = out.join("\n");
        if raw.ends_with('\n') && !text.is_empty() {
            text.push('\n');
        }
        let kept = text.lines().count();
        let bytes = text.len();
        (
            text,
            kept,
            raw_lines.saturating_sub(kept),
            bytes,
            raw_bytes.saturating_sub(bytes) / 4,
        )
    };

    FoldReport {
        profile: effective,
        raw_lines,
        kept_lines,
        folded_lines,
        raw_bytes,
        folded_bytes,
        approx_tokens_saved,
        raw_bypassed: raw_bypass,
        raw_log_path: None,
        text,
    }
}

fn detect_from_hint(hint: &str) -> Option<OutputFoldProfile> {
    let lower = hint.to_ascii_lowercase();
    if lower.contains("cargo") || lower.contains("rustc") {
        Some(OutputFoldProfile::Cargo)
    } else if lower.contains("git") {
        Some(OutputFoldProfile::Git)
    } else if TEST_HINTS.iter().any(|k| lower.contains(k)) {
        Some(OutputFoldProfile::TestRunner)
    } else {
        None
    }
}

fn detect_from_raw(raw: &str) -> OutputFoldProfile {
    const CARGO_STARTS: &[&str] = &["Compiling ", "Checking ", "Downloading ", "test result:"];
    const TEST_STARTS: &[&str] = &["TAP version ", "not ok ", "PASS ", "FAIL "];
    for line in raw.lines() {
        let t = line.trim_start();
        if CARGO_STARTS.iter().any(|p| t.starts_with(p)) {
            return OutputFoldProfile::Cargo;
        }
        if line.starts_with("diff --git ") || line.starts_with("commit ") {
            return OutputFoldProfile::Git;
        }
        if TEST_STARTS.iter().any(|p| t.starts_with(p)) {
            return OutputFoldProfile::TestRunner;
        }
    }
    OutputFoldProfile::Generic
}

fn is_cargo_passing_test(line: &str, trimmed: &str) -> bool {
    trimmed.starts_with("test ")
        && trimmed.ends_with(" ... ok")
        && !line.contains("FAILED")
        && !line.contains("panicked")
}

fn is_cargo_protected(line: &str, trimmed: &str) -> bool {
    trimmed.starts_with('|')
        || line.starts_with(" |")
        || CARGO_PROTECTED.iter().any(|k| line.contains(k))
}

fn flush_noise(out: &mut Vec<String>, noise: &mut usize) {
    if *noise > 0 {
        out.push(format!(
            "[axon-fold:cargo folded {noise} build/progress lines]"
        ));
        *noise = 0;
    }
}

fn flush_passing(
    out: &mut Vec<String>,
    passing: &mut Vec<&str>,
    limit: usize,
    prefix: &str,
    suffix: &str,
) {
    if passing.len() > limit {
        out.push(format!("[axon-fold:{prefix} {} {suffix}]", passing.len()));
    } else {
        out.extend(passing.iter().map(|s| (*s).to_string()));
    }
    passing.clear();
}

fn fold_cargo(lines: &[&str]) -> Vec<String> {
    let (mut out, mut in_failures, mut noise, mut passing) =
        (Vec::new(), false, 0usize, Vec::new());
    let flush_both = |out: &mut Vec<String>, n: &mut usize, p: &mut Vec<&str>| {
        flush_noise(out, n);
        flush_passing(out, p, 12, "cargo folded", "passing tests");
    };
    for &line in lines {
        let trimmed = line.trim();
        let protected = is_cargo_protected(line, trimmed);
        if in_failures {
            out.push(line.to_string());
            if trimmed.starts_with("test result:") {
                in_failures = false;
            }
        } else if trimmed == "failures:" {
            flush_both(&mut out, &mut noise, &mut passing);
            in_failures = true;
            out.push(line.to_string());
        } else if !protected && CARGO_NOISE.iter().any(|p| trimmed.starts_with(p)) {
            flush_passing(&mut out, &mut passing, 12, "cargo folded", "passing tests");
            noise += 1;
        } else if is_cargo_passing_test(line, trimmed) {
            flush_noise(&mut out, &mut noise);
            passing.push(line);
        } else {
            flush_both(&mut out, &mut noise, &mut passing);
            out.push(line.to_string());
        }
    }
    flush_both(&mut out, &mut noise, &mut passing);
    out
}

fn is_lockfile_diff(line: &str) -> bool {
    line.split_whitespace().skip(2).any(|tok| {
        let path = tok.trim_matches('"');
        LOCKFILES.contains(&path.rsplit('/').next().unwrap_or(path))
    })
}

fn fold_git(lines: &[&str]) -> Vec<String> {
    let (mut out, mut in_lockfile, mut count) = (Vec::new(), false, 0usize);
    let flush = |out: &mut Vec<String>, active: &mut bool, n: &mut usize| {
        if *active && *n > 0 {
            out.push(format!("[axon-fold:git folded lockfile hunk ({n} lines)]"));
        }
        *active = false;
        *n = 0;
    };
    for &line in lines {
        if line.starts_with("diff --git ") {
            flush(&mut out, &mut in_lockfile, &mut count);
            in_lockfile = is_lockfile_diff(line);
            out.push(line.to_string());
        } else if in_lockfile
            && !["commit ", "CONFLICT", "error:", "fatal:"]
                .iter()
                .any(|p| line.starts_with(p))
        {
            count += 1;
        } else {
            flush(&mut out, &mut in_lockfile, &mut count);
            out.push(line.to_string());
        }
    }
    flush(&mut out, &mut in_lockfile, &mut count);
    out
}

fn is_test_passing(line: &str) -> bool {
    let t = line.trim();
    let ok = t.starts_with("ok ")
        || t.starts_with("PASS ")
        || t.starts_with("✔ ")
        || t.starts_with("✓ ");
    ok && !line.contains("FAIL") && !line.contains("ERROR") && !line.contains("not ok")
}

fn fold_test_runner(lines: &[&str]) -> Vec<String> {
    let (mut out, mut passing) = (Vec::new(), Vec::new());
    for &line in lines {
        if is_test_passing(line) {
            passing.push(line);
        } else {
            flush_passing(&mut out, &mut passing, 10, "test folded", "passing lines");
            out.push(line.to_string());
        }
    }
    flush_passing(&mut out, &mut passing, 10, "test folded", "passing lines");
    out
}

fn fold_generic(lines: &[&str]) -> Vec<String> {
    let (mut out, mut i) = (Vec::new(), 0usize);
    while i < lines.len() {
        let start = i;
        if lines[i].trim().is_empty() {
            while i < lines.len() && lines[i].trim().is_empty() {
                i += 1;
            }
            if i - start > 2 {
                out.push(String::new());
            } else {
                out.extend(lines[start..i].iter().map(|s| (*s).to_string()));
            }
            continue;
        }
        while i < lines.len() && lines[i] == lines[start] {
            i += 1;
        }
        let count = i - start;
        if count >= 4 {
            out.push(format!("{} [repeated {count} times]", lines[start]));
        } else {
            out.extend(lines[start..i].iter().map(|s| (*s).to_string()));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detect_profiles() {
        assert_eq!(
            OutputFoldProfile::detect(Some("cargo test"), ""),
            OutputFoldProfile::Cargo
        );
        assert_eq!(
            OutputFoldProfile::detect(Some("git diff"), ""),
            OutputFoldProfile::Git
        );
        assert_eq!(
            OutputFoldProfile::detect(Some("pnpm test"), ""),
            OutputFoldProfile::TestRunner
        );
        assert_eq!(
            OutputFoldProfile::detect(None, "   Compiling a v0.1.0\n"),
            OutputFoldProfile::Cargo
        );
        assert_eq!(
            OutputFoldProfile::detect(None, "diff --git a/x b/x\n"),
            OutputFoldProfile::Git
        );
        assert_eq!(
            OutputFoldProfile::detect(None, "TAP version 13\n"),
            OutputFoldProfile::TestRunner
        );
        assert_eq!(
            OutputFoldProfile::detect(None, "plain log\n"),
            OutputFoldProfile::Generic
        );
    }

    #[test]
    fn cargo_folds_noise_and_passing_keeps_diagnostics() {
        let mut raw = String::from(
            "   Compiling a v0.1.0\n   Compiling b v0.1.0\nwarning: unused\nerror[E0308]: bad\n  --> src/lib.rs:1:1\n   |\n",
        );
        for i in 1..=14 {
            raw.push_str(&format!("test t_{i} ... ok\n"));
        }
        raw.push_str("test t_fail ... FAILED\nfailures:\n---- t_fail ----\npanicked at src/lib.rs:2\ntest result: FAILED.\n");
        let r = fold_cli_output(&raw, OutputFoldProfile::Auto, Some("cargo test"), false);
        assert_eq!(r.profile, OutputFoldProfile::Cargo);
        assert!(
            r.text
                .contains("[axon-fold:cargo folded 2 build/progress lines]")
        );
        assert!(r.text.contains("[axon-fold:cargo folded 14 passing tests]"));
        for keep in [
            "warning: unused",
            "error[E0308]: bad",
            "test t_fail ... FAILED",
            "failures:",
            "panicked at",
            "test result: FAILED.",
        ] {
            assert!(r.text.contains(keep));
        }
    }

    #[test]
    fn cargo_folds_passing_tests_with_diagnostic_substrings_in_names() {
        let mut raw = String::from(
            "warning: unused variable\nerror[E0308]: mismatched types\n  --> src/lib.rs:10:5\n   |\n",
        );
        let passing_names = [
            "parse_error_returns_err",
            "handles_warning:case",
            "handles_note:case",
            "handles_help:case",
            "test_error_recovery",
        ];
        for name in passing_names {
            raw.push_str(&format!("test {name} ... ok\n"));
        }
        for i in 1..=10 {
            raw.push_str(&format!("test normal_{i} ... ok\n"));
        }
        raw.push_str("test real_failure ... FAILED\ntest result: FAILED. 15 passed; 1 failed;\n");
        let r = fold_cli_output(&raw, OutputFoldProfile::Cargo, Some("cargo test"), false);
        assert!(r.text.contains("[axon-fold:cargo folded 15 passing tests]"));
        assert!(!r.text.contains("test parse_error_returns_err ... ok"));
        for keep in [
            "warning: unused variable",
            "error[E0308]: mismatched types",
            "  --> src/lib.rs:10:5",
            "test real_failure ... FAILED",
            "test result: FAILED. 15 passed; 1 failed;",
        ] {
            assert!(r.text.contains(keep));
        }
    }

    #[test]
    fn git_folds_lockfile_and_keeps_source() {
        let raw = "diff --git a/Cargo.lock b/Cargo.lock\nindex 1..2\n--- a/Cargo.lock\n+++ b/Cargo.lock\n@@ -1 +1 @@\n-a\n+b\ndiff --git a/src/lib.rs b/src/lib.rs\n@@ -1 +1 @@\n+pub fn ok() {}\n";
        let r = fold_cli_output(raw, OutputFoldProfile::Auto, None, false);
        assert_eq!(r.profile, OutputFoldProfile::Git);
        assert!(r.text.contains("diff --git a/Cargo.lock b/Cargo.lock"));
        assert!(
            r.text
                .contains("[axon-fold:git folded lockfile hunk (6 lines)]")
        );
        assert!(
            r.text.contains("diff --git a/src/lib.rs b/src/lib.rs")
                && r.text.contains("+pub fn ok() {}")
        );
    }

    #[test]
    fn test_runner_generic_and_raw_bypass() {
        let mut tap = String::from("TAP version 13\n");
        for i in 1..=12 {
            tap.push_str(&format!("ok {i} - pass\n"));
        }
        tap.push_str("not ok 13 - boom\nFAIL suite.test.ts\n");
        let tr = fold_cli_output(&tap, OutputFoldProfile::Auto, None, false);
        assert_eq!(tr.profile, OutputFoldProfile::TestRunner);
        assert!(tr.text.contains("[axon-fold:test folded 12 passing lines]"));
        assert!(tr.text.contains("not ok 13 - boom") && tr.text.contains("FAIL suite.test.ts"));

        let generic = fold_cli_output(
            "x\nx\nx\nx\n\n\n\ny\n",
            OutputFoldProfile::Generic,
            None,
            false,
        );
        assert_eq!(generic.text, "x [repeated 4 times]\n\ny\n");

        let raw = "   Compiling a v0.1.0\n   Compiling b v0.1.0\n";
        let bp = fold_cli_output(raw, OutputFoldProfile::Auto, Some("cargo build"), true);
        assert!(
            bp.raw_bypassed && bp.folded_lines == 0 && bp.text == raw && bp.raw_log_path.is_none()
        );
    }
}
