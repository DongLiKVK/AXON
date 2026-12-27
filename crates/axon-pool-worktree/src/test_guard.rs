//! v4.1 Phase 3 test anti-dilution guard and parameterized `verifyCommand` whitelist.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use axon_security::l0_command::check_shell_command;
use axon_store::StoreError;
use axon_store::worktree_git::git_bytes;
use serde::{Deserialize, Serialize};

use axon_pool_transport::PoolError;

const MAX_VERIFY_CMD_BYTES: usize = 512;

/// Lexical test-signal counts extracted from a single source file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileTestMetrics {
    pub test_fns: usize,
    pub assertions: usize,
    pub skip_markers: usize,
}

/// Single test anti-dilution violation detected in a changed file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestAuditViolation {
    pub file_path: String,
    pub kind: String,
    pub detail: String,
}

/// Aggregated result of auditing candidate changes against baseline test metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestAuditReport {
    pub passed: bool,
    pub touched_existing_tests: bool,
    pub touched_test_files: Vec<String>,
    pub violations: Vec<TestAuditViolation>,
}

fn normalize_rel_path(path: &str) -> String {
    let mut s = path.replace('\\', "/");
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    s.trim_start_matches('/').to_string()
}

/// Return `true` when `path` is a conventional repository-relative test file path.
pub fn is_test_file_path(path: &str) -> bool {
    let norm = normalize_rel_path(path).to_ascii_lowercase();
    if norm.contains("/tests/") || norm.starts_with("tests/") || norm.starts_with("test/") {
        return true;
    }
    let name = norm.rsplit('/').next().unwrap_or(&norm);
    if name.starts_with("test_") {
        return true;
    }
    const SUFFIXES: &[&str] = &[
        "_test.rs",
        "_tests.rs",
        ".test.js",
        ".test.ts",
        ".test.mjs",
        ".spec.js",
        ".spec.ts",
        "_test.go",
        "_test.py",
    ];
    SUFFIXES.iter().any(|suffix| name.ends_with(suffix))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceLang {
    Rust,
    JsTs,
    Python,
    Go,
    Unknown,
}

fn detect_lang(path: &str) -> SourceLang {
    let ext = normalize_rel_path(path)
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase());
    match ext.as_deref() {
        Some("rs") => SourceLang::Rust,
        Some("js" | "ts" | "mjs" | "cjs" | "jsx" | "tsx") => SourceLang::JsTs,
        Some("py") => SourceLang::Python,
        Some("go") => SourceLang::Go,
        _ => SourceLang::Unknown,
    }
}

fn count_word_bounded(line: &str, needle: &str, reject_dot_prefix: bool) -> usize {
    let bytes = line.as_bytes();
    let (mut count, mut offset) = (0, 0);
    while let Some(pos) = line[offset..].find(needle) {
        let abs = offset + pos;
        let ok = abs == 0 || {
            let prev = bytes[abs - 1];
            !(prev.is_ascii_alphanumeric() || prev == b'_') && !(reject_dot_prefix && prev == b'.')
        };
        if ok {
            count += 1;
        }
        offset = abs + needle.len();
    }
    count
}

fn count_line_test_fns(trimmed: &str, lang: SourceLang) -> usize {
    let mut n = 0;
    if matches!(lang, SourceLang::Rust | SourceLang::Unknown) {
        n += trimmed.matches("#[test]").count()
            + trimmed.matches("#[tokio::test]").count()
            + trimmed.matches("#[tokio::test(").count();
    }
    if matches!(lang, SourceLang::JsTs | SourceLang::Unknown)
        && !trimmed.starts_with("fn ")
        && !trimmed.starts_with("pub fn ")
    {
        n += count_word_bounded(trimmed, "it(", true) + count_word_bounded(trimmed, "test(", true);
    }
    if matches!(lang, SourceLang::Python | SourceLang::Unknown)
        && (trimmed.starts_with("def test_") || trimmed.starts_with("async def test_"))
    {
        n += 1;
    }
    if matches!(lang, SourceLang::Go | SourceLang::Unknown) && trimmed.starts_with("func Test") {
        n += 1;
    }
    n
}

fn count_line_assertions(trimmed: &str) -> usize {
    const LITERALS: &[&str] = &[
        "assert!",
        "assert_eq!",
        "assert_ne!",
        "assert_matches!",
        "assert.equal(",
        "assert.strictEqual(",
        "assert.deepStrictEqual(",
        "assert.ok(",
        "self.assert",
    ];
    let mut n: usize = LITERALS
        .iter()
        .map(|pat| trimmed.matches(pat).count())
        .sum();
    n += count_word_bounded(trimmed, "expect(", false);
    if trimmed.starts_with("assert ") {
        n += 1;
    }
    n
}

fn count_line_skips(trimmed: &str) -> usize {
    const MARKERS: &[&str] = &[
        "#[ignore",
        ".skip(",
        ".todo(",
        "@unittest.skip",
        "@pytest.mark.skip",
        "t.Skip(",
    ];
    MARKERS.iter().map(|pat| trimmed.matches(pat).count()).sum()
}

/// Pure lexical line scanner counting test functions, assertions, and skip markers.
pub fn analyze_test_metrics(path: &str, content: &str) -> FileTestMetrics {
    let lang = detect_lang(path);
    let mut metrics = FileTestMetrics::default();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || trimmed.starts_with("//")
            || (trimmed.starts_with('#') && !trimmed.starts_with("#["))
        {
            continue;
        }
        metrics.test_fns += count_line_test_fns(trimmed, lang);
        metrics.assertions += count_line_assertions(trimmed);
        metrics.skip_markers += count_line_skips(trimmed);
    }
    metrics
}

fn read_base_file(
    repo_root: &Path,
    base_ref: &str,
    norm_file: &str,
) -> Result<Option<String>, PoolError> {
    let spec = format!("{base_ref}:{norm_file}");
    match git_bytes(repo_root, &["show", &spec]) {
        Ok(bytes) => Ok(Some(String::from_utf8_lossy(&bytes).into_owned())),
        Err(StoreError::Serialization(_)) => Ok(None),
        Err(err) => Err(PoolError::Store(err)),
    }
}

fn push_dilution_violations(
    file: &str,
    before: &FileTestMetrics,
    after: &FileTestMetrics,
    violations: &mut Vec<TestAuditViolation>,
) {
    let mut push = |kind: &str, detail: String| {
        violations.push(TestAuditViolation {
            file_path: file.to_string(),
            kind: kind.to_string(),
            detail,
        });
    };
    if after.test_fns < before.test_fns {
        push(
            "test_count_decreased",
            format!(
                "test functions decreased from {} to {}",
                before.test_fns, after.test_fns
            ),
        );
    }
    if after.assertions < before.assertions {
        push(
            "assertion_count_decreased",
            format!(
                "assertions decreased from {} to {}",
                before.assertions, after.assertions
            ),
        );
    }
    if after.skip_markers > before.skip_markers {
        push(
            "skip_marker_added",
            format!(
                "skip markers increased from {} to {}",
                before.skip_markers, after.skip_markers
            ),
        );
    }
}

/// Audit changed files in `worktree_path` against `base_ref` in `repo_root` for test dilution.
pub fn audit_test_anti_dilution(
    repo_root: &Path,
    base_ref: &str,
    worktree_path: &Path,
    changed_files: &[String],
) -> Result<TestAuditReport, PoolError> {
    let mut touched_existing_tests = false;
    let mut touched_test_files = Vec::new();
    let mut violations = Vec::new();

    for raw_file in changed_files {
        let file = normalize_rel_path(raw_file);
        if file.is_empty() {
            continue;
        }
        let base_opt = read_base_file(repo_root, base_ref, &file)?;
        let before = base_opt
            .as_deref()
            .map(|src| analyze_test_metrics(&file, src))
            .unwrap_or_default();
        let is_test = is_test_file_path(&file) || before.test_fns > 0;
        if !is_test {
            continue;
        }
        if base_opt.is_some() {
            touched_existing_tests = true;
            touched_test_files.push(file.clone());
        }
        let after_content = match fs::read(worktree_path.join(&file)) {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(err) if err.kind() == ErrorKind::NotFound => String::new(),
            Err(err) => return Err(PoolError::Io(err)),
        };
        let after = analyze_test_metrics(&file, &after_content);
        push_dilution_violations(&file, &before, &after, &mut violations);
    }

    Ok(TestAuditReport {
        passed: violations.is_empty(),
        touched_existing_tests,
        touched_test_files,
        violations,
    })
}

fn tokenize_command(cmd: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for ch in cmd.chars() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some(_) => cur.push(ch),
            None if ch == '\'' || ch == '"' => quote = Some(ch),
            None if ch.is_ascii_whitespace() => {
                if !cur.is_empty() {
                    tokens.push(std::mem::take(&mut cur));
                }
            }
            None => cur.push(ch),
        }
    }
    if quote.is_some() {
        return Err("verify command contains an unclosed quote".to_string());
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    Ok(tokens)
}

/// Validate a mission `verifyCommand` against syntax, chaining, network, L0, and prefix rules.
pub fn validate_mission_verify_command(cmd: &str) -> Result<(), String> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return Err("verify command must not be empty".to_string());
    }
    if cmd.len() > MAX_VERIFY_CMD_BYTES {
        return Err(format!(
            "verify command exceeds {MAX_VERIFY_CMD_BYTES} bytes"
        ));
    }
    if cmd.chars().any(char::is_control) {
        return Err("verify command must not contain control characters".to_string());
    }
    for bad in ["&&", "||", ";", "|", "`", "$(", ">", "<", "\n", "\r"] {
        if cmd.contains(bad) {
            return Err(format!(
                "verify command contains forbidden operator `{bad}`"
            ));
        }
    }
    let lower = cmd.to_ascii_lowercase();
    for net in ["http://", "https://", "--registry"] {
        if lower.contains(net) {
            return Err(format!(
                "verify command contains forbidden network token `{net}`"
            ));
        }
    }
    let tokens = tokenize_command(trimmed)?;
    for tok in &tokens {
        let base = tok
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or(tok)
            .to_ascii_lowercase();
        let base = base.strip_suffix(".exe").unwrap_or(&base);
        if matches!(base, "curl" | "wget" | "invoke-webrequest") {
            return Err(format!(
                "verify command contains forbidden network tool `{tok}`"
            ));
        }
    }
    let l0 = check_shell_command(trimmed);
    if !l0.allowed {
        return Err(format!(
            "verify command rejected by L0 guard ({}): {}",
            l0.rule_id.unwrap_or("unknown"),
            l0.reason.unwrap_or_default()
        ));
    }
    let refs: Vec<&str> = tokens.iter().map(String::as_str).collect();
    let allowed = matches!(
        refs.as_slice(),
        ["cargo", "test" | "check", ..]
            | ["npm" | "pnpm", "test", ..]
            | ["pytest", ..]
            | ["python" | "python3", "-m", "unittest", ..]
            | ["go", "test", ..]
    );
    if !allowed {
        return Err("verify command prefix is not in the mission allowlist".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_store::worktree_git::git_command;
    use tempfile::TempDir;

    fn run_git(dir: &Path, args: &[&str]) {
        let out = git_command(dir, args).unwrap().output().unwrap();
        assert!(out.status.success(), "git {:?} failed", args);
    }

    #[test]
    fn test_path_and_metric_counting() {
        assert!(is_test_file_path("crates/foo/tests/int.rs") && is_test_file_path("test/u.js"));
        assert!(is_test_file_path("src/a_test.go") && is_test_file_path("pkg/test_a.py"));
        assert!(!is_test_file_path("crates/axon-pool/src/lib.rs"));

        let rs = "#[test]\nfn a() { assert!(true); assert_eq!(1, 1); }\n#[tokio::test]\n#[ignore]\nasync fn b() {}\n";
        assert_eq!(
            analyze_test_metrics("a_test.rs", rs),
            FileTestMetrics {
                test_fns: 2,
                assertions: 2,
                skip_markers: 1
            }
        );
        let js =
            "it('ok', () => { expect(1).toBe(1); });\ntest.skip('s', () => {});\nre.test('x');\n";
        assert_eq!(
            analyze_test_metrics("a.spec.ts", js),
            FileTestMetrics {
                test_fns: 1,
                assertions: 1,
                skip_markers: 1
            }
        );
        let py = "def test_a():\n    assert 1 == 1\n@pytest.mark.skip\ndef test_b():\n    self.assertEqual(1, 1)\n";
        assert_eq!(
            analyze_test_metrics("test_a.py", py),
            FileTestMetrics {
                test_fns: 2,
                assertions: 2,
                skip_markers: 1
            }
        );
        assert_eq!(
            analyze_test_metrics("a_test.go", "func TestA(t *testing.T) { t.Skip(\"x\") }\n"),
            FileTestMetrics {
                test_fns: 1,
                assertions: 0,
                skip_markers: 1
            }
        );
    }

    #[test]
    fn audit_detects_dilution_and_allows_additions() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        run_git(root, &["init", "-b", "main"]);
        run_git(root, &["config", "user.email", "t@example.com"]);
        run_git(root, &["config", "user.name", "Tester"]);
        let base_src =
            "#[test]\nfn t1() { assert_eq!(1, 1); }\n#[test]\nfn t2() { assert!(true); }\n";
        fs::create_dir_all(root.join("tests")).unwrap();
        fs::write(root.join("tests/core.rs"), base_src).unwrap();
        run_git(root, &["add", "."]);
        run_git(root, &["commit", "-m", "base"]);

        fs::write(
            root.join("tests/core.rs"),
            format!("{base_src}#[test]\nfn t3() {{ assert_ne!(1, 2); }}\n"),
        )
        .unwrap();
        fs::write(
            root.join("tests/new_test.rs"),
            "#[test]\nfn n() { assert!(true); }\n",
        )
        .unwrap();
        let ok = audit_test_anti_dilution(
            root,
            "HEAD",
            root,
            &["tests/core.rs".into(), "tests/new_test.rs".into()],
        )
        .unwrap();
        assert!(ok.passed && ok.touched_existing_tests);
        assert_eq!(ok.touched_test_files, vec!["tests/core.rs"]);

        fs::write(
            root.join("tests/core.rs"),
            "#[test]\n#[ignore]\nfn t1() {}\n",
        )
        .unwrap();
        let bad = audit_test_anti_dilution(root, "HEAD", root, &["tests/core.rs".into()]).unwrap();
        assert!(!bad.passed);
        let kinds: Vec<&str> = bad.violations.iter().map(|v| v.kind.as_str()).collect();
        assert_eq!(
            kinds,
            vec![
                "test_count_decreased",
                "assertion_count_decreased",
                "skip_marker_added"
            ]
        );
    }

    #[test]
    fn verify_command_allowlist_and_denylist() {
        for ok in [
            "cargo test -p axon-pool --lib",
            "cargo check --workspace",
            "npm test -- --runInBand",
            "pnpm test",
            "pytest tests/test_core.py",
            "python -m unittest discover",
            "python3 -m unittest tests/test_core.py",
            "go test ./...",
        ] {
            assert!(
                validate_mission_verify_command(ok).is_ok(),
                "should allow `{ok}`"
            );
        }
        let too_long = "a".repeat(513);
        for bad in [
            "",
            &too_long,
            "cargo test && rm -rf /",
            "cargo test || true",
            "cargo test; id",
            "cargo test | cat",
            "cargo test $(whoami)",
            "cargo test `id`",
            "cargo test > out.txt",
            "cargo test\necho hi",
            "cargo test https://evil.test",
            "npm test --registry=http://x",
            "cargo test curl",
            "cargo test Invoke-WebRequest",
            "rm -rf /",
            "git push --force",
        ] {
            assert!(
                validate_mission_verify_command(bad).is_err(),
                "should reject `{bad}`"
            );
        }
    }
}
