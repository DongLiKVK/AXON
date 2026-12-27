//! Task verification for committed candidates, including recovery after an applied merge.
use axon_bench::sandbox::{self, Sandbox};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use std::{io, thread};

use crate::pipeline::{PipelineError, run_dir_node_tests};
use axon_bench::{BenchConfig, InfraErrorKind, RunOutcome, validate_relative_path};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Verifier {
    #[default]
    Node,
    Cargo,
    CargoStrict,
}

/// Outcome of enforcing execution status and baseline test-count conservation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationGate {
    pub passed: bool,
    pub test_count_regression: bool,
    pub expected_min_tests: u32,
    pub observed_tests_run: u32,
    pub diagnostic: Option<String>,
}

impl Verifier {
    pub(crate) fn check_security(self, floor: axon_security::Level) -> io::Result<()> {
        use axon_security::Operation;
        let op = match self {
            Self::Node => Operation::GeneratedCode,
            Self::Cargo | Self::CargoStrict => Operation::CargoTests,
        };
        op.check(floor)?;
        Ok(())
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Node => "node --test",
            Self::Cargo => "cargo test",
            Self::CargoStrict => "cargo fmt + clippy + test",
        }
    }

    pub fn summary(self, stage: &str, passed: bool, result: &RunOutcome) -> String {
        let label = self.label();
        if passed {
            format!("{stage} {label} passed")
        } else {
            format!(
                "{stage} {label} failed (infra={:?}, failed={})",
                result.infra_error, result.tests_failed
            )
        }
    }

    /// Evaluate a verification outcome while enforcing minimum executed test count conservation.
    pub fn evaluate_outcome(
        self,
        stage: &str,
        outcome: &RunOutcome,
        expected_min_tests: Option<u32>,
    ) -> VerificationGate {
        let expected_min = expected_min_tests.unwrap_or(1).max(1);
        let base_passed = outcome.infra_error.is_none()
            && outcome.passed
            && outcome.exit_code == Some(0)
            && outcome.tests_run > 0
            && outcome.tests_failed == 0;
        let regressed = (base_passed && outcome.tests_run < expected_min)
            || (expected_min_tests.is_some_and(|m| m > 0)
                && outcome.exit_code == Some(0)
                && outcome.tests_failed == 0
                && outcome.tests_run < expected_min);
        if regressed {
            VerificationGate {
                passed: false,
                test_count_regression: true,
                expected_min_tests: expected_min,
                observed_tests_run: outcome.tests_run,
                diagnostic: Some(format!(
                    "{stage} {} failed [test_count_regression]: executed {} tests, below required minimum {}",
                    self.label(),
                    outcome.tests_run,
                    expected_min
                )),
            }
        } else if !base_passed {
            VerificationGate {
                passed: false,
                test_count_regression: false,
                expected_min_tests: expected_min,
                observed_tests_run: outcome.tests_run,
                diagnostic: Some(self.summary(stage, false, outcome)),
            }
        } else {
            VerificationGate {
                passed: true,
                test_count_regression: false,
                expected_min_tests: expected_min,
                observed_tests_run: outcome.tests_run,
                diagnostic: None,
            }
        }
    }

    pub fn summary_with_gate(
        self,
        stage: &str,
        gate: &VerificationGate,
        result: &RunOutcome,
    ) -> String {
        if gate.passed {
            self.summary(stage, true, result)
        } else {
            gate.diagnostic
                .clone()
                .unwrap_or_else(|| self.summary(stage, false, result))
        }
    }

    /// Validate protected test targets and allowed edits before preparing any worktree.
    pub fn validate(
        self,
        tests: &[String],
        allowed: Option<&[String]>,
    ) -> Result<(), PipelineError> {
        if self == Self::Node {
            return Ok(());
        }
        let plan = CargoPlan::from_tests(tests)?;
        let sources = plan.root.join("src");
        let Some(allowed) = allowed else {
            return Err(PipelineError::InvalidTaskSpec(
                "Cargo tasks require explicit allowFiles".into(),
            ));
        };
        for file in allowed {
            let path = Path::new(file);
            if file.contains('\\')
                || !path.starts_with(&sources)
                || path.extension().is_none_or(|ext| ext != "rs")
            {
                return Err(PipelineError::InvalidTaskSpec(format!(
                    "Cargo edits must be .rs files under {}: {file}",
                    sources.display()
                )));
            }
        }
        Ok(())
    }

    pub fn run(
        self,
        repo: &Path,
        tests: &[String],
        cfg: &BenchConfig,
    ) -> Result<RunOutcome, PipelineError> {
        if self == Self::Node {
            return run_dir_node_tests(repo, tests, cfg);
        }
        let plan = CargoPlan::from_tests(tests)?;
        self.check_security(axon_security::Level::L0)?;
        let mut run = CargoRun::new(cfg);
        if let Err(e) = run.verify(repo, &plan, self == Self::CargoStrict) {
            run.fail(InfraErrorKind::SandboxWriteFailed, &e.to_string());
        }
        run.result.duration_ms = run.started.elapsed().as_millis() as u64;
        Ok(run.result)
    }
}

struct CargoPlan<'a> {
    root: &'a Path,
    targets: Vec<&'a str>,
}

impl<'a> CargoPlan<'a> {
    // Map each protected file to exactly one conventional integration-test target.
    fn from_tests(files: &'a [String]) -> Result<Self, PipelineError> {
        let invalid = || {
            PipelineError::InvalidTaskSpec(
                "Cargo testFiles must name tests/<target>.rs in one package".into(),
            )
        };
        let mut root = None;
        let mut targets = Vec::new();
        for file in files {
            validate_relative_path(file).map_err(|_| invalid())?;
            let path = Path::new(file);
            let parent = path.parent().ok_or_else(invalid)?;
            let package = parent.parent().ok_or_else(invalid)?;
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .ok_or_else(invalid)?;
            if file.contains('\\')
                || !parent.ends_with("tests")
                || path.extension().is_none_or(|ext| ext != "rs")
                || name.starts_with('-')
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                || root.is_some_and(|prev| prev != package)
                || targets.contains(&name)
            {
                return Err(invalid());
            }
            root = Some(package);
            targets.push(name);
        }
        Ok(Self {
            root: root.ok_or_else(invalid)?,
            targets,
        })
    }
}

// Export only the recorded commit. Never copy user caches, untracked files or the
// live Git directory into Cargo. Use a private index to avoid touching the real one.
fn snapshot(repo: &Path, tmp: &Path) -> io::Result<PathBuf> {
    let root = tmp.join("source");
    std::fs::create_dir(&root)?;
    let git = |args: &[&str]| -> io::Result<Vec<u8>> {
        let mut cmd = Command::new("git");
        axon_store::worktree_git::hide_console_window(&mut cmd);
        let output = cmd
            .current_dir(repo)
            .env("GIT_INDEX_FILE", tmp.join("index"))
            .args(args)
            .output()?;
        if !output.status.success() {
            return Err(io::Error::other(String::from_utf8_lossy(&output.stderr)));
        }
        Ok(output.stdout)
    };
    git(&["read-tree", "HEAD"])?;
    let entries = git(&["ls-files", "--stage", "-z"])?;
    if entries.split(|c| *c == 0).any(|entry| {
        !entry.is_empty() && !entry.starts_with(b"100644 ") && !entry.starts_with(b"100755 ")
    }) {
        return Err(io::Error::other(
            "Cargo snapshot requires regular files without symlinks or submodules",
        ));
    }
    // Remove sensitive paths from the private index before any source export.
    for entry in entries.split(|c| *c == 0).filter(|row| !row.is_empty()) {
        let name = std::str::from_utf8(entry)
            .ok()
            .and_then(|s| s.split_once('\t'))
            .ok_or_else(|| io::Error::other("invalid snapshot path"))?
            .1;
        validate_relative_path(name).map_err(io::Error::other)?;
        if sandbox::private_path(name) {
            git(&["update-index", "--force-remove", "--", name])?;
        }
    }
    let prefix = format!(
        "--prefix={}/",
        root.display().to_string().replace('\\', "/")
    );
    git(&["checkout-index", "--all", &prefix])?;
    Ok(root)
}

struct CargoRun {
    started: Instant,
    deadline_started: Instant,
    timeout: Duration,
    cap: usize,
    result: RunOutcome,
}

impl CargoRun {
    fn new(cfg: &BenchConfig) -> Self {
        let now = Instant::now();
        Self {
            started: now,
            deadline_started: now,
            timeout: Duration::from_millis(cfg.timeout_ms.max(50)),
            cap: cfg.max_output_bytes.max(1024),
            result: RunOutcome::default(),
        }
    }

    fn record(&mut self, text: &str) {
        let log = &mut self.result.output_excerpt;
        let mut end = self.cap.saturating_sub(log.len()).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        log.push_str(&text[..end]);
        self.result.output_truncated |= end < text.len();
    }

    fn fail(&mut self, kind: InfraErrorKind, message: &str) {
        self.result.infra_error = Some(kind);
        self.record(message);
    }

    fn verify(&mut self, repo: &Path, plan: &CargoPlan<'_>, strict: bool) -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = snapshot(repo, tmp.path())?;
        let package = root.join(plan.root);
        let manifest = plan.root.join("Cargo.toml");
        if !root.join(&manifest).is_file() || !root.join("Cargo.lock").is_file() {
            return Err(io::Error::other(
                "missing committed package manifest or root Cargo.lock",
            ));
        }
        let manifest = manifest
            .to_str()
            .expect("path derived from UTF-8 testFiles");
        for name in &plan.targets {
            if !package.join("tests").join(format!("{name}.rs")).is_file() {
                return Err(io::Error::other(format!("missing committed test {name}")));
            }
        }
        let sandbox = sandbox::prepare(&root, None)?;
        // Exclude host-side read-only snapshot and LPAC toolchain staging (~880 MB)
        // from the guest Cargo execution deadline so parallel runs do not starve before spawn.
        self.deadline_started = Instant::now();
        if strict
            && (!self.step(
                &sandbox,
                &root,
                &["fmt", "--manifest-path", manifest, "--", "--check"],
            ) || !self.step(
                &sandbox,
                &root,
                &[
                    "clippy",
                    "--locked",
                    "--offline",
                    "--manifest-path",
                    manifest,
                    "--tests",
                    "--",
                    "-D",
                    "warnings",
                ],
            ))
        {
            return Ok(());
        }
        for name in &plan.targets {
            if !self.step(
                &sandbox,
                &root,
                &[
                    "test",
                    "--locked",
                    "--offline",
                    "--quiet",
                    "--manifest-path",
                    manifest,
                    "--test",
                    name,
                    "--",
                    "--format=terse",
                ],
            ) {
                return Ok(());
            }
        }
        self.result.passed = self.result.tests_run > 0 && self.result.tests_failed == 0;
        Ok(())
    }

    fn step(&mut self, sandbox: &Sandbox, root: &Path, args: &[&str]) -> bool {
        self.result.exit_code = None;
        self.result.sandbox = None;
        self.record(&format!("$ cargo {}\n", args.join(" ")));
        if self.deadline_started.elapsed() >= self.timeout {
            self.fail(InfraErrorKind::Timeout, "Cargo deadline exceeded");
            return false;
        }
        let mut cmd = Command::new("cargo");
        axon_store::worktree_git::hide_console_window(&mut cmd);
        cmd.args(args)
            .current_dir(root)
            .env("CARGO_TARGET_DIR", root.join("target"))
            .env("CARGO_NET_OFFLINE", "true")
            .env("CARGO_TERM_COLOR", "never")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = match sandbox.spawn(&mut cmd) {
            Ok(child) => child,
            Err(e) => {
                self.fail(InfraErrorKind::CargoMissingOrSpawnFailed, &e.to_string());
                return false;
            }
        };
        self.result.sandbox = sandbox::evidence(true);
        let cap = self.cap;
        let out = drain(child.stdout.take(), cap);
        let err = drain(child.stderr.take(), cap);
        let status = loop {
            if self.deadline_started.elapsed() >= self.timeout {
                sandbox::stop(&mut child);
                self.fail(InfraErrorKind::Timeout, "Cargo deadline exceeded");
                return false;
            }
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => thread::sleep(Duration::from_millis(10)),
                Err(e) => {
                    sandbox::stop(&mut child);
                    self.fail(InfraErrorKind::WaitFailed, &e.to_string());
                    return false;
                }
            }
        };
        self.result.exit_code = status.code();
        let mut stdout = String::new();
        for (index, channel) in [out, err].into_iter().enumerate() {
            let Ok((text, truncated)) =
                channel.recv_timeout(self.timeout.saturating_sub(self.deadline_started.elapsed()))
            else {
                self.fail(InfraErrorKind::Timeout, "Cargo output stream remained open");
                return false;
            };
            self.result.output_truncated |= truncated;
            self.record(&text);
            if index == 0 {
                stdout = text;
            }
        }
        if args[0] != "test" {
            return status.success();
        }
        let Some((passed, failed, ignored)) = stdout
            .lines()
            .rev()
            .find(|s| !s.trim().is_empty())
            .and_then(parse_summary)
        else {
            if status.success() {
                self.fail(InfraErrorKind::InvalidTestOutput, "Missing libtest summary");
            }
            return false;
        };
        if passed == 0 && failed == 0 {
            self.fail(
                if ignored == 0 {
                    InfraErrorKind::NoTestsDiscovered
                } else {
                    InfraErrorKind::AllTestsSkipped
                },
                "No active Rust tests",
            );
            return false;
        }
        let r = &mut self.result;
        r.tests_passed = r.tests_passed.saturating_add(passed);
        r.tests_failed = r.tests_failed.saturating_add(failed);
        r.tests_skipped = r.tests_skipped.saturating_add(ignored);
        r.tests_run = r.tests_passed.saturating_add(r.tests_failed);
        status.success() && failed == 0
    }
}

fn drain<R: io::Read + Send + 'static>(
    pipe: Option<R>,
    cap: usize,
) -> std::sync::mpsc::Receiver<(String, bool)> {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let (mut bytes, tail, truncated) = axon_bench::runner::read_bounded(pipe, cap);
        if truncated {
            bytes.extend_from_slice(b"\n...\n");
            bytes.extend(tail);
        }
        let _ = tx.send((String::from_utf8_lossy(&bytes).into_owned(), truncated));
    });
    rx
}

// A successful exit alone is insufficient. Require the standard Rust harness to
// report at least one executed test for each requested target.
fn parse_summary(line: &str) -> Option<(u32, u32, u32)> {
    let mut fields = line.strip_prefix("test result: ")?.split("; ");
    let (status, first) = fields.next()?.split_once(". ")?;
    let count = |s: &str, label: &str| {
        let n = s.strip_suffix(label)?;
        if !n.bytes().all(|v| v.is_ascii_digit()) {
            return None;
        }
        n.parse::<u32>().ok()
    };
    let passed = count(first, " passed")?;
    let failed = count(fields.next()?, " failed")?;
    let ignored = count(fields.next()?, " ignored")?;
    if status != (if failed == 0 { "ok" } else { "FAILED" })
        || fields.next()? != "0 measured"
        || fields.next()? != "0 filtered out"
        || !fields.next()?.starts_with("finished in ")
        || fields.next().is_some()
    {
        return None;
    }
    Some((passed, failed, ignored))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok_outcome(tests_run: u32) -> RunOutcome {
        RunOutcome {
            passed: tests_run > 0,
            exit_code: Some(0),
            tests_run,
            tests_passed: tests_run,
            tests_failed: 0,
            ..RunOutcome::default()
        }
    }

    #[test]
    fn evaluate_outcome_enforces_test_count_conservation() {
        let pass = Verifier::Node.evaluate_outcome("worktree", &ok_outcome(4), Some(3));
        assert!(pass.passed);
        assert!(!pass.test_count_regression);

        let shrunk = Verifier::Node.evaluate_outcome("worktree", &ok_outcome(1), Some(3));
        assert!(!shrunk.passed);
        assert!(shrunk.test_count_regression);
        assert!(
            shrunk
                .diagnostic
                .as_deref()
                .is_some_and(|d| d.contains("[test_count_regression]"))
        );

        let zero = Verifier::Cargo.evaluate_outcome("post-merge", &ok_outcome(0), Some(2));
        assert!(!zero.passed);
        assert!(zero.test_count_regression);
        assert!(
            Verifier::Cargo
                .summary_with_gate("post-merge", &zero, &ok_outcome(0))
                .contains("[test_count_regression]")
        );

        let assertion_fail = RunOutcome {
            passed: false,
            exit_code: Some(1),
            tests_run: 1,
            tests_passed: 0,
            tests_failed: 1,
            ..RunOutcome::default()
        };
        let normal = Verifier::Node.evaluate_outcome("worktree", &assertion_fail, Some(3));
        assert!(!normal.passed);
        assert!(!normal.test_count_regression);
    }
}
