//! Exercise native Cargo verification without Node, external services or a shared build cache.
use std::{fs, path::Path, process::Command};

use axon_bench::{BenchConfig, InfraErrorKind};
use axon_cli::git_ops::{commit_all, git, init_temp_git_repo};
use axon_cli::pipeline::TaskSpec;
use axon_cli::verifier::Verifier;
use serde_json::{Value, json};
use tempfile::TempDir;

#[path = "cargo_verifier/recovery.rs"]
mod recovery;

fn task() -> Value {
    json!({"taskId":"check-rust", "title":"Rust regression", "prompt":"Fix the boundary",
           "testFiles":["tests/check.rs"], "allowFiles":["src/lib.rs"],
           "maxAttempts":2, "verifier":"cargo"})
}

#[test]
fn cargo_requires_explicit_package_sources_and_integration_tests() {
    let valid =
        |value| serde_json::from_value::<TaskSpec>(value).is_ok_and(|t| t.validate().is_ok());
    assert!(valid(task()));
    let mut legacy = task();
    legacy.as_object_mut().unwrap().remove("verifier");
    assert_eq!(
        serde_json::from_value::<TaskSpec>(legacy).unwrap().verifier,
        Verifier::Node
    );
    for files in [
        json!(null),
        json!([]),
        json!(["tests/check.rs"]),
        json!(["Cargo.toml"]),
        json!(["build.rs"]),
        json!(["other/src/lib.rs"]),
        json!(["src/../tests/extra.rs"]),
    ] {
        let mut t = task();
        t["allowFiles"] = files;
        assert!(!valid(t));
    }
    for tests in [
        json!(["tests/--help.rs"]),
        json!(["src/main.rs"]),
        json!(["tests/a.rs", "other/tests/b.rs"]),
    ] {
        let mut t = task();
        t["testFiles"] = tests;
        assert!(!valid(t));
    }
    let mut unknown = task();
    unknown["verifier"] = json!("shell");
    assert!(!valid(unknown));
}

fn fixture() -> TempDir {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("tests")).unwrap();
    init_temp_git_repo(&repo).unwrap();
    fs::write(
        repo.join("Cargo.toml"),
        "[package]\nname = \"probe\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .unwrap();
    fs::write(
        repo.join("Cargo.lock"),
        "version = 4\n\n[[package]]\nname = \"probe\"\nversion = \"0.1.0\"\n",
    )
    .unwrap();
    fs::write(
        repo.join("src/lib.rs"),
        "pub fn value() -> u8 {\n    0\n}\n",
    )
    .unwrap();
    fs::write(
        repo.join("tests/check.rs"),
        "#[test]\nfn check() {\n    assert_eq!(probe::value(), 2);\n}\n",
    )
    .unwrap();
    fs::write(repo.join("tests/empty.rs"), "").unwrap();
    fs::write(
        repo.join("tests/ignored.rs"),
        "#[test]\n#[ignore]\nfn skipped() {}\n",
    )
    .unwrap();
    commit_all(&repo, "fixture").unwrap();
    tmp
}

fn run_pair(dir: &Path, task: Value, file: &str, bad: &str, good: &str) -> Value {
    let script = json!({"sourceKind":"mock", "attempts": [
        {"edits":{(file): bad}, "actualCost":1},
        {"edits":{(file): good}, "actualCost":1}
    ]});
    fs::write(dir.join("task.json"), task.to_string()).unwrap();
    fs::write(dir.join("script.json"), script.to_string()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["run", "--task"])
        .arg(dir.join("task.json"))
        .arg("--repo")
        .arg(dir.join("repo"))
        .arg("--db")
        .arg(dir.join("run.db"))
        .arg("--provider-script")
        .arg(dir.join("script.json"))
        .args(["--timeout-ms", "120000", "--json"])
        .output()
        .unwrap();
    let r: Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
    assert!(output.status.success() && r["ok"] == true, "{r:#}");
    assert_eq!(r["attempts"][0]["verificationStatus"], "failed");
    assert!(
        r["attempts"][0]["verification"]["testsFailed"]
            .as_u64()
            .unwrap()
            > 0,
        "{r:#}"
    );
    assert_eq!(r["attempts"][1]["verificationStatus"], "passed");
    assert_eq!(r["postMergeVerify"]["passed"], true);
    assert_eq!(r["deliveryStatus"], "delivered");
    assert_eq!(r["replay"]["ok"], true);
    r
}

#[test]
fn native_retry_rechecks_after_merge_with_clean_target() {
    let tmp = fixture();
    let repo = tmp.path().join("repo");
    fs::write(repo.join("scratch.txt"), "untouched").unwrap();
    let r = run_pair(
        tmp.path(),
        task(),
        "src/lib.rs",
        "pub fn value() -> u8 { 1 }",
        "pub fn value() -> u8 { 2 }",
    );
    assert_eq!(r["postMergeVerify"]["testsPassed"], 1);
    assert!(!repo.join("target").exists());
    assert_eq!(
        fs::read_to_string(repo.join("scratch.txt")).unwrap(),
        "untouched"
    );
    assert_eq!(
        git(&repo, &["diff", "--name-only", "HEAD~1", "HEAD"])
            .unwrap()
            .trim(),
        "src/lib.rs"
    );
}

#[test]
fn cargo_rejects_empty_ignored_and_missing_targets() {
    let tmp = fixture();
    let repo = tmp.path().join("repo");
    fs::write(repo.join("tests/untracked.rs"), "#[test] fn fake() {}").unwrap();
    for (name, expected) in [
        ("empty", InfraErrorKind::NoTestsDiscovered),
        ("ignored", InfraErrorKind::AllTestsSkipped),
        ("untracked", InfraErrorKind::SandboxWriteFailed),
    ] {
        let r = Verifier::Cargo
            .run(
                &repo,
                &[format!("tests/{name}.rs")],
                &BenchConfig {
                    timeout_ms: 60_000,
                    ..BenchConfig::default()
                },
            )
            .unwrap();
        assert!(!r.passed);
        assert_eq!(r.infra_error, Some(expected), "{r:?}");
    }
}

#[test]
fn deadline_and_strict_format_failure_cannot_pass() {
    let tmp = fixture();
    let repo = tmp.path().join("repo");
    let files = ["tests/check.rs".into()];
    fs::write(repo.join("src/lib.rs"), "pub fn value()->u8{2}\n").unwrap();
    commit_all(&repo, "bad formatting").unwrap();
    let strict_cfg = BenchConfig {
        timeout_ms: 60_000,
        ..BenchConfig::default()
    };
    let r = Verifier::CargoStrict
        .run(&repo, &files, &strict_cfg)
        .unwrap();
    assert!(
        !r.passed && r.exit_code.is_some_and(|code| code != 0),
        "{r:?}"
    );
    assert!(r.output_excerpt.contains("cargo fmt"));
    fs::write(
        repo.join("tests/check.rs"),
        "#[test] fn slow() { std::thread::sleep(std::time::Duration::from_secs(15)); }\n",
    )
    .unwrap();
    commit_all(&repo, "timeout").unwrap();
    let cfg = BenchConfig {
        timeout_ms: 800,
        ..BenchConfig::default()
    };
    let r = Verifier::Cargo.run(&repo, &files, &cfg).unwrap();
    assert!(!r.passed);
    assert_eq!(r.infra_error, Some(InfraErrorKind::Timeout), "{r:?}");
}

#[cfg(windows)]
#[test]
fn native_test_cannot_access_host_or_rewrite_inputs() {
    use std::net::TcpListener;
    let tmp = fixture();
    let repo = tmp.path().join("repo");
    let secret = tmp.path().join("outside.txt");
    fs::write(&secret, "host-only").unwrap();
    fs::write(repo.join(".env"), "sample").unwrap();
    fs::create_dir(repo.join(".cargo")).unwrap();
    fs::write(repo.join(".cargo/credentials.toml"), "sample").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let guest = r#"
        use std::{fs, io::ErrorKind, net::TcpStream, time::Duration};
        #[test]
        fn isolated() {
            let ready = std::env::temp_dir().join("descendant");
            if std::env::var_os("AXON_SLEEP_HELPER").is_some() {
                fs::write(&ready, "alive").unwrap();
                std::thread::sleep(Duration::from_secs(90));
                return;
            }
            let outside = r"@HOST@";
            assert!(!std::path::Path::new(".env").exists());
            assert!(!std::path::Path::new(".cargo/credentials.toml").exists());
            assert_eq!(fs::read(outside).unwrap_err().kind(), ErrorKind::PermissionDenied);
            assert_eq!(fs::write(outside,"bad").unwrap_err().kind(), ErrorKind::PermissionDenied);
            assert_eq!(fs::write("tests/boundary.rs","bad").unwrap_err().kind(), ErrorKind::PermissionDenied);
            assert_eq!(fs::write("src/lib.rs","bad").unwrap_err().kind(), ErrorKind::PermissionDenied);
            assert!(std::env::var_os("USERPROFILE").unwrap().to_string_lossy().contains("axon-lpac-"));
            let tmp = std::env::temp_dir().join("inside");
            fs::write(&tmp,"ok").unwrap();
            assert_eq!(fs::read_to_string(tmp).unwrap(), "ok");
            let host = "@ADDRESS@".parse().unwrap();
            let err = TcpStream::connect_timeout(&host, Duration::from_secs(2)).unwrap_err();
            assert!(matches!(err.kind(), ErrorKind::PermissionDenied | ErrorKind::TimedOut), "{err:?}");
            // The child keeps the test output pipe open after the harness exits.
            // The host must reap it, or the 60-second verification deadline fails.
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .env("AXON_SLEEP_HELPER", "1").spawn().unwrap();
            for _ in 0..200 {
                if ready.exists() { break; }
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(ready.exists() && child.try_wait().unwrap().is_none());
        }
    "#.replace("@HOST@", secret.to_str().unwrap()).replace("@ADDRESS@", &listener.local_addr().unwrap().to_string());
    fs::write(repo.join("tests/boundary.rs"), guest).unwrap();
    commit_all(&repo, "host canary").unwrap();
    let cfg = BenchConfig {
        timeout_ms: 60_000,
        ..BenchConfig::default()
    };
    let run = Verifier::Cargo
        .run(&repo, &["tests/boundary.rs".into()], &cfg)
        .unwrap();
    assert!(run.passed && run.tests_passed == 1, "{run:?}");
    let policy = run.sandbox.as_ref().unwrap();
    assert_eq!(policy.backend, "windows-lpac-job");
    assert_eq!(
        (
            policy.active_processes,
            policy.cpu_percent,
            policy.memory_mib
        ),
        (48, 50, 3072)
    );
    assert!(!policy.network_capabilities);
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(fs::read_to_string(secret).unwrap(), "host-only");
}

/// Run explicitly from the AXON checkout. Each verification builds the real core
/// from scratch. The negative candidate protects exact charges but misses refunds.
fn bootstrap_checkout() -> TempDir {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_temp_git_repo(&repo).unwrap();
    let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let paths = git(
        &checkout,
        &["ls-files", "-z", "--", "Cargo.toml", "Cargo.lock", "crates"],
    )
    .unwrap();
    // Include new Rust modules and manifests when bootstrapping before the first commit.
    let additions = git(
        &checkout,
        &[
            "ls-files",
            "--others",
            "--exclude-standard",
            "-z",
            "--",
            ":(glob)crates/*/Cargo.toml",
            ":(glob)crates/*/src/**/*.rs",
            "crates/axon-security/tests/floor.rs",
        ],
    )
    .unwrap();
    for file in paths
        .split_terminator('\0')
        .chain(additions.split_terminator('\0'))
    {
        let dest = repo.join(file);
        fs::create_dir_all(dest.parent().unwrap()).unwrap();
        fs::copy(checkout.join(file), dest).unwrap();
    }
    tmp
}

#[test]
#[ignore = "builds and verifies three isolated copies of axon-security"]
fn bootstrap_security_floor() {
    let tmp = bootstrap_checkout();
    let repo = tmp.path().join("repo");
    let file = "crates/axon-security/src/lib.rs";
    let good = fs::read_to_string(repo.join(file)).unwrap();
    let rule = "Self::GeneratedCode | Self::CargoTests | Self::Swarm => Level::L2,";
    assert_eq!(good.matches(rule).count(), 1);
    // Only the disposable checkout is changed. The verifying CLI stays outside it.
    let variant = |level: &str| good.replace(rule, &rule.replace("L2", level));
    fs::write(repo.join(file), variant("L0")).unwrap();
    commit_all(&repo, "fixture with a missing native isolation floor").unwrap();
    let mut t = task();
    t["verifier"] = json!("cargoStrict");
    t["testFiles"] = json!(["crates/axon-security/tests/floor.rs"]);
    t["allowFiles"] = json!([file]);
    let r = run_pair(tmp.path(), t, file, &variant("L1"), &good);
    let first = &r["attempts"][0]["verification"];
    assert!(
        first["outputExcerpt"]
            .as_str()
            .unwrap()
            .contains("generated_code_cannot_request_host_execution")
    );
    let post = &r["postMergeVerify"];
    for check in [first, &r["attempts"][1]["verification"], post] {
        assert_eq!(check["sandbox"]["backend"], "windows-lpac-job");
        assert_eq!(check["sandbox"]["networkCapabilities"], false);
    }
    assert_eq!(post["testsPassed"], 3);
    assert_eq!(
        post["testsPassed"],
        r["attempts"][1]["verification"]["testsPassed"]
    );
    assert_eq!(
        git(&repo, &["diff", "--name-only", "HEAD~1", "HEAD"])
            .unwrap()
            .trim(),
        file
    );
    assert_eq!(
        fs::read_to_string(repo.join(file))
            .unwrap()
            .replace("\r\n", "\n"),
        good.replace("\r\n", "\n")
    );
    println!(
        "AXON bootstrap {} rejected {} failing test(s), passed {} after merge, replayed {} events",
        r["runId"], first["testsFailed"], post["testsPassed"], r["replay"]["eventCount"]
    );
}

#[test]
#[ignore = "builds and verifies three isolated copies of axon-core"]
fn bootstrap_budget_guard() {
    let tmp = bootstrap_checkout();
    let repo = tmp.path().join("repo");
    let file = "crates/axon-core/src/budget.rs";
    let good = fs::read_to_string(repo.join(file)).unwrap();
    let guard = " || self.reserved - held < self.unknown_held";
    assert_eq!(
        good.matches(guard).count(),
        1,
        "update the fault injection after a guard refactor"
    );
    let bad = good.replace(
        guard,
        " || (actual == held && self.reserved - held < self.unknown_held)",
    );
    fs::write(repo.join(file), good.replace(guard, "")).unwrap();
    commit_all(&repo, "reproduce settlement before the unknown-hold guard").unwrap();

    let mut t = task();
    t["verifier"] = json!("cargoStrict");
    t["testFiles"] = json!([
        "crates/axon-core/tests/spec_conformance.rs",
        "crates/axon-core/tests/kernel_tests.rs"
    ]);
    t["allowFiles"] = json!([file]);
    let r = run_pair(tmp.path(), t, file, &bad, &good);
    let before = &r["attempts"][0]["verification"];
    assert!(
        before["outputExcerpt"]
            .as_str()
            .unwrap()
            .contains("settlement_does_not_spend_unknown_holds_on_error")
    );
    let post = &r["postMergeVerify"];
    assert_eq!(
        post["testsPassed"],
        r["attempts"][1]["verification"]["testsPassed"]
    );
    assert!(post["testsPassed"].as_u64().unwrap() >= 11);
    assert_eq!(
        git(&repo, &["diff", "--name-only", "HEAD~1", "HEAD"])
            .unwrap()
            .trim(),
        file
    );
    assert_eq!(
        fs::read_to_string(repo.join(file))
            .unwrap()
            .replace("\r\n", "\n"),
        good.replace("\r\n", "\n")
    );
    println!(
        "AXON bootstrap {} rejected {} failing test(s), passed {} after merge, replayed {} events",
        r["runId"], before["testsFailed"], post["testsPassed"], r["replay"]["eventCount"]
    );
}
