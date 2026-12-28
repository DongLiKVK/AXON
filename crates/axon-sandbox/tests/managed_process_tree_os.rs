//! Independent OS-level verification tests for `axon_sandbox::process_tree`.
//!
//! All fixtures are harmless self-re-executions via `std::env::current_exe()` dispatched through
//! `AXON_A02_FIXTURE_MODE` and `--exact a02_fixture_entry`. No external services, real credentials,
//! or network endpoints are touched. Every process-reap / hard-kill test spawns an independent
//! unrelated control process outside any test Job Object and asserts that it remains alive with
//! an unchanged `create_time_100ns` throughout.

#![cfg(windows)]

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use axon_sandbox::current_process_create_time_100ns;
use axon_sandbox::process_tree::{
    AdmissionCloseReason, AdmissionState, EnvironmentPolicy, LaunchFaultInjection,
    ManagedProcessTree, ManagedSpawnSpec, ProcessOwnershipClass, ProcessTreeError,
    ProcessTreeLimits, ProcessWaitEvidence, UNVERIFIED_PLATFORMS, current_process_handle_count,
    is_pid_alive_with_create_time, tick_count_ms, unbiased_interrupt_time_100ns,
    wait_pid_exit_verified,
};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

const FIXTURE_MODE_ENV: &str = "AXON_A02_FIXTURE_MODE";
const FIXTURE_DIR_ENV: &str = "AXON_A02_DIR";
const FIXTURE_ROLE_ENV: &str = "AXON_A02_ROLE";
const FIXTURE_STOP_FILE_ENV: &str = "AXON_A02_STOP_FILE";
const FIXTURE_MARKER_FILE_ENV: &str = "AXON_A02_MARKER_FILE";
const FIXTURE_ALLOWLIST_KEY_ENV: &str = "AXON_A02_ALLOWLIST_KEY";
const FIXTURE_SLEEP_MS_ENV: &str = "AXON_A02_SLEEP_MS";
const MOCK_CREDENTIAL_ENV: &str = "SYNOE_TEST_MOCK_PAID_CREDENTIAL";
const MOCK_CREDENTIAL_VALUE: &str = "mock-only-never-real";
const FIXTURE_ARGS: &[&str] = &[
    "--exact",
    "a02_fixture_entry",
    "--nocapture",
    "--test-threads=1",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProcRecord {
    role: String,
    pid: u32,
    create_time_100ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostReadyRecord {
    pid: u32,
    create_time_100ns: u64,
    active_process_count: u32,
    job_handle_inheritable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EnvProbeRecord {
    pid: u32,
    create_time_100ns: u64,
    allowlist_value: Option<String>,
    saw_mock_credential: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EnvRelaySummary {
    host_saw_mock_credential: bool,
    child_record: EnvProbeRecord,
    child_exit_code: Option<i32>,
    active_process_count_after: u32,
    job_handle_inheritable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HandleLeakSummary {
    warmup_rounds: u32,
    measured_rounds: u32,
    handles_before: u32,
    handles_after: u32,
    handle_delta: i64,
    job_handle_inheritable: bool,
    assign_failures_observed: u32,
    normal_runs_observed: u32,
}

fn current_exe() -> PathBuf {
    env::current_exe().expect("resolve current test executable path")
}

fn write_json_atomic<T: Serialize>(path: &Path, value: &T) {
    let tmp = path.with_extension("json.tmp");
    let data = serde_json::to_vec_pretty(value).expect("serialize fixture record");
    fs::write(&tmp, data).expect("write temp fixture record");
    fs::rename(&tmp, path).expect("atomically publish fixture record");
}

fn read_json_wait<T: for<'de> Deserialize<'de>>(path: &Path, timeout: Duration) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(bytes) = fs::read(path)
            && let Ok(parsed) = serde_json::from_slice::<T>(&bytes)
        {
            return parsed;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for fixture file {}",
            path.display()
        );
        thread::sleep(Duration::from_millis(15));
    }
}

fn record_self(dir: &Path, role: &str) -> ProcRecord {
    let rec = ProcRecord {
        role: role.to_string(),
        pid: std::process::id(),
        create_time_100ns: current_process_create_time_100ns().expect("query self create_time"),
    };
    write_json_atomic(&dir.join(format!("{role}.json")), &rec);
    rec
}

fn spawn_raw_fixture(mode: &str, dir: &Path, extra_env: &[(&str, &str)]) -> Child {
    let mut cmd = Command::new(current_exe());
    cmd.args(FIXTURE_ARGS)
        .env(FIXTURE_MODE_ENV, mode)
        .env(FIXTURE_DIR_ENV, dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.spawn().expect("spawn harmless self-fixture")
}

fn minimal_fixture_env(mode: &str, dir: &Path, extras: &[(&str, String)]) -> EnvironmentPolicy {
    let mut map = BTreeMap::new();
    map.insert(FIXTURE_MODE_ENV.to_string(), mode.to_string());
    map.insert(
        FIXTURE_DIR_ENV.to_string(),
        dir.to_string_lossy().into_owned(),
    );
    for sys_key in ["SystemRoot", "WINDIR"] {
        if let Some(val) = env::var_os(sys_key) {
            map.insert(
                sys_key.to_ascii_uppercase(),
                val.to_string_lossy().into_owned(),
            );
        }
    }
    for (k, v) in extras {
        map.insert((*k).to_string(), v.clone());
    }
    EnvironmentPolicy::MinimalAllowlist(map)
}

fn make_spec(
    owner_id: &str,
    epoch: u64,
    lease_ttl_ms: u64,
    env: EnvironmentPolicy,
    capture_stdio: bool,
    fault_injection: LaunchFaultInjection,
) -> ManagedSpawnSpec {
    ManagedSpawnSpec {
        program: current_exe(),
        args: FIXTURE_ARGS.iter().map(|s| (*s).to_string()).collect(),
        cwd: None,
        ownership: ProcessOwnershipClass::Dedicated {
            owner_id: owner_id.to_string(),
            epoch,
            lease_ttl_ms,
        },
        env,
        capture_stdio,
        fault_injection,
    }
}

fn default_limits(active_processes: u32) -> ProcessTreeLimits {
    ProcessTreeLimits {
        active_processes,
        memory_mib: Some(256),
        cpu_percent: None,
    }
}

fn wait_job_active_zero(tree: &ManagedProcessTree, timeout: Duration) -> (u32, u32, u64) {
    let immediate = tree
        .active_process_count()
        .expect("query initial active_process_count");
    let started = Instant::now();
    let mut current = immediate;
    while current != 0 && started.elapsed() < timeout {
        thread::sleep(Duration::from_millis(5));
        current = tree
            .active_process_count()
            .expect("poll active_process_count");
    }
    (immediate, current, started.elapsed().as_millis() as u64)
}

fn print_proc(label: &str, rec: &ProcRecord) {
    println!(
        "[evidence] role={label} fixture_role={} pid={} create_time_100ns={}",
        rec.role, rec.pid, rec.create_time_100ns
    );
}

fn print_wait_evidence(label: &str, ev: &ProcessWaitEvidence) {
    println!(
        "[evidence] wait role={label} pid={} expected_ct={:?} observed_ct={:?} exited={} pid_reused={} exit_code={:?} wait_elapsed_ms={} detail={}",
        ev.pid,
        ev.expected_create_time_100ns,
        ev.observed_create_time_100ns,
        ev.exited,
        ev.pid_reused,
        ev.exit_code,
        ev.wait_elapsed_ms,
        ev.detail
    );
}

struct ControlGuard {
    child: Child,
    record: ProcRecord,
    stop_file: PathBuf,
    cleaned: bool,
}

impl ControlGuard {
    fn start(dir: &Path, role: &str) -> Self {
        let stop_file = dir.join(format!("{role}.stop"));
        let stop_str = stop_file.to_string_lossy().into_owned();
        let child = spawn_raw_fixture(
            "hold_until_stop",
            dir,
            &[(FIXTURE_ROLE_ENV, role), (FIXTURE_STOP_FILE_ENV, &stop_str)],
        );
        let record: ProcRecord =
            read_json_wait(&dir.join(format!("{role}.json")), Duration::from_secs(10));
        assert_eq!(
            record.pid,
            child.id(),
            "control record PID must match Child::id"
        );
        print_proc(role, &record);
        Self {
            child,
            record,
            stop_file,
            cleaned: false,
        }
    }

    fn assert_alive_unchanged(&mut self, checkpoint: &str) {
        assert!(
            self.child.try_wait().expect("try_wait control").is_none(),
            "control process `{}` exited unexpectedly at {checkpoint}",
            self.record.role
        );
        let alive = is_pid_alive_with_create_time(self.record.pid, self.record.create_time_100ns)
            .expect("query control liveness");
        assert!(
            alive,
            "control process `{}` pid={} ct={} missing or replaced at {checkpoint}",
            self.record.role, self.record.pid, self.record.create_time_100ns
        );
        println!(
            "[evidence] control_alive role={} checkpoint={checkpoint} pid={} create_time_100ns={}",
            self.record.role, self.record.pid, self.record.create_time_100ns
        );
    }

    fn stop_and_wait(&mut self) -> ProcessWaitEvidence {
        let _ = fs::write(&self.stop_file, b"stop");
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if self.child.try_wait().ok().flatten().is_some() {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        self.cleaned = true;
        let ev = wait_pid_exit_verified(
            self.record.pid,
            Some(self.record.create_time_100ns),
            Duration::from_secs(3),
        );
        print_wait_evidence(&format!("{}_cleanup", self.record.role), &ev);
        ev
    }
}

impl Drop for ControlGuard {
    fn drop(&mut self) {
        if !self.cleaned {
            let _ = fs::write(&self.stop_file, b"stop");
            let deadline = Instant::now() + Duration::from_secs(1);
            while Instant::now() < deadline {
                if self.child.try_wait().ok().flatten().is_some() {
                    return;
                }
                thread::sleep(Duration::from_millis(10));
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct ChildKillGuard {
    child: Option<Child>,
}

impl ChildKillGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn kill_and_wait(&mut self) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("child already taken");
        child.kill().expect("TerminateProcess via Child::kill");
        child.wait().expect("wait killed child")
    }
}

impl Drop for ChildKillGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take()
            && child.try_wait().ok().flatten().is_none()
        {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn fixture_hold_loop(dir: &Path) {
    let role = env::var(FIXTURE_ROLE_ENV).unwrap_or_else(|_| "holder".to_string());
    let stop_file = env::var_os(FIXTURE_STOP_FILE_ENV).map(PathBuf::from);
    let _rec = record_self(dir, &role);
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if let Some(ref stop) = stop_file
            && stop.exists()
        {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn fixture_spawn_descendant(mode: &str, dir: &Path, wait_for_child: bool) {
    let role = env::var(FIXTURE_ROLE_ENV).unwrap_or_else(|_| mode.to_string());
    let _rec = record_self(dir, &role);
    let next_mode = match mode {
        "parent_short" => Some(("child_short", "child")),
        "child_short" => Some(("grandchild_short", "grandchild")),
        "parent_hold" => Some(("child_hold", "child")),
        "child_hold" => Some(("grandchild_hold", "grandchild")),
        "parent_two_hold" => Some(("child_hold", "child")),
        _ => None,
    };
    if let Some((child_mode, child_role)) = next_mode {
        let mut child = spawn_raw_fixture(child_mode, dir, &[(FIXTURE_ROLE_ENV, child_role)]);
        if wait_for_child {
            let st = child.wait().expect("wait descendant fixture");
            assert!(st.success(), "descendant `{child_role}` failed: {st:?}");
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            thread::sleep(Duration::from_millis(25));
        }
        let _ = child.kill();
        let _ = child.wait();
    } else if mode.ends_with("_short") {
        let sleep_ms: u64 = env::var(FIXTURE_SLEEP_MS_ENV)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(80);
        thread::sleep(Duration::from_millis(sleep_ms));
    } else {
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            thread::sleep(Duration::from_millis(25));
        }
    }
}

fn fixture_disposable_job_host(dir: &Path) {
    let host_rec = record_self(dir, "host");
    let mut tree = ManagedProcessTree::new("a02-hard-kill", 1, 30_000, default_limits(16))
        .expect("create host ManagedProcessTree");
    let job_inheritable = tree.job_handle_inheritable().expect("check job inherit");
    assert!(!job_inheritable, "Job handle must not be inheritable");

    let env_policy = minimal_fixture_env(
        "parent_hold",
        dir,
        &[(FIXTURE_ROLE_ENV, "parent".to_string())],
    );
    let spec = make_spec(
        "a02-hard-kill",
        1,
        30_000,
        env_policy,
        false,
        LaunchFaultInjection::None,
    );
    let _parent = tree.spawn_dedicated(&spec).expect("spawn parent_hold");

    let _parent_rec: ProcRecord = read_json_wait(&dir.join("parent.json"), Duration::from_secs(10));
    let _child_rec: ProcRecord = read_json_wait(&dir.join("child.json"), Duration::from_secs(10));
    let _grand_rec: ProcRecord =
        read_json_wait(&dir.join("grandchild.json"), Duration::from_secs(10));
    let active = tree.active_process_count().expect("query host job active");
    assert!(
        active >= 3,
        "expected at least 3 active processes, got {active}"
    );

    write_json_atomic(
        &dir.join("host_ready.json"),
        &HostReadyRecord {
            pid: host_rec.pid,
            create_time_100ns: host_rec.create_time_100ns,
            active_process_count: active,
            job_handle_inheritable: job_inheritable,
        },
    );

    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
}

fn fixture_env_relay_host(dir: &Path) {
    let host_saw_mock =
        env::var(MOCK_CREDENTIAL_ENV).ok().as_deref() == Some(MOCK_CREDENTIAL_VALUE);
    let mut tree = ManagedProcessTree::new("a02-env-relay", 1, 30_000, default_limits(8))
        .expect("create env relay tree");
    let job_inheritable = tree.job_handle_inheritable().expect("check job inherit");
    let env_policy = minimal_fixture_env(
        "env_probe",
        dir,
        &[
            (FIXTURE_ROLE_ENV, "env_probe".to_string()),
            (
                FIXTURE_ALLOWLIST_KEY_ENV,
                "allowlist-present-ok".to_string(),
            ),
        ],
    );
    let spec = make_spec(
        "a02-env-relay",
        1,
        30_000,
        env_policy,
        true,
        LaunchFaultInjection::None,
    );
    let mut child = tree.spawn_dedicated(&spec).expect("spawn env_probe");
    let status = child
        .wait_timeout(Duration::from_secs(10))
        .expect("wait env_probe");
    let mut stdout_buf = String::new();
    if let Some(mut r) = child.stdout.take() {
        let _ = r.read_to_string(&mut stdout_buf);
    }
    drop(child);
    let child_record: EnvProbeRecord =
        read_json_wait(&dir.join("env_probe.json"), Duration::from_secs(5));
    let (_active_immediate, active_after, _drain_ms) =
        wait_job_active_zero(&tree, Duration::from_secs(2));
    let summary = EnvRelaySummary {
        host_saw_mock_credential: host_saw_mock,
        child_record,
        child_exit_code: status.code(),
        active_process_count_after: active_after,
        job_handle_inheritable: job_inheritable,
    };
    write_json_atomic(&dir.join("relay_summary.json"), &summary);
}

fn fixture_env_probe(dir: &Path) {
    let rec = EnvProbeRecord {
        pid: std::process::id(),
        create_time_100ns: current_process_create_time_100ns().expect("probe create_time"),
        allowlist_value: env::var(FIXTURE_ALLOWLIST_KEY_ENV).ok(),
        saw_mock_credential: env::var_os(MOCK_CREDENTIAL_ENV).is_some(),
    };
    write_json_atomic(&dir.join("env_probe.json"), &rec);
}

fn run_one_handle_cycle(dir: &Path, idx: u32) -> (bool, u32, u32) {
    let owner = format!("a02-hl-{idx}");
    let mut tree =
        ManagedProcessTree::new(&owner, 1, 30_000, default_limits(1)).expect("create cycle tree");
    let inheritable = tree.job_handle_inheritable().expect("check job inherit");
    let ok_env = minimal_fixture_env(
        "marker_exit",
        dir,
        &[(FIXTURE_ROLE_ENV, format!("hl_{idx}"))],
    );
    let mut child = tree
        .spawn_dedicated(&make_spec(
            &owner,
            1,
            30_000,
            ok_env,
            true,
            LaunchFaultInjection::None,
        ))
        .expect("spawn normal cycle child");
    let st = child
        .wait_timeout(Duration::from_secs(10))
        .expect("wait normal cycle child");
    assert!(st.success(), "cycle {idx} child failed: {st:?}");
    let _ = child.stdout.take();
    let _ = child.stderr.take();
    drop(child);

    let fail_env = minimal_fixture_env(
        "marker_exit",
        dir,
        &[(FIXTURE_ROLE_ENV, format!("hl_fail_{idx}"))],
    );
    let fail_err = tree
        .spawn_dedicated(&make_spec(
            &owner,
            1,
            30_000,
            fail_env,
            false,
            LaunchFaultInjection::FailBeforeJobAssign,
        ))
        .expect_err("injected fail must error");
    let fail_count = if matches!(
        fail_err,
        ProcessTreeError::SpawnAssignFailed {
            termination_confirmed: true,
            ..
        }
    ) {
        1
    } else {
        panic!("unexpected handle cycle error: {fail_err}");
    };
    let _ = tree.shutdown_and_reap(Duration::from_secs(3));
    (inheritable, 1, fail_count)
}

fn fixture_handle_leak_probe(dir: &Path) {
    let warmup_rounds = 2u32;
    let measured_rounds = 16u32;
    let mut any_inheritable = false;
    for i in 0..warmup_rounds {
        let (inh, _, _) = run_one_handle_cycle(dir, i);
        any_inheritable |= inh;
    }
    let handles_before = current_process_handle_count().expect("sample handles before");
    let mut normal_total = 0u32;
    let mut fail_total = 0u32;
    for i in warmup_rounds..(warmup_rounds + measured_rounds) {
        let (inh, n, f) = run_one_handle_cycle(dir, i);
        any_inheritable |= inh;
        normal_total += n;
        fail_total += f;
    }
    let handles_after = current_process_handle_count().expect("sample handles after");
    let summary = HandleLeakSummary {
        warmup_rounds,
        measured_rounds,
        handles_before,
        handles_after,
        handle_delta: i64::from(handles_after) - i64::from(handles_before),
        job_handle_inheritable: any_inheritable,
        assign_failures_observed: fail_total,
        normal_runs_observed: normal_total,
    };
    write_json_atomic(&dir.join("handle_leak_summary.json"), &summary);
}

#[test]
fn a02_fixture_entry() {
    let Ok(mode) = env::var(FIXTURE_MODE_ENV) else {
        return;
    };
    let dir = env::var_os(FIXTURE_DIR_ENV)
        .map(PathBuf::from)
        .expect("missing AXON_A02_DIR");
    match mode.as_str() {
        "hold_until_stop" => fixture_hold_loop(&dir),
        "parent_short" | "child_short" => fixture_spawn_descendant(&mode, &dir, true),
        "grandchild_short" => {
            let role = env::var(FIXTURE_ROLE_ENV).unwrap_or_else(|_| "grandchild".to_string());
            let _ = record_self(&dir, &role);
            let sleep_ms: u64 = env::var(FIXTURE_SLEEP_MS_ENV)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(80);
            thread::sleep(Duration::from_millis(sleep_ms));
        }
        "parent_hold" | "child_hold" | "grandchild_hold" | "parent_two_hold" => {
            fixture_spawn_descendant(&mode, &dir, false)
        }
        "disposable_job_host" => fixture_disposable_job_host(&dir),
        "marker_exit" => {
            if let Some(marker) = env::var_os(FIXTURE_MARKER_FILE_ENV) {
                fs::write(marker, b"side-effect-executed").expect("write marker file");
            }
            if let Ok(role) = env::var(FIXTURE_ROLE_ENV) {
                let _ = record_self(&dir, &role);
            }
        }
        "env_relay_host" => fixture_env_relay_host(&dir),
        "env_probe" => fixture_env_probe(&dir),
        "handle_leak_probe" => fixture_handle_leak_probe(&dir),
        other => panic!("unknown {FIXTURE_MODE_ENV}={other}"),
    }
}

#[test]
fn parent_child_grandchild_normal_exit_and_control_survives() {
    let started = Instant::now();
    let dir = TempDir::new().expect("tempdir");
    let mut control = ControlGuard::start(dir.path(), "control");

    let mut tree = ManagedProcessTree::new("a02-t1", 1, 30_000, default_limits(16))
        .expect("create ManagedProcessTree");
    let job_inh = tree.job_handle_inheritable().expect("job inherit check");
    assert!(!job_inh, "job handle must be non-inheritable");

    let env_policy = minimal_fixture_env(
        "parent_short",
        dir.path(),
        &[(FIXTURE_ROLE_ENV, "parent".to_string())],
    );
    let mut parent = tree
        .spawn_dedicated(&make_spec(
            "a02-t1",
            1,
            30_000,
            env_policy,
            true,
            LaunchFaultInjection::None,
        ))
        .expect("spawn parent_short");

    let parent_rec: ProcRecord =
        read_json_wait(&dir.path().join("parent.json"), Duration::from_secs(10));
    let child_rec: ProcRecord =
        read_json_wait(&dir.path().join("child.json"), Duration::from_secs(10));
    let grand_rec: ProcRecord =
        read_json_wait(&dir.path().join("grandchild.json"), Duration::from_secs(10));
    assert_eq!(parent_rec.pid, parent.pid());
    assert_eq!(parent_rec.create_time_100ns, parent.create_time_100ns());
    print_proc("parent", &parent_rec);
    print_proc("child", &child_rec);
    print_proc("grandchild", &grand_rec);

    let status = parent
        .wait_timeout(Duration::from_secs(10))
        .expect("wait parent_short");
    assert!(status.success(), "parent exited non-zero: {status:?}");
    println!("[evidence] parent ExitStatus={status:?}");
    drop(parent);

    for (label, rec) in [
        ("parent", &parent_rec),
        ("child", &child_rec),
        ("grandchild", &grand_rec),
    ] {
        let ev =
            wait_pid_exit_verified(rec.pid, Some(rec.create_time_100ns), Duration::from_secs(5));
        print_wait_evidence(label, &ev);
        assert!(ev.exited && !ev.pid_reused, "{label} did not cleanly exit");
    }

    let (active_immediate, active, drain_ms) = wait_job_active_zero(&tree, Duration::from_secs(2));
    println!(
        "[evidence] normal_exit_drain active_immediate={active_immediate} active_after={active} drain_ms={drain_ms}"
    );
    assert_eq!(active, 0, "expected 0 active processes after normal exit");
    control.assert_alive_unchanged("after_normal_exit");
    let _ = control.stop_and_wait();
    println!(
        "[evidence] test=parent_child_grandchild_normal_exit_and_control_survives active_process_count={active} job_handle_inheritable={job_inh} unverified_platforms={UNVERIFIED_PLATFORMS:?} elapsed_ms={}",
        started.elapsed().as_millis()
    );
}

#[test]
fn host_normal_shutdown_reaps_entire_tree_and_preserves_control() {
    let started = Instant::now();
    let dir = TempDir::new().expect("tempdir");
    let mut control = ControlGuard::start(dir.path(), "control");

    let mut tree = ManagedProcessTree::new("a02-t2", 1, 30_000, default_limits(16))
        .expect("create ManagedProcessTree");
    let env_policy = minimal_fixture_env(
        "parent_hold",
        dir.path(),
        &[(FIXTURE_ROLE_ENV, "parent".to_string())],
    );
    let _parent = tree
        .spawn_dedicated(&make_spec(
            "a02-t2",
            1,
            30_000,
            env_policy,
            false,
            LaunchFaultInjection::None,
        ))
        .expect("spawn parent_hold");

    let parent_rec: ProcRecord =
        read_json_wait(&dir.path().join("parent.json"), Duration::from_secs(10));
    let child_rec: ProcRecord =
        read_json_wait(&dir.path().join("child.json"), Duration::from_secs(10));
    let grand_rec: ProcRecord =
        read_json_wait(&dir.path().join("grandchild.json"), Duration::from_secs(10));
    print_proc("parent", &parent_rec);
    print_proc("child", &child_rec);
    print_proc("grandchild", &grand_rec);

    let active_before = tree.active_process_count().expect("active before shutdown");
    assert!(
        active_before >= 3,
        "expected >=3 active, got {active_before}"
    );
    control.assert_alive_unchanged("before_shutdown");

    let receipt = tree
        .shutdown_and_reap(Duration::from_secs(5))
        .expect("shutdown_and_reap");
    println!(
        "[evidence] reap_receipt owner={} epoch={} remaining={} drain_elapsed_ms={} admission={:?} reason={:?}",
        receipt.owner_id,
        receipt.epoch,
        receipt.active_processes_remaining,
        receipt.drain_elapsed_ms,
        receipt.admission_state,
        receipt.close_reason
    );
    assert_eq!(receipt.active_processes_remaining, 0);
    assert_eq!(receipt.admission_state, AdmissionState::Closed);
    assert_eq!(
        receipt.close_reason,
        Some(AdmissionCloseReason::ExplicitShutdown)
    );

    for (label, rec) in [
        ("parent", &parent_rec),
        ("child", &child_rec),
        ("grandchild", &grand_rec),
    ] {
        let ev =
            wait_pid_exit_verified(rec.pid, Some(rec.create_time_100ns), Duration::from_secs(5));
        print_wait_evidence(label, &ev);
        assert!(
            ev.exited && !ev.pid_reused,
            "{label} still alive after shutdown"
        );
    }

    let active_after = tree.active_process_count().expect("active after shutdown");
    assert_eq!(active_after, 0);
    control.assert_alive_unchanged("after_shutdown");
    let _ = control.stop_and_wait();
    println!(
        "[evidence] test=host_normal_shutdown_reaps_entire_tree_and_preserves_control active_before={active_before} active_after={active_after} elapsed_ms={}",
        started.elapsed().as_millis()
    );
}

#[test]
fn host_hard_kill_triggers_kill_on_job_close_for_parent_child_grandchild() {
    let started = Instant::now();
    let dir = TempDir::new().expect("tempdir");
    let mut control = ControlGuard::start(dir.path(), "control");

    let mut host_guard =
        ChildKillGuard::new(spawn_raw_fixture("disposable_job_host", dir.path(), &[]));
    let host_ready: HostReadyRecord =
        read_json_wait(&dir.path().join("host_ready.json"), Duration::from_secs(15));
    let parent_rec: ProcRecord =
        read_json_wait(&dir.path().join("parent.json"), Duration::from_secs(10));
    let child_rec: ProcRecord =
        read_json_wait(&dir.path().join("child.json"), Duration::from_secs(10));
    let grand_rec: ProcRecord =
        read_json_wait(&dir.path().join("grandchild.json"), Duration::from_secs(10));

    println!(
        "[evidence] disposable_host pid={} create_time_100ns={} active_process_count={} job_handle_inheritable={}",
        host_ready.pid,
        host_ready.create_time_100ns,
        host_ready.active_process_count,
        host_ready.job_handle_inheritable
    );
    assert!(!host_ready.job_handle_inheritable);
    assert!(host_ready.active_process_count >= 3);
    print_proc("parent", &parent_rec);
    print_proc("child", &child_rec);
    print_proc("grandchild", &grand_rec);
    control.assert_alive_unchanged("before_host_hard_kill");

    // On Windows `std::process::Child::kill()` invokes `TerminateProcess`, simulating hard crash.
    let host_exit = host_guard.kill_and_wait();
    println!("[evidence] host hard-killed ExitStatus={host_exit:?}");

    let host_ev = wait_pid_exit_verified(
        host_ready.pid,
        Some(host_ready.create_time_100ns),
        Duration::from_secs(5),
    );
    print_wait_evidence("host", &host_ev);
    assert!(host_ev.exited && !host_ev.pid_reused);

    for (label, rec) in [
        ("parent", &parent_rec),
        ("child", &child_rec),
        ("grandchild", &grand_rec),
    ] {
        let ev =
            wait_pid_exit_verified(rec.pid, Some(rec.create_time_100ns), Duration::from_secs(5));
        print_wait_evidence(label, &ev);
        assert!(
            ev.exited && !ev.pid_reused,
            "KILL_ON_JOB_CLOSE failed to reap {label} pid={}",
            rec.pid
        );
    }

    control.assert_alive_unchanged("after_host_hard_kill");
    let _ = control.stop_and_wait();
    println!(
        "[evidence] test=host_hard_kill_triggers_kill_on_job_close_for_parent_child_grandchild elapsed_ms={}",
        started.elapsed().as_millis()
    );
}

#[test]
fn assignment_failure_terminates_suspended_child_and_closes_admission() {
    let started = Instant::now();
    let dir = TempDir::new().expect("tempdir");
    let mut control = ControlGuard::start(dir.path(), "control");

    // Case A: Real OS AssignProcessToJobObject failure via active_processes = 1 limit.
    let mut tree_a = ManagedProcessTree::new("a02-t4a", 1, 30_000, default_limits(1))
        .expect("create active_processes=1 tree");
    let holder_stop = dir.path().join("holder_a.stop");
    let holder_env = minimal_fixture_env(
        "hold_until_stop",
        dir.path(),
        &[
            (FIXTURE_ROLE_ENV, "holder_a".to_string()),
            (
                FIXTURE_STOP_FILE_ENV,
                holder_stop.to_string_lossy().into_owned(),
            ),
        ],
    );
    let mut holder = tree_a
        .spawn_dedicated(&make_spec(
            "a02-t4a",
            1,
            30_000,
            holder_env,
            false,
            LaunchFaultInjection::None,
        ))
        .expect("spawn active slot holder");
    let holder_rec: ProcRecord =
        read_json_wait(&dir.path().join("holder_a.json"), Duration::from_secs(10));
    print_proc("holder_a", &holder_rec);

    let marker_a = dir.path().join("marker_case_a.txt");
    let second_env = minimal_fixture_env(
        "marker_exit",
        dir.path(),
        &[(
            FIXTURE_MARKER_FILE_ENV,
            marker_a.to_string_lossy().into_owned(),
        )],
    );
    let err_a = tree_a
        .spawn_dedicated(&make_spec(
            "a02-t4a",
            1,
            30_000,
            second_env,
            false,
            LaunchFaultInjection::None,
        ))
        .expect_err("2nd child must fail real OS job assignment");
    match err_a {
        ProcessTreeError::SpawnAssignFailed {
            stage,
            detail,
            terminated_pid,
            create_time_100ns,
            termination_confirmed,
        } => {
            println!(
                "[evidence] case_a SpawnAssignFailed stage={stage} terminated_pid={terminated_pid:?} ct={create_time_100ns:?} confirmed={termination_confirmed} detail={detail}"
            );
            assert!(
                termination_confirmed,
                "suspended child termination must be confirmed"
            );
            let pid = terminated_pid.expect("terminated_pid must be present");
            let ev = wait_pid_exit_verified(pid, create_time_100ns, Duration::from_secs(5));
            print_wait_evidence("case_a_terminated_suspended", &ev);
            assert!(ev.exited && !ev.pid_reused);
        }
        other => panic!("expected SpawnAssignFailed in Case A, got {other}"),
    }
    assert!(
        !marker_a.exists(),
        "suspended child executed side-effect marker"
    );
    assert_eq!(tree_a.admission_state(), AdmissionState::Closed);

    // Release slot holder and confirm admission stays Closed.
    fs::write(&holder_stop, b"stop").expect("stop holder_a");
    let holder_status = holder
        .wait_timeout(Duration::from_secs(5))
        .expect("wait holder_a");
    println!("[evidence] holder_a ExitStatus={holder_status:?}");
    drop(holder);
    let (active_immediate, active_a, drain_ms) =
        wait_job_active_zero(&tree_a, Duration::from_secs(2));
    println!(
        "[evidence] holder_a active_immediate={active_immediate} active_after={active_a} drain_ms={drain_ms}"
    );
    assert_eq!(active_a, 0);

    let third_env = minimal_fixture_env("marker_exit", dir.path(), &[]);
    let err_third = tree_a
        .spawn_dedicated(&make_spec(
            "a02-t4a",
            1,
            30_000,
            third_env,
            false,
            LaunchFaultInjection::None,
        ))
        .expect_err("3rd child must be rejected while AdmissionState::Closed");
    assert!(
        matches!(err_third, ProcessTreeError::AdmissionClosed),
        "expected AdmissionClosed, got {err_third}"
    );

    // Case B: Fault injections FailBeforeJobAssign and FailBeforeResume.
    for (idx, injection) in [
        (
            "fail_before_assign",
            LaunchFaultInjection::FailBeforeJobAssign,
        ),
        ("fail_before_resume", LaunchFaultInjection::FailBeforeResume),
    ] {
        let owner = format!("a02-t4b-{idx}");
        let mut tree_b =
            ManagedProcessTree::new(&owner, 1, 30_000, default_limits(4)).expect("create tree_b");
        let marker = dir.path().join(format!("marker_{idx}.txt"));
        let env_b = minimal_fixture_env(
            "marker_exit",
            dir.path(),
            &[(
                FIXTURE_MARKER_FILE_ENV,
                marker.to_string_lossy().into_owned(),
            )],
        );
        let err_b = tree_b
            .spawn_dedicated(&make_spec(&owner, 1, 30_000, env_b, false, injection))
            .expect_err("fault injection must fail");
        match err_b {
            ProcessTreeError::SpawnAssignFailed {
                stage,
                detail,
                terminated_pid,
                create_time_100ns,
                termination_confirmed,
            } => {
                println!(
                    "[evidence] case_b={idx} stage={stage} terminated_pid={terminated_pid:?} ct={create_time_100ns:?} confirmed={termination_confirmed} detail={detail}"
                );
                assert!(termination_confirmed);
                let pid = terminated_pid.expect("terminated_pid present");
                let ev = wait_pid_exit_verified(pid, create_time_100ns, Duration::from_secs(5));
                print_wait_evidence(idx, &ev);
                assert!(ev.exited && !ev.pid_reused);
            }
            other => panic!("expected SpawnAssignFailed for {idx}, got {other}"),
        }
        assert!(!marker.exists(), "{idx} executed side-effect marker");
        assert_eq!(tree_b.admission_state(), AdmissionState::Closed);
        assert_eq!(tree_b.active_process_count().expect("active_b"), 0);
    }

    control.assert_alive_unchanged("after_assignment_failures");
    let _ = control.stop_and_wait();
    println!(
        "[evidence] test=assignment_failure_terminates_suspended_child_and_closes_admission elapsed_ms={}",
        started.elapsed().as_millis()
    );
}

#[test]
fn dedicated_vs_shared_service_boundary_and_shutdown_isolation() {
    let started = Instant::now();
    let dir = TempDir::new().expect("tempdir");
    let mut shared_svc = ControlGuard::start(dir.path(), "shared_service");
    let mut tree = ManagedProcessTree::new("a02-t5", 7, 30_000, default_limits(16))
        .expect("create ManagedProcessTree");

    let qualified_shared = ProcessOwnershipClass::SharedService {
        service_id: "svc-shared-alpha".to_string(),
        owner_id: "platform-daemon".to_string(),
        epoch: 7,
        lease_ttl_ms: 30_000,
        supports_scoped_cancel: true,
        supports_result_reconciliation: true,
    };

    // SharedService must never be launched into a dedicated Job Object.
    let reject_spec = ManagedSpawnSpec {
        program: current_exe(),
        args: FIXTURE_ARGS.iter().map(|s| (*s).to_string()).collect(),
        cwd: None,
        ownership: qualified_shared.clone(),
        env: minimal_fixture_env("marker_exit", dir.path(), &[]),
        capture_stdio: false,
        fault_injection: LaunchFaultInjection::None,
    };
    let err_join = tree
        .spawn_dedicated(&reject_spec)
        .expect_err("SharedService cannot join dedicated Job");
    assert!(
        matches!(
            err_join,
            ProcessTreeError::SharedServiceCannotJoinDedicatedJob
        ),
        "expected SharedServiceCannotJoinDedicatedJob, got {err_join}"
    );
    shared_svc.assert_alive_unchanged("after_spawn_dedicated_rejection");

    // Unqualified SharedService registrations must fail without killing the service.
    let unqualified_cases = [
        (
            "no_scoped_cancel",
            ProcessOwnershipClass::SharedService {
                service_id: "svc-bad-1".to_string(),
                owner_id: "platform".to_string(),
                epoch: 7,
                lease_ttl_ms: 30_000,
                supports_scoped_cancel: false,
                supports_result_reconciliation: true,
            },
        ),
        (
            "no_reconciliation",
            ProcessOwnershipClass::SharedService {
                service_id: "svc-bad-2".to_string(),
                owner_id: "platform".to_string(),
                epoch: 7,
                lease_ttl_ms: 30_000,
                supports_scoped_cancel: true,
                supports_result_reconciliation: false,
            },
        ),
        (
            "zero_lease_ttl",
            ProcessOwnershipClass::SharedService {
                service_id: "svc-bad-3".to_string(),
                owner_id: "platform".to_string(),
                epoch: 7,
                lease_ttl_ms: 0,
                supports_scoped_cancel: true,
                supports_result_reconciliation: true,
            },
        ),
        (
            "epoch_mismatch",
            ProcessOwnershipClass::SharedService {
                service_id: "svc-bad-4".to_string(),
                owner_id: "platform".to_string(),
                epoch: 6,
                lease_ttl_ms: 30_000,
                supports_scoped_cancel: true,
                supports_result_reconciliation: true,
            },
        ),
    ];
    for (case_name, ownership) in unqualified_cases {
        let err = tree
            .register_shared_service(&ownership)
            .expect_err("unqualified shared service must be rejected");
        println!("[evidence] unqualified_case={case_name} err={err}");
        assert!(
            matches!(err, ProcessTreeError::SharedServiceUnqualified { .. }),
            "expected SharedServiceUnqualified for {case_name}, got {err}"
        );
        shared_svc.assert_alive_unchanged(case_name);
    }

    // Qualified SharedService registers cleanly and stays outside the dedicated Job.
    let lease = tree
        .register_shared_service(&qualified_shared)
        .expect("register qualified shared service");
    assert_eq!(lease.service_id, "svc-shared-alpha");
    assert_eq!(tree.shared_services().len(), 1);

    let env_policy = minimal_fixture_env(
        "parent_two_hold",
        dir.path(),
        &[(FIXTURE_ROLE_ENV, "parent".to_string())],
    );
    let _parent = tree
        .spawn_dedicated(&make_spec(
            "a02-t5",
            7,
            30_000,
            env_policy,
            false,
            LaunchFaultInjection::None,
        ))
        .expect("spawn dedicated parent/child");
    let parent_rec: ProcRecord =
        read_json_wait(&dir.path().join("parent.json"), Duration::from_secs(10));
    let child_rec: ProcRecord =
        read_json_wait(&dir.path().join("child.json"), Duration::from_secs(10));
    print_proc("parent", &parent_rec);
    print_proc("child", &child_rec);

    let receipt = tree
        .shutdown_and_reap(Duration::from_secs(5))
        .expect("shutdown dedicated tree");
    assert_eq!(receipt.active_processes_remaining, 0);
    for (label, rec) in [("parent", &parent_rec), ("child", &child_rec)] {
        let ev =
            wait_pid_exit_verified(rec.pid, Some(rec.create_time_100ns), Duration::from_secs(5));
        print_wait_evidence(label, &ev);
        assert!(ev.exited && !ev.pid_reused);
    }

    shared_svc.assert_alive_unchanged("after_dedicated_tree_shutdown");
    let _ = shared_svc.stop_and_wait();
    println!(
        "[evidence] test=dedicated_vs_shared_service_boundary_and_shutdown_isolation drain_ms={} elapsed_ms={}",
        receipt.drain_elapsed_ms,
        started.elapsed().as_millis()
    );
}

#[test]
fn u08_ui_stall_lease_expiry_and_sleep_wake_reconciliation() {
    let started = Instant::now();
    let dir = TempDir::new().expect("tempdir");
    let mut control = ControlGuard::start(dir.path(), "control");

    let lease_ttl_ms = 5_000u64;
    let mut tree = ManagedProcessTree::new("a02-t6", 1, lease_ttl_ms, default_limits(16))
        .expect("create ManagedProcessTree");
    let env_policy = minimal_fixture_env(
        "parent_two_hold",
        dir.path(),
        &[(FIXTURE_ROLE_ENV, "parent".to_string())],
    );
    let _parent = tree
        .spawn_dedicated(&make_spec(
            "a02-t6",
            1,
            lease_ttl_ms,
            env_policy,
            false,
            LaunchFaultInjection::None,
        ))
        .expect("spawn running parent/child");
    let parent_rec: ProcRecord =
        read_json_wait(&dir.path().join("parent.json"), Duration::from_secs(10));
    let child_rec: ProcRecord =
        read_json_wait(&dir.path().join("child.json"), Duration::from_secs(10));
    print_proc("parent", &parent_rec);
    print_proc("child", &child_rec);

    // 1) UI stall: suspend blocks new spawns while existing parent/child remain alive.
    tree.suspend_admission_for_ui_stall();
    assert_eq!(tree.admission_state(), AdmissionState::SuspendedForUiStall);
    let blocked_err = tree
        .spawn_dedicated(&make_spec(
            "a02-t6",
            1,
            lease_ttl_ms,
            minimal_fixture_env("marker_exit", dir.path(), &[]),
            false,
            LaunchFaultInjection::None,
        ))
        .expect_err("spawn during UI stall must be rejected");
    assert!(
        matches!(blocked_err, ProcessTreeError::AdmissionSuspended),
        "expected AdmissionSuspended, got {blocked_err}"
    );
    assert!(is_pid_alive_with_create_time(parent_rec.pid, parent_rec.create_time_100ns).unwrap());
    assert!(is_pid_alive_with_create_time(child_rec.pid, child_rec.create_time_100ns).unwrap());

    tree.resume_admission_after_ui_stall()
        .expect("resume after UI stall");
    assert_eq!(tree.admission_state(), AdmissionState::Open);
    let mut quick_child = tree
        .spawn_dedicated(&make_spec(
            "a02-t6",
            1,
            lease_ttl_ms,
            minimal_fixture_env("marker_exit", dir.path(), &[]),
            false,
            LaunchFaultInjection::None,
        ))
        .expect("spawn after resume must succeed");
    assert!(
        quick_child
            .wait_timeout(Duration::from_secs(10))
            .expect("wait post-resume child")
            .success()
    );

    // 2) Lease expiry via unbiased clock > lease_ttl_ms -> closes admission and reaps tree.
    tree.heartbeat();
    let base_unbiased = unbiased_interrupt_time_100ns().expect("query unbiased clock");
    let base_tick = tick_count_ms();
    let expired_unbiased = base_unbiased.saturating_add((lease_ttl_ms + 2_000) * 10_000);
    let expired_tick = base_tick.saturating_add(lease_ttl_ms + 2_000);
    let receipt = tree
        .check_supervision_with_clocks(
            expired_unbiased,
            expired_tick,
            3_000,
            Duration::from_secs(5),
        )
        .expect("check_supervision lease expiry")
        .expect("lease expiry must reap and return receipt");
    println!(
        "[evidence] lease_expiry_receipt remaining={} drain_ms={} admission={:?} reason={:?}",
        receipt.active_processes_remaining,
        receipt.drain_elapsed_ms,
        receipt.admission_state,
        receipt.close_reason
    );
    assert_eq!(receipt.active_processes_remaining, 0);
    assert_eq!(tree.admission_state(), AdmissionState::Closed);
    assert_eq!(
        tree.close_reason(),
        Some(&AdmissionCloseReason::LeaseExpired)
    );

    for (label, rec) in [("parent", &parent_rec), ("child", &child_rec)] {
        let ev =
            wait_pid_exit_verified(rec.pid, Some(rec.create_time_100ns), Duration::from_secs(5));
        print_wait_evidence(&format!("lease_reap_{label}"), &ev);
        assert!(ev.exited && !ev.pid_reused);
    }
    control.assert_alive_unchanged("after_lease_expiry_reap");

    // 3) Sleep/wake detection: large gap between tick_ms delta and unbiased active delta.
    let mut tree_sw = ManagedProcessTree::new("a02-t6-sw", 2, 30_000, default_limits(4))
        .expect("create sleep/wake tree");
    let sw_base_unbiased = unbiased_interrupt_time_100ns().expect("query sw unbiased");
    let sw_base_tick = tick_count_ms();
    let sw_res = tree_sw
        .check_supervision_with_clocks(
            sw_base_unbiased.saturating_add(200 * 10_000),
            sw_base_tick.saturating_add(20_000),
            2_000,
            Duration::from_secs(5),
        )
        .expect("check_supervision sleep/wake");
    assert!(
        sw_res.is_none(),
        "sleep/wake must close admission without blind kill"
    );
    assert_eq!(tree_sw.admission_state(), AdmissionState::Closed);
    assert!(matches!(
        tree_sw.close_reason(),
        Some(AdmissionCloseReason::SleepWakeDetected { sleep_gap_ms }) if *sleep_gap_ms >= 15_000
    ));
    println!(
        "[evidence] sleep_wake close_reason={:?}",
        tree_sw.close_reason()
    );

    let reopen_old = tree_sw
        .reconcile_and_reopen_admission(2, 30_000)
        .expect_err("reopen with stale epoch must fail");
    println!("[evidence] stale_epoch_reopen_err={reopen_old}");
    tree_sw
        .reconcile_and_reopen_admission(3, 30_000)
        .expect("reopen with bumped epoch must succeed");
    assert_eq!(tree_sw.admission_state(), AdmissionState::Open);
    assert_eq!(tree_sw.epoch(), 3);

    control.assert_alive_unchanged("after_sleep_wake");
    let _ = control.stop_and_wait();
    println!(
        "[evidence] test=u08_ui_stall_lease_expiry_and_sleep_wake_reconciliation elapsed_ms={}",
        started.elapsed().as_millis()
    );
}

#[test]
fn u02_minimal_env_hides_host_mock_credential_and_zero_handle_leak() {
    let started = Instant::now();
    let dir = TempDir::new().expect("tempdir");

    // 1) Minimal environment isolation via relay host holding a mock credential.
    let mut relay = spawn_raw_fixture(
        "env_relay_host",
        dir.path(),
        &[(MOCK_CREDENTIAL_ENV, MOCK_CREDENTIAL_VALUE)],
    );
    let relay_status = relay.wait().expect("wait env_relay_host");
    assert!(
        relay_status.success(),
        "env_relay_host failed: {relay_status:?}"
    );
    let relay_summary: EnvRelaySummary = read_json_wait(
        &dir.path().join("relay_summary.json"),
        Duration::from_secs(5),
    );
    println!(
        "[evidence] env_relay host_saw_mock={} child_pid={} child_ct={} allowlist={:?} child_saw_mock={} child_exit={:?} active_after={} job_inheritable={}",
        relay_summary.host_saw_mock_credential,
        relay_summary.child_record.pid,
        relay_summary.child_record.create_time_100ns,
        relay_summary.child_record.allowlist_value,
        relay_summary.child_record.saw_mock_credential,
        relay_summary.child_exit_code,
        relay_summary.active_process_count_after,
        relay_summary.job_handle_inheritable
    );
    assert!(relay_summary.host_saw_mock_credential);
    assert_eq!(
        relay_summary.child_record.allowlist_value.as_deref(),
        Some("allowlist-present-ok")
    );
    assert!(!relay_summary.child_record.saw_mock_credential);
    assert_eq!(relay_summary.child_exit_code, Some(0));
    assert_eq!(relay_summary.active_process_count_after, 0);
    assert!(!relay_summary.job_handle_inheritable);

    // 2) Handle-leak verification in an isolated subprocess (zero interference from parallel tests).
    let mut hl_child = spawn_raw_fixture("handle_leak_probe", dir.path(), &[]);
    let hl_status = hl_child.wait().expect("wait handle_leak_probe");
    assert!(
        hl_status.success(),
        "handle_leak_probe failed: {hl_status:?}"
    );
    let hl: HandleLeakSummary = read_json_wait(
        &dir.path().join("handle_leak_summary.json"),
        Duration::from_secs(5),
    );
    println!(
        "[evidence] handle_leak warmup={} measured={} normal={} fail={} before={} after={} delta={} job_inheritable={}",
        hl.warmup_rounds,
        hl.measured_rounds,
        hl.normal_runs_observed,
        hl.assign_failures_observed,
        hl.handles_before,
        hl.handles_after,
        hl.handle_delta,
        hl.job_handle_inheritable
    );
    assert_eq!(hl.normal_runs_observed, 16);
    assert_eq!(hl.assign_failures_observed, 16);
    assert!(!hl.job_handle_inheritable);
    assert!(
        hl.handle_delta <= 4,
        "handle leak detected across 16 rounds: before={} after={} delta={}",
        hl.handles_before,
        hl.handles_after,
        hl.handle_delta
    );
    println!(
        "[evidence] test=u02_minimal_env_hides_host_mock_credential_and_zero_handle_leak elapsed_ms={}",
        started.elapsed().as_millis()
    );
}
