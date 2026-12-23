#![cfg(windows)]
//! Each test job is owned by a disposable subprocess. Never bind the test runner.
use axon_sandbox::{Limits, bind_swarm, swarm_usage};
use std::{
    env, fs,
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

fn helper(mode: &str, root: &Path) -> Command {
    let mut cmd = Command::new(env::current_exe().unwrap());
    cmd.args(["--exact", "kernel_probe", "--nocapture"])
        .env("AXON_PROBE_MODE", mode)
        .env("AXON_PROBE_ROOT", root);
    cmd
}

#[test]
fn kernel_probe() {
    let Ok(mode) = env::var("AXON_PROBE_MODE") else {
        return;
    };
    let dir = env::var_os("AXON_PROBE_ROOT").unwrap();
    let dir = Path::new(&dir);
    let id = Uuid::parse_str(&env::var("AXON_PROBE_JOB").unwrap()).unwrap();
    match mode.as_str() {
        "hold" => {
            let mut block = Vec::<u8>::new();
            block.try_reserve_exact(96 << 20).unwrap();
            block.resize(96 << 20, 7);
            fs::write(dir.join("ready"), "ok").unwrap();
            thread::sleep(Duration::from_secs(20));
            std::hint::black_box(&block);
        }
        "allocate" => {
            // Each 96 MiB allocation would fit separately. Two exceed the shared cap.
            let mut block = Vec::<u8>::new();
            assert!(block.try_reserve_exact(96 << 20).is_err());
            fs::write(dir.join("rejected"), "yes").unwrap();
        }
        "root" => {
            let caps = Limits {
                active_processes: 3,
                memory_mib: 176,
                cpu_percent: 22,
            };
            bind_swarm(id, caps).unwrap();
            assert!(bind_swarm(Uuid::new_v4(), caps).is_err());
            let mut hold = helper("hold", dir).spawn().unwrap();
            let start = Instant::now();
            while !dir.join("ready").exists() {
                assert!(start.elapsed() < Duration::from_secs(6));
                thread::sleep(Duration::from_millis(10));
            }
            assert!(helper("allocate", dir).status().unwrap().success());
            let drain = Instant::now();
            while swarm_usage(id).unwrap().active != 2 {
                assert!(
                    drain.elapsed() < Duration::from_secs(6),
                    "allocate process did not leave job"
                );
                thread::sleep(Duration::from_millis(10));
            }
            let mut third = helper("idle", dir).spawn().unwrap();
            let usage = swarm_usage(id).unwrap();
            assert_eq!(usage.active, 3);
            assert_eq!(usage.caps.active_processes, 3);
            assert_eq!(usage.caps.memory_mib, 176);
            assert_eq!(usage.caps.cpu_percent, 22);
            println!("{usage:?}");
            // The peak counter may include failed allocation requests.
            assert!(((96 << 20)..=(176 << 20)).contains(&usage.current_bytes));
            let denial = helper("excess", dir).stdout(Stdio::null()).spawn();
            if let Ok(mut child) = denial {
                assert!(!child.wait().unwrap().success());
            }
            assert!(!dir.join("escaped").exists());
            assert!(hold.try_wait().unwrap().is_none() && third.try_wait().unwrap().is_none());
            println!(
                "peak={} active={} CPU cap={}%, aggregate memory and fourth process denied",
                usage.peak_bytes, usage.active, usage.caps.cpu_percent
            );
            fs::write(dir.join("pid"), hold.id().to_string()).unwrap();
            // Simulate loss of the supervisor. KILL_ON_JOB_CLOSE must reap both children.
            std::process::exit(53);
        }
        "idle" => thread::sleep(Duration::from_secs(20)),
        "excess" => fs::write(dir.join("escaped"), "unexpected").unwrap(),
        _ => panic!("invalid mode"),
    }
}

#[test]
fn aggregate_limits_and_abrupt_exit() {
    let tmp = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let mut root = helper("root", tmp.path())
        .env("AXON_PROBE_JOB", id.to_string())
        .spawn()
        .unwrap();
    let now = Instant::now();
    let result = root.wait().unwrap();
    assert_eq!(result.code(), Some(53));
    assert!(tmp.path().join("rejected").is_file());
    assert!(tmp.path().join("pid").is_file());
    while let Ok(state) = swarm_usage(id) {
        if state.active == 0 {
            break;
        }
        assert!(
            now.elapsed() < Duration::from_secs(12),
            "orphaned processes"
        );
        thread::sleep(Duration::from_millis(25));
    }
}
