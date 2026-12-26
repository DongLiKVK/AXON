//! v0.2.2 regression tests for WP-2 (Windows creation-time fingerprint verification,
//! PID reuse refusal, and Job Object group emergency stop).

#![cfg(windows)]

use std::process::Command;
use std::time::Duration;

use axon_sandbox::{
    EmergencyStopState, assign_process_to_job, create_named_managed_job,
    current_process_create_time_100ns, emergency_stop_process_group, process_create_time_100ns,
};

#[test]
fn wp2_emergency_stop_refuses_to_kill_reused_pid_with_mismatched_create_time() {
    let mut child = Command::new("powershell")
        .args(["-NoProfile", "-Command", "Start-Sleep -Seconds 30"])
        .spawn()
        .expect("spawn sleeper");
    let pid = child.id();
    let real_ct = process_create_time_100ns(pid)
        .expect("query create time")
        .expect("process alive");
    assert!(real_ct > 0);
    assert!(current_process_create_time_100ns().unwrap() > 0);

    // Supply a WRONG creation time (simulating PID reuse).
    let outcome = emergency_stop_process_group(
        "run-pid-reuse",
        pid,
        real_ct.saturating_add(1),
        None,
        Duration::from_secs(2),
    );
    assert!(outcome.pid_reused);
    assert_eq!(outcome.state, EmergencyStopState::AlreadyExited);
    // Child MUST still be alive!
    assert!(child.try_wait().unwrap().is_none());

    // Now stop with the real creation time -> confirmed stopped.
    let stopped =
        emergency_stop_process_group("run-real-stop", pid, real_ct, None, Duration::from_secs(5));
    assert!(stopped.stopped);
    assert_eq!(stopped.state, EmergencyStopState::Stopped);
    assert_eq!(stopped.active_processes_remaining, Some(0));
    let _ = child.wait();
}

#[test]
fn wp2_emergency_stop_terminates_named_job_object_and_confirms_zero_active() {
    let job_name = format!(
        "Local\\Axon.TestEmergency.{}",
        uuid::Uuid::new_v4().simple()
    );
    let job = create_named_managed_job(&job_name).expect("create named job");

    let mut child = Command::new("powershell")
        .args(["-NoProfile", "-Command", "Start-Sleep -Seconds 30"])
        .spawn()
        .expect("spawn sleeper");
    let pid = child.id();
    assign_process_to_job(&job, pid).expect("assign child to job");
    let ct = process_create_time_100ns(pid)
        .expect("query create time")
        .expect("child running");

    let outcome = emergency_stop_process_group(
        "run-job-stop",
        pid,
        ct,
        Some(&job_name),
        Duration::from_secs(5),
    );
    assert!(outcome.stopped);
    assert_eq!(outcome.state, EmergencyStopState::Stopped);
    assert_eq!(outcome.active_processes_remaining, Some(0));
    let _ = child.wait();
    drop(job);
}
