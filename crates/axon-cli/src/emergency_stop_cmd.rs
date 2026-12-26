//! Standalone `axon emergency-stop --run-id <id> | --all --json` command.
//!
//! Operates directly against the SQLite ledger and OS process/Job Object APIs without
//! requiring `axon daemon` to be online. Reports `stopped: true` ONLY after confirming
//! the process group (or creation-time-verified PID) has actually exited.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use axon_store::{ManagedJobRecord, ManagedJobStatus, SqliteStore};
use serde_json::{Value, json};

use crate::print_json;

#[derive(Debug, clap::Args)]
pub(crate) struct EmergencyStopArgs {
    /// Specific managed run ID to stop.
    #[arg(long = "run-id", conflicts_with = "all")]
    pub(crate) run_id: Option<String>,
    /// Stop all active managed jobs recorded in the ledger.
    #[arg(long, conflicts_with = "run_id")]
    pub(crate) all: bool,
    /// Override SQLite ledger DB path (defaults to `~/.axon-rs/pool-ledger.sqlite`).
    #[arg(long)]
    pub(crate) db: Option<PathBuf>,
    /// Confirmation wait timeout in milliseconds per process group.
    #[arg(long = "timeout-ms", default_value_t = 5_000)]
    pub(crate) timeout_ms: u64,
    /// Emit single-line JSON output to stdout.
    #[arg(long)]
    pub(crate) json: bool,
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(windows)]
fn stop_single_record(
    rec: &ManagedJobRecord,
    timeout: Duration,
) -> (bool, ManagedJobStatus, Value) {
    use axon_sandbox::EmergencyStopState;
    let outcome = axon_sandbox::emergency_stop_process_group(
        &rec.run_id,
        rec.pid,
        rec.process_create_time,
        rec.job_object_name.as_deref(),
        timeout,
    );
    let next_status = match outcome.state {
        EmergencyStopState::Stopped => ManagedJobStatus::Stopped,
        EmergencyStopState::AlreadyExited => ManagedJobStatus::Exited,
        EmergencyStopState::StillAlive => ManagedJobStatus::StillAlive,
        EmergencyStopState::Unknown => ManagedJobStatus::Unknown,
    };
    let val = serde_json::to_value(&outcome)
        .unwrap_or_else(|_| json!({"runId": rec.run_id, "stopped": false, "state": "unknown"}));
    (outcome.stopped, next_status, val)
}

#[cfg(not(windows))]
fn stop_single_record(
    rec: &ManagedJobRecord,
    _timeout: Duration,
) -> (bool, ManagedJobStatus, Value) {
    let alive = std::path::Path::new(&format!("/proc/{}", rec.pid)).exists();
    if !alive {
        let val = json!({
            "runId": rec.run_id,
            "pid": rec.pid,
            "expectedCreateTime": rec.process_create_time,
            "observedCreateTime": Value::Null,
            "jobObjectName": rec.job_object_name,
            "stopped": true,
            "state": "already_exited",
            "pidReused": false,
            "activeProcessesRemaining": 0,
            "reason": format!("pid {} not present in /proc", rec.pid),
        });
        return (true, ManagedJobStatus::Exited, val);
    }
    // Without verified create-time fingerprinting on this platform, refuse blind kill.
    let val = json!({
        "runId": rec.run_id,
        "pid": rec.pid,
        "expectedCreateTime": rec.process_create_time,
        "observedCreateTime": Value::Null,
        "jobObjectName": rec.job_object_name,
        "stopped": false,
        "state": "unknown",
        "pidReused": false,
        "activeProcessesRemaining": Value::Null,
        "reason": "non-Windows create-time verified emergency stop unavailable; refused blind kill",
    });
    (false, ManagedJobStatus::Unknown, val)
}

fn emit_error(json_out: bool, msg: &str, run_id: Option<&str>, db_path: Option<&std::path::Path>) {
    if json_out {
        let mut obj = json!({
            "ok": false,
            "stopped": false,
            "daemonIndependent": true,
            "error": msg,
        });
        if let Some(id) = run_id {
            obj["state"] = json!("unknown");
            obj["runId"] = json!(id);
        }
        if let Some(p) = db_path {
            obj["dbPath"] = json!(p.display().to_string());
        }
        print_json(&obj);
    } else {
        eprintln!("{msg}");
    }
}

fn resolve_targets(
    store: &SqliteStore,
    db_path: &std::path::Path,
    run_id: Option<&str>,
    json_out: bool,
) -> Option<Vec<ManagedJobRecord>> {
    if let Some(id) = run_id {
        match store.get_managed_job(id) {
            Ok(Some(rec)) => Some(vec![rec]),
            Ok(None) => {
                let msg = format!("managed job `{id}` not found in {}", db_path.display());
                emit_error(json_out, &msg, Some(id), Some(db_path));
                None
            }
            Err(err) => {
                let msg = format!("failed querying managed job `{id}`: {err}");
                emit_error(json_out, &msg, Some(id), Some(db_path));
                None
            }
        }
    } else {
        match store.list_managed_jobs(true) {
            Ok(rows) => Some(rows),
            Err(err) => {
                let msg = format!("failed listing managed jobs: {err}");
                emit_error(json_out, &msg, None, Some(db_path));
                None
            }
        }
    }
}

pub(crate) fn run(args: EmergencyStopArgs) -> ExitCode {
    if args.run_id.is_none() && !args.all {
        emit_error(
            args.json,
            "axon emergency-stop requires --run-id <id> or --all",
            None,
            None,
        );
        return ExitCode::FAILURE;
    }

    let db_path = args.db.unwrap_or_else(axon_pool::default_ledger_path);
    let mut store = match SqliteStore::open(&db_path) {
        Ok(s) => s,
        Err(err) => {
            let msg = format!("failed to open ledger {}: {err}", db_path.display());
            emit_error(args.json, &msg, None, Some(&db_path));
            return ExitCode::FAILURE;
        }
    };

    let Some(targets) = resolve_targets(&store, &db_path, args.run_id.as_deref(), args.json) else {
        return ExitCode::FAILURE;
    };

    let timeout = Duration::from_millis(args.timeout_ms.max(100));
    let now_ms = now_unix_ms();
    let mut results = Vec::with_capacity(targets.len());
    let mut stopped_count = 0usize;
    let mut already_exited_count = 0usize;
    let mut still_alive_count = 0usize;
    let mut unknown_count = 0usize;

    for rec in &targets {
        let (confirmed_stopped, next_status, entry_json) = stop_single_record(rec, timeout);
        match next_status {
            ManagedJobStatus::Stopped => stopped_count += 1,
            ManagedJobStatus::Exited => already_exited_count += 1,
            ManagedJobStatus::StillAlive => still_alive_count += 1,
            ManagedJobStatus::Unknown | ManagedJobStatus::Running => unknown_count += 1,
        }
        let reason = entry_json
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or("emergency_stop");
        let _ = store.update_managed_job_status(&rec.run_id, next_status, Some(reason), now_ms);
        let _ = store.mark_run_user_cancelled(&rec.run_id, Some("emergency_stop"), now_ms);
        let _ = confirmed_stopped;
        results.push(entry_json);
    }
    let _ = store.checkpoint_wal();

    let all_stopped = still_alive_count == 0 && unknown_count == 0;
    let payload = json!({
        "ok": all_stopped,
        "stopped": all_stopped,
        "daemonIndependent": true,
        "dbPath": db_path.display().to_string(),
        "summary": {
            "total": targets.len(),
            "stopped": stopped_count,
            "alreadyExited": already_exited_count,
            "stillAlive": still_alive_count,
            "unknown": unknown_count,
        },
        "results": results,
    });
    if args.json {
        print_json(&payload);
    } else {
        println!(
            "emergency-stop: stopped={all_stopped} total={} stopped={stopped_count} exited={already_exited_count} still_alive={still_alive_count} unknown={unknown_count}",
            targets.len()
        );
    }
    if all_stopped {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
