//! Pure-Rust loopback daemon CLI subcommands (`axon daemon serve|start|status|stop`, `axon wait`).

use std::env;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use axon_cli::hook_cmd;
use axon_pool::{
    DEFAULT_DAEMON_PORT, DaemonOptions, PoolConfig, PoolLedger, PoolScheduler, default_config_path,
    default_ledger_path, load_config, query_daemon_health, query_daemon_status,
    request_daemon_shutdown, wait_daemon_jobs,
};
use clap::Subcommand;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;
#[cfg(all(windows, test))]
const DETACHED_PROCESS: u32 = 0x0000_0008;
#[cfg(windows)]
const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
#[cfg(windows)]
const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;

#[cfg(windows)]
fn windows_daemon_creation_flags(breakaway: bool) -> u32 {
    // NOTE: Never combine `DETACHED_PROCESS` with `CREATE_NO_WINDOW`; Win32 ignores
    // `CREATE_NO_WINDOW` when `DETACHED_PROCESS` is set, causing grandchild console
    // processes to pop up visible windows.
    let base = CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP;
    if breakaway {
        base | CREATE_BREAKAWAY_FROM_JOB
    } else {
        base
    }
}

#[cfg(windows)]
fn should_retry_without_breakaway(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::PermissionDenied || err.raw_os_error() == Some(5)
}

#[allow(clippy::too_many_arguments)]
fn build_daemon_serve_args(
    port: u16,
    config: Option<&Path>,
    db: Option<&Path>,
    state_dir: Option<&Path>,
    worktree_dir: Option<&Path>,
    allow_writer: bool,
    no_probe: bool,
    miton_url: Option<&str>,
    miton_token_file: Option<&Path>,
) -> Vec<OsString> {
    let mut args: Vec<OsString> = vec![
        "daemon".into(),
        "serve".into(),
        "--host".into(),
        "127.0.0.1".into(),
        "--port".into(),
        port.to_string().into(),
    ];
    if let Some(p) = config {
        args.push("--config".into());
        args.push(p.as_os_str().to_owned());
    }
    if let Some(p) = db {
        args.push("--db".into());
        args.push(p.as_os_str().to_owned());
    }
    if let Some(p) = state_dir {
        args.push("--state-dir".into());
        args.push(p.as_os_str().to_owned());
    }
    if let Some(p) = worktree_dir {
        args.push("--worktree-dir".into());
        args.push(p.as_os_str().to_owned());
    }
    if allow_writer {
        args.push("--allow-writer".into());
    }
    if no_probe {
        args.push("--no-probe".into());
    }
    if let Some(url) = miton_url {
        args.push("--miton-url".into());
        args.push(url.into());
    }
    if let Some(p) = miton_token_file {
        args.push("--miton-token-file".into());
        args.push(p.as_os_str().to_owned());
    }
    args
}

fn spawn_detached_command(exe: &Path, args: &[OsString]) -> std::io::Result<Child> {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        let build = |breakaway: bool| {
            let mut cmd = Command::new(exe);
            cmd.args(args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(windows_daemon_creation_flags(breakaway));
            cmd
        };
        match build(true).spawn() {
            Ok(child) => Ok(child),
            Err(err) if should_retry_without_breakaway(&err) => build(false).spawn(),
            Err(err) => Err(err),
        }
    }
    #[cfg(not(windows))]
    {
        Command::new(exe)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum DaemonAction {
    /// Run the pure-Rust loopback daemon in the foreground.
    Serve {
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        #[arg(long, default_value_t = DEFAULT_DAEMON_PORT)]
        port: u16,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long = "state-dir")]
        state_dir: Option<PathBuf>,
        #[arg(long = "worktree-dir")]
        worktree_dir: Option<PathBuf>,
        #[arg(long = "allow-writer")]
        allow_writer: bool,
        #[arg(long = "no-probe")]
        no_probe: bool,
        #[arg(long = "miton-url")]
        miton_url: Option<String>,
        #[arg(long = "miton-token-file")]
        miton_token_file: Option<PathBuf>,
    },
    /// Start the pure-Rust loopback daemon detached in the background (idempotent if healthy).
    Start {
        #[arg(long, default_value_t = DEFAULT_DAEMON_PORT)]
        port: u16,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long = "state-dir")]
        state_dir: Option<PathBuf>,
        #[arg(long = "worktree-dir")]
        worktree_dir: Option<PathBuf>,
        #[arg(long = "allow-writer")]
        allow_writer: bool,
        #[arg(long = "no-probe")]
        no_probe: bool,
        #[arg(long = "miton-url")]
        miton_url: Option<String>,
        #[arg(long = "miton-token-file")]
        miton_token_file: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Query health and sanitized pool status from the running daemon.
    Status {
        #[arg(long, default_value_t = DEFAULT_DAEMON_PORT)]
        port: u16,
        #[arg(long)]
        json: bool,
    },
    /// Gracefully stop the running daemon using its local control token.
    Stop {
        #[arg(long, default_value_t = DEFAULT_DAEMON_PORT)]
        port: u16,
        #[arg(long = "state-dir")]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
}

fn serve_with_hooks(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    miton_url: Option<String>,
    miton_token_file: Option<PathBuf>,
) -> Result<(), String> {
    let hooks = axon_pool::DaemonHooks {
        context_packer: Some(Arc::new(|repo_root, owned_files, symbols, max_bytes| {
            axon_context::symbol_pack::pack_rust_symbols(repo_root, owned_files, symbols, max_bytes)
                .text
        })),
        output_folder: Some(Arc::new(|raw, hint| {
            axon_context::output_fold::fold_cli_output(
                raw,
                axon_context::output_fold::OutputFoldProfile::Auto,
                hint,
                false,
            )
            .text
        })),
    };
    axon_pool::serve_daemon_with_miton(opts, scheduler, hooks, miton_url, miton_token_file)
        .map_err(|e| e.to_string())
}

pub(crate) fn run(action: DaemonAction) -> Result<bool, String> {
    match action {
        DaemonAction::Serve {
            host,
            port,
            config,
            db,
            state_dir,
            worktree_dir,
            allow_writer,
            no_probe,
            miton_url,
            miton_token_file,
        } => {
            let state_dir = state_dir.unwrap_or_else(DaemonOptions::default_state_dir);
            let worktree_dir = worktree_dir.unwrap_or_else(|| state_dir.join("worktrees"));
            let cfg_path = config.unwrap_or_else(default_config_path);
            let db_path = db.unwrap_or_else(default_ledger_path);
            let cfg = if cfg_path.is_file() {
                load_config(&cfg_path).map_err(|e| format!("{}: {e}", cfg_path.display()))?
            } else {
                PoolConfig::default()
            };
            let ledger =
                PoolLedger::open(&db_path).map_err(|e| format!("{}: {e}", db_path.display()))?;
            let secrets = Arc::new(
                axon_pool::SecretStore::load_or_create(axon_pool::secrets_path_for_state_dir(
                    &state_dir,
                ))
                .map_err(|e| e.to_string())?,
            );
            let scheduler = Arc::new(
                PoolScheduler::new(cfg, ledger)
                    .map_err(|e| e.to_string())?
                    .with_secret_store(secrets),
            );
            let opts = DaemonOptions {
                host,
                port,
                state_dir,
                worktree_dir,
                config_path: cfg_path,
                db_path,
                allow_writer,
                probe_on_start: !no_probe,
                inline_utf16_limit: axon_pool::daemon::DEFAULT_INLINE_UTF16_LIMIT,
                mcp_token: None,
            };
            serve_with_hooks(opts, scheduler, miton_url, miton_token_file)?;
            Ok(true)
        }
        DaemonAction::Start {
            port,
            config,
            db,
            state_dir,
            worktree_dir,
            allow_writer,
            no_probe,
            miton_url,
            miton_token_file,
            json,
        } => {
            if let Ok(health) = query_daemon_health(port) {
                let payload = serde_json::json!({
                    "ok": true,
                    "alreadyRunning": true,
                    "port": port,
                    "mode": health.get("mode").cloned().unwrap_or(serde_json::json!("rust_daemon")),
                    "pid": health.get("pid").cloned().unwrap_or(serde_json::Value::Null),
                });
                if json {
                    super::print_json(&payload);
                } else {
                    println!(
                        "daemon already running on 127.0.0.1:{port} dashboard=127.0.0.1:{port}/"
                    );
                }
                return Ok(true);
            }

            let exe = env::current_exe().map_err(|e| format!("current_exe failed: {e}"))?;
            let args = build_daemon_serve_args(
                port,
                config.as_deref(),
                db.as_deref(),
                state_dir.as_deref(),
                worktree_dir.as_deref(),
                allow_writer,
                no_probe,
                miton_url.as_deref(),
                miton_token_file.as_deref(),
            );
            let child = spawn_detached_command(&exe, &args)
                .map_err(|e| format!("failed to spawn axon daemon: {e}"))?;
            let child_pid = child.id();
            drop(child);

            let deadline = Instant::now() + Duration::from_secs(10);
            let health = loop {
                if let Ok(h) = query_daemon_health(port) {
                    break Some(h);
                }
                if Instant::now() >= deadline {
                    break None;
                }
                thread::sleep(Duration::from_millis(100));
            };
            let Some(health) = health else {
                return Err(format!(
                    "daemon did not become healthy on 127.0.0.1:{port} within 10s"
                ));
            };
            let payload = serde_json::json!({
                "ok": true,
                "alreadyRunning": false,
                "port": port,
                "mode": health.get("mode").cloned().unwrap_or(serde_json::json!("rust_daemon")),
                "pid": health.get("pid").cloned().unwrap_or(serde_json::json!(child_pid)),
                "writerEnabled": health.get("writerEnabled").cloned().unwrap_or(serde_json::json!(allow_writer)),
            });
            if json {
                super::print_json(&payload);
            } else {
                println!(
                    "daemon started on 127.0.0.1:{port} pid={child_pid} mode=rust_daemon dashboard=http://127.0.0.1:{port}/"
                );
            }
            Ok(true)
        }
        DaemonAction::Status { port, json } => match query_daemon_status(port) {
            Ok(status) => {
                let mut out = status;
                if let Some(obj) = out.as_object_mut() {
                    obj.insert("running".into(), serde_json::json!(true));
                }
                if json {
                    super::print_json(&out);
                } else {
                    println!(
                        "daemon running=true port={port} mode={} active_jobs={} dashboard=http://127.0.0.1:{port}/",
                        out.get("mode")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown"),
                        out.get("activeJobs").and_then(|v| v.as_u64()).unwrap_or(0)
                    );
                }
                Ok(true)
            }
            Err(_) => {
                let out = serde_json::json!({
                    "ok": true,
                    "running": false,
                    "port": port,
                });
                if json {
                    super::print_json(&out);
                } else {
                    println!("daemon running=false port={port}");
                }
                Ok(true)
            }
        },
        DaemonAction::Stop {
            port,
            state_dir,
            json,
        } => {
            let state_dir = state_dir.unwrap_or_else(DaemonOptions::default_state_dir);
            if query_daemon_health(port).is_err() {
                let payload = serde_json::json!({
                    "ok": true,
                    "stopped": false,
                    "wasRunning": false,
                    "port": port,
                });
                if json {
                    super::print_json(&payload);
                } else {
                    println!("daemon not running on 127.0.0.1:{port}");
                }
                return Ok(true);
            }
            request_daemon_shutdown(port, &state_dir).map_err(|e| e.to_string())?;
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline && query_daemon_health(port).is_ok() {
                thread::sleep(Duration::from_millis(50));
            }
            let stopped = query_daemon_health(port).is_err();
            let payload = serde_json::json!({
                "ok": stopped,
                "stopped": stopped,
                "wasRunning": true,
                "port": port,
            });
            if json {
                super::print_json(&payload);
            } else {
                println!("daemon stopped={stopped} port={port}");
            }
            Ok(stopped)
        }
    }
}

pub(crate) fn run_wait(
    job_ids: Vec<String>,
    wait_all: bool,
    timeout_secs: u64,
    port_override: Option<u16>,
) -> Result<bool, String> {
    let port = port_override
        .filter(|&p| p > 0)
        .or_else(|| {
            env::var("AXON_POOL_PORT")
                .ok()
                .and_then(|s| s.trim().parse::<u16>().ok())
                .filter(|&p| p > 0)
        })
        .unwrap_or(DEFAULT_DAEMON_PORT);
    let timeout_ms = timeout_secs.min(600).saturating_mul(1000);
    let resp = wait_daemon_jobs(port, &job_ids, wait_all, timeout_ms).map_err(|e| e.to_string())?;
    let mut done_ids = Vec::new();
    if let Some(arr) = resp.get("ready").and_then(serde_json::Value::as_array) {
        for item in arr {
            if let Some(id) = item
                .get("jobId")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
            {
                done_ids.push(id.to_string());
            }
        }
    }
    if let Some(arr) = resp.get("unknown").and_then(serde_json::Value::as_array) {
        for item in arr {
            if let Some(id) = item.as_str().filter(|s| !s.is_empty()) {
                done_ids.push(id.to_string());
            }
        }
    }
    hook_cmd::record_waited_jobs_from_env(&done_ids);
    println!(
        "{}",
        serde_json::to_string(&resp).map_err(|e| e.to_string())?
    );
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_daemon_serve_args_preserves_flags() {
        let cfg = PathBuf::from("pool.toml");
        let db = PathBuf::from("pool.db");
        let state = PathBuf::from("state");
        let wt = PathBuf::from("wt");
        let args = build_daemon_serve_args(
            4771,
            Some(&cfg),
            Some(&db),
            Some(&state),
            Some(&wt),
            true,
            true,
            None,
            None,
        );
        let strings: Vec<String> = args
            .iter()
            .map(|s| s.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            strings,
            vec![
                "daemon",
                "serve",
                "--host",
                "127.0.0.1",
                "--port",
                "4771",
                "--config",
                "pool.toml",
                "--db",
                "pool.db",
                "--state-dir",
                "state",
                "--worktree-dir",
                "wt",
                "--allow-writer",
                "--no-probe",
            ]
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_creation_flags_include_breakaway_and_fallback_drops_it() {
        let with_breakaway = windows_daemon_creation_flags(true);
        let without_breakaway = windows_daemon_creation_flags(false);
        assert_ne!(with_breakaway & CREATE_NO_WINDOW, 0);
        assert_eq!(with_breakaway & DETACHED_PROCESS, 0);
        assert_eq!(without_breakaway & DETACHED_PROCESS, 0);
        assert_ne!(with_breakaway & CREATE_NEW_PROCESS_GROUP, 0);
        assert_ne!(with_breakaway & CREATE_BREAKAWAY_FROM_JOB, 0);
        assert_eq!(without_breakaway & CREATE_BREAKAWAY_FROM_JOB, 0);
        assert_ne!(without_breakaway & CREATE_NEW_PROCESS_GROUP, 0);
    }

    #[cfg(windows)]
    #[test]
    fn breakaway_retry_predicate_only_matches_access_denied() {
        assert!(should_retry_without_breakaway(&std::io::Error::from(
            std::io::ErrorKind::PermissionDenied
        )));
        assert!(should_retry_without_breakaway(
            &std::io::Error::from_raw_os_error(5)
        ));
        assert!(!should_retry_without_breakaway(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )));
    }

    #[cfg(windows)]
    #[test]
    fn spawn_detached_command_succeeds_with_breakaway_or_fallback() {
        let args: Vec<OsString> = vec!["/C".into(), "exit".into(), "0".into()];
        let mut child = spawn_detached_command(Path::new("cmd.exe"), &args)
            .expect("detached spawn should succeed with breakaway or fallback");
        let status = child.wait().expect("child should exit cleanly");
        assert!(status.success());
    }
}
