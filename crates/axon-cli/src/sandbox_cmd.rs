//! Sidecar CLI handlers for `axon sandbox-probe` and `axon sandbox-exec`.

use std::io::Read;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, ValueEnum};

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum SandboxProfileArg {
    Standard,
    Strict,
}

#[derive(Debug, Args)]
pub struct SandboxExecArgs {
    /// Read a complete WorkspaceExecSpec JSON object from stdin.
    #[arg(long = "spec-stdin")]
    pub spec_stdin: bool,
    /// Workspace root directory to grant temporary LPAC RW access.
    #[arg(long)]
    pub workspace: Option<PathBuf>,
    /// Isolation profile (`standard` allows outbound internetClient; `strict` denies all network).
    #[arg(long, value_enum, default_value_t = SandboxProfileArg::Strict)]
    pub profile: SandboxProfileArg,
    /// Timeout in milliseconds (100..=120000).
    #[arg(long = "timeout-ms", default_value_t = 15_000)]
    pub timeout_ms: u64,
    /// Maximum captured output bytes per stream (1024..=2097152).
    #[arg(long = "max-output-bytes", default_value_t = 262_144)]
    pub max_output_bytes: usize,
    /// Job Object active process limit (1..=128).
    #[arg(long = "active-processes", default_value_t = 32)]
    pub active_processes: u32,
    /// Job Object memory cap in MiB (64..=8192).
    #[arg(long = "memory-mib", default_value_t = 1024)]
    pub memory_mib: usize,
    /// Job Object hard CPU cap percentage (1..=100).
    #[arg(long = "cpu-percent", default_value_t = 50)]
    pub cpu_percent: u32,
    /// Command or executable and args after `--`.
    #[arg(last = true)]
    pub command: Vec<String>,
}

pub fn run_sandbox_probe(json_mode: bool) -> ExitCode {
    #[cfg(windows)]
    {
        let probe = axon_sandbox::workspace_probe_fresh();
        if json_mode {
            println!(
                "{}",
                serde_json::to_string_pretty(&probe).unwrap_or_else(|_| "{}".into())
            );
        } else {
            println!(
                "sandbox-probe ok={} kernel_enforced={} backend={} cleanup={} duration_ms={}",
                probe.ok,
                probe.kernel_enforced,
                probe.backend,
                probe.cleanup_state,
                probe.probe_duration_ms
            );
            if let Some(reason) = &probe.reason {
                eprintln!("reason: {reason}");
            }
        }
        if probe.ok {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(4)
        }
    }
    #[cfg(not(windows))]
    {
        let payload = serde_json::json!({
            "ok": false,
            "kernel_enforced": false,
            "backend": "unsupported",
            "host_os": std::env::consts::OS,
            "cleanup_state": "unknown: unsupported host OS",
            "probe_duration_ms": 0,
            "reason": "UnsupportedOnHost: LPAC + Job Object sandbox requires Windows",
            "cached": false,
        });
        if json_mode {
            println!(
                "{}",
                serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
            );
        } else {
            eprintln!("UnsupportedOnHost: LPAC + Job Object sandbox requires Windows");
        }
        ExitCode::from(3)
    }
}

pub fn run_sandbox_exec(opts: SandboxExecArgs) -> ExitCode {
    #[cfg(not(windows))]
    {
        let _ = opts;
        let payload = serde_json::json!({
            "ok": false,
            "error_kind": "unsupported_on_host",
            "error": "UnsupportedOnHost: LPAC + Job Object sandbox requires Windows",
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
        );
        ExitCode::from(3)
    }
    #[cfg(windows)]
    {
        let spec = match build_spec(opts) {
            Ok(s) => s,
            Err(msg) => {
                let payload = serde_json::json!({
                    "ok": false,
                    "error_kind": "validation_error",
                    "error": msg,
                });
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
                );
                return ExitCode::from(2);
            }
        };
        match axon_sandbox::execute_workspace_command(&spec, None) {
            Ok(result) => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&result).unwrap_or_else(|_| "{}".into())
                );
                ExitCode::SUCCESS
            }
            Err(err) => {
                let payload = serde_json::json!({
                    "ok": false,
                    "error_kind": match err {
                        axon_sandbox::WorkspaceExecError::Validation(_) => "validation_error",
                        axon_sandbox::WorkspaceExecError::Sandbox(_) => "sandbox_error",
                    },
                    "error": err.to_string(),
                });
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
                );
                ExitCode::from(err.exit_code())
            }
        }
    }
}

#[cfg(windows)]
fn build_spec(opts: SandboxExecArgs) -> Result<axon_sandbox::WorkspaceExecSpec, String> {
    if opts.spec_stdin {
        let mut buf = String::new();
        std::io::stdin()
            .read_to_string(&mut buf)
            .map_err(|e| format!("read spec from stdin: {e}"))?;
        if buf.len() > 1024 * 1024 {
            return Err("stdin spec exceeds 1 MiB limit".to_string());
        }
        return serde_json::from_str(&buf).map_err(|e| format!("parse stdin spec JSON: {e}"));
    }
    let workspace_root = opts
        .workspace
        .ok_or_else(|| "either --spec-stdin or --workspace <DIR> is required".to_string())?;
    if opts.command.is_empty() {
        return Err("command after `--` is required when not using --spec-stdin".to_string());
    }
    let profile = match opts.profile {
        SandboxProfileArg::Standard => axon_sandbox::WorkspaceExecProfile::Standard,
        SandboxProfileArg::Strict => axon_sandbox::WorkspaceExecProfile::Strict,
    };
    let (command, program, args) = if opts.command.len() == 1 {
        (Some(opts.command[0].clone()), None, Vec::new())
    } else {
        (
            None,
            Some(opts.command[0].clone()),
            opts.command[1..].to_vec(),
        )
    };
    Ok(axon_sandbox::WorkspaceExecSpec {
        workspace_root,
        command,
        program,
        args,
        profile,
        limits: axon_sandbox::WorkspaceExecLimits {
            active_processes: opts.active_processes,
            memory_mib: opts.memory_mib,
            cpu_percent: opts.cpu_percent,
        },
        timeout_ms: opts.timeout_ms,
        max_output_bytes: opts.max_output_bytes,
        env_allowlist: std::collections::BTreeMap::new(),
    })
}
