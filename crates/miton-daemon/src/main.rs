//! Standalone `miton` CLI binary (`miton serve`, `miton migrate-db`, `miton health`).

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use axon_store::split_legacy_db_offline;
use clap::{Parser, Subcommand};
use miton_daemon::{
    DEFAULT_MITON_HOST, DEFAULT_MITON_PORT, MitonOptions, query_miton_health, serve_miton,
};

#[derive(Debug, Parser)]
#[command(
    name = "miton",
    version,
    about = "Miton standalone compute-pool, routing, budget, and OpenAI gateway daemon"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run the standalone Miton HTTP daemon in the foreground.
    Serve {
        #[arg(long, default_value = DEFAULT_MITON_HOST)]
        host: String,
        #[arg(long, default_value_t = DEFAULT_MITON_PORT)]
        port: u16,
        #[arg(long = "state-dir")]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long)]
        secrets: Option<PathBuf>,
        #[arg(long)]
        token: Option<String>,
        #[arg(long = "token-file")]
        token_file: Option<PathBuf>,
        #[arg(long = "probe-interval-sec", default_value_t = 0)]
        probe_interval_sec: u64,
        #[arg(long = "probe-on-start")]
        probe_on_start: bool,
    },
    /// Split a legacy unified `pool.db` offline into `miton.db` + `axon.db` (read-only on source).
    MigrateDb {
        #[arg(long)]
        legacy: PathBuf,
        #[arg(long = "miton-db")]
        miton_db: PathBuf,
        #[arg(long = "axon-db")]
        axon_db: PathBuf,
    },
    /// Check `/health` on a running Miton daemon.
    Health {
        #[arg(long, default_value = DEFAULT_MITON_HOST)]
        host: String,
        #[arg(long, default_value_t = DEFAULT_MITON_PORT)]
        port: u16,
    },
}

fn resolve_token(token: Option<String>, token_file: Option<PathBuf>) -> Result<Option<String>, String> {
    if let Some(t) = token.filter(|s| !s.trim().is_empty()) {
        return Ok(Some(t.trim().to_string()));
    }
    if let Some(path) = token_file {
        let raw = fs::read_to_string(&path)
            .map_err(|e| format!("failed reading token file {}: {e}", path.display()))?;
        let trimmed = raw.trim().to_string();
        if trimmed.is_empty() {
            return Err(format!("token file {} is empty", path.display()));
        }
        return Ok(Some(trimmed));
    }
    Ok(env::var("MITON_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty()))
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Commands::Serve {
            host,
            port,
            state_dir,
            config,
            db,
            secrets,
            token,
            token_file,
            probe_interval_sec,
            probe_on_start,
        } => {
            let state_dir = state_dir.unwrap_or_else(MitonOptions::default_state_dir);
            let auth_token = match resolve_token(token, token_file) {
                Ok(t) => t,
                Err(msg) => {
                    eprintln!("miton error: {msg}");
                    return ExitCode::FAILURE;
                }
            };
            let options = MitonOptions {
                host,
                port,
                config_path: config.unwrap_or_else(|| state_dir.join("pool.toml")),
                db_path: db.unwrap_or_else(|| state_dir.join("miton.db")),
                secrets_path: secrets.unwrap_or_else(|| state_dir.join("secrets.toml")),
                state_dir,
                auth_token,
                probe_interval_secs: probe_interval_sec,
                probe_on_start,
            };
            match serve_miton(options) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("miton serve failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::MigrateDb {
            legacy,
            miton_db,
            axon_db,
        } => match split_legacy_db_offline(&legacy, &miton_db, &axon_db) {
            Ok(report) => {
                match serde_json::to_string_pretty(&report) {
                    Ok(s) => println!("{s}"),
                    Err(e) => {
                        eprintln!("failed to serialize report: {e}");
                        return ExitCode::FAILURE;
                    }
                }
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("miton migrate-db failed: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Health { host, port } => match query_miton_health(&host, port) {
            Ok(val) => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string())
                );
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("miton health failed: {err}");
                ExitCode::FAILURE
            }
        },
    }
}
