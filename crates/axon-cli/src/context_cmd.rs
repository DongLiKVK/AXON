//! Context evaluation, CLI output folding, and SHA-256 hash-delta file reading (`axon context`).

use std::env;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use axon_context::{OutputFoldProfile, ReadDeltaStore, fold_cli_output, read_file_with_delta};
use clap::{Subcommand, ValueEnum};

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum FoldProfileArg {
    Auto,
    Cargo,
    Git,
    #[value(name = "test")]
    TestRunner,
    Generic,
}

impl From<FoldProfileArg> for OutputFoldProfile {
    fn from(arg: FoldProfileArg) -> Self {
        match arg {
            FoldProfileArg::Auto => Self::Auto,
            FoldProfileArg::Cargo => Self::Cargo,
            FoldProfileArg::Git => Self::Git,
            FoldProfileArg::TestRunner => Self::TestRunner,
            FoldProfileArg::Generic => Self::Generic,
        }
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum ContextAction {
    /// Run real `node --test` evaluation of full vs target-only vs pruned vs fallback context.
    Eval {
        #[arg(long)]
        json: bool,
    },
    /// Deterministically fold noisy CLI output while preserving errors, warnings, and failures.
    Fold {
        #[arg(long, value_enum, default_value_t = FoldProfileArg::Auto)]
        profile: FoldProfileArg,
        #[arg(long)]
        cmd: Option<String>,
        #[arg(long)]
        file: Option<PathBuf>,
        #[arg(long = "save-raw")]
        save_raw: Option<PathBuf>,
        #[arg(long)]
        raw: bool,
        #[arg(long)]
        json: bool,
    },
    /// Read a UTF-8 file using SHA-256 hash-delta caching for repeated reads.
    Read {
        path: PathBuf,
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long)]
        raw: bool,
        #[arg(long)]
        json: bool,
    },
}

pub(crate) fn run(action: ContextAction) -> ExitCode {
    match action {
        ContextAction::Eval { json } => run_eval(json),
        ContextAction::Fold {
            profile,
            cmd,
            file,
            save_raw,
            raw,
            json,
        } => finish(
            "fold",
            run_fold(
                profile,
                cmd.as_deref(),
                file.as_deref(),
                save_raw.as_deref(),
                raw,
                json,
            ),
        ),
        ContextAction::Read {
            path,
            state,
            raw,
            json,
        } => finish("read", run_read(&path, state, raw, json)),
    }
}

fn finish(subcommand: &str, result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("axon context {subcommand} error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run_eval(json: bool) -> ExitCode {
    match axon_context::run_context_eval() {
        Ok(report) => {
            if json {
                super::print_json(&report);
            } else {
                println!(
                    "context eval ok={} cache_hits={} cache_invalidations={}",
                    report.ok, report.cache_hits, report.cache_invalidations
                );
            }
            if report.ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(err) => {
            eprintln!("axon context eval error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run_fold(
    profile: FoldProfileArg,
    cmd: Option<&str>,
    file: Option<&Path>,
    save_raw: Option<&Path>,
    raw: bool,
    json: bool,
) -> Result<(), String> {
    let raw_text = read_fold_input(file)?;
    let mut report = fold_cli_output(&raw_text, profile.into(), cmd, raw);
    if let Some(raw_path) = save_raw {
        if let Some(parent) = raw_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .map_err(|err| format!("failed to create directory {}: {err}", parent.display()))?;
        }
        fs::write(raw_path, raw_text.as_bytes())
            .map_err(|err| format!("failed to write raw log {}: {err}", raw_path.display()))?;
        report.raw_log_path = Some(raw_path.to_string_lossy().into_owned());
    }
    if json {
        super::print_json(&report);
    } else {
        print!("{}", report.text);
    }
    Ok(())
}

fn read_fold_input(file: Option<&Path>) -> Result<String, String> {
    match file {
        Some(path) => fs::read_to_string(path)
            .map_err(|err| format!("failed to read {}: {err}", path.display())),
        None => {
            let mut buf = String::new();
            io::stdin()
                .read_to_string(&mut buf)
                .map_err(|err| format!("failed to read stdin: {err}"))?;
            Ok(buf)
        }
    }
}

fn run_read(path: &Path, state: Option<PathBuf>, raw: bool, json: bool) -> Result<(), String> {
    let state_path = state.unwrap_or_else(default_delta_state_path);
    let mut store = ReadDeltaStore::load_or_default(&state_path);
    let result = read_file_with_delta(&mut store, path, raw)
        .map_err(|err| format!("failed to read {}: {err}", path.display()))?;
    store
        .save_atomic(&state_path)
        .map_err(|err| format!("failed to save delta state {}: {err}", state_path.display()))?;
    if json {
        super::print_json(&result);
    } else {
        print!("{}", result.text);
    }
    Ok(())
}

fn default_delta_state_path() -> PathBuf {
    let base = env::var_os("USERPROFILE")
        .filter(|v| !v.is_empty())
        .or_else(|| env::var_os("HOME").filter(|v| !v.is_empty()))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    base.join(".axon-rs")
        .join("context")
        .join("read-delta.json")
}
