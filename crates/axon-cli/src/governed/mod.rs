//! Per-command Windows supervisor. This module accepts data and never runs a worker shell.
mod policy;
use axon_bench::{BenchConfig, RunOutcome};
use axon_swarm::{SwarmControl, SwarmError};
use policy::{Approved, Policy, check_tree_path};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::Command,
    sync::Mutex,
};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
fn bad(s: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    io::Error::other(s.into()).into()
}
fn invariant(e: impl std::fmt::Display) -> SwarmError {
    SwarmError::Invariant(e.to_string())
}

fn home() -> Result<PathBuf> {
    let local =
        PathBuf::from(std::env::var_os("LOCALAPPDATA").ok_or_else(|| bad("missing LOCALAPPDATA"))?);
    if !local.is_absolute() {
        return Err(bad("absolute application data path required"));
    }
    Ok(local.join("Axon").join("Swarm"))
}

fn save(root: &Path, name: &str, value: &Value) -> Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(root)?;
    serde_json::to_writer_pretty(&mut tmp, value)?;
    tmp.write_all(b"\n")?;
    // On Windows an overlapping reader can transiently block the atomic rename.
    // Keep the same complete temporary file and leave the last receipt intact.
    let dst = root.join(name);
    let mut delay = 2;
    loop {
        match tmp.persist(&dst) {
            Ok(_) => return Ok(()),
            Err(e) if matches!(e.error.raw_os_error(), Some(5 | 32 | 33)) && delay <= 64 => {
                tmp = e.file;
                std::thread::sleep(std::time::Duration::from_millis(delay));
                delay *= 2;
            }
            Err(e) => return Err(bad(format!("cannot publish {name}: {}", e.error))),
        }
    }
}

fn usage(id: Uuid) -> Result<Value> {
    let u = axon_sandbox::swarm_usage(id)?;
    Ok(
        json!({"activeProcesses":u.active,"totalProcesses":u.total,"peakJobMemoryUsed":u.peak_bytes,"currentCommittedBytes":u.current_bytes,"cpu100ns":u.cpu_100ns,
        "limits":{"activeProcesses":u.caps.active_processes,"memoryMib":u.caps.memory_mib,"cpuPercent":u.caps.cpu_percent}}),
    )
}

pub fn command(action: super::SwarmAction, floor: axon_security::Level) -> Result<Value> {
    use super::SwarmAction::*;
    match action {
        Preview { policy, plan } => {
            let approved = Approved::load(&policy, &plan)?;
            storage_for(&approved.policy.source_root)?;
            let inputs = approved.snapshot()?;
            let writes: Vec<_> = approved
                .workers
                .iter()
                .map(|w| json!({"id":w.task.task_id,"writes":w.task.owned_files}))
                .collect();
            Ok(
                json!({"ok":true,"mode":"preview","enforced":false,"security":axon_security::Operation::Swarm.preview(floor.max(approved.policy.minimum_security)),"policySha256":approved.policy_hash,"planSha256":approved.plan_hash,
                "policy":approved.policy,"defaultAccess":"deny","candidateOnly":true,"authorizedInputs":inputs.keys().collect::<Vec<_>>(),
                "workers":writes,"plannedCredits":approved.workers.len() as u64*approved.policy.limits.cost_per_worker}),
            )
        }
        Run { policy, plan } => run(Approved::load(&policy, &plan)?, floor),
        Status { id } => control(&id, None, false),
        Scale { id, workers } => control(&id, Some(workers), false),
        Stop { id } => control(&id, None, true),
        Demo { .. } => unreachable!(),
    }
}

fn control(name: &str, scale: Option<usize>, stop: bool) -> Result<Value> {
    let id = Uuid::parse_str(name)?;
    let root = home()?.join(id.simple().to_string());
    check_tree_path(&root)?;
    let receipt = root.join("receipt.json");
    let mut state: Value = serde_json::from_slice(&fs::read(&receipt)?)?;
    if stop {
        if state["phase"] != "running" {
            return Err(bad("swarm is not running"));
        }
        axon_sandbox::stop_swarm(id)?;
        save(&root, "stop.json", &json!(true))?;
        // The scheduler cannot update its own receipt after the parent job exits.
        state = serde_json::from_slice(&fs::read(receipt)?)?;
        if state["phase"] == "running" {
            state["phase"] = json!("stopped");
            state["ok"] = json!(false);
            state["activeWorkers"] = json!(0);
            state["stopConfirmed"] = json!(true);
            save(&root, "receipt.json", &state)?;
        }
        return Ok(
            json!({"ok":true,"id":id.simple().to_string(),"stopIssued":true,
            "stopConfirmed":true,"activeProcesses":0,"phase":state["phase"]}),
        );
    }
    let live = match usage(id) {
        Ok(live) => Some(live),
        Err(e)
            if e.downcast_ref::<io::Error>()
                .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) =>
        {
            None
        }
        Err(e) => return Err(e),
    };
    if let Some(n) = scale {
        let cap = state["limits"]["maxWorkers"]
            .as_u64()
            .ok_or_else(|| bad("no worker cap"))?;
        if n == 0 || n as u64 > cap || live.is_none() || state["phase"] != "running" {
            return Err(bad("not running or concurrency exceeds policy"));
        }
        save(&root, "workers.json", &json!(n))?;
        state["requestedWorkers"] = json!(n);
    }
    if live.is_none() && state["phase"] == "running" {
        state["phase"] = json!(if root.join("stop.json").is_file() {
            "stopped"
        } else {
            "interrupted"
        });
        state["ok"] = json!(false);
        state["activeWorkers"] = json!(0);
    }
    state["live"] = json!(live);
    Ok(state)
}

struct Host<'a> {
    id: Uuid,
    root: PathBuf,
    policy: &'a Policy,
    state: Mutex<Value>,
}

impl Host<'_> {
    fn update(&self, f: impl FnOnce(&mut Value)) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| bad("monitor unavailable"))?;
        f(&mut state);
        state["kernel"] =
            usage(self.id).map_err(|e| bad(format!("query swarm accounting: {e}")))?;
        save(&self.root, "receipt.json", &state)
    }
}

impl SwarmControl for Host<'_> {
    fn parallelism(&self) -> std::result::Result<usize, SwarmError> {
        let n: usize = serde_json::from_slice(&fs::read(self.root.join("workers.json"))?)
            .map_err(invariant)?;
        if !(1..=self.policy.limits.max_workers).contains(&n) {
            return Err(invariant("invalid worker target"));
        }
        if self.state.lock().map_err(invariant)?["targetWorkers"] != n {
            self.update(|s| s["targetWorkers"] = json!(n))
                .map_err(invariant)?;
        }
        Ok(n)
    }
    fn activity(&self, active: usize, started: usize) -> std::result::Result<(), SwarmError> {
        self.update(|s| {
            s["activeWorkers"] = json!(active);
            s["peakWorkers"] = json!(s["peakWorkers"].as_u64().unwrap_or(0).max(active as u64));
            let dispatched = s["dispatched"].as_u64().unwrap_or(0) + started as u64;
            s["dispatched"] = json!(dispatched);
            s["admittedCredits"] = json!(dispatched * self.policy.limits.cost_per_worker);
        })
        .map_err(invariant)
    }
    fn verify(
        &self,
        stage: &str,
        repo: &Path,
        tests: &[String],
        cfg: &BenchConfig,
    ) -> std::result::Result<RunOutcome, SwarmError> {
        let cfg = BenchConfig {
            timeout_ms: self.policy.timeout_ms,
            ..cfg.clone()
        };
        let out = self
            .policy
            .verifier
            .run(repo, tests, &cfg)
            .map_err(invariant)?;
        self.update(|s| {
            if let Some(checks) = s["checks"].as_array_mut() {
                checks.push(
                    json!({"stage":stage,"passed":out.passed,"infraError":out.infra_error,
                    "sandbox":out.sandbox,"durationMs":out.duration_ms,"testsRun":out.tests_run}),
                );
            }
        })
        .map_err(invariant)?;
        if out.infra_error.is_some()
            || out
                .sandbox
                .as_ref()
                .is_none_or(|e| e.backend != "windows-lpac-job" || e.network_capabilities)
        {
            return Err(invariant(format!(
                "verification infrastructure failed at {stage}: {:?}",
                out.infra_error
            )));
        }
        Ok(out)
    }
}

fn init_candidate(repo: &Path, inputs: &std::collections::BTreeMap<String, Vec<u8>>) -> Result<()> {
    fs::create_dir(repo)?;
    for (name, bytes) in inputs {
        let dst = repo.join(name);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::File::create_new(&dst)?.write_all(bytes)?;
    }
    for args in [
        &["init", "--template=", "-b", "main"][..],
        &["config", "user.name", "Axon Candidate"],
        &["config", "user.email", "candidate@axon.invalid"],
        &["config", "core.autocrlf", "false"],
        &["config", "core.hooksPath", ".git/disabled-hooks"],
        &["add", "-f", "--all"],
        &["commit", "-m", "approved snapshot"],
    ] {
        let mut cmd = Command::new("git");
        axon_store::worktree_git::hide_console_window(&mut cmd);
        let out = cmd.current_dir(repo).args(args).output()?;
        if !out.status.success() {
            return Err(bad(format!(
                "git {} failed: {}",
                args[0],
                String::from_utf8_lossy(&out.stderr)
            )));
        }
    }
    Ok(())
}

fn storage_for(source: &Path) -> Result<PathBuf> {
    let storage = home()?;
    let source = source.canonicalize()?;
    let mut parent = storage.as_path();
    while !parent.try_exists()? {
        parent = parent
            .parent()
            .ok_or_else(|| bad("invalid application data root"))?;
    }
    check_tree_path(parent)?;
    let existing = parent.canonicalize()?;
    if policy::within(&existing, &source)
        || (parent == storage && policy::within(&source, &existing))
    {
        return Err(bad("sourceRoot and control storage must be separate"));
    }
    Ok(storage)
}

fn run(approved: Approved, floor: axon_security::Level) -> Result<Value> {
    let security =
        axon_security::Operation::Swarm.check(floor.max(approved.policy.minimum_security))?;
    // Repository and index redirection must never point Git at an operator checkout.
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy().to_ascii_uppercase();
        if name.starts_with("GIT_")
            && !matches!(
                name.as_str(),
                "GIT_TERMINAL_PROMPT" | "GIT_PAGER" | "GIT_ASKPASS" | "GIT_SSH_COMMAND"
            )
        {
            return Err(bad(format!("unexpected Git environment variable: {name}")));
        }
    }
    let id = Uuid::new_v4();
    axon_sandbox::bind_swarm(id, approved.policy.limits.kernel())?;
    let storage = storage_for(&approved.policy.source_root)?;
    fs::create_dir_all(&storage)?;
    check_tree_path(&storage)?;
    let root = storage.join(id.simple().to_string());
    fs::create_dir(&root)?;
    let repo = root.join("candidate");
    let policy = &approved.policy;
    let limits = &policy.limits;
    save(&root, "workers.json", &json!(limits.initial_workers))?;
    let initial = json!({"id":id.simple().to_string(),"phase":"running","ok":false,"pid":std::process::id(),
        "backend":"windows-job","security":security,"candidateOnly":true,"defaultAccess":"deny","limits":limits,"policySha256":approved.policy_hash,"planSha256":approved.plan_hash,
        "targetWorkers":limits.initial_workers,"activeWorkers":0,"peakWorkers":0,"checks":[],"candidate":repo,"receipt":root.join("receipt.json"),
        "plannedCredits":limits.cost_per_worker*approved.workers.len() as u64,"admittedCredits":0,"verifier":policy.verifier});
    let host = Host {
        id,
        root: root.clone(),
        policy,
        state: Mutex::new(initial),
    };
    host.update(|_| {})?;
    eprintln!("swarm {}", id.simple());
    let result = (|| -> Result<_> {
        let inputs = approved.snapshot()?;
        init_candidate(&repo, &inputs)?;
        drop(inputs);
        let report = axon_swarm::run_controlled_dag(
            &repo,
            &root.join("patches"),
            &root.join("ledger.sqlite"),
            limits.budget,
            "credits",
            &approved.workers,
            &policy.post_merge_tests,
            None,
            None,
            &host,
        )?;
        save(&root, "report.json", &serde_json::to_value(&report)?)?;
        Ok(report)
    })();
    host.update(|s|{
        s["activeWorkers"]=json!(0);
        s["phase"]=json!("failed");
        match &result {
            Ok(report)=>{
                s["ok"]=json!(report.ok);
                if report.ok {s["phase"]=json!("completed");}
                s["ledger"]=json!({"available":report.available_budget,"settled":report.settled_budget,"reserved":report.reserved_budget});
                s["report"]=json!(root.join("report.json"));
            }
            Err(e)=>s["error"]=json!(e.to_string()),
        }
    })?;
    host.state
        .into_inner()
        .map_err(|_| bad("receipt unavailable"))
}
