//! MCP stdio entry point. The host selects the root and the pool, never the model.
mod board;
mod budget_store;
mod frozen;
mod layout;
mod native;
mod native_writer;
mod phase;
mod phase_budget;
mod phase_candidate;
mod phase_candidate_assemble;
mod phase_contract;
mod phase_projection;
mod phase_reconcile;
mod phase_recovery;
mod placement;
mod planner_fault;
mod policy;
pub(super) use board::Topology;
mod pool;
mod scan;
mod session_bind;
mod strict_json;
mod transport;
mod view;

use serde_json::{Value, json};
use std::{
    env,
    io::{self, BufRead, Read, Write},
    num::NonZeroU16,
    path::PathBuf,
};

#[derive(Debug, clap::Args)]
pub(super) struct Options {
    /// Trusted workspace root. Use a Git worktree root for writing.
    #[arg(long)]
    workspace: PathBuf,
    /// Connect to a trusted external Axon pool on 127.0.0.1.
    #[arg(long)]
    pool_port: Option<NonZeroU16>,
    /// Operator inventory outside the workspace. Enables direct LAN planning and
    /// isolated writing for explicitly pinned frozen phases only.
    #[arg(long, conflicts_with_all=["worker","free_model","config","pool_port"])]
    checked_lan: Option<PathBuf>,
    /// Add a trusted local, free, read-only model slot as PORT/MODEL (repeat up to eight times).
    #[arg(long, value_name="PORT/MODEL", conflicts_with_all=["pool_port","worker","allow_writer"])]
    free_model: Vec<String>,
    /// Enable retained, isolated Git candidates from native slots (never auto-apply).
    #[arg(long, requires = "free_model", conflicts_with_all = ["worker", "pool_port", "allow_writer"])]
    native_writer: bool,
    /// Write one redacted, auto-refreshing topology per session in an existing local directory.
    #[arg(long, conflicts_with = "worker")]
    board_dir: Option<PathBuf>,
    /// Permit isolated, file-scoped writers on this trusted external pool.
    #[arg(long, requires = "pool_port", conflicts_with = "worker")]
    allow_writer: bool,
    /// Child-agent profile. Only local scans are available.
    #[arg(long, conflicts_with = "pool_port")]
    worker: bool,
    /// Print a portable stdio server entry without installing or connecting.
    #[arg(long, conflicts_with = "instructions")]
    config: bool,
    /// Print the same session guidance for hosts that load rules from a file.
    #[arg(long)]
    instructions: bool,
    /// Read one SessionStart or UserPromptSubmit event and return additionalContext.
    #[arg(long, conflicts_with_all=["config","instructions"])]
    hook: bool,
    /// Bind this session to a single project scope identifier.
    #[arg(long)]
    project: Option<String>,
    /// Bind this session to a specific baseline Git commit SHA (40 or 64 lowercase hex).
    #[arg(long)]
    expected_head: Option<String>,
    /// Require the workspace root to be a verified Git repository root (forbids umbrella dirs).
    #[arg(long)]
    require_git_root: bool,
    /// Require the workspace root to be a linked Git worktree (`.git` file).
    #[arg(long)]
    worktree_only: bool,
    /// Reject session requests once this Unix timestamp (seconds) is reached.
    #[arg(long)]
    auth_expires_at: Option<u64>,
    /// Override directory for phase recovery, correlation, and persistent budget journals.
    #[arg(long)]
    journal_dir: Option<PathBuf>,
}

const CHILD: &str = "You are an Axon worker. Use axon_scan only. Do not delegate or start other workers. Report evidence and any limitations to the lead.";
const VERSION: &str = "2025-11-25";

impl Options {
    fn is_worker(&self) -> bool {
        self.worker || env::var_os("AXON_WORKER").is_some()
    }

    pub(super) fn connects_to_pool(&self) -> bool {
        !self.config
            && !self.instructions
            && !self.hook
            && !self.is_worker()
            && (self.checked_lan.is_some()
                || self.pool_port.is_some()
                || !self.free_model.is_empty()
                || self.board_dir.is_some())
    }

    fn build_session_binding(
        &self,
        root: &std::path::Path,
        writer_enabled: bool,
    ) -> io::Result<session_bind::SessionBinding> {
        session_bind::SessionBinding::initialize(
            root,
            session_bind::SessionBindingConfig {
                project: self.project.clone(),
                expected_head: self.expected_head.clone(),
                require_git_root: self.require_git_root,
                worktree_only: self.worktree_only,
                auth_expires_at: self.auth_expires_at,
                journal_dir: self.journal_dir.clone(),
                writer_enabled,
                max_cost_tier: "free_pool".into(),
                allow_recursion: false,
            },
        )
        .map_err(io::Error::other)
    }

    pub(super) fn run(self) -> io::Result<()> {
        let worker = self.is_worker();
        if worker && self.native_writer {
            return Err(io::Error::other("native writers require a lead session"));
        }
        let instructions = if worker { CHILD } else { policy::INSTRUCTIONS };
        if self.hook {
            return hook(worker);
        }
        if self.instructions {
            println!("{instructions}");
            return Ok(());
        }
        let root = std::path::absolute(&self.workspace)?;
        if !root.is_dir() || root.canonicalize()?.parent().is_none() {
            return Err(io::Error::other(
                "choose a workspace directory, not a filesystem root",
            ));
        }
        let native = if worker || self.free_model.is_empty() {
            None
        } else {
            let mut pool = native::NativePool::new(&self.free_model).map_err(io::Error::other)?;
            if self.native_writer && !self.config {
                pool.enable_writer(&root).map_err(io::Error::other)?;
            }
            Some(pool)
        };
        let board_dir = if worker {
            None
        } else {
            self.board_dir
                .as_ref()
                .map(std::path::absolute)
                .transpose()?
        };
        if board_dir.as_ref().is_some_and(|dir| !dir.is_dir()) {
            return Err(io::Error::other(
                "--board-dir must be an existing directory",
            ));
        }
        if self.config {
            let mut args = vec![
                "mcp".to_owned(),
                "--workspace".into(),
                root.display().to_string(),
            ];
            if worker {
                args.push("--worker".into());
            } else if let Some(port) = self.pool_port {
                args.extend(["--pool-port".into(), port.to_string()]);
                if self.allow_writer {
                    args.push("--allow-writer".into());
                }
            }
            if !worker {
                if self.native_writer {
                    args.push("--native-writer".into());
                }
                for model in self.free_model {
                    args.extend(["--free-model".into(), model]);
                }
                if let Some(dir) = board_dir {
                    args.extend(["--board-dir".into(), dir.display().to_string()]);
                }
            }
            crate::print_json(&json!({"mcpServers":{"axon":{
                "command":env::current_exe()?, "args":args
            }}}));
            return Ok(());
        }
        let lan_enabled = self.checked_lan.is_some();
        if lan_enabled && worker {
            return Err(io::Error::other(
                "checked LAN requires an authorized writer host",
            ));
        }
        let writer_enabled = (lan_enabled || self.allow_writer || self.native_writer) && !worker;
        let binding = self.build_session_binding(&root, writer_enabled)?;
        let mut catalog = policy::tools(writer_enabled);
        if lan_enabled {
            catalog["tools"]
                .as_array_mut()
                .ok_or_else(|| io::Error::other("tool catalog missing"))?
                .retain(|t| {
                    matches!(
                        t["name"].as_str(),
                        Some("axon_status" | "axon_scan" | "axon_phase")
                    )
                });
        }
        if worker {
            catalog["tools"]
                .as_array_mut()
                .ok_or_else(|| io::Error::other("tool catalog missing tools array"))?
                .retain(|tool| tool["name"] == "axon_scan");
        }
        let board = board_dir.map(board::Live::open).transpose()?;
        let mut session = Session {
            board,
            instructions,
            catalog,
            initialized: false,
            pool: pool::Pool::with_binding(
                root,
                self.pool_port.map(NonZeroU16::get),
                self.allow_writer,
                worker,
                native,
                binding,
            ),
        };
        if let Some(path) = self.checked_lan {
            session.pool.enable_lan(&path).map_err(io::Error::other)?;
        }
        session.serve(io::stdin().lock(), io::stdout().lock())
    }
}

// Hooks are context-only. Never forward a user's prompt, read a transcript, or start a job here.
fn hook(worker: bool) -> io::Result<()> {
    #[derive(serde::Deserialize)]
    struct Event {
        hook_event_name: String,
        agent_id: Option<String>,
    }
    let event: Event = serde_json::from_reader(io::stdin().lock().take(1024 * 1024))
        .map_err(|_| io::Error::other("expected one bounded JSON hook event"))?;
    if matches!(
        event.hook_event_name.as_str(),
        "SessionStart" | "UserPromptSubmit"
    ) {
        let guidance = if worker || event.agent_id.is_some() {
            CHILD
        } else {
            policy::INSTRUCTIONS
        };
        println!(
            "{}",
            json!({"hookSpecificOutput":{
                "hookEventName":event.hook_event_name,"additionalContext":guidance
            }})
        );
    }
    Ok(())
}

struct Session {
    board: Option<board::Live>,
    instructions: &'static str,
    catalog: Value,
    initialized: bool,
    pool: pool::Pool,
}

fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

impl Session {
    fn serve(&mut self, mut input: impl BufRead, mut output: impl Write) -> io::Result<()> {
        const FRAME_LIMIT: u64 = 128 * 1024;
        let mut buf = Vec::new();
        loop {
            buf.clear();
            let n = input
                .by_ref()
                .take(FRAME_LIMIT + 1)
                .read_until(b'\n', &mut buf)?;
            if n == 0 {
                return Ok(());
            }
            if n as u64 > FRAME_LIMIT {
                return Err(io::Error::other("MCP input exceeds 128 KiB"));
            }
            let response = match strict_json::parse_json_no_duplicate_keys(&buf) {
                Ok(request) => self.handle(request),
                Err(strict_json::StrictJsonError::DuplicateKey) => {
                    Some(error(&Value::Null, -32600, "Duplicate JSON key"))
                }
                Err(strict_json::StrictJsonError::Malformed) => {
                    Some(error(&Value::Null, -32700, "Parse error"))
                }
            };
            if let Some(value) = response {
                serde_json::to_writer(&mut output, &value)?;
                writeln!(output)?;
                output.flush()?;
            }
        }
    }

    fn handle(&mut self, request: Value) -> Option<Value> {
        if request["jsonrpc"] != "2.0" || !request["method"].is_string() {
            return Some(error(&Value::Null, -32600, "Invalid request"));
        }
        let id = request.get("id")?; // Notifications never receive a response.
        if !(id.is_string() || id.is_i64() || id.is_u64()) {
            return Some(error(&Value::Null, -32600, "Invalid request id"));
        }
        let params = &request["params"];
        let result = match request["method"].as_str()? {
            "initialize" => {
                let version = match params["protocolVersion"].as_str() {
                    Some(v @ ("2024-11-05" | "2025-03-26" | "2025-06-18")) => v,
                    _ => VERSION,
                };
                self.initialized = true;
                json!({"protocolVersion":version,"capabilities":{"tools":{}},
                       "serverInfo":{"name":"axon-rs","version": env!("CARGO_PKG_VERSION")},
                       "instructions":self.instructions})
            }
            "ping" => json!({}),
            _ if !self.initialized => return Some(error(id, -32002, "Initialize first")),
            "tools/list" => self.catalog.clone(),
            "tools/call" => {
                let Some(name) = params["name"].as_str() else {
                    return Some(error(id, -32602, "Expected tool name"));
                };
                if !self.catalog["tools"]
                    .as_array()?
                    .iter()
                    .any(|t| t["name"] == name)
                {
                    return Some(error(id, -32602, "Unknown or unavailable tool"));
                }
                let args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let event = self
                    .board
                    .as_ref()
                    .map(|_| board::Event::begin(name, &args));
                let result = self.pool.execute(name, args);
                if let (Some(board), Some(event)) = (&mut self.board, event) {
                    board.observe(event, &result);
                }
                match result {
                    Ok(text) => {
                        let mut call_result = json!({
                            "isError": false,
                            "content": [{"type": "text", "text": text}]
                        });
                        if name == "axon_scan" {
                            call_result["structuredContent"] = json!({
                                "text": &text,
                                "truncated": text.ends_with("[truncated]\n"),
                                "lineCount": text.lines().count()
                            });
                        } else if let Ok(val) = serde_json::from_str::<Value>(&text)
                            && val.is_object()
                        {
                            call_result["structuredContent"] = val;
                        }
                        call_result
                    }
                    Err(message) => json!({
                        "isError": true,
                        "content": [{"type": "text", "text": message}]
                    }),
                }
            }
            _ => return Some(error(id, -32601, "Method not found")),
        };
        Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }
}
