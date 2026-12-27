use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, UNIX_EPOCH};

use axon_core::sha256_hex;
use serde_json::Value;
use tempfile::Builder;

use super::{
    DEFAULT_MAX_STATE_FILES, DEFAULT_SCOUT_GRACE, EvalConfig, HookHost, HookMode,
    MAX_PENDING_JOB_IDS, MAX_STATE_FILE_BYTES, MAX_STATUS_BYTES, STATE_TTL_MS, SessionState,
    default_state_dir, lookup_str_arg, normalize_tool_leaf, wall_now_ms,
};

const READONLY_SCOUT_SUBAGENT_TYPES: &[&str] = &["scout", "research"];
const WRITER_ANTIGRAVITY_TYPES: &[&str] = &["worker", "self"];
const EXEMPT_SUBAGENT_TYPES: &[&str] = &["browser", "image-generator", "runner"];
const DSH_SUBAGENT_TOOLS: &[&str] = &[
    "subagent",
    "invoke_subagent",
    "spawn_subagent",
    "spawn_agent",
    "agent",
    "task",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GatedSubagentKind {
    ReadOnlyScout,
    GeneralOrWriter,
}

pub(super) fn parse_scout_grace_env() -> Option<u32> {
    env::var("AXON_HOOK_SCOUT_GRACE")
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
}

/// Resolve opening read-only scout grace quota from CLI flag, env override, or default `2`.
pub fn resolve_scout_grace(arg_grace: Option<u32>, env_grace: Option<u32>) -> u32 {
    arg_grace.or(env_grace).unwrap_or(DEFAULT_SCOUT_GRACE)
}

pub(super) fn classify_gated_subagent(
    host: HookHost,
    tool_name: &str,
    tool_args: Option<&Value>,
) -> Option<GatedSubagentKind> {
    if tool_name.is_empty() {
        return None;
    }
    match host {
        HookHost::Antigravity => {
            if !tool_name.eq_ignore_ascii_case("invoke_subagent") {
                return None;
            }
            let ty = lookup_str_arg(tool_args, &["TypeName", "typeName"]).to_ascii_lowercase();
            if READONLY_SCOUT_SUBAGENT_TYPES.contains(&ty.as_str()) {
                Some(GatedSubagentKind::ReadOnlyScout)
            } else if WRITER_ANTIGRAVITY_TYPES.contains(&ty.as_str()) {
                Some(GatedSubagentKind::GeneralOrWriter)
            } else {
                None
            }
        }
        HookHost::Claude => {
            if !tool_name.eq_ignore_ascii_case("agent") && !tool_name.eq_ignore_ascii_case("task") {
                return None;
            }
            let sub =
                lookup_str_arg(tool_args, &["subagent_type", "subagentType"]).to_ascii_lowercase();
            if EXEMPT_SUBAGENT_TYPES.contains(&sub.as_str()) {
                None
            } else if READONLY_SCOUT_SUBAGENT_TYPES.contains(&sub.as_str()) {
                Some(GatedSubagentKind::ReadOnlyScout)
            } else {
                Some(GatedSubagentKind::GeneralOrWriter)
            }
        }
        HookHost::Codex => {
            let lower = tool_name.trim().to_ascii_lowercase();
            if lower == "spawn_agent"
                || lower == "fork_thread"
                || lower.ends_with("__spawn_agent")
                || lower.ends_with("__fork_thread")
            {
                Some(GatedSubagentKind::GeneralOrWriter)
            } else {
                None
            }
        }
        HookHost::Dsh => {
            let leaf = normalize_tool_leaf(tool_name);
            if !DSH_SUBAGENT_TOOLS.contains(&leaf.as_str()) {
                return None;
            }
            let sub = lookup_str_arg(
                tool_args,
                &[
                    "TypeName",
                    "typeName",
                    "subagent_type",
                    "subagentType",
                    "type",
                    "kind",
                ],
            )
            .to_ascii_lowercase();
            if EXEMPT_SUBAGENT_TYPES.contains(&sub.as_str()) {
                None
            } else if READONLY_SCOUT_SUBAGENT_TYPES.contains(&sub.as_str()) {
                Some(GatedSubagentKind::ReadOnlyScout)
            } else {
                Some(GatedSubagentKind::GeneralOrWriter)
            }
        }
    }
}

pub(super) fn try_consume_scout_grace(
    cfg: &EvalConfig,
    session_id: &str,
    kind: GatedSubagentKind,
    state: &mut SessionState,
) -> bool {
    if cfg.mode != HookMode::FillPool
        || kind != GatedSubagentKind::ReadOnlyScout
        || state.axon_dispatches != 0
        || state.scout_grace_used >= u64::from(cfg.scout_grace)
        || session_id.is_empty()
    {
        return false;
    }
    let Some(dir) = cfg.state_dir.as_deref() else {
        return false;
    };
    state.scout_grace_used = state.scout_grace_used.saturating_add(1);
    state.updated_at = cfg.now_ms;
    save_state(dir, session_id, state, cfg.now_ms, cfg.max_state_files);
    true
}

pub(super) fn should_skip_post_subagent_count(
    cfg: &EvalConfig,
    session_id: &str,
    tool_name: &str,
    tool_args: Option<&Value>,
) -> bool {
    if cfg.mode != HookMode::FillPool
        || classify_gated_subagent(cfg.host, tool_name, tool_args)
            != Some(GatedSubagentKind::ReadOnlyScout)
        || session_id.is_empty()
    {
        return false;
    }
    let Some(dir) = cfg.state_dir.as_deref() else {
        return false;
    };
    let state = load_state(dir, session_id, cfg.now_ms);
    state.axon_dispatches == 0 && state.scout_grace_used > 0
}

#[derive(Debug, Clone, Copy)]
pub(super) struct PoolProbe {
    pub(super) ready: bool,
    pub(super) max_conc: u64,
    pub(super) free_slots: u64,
    #[allow(dead_code)]
    pub(super) active_jobs: u64,
    pub(super) free_writer_slots: Option<u64>,
    pub(super) free_readonly_slots: Option<u64>,
}

pub(super) fn has_free_slots_for(pool: &PoolProbe, is_strict_edit: bool) -> bool {
    if is_strict_edit {
        pool.free_writer_slots.unwrap_or(pool.free_slots) > 0
    } else {
        pool.free_readonly_slots.unwrap_or(pool.free_slots) > 0
    }
}

pub(super) fn parse_pool_probe_json(body: &Value) -> PoolProbe {
    let ready = body.get("ok").and_then(Value::as_bool) == Some(true)
        && body
            .get("pool")
            .and_then(|p| p.get("readyForDispatch"))
            .and_then(Value::as_bool)
            == Some(true);
    let max_conc = body
        .get("pool")
        .and_then(|p| p.get("maxGlobalConcurrency"))
        .and_then(value_as_u64_lossy)
        .unwrap_or(0);
    let in_flight = body
        .get("pool")
        .and_then(|p| p.get("globalInFlight"))
        .and_then(value_as_u64_lossy)
        .unwrap_or(0);
    let active_jobs = body
        .get("activeJobs")
        .and_then(value_as_u64_lossy)
        .unwrap_or(0);
    let effective_in_flight = in_flight.max(active_jobs);
    let free_slots = max_conc.saturating_sub(effective_in_flight);
    let free_writer_slots = body
        .get("healthyFreeWriterIdle")
        .and_then(value_as_u64_lossy)
        .or_else(|| body.get("freeWriterIdle").and_then(value_as_u64_lossy));
    let free_readonly_slots = body.get("freeReadonlyIdle").and_then(value_as_u64_lossy);
    PoolProbe {
        ready,
        max_conc,
        free_slots,
        active_jobs,
        free_writer_slots,
        free_readonly_slots,
    }
}

fn state_file_hash(session_id: &str) -> String {
    let full = sha256_hex(session_id.as_bytes());
    full[..24].to_string()
}

pub(super) fn state_file_path(state_dir: &Path, session_id: &str) -> PathBuf {
    state_dir.join(format!("{}.json", state_file_hash(session_id)))
}

#[cfg(windows)]
fn is_symlink_or_reparse_point(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    meta.file_type().is_symlink() || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
}

#[cfg(not(windows))]
fn is_symlink_or_reparse_point(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink()
}

pub(super) fn load_state(state_dir: &Path, session_id: &str, now_ms: u64) -> SessionState {
    let empty = SessionState {
        updated_at: now_ms,
        ..SessionState::default()
    };
    if session_id.is_empty() {
        return empty;
    }
    let path = state_file_path(state_dir, session_id);
    let Ok(meta) = fs::symlink_metadata(&path) else {
        return empty;
    };
    if is_symlink_or_reparse_point(&meta) || !meta.is_file() || meta.len() > MAX_STATE_FILE_BYTES {
        return empty;
    }
    let Ok(raw) = fs::read_to_string(&path) else {
        return empty;
    };
    let Ok(mut parsed) = serde_json::from_str::<SessionState>(&raw) else {
        return empty;
    };
    if parsed.updated_at > 0 && now_ms.saturating_sub(parsed.updated_at) > STATE_TTL_MS {
        return empty;
    }
    if parsed.pending_job_ids.len() > MAX_PENDING_JOB_IDS {
        let excess = parsed.pending_job_ids.len() - MAX_PENDING_JOB_IDS;
        parsed.pending_job_ids.drain(..excess);
    }
    parsed.updated_at = now_ms;
    parsed
}

pub(super) fn save_state(
    state_dir: &Path,
    session_id: &str,
    state: &SessionState,
    now_ms: u64,
    max_state_files: usize,
) {
    if session_id.is_empty() {
        return;
    }
    if fs::create_dir_all(state_dir).is_err() {
        return;
    }
    let target = state_file_path(state_dir, session_id);
    let mut pending_job_ids = state.pending_job_ids.clone();
    if pending_job_ids.len() > MAX_PENDING_JOB_IDS {
        let excess = pending_job_ids.len() - MAX_PENDING_JOB_IDS;
        pending_job_ids.drain(..excess);
    }
    let payload = SessionState {
        axon_dispatches: state.axon_dispatches,
        subagent_allowed: state.subagent_allowed,
        scout_grace_used: state.scout_grace_used,
        unpolled_async_dispatches: state.unpolled_async_dispatches,
        pending_job_ids,
        last_axon_activity_at: state.last_axon_activity_at,
        stop_nudged: state.stop_nudged,
        updated_at: now_ms,
    };
    let Ok(mut bytes) = serde_json::to_vec(&payload) else {
        return;
    };
    bytes.push(b'\n');

    let persisted = match Builder::new()
        .prefix(".axon-hook-")
        .suffix(".tmp")
        .tempfile_in(state_dir)
    {
        Ok(mut tmp) => {
            if tmp.write_all(&bytes).is_ok() && tmp.flush().is_ok() {
                tmp.persist(&target).is_ok()
            } else {
                false
            }
        }
        Err(_) => false,
    };

    if !persisted {
        // Best-effort fallback if Windows transient sharing prevented atomic rename.
        if let Ok(meta) = fs::symlink_metadata(&target)
            && (is_symlink_or_reparse_point(&meta) || !meta.is_file())
        {
            return;
        }
        let _ = fs::write(&target, &bytes);
    }

    prune_state_dir(state_dir, now_ms, max_state_files);
}

/// Clear completed or unknown job IDs returned by `axon wait` from the active session's hook state.
pub fn record_waited_jobs_from_env(done_job_ids: &[String]) {
    if done_job_ids.is_empty() {
        return;
    }
    let session_id = [
        "ANTIGRAVITY_CONVERSATION_ID",
        "CLAUDE_SESSION_ID",
        "CODEX_SESSION_ID",
    ]
    .into_iter()
    .find_map(|key| {
        env::var(key)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    });
    let Some(session_id) = session_id else {
        return;
    };
    let state_dir = env::var_os("AXON_HOOK_STATE_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(default_state_dir);
    let Some(state_dir) = state_dir else {
        return;
    };
    record_waited_jobs(&state_dir, &session_id, done_job_ids, wall_now_ms());
}

pub(super) fn record_waited_jobs(
    state_dir: &Path,
    session_id: &str,
    done_job_ids: &[String],
    now_ms: u64,
) {
    if session_id.is_empty() || done_job_ids.is_empty() {
        return;
    }
    let mut state = load_state(state_dir, session_id, now_ms);
    state
        .pending_job_ids
        .retain(|id| !done_job_ids.iter().any(|done| done == id));
    state.unpolled_async_dispatches = state
        .unpolled_async_dispatches
        .saturating_sub(done_job_ids.len() as u64);
    state.last_axon_activity_at = now_ms;
    state.stop_nudged = false;
    state.updated_at = now_ms;
    save_state(
        state_dir,
        session_id,
        &state,
        now_ms,
        DEFAULT_MAX_STATE_FILES,
    );
}

fn state_entry_timestamp_ms(path: &Path, meta: &fs::Metadata) -> u64 {
    if meta.len() <= MAX_STATE_FILE_BYTES
        && let Ok(mut file) = File::open(path)
    {
        let mut raw = String::new();
        if file.read_to_string(&mut raw).is_ok()
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
            && let Some(ts) = val.get("updatedAt").and_then(Value::as_u64)
            && ts > 0
        {
            return ts;
        }
    }
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Remove expired (>24h TTL) and excess (> `max_state_files`) JSON state files.
pub fn prune_state_dir(state_dir: &Path, now_ms: u64, max_state_files: usize) {
    let Ok(read_dir) = fs::read_dir(state_dir) else {
        return;
    };
    let mut alive: Vec<(u64, String, PathBuf)> = Vec::new();
    for entry in read_dir.flatten() {
        let name_os = entry.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if !name.ends_with(".json") || name.starts_with(".axon-hook-") {
            continue;
        }
        let full = entry.path();
        let Ok(meta) = fs::symlink_metadata(&full) else {
            continue;
        };
        if is_symlink_or_reparse_point(&meta) || !meta.is_file() {
            continue;
        }
        let ts = state_entry_timestamp_ms(&full, &meta);
        if ts > 0 && now_ms.saturating_sub(ts) > STATE_TTL_MS {
            let _ = fs::remove_file(&full);
        } else {
            alive.push((ts, name.to_string(), full));
        }
    }
    if alive.len() > max_state_files {
        alive.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let excess = alive.len() - max_state_files;
        for (_, _, path) in alive.into_iter().take(excess) {
            let _ = fs::remove_file(path);
        }
    }
}

fn remaining_budget(deadline: Instant) -> Option<Duration> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() { None } else { Some(rem) }
}

pub(super) fn probe_pool(port: u16, timeout_ms: u64) -> Option<PoolProbe> {
    if port == 0 || timeout_ms == 0 {
        return None;
    }
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let timeout = Duration::from_millis(timeout_ms);
    let deadline = Instant::now() + timeout;

    let mut stream = TcpStream::connect_timeout(&addr, timeout).ok()?;
    let req =
        format!("GET /api/status HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");

    let rem = remaining_budget(deadline)?;
    stream.set_write_timeout(Some(rem)).ok()?;
    stream.write_all(req.as_bytes()).ok()?;
    let _ = stream.flush();

    let mut raw = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let mut header_end: Option<usize> = None;
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;

    loop {
        if raw.len() >= MAX_STATUS_BYTES {
            let _ = stream.shutdown(Shutdown::Both);
            return None;
        }
        let rem = remaining_budget(deadline)?;
        stream.set_read_timeout(Some(rem)).ok()?;

        let max_read = (MAX_STATUS_BYTES - raw.len()).min(chunk.len());
        match stream.read(&mut chunk[..max_read]) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&chunk[..n]);
                if header_end.is_none()
                    && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    let end = pos + 4;
                    let headers = std::str::from_utf8(&raw[..pos]).ok()?;
                    let mut lines = headers.split("\r\n");
                    let status_line = lines.next()?;
                    if !is_http_200(status_line) {
                        return None;
                    }
                    for line in lines {
                        if let Some((name, value)) = line.split_once(':') {
                            if name.trim().eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse::<usize>().ok();
                            } else if name.trim().eq_ignore_ascii_case("transfer-encoding")
                                && value.to_ascii_lowercase().contains("chunked")
                            {
                                is_chunked = true;
                            }
                        }
                    }
                    header_end = Some(end);
                }
                if let Some(end) = header_end {
                    let body_so_far = &raw[end..];
                    if let Some(expected) = content_length
                        && body_so_far.len() >= expected
                    {
                        break;
                    }
                    if is_chunked && decode_chunked_body(body_so_far).is_some() {
                        break;
                    }
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }

    let end = header_end?;
    let body_bytes = if is_chunked {
        decode_chunked_body(&raw[end..])?
    } else if let Some(expected) = content_length {
        if raw[end..].len() < expected {
            return None;
        }
        raw[end..end + expected].to_vec()
    } else {
        raw[end..].to_vec()
    };

    let body: Value = serde_json::from_slice(&body_bytes).ok()?;
    Some(parse_pool_probe_json(&body))
}

fn is_http_200(status_line: &str) -> bool {
    let rest = status_line
        .strip_prefix("HTTP/1.1 ")
        .or_else(|| status_line.strip_prefix("HTTP/1.0 "));
    let Some(rest) = rest else {
        return false;
    };
    rest == "200" || rest.starts_with("200 ")
}

fn value_as_u64_lossy(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| {
        v.as_f64()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .map(|f| f as u64)
    })
}

pub(super) fn decode_chunked_body(input: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let rel_crlf = input[pos..].windows(2).position(|w| w == b"\r\n")?;
        let size_line = std::str::from_utf8(&input[pos..pos + rel_crlf]).ok()?;
        let size_hex = size_line.split(';').next()?.trim();
        let size = usize::from_str_radix(size_hex, 16).ok()?;
        pos += rel_crlf + 2;
        if size == 0 {
            if input[pos..].len() < 2 {
                return None;
            }
            return Some(out);
        }
        if input[pos..].len() < size + 2 {
            return None;
        }
        out.extend_from_slice(&input[pos..pos + size]);
        if &input[pos + size..pos + size + 2] != b"\r\n" {
            return None;
        }
        pos += size + 2;
        if out.len() > MAX_STATUS_BYTES {
            return None;
        }
    }
}

pub(super) fn build_subagent_deny_reason(
    host: HookHost,
    pool: &PoolProbe,
    state: &SessionState,
    ratio: u32,
    scout_grace: u32,
    kind: GatedSubagentKind,
) -> String {
    let ratio_note = if state.axon_dispatches > 0 {
        format!(
            "（当前会话已派 Axon {} 单，已放行溢出子代理 {} 次，配比 1:{ratio}）",
            state.axon_dispatches, state.subagent_allowed
        )
    } else if kind == GatedSubagentKind::ReadOnlyScout
        && scout_grace > 0
        && state.scout_grace_used >= u64::from(scout_grace)
    {
        format!(
            "（当前会话尚未向 Axon 派工，开局只读探路豁免已用尽 {}/{scout_grace} 次）",
            state.scout_grace_used
        )
    } else if kind == GatedSubagentKind::GeneralOrWriter && scout_grace > 0 {
        "（当前会话尚未向 Axon 派工；写/通用子代理不享有开局探路豁免）".to_string()
    } else {
        "（当前会话尚未向 Axon 派工）".to_string()
    };

    if host == HookHost::Antigravity {
        format!(
            "[Axon 免费池优先门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位{ratio_note}。请先将独立调研、复核或可拆分的并行修改派给 Axon 以积累真实自举数据：\n\
             call_mcp_tool(ServerName=\"axon-rs_pool\", ToolName=\"axon_dispatch\", Arguments={{ prompt: \"...\", role: \"readonly\"|\"writer\", workspaceKey: \"<repo_root>\", maxCostTier: \"free_pool\", async: true }})（writer 须附 isolation: \"worktree\", keepWorktree: true, ownedFiles: [...]）。\n\
             槽位打满或服务不可用时将自动放行；确需临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    } else {
        format!(
            "[Axon 免费池优先门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位{ratio_note}。请先调用 axon_status / axon_dispatch（maxCostTier=\"free_pool\", async=true, workspaceKey=\"<repo_root>\"；writer 须附 isolation=\"worktree\", keepWorktree=true, ownedFiles=[...]）将独立调研、复核或可拆分修改派给 Axon。槽位打满或服务不可用时自动放行；临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    }
}

pub(super) fn build_strict_deny_reason(host: HookHost, pool: &PoolProbe, detail: &str) -> String {
    if host == HookHost::Antigravity {
        format!(
            "[Axon 严格主控门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位。{detail}请改用 call_mcp_tool(ServerName=\"axon-rs_pool\", ToolName=\"axon_dispatch\", Arguments={{ role: \"writer\", isolation: \"worktree\", keepWorktree: true, ownedFiles: [...], maxCostTier: \"free_pool\", async: true }})，验收后可用 axon_apply_worktree 合入；.local/runs/、.local/scratch/、.local/tmp/ 下的临时验证脚本可直接写入。临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    } else {
        format!(
            "[Axon 严格主控门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位。{detail}请改用 axon_status / axon_dispatch（role=\"writer\", isolation=\"worktree\", keepWorktree=true, ownedFiles=[...], maxCostTier=\"free_pool\", async=true），验收后可用 axon_apply_worktree 合入；.local/runs/、.local/scratch/、.local/tmp/ 下的临时验证脚本可直接写入。临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    }
}

pub(super) fn build_stop_block_reason(
    host: HookHost,
    state: &SessionState,
    tracked_pending: u64,
) -> String {
    let summary = if !state.pending_job_ids.is_empty() {
        let ids = state.pending_job_ids.join(", ");
        format!("当前会话仍有未收口的 Axon 异步任务（{tracked_pending} 个，jobId: {ids}）")
    } else {
        format!("当前会话仍有 {tracked_pending} 个未轮询收口的 Axon 异步派工")
    };

    if host == HookHost::Antigravity {
        format!(
            "[Axon 异步任务未收口提醒] {summary}。请优先以后台命令运行 `axon wait <jobId...>`（默认 --any，任一任务返回即刻唤醒；建议设 WaitMsBeforeAsync=500），或先调用 axon_job_status 查询并收口结果，不要直接结束回合。"
        )
    } else {
        format!(
            "[Axon 异步任务未收口提醒] {summary}。请优先运行 `axon wait <jobId...>` 等待任一任务完成，或调用 axon_job_status 查询并收口结果后再结束回合；若确需直接结束，下一次停止将自动放行。"
        )
    }
}
