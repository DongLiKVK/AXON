//! Pure-Rust loopback HTTP/1.1 server for the standalone Miton daemon.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::Duration;

use axon_pool_transport::PoolError;
use axon_pool_transport::config::{PoolConfig, load_config};
use axon_pool_transport::ledger::{
    DispatchFinish, DispatchStart, LedgerSummary, PoolLedger, SlotHealth,
};
use axon_pool_transport::secrets::SecretStore;
use axon_store::compute::ComputeStore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use uuid::Uuid;

use crate::admin::{
    handle_delete_endpoint, handle_health, handle_list_endpoints, handle_probe_slot,
    handle_slot_ledger, handle_status, handle_upsert_endpoint, handle_usage,
    try_handle_compute_read_route,
};
use crate::gateway::try_handle_gateway_route;
use crate::probe::probe_endpoint;
use crate::{MitonOptions, runtime_meta_path, wall_now_ms};

const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(30);

/// Metadata persisted atomically at `<state_dir>/miton-<port>.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MitonRuntimeMeta {
    pub pid: u32,
    pub host: String,
    pub port: u16,
    pub started_at_ms: u64,
    pub control_token: String,
    pub config_path: String,
    pub db_path: String,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedIdempotentResponse {
    pub(crate) status: u16,
    pub(crate) is_stream: bool,
    pub(crate) body: Vec<u8>,
}

#[derive(Debug)]
pub(crate) struct MitonState {
    pub(crate) port: u16,
    pub(crate) started_at_ms: u64,
    pub(crate) control_token: String,
    pub(crate) auth_token: Option<String>,
    pub(crate) config_path: PathBuf,
    pub(crate) db_path: PathBuf,
    pub(crate) config: RwLock<PoolConfig>,
    pub(crate) secrets: SecretStore,
    pub(crate) ledger: Mutex<PoolLedger>,
    pub(crate) compute: Mutex<ComputeStore>,
    pub(crate) pruned_orphans: AtomicUsize,
    pub(crate) shutdown: Arc<AtomicBool>,
    pub(crate) idempotency_cache: Mutex<HashMap<String, CachedIdempotentResponse>>,
    pub(crate) caller_spend: Mutex<HashMap<String, u64>>,
}

impl MitonState {
    pub(crate) fn config(&self) -> PoolConfig {
        self.config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn pruned_orphan_slots(&self) -> usize {
        self.pruned_orphans.load(Ordering::Acquire)
    }

    pub(crate) fn load_slot_health(&self) -> Result<BTreeMap<String, SlotHealth>, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.load_slot_health()
    }

    pub(crate) fn summary_counts(&self) -> Result<LedgerSummary, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.summary_counts()
    }

    pub(crate) fn record_dispatch_start(&self, entry: &DispatchStart<'_>) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_start(entry)
    }

    pub(crate) fn record_dispatch_finish(
        &self,
        entry: &DispatchFinish<'_>,
    ) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_finish(entry)
    }

    pub(crate) fn record_slot_ok(&self, slot_id: &str, now_ms: u64) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_slot_ok(slot_id, now_ms)
    }

    pub(crate) fn record_slot_failure(
        &self,
        slot_id: &str,
        error_code: &str,
        cooldown_until_ms: u64,
        now_ms: u64,
    ) -> Result<u32, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_slot_failure(slot_id, error_code, cooldown_until_ms, now_ms)
    }

    pub(crate) fn reload_config_and_prune(&self, cfg: PoolConfig) -> usize {
        let active_ids = active_slot_ids(&cfg);
        *self.config.write().unwrap_or_else(|e| e.into_inner()) = cfg;
        let pruned = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            ledger.prune_orphan_slot_health(&active_ids).unwrap_or(0)
        };
        if pruned > 0 {
            self.pruned_orphans.fetch_add(pruned, Ordering::AcqRel);
        }
        pruned
    }

    pub(crate) fn lookup_idempotency(
        &self,
        caller: &str,
        key: &str,
    ) -> Option<CachedIdempotentResponse> {
        let cache = self
            .idempotency_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.get(&format!("{caller}::{key}")).cloned()
    }

    pub(crate) fn store_idempotency(
        &self,
        caller: &str,
        key: &str,
        resp: CachedIdempotentResponse,
    ) {
        let mut cache = self
            .idempotency_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if cache.len() >= 1024 {
            cache.clear();
        }
        cache.insert(format!("{caller}::{key}"), resp);
    }

    pub(crate) fn caller_spend_units(&self, caller: &str) -> u64 {
        let spend = self.caller_spend.lock().unwrap_or_else(|e| e.into_inner());
        spend.get(caller).copied().unwrap_or(0)
    }

    pub(crate) fn record_caller_spend(&self, caller: &str, units: u64) {
        let mut spend = self.caller_spend.lock().unwrap_or_else(|e| e.into_inner());
        let entry = spend.entry(caller.to_string()).or_insert(0);
        *entry = entry.saturating_add(units);
    }
}

/// Handle to a running Miton server (used by tests and foreground CLI).
#[derive(Debug)]
pub struct MitonHandle {
    addr: SocketAddr,
    control_token: String,
    shutdown: Arc<AtomicBool>,
    meta_path: PathBuf,
    thread: Option<thread::JoinHandle<()>>,
}

impl MitonHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    pub fn base_url(&self) -> String {
        let scheme = "http";
        format!("{scheme}://{}:{}", self.addr.ip(), self.addr.port())
    }

    pub fn control_token(&self) -> &str {
        &self.control_token
    }

    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
        let _ = fs::remove_file(&self.meta_path);
    }
}

impl Drop for MitonHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(100));
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
        let _ = fs::remove_file(&self.meta_path);
    }
}

fn validate_loopback_host(host: &str) -> Result<IpAddr, PoolError> {
    let trimmed = host.trim();
    if trimmed.eq_ignore_ascii_case("localhost") {
        return Ok(IpAddr::from([127, 0, 0, 1]));
    }
    let ip: IpAddr = trimmed.parse().map_err(|_| {
        PoolError::InvalidConfig(format!("miton host must be loopback IP, got `{host}`"))
    })?;
    if !ip.is_loopback() {
        return Err(PoolError::InvalidConfig(format!(
            "miton refuses non-loopback bind `{host}`"
        )));
    }
    Ok(ip)
}

fn write_runtime_meta_atomic(path: &Path, meta: &MitonRuntimeMeta) -> Result<(), PoolError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = NamedTempFile::new_in(parent)?;
    let bytes = serde_json::to_vec_pretty(meta)?;
    tmp.write_all(&bytes)?;
    tmp.flush()?;
    tmp.persist(path).map_err(|e| PoolError::Io(e.error))?;
    Ok(())
}

fn active_slot_ids(cfg: &PoolConfig) -> Vec<String> {
    let mut ids: Vec<String> = cfg.endpoints.iter().map(|e| e.id.clone()).collect();
    for acc in &cfg.cli_accounts {
        ids.push(format!("cli:{}", acc.account));
    }
    ids
}

/// Start the standalone Miton HTTP server on a background thread.
pub fn start_miton_server(options: MitonOptions) -> Result<MitonHandle, PoolError> {
    let ip = validate_loopback_host(&options.host)?;
    fs::create_dir_all(&options.state_dir)?;

    let cfg = if options.config_path.is_file() {
        load_config(&options.config_path)?
    } else {
        PoolConfig::default()
    };
    let secrets = SecretStore::load_or_create(options.secrets_path.clone())?;
    let ledger = PoolLedger::open(&options.db_path)?;
    let compute = ComputeStore::open(&options.db_path)
        .map_err(|e| PoolError::InvalidConfig(format!("open miton compute store: {e}")))?;

    // Startup zombie-row cleanup: prune defunct slot_health entries without touching dispatch_log.
    let active_ids = active_slot_ids(&cfg);
    let initial_pruned = ledger.prune_orphan_slot_health(&active_ids).unwrap_or(0);

    let listener = TcpListener::bind(SocketAddr::new(ip, options.port))?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;

    let started_at_ms = wall_now_ms();
    let control_token = Uuid::new_v4().to_string();
    let meta_path = runtime_meta_path(&options.state_dir, addr.port());
    write_runtime_meta_atomic(
        &meta_path,
        &MitonRuntimeMeta {
            pid: std::process::id(),
            host: addr.ip().to_string(),
            port: addr.port(),
            started_at_ms,
            control_token: control_token.clone(),
            config_path: options.config_path.display().to_string(),
            db_path: options.db_path.display().to_string(),
        },
    )?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let state = Arc::new(MitonState {
        port: addr.port(),
        started_at_ms,
        control_token: control_token.clone(),
        auth_token: options.auth_token,
        config_path: options.config_path,
        db_path: options.db_path,
        config: RwLock::new(cfg),
        secrets,
        ledger: Mutex::new(ledger),
        compute: Mutex::new(compute),
        pruned_orphans: AtomicUsize::new(initial_pruned),
        shutdown: Arc::clone(&shutdown),
        idempotency_cache: Mutex::new(HashMap::new()),
        caller_spend: Mutex::new(HashMap::new()),
    });

    if options.probe_on_start {
        let probe_state = Arc::clone(&state);
        thread::spawn(move || {
            run_probe_sweep(&probe_state);
        });
    }

    if options.probe_interval_secs > 0 {
        let probe_state = Arc::clone(&state);
        let interval = Duration::from_secs(options.probe_interval_secs.max(5));
        thread::spawn(move || {
            while !probe_state.shutdown.load(Ordering::Acquire) {
                thread::sleep(interval);
                if probe_state.shutdown.load(Ordering::Acquire) {
                    break;
                }
                run_probe_sweep(&probe_state);
            }
        });
    }

    let server_state = Arc::clone(&state);
    let thread = thread::spawn(move || {
        while !server_state.shutdown.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _peer)) => {
                    let conn_state = Arc::clone(&server_state);
                    thread::spawn(move || {
                        handle_connection(stream, conn_state);
                    });
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(15));
                }
                Err(_) => {
                    thread::sleep(Duration::from_millis(25));
                }
            }
        }
    });

    Ok(MitonHandle {
        addr,
        control_token,
        shutdown,
        meta_path,
        thread: Some(thread),
    })
}

/// Run Miton in the foreground until `/shutdown` is received.
pub fn serve_miton(options: MitonOptions) -> Result<(), PoolError> {
    let mut handle = start_miton_server(options)?;
    if let Some(t) = handle.thread.take() {
        let _ = t.join();
    }
    let _ = fs::remove_file(&handle.meta_path);
    Ok(())
}

fn run_probe_sweep(state: &MitonState) {
    let cfg = state.config();
    for ep in cfg.endpoints.iter().filter(|e| e.enabled) {
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        let ledger = state.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let _ = probe_endpoint(ep, &state.secrets, &ledger, ep.timeout_ms.min(5_000));
    }
}

struct HttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn handle_connection(mut stream: TcpStream, state: Arc<MitonState>) {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_nodelay(true);

    let req = match read_http_request(&mut stream) {
        Ok(Some(r)) => r,
        Ok(None) => return,
        Err(msg) => {
            send_json_response(
                &mut stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": msg}),
            );
            return;
        }
    };

    let route_path = req.path.split('?').next().unwrap_or(&req.path);

    if try_handle_gateway_route(
        &req.method,
        route_path,
        &req.headers,
        &req.body,
        &mut stream,
        &state,
    ) {
        return;
    }

    if try_handle_compute_read_route(&req.method, route_path, &mut stream, &state) {
        return;
    }

    match (req.method.as_str(), route_path) {
        ("GET", "/health") => handle_health(&mut stream, &state),
        ("GET", "/api/status") => handle_status(&mut stream, &state),
        ("GET", "/api/endpoints") => handle_list_endpoints(&mut stream, &state),
        ("POST", "/api/endpoints") => {
            handle_upsert_endpoint(&req.headers, &req.body, &mut stream, &state)
        }
        ("DELETE", p) if p.starts_with("/api/endpoints/") => {
            handle_delete_endpoint(&req.headers, p, &mut stream, &state)
        }
        ("POST", p) if p.starts_with("/api/slots/") && p.ends_with("/probe") => {
            handle_probe_slot(p, &mut stream, &state)
        }
        ("GET", p) if p.starts_with("/api/slots/") && p.ends_with("/ledger") => {
            handle_slot_ledger(p, &mut stream, &state)
        }
        ("GET", "/api/usage") => handle_usage(&mut stream, &state),
        ("POST", "/shutdown") => {
            if !check_bearer_header(&req.headers, &state.control_token) {
                send_json_response(
                    &mut stream,
                    401,
                    "Unauthorized",
                    &json!({"ok": false, "error": "invalid control token"}),
                );
                return;
            }
            send_json_response(
                &mut stream,
                200,
                "OK",
                &json!({"ok": true, "shuttingDown": true}),
            );
            state.shutdown.store(true, Ordering::Release);
        }
        _ => {
            send_json_response(
                &mut stream,
                404,
                "Not Found",
                &json!({"ok": false, "error": format!("route not found: {} {route_path}", req.method)}),
            );
        }
    }
}

fn read_http_request(stream: &mut TcpStream) -> Result<Option<HttpRequest>, String> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > MAX_HEADER_BYTES {
            return Err("HTTP headers exceed maximum size".to_string());
        }
        match stream.read(&mut tmp) {
            Ok(0) => return Ok(None),
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(err)
                if err.kind() == ErrorKind::WouldBlock || err.kind() == ErrorKind::TimedOut =>
            {
                return Ok(None);
            }
            Err(err) => return Err(format!("read error: {err}")),
        }
    };

    let head = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = head.lines();
    let req_line = lines
        .next()
        .ok_or_else(|| "empty HTTP request".to_string())?;
    let mut parts = req_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| "missing HTTP method".to_string())?
        .to_string();
    let path = parts
        .next()
        .ok_or_else(|| "missing HTTP path".to_string())?
        .to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let content_len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if content_len > MAX_BODY_BYTES {
        return Err("HTTP body exceeds maximum size".to_string());
    }

    let mut body = buf[header_end + 4..].to_vec();
    while body.len() < content_len {
        let remaining = content_len - body.len();
        let to_read = remaining.min(tmp.len());
        match stream.read(&mut tmp[..to_read]) {
            Ok(0) => break,
            Ok(n) => body.extend_from_slice(&tmp[..n]),
            Err(err) => return Err(format!("body read error: {err}")),
        }
    }
    body.truncate(content_len);

    Ok(Some(HttpRequest {
        method,
        path,
        headers,
        body,
    }))
}

pub(crate) fn check_bearer_header(headers: &HashMap<String, String>, expected: &str) -> bool {
    let Some(raw) = headers.get("authorization") else {
        return false;
    };
    let Some(tok) = raw
        .strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))
    else {
        return false;
    };
    tok.trim() == expected
}

pub(crate) fn send_json_response(stream: &mut TcpStream, status: u16, reason: &str, body: &Value) {
    send_json_response_with_headers(stream, status, reason, "", body);
}

pub(crate) fn send_json_response_with_headers(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &str,
    body: &Value,
) {
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    send_raw_response(
        stream,
        status,
        reason,
        "application/json; charset=utf-8",
        extra_headers,
        &bytes,
    );
}

pub(crate) fn send_raw_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    extra_headers: &str,
    body: &[u8],
) {
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Write);
}
