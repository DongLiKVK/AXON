//! Loopback-only pure-std HTTP/1.1 Mock Compute Provider backed by `ComputeOrchestrator`.
//! Exposes `/v1/compute/*` and simulated `/cluster/*` endpoints without real power actions.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axon_core::compute::{
    CallerSystem, CapabilitySpec, ComputeError, ComputeJobState, ComputePriority, ComputeRequest,
    DataScope, ResourceSpec, SchedulingMode, SchedulingSpec, WorkloadKind,
};
use axon_pool::compute::simulator::{
    SIMULATION_DISCLAIMER, SimulationConfig, run_baseline_comparison, run_simulation,
    seed_orchestrator_topology,
};
use axon_pool::compute::{CallerAuthContext, ComputeOrchestrator, OrchestratorConfig, SubmitJobOutcome};
use axon_pool::wall_now_ms;
use axon_store::compute::{ComputeStore, GpuHeartbeat, NodeHeartbeat};
use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::TempDir;
use uuid::Uuid;

use crate::compute_cmd::{non_contiguous_vram_note, validate_node_count};

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 1024 * 1024;
const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_HISTORY_WINDOW_MS: u64 = 3_600_000;
const DEFAULT_LEASE_EXTEND_MS: u64 = 60_000;

/// Configuration for the loopback Mock Compute Provider.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MockServerConfig {
    pub ip: IpAddr,
    pub port: u16,
    pub nodes: usize,
    pub seed: u64,
}

#[derive(Debug)]
struct MockComputeState {
    _tempdir: TempDir,
    orch: ComputeOrchestrator,
    mirror_store: Mutex<ComputeStore>,
    power_log: Mutex<Vec<Value>>,
    nodes: usize,
    seed: u64,
}

impl MockComputeState {
    fn new(nodes: usize, seed: u64) -> Result<Self, String> {
        let tempdir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
        let db_path = tempdir.path().join("aecp_mock.sqlite3");
        let store = ComputeStore::open(&db_path).map_err(|e| e.to_string())?;
        let orch = ComputeOrchestrator::new(store, OrchestratorConfig::default());
        let topo = seed_orchestrator_topology(&orch, nodes).map_err(|e| e.to_string())?;
        let now = wall_now_ms();
        for (n, g, _) in &topo {
            let nhb = NodeHeartbeat {
                node_id: n.node_id.clone(), timestamp_ms: now, cpu_usage_pct: n.cpu_usage_pct,
                memory_available_mib: Some(n.memory_available_mib),
                network_status: Some(n.network_status.clone()), worker_version: n.worker_version.clone(),
            };
            let ghb = GpuHeartbeat {
                gpu_uuid: g.gpu_uuid.clone(), timestamp_ms: now,
                vram_used_mib: Some(g.vram_used_mib), vram_available_mib: Some(g.vram_available_mib),
                gpu_utilization_pct: g.gpu_utilization_pct, memory_utilization_pct: g.memory_utilization_pct,
                temperature_celsius: g.temperature_celsius, power_draw_watts: g.power_draw_watts,
                power_limit_watts: g.power_limit_watts, loaded_models: Some(g.loaded_models.clone()),
                active_workloads: Some(g.active_workloads.clone()), health_score: Some(g.health_score),
            };
            orch.record_heartbeat(&nhb, &[ghb]).map_err(|e| e.to_string())?;
        }
        let mirror_store = ComputeStore::open(&db_path).map_err(|e| e.to_string())?;
        Ok(Self { _tempdir: tempdir, orch, mirror_store: Mutex::new(mirror_store), power_log: Mutex::new(Vec::new()), nodes, seed })
    }

    fn lock_store(&self) -> Result<std::sync::MutexGuard<'_, ComputeStore>, ComputeError> {
        self.mirror_store.lock().map_err(|_| ComputeError::Internal { message: "mock store mutex poisoned".into() })
    }
}

#[derive(Debug)]
struct HttpRequest { method: String, path: String, query: HashMap<String, String>, body: Vec<u8> }

#[derive(Debug)]
struct HttpResponse { status: u16, body: String }

fn redact_msg(raw: &str) -> String {
    let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(raw);
    redacted
}

impl HttpResponse {
    fn json(status: u16, value: &impl serde::Serialize) -> Self {
        let body = serde_json::to_string(value).unwrap_or_else(|_| r#"{"ok":false,"code":"serialize_error"}"#.into());
        Self { status, body }
    }
    fn error(status: u16, code: &str, msg: impl Into<String>) -> Self {
        let msg = msg.into();
        Self::json(status, &json!({ "ok": false, "simulated": true, "code": code, "error": redact_msg(&msg), "http_status": status }))
    }
    fn compute_error(err: &ComputeError) -> Self {
        let r = err.to_error_response();
        Self::json(r.http_status, &json!({ "ok": false, "simulated": true, "code": r.code, "error": redact_msg(&r.error), "http_status": r.http_status }))
    }
}

#[derive(Debug, Default, Deserialize)]
struct IncomingComputeRequest {
    request_id: Option<String>, project_id: Option<String>, caller: Option<CallerSystem>,
    workload_type: Option<WorkloadKind>, priority: Option<ComputePriority>,
    resources: Option<IncomingResourceSpec>, capabilities: Option<IncomingCapabilitySpec>,
    scheduling: Option<IncomingSchedulingSpec>, data_scope: Option<IncomingDataScope>,
    idempotency_key: Option<String>, model_id: Option<String>,
    checkpoint_interval_secs: Option<u64>, kernel_run_id: Option<String>,
    work_id: Option<String>, attempt_id: Option<String>, input_version: Option<String>, model_version: Option<String>, chunk_range: Option<String>, input_digest: Option<String>, parent_job_id: Option<String>, checkpoint_ref: Option<String>, chunk_digests: Option<std::collections::BTreeMap<String, String>>, batch_digest_algo: Option<String>, target_store: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct IncomingResourceSpec {
    min_vram_mib: Option<u64>, preferred_vram_mib: Option<u64>, gpu_count: Option<u32>,
    cpu_cores: Option<u32>, memory_mib: Option<u64>, storage_mib: Option<u64>,
    exclusive_gpu: Option<bool>, allow_cpu_fallback: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
struct IncomingCapabilitySpec {
    required_precision: Option<Vec<String>>, required_backends: Option<Vec<String>>,
    required_tags: Option<Vec<String>>, required_capabilities: Option<Vec<String>>,
    min_compute_capability: Option<String>, require_checkpoint_support: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
struct IncomingSchedulingSpec {
    mode_override: Option<SchedulingMode>, preferred_node_id: Option<String>,
    allowed_node_ids: Option<Vec<String>>, excluded_node_ids: Option<Vec<String>>,
    allow_preemption: Option<bool>, preemptible: Option<bool>,
    allow_wake_advisory: Option<bool>, max_wait_ms: Option<u64>,
    ttl_ms: Option<u64>, grace_period_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
struct IncomingDataScope {
    classification: Option<String>, allow_remote_node: Option<bool>,
    allowed_zones: Option<Vec<String>>, content_ref_ids: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct LeaseFencePayload { generation: u64, fencing_token: u64, extend_ttl_ms: Option<u64>, reason: Option<String> }

#[derive(Debug, Default, Deserialize)]
struct SimulatePayload { nodes: Option<usize>, seed: Option<u64>, #[serde(default)] compare_baselines: bool }

#[derive(Debug, Default, Deserialize)]
struct PowerActionPayload { node_id: Option<String>, reason: Option<String> }

fn format_listen_url(addr: SocketAddr) -> String {
    match addr.ip() {
        IpAddr::V4(v4) => format!("http://{v4}:{}", addr.port()),
        IpAddr::V6(v6) => format!("http://[{v6}]:{}", addr.port()),
    }
}

/// Binds the loopback TCP listener, emits the JSON readiness line on stdout, and serves requests.
pub(crate) fn serve_mock_server(cfg: MockServerConfig) -> Result<(), String> {
    if !cfg.ip.is_loopback() { return Err(format!("refusing non-loopback bind address {}", cfg.ip)); }
    let nodes = validate_node_count(cfg.nodes)?;
    let state = Arc::new(MockComputeState::new(nodes, cfg.seed)?);
    let listener = TcpListener::bind(SocketAddr::new(cfg.ip, cfg.port))
        .map_err(|e| format!("bind {}:{} failed: {e}", cfg.ip, cfg.port))?;
    let local_addr = listener.local_addr().map_err(|e| format!("local_addr failed: {e}"))?;
    println!("{}", json!({ "ok": true, "listening": format_listen_url(local_addr), "nodes": nodes, "simulated": true }));
    let _ = std::io::stdout().flush();
    for incoming in listener.incoming() {
        let Ok(stream) = incoming else { continue };
        let st = Arc::clone(&state);
        thread::spawn(move || handle_connection(stream, &st));
    }
    Ok(())
}

fn handle_connection(mut stream: TcpStream, state: &MockComputeState) {
    let _ = stream.set_read_timeout(Some(SOCKET_TIMEOUT));
    let _ = stream.set_write_timeout(Some(SOCKET_TIMEOUT));
    let resp = match read_http_request(&mut stream) {
        Ok(req) => route_request(state, &req),
        Err((status, code, msg)) => HttpResponse::error(status, code, msg),
    };
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        resp.status, status_reason(resp.status), resp.body.len()
    );
    let _ = stream.write_all(head.as_bytes()).and_then(|()| stream.write_all(resp.body.as_bytes())).and_then(|()| stream.flush());
}

fn read_http_request(stream: &mut TcpStream) -> Result<HttpRequest, (u16, &'static str, String)> {
    let (mut buf, mut tmp) = (Vec::with_capacity(4096), [0u8; 4096]);
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") { break pos; }
        if buf.len() > MAX_HEADER_BYTES { return Err((431, "headers_too_large", "HTTP headers exceed limit".into())); }
        let n = stream.read(&mut tmp).map_err(|e| (400, "read_error", format!("failed reading request: {e}")))?;
        if n == 0 { return Err((400, "empty_request", "connection closed before headers".into())); }
        buf.extend_from_slice(&tmp[..n]);
    };
    let header_text = std::str::from_utf8(&buf[..header_end]).map_err(|_| (400, "invalid_utf8", "headers not UTF-8".into()))?;
    let mut lines = header_text.split("\r\n");
    let mut parts = lines.next().ok_or((400, "bad_request_line", "missing request line".into()))?.split_whitespace();
    let method = parts.next().ok_or((400, "bad_method", "missing method".into()))?.to_ascii_uppercase();
    let target = parts.next().ok_or((400, "bad_target", "missing target".into()))?;
    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let query: HashMap<String, String> = raw_query.split('&').filter(|s| !s.is_empty()).map(|p| {
        let (k, v) = p.split_once('=').unwrap_or((p, ""));
        (k.to_string(), v.to_string())
    }).collect();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') && k.trim().eq_ignore_ascii_case("content-length") {
            content_length = v.trim().parse::<usize>().map_err(|_| (400, "bad_content_length", "invalid Content-Length".into()))?;
        }
    }
    if content_length > MAX_BODY_BYTES { return Err((413, "payload_too_large", "body exceeds 1 MiB".into())); }
    let mut body = buf[header_end + 4..].to_vec();
    while body.len() < content_length {
        let need = (content_length - body.len()).min(tmp.len());
        let n = stream.read(&mut tmp[..need]).map_err(|e| (400, "read_body_error", format!("read body: {e}")))?;
        if n == 0 { return Err((400, "truncated_body", "connection closed mid-body".into())); }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);
    Ok(HttpRequest { method, path: path.to_string(), query, body })
}

const fn status_reason(code: u16) -> &'static str {
    match code {
        200 => "OK", 201 => "Created", 202 => "Accepted", 400 => "Bad Request",
        402 => "Payment Required", 403 => "Forbidden", 404 => "Not Found",
        409 => "Conflict", 410 => "Gone", 413 => "Payload Too Large",
        422 => "Unprocessable Entity", 431 => "Request Header Fields Too Large",
        507 => "Insufficient Storage", _ => "Internal Server Error",
    }
}

fn route_request(state: &MockComputeState, req: &HttpRequest) -> HttpResponse {
    let now = wall_now_ms();
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/v1/compute/health") => handle_health(state, now),
        ("GET", "/v1/compute/overview") => handle_overview(state, now),
        ("GET", "/v1/compute/resources") => handle_resources(state, now),
        ("GET", "/v1/compute/nodes") => handle_nodes(state),
        ("GET", "/v1/compute/gpus") => handle_gpus(state),
        ("GET", "/v1/compute/models") => handle_models(state),
        ("GET", "/v1/compute/capabilities") => handle_capabilities(state),
        ("GET", "/v1/compute/leases") => handle_list_leases(state, &req.query),
        ("GET", "/v1/compute/queue") => handle_queue(state, now),
        ("GET", "/v1/compute/history") => handle_history(state, &req.query, now),
        ("GET", "/v1/compute/policy") => handle_policy(state),
        ("GET", "/v1/compute/advisories/power") => handle_power_advisories(state, now),
        ("GET", "/v1/compute/metrics") => handle_metrics(state, now),
        ("POST", "/v1/compute/preview") => handle_preview(state, &req.body, now),
        ("POST", "/v1/compute/leases") => handle_acquire_lease(state, &req.body, now),
        ("POST", "/v1/compute/jobs") => handle_submit_job(state, &req.body, now),
        ("POST", "/v1/compute/simulate") => handle_simulate(state, &req.body),
        ("GET", "/cluster/status") => handle_cluster_status(state),
        ("POST", "/cluster/wake") => handle_power_action(state, "wake", &req.body, now),
        ("POST", "/cluster/poweroff") => handle_power_action(state, "poweroff", &req.body, now),
        ("POST", "/cluster/reboot") => handle_power_action(state, "reboot", &req.body, now),
        _ => route_dynamic(state, req, now),
    }
}

fn route_dynamic(state: &MockComputeState, req: &HttpRequest, now: u64) -> HttpResponse {
    if let Some(rest) = req.path.strip_prefix("/v1/compute/leases/") && req.method == "POST" {
        if let Some(id) = rest.strip_suffix("/renew") { return handle_lease_renew(state, id, &req.body, now, false); }
        if let Some(id) = rest.strip_suffix("/heartbeat") { return handle_lease_renew(state, id, &req.body, now, true); }
        if let Some(id) = rest.strip_suffix("/release") { return handle_lease_release(state, id, &req.body, now); }
    }
    if let Some(rest) = req.path.strip_prefix("/v1/compute/jobs/") {
        if let Some(id) = rest.strip_suffix("/cancel") && req.method == "POST" { return handle_job_cancel(state, id, now); }
        if !rest.contains('/') && req.method == "GET" { return handle_get_job(state, rest); }
    }
    HttpResponse::error(404, "not_found", format!("unknown route {} {}", req.method, req.path))
}

fn parse_json<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, HttpResponse> {
    let slice = if body.is_empty() { b"{}".as_slice() } else { body };
    serde_json::from_slice(slice).map_err(|e| HttpResponse::error(400, "invalid_json", format!("malformed JSON: {e}")))
}

fn parse_compute_request(body: &[u8]) -> Result<(ComputeRequest, CallerAuthContext), HttpResponse> {
    let inc: IncomingComputeRequest = parse_json(body)?;
    let (r, rd) = (inc.resources.unwrap_or_default(), ResourceSpec::default());
    let (c, cd) = (inc.capabilities.unwrap_or_default(), CapabilitySpec::default());
    let (s, sd) = (inc.scheduling.unwrap_or_default(), SchedulingSpec::default());
    let (d, dd) = (inc.data_scope.unwrap_or_default(), DataScope::default());
    let req = ComputeRequest {
        request_id: inc.request_id.filter(|v| !v.trim().is_empty()).unwrap_or_else(|| format!("mock-req-{}", &Uuid::new_v4().simple().to_string()[..12])),
        project_id: inc.project_id.unwrap_or_else(|| "mock-project".into()),
        caller: inc.caller.unwrap_or(CallerSystem::Sms),
        workload_type: inc.workload_type.unwrap_or(WorkloadKind::LlmInference),
        priority: inc.priority.unwrap_or(ComputePriority::P2),
        resources: ResourceSpec {
            min_vram_mib: r.min_vram_mib.unwrap_or(rd.min_vram_mib), preferred_vram_mib: r.preferred_vram_mib,
            gpu_count: r.gpu_count.unwrap_or(rd.gpu_count), cpu_cores: r.cpu_cores.unwrap_or(rd.cpu_cores),
            memory_mib: r.memory_mib.unwrap_or(rd.memory_mib), storage_mib: r.storage_mib.unwrap_or(rd.storage_mib),
            exclusive_gpu: r.exclusive_gpu.unwrap_or(rd.exclusive_gpu), allow_cpu_fallback: r.allow_cpu_fallback.unwrap_or(rd.allow_cpu_fallback),
        },
        capabilities: CapabilitySpec {
            required_precision: c.required_precision.unwrap_or(cd.required_precision),
            required_backends: c.required_backends.unwrap_or(cd.required_backends),
            required_tags: c.required_tags.unwrap_or(cd.required_tags),
            required_capabilities: c.required_capabilities.unwrap_or(cd.required_capabilities),
            min_compute_capability: c.min_compute_capability.or(cd.min_compute_capability),
            require_checkpoint_support: c.require_checkpoint_support.unwrap_or(cd.require_checkpoint_support),
        },
        scheduling: SchedulingSpec {
            mode_override: s.mode_override.or(sd.mode_override), preferred_node_id: s.preferred_node_id.or(sd.preferred_node_id),
            allowed_node_ids: s.allowed_node_ids.unwrap_or(sd.allowed_node_ids), excluded_node_ids: s.excluded_node_ids.unwrap_or(sd.excluded_node_ids),
            allow_preemption: s.allow_preemption.unwrap_or(sd.allow_preemption), preemptible: s.preemptible.unwrap_or(sd.preemptible),
            allow_wake_advisory: s.allow_wake_advisory.unwrap_or(sd.allow_wake_advisory), max_wait_ms: s.max_wait_ms.or(sd.max_wait_ms),
            ttl_ms: s.ttl_ms.unwrap_or(sd.ttl_ms), grace_period_ms: s.grace_period_ms.unwrap_or(sd.grace_period_ms),
        },
        data_scope: DataScope {
            classification: d.classification.unwrap_or(dd.classification),
            allow_remote_node: d.allow_remote_node.unwrap_or(dd.allow_remote_node),
            allowed_zones: d.allowed_zones.unwrap_or(dd.allowed_zones),
            content_ref_ids: d.content_ref_ids.unwrap_or(dd.content_ref_ids),
        },
        idempotency_key: inc.idempotency_key, model_id: inc.model_id,
        checkpoint_interval_secs: inc.checkpoint_interval_secs, kernel_run_id: inc.kernel_run_id,
        work_id: inc.work_id, attempt_id: inc.attempt_id, input_version: inc.input_version, model_version: inc.model_version, chunk_range: inc.chunk_range, input_digest: inc.input_digest, parent_job_id: inc.parent_job_id, checkpoint_ref: inc.checkpoint_ref, chunk_digests: inc.chunk_digests, batch_digest_algo: inc.batch_digest_algo, target_store: inc.target_store,
    };
    let auth = CallerAuthContext::default_for(req.caller, &req.project_id);
    Ok((req, auth))
}

fn handle_health(state: &MockComputeState, now: u64) -> HttpResponse {
    match state.orch.health(now) {
        Ok(h) => HttpResponse::json(200, &json!({
            "ok": h.ok, "simulated": true, "mock_server": true, "nodes": state.nodes,
            "non_contiguous_vram_note": non_contiguous_vram_note(state.nodes),
            "stale_node_ids": h.stale_node_ids, "quarantined_gpu_uuids": h.quarantined_gpu_uuids,
            "unacked_expired_lease_ids": h.unacked_expired_lease_ids,
            "vram_mismatches": h.vram_mismatches, "active_model_downloads": h.active_model_downloads,
        })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_overview(state: &MockComputeState, now: u64) -> HttpResponse {
    match state.orch.overview(now) {
        Ok(o) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "overview": o, "non_contiguous_vram_note": non_contiguous_vram_note(state.nodes) })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_resources(state: &MockComputeState, now: u64) -> HttpResponse {
    let o = match state.orch.overview(now) { Ok(v) => v, Err(e) => return HttpResponse::compute_error(&e) };
    let (nodes, gpus) = match state.lock_store().and_then(|s| Ok((s.list_nodes()?, s.list_gpus()?))) {
        Ok(p) => p, Err(e) => return HttpResponse::compute_error(&e),
    };
    HttpResponse::json(200, &json!({
        "ok": true, "simulated": true,
        "max_single_gpu_vram_mib": o.max_single_gpu_vram_mib,
        "total_non_contiguous_vram_mib": o.total_non_contiguous_vram_mib,
        "non_contiguous_vram_note": non_contiguous_vram_note(state.nodes),
        "cpu_pool": o.cpu_pool, "nodes": nodes, "gpus": gpus,
    }))
}

fn handle_nodes(state: &MockComputeState) -> HttpResponse {
    match state.lock_store().and_then(|s| s.list_nodes()) {
        Ok(nodes) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "nodes": nodes })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_gpus(state: &MockComputeState) -> HttpResponse {
    match state.lock_store().and_then(|s| s.list_gpus()) {
        Ok(gpus) => HttpResponse::json(200, &json!({
            "ok": true, "simulated": true,
            "max_single_gpu_vram_mib": gpus.iter().map(|g| g.vram_total_mib).max().unwrap_or(0),
            "total_non_contiguous_vram_mib": gpus.iter().fold(0_u64, |a, g| a.saturating_add(g.vram_total_mib)),
            "non_contiguous_vram_note": non_contiguous_vram_note(state.nodes), "gpus": gpus,
        })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_models(state: &MockComputeState) -> HttpResponse {
    match state.lock_store().and_then(|s| s.list_models()) {
        Ok(models) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "models": models })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_capabilities(state: &MockComputeState) -> HttpResponse {
    let modes: Vec<&str> = SchedulingMode::ALL.iter().map(|m| m.as_str()).collect();
    let priorities: Vec<&str> = ComputePriority::ALL.iter().map(|p| p.as_str()).collect();
    HttpResponse::json(200, &json!({
        "ok": true, "simulated": true, "protocol_version": "aecp-v1.0",
        "max_single_gpu_vram_mib": 8_192, "total_non_contiguous_vram_mib": (state.nodes as u64) * 8_192,
        "non_contiguous_vram_note": non_contiguous_vram_note(state.nodes),
        "scheduling_modes": modes, "supported_priorities": priorities,
        "supported_callers": ["synoe", "sms", "scm", "axon_internal"], "real_power_control": false,
    }))
}

fn handle_list_leases(state: &MockComputeState, query: &HashMap<String, String>) -> HttpResponse {
    let state_filter = query.get("state").and_then(|s| serde_json::from_value(json!(s.to_ascii_uppercase())).ok());
    let node_filter = query.get("node_id").map(String::as_str);
    match state.lock_store().and_then(|s| s.list_leases(state_filter, node_filter)) {
        Ok(leases) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "count": leases.len(), "leases": leases })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_queue(state: &MockComputeState, now: u64) -> HttpResponse {
    match state.orch.queue(now) {
        Ok(queue) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "count": queue.len(), "queue": queue })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_history(state: &MockComputeState, query: &HashMap<String, String>, now: u64) -> HttpResponse {
    let window_ms = query.get("window_ms").and_then(|v| v.parse::<u64>().ok()).unwrap_or(DEFAULT_HISTORY_WINDOW_MS);
    match state.orch.history(window_ms, now) {
        Ok(history) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "history": history })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_policy(state: &MockComputeState) -> HttpResponse {
    match state.orch.get_policy() {
        Ok(policy) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "policy": policy })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_power_advisories(state: &MockComputeState, now: u64) -> HttpResponse {
    match state.orch.power_advisories(now) {
        Ok(adv) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "recommended_only": true, "advisories": adv })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_metrics(state: &MockComputeState, now: u64) -> HttpResponse {
    let o = match state.orch.overview(now) { Ok(v) => v, Err(e) => return HttpResponse::compute_error(&e) };
    let h = match state.orch.health(now) { Ok(v) => v, Err(e) => return HttpResponse::compute_error(&e) };
    let power_events = state.power_log.lock().map(|l| l.len()).unwrap_or(0);
    HttpResponse::json(200, &json!({
        "ok": true, "simulated": true, "total_nodes": o.total_nodes, "online_nodes": o.online_nodes,
        "total_gpus": o.total_gpus, "idle_gpus": o.idle_gpus, "busy_gpus": o.busy_gpus,
        "quarantined_gpus": o.quarantined_gpus, "active_leases": o.active_leases,
        "queued_jobs": o.queued_jobs, "running_jobs": o.running_jobs,
        "stale_nodes": h.stale_node_ids.len(), "vram_mismatches": h.vram_mismatches.len(),
        "simulated_power_actions_logged": power_events,
    }))
}

fn merge_ok_simulated(status: u16, payload: &impl serde::Serialize) -> HttpResponse {
    let mut val = serde_json::to_value(payload).unwrap_or_else(|_| json!({}));
    if let Some(obj) = val.as_object_mut() {
        obj.insert("ok".into(), json!(true));
        obj.insert("simulated".into(), json!(true));
    }
    HttpResponse::json(status, &val)
}

fn handle_preview(state: &MockComputeState, body: &[u8], now: u64) -> HttpResponse {
    let (req, auth) = match parse_compute_request(body) { Ok(p) => p, Err(r) => return r };
    match state.orch.preview(&req, &auth, now) {
        Ok(preview) => merge_ok_simulated(200, &preview),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_acquire_lease(state: &MockComputeState, body: &[u8], now: u64) -> HttpResponse {
    let (req, auth) = match parse_compute_request(body) { Ok(p) => p, Err(r) => return r };
    match state.orch.acquire_lease_for_request(&req, &auth, now) {
        Ok(lease) => HttpResponse::json(201, &json!({ "ok": true, "simulated": true, "lease": lease })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_lease_renew(state: &MockComputeState, lease_id: &str, body: &[u8], now: u64, is_hb: bool) -> HttpResponse {
    let p: LeaseFencePayload = match parse_json(body) { Ok(v) => v, Err(r) => return r };
    let extend = p.extend_ttl_ms.unwrap_or(if is_hb { 0 } else { DEFAULT_LEASE_EXTEND_MS });
    match state.orch.renew_lease(lease_id, p.generation, p.fencing_token, extend, now) {
        Ok(lease) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "heartbeat": is_hb, "lease": lease })),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_lease_release(state: &MockComputeState, lease_id: &str, body: &[u8], now: u64) -> HttpResponse {
    let p: LeaseFencePayload = match parse_json(body) { Ok(v) => v, Err(r) => return r };
    match state.orch.ack_release(lease_id, p.generation, p.fencing_token, p.reason.as_deref().unwrap_or("api_release"), now) {
        Ok(lease) => { let _ = state.orch.dispatch_next_queued(now); HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "lease": lease })) }
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_submit_job(state: &MockComputeState, body: &[u8], now: u64) -> HttpResponse {
    let (req, auth) = match parse_compute_request(body) { Ok(p) => p, Err(r) => return r };
    match state.orch.submit_job(&req, &auth, now) {
        Ok(out) => {
            let status = if matches!(out, SubmitJobOutcome::Dispatched { .. }) { 201 } else { 202 };
            merge_ok_simulated(status, &out)
        }
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_get_job(state: &MockComputeState, job_id: &str) -> HttpResponse {
    match state.lock_store().and_then(|s| s.get_job(job_id)) {
        Ok(Some(job)) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "job": job })),
        Ok(None) => HttpResponse::error(404, "job_not_found", format!("job not found: {job_id}")),
        Err(e) => HttpResponse::compute_error(&e),
    }
}

fn handle_job_cancel(state: &MockComputeState, job_id: &str, now: u64) -> HttpResponse {
    let (job, maybe_lease) = match state.lock_store().and_then(|s| {
        let j = s.get_job(job_id)?;
        let l = match j.as_ref().and_then(|r| r.lease_id.as_deref()) { Some(lid) => s.get_lease(lid)?, None => None };
        Ok((j, l))
    }) { Ok(p) => p, Err(e) => return HttpResponse::compute_error(&e) };
    let Some(job) = job else { return HttpResponse::error(404, "job_not_found", format!("job not found: {job_id}")); };
    if job.state.is_terminal() {
        return HttpResponse::compute_error(&ComputeError::InvalidStateTransition {
            entity_kind: "job".into(), entity_id: job_id.into(),
            from: job.state.to_string(), to: ComputeJobState::Cancelled.to_string(),
            reason: "cannot cancel terminal job".into(),
        });
    }
    let mut released_lease_id = None;
    if let Some(lease) = maybe_lease && !lease.worker_release_acked {
        match state.orch.ack_release(&lease.lease_id, lease.generation, lease.fencing_token, "job_cancelled", now) {
            Ok(rel) => released_lease_id = Some(rel.lease_id),
            Err(e) => return HttpResponse::compute_error(&e),
        }
    }
    let updated = match state.lock_store().and_then(|mut s| s.transition_job_state(job_id, ComputeJobState::Cancelled, now, "cancelled_via_mock_http", "mock_http")) {
        Ok(j) => j, Err(e) => return HttpResponse::compute_error(&e),
    };
    let _ = state.orch.dispatch_next_queued(now);
    HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "job": updated, "released_lease_id": released_lease_id }))
}

fn handle_simulate(state: &MockComputeState, body: &[u8]) -> HttpResponse {
    let p: SimulatePayload = match parse_json(body) { Ok(v) => v, Err(r) => return r };
    let nodes = match validate_node_count(p.nodes.unwrap_or(state.nodes)) {
        Ok(n) => n, Err(msg) => return HttpResponse::error(400, "invalid_request", msg),
    };
    let (seed, note) = (p.seed.unwrap_or(state.seed), non_contiguous_vram_note(nodes));
    if p.compare_baselines {
        match run_baseline_comparison(nodes, seed) {
            Ok(c) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "disclaimer": SIMULATION_DISCLAIMER, "non_contiguous_vram_note": note, "comparison": c })),
            Err(e) => HttpResponse::compute_error(&e),
        }
    } else {
        match run_simulation(&SimulationConfig::for_nodes(nodes, seed)) {
            Ok(r) => HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "disclaimer": SIMULATION_DISCLAIMER, "non_contiguous_vram_note": note, "report": r })),
            Err(e) => HttpResponse::compute_error(&e),
        }
    }
}

fn handle_cluster_status(state: &MockComputeState) -> HttpResponse {
    let (nodes, gpus) = match state.lock_store().and_then(|s| Ok((s.list_nodes()?, s.list_gpus()?))) {
        Ok(p) => p, Err(e) => return HttpResponse::compute_error(&e),
    };
    let items: Vec<Value> = nodes.iter().map(|n| {
        let g = gpus.iter().find(|x| x.node_id == n.node_id);
        json!({
            "node_id": n.node_id, "hostname": n.hostname, "state": n.state.as_str(),
            "online": n.state.is_healthy_operational(), "power_controllable": n.power_controllable,
            "gpu_model": g.map(|x| x.gpu_model.as_str()), "vram_total_mib": g.map(|x| x.vram_total_mib),
            "active_leases": g.map(|x| x.active_leases.len()).unwrap_or(0),
        })
    }).collect();
    HttpResponse::json(200, &json!({
        "ok": true, "simulated": true, "real_power_control": false,
        "total_nodes": nodes.len(), "online_nodes": nodes.iter().filter(|n| n.state.is_healthy_operational()).count(),
        "nodes": items,
    }))
}

fn handle_power_action(state: &MockComputeState, action: &str, body: &[u8], now: u64) -> HttpResponse {
    let p: PowerActionPayload = match parse_json(body) { Ok(v) => v, Err(r) => return r };
    let entry = json!({ "action": action, "node_id": p.node_id, "reason": p.reason, "timestamp_ms": now, "simulated": true, "executed_real_power_action": false });
    let log_count = match state.power_log.lock() {
        Ok(mut log) => { log.push(entry.clone()); log.len() }
        Err(_) => return HttpResponse::error(500, "internal_error", "power log mutex poisoned"),
    };
    HttpResponse::json(200, &json!({ "ok": true, "simulated": true, "action": action, "node_id": p.node_id, "executed_real_power_action": false, "log_count": log_count, "entry": entry }))
}
