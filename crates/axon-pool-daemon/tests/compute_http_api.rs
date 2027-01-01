//! Integration tests for AECP V1.0 `/v1/compute/*` HTTP API and legacy route compatibility.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use axon_core::compute::{
    CallerSystem, CapabilitySpec, ComputePriority, ComputeRequest, DataScope, GpuRecord,
    NodeRecord, PerfObservation, ResourceSpec, ResourceState, SchedulingSpec, WorkloadKind,
};
use axon_pool_daemon::{
    DaemonHandle, DaemonOptions, spawn_daemon, spawn_daemon_with_compute_test_control,
};
use axon_pool_scheduler::scheduler::{PoolScheduler, wall_now_ms};
use axon_pool_transport::config::PoolConfig;
use axon_pool_transport::ledger::PoolLedger;
use serde_json::{Value, json};
use tempfile::TempDir;

struct HttpResp {
    status: u16,
    headers: std::collections::HashMap<String, String>,
    json: Value,
}

fn spawn_test_daemon(tmp: &TempDir, mcp_token: Option<&str>) -> (DaemonHandle, std::path::PathBuf) {
    let db = tmp.path().join("ledger.sqlite");
    let cfg_path = tmp.path().join("pool.toml");
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    let ledger = PoolLedger::open(&db).expect("open ledger");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("create scheduler"));
    let handle = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: cfg_path,
            db_path: db.clone(),
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: 16_000,
            mcp_token: mcp_token.map(ToOwned::to_owned),
        },
        scheduler,
    )
    .expect("spawn daemon");
    (handle, db)
}

fn raw_req(port: u16, method: &str, path: &str, extra_headers: &[(&str, &str)], body: &str) -> HttpResp {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
    let mut hdrs = String::new();
    for (k, v) in extra_headers {
        hdrs.push_str(&format!("{k}: {v}\r\n"));
    }
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdrs}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write request");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read response");
    let (head, raw_body) = resp.split_once("\r\n\r\n").expect("split response");
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .expect("http status");
    let mut headers = std::collections::HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let json = serde_json::from_str(raw_body).unwrap_or(Value::Null);
    HttpResp {
        status,
        headers,
        json,
    }
}

fn sample_node(node_id: &str, state: ResourceState, power_controllable: bool, now: u64) -> NodeRecord {
    NodeRecord {
        node_id: node_id.to_string(),
        hostname: format!("{node_id}.local"),
        node_type: "gpu_worker".to_string(),
        operating_system: "linux".to_string(),
        state,
        cpu_model: "Ryzen 5 5600".to_string(),
        cpu_cores: 6,
        cpu_threads: 12,
        cpu_usage_pct: None,
        memory_total_mib: 32_768,
        memory_available_mib: 24_576,
        network_status: "online".to_string(),
        capabilities: vec!["embedding".to_string(), "llm_inference".to_string()],
        worker_version: Some("1.0.0".to_string()),
        last_heartbeat_ms: now,
        resource_owner: None,
        enabled: true,
        maintenance_mode: false,
        power_controllable,
        idle_power_watts: None,
        max_power_watts: Some(320),
        endpoint_id_ref: None,
        generation: 1,
        tags: vec!["local-gpu".to_string()],
    }
}

fn sample_gpu(node_id: &str, gpu_uuid: &str, state: ResourceState, vram_mib: u64, now: u64) -> GpuRecord {
    GpuRecord {
        gpu_id: format!("gpu-{node_id}"),
        gpu_uuid: gpu_uuid.to_string(),
        node_id: node_id.to_string(),
        gpu_model: "RTX 3060 Ti".to_string(),
        architecture: "Ampere".to_string(),
        compute_capability: "8.6".to_string(),
        driver_version: "550.0".to_string(),
        cuda_version: "12.4".to_string(),
        vram_total_mib: vram_mib,
        vram_used_mib: 0,
        vram_available_mib: vram_mib,
        reserved_vram_mib: 0,
        gpu_utilization_pct: None,
        memory_utilization_pct: None,
        temperature_celsius: None,
        power_draw_watts: None,
        power_limit_watts: Some(200),
        supported_precision: vec!["fp16".to_string(), "bf16".to_string()],
        supported_backends: vec!["cuda".to_string()],
        loaded_models: vec!["embed-bge".to_string()],
        active_workloads: Vec::new(),
        active_leases: Vec::new(),
        state,
        generation: 1,
        last_heartbeat_ms: now,
        health_score: 98,
    }
}

fn sample_request(req_id: &str, caller: CallerSystem, prio: ComputePriority, min_vram_mib: u64) -> ComputeRequest {
    ComputeRequest {
        request_id: req_id.to_string(),
        project_id: caller.as_str().to_string(),
        caller,
        workload_type: WorkloadKind::Embedding,
        priority: prio,
        resources: ResourceSpec {
            min_vram_mib,
            preferred_vram_mib: None,
            gpu_count: 1,
            cpu_cores: 2,
            memory_mib: 2048,
            storage_mib: 0,
            exclusive_gpu: true,
            allow_cpu_fallback: false,
        },
        capabilities: CapabilitySpec::default(),
        scheduling: SchedulingSpec {
            preemptible: true,
            ttl_ms: 60_000,
            grace_period_ms: 10_000,
            ..SchedulingSpec::default()
        },
        data_scope: DataScope::default(),
        idempotency_key: None,
        model_id: None,
        checkpoint_interval_secs: None,
        kernel_run_id: None,
        work_id: (caller == CallerSystem::Sms).then(|| format!("work-{req_id}")),
        attempt_id: (caller == CallerSystem::Sms).then(|| format!("att-{req_id}")),
        input_version: (caller == CallerSystem::Sms).then(|| "v1".to_string()),
        model_version: (caller == CallerSystem::Sms).then(|| "bge-v1".to_string()),
        chunk_range: (caller == CallerSystem::Sms).then(|| "0..9".to_string()),
        input_digest: (caller == CallerSystem::Sms)
            .then(|| axon_core::sha256_hex(format!("in-{req_id}").as_bytes())),
        parent_job_id: None,
        checkpoint_ref: None,
        chunk_digests: None,
        batch_digest_algo: None,
        target_store: None,
    }
}

fn extract_ui_token(port: u16) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect dashboard");
    let req = format!("GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).expect("write dashboard req");
    let mut html = String::new();
    stream.read_to_string(&mut html).expect("read dashboard");
    let marker = ",token:\"";
    let start = html.find(marker).expect("UI_TOKEN marker") + marker.len();
    let end = html[start..].find('"').expect("closing quote") + start;
    html[start..end].to_string()
}

#[test]
fn compute_readonly_endpoints_headers_and_legacy_compat() {
    let tmp = TempDir::new().expect("tempdir");
    let (daemon, _) = spawn_test_daemon(&tmp, Some("mcp-secret-xyz"));
    let port = daemon.port();

    for path in [
        "/v1/compute/health",
        "/v1/compute/overview",
        "/v1/compute/resources",
        "/v1/compute/nodes",
        "/v1/compute/gpus",
        "/v1/compute/models",
        "/v1/compute/capabilities",
        "/v1/compute/leases",
        "/v1/compute/queue",
        "/v1/compute/metrics",
        "/v1/compute/history?window=24h",
        "/v1/compute/policy",
        "/v1/compute/advisories/power",
    ] {
        let r = raw_req(port, "GET", path, &[], "");
        assert_eq!(r.status, 200, "GET {path} failed: {}", r.json);
        assert_eq!(r.headers.get("cache-control").map(String::as_str), Some("no-store"));
        assert_eq!(
            r.headers.get("x-axon-compute-contract").map(String::as_str),
            Some("v1.0")
        );
        assert!(r.headers.contains_key("x-axon-request-id"));
    }

    // Legacy overview fields remain honest: missing power/energy are null, never fabricated 0.
    let ov = raw_req(port, "GET", "/v1/compute/overview", &[], "");
    assert!(ov.json["total_power_watts"].is_null());
    assert!(ov.json["today_energy_kwh"].is_null());

    // Invalid history window returns 400.
    let bad_win = raw_req(port, "GET", "/v1/compute/history?window=99y", &[], "");
    assert_eq!(bad_win.status, 400);
    assert_eq!(bad_win.json["code"], "invalid_request");

    // Power advisories always advisory-only.
    let adv = raw_req(port, "GET", "/v1/compute/advisories/power", &[], "");
    assert_eq!(adv.json["recommended_only"], true);

    // Existing routes remain 100% compatible.
    assert_eq!(raw_req(port, "GET", "/health", &[], "").status, 200);
    assert_eq!(raw_req(port, "GET", "/api/status", &[], "").status, 200);
    assert_eq!(raw_req(port, "GET", "/v1/models", &[], "").status, 401);
    let models = raw_req(port, "GET", "/v1/models", &[("Authorization", "Bearer mcp-secret-xyz")], "");
    assert_eq!(models.status, 200);
    assert!(models.json.get("data").is_some());
    let mcp = raw_req(
        port,
        "POST",
        "/mcp",
        &[("Authorization", "Bearer mcp-secret-xyz")],
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
    );
    assert_eq!(mcp.status, 200);
    assert!(mcp.json["result"]["tools"].as_array().is_some());

    // Separate AECP sqlite exists alongside ledger.sqlite without polluting pool tables.
    assert!(tmp.path().join("aecp-compute.sqlite").exists());
    daemon.stop();
}

#[test]
fn compute_auth_boundaries_and_admin_state_machine_guards() {
    let tmp = TempDir::new().expect("tempdir");
    let (daemon, _) = spawn_test_daemon(&tmp, Some("mcp-tok-123"));
    let port = daemon.port();
    let ctrl = daemon.control_token().to_string();
    let ui_tok = extract_ui_token(port);
    let now = wall_now_ms();

    let node = sample_node("n1", ResourceState::Quarantined, true, now);
    let gpu = sample_gpu("n1", "GPU-uuid-n1", ResourceState::Idle, 8192, now);
    let reg_body = json!({"node": node, "gpus": [gpu]}).to_string();

    // Unauthenticated write rejected.
    let unauth = raw_req(port, "POST", "/v1/compute/nodes/register", &[], &reg_body);
    assert_eq!(unauth.status, 401);
    assert_eq!(unauth.json["code"], "unauthorized");

    // MCP token allowed on worker register endpoint.
    let reg_ok = raw_req(
        port,
        "POST",
        "/v1/compute/nodes/register",
        &[("Authorization", "Bearer mcp-tok-123")],
        &reg_body,
    );
    assert_eq!(reg_ok.status, 200, "{}", reg_ok.json);

    // MCP token must NOT access admin-only node state or policy endpoints.
    let mcp_state = raw_req(
        port,
        "POST",
        "/v1/compute/nodes/n1/state",
        &[("Authorization", "Bearer mcp-tok-123")],
        r#"{"state":"idle","verified":true}"#,
    );
    assert_eq!(mcp_state.status, 401);
    let mcp_policy = raw_req(
        port,
        "PUT",
        "/v1/compute/policy",
        &[("Authorization", "Bearer mcp-tok-123")],
        r#"{"scheduling_mode":"dev_first"}"#,
    );
    assert_eq!(mcp_policy.status, 401);

    // Cross-origin UI token rejected with 403.
    let cross_origin = raw_req(
        port,
        "PUT",
        "/v1/compute/policy",
        &[
            ("X-Axon-Ui-Token", &ui_tok),
            ("Origin", "http://evil.example"),
        ],
        r#"{"scheduling_mode":"dev_first"}"#,
    );
    assert_eq!(cross_origin.status, 403);
    assert_eq!(cross_origin.json["code"], "permission_denied");

    // Unknown field rejected on PUT /policy.
    let unknown_field = raw_req(
        port,
        "PUT",
        "/v1/compute/policy",
        &[("Authorization", &format!("Bearer {ctrl}"))],
        r#"{"scheduling_mode":"dev_first","unexpected":true}"#,
    );
    assert_eq!(unknown_field.status, 400);
    assert_eq!(unknown_field.json["code"], "invalid_request");

    // Valid UI token + loopback Origin accepted on PUT /policy (Dashboard aliases).
    let good_origin = format!("http://127.0.0.1:{port}");
    let pol_ok = raw_req(
        port,
        "PUT",
        "/v1/compute/policy",
        &[("X-Axon-Ui-Token", &ui_tok), ("Origin", &good_origin)],
        r#"{"scheduling_mode":"dev_first","background_compute_enabled":false,"scheduler_paused":true}"#,
    );
    assert_eq!(pol_ok.status, 200, "{}", pol_ok.json);
    assert_eq!(pol_ok.json["mode"], "dev_first");
    assert_eq!(pol_ok.json["background_enabled"], false);
    assert_eq!(pol_ok.json["scheduler_paused"], true);

    // Quarantined -> Idle without verification rejected with 409 quarantine_requires_verification.
    let q_fail = raw_req(
        port,
        "POST",
        "/v1/compute/nodes/n1/state",
        &[("Authorization", &format!("Bearer {ctrl}"))],
        r#"{"state":"idle","verified":false}"#,
    );
    assert_eq!(q_fail.status, 409);
    assert_eq!(q_fail.json["code"], "quarantine_requires_verification");

    // Quarantined -> Idle with verified=true succeeds.
    let q_ok = raw_req(
        port,
        "POST",
        "/v1/compute/nodes/n1/state",
        &[("Authorization", &format!("Bearer {ctrl}"))],
        r#"{"state":"idle","verified":true,"reason":"smoke passed"}"#,
    );
    assert_eq!(q_ok.status, 200, "{}", q_ok.json);
    assert_eq!(q_ok.json["node"]["state"], "IDLE");

    // Illegal transition Idle -> Discovered rejected with 409 invalid_state_transition.
    let bad_tx = raw_req(
        port,
        "POST",
        "/v1/compute/nodes/n1/state",
        &[("Authorization", &format!("Bearer {ctrl}"))],
        r#"{"state":"discovered"}"#,
    );
    assert_eq!(bad_tx.status, 409);
    assert_eq!(bad_tx.json["code"], "invalid_state_transition");

    daemon.stop();
}

#[test]
fn compute_preview_readonly_leases_fencing_idempotency_jobs_and_sim() {
    let tmp = TempDir::new().expect("tempdir");
    let (daemon, _) = spawn_test_daemon(&tmp, None);
    let port = daemon.port();
    let ctrl = daemon.control_token().to_string();
    let auth = [("Authorization", format!("Bearer {ctrl}"))];
    let auth_hdr = [("Authorization", auth[0].1.as_str())];
    let now = wall_now_ms();

    // Register 2 nodes with 8 GiB VRAM each (16 GiB non-contiguous total).
    for (nid, uuid, pc) in [("n1", "GPU-1", true), ("n2", "GPU-2", false)] {
        let body = json!({
            "node": sample_node(nid, ResourceState::Idle, pc, now),
            "gpus": [sample_gpu(nid, uuid, ResourceState::Idle, 8192, now)],
        })
        .to_string();
        assert_eq!(
            raw_req(port, "POST", "/v1/compute/nodes/register", &auth_hdr, &body).status,
            200
        );
    }

    // Filter nodes and gpus.
    let pc_nodes = raw_req(port, "GET", "/v1/compute/nodes?power_controllable=true&workload=embedding", &[], "");
    assert_eq!(pc_nodes.status, 200);
    assert_eq!(pc_nodes.json["total"], 1);
    assert_eq!(pc_nodes.json["nodes"][0]["node_id"], "n1");
    let gpus_n2 = raw_req(port, "GET", "/v1/compute/gpus?node_id=n2&state=idle", &[], "");
    assert_eq!(gpus_n2.json["total"], 1);

    // Heartbeat with omitted metrics leaves telemetry null (never fabricates 0).
    let hb = raw_req(
        port,
        "POST",
        "/v1/compute/nodes/n1/heartbeat",
        &auth_hdr,
        r#"{"memory_available_mib":20000}"#,
    );
    assert_eq!(hb.status, 200);
    let g1 = raw_req(port, "GET", "/v1/compute/gpus?node_id=n1", &[], "");
    assert!(g1.json["gpus"][0]["temperature_celsius"].is_null());

    // Preview is strictly read-only with side_effects: false.
    let prev_req = serde_json::to_string(&sample_request("p-1", CallerSystem::Sms, ComputePriority::P2, 4096)).unwrap();
    let prev = raw_req(port, "POST", "/v1/compute/preview", &[], &prev_req);
    assert_eq!(prev.status, 200, "{}", prev.json);
    assert_eq!(prev.json["side_effects"], false);
    assert_eq!(prev.json["admitted"], true);
    assert_eq!(raw_req(port, "GET", "/v1/compute/leases", &[], "").json["total"], 0);
    assert_eq!(raw_req(port, "GET", "/v1/compute/queue", &[], "").json["total"], 0);

    // Caller header mismatch returns 400.
    let mismatch = raw_req(
        port,
        "POST",
        "/v1/compute/preview",
        &[("X-Axon-Caller", "scm")],
        &prev_req,
    );
    assert_eq!(mismatch.status, 400);

    // Non-internal P0 escalation rejected with 403.
    let p0_req = serde_json::to_string(&sample_request("p0-bad", CallerSystem::Sms, ComputePriority::P0, 1024)).unwrap();
    let p0_resp = raw_req(port, "POST", "/v1/compute/preview", &[], &p0_req);
    assert_eq!(p0_resp.status, 403);
    assert_eq!(p0_resp.json["code"], "priority_escalation_denied");

    // 12 GiB request on two independent 8 GiB cards is honestly NOT admitted.
    let big_req = serde_json::to_string(&sample_request("big-1", CallerSystem::Scm, ComputePriority::P2, 12_288)).unwrap();
    let big_prev = raw_req(port, "POST", "/v1/compute/preview", &[], &big_req);
    assert!(big_prev.status == 409 || big_prev.json["admitted"] == false);

    // Lease creation with Idempotency-Key replay & conflict.
    let lease_body = serde_json::to_string(&sample_request("l-1", CallerSystem::Sms, ComputePriority::P2, 4096)).unwrap();
    let l1 = raw_req(
        port,
        "POST",
        "/v1/compute/leases",
        &[("Authorization", auth[0].1.as_str()), ("Idempotency-Key", "idem-lease-1")],
        &lease_body,
    );
    assert_eq!(l1.status, 201, "{}", l1.json);
    let lease_id = l1.json["lease"]["lease_id"].as_str().unwrap().to_string();
    let lease_gen = l1.json["lease"]["generation"].as_u64().unwrap();
    let tok = l1.json["lease"]["fencing_token"].as_u64().unwrap();

    let l1_replay = raw_req(
        port,
        "POST",
        "/v1/compute/leases",
        &[("Authorization", auth[0].1.as_str()), ("Idempotency-Key", "idem-lease-1")],
        &lease_body,
    );
    assert_eq!(l1_replay.status, 201);
    assert_eq!(l1_replay.json["lease"]["lease_id"], lease_id);

    let diff_body = serde_json::to_string(&sample_request("l-diff", CallerSystem::Sms, ComputePriority::P2, 4096)).unwrap();
    let conflict = raw_req(
        port,
        "POST",
        "/v1/compute/leases",
        &[("Authorization", auth[0].1.as_str()), ("Idempotency-Key", "idem-lease-1")],
        &diff_body,
    );
    assert_eq!(conflict.status, 409);
    assert_eq!(conflict.json["code"], "idempotency_conflict");

    // Stale fencing token rejected on renew/heartbeat alias.
    let stale = raw_req(
        port,
        "POST",
        &format!("/v1/compute/leases/{lease_id}/heartbeat"),
        &auth_hdr,
        &json!({"generation": lease_gen, "fencing_token": tok + 99}).to_string(),
    );
    assert_eq!(stale.status, 409);
    assert_eq!(stale.json["code"], "fencing_token_stale");

    // Valid renew works on both /renew and /heartbeat.
    let renewed = raw_req(
        port,
        "POST",
        &format!("/v1/compute/leases/{lease_id}/renew"),
        &auth_hdr,
        &json!({"generation": lease_gen, "fencing_token": tok, "extend_ttl_ms": 30_000}).to_string(),
    );
    assert_eq!(renewed.status, 200, "{}", renewed.json);

    // V1.0.1: preempt-ack on an ACTIVE lease (no preempt requested) must return 409; normal release uses /release.
    let pre_rejected = raw_req(
        port,
        "POST",
        &format!("/v1/compute/leases/{lease_id}/preempt-ack"),
        &auth_hdr,
        &json!({"generation": lease_gen, "fencing_token": tok, "checkpoint_ref": "ckpt-001"}).to_string(),
    );
    assert_eq!(pre_rejected.status, 409, "{}", pre_rejected.json);
    assert_eq!(pre_rejected.json["code"], "invalid_state_transition");

    let rel = raw_req(
        port,
        "POST",
        &format!("/v1/compute/leases/{lease_id}/release"),
        &auth_hdr,
        &json!({
            "generation": lease_gen,
            "fencing_token": tok,
            "checkpoint_ref": "ckpt-001",
            "release_evidence": {
                "worker_stopped": true,
                "stopped_at_ms": wall_now_ms(),
                "evidence_id": "ev-legacy-rel-1"
            }
        }).to_string(),
    );
    assert_eq!(rel.status, 200, "{}", rel.json);
    assert_eq!(rel.json["checkpoint_ref"], "ckpt-001");
    assert_eq!(rel.json["gpu_released"], true);

    // Submit job, query, pause, resume, cancel (idempotent terminal cancel).
    let job_body = serde_json::to_string(&sample_request("j-1", CallerSystem::Synoe, ComputePriority::P2, 4096)).unwrap();
    let j = raw_req(
        port,
        "POST",
        "/v1/compute/jobs",
        &[("Authorization", auth[0].1.as_str()), ("Idempotency-Key", "idem-j-1")],
        &job_body,
    );
    assert_eq!(j.status, 201, "{}", j.json);
    let job_id = j.json["job"]["job_id"].as_str().unwrap().to_string();
    let j_lease_id = j.json["lease"]["lease_id"].as_str().unwrap().to_string();
    let j_gen = j.json["lease"]["generation"].as_u64().unwrap();
    let j_tok = j.json["lease"]["fencing_token"].as_u64().unwrap();
    assert_eq!(raw_req(port, "GET", &format!("/v1/compute/jobs/{job_id}"), &[], "").status, 200);
    assert_eq!(raw_req(port, "POST", &format!("/v1/compute/jobs/{job_id}/pause"), &auth_hdr, "{}").status, 200);
    assert_eq!(raw_req(port, "POST", &format!("/v1/compute/jobs/{job_id}/resume"), &auth_hdr, "{}").status, 200);
    assert_eq!(raw_req(port, "GET", "/v1/compute/queue?project_id=synoe&workload=embedding&priority=P2&state=queued", &[], "").json["total"], 1);
    let c1_missing = raw_req(port, "POST", &format!("/v1/compute/jobs/{job_id}/cancel"), &auth_hdr, "{}");
    assert_eq!(c1_missing.status, 400);
    let cancel_body = json!({"lease_id": j_lease_id, "generation": j_gen, "fencing_token": j_tok}).to_string();
    let c1 = raw_req(port, "POST", &format!("/v1/compute/jobs/{job_id}/cancel"), &auth_hdr, &cancel_body);
    assert_eq!(c1.status, 200, "{}", c1.json);
    assert_eq!(c1.json["job"]["state"], "CANCELLED");
    assert_eq!(c1.json["gpu_released"], false);
    assert_eq!(c1.json["release_required"], true);
    let c2 = raw_req(port, "POST", &format!("/v1/compute/jobs/{job_id}/cancel"), &auth_hdr, "{}");
    assert_eq!(c2.status, 200);
    assert_eq!(c2.json["already_terminal"], true);

    // Perf record + summary.
    let obs = PerfObservation {
        observation_id: "obs-1".to_string(),
        node_id: "n1".to_string(),
        gpu_model: "RTX 3060 Ti".to_string(),
        workload: WorkloadKind::Embedding,
        model_id: None,
        duration_ms: 120,
        peak_vram_mib: 1800,
        avg_power_watts: Some(110),
        succeeded: true,
        oom: false,
        recorded_at_ms: now,
    };
    assert_eq!(raw_req(port, "POST", "/v1/compute/perf/record", &auth_hdr, &serde_json::to_string(&obs).unwrap()).status, 201);
    let ps = raw_req(port, "GET", "/v1/compute/perf/summary?node_id=n1&gpu_model=RTX%203060%20Ti&workload=embedding", &[], "");
    assert_eq!(ps.status, 200);
    assert_eq!(ps.json["summary"]["sample_count"], 1);

    // Offline simulation does not mutate online DB.
    let sim = raw_req(port, "POST", "/v1/compute/simulate", &[], r#"{"node_count":7,"job_count":20,"seed":42}"#);
    assert_eq!(sim.status, 200, "{}", sim.json);
    assert_eq!(sim.json["simulated"], true);
    assert_eq!(sim.json["data_source"], "simulated");
    assert_eq!(raw_req(port, "GET", "/v1/compute/nodes", &[], "").json["total"], 2);
    assert_eq!(raw_req(port, "POST", "/v1/compute/simulate", &[], r#"{"node_count":99}"#).status, 400);

    // L0 redaction in error responses.
    let secret = "sk-proj-1234567890abcdefghijklmnop";
    let leaked = raw_req(port, "GET", &format!("/v1/compute/jobs/{secret}"), &[], "");
    assert_eq!(leaked.status, 404);
    let err_txt = leaked.json["error"].as_str().unwrap_or("");
    assert!(!err_txt.contains(secret), "secret leaked in error: {err_txt}");

    daemon.stop();
}

#[test]
fn compute_dashboard_api_contract_fields_and_queue_all_states() {
    let tmp = TempDir::new().expect("tempdir");
    let (daemon, _) = spawn_test_daemon(&tmp, None);
    let port = daemon.port();
    let ctrl = daemon.control_token().to_string();
    let auth = format!("Bearer {ctrl}");
    let auth_hdr = [("Authorization", auth.as_str())];
    let now = wall_now_ms();

    // Register 3 nodes: n1 (training), n2 (inference), n3 (sms).
    for (nid, uuid, util) in [("n1", "GPU-T1", Some(75_u8)), ("n2", "GPU-I1", Some(40_u8)), ("n3", "GPU-S1", None)] {
        let mut gpu = sample_gpu(nid, uuid, ResourceState::Idle, 8192, now);
        gpu.gpu_utilization_pct = util;
        let body = json!({
            "node": sample_node(nid, ResourceState::Idle, false, now),
            "gpus": [gpu],
        })
        .to_string();
        assert_eq!(
            raw_req(port, "POST", "/v1/compute/nodes/register", &auth_hdr, &body).status,
            200
        );
    }

    // Empty/idle baseline: overview categories are 0, history honest nulls/empty arrays.
    let ov0 = raw_req(port, "GET", "/v1/compute/overview", &[], "");
    assert_eq!(ov0.status, 200);
    assert_eq!(ov0.json["training_gpus"], 0);
    assert_eq!(ov0.json["inference_gpus"], 0);
    assert_eq!(ov0.json["sms_gpus"], 0);

    let g0 = raw_req(port, "GET", "/v1/compute/gpus?node_id=n3", &[], "");
    assert!(g0.json["gpus"][0]["project_id"].is_null());
    assert!(g0.json["gpus"][0]["priority"].is_null());
    assert!(g0.json["gpus"][0]["preemptible"].is_null());
    assert!(g0.json["gpus"][0]["progress_pct"].is_null());
    assert!(g0.json["gpus"][0]["eta_secs"].is_null());

    let h0 = raw_req(port, "GET", "/v1/compute/history?window=24h", &[], "");
    assert_eq!(h0.status, 200);
    assert!(h0.json["avg_wait_ms"].is_null());
    assert!(h0.json["success_rate_pct"].is_null());
    assert_eq!(h0.json["model_load_count"], 0);
    assert!(h0.json["model_switch_cost_ms"].is_null());
    assert!(h0.json["reclaimed_time_secs"].is_null());
    assert!(h0.json["effective_compute_secs"].is_null());
    assert!(h0.json["throughput_tps"].is_null());
    assert!(h0.json["energy_kwh"].is_null());
    assert_eq!(h0.json["gpu_utilization"].as_array().map(Vec::len), Some(2));
    assert_eq!(h0.json["project_shares"].as_array().map(Vec::len), Some(0));

    // Submit 3 distinct category jobs (dispatched) + 1 queued job (all 3 GPUs full).
    let mut r_train = sample_request("j-train", CallerSystem::Scm, ComputePriority::P2, 4096);
    r_train.workload_type = WorkloadKind::SftTraining;
    r_train.scheduling.allowed_node_ids = vec!["n1".into()];
    r_train.scheduling.preemptible = true;
    let t_resp = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", auth.as_str()), ("Idempotency-Key", "idem-t")], &serde_json::to_string(&r_train).unwrap());
    assert_eq!(t_resp.status, 201, "{}", t_resp.json);

    let mut r_inf = sample_request("j-inf", CallerSystem::Synoe, ComputePriority::P1, 4096);
    r_inf.workload_type = WorkloadKind::LlmInference;
    r_inf.scheduling.allowed_node_ids = vec!["n2".into()];
    r_inf.scheduling.preemptible = false;
    let i_resp = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", auth.as_str()), ("Idempotency-Key", "idem-i")], &serde_json::to_string(&r_inf).unwrap());
    assert_eq!(i_resp.status, 201, "{}", i_resp.json);

    let mut r_sms = sample_request("j-sms", CallerSystem::Sms, ComputePriority::P2, 4096);
    r_sms.workload_type = WorkloadKind::Embedding;
    r_sms.scheduling.allowed_node_ids = vec!["n3".into()];
    let s_resp = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", auth.as_str()), ("Idempotency-Key", "idem-s")], &serde_json::to_string(&r_sms).unwrap());
    assert_eq!(s_resp.status, 201, "{}", s_resp.json);

    // 4th job gets queued (no idle GPUs left).
    let r_q = sample_request("j-queued", CallerSystem::Sms, ComputePriority::P3, 4096);
    let q_resp = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", auth.as_str()), ("Idempotency-Key", "idem-q")], &serde_json::to_string(&r_q).unwrap());
    assert_eq!(q_resp.status, 202, "{}", q_resp.json);

    // Wait briefly so active leases accrue > 0 ms elapsed duration for project_shares.
    std::thread::sleep(Duration::from_millis(15));

    // Overview reflects live category GPU counts.
    let ov1 = raw_req(port, "GET", "/v1/compute/overview", &[], "");
    assert_eq!(ov1.json["training_gpus"], 1, "{}", ov1.json);
    assert_eq!(ov1.json["inference_gpus"], 1, "{}", ov1.json);
    assert_eq!(ov1.json["sms_gpus"], 1, "{}", ov1.json);

    // /gpus attaches active lease metadata.
    let g_all = raw_req(port, "GET", "/v1/compute/gpus", &[], "");
    let gpus_arr = g_all.json["gpus"].as_array().expect("gpus array");
    let g_n1 = gpus_arr.iter().find(|g| g["node_id"] == "n1").expect("n1 gpu");
    assert_eq!(g_n1["project_id"], "scm");
    assert_eq!(g_n1["priority"], "P2");
    assert_eq!(g_n1["preemptible"], true);
    let g_n2 = gpus_arr.iter().find(|g| g["node_id"] == "n2").expect("n2 gpu");
    assert_eq!(g_n2["project_id"], "synoe");
    assert_eq!(g_n2["priority"], "P1");
    assert_eq!(g_n2["preemptible"], false);

    // /queue without state param AND with state=all return ALL 4 jobs (3 dispatched + 1 queued).
    let q_def = raw_req(port, "GET", "/v1/compute/queue", &[], "");
    assert_eq!(q_def.status, 200);
    assert_eq!(q_def.json["total"], 4, "{}", q_def.json);
    let q_all = raw_req(port, "GET", "/v1/compute/queue?state=all", &[], "");
    assert_eq!(q_all.json["total"], 4, "{}", q_all.json);
    let queued_entry = q_def.json["queue"]
        .as_array()
        .expect("queue array")
        .iter()
        .find(|j| j["request_id"] == "j-queued")
        .expect("queued entry");
    assert!(queued_entry.get("waited_ms").is_some_and(Value::is_u64));

    // /queue?state=queued returns only the 1 queued job.
    let q_only = raw_req(port, "GET", "/v1/compute/queue?state=queued", &[], "");
    assert_eq!(q_only.json["total"], 1);

    // DISABLED -> INITIALIZING -> IDLE works cleanly while DISABLED -> IDLE returns 409.
    assert_eq!(
        raw_req(port, "POST", "/v1/compute/nodes/n3/state", &auth_hdr, r#"{"state":"disabled"}"#).status,
        200
    );
    assert_eq!(
        raw_req(port, "POST", "/v1/compute/nodes/n3/state", &auth_hdr, r#"{"state":"idle"}"#).status,
        409
    );
    assert_eq!(
        raw_req(port, "POST", "/v1/compute/nodes/n3/state", &auth_hdr, r#"{"state":"initializing"}"#).status,
        200
    );
    assert_eq!(
        raw_req(port, "POST", "/v1/compute/nodes/n3/state", &auth_hdr, r#"{"state":"idle"}"#).status,
        200
    );

    // History with live samples populates aggregated metrics honestly.
    let h1 = raw_req(port, "GET", "/v1/compute/history?window=24h", &[], "");
    assert_eq!(h1.status, 200);
    assert!(h1.json["sample_count"].as_u64().unwrap_or(0) > 0);
    assert!(h1.json.get("avg_wait_ms").is_some());
    assert!(h1.json.get("model_load_count").is_some_and(Value::is_u64));
    assert!(h1.json["model_switch_cost_ms"].is_null());
    assert!(h1.json["reclaimed_time_secs"].is_null());
    assert!(h1.json["throughput_tps"].is_null());
    assert!(h1.json["energy_kwh"].is_null());
    let shares = h1.json["project_shares"].as_array().expect("project_shares array");
    assert!(!shares.is_empty(), "expected non-empty project_shares: {}", h1.json);
    assert!(shares.iter().any(|s| s["project_id"] == "scm"));
    assert!(shares.iter().any(|s| s["project_id"] == "synoe"));
    assert!(shares.iter().any(|s| s["project_id"] == "sms"));

    daemon.stop();
}

fn spawn_test_control_daemon(tmp: &TempDir, run_id: &str) -> DaemonHandle {
    let db = tmp.path().join("ledger.sqlite");
    let cfg_path = tmp.path().join("pool.toml");
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    let ledger = PoolLedger::open(&db).expect("open ledger");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("create scheduler"));
    spawn_daemon_with_compute_test_control(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: cfg_path,
            db_path: db,
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: 16_000,
            mcp_token: Some("mcp-v101".into()),
        },
        scheduler,
        true,
        Some(run_id.to_string()),
    )
    .expect("spawn test-control daemon")
}

#[test]
fn compute_v101_routes_receipts_fencing_test_control_and_faults() {
    let tmp = TempDir::new().expect("tempdir");
    // Disabled test-control must return 404.
    let (plain_daemon, _) = spawn_test_daemon(&tmp, None);
    let plain_auth = format!("Bearer {}", plain_daemon.control_token());
    assert_eq!(
        raw_req(plain_daemon.port(), "GET", "/v1/compute/_test/ledger", &[("Authorization", plain_auth.as_str())], "").status,
        404
    );
    plain_daemon.stop();

    let tmp2 = TempDir::new().expect("tempdir2");
    let daemon = spawn_test_control_daemon(&tmp2, "run-v101-test");
    let port = daemon.port();
    let admin_hdr = format!("Bearer {}", daemon.control_token());
    let auth = [("Authorization", admin_hdr.as_str())];
    let mcp_hdr = "Bearer mcp-v101";

    // Test-control requires admin auth (mcp token must be rejected!).
    assert_eq!(raw_req(port, "GET", "/v1/compute/_test/ledger", &[], "").status, 401);
    assert_eq!(raw_req(port, "GET", "/v1/compute/_test/ledger", &[("Authorization", mcp_hdr)], "").status, 401);

    // Contract headers and capabilities protocol_version.
    let caps = raw_req(port, "GET", "/v1/compute/capabilities", &[], "");
    assert_eq!(caps.headers.get("x-axon-compute-contract").map(String::as_str), Some("v1.0"));
    assert_eq!(caps.headers.get("x-axon-compute-contract-minor").map(String::as_str), Some("1.0.1"));
    assert_eq!(caps.json["protocol_version"], "v1.0.1");

    // Set virtual clock and seed fencing token floor > 2^53.
    let clk = raw_req(port, "POST", "/v1/compute/_test/clock/advance", &auth, r#"{"set_now_ms":100000}"#);
    assert_eq!(clk.json["now_ms"], 100_000);
    let seed = raw_req(port, "POST", "/v1/compute/_test/fencing-seed", &auth, r#"{"floor":9007199254740992}"#);
    assert_eq!(seed.status, 200, "{}", seed.json);

    let reg = json!({
        "node": sample_node("n1", ResourceState::Idle, false, 100_000),
        "gpus": [sample_gpu("n1", "GPU-1", ResourceState::Idle, 8192, 100_000)],
    });
    assert_eq!(raw_req(port, "POST", "/v1/compute/nodes/register", &auth, &reg.to_string()).status, 200);

    // Missing Idempotency-Key -> 400.
    let r1 = sample_request("v101-r1", CallerSystem::Sms, ComputePriority::P2, 4096);
    assert_eq!(raw_req(port, "POST", "/v1/compute/jobs", &auth, &serde_json::to_string(&r1).unwrap()).status, 400);

    // Fault: service_unavailable -> 503 retryable=true.
    assert_eq!(raw_req(port, "POST", "/v1/compute/_test/fault", &auth, r#"{"action":"service_unavailable","op":"submit_job","count":1}"#).status, 200);
    let f503 = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", admin_hdr.as_str()), ("Idempotency-Key", "k-1")], &serde_json::to_string(&r1).unwrap());
    assert_eq!(f503.status, 503);
    assert_eq!(f503.json["code"], "service_unavailable");
    assert_eq!(f503.json["retryable"], true);

    // Fault: drop_response_after_commit -> socket closes abruptly, but job IS committed!
    assert_eq!(raw_req(port, "POST", "/v1/compute/_test/fault", &auth, r#"{"action":"drop_response_after_commit","op":"submit_job","count":1}"#).status, 200);
    let mut s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    let body = serde_json::to_string(&r1).unwrap();
    let raw_http = format!(
        "POST /v1/compute/jobs HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: {mcp_hdr}\r\nIdempotency-Key: k-1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(raw_http.as_bytes()).expect("write");
    let mut dropped = Vec::new();
    let _ = s.read_to_end(&mut dropped);
    assert!(dropped.is_empty(), "expected dropped response, got {} bytes", dropped.len());

    // Retry with same Idempotency-Key recovers exact job and large fencing_token 9007199254740993!
    let j1 = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp_hdr), ("Idempotency-Key", "k-1")], &body);
    assert_eq!(j1.status, 201, "{}", j1.json);
    assert_eq!(j1.json["replayed"], true);
    let job_id = j1.json["job_id"].as_str().unwrap().to_string();
    let lease_id = j1.json["lease"]["lease_id"].as_str().unwrap().to_string();
    let lease_gen = j1.json["lease"]["generation"].as_u64().unwrap();
    let tok = j1.json["lease"]["fencing_token"].as_u64().unwrap();
    assert_eq!(tok, 9_007_199_254_740_993_u64);

    // Public GET hides lease credentials; owner GET returns full lease with fencing_token.
    let pub_view = raw_req(port, "GET", &format!("/v1/compute/jobs/{job_id}"), &[], "");
    assert_eq!(pub_view.status, 200);
    assert_eq!(pub_view.json["visibility"], "public_readonly");
    assert!(pub_view.json["lease"].is_null());
    let own_view = raw_req(port, "GET", &format!("/v1/compute/jobs/{job_id}"), &[("X-Axon-Caller", "sms"), ("X-Axon-Project-Id", "sms")], "");
    assert_eq!(own_view.status, 200);
    assert_eq!(own_view.json["visibility"], "owner");
    assert_eq!(own_view.json["lease"]["fencing_token"], 9_007_199_254_740_993_u64);

    // Missing job -> 404 job_not_found.
    let miss = raw_req(port, "GET", "/v1/compute/jobs/no-such-job", &[], "");
    assert_eq!(miss.status, 404);
    assert_eq!(miss.json["code"], "job_not_found");

    // POST /leases while busy -> 409 resource_busy, zero ghost job!
    let r_busy = sample_request("v101-busy", CallerSystem::Sms, ComputePriority::P3, 4096);
    let busy = raw_req(port, "POST", "/v1/compute/leases", &[("Authorization", mcp_hdr), ("Idempotency-Key", "k-busy")], &serde_json::to_string(&r_busy).unwrap());
    assert_eq!(busy.status, 409);
    assert_eq!(busy.json["code"], "resource_busy");
    assert_eq!(raw_req(port, "GET", "/v1/compute/jobs/job-v101-busy", &[], "").status, 404);

    // Missing dual fencing on heartbeat -> 400.
    assert_eq!(raw_req(port, "POST", &format!("/v1/compute/leases/{lease_id}/heartbeat"), &[("Authorization", mcp_hdr)], r#"{"generation":1}"#).status, 400);

    // Receipt: reject raw body, accept valid (201), exact replay (200), conflict (409).
    let rcpt_path = format!("/v1/compute/jobs/{job_id}/receipts");
    let valid_in = axon_core::sha256_hex(b"in-v101-r1");
    let valid_res = axon_core::sha256_hex(b"res-v101-r1");
    let raw_bad = json!({"job_id": job_id, "lease_id": lease_id, "generation": lease_gen, "fencing_token": tok, "attempt_id": "att-v101-r1", "work_id": "work-v101-r1", "receipt_id": "rcpt-bad", "chunk_id": "1", "input_digest": valid_in, "result_digest": valid_res, "input_version": "v1", "model_version": "bge-v1", "raw_body": "forbidden"});
    assert_eq!(raw_req(port, "POST", &rcpt_path, &[("Authorization", mcp_hdr)], &raw_bad.to_string()).status, 400);
    let rcpt = json!({"job_id": job_id, "lease_id": lease_id, "generation": lease_gen, "fencing_token": tok, "attempt_id": "att-v101-r1", "work_id": "work-v101-r1", "receipt_id": "rcpt-1", "chunk_id": "1", "input_digest": valid_in, "result_digest": valid_res, "input_version": "v1", "model_version": "bge-v1"});
    let rc1 = raw_req(port, "POST", &rcpt_path, &[("Authorization", mcp_hdr)], &rcpt.to_string());
    assert_eq!(rc1.status, 201, "{}", rc1.json);
    assert_eq!(rc1.json["replayed"], false);
    let rc2 = raw_req(port, "POST", &rcpt_path, &[("Authorization", mcp_hdr)], &rcpt.to_string());
    assert_eq!(rc2.status, 200);
    assert_eq!(rc2.json["replayed"], true);
    let mut rc_conflict = rcpt.clone();
    rc_conflict["result_digest"] = json!(axon_core::sha256_hex(b"tampered"));
    assert_eq!(raw_req(port, "POST", &rcpt_path, &[("Authorization", mcp_hdr)], &rc_conflict.to_string()).status, 409);
    let list_rc = raw_req(port, "GET", &rcpt_path, &[("X-Axon-Caller", "sms")], "");
    assert_eq!(list_rc.status, 200);
    assert_eq!(list_rc.json["receipts"].as_array().map(Vec::len), Some(1));

    // Preempt -> heartbeat shows drain_required without extending TTL -> preempt-ack + replay.
    let pre = raw_req(port, "POST", "/v1/compute/_test/preempt", &auth, &json!({"lease_id": lease_id, "reason": "high_prio"}).to_string());
    assert_eq!(pre.status, 200, "{}", pre.json);
    let p_gen = pre.json["lease"]["generation"].as_u64().unwrap();
    let p_round = pre.json["lease"]["preempt_round"].as_u64().unwrap();
    let hb = raw_req(port, "POST", &format!("/v1/compute/leases/{lease_id}/heartbeat"), &[("Authorization", mcp_hdr)], &json!({"generation": lease_gen, "fencing_token": tok}).to_string());
    assert_eq!(hb.status, 200, "{}", hb.json);
    assert_eq!(hb.json["drain_required"], true);
    assert_eq!(hb.json["preempt_round"], p_round);

    // Inject device_release_conflict -> R2 default-deny returns 409 quarantine_requires_verification!
    assert_eq!(raw_req(port, "POST", "/v1/compute/_test/fault", &auth, r#"{"action":"device_release_conflict","op":"preempt_ack","count":1}"#).status, 200);
    let ack_bad = raw_req(
        port,
        "POST",
        &format!("/v1/compute/leases/{lease_id}/preempt-ack"),
        &[("Authorization", mcp_hdr)],
        &json!({
            "generation": p_gen,
            "fencing_token": tok,
            "preempt_round": p_round,
            "checkpoint_ref": "ckpt-9",
            "release_evidence": { "worker_stopped": true, "stopped_at_ms": 100_000, "evidence_id": "ev-ack-bad" }
        }).to_string(),
    );
    assert_eq!(ack_bad.status, 409, "{}", ack_bad.json);
    assert_eq!(ack_bad.json["code"], "quarantine_requires_verification");
    assert_eq!(ack_bad.json["quarantined"], true);
    assert_eq!(ack_bad.json["gpu_released"], false);
    assert_eq!(ack_bad.json["lease"]["state"], "RELEASING");

    let ledger = raw_req(port, "GET", "/v1/compute/_test/ledger?round_id=r1&case_id=v101&seed=10101", &auth, "");
    assert_eq!(ledger.status, 200);
    assert_eq!(ledger.json["run_id"], "run-v101-test");
    assert_eq!(ledger.json["round_id"], "r1");
    assert_eq!(ledger.json["case_id"], "v101");
    assert_eq!(ledger.json["seed"], 10101);
    assert_eq!(ledger.json["gpus"][0]["state"], "QUARANTINED");
    assert_eq!(ledger.json["receipts"].as_array().map(Vec::len), Some(1));
    assert_eq!(ledger.json["invariants"]["status"], "PASS");

    daemon.stop();
}

#[test]
fn compute_v101_virtual_clock_persists_across_restart_for_expiry_recovery() {
    let tmp = TempDir::new().expect("tempdir");
    let (lease_id, job_id) = {
        let d1 = spawn_test_control_daemon(&tmp, "run-vclk-1");
        let port = d1.port();
        let admin = format!("Bearer {}", d1.control_token());
        let auth = [("Authorization", admin.as_str())];
        assert_eq!(
            raw_req(port, "POST", "/v1/compute/_test/clock/advance", &auth, r#"{"set_now_ms":500000}"#).status,
            200
        );
        let reg = json!({
            "node": sample_node("n1", ResourceState::Idle, false, 500_000),
            "gpus": [sample_gpu("n1", "GPU-VC1", ResourceState::Idle, 8192, 500_000)],
        });
        assert_eq!(raw_req(port, "POST", "/v1/compute/nodes/register", &auth, &reg.to_string()).status, 200);
        let mut req = sample_request("vclk-j1", CallerSystem::Sms, ComputePriority::P2, 4096);
        req.scheduling.ttl_ms = 5_000;
        req.scheduling.grace_period_ms = 2_000;
        let sub = raw_req(
            port,
            "POST",
            "/v1/compute/jobs",
            &[("Authorization", admin.as_str()), ("Idempotency-Key", "k-vclk-1")],
            &serde_json::to_string(&req).unwrap(),
        );
        assert_eq!(sub.status, 201, "{}", sub.json);
        let lid = sub.json["lease"]["lease_id"].as_str().unwrap().to_string();
        let jid = sub.json["job_id"].as_str().unwrap().to_string();
        // Advance past ttl + grace (500_000 + 5_000 + 2_000 = 507_000 -> 510_000) before shutdown.
        let adv = raw_req(port, "POST", "/v1/compute/_test/clock/advance", &auth, r#"{"delta_ms":10000}"#);
        assert_eq!(adv.json["now_ms"], 510_000);
        d1.stop();
        (lid, jid)
    };

    // Restart on the same data dir; persisted virtual clock (510_000) must expire/revoke lease on startup.
    let d2 = spawn_test_control_daemon(&tmp, "run-vclk-2");
    let port2 = d2.port();
    let admin2 = format!("Bearer {}", d2.control_token());
    let auth2 = [("Authorization", admin2.as_str())];
    let ledger = raw_req(port2, "GET", "/v1/compute/_test/ledger", &auth2, "");
    assert_eq!(ledger.status, 200);
    assert_eq!(ledger.json["now_ms"], 510_000);
    let lease = ledger.json["leases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["lease_id"] == lease_id)
        .expect("lease present");
    assert_eq!(lease["state"], "REVOKED");
    let job = raw_req(port2, "GET", &format!("/v1/compute/jobs/{job_id}"), &auth2, "");
    assert_eq!(job.status, 200);
    assert_eq!(job.json["lease"]["state"], "REVOKED");
    d2.stop();
}

#[test]
fn compute_r2_evidence_isolation_recovery_and_barrier_both_orders() {
    let tmp = TempDir::new().expect("tempdir");
    let d1 = spawn_test_control_daemon(&tmp, "run-r2-http");
    let port = d1.port();
    let admin = format!("Bearer {}", d1.control_token());
    let auth = [("Authorization", admin.as_str())];
    let mcp = "Bearer mcp-v101";

    assert_eq!(raw_req(port, "POST", "/v1/compute/_test/clock/advance", &auth, r#"{"set_now_ms":200000}"#).status, 200);
    // Register 1 node with 2 GPUs (GPU-A, GPU-B).
    let mut g2 = sample_gpu("n1", "GPU-B", ResourceState::Idle, 8192, 200_000);
    g2.gpu_id = "gpu-n1-b".into();
    let reg = json!({
        "node": sample_node("n1", ResourceState::Idle, false, 200_000),
        "gpus": [sample_gpu("n1", "GPU-A", ResourceState::Idle, 8192, 200_000), g2],
    });
    assert_eq!(raw_req(port, "POST", "/v1/compute/nodes/register", &auth, &reg.to_string()).status, 200);

    // C17: Submit on GPU-A, try release with ONLY deprecated device_release_verified=true -> 409 quarantine.
    let valid_in_c17 = axon_core::sha256_hex(b"in-r2-c17");
    let mut req1 = sample_request("r2-c17", CallerSystem::Sms, ComputePriority::P2, 4096);
    req1.attempt_id = Some("att-1".into());
    req1.chunk_range = Some("0..9".into());
    req1.model_version = Some("bge-v1".into());
    req1.input_digest = Some(valid_in_c17.clone());
    let j1 = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-c17")], &serde_json::to_string(&req1).unwrap());
    assert_eq!(j1.status, 201, "{}", j1.json);
    let lid1 = j1.json["lease"]["lease_id"].as_str().unwrap().to_string();
    let jid1 = j1.json["job_id"].as_str().unwrap().to_string();
    let g1 = j1.json["lease"]["generation"].as_u64().unwrap();
    let t1 = j1.json["lease"]["fencing_token"].as_u64().unwrap();
    let q_gpu = j1.json["lease"]["gpu_uuids"][0].as_str().unwrap().to_string();
    let other_gpu = if q_gpu == "GPU-A" { "GPU-B" } else { "GPU-A" };

    // Receipt metadata mismatch -> 409 receipt_binding_mismatch & increments receipt_rejected_count.
    let bad_rcpt = json!({"job_id": jid1, "lease_id": lid1, "generation": g1, "fencing_token": t1, "attempt_id": "WRONG", "work_id": "work-r2-c17", "receipt_id": "rc-bad", "chunk_id": "1", "input_digest": valid_in_c17, "result_digest": axon_core::sha256_hex(b"res"), "input_version": "v1", "model_version": "bge-v1"});
    let bad_resp = raw_req(port, "POST", &format!("/v1/compute/jobs/{jid1}/receipts"), &[("Authorization", mcp)], &bad_rcpt.to_string());
    assert_eq!(bad_resp.status, 409, "{}", bad_resp.json);
    assert_eq!(bad_resp.json["code"], "receipt_binding_mismatch");

    let miss_rel = raw_req(port, "POST", &format!("/v1/compute/leases/{lid1}/release"), &[("Authorization", mcp)], &json!({"generation": g1, "fencing_token": t1, "device_release_verified": true}).to_string());
    assert_eq!(miss_rel.status, 409, "{}", miss_rel.json);
    assert_eq!(miss_rel.json["code"], "quarantine_requires_verification");

    // C19: Non-admin rejected on verify-recover; verified:false rejected; node & sibling GPU remain IDLE.
    assert_eq!(raw_req(port, "POST", &format!("/v1/compute/gpus/{q_gpu}/verify-recover"), &[("Authorization", mcp)], r#"{"verified":true,"reason":"nope"}"#).status, 401);
    assert_eq!(raw_req(port, "POST", &format!("/v1/compute/gpus/{q_gpu}/verify-recover"), &auth, r#"{"verified":false,"reason":"check"}"#).status, 409);
    let rec_ok = raw_req(port, "POST", &format!("/v1/compute/gpus/{q_gpu}/verify-recover"), &auth, r#"{"verified":true,"reason":"clean"}"#);
    assert_eq!(rec_ok.status, 200, "{}", rec_ok.json);
    assert_eq!(rec_ok.json["idempotent_noop"], false);
    let rec_dup = raw_req(port, "POST", &format!("/v1/compute/gpus/{q_gpu}/recover"), &auth, r#"{"verified":true,"reason":"repeat"}"#);
    assert_eq!(rec_dup.status, 200);
    assert_eq!(rec_dup.json["idempotent_noop"], true);
    let ledger = raw_req(port, "GET", "/v1/compute/_test/ledger", &auth, "");
    assert_eq!(ledger.json["nodes"][0]["state"], "IDLE");
    assert_eq!(ledger.json["gpus"].as_array().unwrap().iter().find(|g| g["gpu_uuid"] == other_gpu).unwrap()["state"], "IDLE");
    assert!(ledger.json["receipt_rejected_count"].as_i64().unwrap() >= 1);

    // C21: Deterministic HTTP barrier cancel_before_dispatch (fill both GPUs first, queue 3rd).
    let b1 = sample_request("blk-1", CallerSystem::Sms, ComputePriority::P3, 4096);
    let b2 = sample_request("blk-2", CallerSystem::Sms, ComputePriority::P3, 4096);
    let l_b1 = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-b1")], &serde_json::to_string(&b1).unwrap());
    let l_b2 = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-b2")], &serde_json::to_string(&b2).unwrap());
    assert_eq!(l_b1.status, 201, "{}", l_b1.json);
    assert_eq!(l_b2.status, 201, "{}", l_b2.json);

    let q_req = sample_request("bar-q1", CallerSystem::Sms, ComputePriority::P3, 4096);
    let qr = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-bq1")], &serde_json::to_string(&q_req).unwrap());
    assert_eq!(qr.status, 202);
    let q_id = qr.json["job_id"].as_str().unwrap().to_string();

    // Free one GPU so dispatch-queued could pick up bar-q1 if cancel didn't win.
    let rel_b1 = raw_req(port, "POST", &format!("/v1/compute/leases/{}/release", l_b1.json["lease"]["lease_id"].as_str().unwrap()), &[("Authorization", mcp)], &json!({"generation": l_b1.json["lease"]["generation"], "fencing_token": l_b1.json["lease"]["fencing_token"], "release_evidence": {"worker_stopped": true, "stopped_at_ms": 200_000, "evidence_id": "ev-b1"}}).to_string());
    assert_eq!(rel_b1.status, 200, "{}", rel_b1.json);

    assert_eq!(raw_req(port, "POST", "/v1/compute/_test/barrier", &auth, &json!({"action": "arm", "scenario": "cancel_before_dispatch", "job_id": q_id, "timeout_ms": 3000}).to_string()).status, 200);
    let (a1, a2) = (admin.clone(), admin.clone());
    let q_id_c = q_id.clone();
    let t_cancel = std::thread::spawn(move || raw_req(port, "POST", &format!("/v1/compute/jobs/{q_id_c}/cancel"), &[("Authorization", a1.as_str())], "{}"));
    let t_disp = std::thread::spawn(move || raw_req(port, "POST", "/v1/compute/_test/dispatch-queued", &[("Authorization", a2.as_str())], "{}"));
    let rc = t_cancel.join().unwrap();
    let rd = t_disp.join().unwrap();
    assert_eq!(rc.status, 200, "{}", rc.json);
    assert_eq!(rc.json["job"]["state"], "CANCELLED");
    assert_eq!(rd.json["dispatched"].as_array().map(Vec::len), Some(0));

    // C21: dispatch_before_cancel (fill b1, queue bar-q3, release b1, dispatch wins -> cancel sees bound job & demands fencing).
    let b3 = sample_request("blk-3", CallerSystem::Sms, ComputePriority::P3, 4096);
    let l_b3 = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-b3")], &serde_json::to_string(&b3).unwrap());
    assert_eq!(l_b3.status, 201);
    let q_req3 = sample_request("bar-q3", CallerSystem::Sms, ComputePriority::P3, 4096);
    let qr3 = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-bq3")], &serde_json::to_string(&q_req3).unwrap());
    assert_eq!(qr3.status, 202);
    let q3_id = qr3.json["job_id"].as_str().unwrap().to_string();
    let rel_b3 = raw_req(port, "POST", &format!("/v1/compute/leases/{}/release", l_b3.json["lease"]["lease_id"].as_str().unwrap()), &[("Authorization", mcp)], &json!({"generation": l_b3.json["lease"]["generation"], "fencing_token": l_b3.json["lease"]["fencing_token"], "release_evidence": {"worker_stopped": true, "stopped_at_ms": 200_000, "evidence_id": "ev-b3"}}).to_string());
    assert_eq!(rel_b3.status, 200);
    assert_eq!(raw_req(port, "POST", "/v1/compute/_test/barrier", &auth, &json!({"action": "arm", "scenario": "dispatch_before_cancel", "job_id": q3_id, "timeout_ms": 3000}).to_string()).status, 200);
    let (a3, a4) = (admin.clone(), admin.clone());
    let q3_c = q3_id.clone();
    let t_cancel2 = std::thread::spawn(move || raw_req(port, "POST", &format!("/v1/compute/jobs/{q3_c}/cancel"), &[("Authorization", a3.as_str())], "{}"));
    let t_disp2 = std::thread::spawn(move || raw_req(port, "POST", "/v1/compute/_test/dispatch-queued", &[("Authorization", a4.as_str())], "{}"));
    let rc2 = t_cancel2.join().unwrap();
    let rd2 = t_disp2.join().unwrap();
    assert_eq!(rd2.json["dispatched"].as_array().map(Vec::len), Some(1));
    assert_eq!(rc2.status, 400, "expected bound cancel to require dual fencing after dispatch won: {}", rc2.json);

    let tl = raw_req(port, "GET", "/v1/compute/_test/timeline?limit=50", &auth, "");
    assert_eq!(tl.status, 200);
    assert!(!tl.json["timeline_events"].as_array().unwrap().is_empty());
    d1.stop();
}

#[test]
fn compute_r3_sms_identity_gate_case_context_and_ledger_snapshots() {
    let tmp = TempDir::new().expect("tempdir");
    let d1 = spawn_test_control_daemon(&tmp, "run-r3-http");
    let port = d1.port();
    let admin = format!("Bearer {}", d1.control_token());
    let auth = [("Authorization", admin.as_str())];
    let mcp = "Bearer mcp-v101";

    let reg = json!({
        "node": sample_node("n1", ResourceState::Idle, false, wall_now_ms()),
        "gpus": [sample_gpu("n1", "GPU-R3-1", ResourceState::Idle, 8192, wall_now_ms())],
    });
    assert_eq!(raw_req(port, "POST", "/v1/compute/nodes/register", &auth, &reg.to_string()).status, 200);

    // Set active case context.
    let manifest_sha = axon_core::sha256_hex(b"r3-manifest");
    let cc = raw_req(port, "POST", "/v1/compute/_test/case-context", &auth, &json!({"round_id": "run1-fresh", "case_id": "C32", "seed": 10101, "contract_manifest_sha256": manifest_sha}).to_string());
    assert_eq!(cc.status, 200, "{}", cc.json);

    // C32: SMS missing attempt_id -> 400 on both /jobs and /leases, zero residue.
    let mut missing = sample_request("r3-miss", CallerSystem::Sms, ComputePriority::P2, 4096);
    missing.attempt_id = None;
    let j_bad = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-miss-1")], &serde_json::to_string(&missing).unwrap());
    assert_eq!(j_bad.status, 400);
    assert_eq!(j_bad.json["code"], "invalid_request");
    let l_bad = raw_req(port, "POST", "/v1/compute/leases", &[("Authorization", mcp), ("Idempotency-Key", "k-miss-2")], &serde_json::to_string(&missing).unwrap());
    assert_eq!(l_bad.status, 400);
    assert_eq!(raw_req(port, "GET", "/v1/compute/jobs/job-r3-miss", &[], "").status, 404);

    // Wrong JSON type for attempt_id -> 400 invalid_request.
    let mut wrong_type = serde_json::to_value(sample_request("r3-type", CallerSystem::Sms, ComputePriority::P2, 4096)).unwrap();
    wrong_type["attempt_id"] = json!(123);
    assert_eq!(raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-type")], &wrong_type.to_string()).status, 400);

    // Valid SMS submit + receipt -> check receipt_audits & unique snapshot_id.
    let good = sample_request("r3-ok", CallerSystem::Sms, ComputePriority::P2, 4096);
    let jr = raw_req(port, "POST", "/v1/compute/jobs", &[("Authorization", mcp), ("Idempotency-Key", "k-r3-ok")], &serde_json::to_string(&good).unwrap());
    assert_eq!(jr.status, 201, "{}", jr.json);
    assert!(jr.json["job"]["started_at_ms"].is_u64());

    let l1 = raw_req(port, "GET", "/v1/compute/_test/ledger?snapshot_kind=CASE", &auth, "");
    let l2 = raw_req(port, "GET", "/v1/compute/_test/ledger?snapshot_kind=ROUND_END", &auth, "");
    assert_eq!(l1.status, 200);
    assert_eq!(l2.status, 200);
    assert_ne!(l1.json["snapshot_id"], l2.json["snapshot_id"]);
    assert_eq!(l1.json["snapshot_kind"], "CASE");
    assert_eq!(l2.json["snapshot_kind"], "ROUND_END");
    assert_eq!(l1.json["round_id"], "run1-fresh");
    assert_eq!(l1.json["case_id"], "C32");
    assert_eq!(l1.json["seed"], 10101);
    assert_eq!(l1.json["contract_manifest_sha256"], manifest_sha);
    assert!(l1.json["event_seq"].is_u64());
    assert!(l1.json["receipt_audits"].is_array());
    assert!(l1.json["case_event_index"].is_object());
    d1.stop();
}

#[test]
fn r3_http_events_pagination_and_immutable_attribution_across_restart() {
    let tmp = TempDir::new().expect("tempdir");
    let d1 = spawn_test_control_daemon(&tmp, "run-x");
    let port = d1.port();
    let admin = format!("Bearer {}", d1.control_token());
    let auth = [("Authorization", admin.as_str())];
    let mcp = "Bearer mcp-v101";

    let now = wall_now_ms();
    let reg = json!({
        "node": sample_node("n1", ResourceState::Idle, false, now),
        "gpus": [sample_gpu("n1", "GPU-ATTR-1", ResourceState::Idle, 8192, now)],
    });
    assert_eq!(
        raw_req(port, "POST", "/v1/compute/nodes/register", &auth, &reg.to_string()).status,
        200
    );

    // Event #1 under (run-x, round_1, C01)
    assert_eq!(
        raw_req(
            port,
            "POST",
            "/v1/compute/_test/case-context",
            &auth,
            &json!({"round_id": "round_1", "case_id": "C01"}).to_string(),
        )
        .status,
        200
    );
    let req1 = sample_request("attr-c01", CallerSystem::Sms, ComputePriority::P2, 4096);
    let j1 = raw_req(
        port,
        "POST",
        "/v1/compute/jobs",
        &[("Authorization", mcp), ("Idempotency-Key", "k-attr-1")],
        &serde_json::to_string(&req1).unwrap(),
    );
    assert_eq!(j1.status, 201, "{}", j1.json);
    let lease1 = &j1.json["lease"];
    let job1_id = j1.json["job"]["job_id"].as_str().unwrap();
    let rcpt1_digest = req1
        .chunk_digests
        .as_ref()
        .and_then(|m| m.get("chunk-0"))
        .or(req1.input_digest.as_ref())
        .cloned()
        .unwrap();
    let rcpt1 = json!({
        "receipt_id": "rcpt-attr-c01",
        "job_id": job1_id,
        "lease_id": lease1["lease_id"],
        "generation": lease1["generation"],
        "fencing_token": lease1["fencing_token"],
        "work_id": req1.work_id,
        "attempt_id": req1.attempt_id,
        "input_version": req1.input_version,
        "model_version": req1.model_version,
        "chunk_id": "0",
        "input_digest": rcpt1_digest,
        "result_digest": axon_core::sha256_hex(b"res-c01"),
        "target_store": req1.target_store,
    });
    let r1 = raw_req(
        port,
        "POST",
        &format!("/v1/compute/jobs/{job1_id}/receipts"),
        &[("Authorization", mcp), ("Idempotency-Key", "kr-attr-1")],
        &rcpt1.to_string(),
    );
    assert_eq!(r1.status, 201, "{}", r1.json);

    // Switch to C02 and release lease1 (writes WORKER_STOP_ACK + DEVICE_RELEASE_VERIFIED under C02).
    assert_eq!(
        raw_req(
            port,
            "POST",
            "/v1/compute/_test/case-context",
            &auth,
            &json!({"round_id": "round_1", "case_id": "C02"}).to_string(),
        )
        .status,
        200
    );
    let rel1 = raw_req(
        port,
        "POST",
        &format!("/v1/compute/leases/{}/release", lease1["lease_id"].as_str().unwrap()),
        &[("Authorization", mcp)],
        &json!({
            "generation": lease1["generation"],
            "fencing_token": lease1["fencing_token"],
            "release_evidence": {"worker_stopped": true, "stopped_at_ms": now + 10, "evidence_id": "ev-attr-1"},
        })
        .to_string(),
    );
    assert_eq!(rel1.status, 200, "{}", rel1.json);

    // Switch to C05 and submit successor job (writes SUCCESSOR_LEASE_ISSUED under C05).
    assert_eq!(
        raw_req(
            port,
            "POST",
            "/v1/compute/_test/case-context",
            &auth,
            &json!({"round_id": "round_1", "case_id": "C05"}).to_string(),
        )
        .status,
        200
    );
    let req2 = sample_request("attr-c05", CallerSystem::Sms, ComputePriority::P2, 4096);
    let j2 = raw_req(
        port,
        "POST",
        "/v1/compute/jobs",
        &[("Authorization", mcp), ("Idempotency-Key", "k-attr-2")],
        &serde_json::to_string(&req2).unwrap(),
    );
    assert_eq!(j2.status, 201, "{}", j2.json);

    // Restart daemon on the same DB.
    d1.stop();
    let d2 = spawn_test_control_daemon(&tmp, "run-x");
    let port2 = d2.port();
    let admin2 = format!("Bearer {}", d2.control_token());
    let auth2 = [("Authorization", admin2.as_str())];

    // Switch active context to ROUND_END / null case_id.
    let ctx_end = raw_req(
        port2,
        "POST",
        "/v1/compute/_test/case-context",
        &auth2,
        &json!({"round_id": "ROUND_END", "case_id": null}).to_string(),
    );
    assert_eq!(ctx_end.status, 200, "{}", ctx_end.json);

    let full = raw_req(
        port2,
        "GET",
        "/v1/compute/_test/ledger?snapshot_kind=ROUND_END",
        &auth2,
        "",
    );
    assert_eq!(full.status, 200, "{}", full.json);
    let events = full.json["timeline_events"].as_array().unwrap();
    let total = events.len();
    assert!(total >= 4, "expected >=4 events, got {total}");
    assert_eq!(full.json["event_seq"].as_i64(), Some(total as i64));
    assert_eq!(full.json["timeline_events_total"].as_u64(), Some(total as u64));
    assert_eq!(full.json["has_more"], false);
    assert_eq!(full.json["events_truncated"], false);

    // Event #1 MUST retain write-time attribution (run-x, round_1, C01) and appear ONLY under C01.
    let ev1 = &events[0];
    assert_eq!(ev1["event_id"], 1);
    assert_eq!(ev1["run_id"], "run-x");
    assert_eq!(ev1["round_id"], "round_1");
    assert_eq!(ev1["case_id"], "C01");
    let idx = full.json["case_event_index"].as_object().unwrap();
    assert!(idx["C01"].as_array().unwrap().contains(&json!(1)));
    for (k, ids) in idx {
        if k != "C01" {
            assert!(
                !ids.as_array().unwrap().contains(&json!(1)),
                "event 1 leaked into case_event_index[{k}]"
            );
        }
    }
    assert!(!idx.contains_key("unattributed"), "no event should be unattributed: {idx:?}");

    // Paginated /v1/compute/_test/events endpoint returns true event_seq on every page.
    let mut after_id = 0_i64;
    let mut collected_ids = Vec::new();
    loop {
        let pg = raw_req(
            port2,
            "GET",
            &format!("/v1/compute/_test/events?after_id={after_id}&limit=2"),
            &auth2,
            "",
        );
        assert_eq!(pg.status, 200, "{}", pg.json);
        assert_eq!(pg.json["event_seq"].as_i64(), Some(total as i64));
        assert_eq!(pg.json["total_events"].as_u64(), Some(total as u64));
        let page_evs = pg.json["events"].as_array().unwrap();
        assert_eq!(pg.json["returned"].as_u64(), Some(page_evs.len() as u64));
        for e in page_evs {
            collected_ids.push(e["event_id"].as_i64().unwrap());
        }
        if pg.json["has_more"].as_bool() == Some(true) {
            after_id = pg.json["next_after_id"].as_i64().unwrap();
        } else {
            break;
        }
    }
    assert_eq!(collected_ids, (1..=(total as i64)).collect::<Vec<_>>());

    // Paginated /v1/compute/_test/ledger endpoint also preserves true event_seq and sets events_truncated.
    let lp = raw_req(
        port2,
        "GET",
        "/v1/compute/_test/ledger?events_after=0&events_limit=2",
        &auth2,
        "",
    );
    assert_eq!(lp.status, 200, "{}", lp.json);
    assert_eq!(lp.json["event_seq"].as_i64(), Some(total as i64));
    assert_eq!(lp.json["timeline_events_total"].as_u64(), Some(total as u64));
    assert_eq!(lp.json["events_returned"], 2);
    assert_eq!(lp.json["has_more"], true);
    assert_eq!(lp.json["events_truncated"], true);
    assert_eq!(lp.json["next_after_id"], 2);
    d2.stop();
}
