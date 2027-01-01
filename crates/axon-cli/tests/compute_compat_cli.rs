//! Integration tests for `axon compute compat-server` (AECP V1.0.1).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;

const AXON_BIN: &str = env!("CARGO_BIN_EXE_axon");

struct CompatServerGuard {
    child: Child,
    addr: String,
    control_token: String,
    mcp_token: String,
    instance_id: String,
    binary_sha256: String,
}

impl CompatServerGuard {
    fn spawn(data_dir: &Path, run_id: &str, enable_test_control: bool) -> Self {
        Self::spawn_with_topology(data_dir, run_id, 2, 1, "simulated", enable_test_control)
    }

    fn spawn_with_topology(
        data_dir: &Path,
        run_id: &str,
        nodes: usize,
        gpus_per_node: usize,
        verifier_mode: &str,
        enable_test_control: bool,
    ) -> Self {
        Self::spawn_exe(
            Path::new(AXON_BIN),
            data_dir,
            run_id,
            nodes,
            gpus_per_node,
            verifier_mode,
            None,
            enable_test_control,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_exe(
        exe_path: &Path,
        data_dir: &Path,
        run_id: &str,
        nodes: usize,
        gpus_per_node: usize,
        verifier_mode: &str,
        contract_manifest_sha256: Option<&str>,
        enable_test_control: bool,
    ) -> Self {
        let mut cmd = Command::new(exe_path);
        cmd.args([
            "compute",
            "compat-server",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--data-dir",
            data_dir.to_str().expect("utf8 data dir"),
            "--nodes",
            &nodes.to_string(),
            "--gpus-per-node",
            &gpus_per_node.to_string(),
            "--verifier-mode",
            verifier_mode,
            "--seed",
            "20261230",
            "--run-id",
            run_id,
        ]);
        if let Some(sha) = contract_manifest_sha256 {
            cmd.args(["--contract-manifest-sha256", sha]);
        }
        if enable_test_control {
            cmd.arg("--enable-test-control");
        }
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn axon compute compat-server");

        let stdout = child.stdout.take().expect("compat-server stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("read readiness line from compat-server");
        assert!(
            !line.trim().is_empty(),
            "compat-server exited before printing readiness JSON"
        );
        let ready: Value = serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("invalid readiness JSON `{line}`: {e}"));
        assert_eq!(ready["ok"], true);
        assert_eq!(ready["simulated"], true);
        assert_eq!(ready["run_id"], run_id);
        assert_eq!(ready["test_control_enabled"], enable_test_control);
        assert_eq!(ready["verifier_mode"], verifier_mode);
        assert_eq!(ready["gpus_per_node"], gpus_per_node);
        assert_eq!(ready["seed"], 20261230);
        match contract_manifest_sha256 {
            Some(sha) => assert_eq!(ready["contract_manifest_sha256"], sha),
            None => assert!(ready["contract_manifest_sha256"].is_null()),
        }
        let instance_id = ready["instance_id"]
            .as_str()
            .expect("instance_id")
            .to_string();
        assert!(!instance_id.is_empty(), "instance_id must be non-empty");
        let binary_sha256 = ready["binary_sha256"]
            .as_str()
            .expect("binary_sha256")
            .to_string();
        assert_eq!(binary_sha256.len(), 64, "binary_sha256 must be 64 hex chars");
        assert!(
            binary_sha256.chars().all(|c| c.is_ascii_hexdigit()),
            "binary_sha256 must be hex: {binary_sha256}"
        );
        let listening = ready["listening"].as_str().expect("listening URL");
        let addr = listening
            .strip_prefix("http://")
            .expect("http loopback url")
            .to_string();
        assert!(
            addr.starts_with("127.0.0.1:"),
            "expected loopback addr, got {addr}"
        );
        let control_token = ready["control_token"]
            .as_str()
            .expect("control_token")
            .to_string();
        let mcp_token = ready["mcp_token"].as_str().expect("mcp_token").to_string();
        assert!(!control_token.is_empty());
        assert!(!mcp_token.is_empty());
        assert_eq!(ready["port"].as_u64().expect("port") > 0, true);
        Self {
            child,
            addr,
            control_token,
            mcp_token,
            instance_id,
            binary_sha256,
        }
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> (u16, Value) {
        let payload = body
            .map(|v| serde_json::to_string(v).expect("serialize body"))
            .unwrap_or_default();
        let mut stream = TcpStream::connect(&self.addr).expect("connect compat-server");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .expect("write timeout");
        let mut raw = format!("{method} {path} HTTP/1.1\r\nHost: {}\r\n", self.addr);
        for (k, v) in headers {
            raw.push_str(&format!("{k}: {v}\r\n"));
        }
        if !payload.is_empty() {
            raw.push_str("Content-Type: application/json\r\n");
            raw.push_str(&format!("Content-Length: {}\r\n", payload.len()));
        }
        raw.push_str("Connection: close\r\n\r\n");
        raw.push_str(&payload);
        stream.write_all(raw.as_bytes()).expect("write request");
        stream.flush().expect("flush request");

        let mut resp = String::new();
        stream.read_to_string(&mut resp).expect("read response");
        let (head, body_str) = resp
            .split_once("\r\n\r\n")
            .unwrap_or_else(|| panic!("malformed HTTP response: {resp}"));
        let status: u16 = head
            .lines()
            .next()
            .expect("status line")
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .expect("numeric status");
        let parsed: Value = serde_json::from_str(body_str)
            .unwrap_or_else(|e| panic!("invalid JSON body `{body_str}`: {e}"));
        (status, parsed)
    }

    fn shutdown(mut self) {
        let auth = format!("Bearer {}", self.control_token);
        let (st, _) = self.request("POST", "/shutdown", &[("Authorization", &auth)], Some(&json!({})));
        assert_eq!(st, 200, "POST /shutdown must return 200");
        let status = self.child.wait().expect("wait for compat-server exit");
        assert!(status.success(), "compat-server must exit 0 after /shutdown, got {status}");
    }
}

impl Drop for CompatServerGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn compat_server_rejects_non_loopback_host() {
    let output = Command::new(AXON_BIN)
        .args([
            "compute",
            "compat-server",
            "--host",
            "0.0.0.0",
            "--port",
            "0",
            "--nodes",
            "2",
        ])
        .output()
        .expect("run compat-server with 0.0.0.0");
    assert!(!output.status.success(), "must refuse non-loopback bind");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("loopback"), "unexpected stderr: {stderr}");
}

#[test]
fn compat_server_gates_test_control_endpoints() {
    let tmp_disabled = TempDir::new().expect("tempdir");
    let srv_disabled = CompatServerGuard::spawn(tmp_disabled.path(), "run-disabled", false);
    let auth_disabled = format!("Bearer {}", srv_disabled.control_token);
    let (st, _) = srv_disabled.request(
        "GET",
        "/v1/compute/_test/ledger",
        &[("Authorization", &auth_disabled)],
        None,
    );
    assert_eq!(
        st, 404,
        "test-control ledger must be 404 when --enable-test-control is omitted"
    );
    srv_disabled.shutdown();

    let tmp_enabled = TempDir::new().expect("tempdir");
    let srv_enabled = CompatServerGuard::spawn(tmp_enabled.path(), "run-enabled", true);
    let (st_unauth, _) = srv_enabled.request("GET", "/v1/compute/_test/ledger", &[], None);
    assert_eq!(
        st_unauth, 401,
        "test-control ledger must reject unauthenticated requests with 401"
    );
    let auth_enabled = format!("Bearer {}", srv_enabled.control_token);
    let (st_auth, ledger) = srv_enabled.request(
        "GET",
        "/v1/compute/_test/ledger",
        &[("Authorization", &auth_enabled)],
        None,
    );
    assert_eq!(st_auth, 200, "authorized ledger failed: {ledger}");
    assert_eq!(ledger["ok"], true);
    assert_eq!(ledger["run_id"], "run-enabled");
    assert_eq!(ledger["nodes"].as_array().expect("nodes").len(), 2);
    assert_eq!(ledger["gpus"].as_array().expect("gpus").len(), 2);
    srv_enabled.shutdown();
}

#[test]
fn compat_server_persists_job_and_idempotency_across_restart() {
    let tmp = TempDir::new().expect("tempdir");
    let idem_key = "compat-restart-idem-001";
    let job_req = json!({
        "request_id": "compat-req-001",
        "project_id": "sms-compat",
        "caller": "sms",
        "workload_type": "embedding",
        "priority": "P2",
        "idempotency_key": idem_key,
        "work_id": "work-compat-01",
        "attempt_id": "attempt-compat-01",
        "input_version": "v1",
        "model_version": "1.0.0",
        "chunk_range": "chunk-0..chunk-3",
        "input_digest": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "resources": {
            "min_vram_mib": 1536,
            "preferred_vram_mib": null,
            "gpu_count": 1,
            "cpu_cores": 2,
            "memory_mib": 2048,
            "storage_mib": 0,
            "exclusive_gpu": true,
            "allow_cpu_fallback": false
        },
        "capabilities": {
            "required_precision": [],
            "required_backends": [],
            "required_tags": [],
            "required_capabilities": [],
            "min_compute_capability": null,
            "require_checkpoint_support": false
        },
        "scheduling": {
            "mode_override": null,
            "preferred_node_id": null,
            "allowed_node_ids": [],
            "excluded_node_ids": [],
            "allow_preemption": false,
            "preemptible": true,
            "allow_wake_advisory": false,
            "max_wait_ms": null,
            "ttl_ms": 60000,
            "grace_period_ms": 10000
        },
        "data_scope": {
            "classification": "internal",
            "allow_remote_node": true,
            "allowed_zones": [],
            "content_ref_ids": []
        },
        "model_id": "bge-m3-embed",
        "checkpoint_interval_secs": null,
        "kernel_run_id": null
    });

    let original_job_id = {
        let srv = CompatServerGuard::spawn(tmp.path(), "run-restart-1", true);
        let auth = format!("Bearer {}", srv.mcp_token);
        let (st, created) = srv.request(
            "POST",
            "/v1/compute/jobs",
            &[
                ("Authorization", &auth),
                ("Idempotency-Key", idem_key),
                ("X-Axon-Caller", "sms"),
                ("X-Axon-Project-Id", "sms-compat"),
            ],
            Some(&job_req),
        );
        assert_eq!(st, 201, "initial submit failed: {created}");
        assert_eq!(created["outcome"], "dispatched");
        let job_id = created["job"]["job_id"].as_str().expect("job_id").to_string();
        assert!(tmp.path().join("aecp-compute.sqlite").is_file());
        srv.shutdown();
        job_id
    };

    // Restart on the SAME data-dir: DB seeding must NOT overwrite existing nodes/jobs/leases.
    let srv2 = CompatServerGuard::spawn(tmp.path(), "run-restart-2", true);
    let auth2 = format!("Bearer {}", srv2.mcp_token);
    let (st_get, fetched) = srv2.request(
        "GET",
        &format!("/v1/compute/jobs/{original_job_id}"),
        &[
            ("Authorization", &auth2),
            ("X-Axon-Caller", "sms"),
            ("X-Axon-Project-Id", "sms-compat"),
        ],
        None,
    );
    assert_eq!(st_get, 200, "job missing after restart: {fetched}");
    assert_eq!(fetched["job"]["job_id"], original_job_id);

    let (st_replay, replayed) = srv2.request(
        "POST",
        "/v1/compute/jobs",
        &[
            ("Authorization", &auth2),
            ("Idempotency-Key", idem_key),
            ("X-Axon-Caller", "sms"),
            ("X-Axon-Project-Id", "sms-compat"),
        ],
        Some(&job_req),
    );
    assert!(
        matches!(st_replay, 200 | 201 | 202),
        "unexpected replay status {st_replay}: {replayed}"
    );
    assert_eq!(
        replayed["job"]["job_id"], original_job_id,
        "idempotent replay after restart must return the exact same job_id"
    );
    srv2.shutdown();
}

#[test]
fn compat_server_r2_default_deny_release_and_isolated_gpu_recovery() {
    let tmp = TempDir::new().expect("tempdir");
    let idem_key = "compat-r2-quarantine-001";
    let job_req = json!({
        "request_id": "compat-r2-req-001",
        "project_id": "sms-r2",
        "caller": "sms",
        "workload_type": "embedding",
        "priority": "P2",
        "idempotency_key": idem_key,
        "work_id": "work-r2-01",
        "attempt_id": "attempt-r2-01",
        "input_version": "v1",
        "model_version": "1.0.0",
        "chunk_range": "chunk-0..chunk-3",
        "input_digest": "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
        "resources": {
            "min_vram_mib": 1536,
            "preferred_vram_mib": null,
            "gpu_count": 1,
            "cpu_cores": 2,
            "memory_mib": 2048,
            "storage_mib": 0,
            "exclusive_gpu": true,
            "allow_cpu_fallback": false
        },
        "capabilities": {
            "required_precision": [],
            "required_backends": [],
            "required_tags": [],
            "required_capabilities": [],
            "min_compute_capability": null,
            "require_checkpoint_support": false
        },
        "scheduling": {
            "mode_override": null,
            "preferred_node_id": null,
            "allowed_node_ids": [],
            "excluded_node_ids": [],
            "allow_preemption": false,
            "preemptible": true,
            "allow_wake_advisory": false,
            "max_wait_ms": null,
            "ttl_ms": 60000,
            "grace_period_ms": 10000
        },
        "data_scope": {
            "classification": "internal",
            "allow_remote_node": true,
            "allowed_zones": [],
            "content_ref_ids": []
        },
        "model_id": "bge-m3-embed",
        "checkpoint_interval_secs": null,
        "kernel_run_id": null
    });

    let (inst1, sha1, quarantined_gpu) = {
        let srv = CompatServerGuard::spawn_with_topology(
            tmp.path(),
            "run-r2-1",
            1,
            2,
            "simulated",
            true,
        );
        let auth = format!("Bearer {}", srv.mcp_token);
        let admin = format!("Bearer {}", srv.control_token);
        let (st, created) = srv.request(
            "POST",
            "/v1/compute/jobs",
            &[
                ("Authorization", &auth),
                ("Idempotency-Key", idem_key),
                ("X-Axon-Caller", "sms"),
                ("X-Axon-Project-Id", "sms-r2"),
            ],
            Some(&job_req),
        );
        assert_eq!(st, 201, "submit failed: {created}");
        let lease_id = created["lease"]["lease_id"].as_str().expect("lease_id");
        let generation = created["lease"]["generation"].as_u64().expect("generation");
        let fencing_token = created["lease"]["fencing_token"]
            .as_u64()
            .expect("fencing_token");
        let gpu_uuid = created["lease"]["gpu_uuids"][0]
            .as_str()
            .expect("gpu_uuid")
            .to_string();

        // Missing release_evidence (even with deprecated client device_release_verified:true) MUST quarantine.
        let (st_rel, rel_body) = srv.request(
            "POST",
            &format!("/v1/compute/leases/{lease_id}/release"),
            &[
                ("Authorization", &auth),
                ("X-Axon-Caller", "sms"),
                ("X-Axon-Project-Id", "sms-r2"),
            ],
            Some(&json!({
                "generation": generation,
                "fencing_token": fencing_token,
                "device_release_verified": true,
                "reason": "missing_evidence_test"
            })),
        );
        assert_eq!(st_rel, 409, "missing evidence must return 409: {rel_body}");
        assert_eq!(rel_body["code"], "quarantine_requires_verification");
        assert_eq!(rel_body["quarantined"], true);

        let (st_led, led) = srv.request(
            "GET",
            "/v1/compute/_test/ledger",
            &[("Authorization", &admin)],
            None,
        );
        assert_eq!(st_led, 200, "ledger failed: {led}");
        assert_eq!(led["nodes"].as_array().expect("nodes").len(), 1);
        assert_eq!(led["nodes"][0]["node_id"], "node-compat-01");
        assert_eq!(led["nodes"][0]["state"], "IDLE");
        let gpus = led["gpus"].as_array().expect("gpus");
        assert_eq!(gpus.len(), 2);
        let q_gpu = gpus.iter().find(|g| g["gpu_uuid"] == gpu_uuid).expect("q gpu");
        let s_gpu = gpus.iter().find(|g| g["gpu_uuid"] != gpu_uuid).expect("sibling gpu");
        assert_eq!(q_gpu["state"], "QUARANTINED");
        assert_eq!(s_gpu["state"], "IDLE");

        let info = (srv.instance_id.clone(), srv.binary_sha256.clone(), gpu_uuid);
        srv.shutdown();
        info
    };

    // Restart preserves QUARANTINED state and assigns a distinct instance_id with the same binary_sha256.
    let srv2 = CompatServerGuard::spawn_with_topology(
        tmp.path(),
        "run-r2-2",
        1,
        2,
        "simulated",
        true,
    );
    assert_ne!(srv2.instance_id, inst1, "each start must generate a unique instance_id");
    assert_eq!(srv2.binary_sha256, sha1);
    let admin2 = format!("Bearer {}", srv2.control_token);

    let (st_led2, led2) = srv2.request(
        "GET",
        "/v1/compute/_test/ledger",
        &[("Authorization", &admin2)],
        None,
    );
    assert_eq!(st_led2, 200);
    let gpus2 = led2["gpus"].as_array().expect("gpus2");
    assert_eq!(gpus2.len(), 2, "restart must not duplicate seeded GPUs");
    assert_eq!(
        gpus2
            .iter()
            .find(|g| g["gpu_uuid"] == quarantined_gpu)
            .expect("q gpu after restart")["state"],
        "QUARANTINED"
    );

    // Non-admin recovery must be rejected (401/403).
    let (st_unauth, _) = srv2.request(
        "POST",
        &format!("/v1/compute/gpus/{quarantined_gpu}/verify-recover"),
        &[],
        Some(&json!({ "verified": true, "reason": "unauth" })),
    );
    assert!(matches!(st_unauth, 401 | 403), "expected 401/403, got {st_unauth}");

    // Admin verified recovery restores ONLY the quarantined GPU; node & sibling GPU remain IDLE.
    let (st_rec, rec) = srv2.request(
        "POST",
        &format!("/v1/compute/gpus/{quarantined_gpu}/verify-recover"),
        &[("Authorization", &admin2)],
        Some(&json!({
            "verified": true,
            "reason": "verified_offline_reset",
            "operator": "compat-test"
        })),
    );
    assert_eq!(st_rec, 200, "verify-recover failed: {rec}");
    assert_eq!(rec["idempotent_noop"], false);
    assert_eq!(rec["gpu"]["state"], "IDLE");

    // Repeat recovery must be idempotent_noop=true.
    let (st_rec2, rec2) = srv2.request(
        "POST",
        &format!("/v1/compute/gpus/{quarantined_gpu}/verify-recover"),
        &[("Authorization", &admin2)],
        Some(&json!({
            "verified": true,
            "reason": "verified_offline_reset_repeat",
            "operator": "compat-test"
        })),
    );
    assert_eq!(st_rec2, 200, "repeat verify-recover failed: {rec2}");
    assert_eq!(rec2["idempotent_noop"], true);

    let (st_led3, led3) = srv2.request(
        "GET",
        "/v1/compute/_test/ledger",
        &[("Authorization", &admin2)],
        None,
    );
    assert_eq!(st_led3, 200);
    assert_eq!(led3["nodes"][0]["state"], "IDLE");
    for g in led3["gpus"].as_array().expect("gpus3") {
        assert_eq!(g["state"], "IDLE", "gpu {} should be IDLE", g["gpu_uuid"]);
    }
    srv2.shutdown();
}

#[test]
fn compat_server_r3_sms_identity_case_context_and_relocated_binary() {
    let manifest_sha = "3274de7224498dc56b27cbcd8ecbd886cdb4ac6f24f34294d587d578f3635412";
    let relocated_dir = TempDir::new().expect("relocated exe tempdir");
    let relocated_exe = relocated_dir.path().join(if cfg!(windows) {
        "axon.exe"
    } else {
        "axon"
    });
    std::fs::copy(AXON_BIN, &relocated_exe).expect("copy axon binary to isolated dir");
    let expected_sha = axon_core::sha256_hex(
        &std::fs::read(&relocated_exe).expect("read copied binary bytes"),
    );

    let data_dir = TempDir::new().expect("data tempdir");
    let srv = CompatServerGuard::spawn_exe(
        &relocated_exe,
        data_dir.path(),
        "run-r3-1",
        2,
        1,
        "simulated",
        Some(manifest_sha),
        true,
    );
    assert_eq!(srv.binary_sha256, expected_sha);

    let auth = format!("Bearer {}", srv.mcp_token);
    let admin = format!("Bearer {}", srv.control_token);

    // (c) Relocated binary starts cleanly and serves /v1/compute/health.
    let (st_health, health) = srv.request("GET", "/v1/compute/health", &[], None);
    assert_eq!(st_health, 200, "health failed: {health}");
    assert_eq!(health["ok"], true);

    // (b) Set case context before running probes.
    let (st_ctx, ctx_resp) = srv.request(
        "POST",
        "/v1/compute/_test/case-context",
        &[("Authorization", &admin)],
        Some(&json!({
            "round_id": "run1-fresh",
            "case_id": "C32",
            "seed": 10101,
            "contract_manifest_sha256": manifest_sha
        })),
    );
    assert_eq!(st_ctx, 200, "case-context failed: {ctx_resp}");

    // (a) SMS request missing attempt_id must be rejected 400 with zero jobs/leases created.
    let bad_sms_req = json!({
        "request_id": "compat-r3-missing-attempt",
        "project_id": "sms-r3",
        "caller": "sms",
        "workload_type": "embedding",
        "priority": "P2",
        "idempotency_key": "r3-missing-attempt-001",
        "work_id": "work-r3-bad",
        "input_version": "v1",
        "model_version": "1.0.0",
        "chunk_range": "chunk-0..chunk-3",
        "input_digest": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "resources": {
            "min_vram_mib": 1536,
            "preferred_vram_mib": null,
            "gpu_count": 1,
            "cpu_cores": 2,
            "memory_mib": 2048,
            "storage_mib": 0,
            "exclusive_gpu": true,
            "allow_cpu_fallback": false
        },
        "capabilities": {
            "required_precision": [],
            "required_backends": [],
            "required_tags": [],
            "required_capabilities": [],
            "min_compute_capability": null,
            "require_checkpoint_support": false
        },
        "scheduling": {
            "mode_override": null,
            "preferred_node_id": null,
            "allowed_node_ids": [],
            "excluded_node_ids": [],
            "allow_preemption": false,
            "preemptible": true,
            "allow_wake_advisory": false,
            "max_wait_ms": null,
            "ttl_ms": 60000,
            "grace_period_ms": 10000
        },
        "data_scope": {
            "classification": "internal",
            "allow_remote_node": true,
            "allowed_zones": [],
            "content_ref_ids": []
        },
        "model_id": "bge-m3-embed",
        "checkpoint_interval_secs": null,
        "kernel_run_id": null
    });
    let (st_bad, bad_body) = srv.request(
        "POST",
        "/v1/compute/jobs",
        &[
            ("Authorization", &auth),
            ("Idempotency-Key", "r3-missing-attempt-001"),
            ("X-Axon-Caller", "sms"),
            ("X-Axon-Project-Id", "sms-r3"),
        ],
        Some(&bad_sms_req),
    );
    assert_eq!(st_bad, 400, "missing attempt_id must return 400: {bad_body}");
    assert_eq!(bad_body["code"], "invalid_request");

    let (st_led, led) = srv.request(
        "GET",
        "/v1/compute/_test/ledger?snapshot_kind=CASE",
        &[("Authorization", &admin)],
        None,
    );
    assert_eq!(st_led, 200, "ledger failed: {led}");
    assert_eq!(led["jobs"].as_array().expect("jobs").len(), 0);
    assert_eq!(led["leases"].as_array().expect("leases").len(), 0);
    assert!(led["snapshot_id"].as_str().is_some_and(|s| !s.is_empty()));
    assert_eq!(led["snapshot_kind"], "CASE");
    assert_eq!(led["round_id"], "run1-fresh");
    assert_eq!(led["case_id"], "C32");
    assert_eq!(led["seed"], 10101);
    assert!(led["event_seq"].is_u64() || led["event_seq"].is_i64());
    assert_eq!(led["contract_manifest_sha256"], manifest_sha);
    assert_eq!(led["binary_sha256"], expected_sha);
    assert!(led["case_event_index"].is_object());
    assert!(led["receipt_audits"].is_array());

    srv.shutdown();
}
