//! End-to-end CLI and loopback HTTP tests for `axon compute sim` and `axon compute mock-server`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};

const AXON_BIN: &str = env!("CARGO_BIN_EXE_axon");

struct MockServerGuard {
    child: Child,
    addr: String,
}

impl MockServerGuard {
    fn spawn(nodes: usize) -> Self {
        let mut child = Command::new(AXON_BIN)
            .args([
                "compute",
                "mock-server",
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--nodes",
                &nodes.to_string(),
                "--seed",
                "20261230",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn axon compute mock-server");
        let stdout = child.stdout.take().expect("mock-server stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("read readiness line from mock-server");
        let ready: Value = serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("invalid readiness JSON `{line}`: {e}"));
        assert_eq!(ready["ok"], true);
        assert_eq!(ready["nodes"], nodes);
        assert_eq!(ready["simulated"], true);
        let listening = ready["listening"]
            .as_str()
            .expect("listening url string")
            .to_string();
        let addr = listening
            .strip_prefix("http://")
            .expect("http loopback url")
            .to_string();
        assert!(addr.starts_with("127.0.0.1:"), "expected loopback addr, got {addr}");
        Self { child, addr }
    }

    fn request(&self, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
        let payload = body
            .map(|v| serde_json::to_string(v).expect("serialize body"))
            .unwrap_or_default();
        let mut stream = TcpStream::connect(&self.addr).expect("connect mock-server");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("set read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .expect("set write timeout");
        let raw_req = if payload.is_empty() {
            format!(
                "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                self.addr
            )
        } else {
            format!(
                "{method} {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                self.addr,
                payload.len()
            )
        };
        stream.write_all(raw_req.as_bytes()).expect("write request");
        stream.flush().expect("flush request");

        let mut resp = String::new();
        stream.read_to_string(&mut resp).expect("read response");
        let (head, body_str) = resp
            .split_once("\r\n\r\n")
            .unwrap_or_else(|| panic!("malformed HTTP response: {resp}"));
        let status_line = head.lines().next().expect("status line");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .expect("numeric status");
        let parsed: Value = serde_json::from_str(body_str)
            .unwrap_or_else(|e| panic!("invalid response JSON `{body_str}`: {e}"));
        (status, parsed)
    }

    fn get(&self, path: &str) -> (u16, Value) {
        self.request("GET", path, None)
    }

    fn post(&self, path: &str, body: &Value) -> (u16, Value) {
        self.request("POST", path, Some(body))
    }
}

impl Drop for MockServerGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn mock_server_end_to_end_sms_scm_contract() {
    let srv = MockServerGuard::spawn(7);

    // 1. Health & read-only inspection endpoints.
    let (status, health) = srv.get("/v1/compute/health");
    assert_eq!(status, 200);
    assert_eq!(health["ok"], true);
    assert_eq!(health["simulated"], true);
    assert_eq!(health["stale_node_ids"].as_array().unwrap().len(), 0);

    let (status, resources) = srv.get("/v1/compute/resources");
    assert_eq!(status, 200);
    assert_eq!(resources["max_single_gpu_vram_mib"], 8_192);
    assert_eq!(resources["total_non_contiguous_vram_mib"], 57_344);
    assert_eq!(resources["nodes"].as_array().unwrap().len(), 7);
    assert_eq!(resources["gpus"].as_array().unwrap().len(), 7);
    let note = resources["non_contiguous_vram_note"].as_str().unwrap();
    assert!(note.contains("56GB"));
    assert!(note.contains("7×8GB"));

    for ep in [
        "/v1/compute/overview",
        "/v1/compute/nodes",
        "/v1/compute/gpus",
        "/v1/compute/models",
        "/v1/compute/capabilities",
        "/v1/compute/queue",
        "/v1/compute/history",
        "/v1/compute/policy",
        "/v1/compute/metrics",
    ] {
        let (st, body) = srv.get(ep);
        assert_eq!(st, 200, "endpoint {ep} failed: {body}");
        assert_eq!(body["simulated"], true, "endpoint {ep} missing simulated:true");
    }

    let (st, adv) = srv.get("/v1/compute/advisories/power");
    assert_eq!(st, 200);
    assert_eq!(adv["recommended_only"], true);

    // 2. Preview is strictly zero side effects.
    let (_, leases_before) = srv.get("/v1/compute/leases");
    assert_eq!(leases_before["leases"].as_array().unwrap().len(), 0);

    let req_body = json!({
        "request_id": "sms-embed-01",
        "project_id": "sms-kb",
        "caller": "sms",
        "workload_type": "embedding",
        "priority": "P2",
        "work_id": "work-mock-01",
        "attempt_id": "attempt-mock-01",
        "input_version": "v1",
        "model_version": "1.0.0",
        "chunk_range": "chunk-0..chunk-3",
        "input_digest": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "resources": {
            "min_vram_mib": 1536,
            "gpu_count": 1,
            "cpu_cores": 2,
            "memory_mib": 2048,
            "exclusive_gpu": true
        },
        "scheduling": { "ttl_ms": 60000, "grace_period_ms": 10000 },
        "model_id": "bge-m3-embed"
    });
    let (st, preview) = srv.post("/v1/compute/preview", &req_body);
    assert_eq!(st, 200, "preview failed: {preview}");
    assert_eq!(preview["admitted"], true);
    assert_eq!(preview["side_effects"], false);
    assert_eq!(preview["simulated"], true);

    let (_, leases_after_preview) = srv.get("/v1/compute/leases");
    assert_eq!(leases_after_preview["leases"].as_array().unwrap().len(), 0);

    // 3. Lease lifecycle: acquire -> heartbeat -> renew -> stale fence 409 -> valid release.
    let (st, acq) = srv.post("/v1/compute/leases", &req_body);
    assert_eq!(st, 201, "acquire failed: {acq}");
    let lease_id = acq["lease"]["lease_id"].as_str().unwrap().to_string();
    let generation = acq["lease"]["generation"].as_u64().unwrap();
    let fencing_token = acq["lease"]["fencing_token"].as_u64().unwrap();
    let initial_expiry = acq["lease"]["expires_at_ms"].as_u64().unwrap();

    let (st, hb) = srv.post(
        &format!("/v1/compute/leases/{lease_id}/heartbeat"),
        &json!({ "generation": generation, "fencing_token": fencing_token }),
    );
    assert_eq!(st, 200, "heartbeat failed: {hb}");
    assert_eq!(hb["heartbeat"], true);

    let (st, renewed) = srv.post(
        &format!("/v1/compute/leases/{lease_id}/renew"),
        &json!({
            "generation": generation,
            "fencing_token": fencing_token,
            "extend_ttl_ms": 30000
        }),
    );
    assert_eq!(st, 200, "renew failed: {renewed}");
    assert!(renewed["lease"]["expires_at_ms"].as_u64().unwrap() > initial_expiry);

    let stale_token = fencing_token.saturating_sub(1);
    let (st, stale_renew) = srv.post(
        &format!("/v1/compute/leases/{lease_id}/renew"),
        &json!({ "generation": generation, "fencing_token": stale_token }),
    );
    assert_eq!(st, 409, "stale renew must return 409: {stale_renew}");
    assert_eq!(stale_renew["code"], "fencing_token_stale");

    let (st, stale_rel) = srv.post(
        &format!("/v1/compute/leases/{lease_id}/release"),
        &json!({ "generation": generation, "fencing_token": stale_token }),
    );
    assert_eq!(st, 409, "stale release must return 409: {stale_rel}");
    assert_eq!(stale_rel["code"], "fencing_token_stale");

    let (st, released) = srv.post(
        &format!("/v1/compute/leases/{lease_id}/release"),
        &json!({
            "generation": generation,
            "fencing_token": fencing_token,
            "reason": "test_done"
        }),
    );
    assert_eq!(st, 200, "release failed: {released}");
    assert_eq!(released["lease"]["state"], "RELEASED");
    assert_eq!(released["lease"]["worker_release_acked"], true);

    // 4. Oversized >8GB single-card request is honestly rejected.
    let big_req = json!({
        "request_id": "scm-too-big",
        "project_id": "scm-train",
        "caller": "scm",
        "workload_type": "sft_training",
        "priority": "P2",
        "resources": {
            "min_vram_mib": 12288,
            "gpu_count": 1,
            "cpu_cores": 2,
            "memory_mib": 2048,
            "exclusive_gpu": true
        }
    });
    let (st, big_prev) = srv.post("/v1/compute/preview", &big_req);
    assert!(matches!(st, 400 | 409 | 422), "unexpected status {st}: {big_prev}");
    assert_eq!(big_prev["code"], "insufficient_vram");

    let (st, big_acq) = srv.post("/v1/compute/leases", &big_req);
    assert!(matches!(st, 400 | 409 | 422), "unexpected status {st}: {big_acq}");
    assert_eq!(big_acq["code"], "insufficient_vram");

    // 5. Anti-privilege escalation: SMS cannot request P0.
    let p0_req = json!({
        "request_id": "sms-escalate",
        "project_id": "sms-kb",
        "caller": "sms",
        "workload_type": "embedding",
        "priority": "P0",
        "resources": { "min_vram_mib": 1024, "gpu_count": 1, "cpu_cores": 1, "memory_mib": 1024 }
    });
    let (st, esc) = srv.post("/v1/compute/leases", &p0_req);
    assert_eq!(st, 403, "expected 403 for P0 escalation: {esc}");

    // 6. Jobs lifecycle: submit -> get -> cancel -> double-cancel 409.
    let job_req = json!({
        "request_id": "scm-eval-01",
        "project_id": "scm-eval",
        "caller": "scm",
        "workload_type": "code_generation",
        "priority": "P2",
        "resources": { "min_vram_mib": 4096, "gpu_count": 1, "cpu_cores": 2, "memory_mib": 2048 }
    });
    let (st, submitted) = srv.post("/v1/compute/jobs", &job_req);
    assert_eq!(st, 201, "submit job failed: {submitted}");
    assert_eq!(submitted["outcome"], "dispatched");
    let job_id = submitted["job"]["job_id"].as_str().unwrap().to_string();

    let (st, fetched) = srv.get(&format!("/v1/compute/jobs/{job_id}"));
    assert_eq!(st, 200, "get job failed: {fetched}");
    assert_eq!(fetched["job"]["job_id"], job_id);

    let (st, cancelled) = srv.post(&format!("/v1/compute/jobs/{job_id}/cancel"), &json!({}));
    assert_eq!(st, 200, "cancel job failed: {cancelled}");
    assert_eq!(cancelled["job"]["state"], "CANCELLED");

    let (st, double_cancel) = srv.post(&format!("/v1/compute/jobs/{job_id}/cancel"), &json!({}));
    assert_eq!(st, 409, "double cancel must be rejected: {double_cancel}");

    let (st, missing_job) = srv.get("/v1/compute/jobs/does-not-exist");
    assert_eq!(st, 404, "missing job must return 404: {missing_job}");

    // 7. Simulate endpoint & simulated cluster power API compatibility.
    let (st, sim) = srv.post(
        "/v1/compute/simulate",
        &json!({ "nodes": 7, "seed": 20261230, "compare_baselines": false }),
    );
    assert_eq!(st, 200, "simulate failed: {sim}");
    assert_eq!(sim["simulated"], true);
    assert_eq!(sim["report"]["rejected_jobs"], 1);

    let (st, cluster) = srv.get("/cluster/status");
    assert_eq!(st, 200, "cluster status failed: {cluster}");
    assert_eq!(cluster["simulated"], true);
    assert_eq!(cluster["real_power_control"], false);
    assert_eq!(cluster["total_nodes"], 7);
    assert_eq!(cluster["online_nodes"], 7);

    for action in ["wake", "poweroff", "reboot"] {
        let (st, pw) = srv.post(&format!("/cluster/{action}"), &json!({ "node_id": "node-01" }));
        assert_eq!(st, 200, "power {action} failed: {pw}");
        assert_eq!(pw["simulated"], true);
        assert_eq!(pw["executed_real_power_action"], false);
        assert_eq!(pw["action"], action);
    }
}

#[test]
fn mock_server_rejects_non_loopback_host() {
    let output = Command::new(AXON_BIN)
        .args(["compute", "mock-server", "--host", "0.0.0.0", "--port", "0", "--nodes", "7"])
        .output()
        .expect("run axon compute mock-server with 0.0.0.0");
    assert!(!output.status.success(), "must refuse non-loopback bind");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("loopback"), "unexpected stderr: {stderr}");
}

#[test]
fn compute_sim_cli_compare_baselines_and_single_run_json() {
    let cmp_out = Command::new(AXON_BIN)
        .args([
            "compute",
            "sim",
            "--nodes",
            "7",
            "--seed",
            "20261230",
            "--compare-baselines",
            "--json",
        ])
        .output()
        .expect("run axon compute sim --compare-baselines --json");
    assert!(
        cmp_out.status.success(),
        "sim compare failed: {}",
        String::from_utf8_lossy(&cmp_out.stderr)
    );
    let cmp: Value = serde_json::from_slice(&cmp_out.stdout).expect("parse sim compare JSON");
    assert_eq!(cmp["ok"], true);
    assert_eq!(cmp["simulated"], true);
    let note = cmp["non_contiguous_vram_note"].as_str().unwrap();
    assert!(note.contains("56GB"));
    assert!(note.contains("7×8GB"));
    assert!(note.contains("非真实硬件验证"));
    let results = cmp["results"].as_array().expect("results array");
    assert_eq!(results.len(), 6);
    for r in results {
        assert_eq!(r["simulated"], true);
        assert_eq!(r["max_single_gpu_vram_mib"], 8_192);
        assert_eq!(r["total_non_contiguous_vram_mib"], 57_344);
        assert_eq!(r["rejected_jobs"], 1);
    }

    let single_out = Command::new(AXON_BIN)
        .args(["compute", "sim", "--nodes", "7", "--seed", "42", "--json"])
        .output()
        .expect("run axon compute sim --json");
    assert!(single_out.status.success());
    let single: Value = serde_json::from_slice(&single_out.stdout).expect("parse single sim JSON");
    assert_eq!(single["ok"], true);
    assert_eq!(single["simulated"], true);
    assert_eq!(single["node_count"], 7);

    let bad_nodes = Command::new(AXON_BIN)
        .args(["compute", "sim", "--nodes", "9", "--json"])
        .output()
        .expect("run axon compute sim --nodes 9");
    assert!(!bad_nodes.status.success());
}
