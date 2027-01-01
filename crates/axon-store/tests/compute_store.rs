//! Comprehensive concurrency, fencing, idempotency, recovery, and audit tests for `axon-store::compute`.

use std::sync::{Arc, Barrier};
use std::thread;

use axon_core::compute::{
    BATCH_DIGEST_ALGO_V1, CallerSystem, ComputeError, ComputeJobRecord, ComputeJobState,
    ComputePriority, ComputeReceiptRequest, DeviceReleaseStatus, DeviceVerificationRecord,
    GpuRecord, LeaseState, ModelRecord, ModelState, NodeRecord, PerfObservation, ReceiptVerdict,
    ResourceState, SchedulingMode, SchedulingPolicy, ScoringWeights, WorkerStopEvidence,
    WorkloadKind, compute_batch_digest_v1,
};
use axon_store::compute::{
    COUNTER_IDEMPOTENCY_HIT, COUNTER_RECEIPT_ACCEPTED, COUNTER_RECEIPT_REJECTED, ComputeStore,
    ControlFlags, GpuHeartbeat, IDEMPOTENCY_RETENTION_MS, JobFilter, LeaseAcquireRequest,
    NodeHeartbeat, ReleaseAckRequest, chunk_in_range, idempotency_scope,
};
use axon_store::SqliteStore;
use tempfile::tempdir;

fn sample_node(node_id: &str) -> NodeRecord {
    NodeRecord {
        node_id: node_id.to_string(),
        hostname: format!("{node_id}.local"),
        node_type: "gpu_worker".to_string(),
        operating_system: "linux".to_string(),
        state: ResourceState::Idle,
        cpu_model: "EPYC".to_string(),
        cpu_cores: 32,
        cpu_threads: 64,
        cpu_usage_pct: None,
        memory_total_mib: 131_072,
        memory_available_mib: 98_304,
        network_status: "online".to_string(),
        capabilities: vec!["cuda".to_string()],
        worker_version: Some("1.0.0".to_string()),
        last_heartbeat_ms: 1_000,
        resource_owner: None,
        enabled: true,
        maintenance_mode: false,
        power_controllable: false,
        idle_power_watts: None,
        max_power_watts: None,
        endpoint_id_ref: None,
        generation: 1,
        tags: vec!["lab".to_string()],
    }
}

fn sample_gpu(node_id: &str, gpu_uuid: &str, vram_mib: u64) -> GpuRecord {
    GpuRecord {
        gpu_id: format!("id-{gpu_uuid}"),
        gpu_uuid: gpu_uuid.to_string(),
        node_id: node_id.to_string(),
        gpu_model: "RTX-4090".to_string(),
        architecture: "Ada".to_string(),
        compute_capability: "8.9".to_string(),
        driver_version: "560.35".to_string(),
        cuda_version: "12.6".to_string(),
        vram_total_mib: vram_mib,
        vram_used_mib: 0,
        vram_available_mib: vram_mib,
        reserved_vram_mib: 0,
        gpu_utilization_pct: None,
        memory_utilization_pct: None,
        temperature_celsius: None,
        power_draw_watts: None,
        power_limit_watts: None,
        supported_precision: vec!["fp16".to_string(), "bf16".to_string()],
        supported_backends: vec!["cuda".to_string()],
        loaded_models: Vec::new(),
        active_workloads: Vec::new(),
        active_leases: Vec::new(),
        state: ResourceState::Idle,
        generation: 1,
        last_heartbeat_ms: 1_000,
        health_score: 100,
    }
}

fn lease_req(
    lease_id: &str,
    node_id: &str,
    gpu_uuids: Vec<&str>,
    vram_mib: u64,
    exclusive: bool,
) -> LeaseAcquireRequest {
    LeaseAcquireRequest {
        lease_id: lease_id.to_string(),
        request_id: format!("req-{lease_id}"),
        task_id: format!("task-{lease_id}"),
        project_id: "proj-aecp".to_string(),
        owner_id: "worker-1".to_string(),
        caller: CallerSystem::Synoe,
        node_id: node_id.to_string(),
        gpu_uuids: gpu_uuids.into_iter().map(str::to_string).collect(),
        resource_type: "gpu".to_string(),
        cpu_cores: 4,
        memory_mib: 8192,
        reserved_vram_mib: vram_mib,
        exclusive,
        priority: ComputePriority::P2,
        model_id: Some("qwen-7b".to_string()),
        ttl_ms: 10_000,
        grace_period_ms: 5_000,
        preemptible: true,
        checkpoint_supported: true,
        idempotency_key: None,
        kernel_run_id: None,
    }
}

#[test]
fn concurrent_exclusive_gpu_contention_allows_exactly_one_winner() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("aecp_contention.db");
    {
        let mut store = ComputeStore::open(&db_path).expect("open store");
        store.register_node(sample_node("node-1")).expect("node");
        store
            .upsert_gpu(sample_gpu("node-1", "GPU-ONLY-1", 24_576))
            .expect("gpu");
    }

    let threads = 8;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::new();
    for i in 0..threads {
        let path = db_path.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut s = ComputeStore::open(&path).expect("thread open");
            b.wait();
            let req = lease_req(&format!("lease-{i}"), "node-1", vec!["GPU-ONLY-1"], 8_192, true);
            s.acquire_lease(&req, 2_000)
        }));
    }

    let mut wins = Vec::new();
    let mut losses = 0usize;
    for h in handles {
        match h.join().expect("join") {
            Ok(lease) => wins.push(lease),
            Err(ComputeError::ResourceBusy { .. }) | Err(ComputeError::InsufficientVram { .. }) => {
                losses += 1;
            }
            Err(other) => panic!("unexpected contention error: {other:?}"),
        }
    }

    assert_eq!(wins.len(), 1, "exactly one exclusive lease must succeed");
    assert_eq!(losses, threads - 1);

    let store = ComputeStore::open(&db_path).expect("reopen");
    let reports = store.reconcile_gpu_vram().expect("reconcile");
    assert_eq!(reports.len(), 1);
    assert!(reports[0].consistent, "VRAM reconciliation must hold");
    assert_eq!(reports[0].lease_table_reserved_vram_mib, 8_192);
    assert_eq!(reports[0].blocking_lease_ids, vec![wins[0].lease_id.clone()]);
}

#[test]
fn multi_gpu_atomic_allocation_rolls_back_and_avoids_deadlock() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("aecp_multi_gpu.db");
    {
        let mut store = ComputeStore::open(&db_path).expect("open");
        store.register_node(sample_node("node-1")).expect("node");
        store
            .upsert_gpu(sample_gpu("node-1", "GPU-A", 16_384))
            .expect("gpu-a");
        store
            .upsert_gpu(sample_gpu("node-1", "GPU-B", 16_384))
            .expect("gpu-b");
        // Occupy GPU-A so requesting [GPU-B, GPU-A] must roll back GPU-B cleanly.
        let blocker = lease_req("lease-blocker", "node-1", vec!["GPU-A"], 8_192, true);
        store.acquire_lease(&blocker, 1_000).expect("blocker");
    }

    let mut store = ComputeStore::open(&db_path).expect("reopen");
    let multi = lease_req("lease-multi", "node-1", vec!["GPU-B", "GPU-A"], 4_096, true);
    let err = store
        .acquire_lease(&multi, 1_100)
        .expect_err("partial conflict must fail");
    assert!(matches!(err, ComputeError::ResourceBusy { .. }));

    // GPU-B must remain untouched and idle.
    let gpu_b = store.get_gpu("GPU-B").expect("get").expect("exists");
    assert_eq!(gpu_b.state, ResourceState::Idle);
    assert_eq!(gpu_b.reserved_vram_mib, 0);
    assert!(gpu_b.active_leases.is_empty());

    // Release blocker, then race two threads locking [GPU-A, GPU-B] vs [GPU-B, GPU-A].
    let blocker = store.get_lease("lease-blocker").expect("get").expect("exists");
    store
        .ack_release(
            &blocker.lease_id,
            blocker.generation,
            blocker.fencing_token,
            "done",
            1_200,
        )
        .expect("ack");

    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for (idx, gpus) in [vec!["GPU-A", "GPU-B"], vec!["GPU-B", "GPU-A"]]
        .into_iter()
        .enumerate()
    {
        let path = db_path.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut s = ComputeStore::open(&path).expect("open");
            b.wait();
            let req = lease_req(&format!("race-{idx}"), "node-1", gpus, 4_096, true);
            s.acquire_lease(&req, 1_300)
        }));
    }
    let results: Vec<_> = handles.into_iter().map(|h| h.join().expect("join")).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(results.iter().filter(|r| r.is_err()).count(), 1);
}

#[test]
fn idempotency_key_replays_identical_and_conflicts_on_mismatch() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu-1");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-2", 24_576))
        .expect("gpu-2");

    let mut req = lease_req("lease-idem", "node-1", vec!["GPU-2", "GPU-1"], 4_096, true);
    req.idempotency_key = Some("idem-key-1".to_string());
    let first = store.acquire_lease(&req, 1_000).expect("first");

    // Reordering gpu_uuids represents the exact same canonical request.
    let mut replay_req = req.clone();
    replay_req.gpu_uuids = vec!["GPU-1".to_string(), "GPU-2".to_string()];
    let second = store.acquire_lease(&replay_req, 1_500).expect("replay");
    assert_eq!(first.lease_id, second.lease_id);
    assert_eq!(first.fencing_token, second.fencing_token);

    // Same key with different payload must return IdempotencyConflict (HTTP 409).
    let mut conflict_req = req;
    conflict_req.reserved_vram_mib = 8_192;
    let err = store
        .acquire_lease(&conflict_req, 1_600)
        .expect_err("conflict");
    assert!(matches!(err, ComputeError::IdempotencyConflict { .. }));
    assert_eq!(err.http_status(), 409);
}

#[test]
fn fencing_token_monotonic_and_stale_or_expired_ops_rejected() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");

    let l1 = store
        .acquire_lease(&lease_req("l1", "node-1", vec!["GPU-1"], 4_096, false), 1_000)
        .expect("l1");
    let l2 = store
        .acquire_lease(&lease_req("l2", "node-1", vec!["GPU-1"], 4_096, false), 1_010)
        .expect("l2");
    assert!(l2.fencing_token > l1.fencing_token);

    // Stale token rejected for renew, submit_result_check, and ack_release.
    let err = store
        .renew_lease(&l1.lease_id, l1.generation, l1.fencing_token + 99, 5_000, 1_200)
        .expect_err("stale renew");
    assert!(matches!(err, ComputeError::FencingTokenStale { .. }));
    assert!(matches!(
        store.submit_result_check(&l1.lease_id, l1.generation + 1, l1.fencing_token, 1_200),
        Err(ComputeError::FencingTokenStale { .. })
    ));
    assert!(matches!(
        store.ack_release(&l1.lease_id, l1.generation, 999, "bad", 1_200),
        Err(ComputeError::FencingTokenStale { .. })
    ));

    // Valid renew extends expiry.
    let renewed = store
        .renew_lease(&l1.lease_id, l1.generation, l1.fencing_token, 5_000, 2_000)
        .expect("renew ok");
    assert_eq!(renewed.expires_at_ms, 16_000);
    assert!(
        store
            .submit_result_check(&l1.lease_id, l1.generation, l1.fencing_token, 15_000)
            .is_ok()
    );

    // Past expiry rejected.
    assert!(matches!(
        store.renew_lease(&l1.lease_id, l1.generation, l1.fencing_token, 1_000, 16_001),
        Err(ComputeError::LeaseExpired { .. })
    ));
    assert!(matches!(
        store.submit_result_check(&l1.lease_id, l1.generation, l1.fencing_token, 16_001),
        Err(ComputeError::LeaseExpired { .. })
    ));
}

#[test]
fn expired_unacked_lease_blocks_reallocation_then_quarantines_after_grace() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-Q", 24_576))
        .expect("gpu");

    let lease = store
        .acquire_lease(&lease_req("l-exp", "node-1", vec!["GPU-Q"], 12_000, true), 1_000)
        .expect("acquire");
    // expires_at_ms = 11_000, grace_deadline_ms = 16_000

    // Expired inside grace period -> EXPIRED, claim retained, reallocation BLOCKED.
    let r1 = store.reap_expired_leases(12_000).expect("reap 1");
    assert_eq!(r1.expired_lease_ids, vec!["l-exp"]);
    assert!(r1.revoked_lease_ids.is_empty());
    assert!(r1.quarantined_gpu_uuids.is_empty());
    assert!(matches!(
        store.acquire_lease(&lease_req("l-new", "node-1", vec!["GPU-Q"], 4_000, true), 12_100),
        Err(ComputeError::ResourceBusy { .. })
    ));

    // Past grace deadline without ack -> REVOKED and GPU QUARANTINED.
    let r2 = store.reap_expired_leases(16_001).expect("reap 2");
    assert_eq!(r2.revoked_lease_ids, vec!["l-exp"]);
    assert_eq!(r2.quarantined_gpu_uuids, vec!["GPU-Q"]);
    let gpu = store.get_gpu("GPU-Q").expect("get").expect("exists");
    assert_eq!(gpu.state, ResourceState::Quarantined);

    // Unverified recovery from Quarantined -> Idle must fail.
    assert!(matches!(
        store.transition_gpu_state("GPU-Q", ResourceState::Idle, 16_100, "auto", "sys", false, None, None),
        Err(ComputeError::QuarantineRequiresVerification { .. })
    ));

    // Late worker ack releases the claim but MUST NOT auto-recover Quarantined GPU.
    let acked = store
        .ack_release(
            &lease.lease_id,
            lease.generation,
            lease.fencing_token,
            "late cleanup",
            16_200,
        )
        .expect("late ack");
    assert!(acked.worker_release_acked);
    assert_eq!(acked.state, LeaseState::Revoked);
    let gpu_after_ack = store.get_gpu("GPU-Q").expect("get").expect("exists");
    assert_eq!(gpu_after_ack.state, ResourceState::Quarantined);
    assert_eq!(gpu_after_ack.reserved_vram_mib, 0);

    // Verified operator transition succeeds.
    let recovered = store
        .transition_gpu_state(
            "GPU-Q",
            ResourceState::Idle,
            16_300,
            "health probe passed",
            "operator",
            true,
            None,
            None,
        )
        .expect("verified recover");
    assert_eq!(recovered.state, ResourceState::Idle);
}

#[test]
fn restart_recovery_and_diskless_node_reregistration_preserve_state() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("aecp_restart.db");
    let lease_token;
    {
        let mut store = ComputeStore::open(&db_path).expect("open");
        store.register_node(sample_node("node-dl")).expect("node");
        store
            .upsert_gpu(sample_gpu("node-dl", "GPU-UUID-KEEP", 24_576))
            .expect("gpu");
        let l = store
            .acquire_lease(&lease_req("l-live", "node-dl", vec!["GPU-UUID-KEEP"], 6_000, true), 1_000)
            .expect("lease");
        lease_token = l.fencing_token;
    }

    // Reopen as if scheduler restarted.
    let mut store = ComputeStore::open(&db_path).expect("reopen");
    let recovery = store.recover_on_restart(2_000).expect("recover");
    assert_eq!(recovery.active_lease_ids, vec!["l-live"]);
    assert_eq!(recovery.retained_gpu_claims, 1);
    assert!(recovery.vram_mismatches.is_empty());

    // Diskless node reboots and re-registers with same gpu_uuid and zeroed local reserved_vram_mib.
    let node_after = store.register_node(sample_node("node-dl")).expect("re-reg node");
    assert!(node_after.generation >= 2);
    let fresh_gpu_report = sample_gpu("node-dl", "GPU-UUID-KEEP", 24_576);
    let gpu_after = store.upsert_gpu(fresh_gpu_report).expect("re-reg gpu");
    assert!(gpu_after.generation >= 3);
    assert_eq!(gpu_after.reserved_vram_mib, 6_000);
    assert_eq!(gpu_after.active_leases, vec!["l-live"]);

    // New fencing token after restart stays strictly greater than pre-restart token.
    let mut req = lease_req("l-after", "node-dl", vec![], 0, false);
    req.resource_type = "cpu".to_string();
    let l2 = store.acquire_lease(&req, 2_500).expect("cpu lease");
    assert!(l2.fencing_token > lease_token);
}

#[test]
fn preemption_rules_and_invalid_transitions_audited() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");

    // P0 cannot be preempted even if preemptible == true.
    let mut p0_req = lease_req("l-p0", "node-1", vec!["GPU-1"], 2_048, false);
    p0_req.priority = ComputePriority::P0;
    p0_req.preemptible = true;
    store.acquire_lease(&p0_req, 1_000).expect("p0");
    assert!(matches!(
        store.request_preempt("l-p0", "need vram", 1_100),
        Err(ComputeError::NotPreemptible { .. })
    ));

    // Non-preemptible P3 cannot be preempted.
    let mut np_req = lease_req("l-np", "node-1", vec!["GPU-1"], 2_048, false);
    np_req.priority = ComputePriority::P3;
    np_req.preemptible = false;
    store.acquire_lease(&np_req, 1_050).expect("np");
    assert!(matches!(
        store.request_preempt("l-np", "need vram", 1_150),
        Err(ComputeError::NotPreemptible { .. })
    ));

    // Preemptible P4 transitions to PREEMPT_REQUESTED with updated grace deadline.
    let mut pr_req = lease_req("l-pr", "node-1", vec!["GPU-1"], 2_048, false);
    pr_req.priority = ComputePriority::P4;
    pr_req.preemptible = true;
    store.acquire_lease(&pr_req, 1_080).expect("pr");
    let preempted = store
        .request_preempt("l-pr", "p1 arrived", 1_200)
        .expect("preempt");
    assert_eq!(preempted.state, LeaseState::PreemptRequested);
    assert_eq!(preempted.grace_deadline_ms, 6_200);

    // Self-transition rejected for node.
    assert!(matches!(
        store.transition_node_state(
            "node-1",
            ResourceState::Idle,
            1_300,
            "noop",
            "test",
            false,
            None,
            None
        ),
        Err(ComputeError::InvalidStateTransition { .. })
    ));

    let transitions = store
        .list_transitions(Some("lease"), Some("l-pr"), 10)
        .expect("transitions");
    assert!(transitions.len() >= 2);
}

#[test]
fn heartbeat_preserves_none_and_jobs_perf_policy_roundtrip() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");

    // Partial heartbeat leaves omitted optional fields as None.
    store
        .record_heartbeat(
            &NodeHeartbeat {
                node_id: "node-1".to_string(),
                timestamp_ms: 2_000,
                cpu_usage_pct: None,
                memory_available_mib: Some(90_000),
                network_status: None,
                worker_version: None,
            },
            &[GpuHeartbeat {
                gpu_uuid: "GPU-1".to_string(),
                timestamp_ms: 2_000,
                vram_used_mib: None,
                vram_available_mib: None,
                gpu_utilization_pct: Some(35),
                memory_utilization_pct: None,
                temperature_celsius: None,
                power_draw_watts: None,
                power_limit_watts: None,
                loaded_models: None,
                active_workloads: None,
                health_score: None,
            }],
        )
        .expect("heartbeat");
    let node = store.get_node("node-1").expect("get").expect("exists");
    assert_eq!(node.cpu_usage_pct, None);
    assert_eq!(node.memory_available_mib, 90_000);
    let gpu = store.get_gpu("GPU-1").expect("get").expect("exists");
    assert_eq!(gpu.gpu_utilization_pct, Some(35));
    assert_eq!(gpu.temperature_celsius, None);
    assert_eq!(gpu.power_draw_watts, None);

    // Model CRUD.
    let model = ModelRecord {
        model_id: "qwen-7b".to_string(),
        version: "1.0".to_string(),
        weights_sha256: None,
        quant_format: Some("awq".to_string()),
        precision: Some("int4".to_string()),
        context_len: Some(32_768),
        state: ModelState::Ready,
        vram_mib: 5_120,
        cold_start_ms: Some(4_500),
        tokens_per_sec: Some(65),
        unload_ms: None,
        lora_adapters: Vec::new(),
        compatible_gpus: vec!["RTX-4090".to_string()],
    };
    store.upsert_model(&model).expect("upsert model");
    assert_eq!(store.list_models().expect("list").len(), 1);
    assert_eq!(store.get_model("qwen-7b").expect("get"), Some(model));

    // Jobs CRUD, priority filtering, terminal state lock.
    let job = ComputeJobRecord {
        job_id: "job-1".to_string(),
        request_id: "req-1".to_string(),
        project_id: "proj-a".to_string(),
        caller: CallerSystem::Scm,
        workload_type: WorkloadKind::QloraTraining,
        priority: ComputePriority::P4,
        state: ComputeJobState::Queued,
        wait_reason: None,
        lease_id: None,
        node_id: None,
        gpu_uuids: Vec::new(),
        model_id: Some("qwen-7b".to_string()),
        progress_pct: Some(0),
        estimated_remaining_ms: None,
        created_at_ms: 1_000,
        updated_at_ms: 1_000,
        started_at_ms: None,
        completed_at_ms: None,
        error_code: None,
        error_message: None,
        kernel_run_id: None,
        work_id: None,
        attempt_id: None,
        requested_priority: ComputePriority::P4,
        effective_priority: ComputePriority::P4,
        checkpoint_ref: None,
        parent_job_id: None,
        latest_receipt_id: None,
        preempt_round: 0,
        input_version: None,
        model_version: None,
        chunk_range: None,
        input_digest: None,
        chunk_digests: None,
        batch_digest_algo: None,
        target_store: None,
    };
    store.upsert_job(&job).expect("upsert job");
    let listed = store
        .list_jobs(&JobFilter {
            caller: Some(CallerSystem::Scm),
            ..Default::default()
        })
        .expect("list jobs");
    assert_eq!(listed.len(), 1);
    let running = store
        .transition_job_state("job-1", ComputeJobState::Running, 2_000, "started", "sched")
        .expect("run");
    assert_eq!(running.started_at_ms, Some(2_000));
    let done = store
        .transition_job_state("job-1", ComputeJobState::Completed, 3_000, "ok", "worker")
        .expect("complete");
    assert_eq!(done.completed_at_ms, Some(3_000));
    assert!(matches!(
        store.transition_job_state("job-1", ComputeJobState::Running, 4_000, "bad", "worker"),
        Err(ComputeError::InvalidStateTransition { .. })
    ));

    // Perf observations & summary.
    assert!(
        store
            .summarize_perf(
                "node-1",
                "RTX-4090",
                WorkloadKind::LlmInference,
                Some("qwen-7b"),
                0
            )
            .expect("empty summary")
            .is_none()
    );
    for (idx, (dur, vram, watts, ok, oom)) in [
        (100, 5_000, Some(200), true, false),
        (200, 6_000, Some(250), true, false),
        (300, 7_000, None, false, true),
        (400, 6_500, Some(300), true, false),
    ]
    .into_iter()
    .enumerate()
    {
        store
            .record_perf(&PerfObservation {
                observation_id: format!("obs-{idx}"),
                node_id: "node-1".to_string(),
                gpu_model: "RTX-4090".to_string(),
                workload: WorkloadKind::LlmInference,
                model_id: Some("qwen-7b".to_string()),
                duration_ms: dur,
                peak_vram_mib: vram,
                avg_power_watts: watts,
                succeeded: ok,
                oom,
                recorded_at_ms: 1_000 + (idx as u64) * 100,
            })
            .expect("record perf");
    }
    let summary = store
        .summarize_perf(
            "node-1",
            "RTX-4090",
            WorkloadKind::LlmInference,
            Some("qwen-7b"),
            0,
        )
        .expect("summary")
        .expect("some");
    assert_eq!(summary.sample_count, 4);
    assert_eq!(summary.p50_ms, 200);
    assert_eq!(summary.p95_ms, 400);
    assert_eq!(summary.p99_ms, 400);
    assert_eq!(summary.peak_vram_mib, 7_000);
    assert_eq!(summary.avg_power_watts, Some(250));
    assert_eq!(summary.oom_rate_bps, 2_500);
    assert_eq!(summary.failure_rate_bps, 2_500);

    // Policy and control flags stay synchronized.
    let policy = SchedulingPolicy {
        mode: SchedulingMode::TrainingFirst,
        weights: ScoringWeights::for_mode(SchedulingMode::TrainingFirst),
        ..SchedulingPolicy::default()
    };
    store.set_policy(&policy, 5_000).expect("set policy");
    assert_eq!(store.get_policy().expect("get policy"), policy);
    store
        .set_control_flags(
            ControlFlags {
                scheduler_paused: true,
                background_enabled: false,
            },
            5_100,
        )
        .expect("flags");
    let flags = store.get_control_flags().expect("get flags");
    assert!(flags.scheduler_paused);
    assert!(!flags.background_enabled);
    let synced = store.get_policy().expect("get synced");
    assert!(synced.scheduler_paused);
    assert!(!synced.background_enabled);
}

#[test]
fn read_only_store_rejects_all_writes_and_coexists_with_kernel_tables() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("shared_axon.db");

    // Initialize existing kernel store first, then AECP store on the same database file.
    {
        let _kernel = SqliteStore::open(&db_path).expect("kernel open");
        let mut compute = ComputeStore::open(&db_path).expect("compute open");
        compute.register_node(sample_node("node-ro")).expect("node");
    }

    let mut ro = ComputeStore::open_read_only(&db_path).expect("open ro");
    assert!(ro.is_read_only());
    assert_eq!(ro.list_nodes().expect("read nodes").len(), 1);
    assert!(ro.get_policy().is_ok());

    assert!(ro.register_node(sample_node("node-2")).is_err());
    assert!(ro.upsert_gpu(sample_gpu("node-ro", "GPU-RO", 8_192)).is_err());
    assert!(
        ro.acquire_lease(&lease_req("l-ro", "node-ro", vec![], 0, false), 1_000)
            .is_err()
    );
    assert!(
        ro.set_control_flags(
            ControlFlags {
                scheduler_paused: true,
                background_enabled: false,
            },
            1_000
        )
        .is_err()
    );
    assert!(
        ro.record_perf(&PerfObservation {
            observation_id: "obs-ro".to_string(),
            node_id: "node-ro".to_string(),
            gpu_model: "RTX-4090".to_string(),
            workload: WorkloadKind::Embedding,
            model_id: None,
            duration_ms: 50,
            peak_vram_mib: 1_024,
            avg_power_watts: None,
            succeeded: true,
            oom: false,
            recorded_at_ms: 1_000,
        })
        .is_err()
    );

    // Ensure kernel table `runs` is still intact and empty.
    let run_count: i64 = ro
        .connection()
        .query_row("SELECT COUNT(*) FROM runs", [], |r| r.get(0))
        .expect("runs table intact");
    assert_eq!(run_count, 0);
}

#[test]
fn list_leases_orders_by_fencing_token_and_filters_state_node() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-a")).expect("node-a");
    store.register_node(sample_node("node-b")).expect("node-b");
    store
        .upsert_gpu(sample_gpu("node-a", "GPU-A", 8_192))
        .expect("gpu-a");
    store
        .upsert_gpu(sample_gpu("node-b", "GPU-B", 8_192))
        .expect("gpu-b");

    let l1 = store
        .acquire_lease(&lease_req("l-z", "node-a", vec!["GPU-A"], 2_048, false), 1_000)
        .expect("l1");
    let l2 = store
        .acquire_lease(&lease_req("l-a", "node-b", vec!["GPU-B"], 2_048, false), 1_100)
        .expect("l2");
    let l3 = store
        .acquire_lease(&lease_req("l-m", "node-a", vec!["GPU-A"], 2_048, false), 1_200)
        .expect("l3");
    store
        .ack_release(&l2.lease_id, l2.generation, l2.fencing_token, "done", 1_300)
        .expect("ack l2");

    let all = store.list_leases(None, None).expect("list all");
    let ids: Vec<&str> = all.iter().map(|l| l.lease_id.as_str()).collect();
    assert_eq!(ids, vec!["l-z", "l-a", "l-m"]);
    assert!(l1.fencing_token < l2.fencing_token && l2.fencing_token < l3.fencing_token);

    let active_a = store
        .list_leases(Some(LeaseState::Active), Some("node-a"))
        .expect("active node-a");
    let active_a_ids: Vec<&str> = active_a.iter().map(|l| l.lease_id.as_str()).collect();
    assert_eq!(active_a_ids, vec!["l-z", "l-m"]);

    let released_b = store
        .list_leases(Some(LeaseState::Released), Some("node-b"))
        .expect("released node-b");
    assert_eq!(released_b.len(), 1);
    assert_eq!(released_b[0].lease_id, "l-a");
}

fn sample_job(
    job_id: &str,
    caller: CallerSystem,
    project_id: &str,
    state: ComputeJobState,
) -> ComputeJobRecord {
    ComputeJobRecord {
        job_id: job_id.to_string(),
        request_id: format!("req-{job_id}"),
        project_id: project_id.to_string(),
        caller,
        workload_type: WorkloadKind::Embedding,
        priority: ComputePriority::P3,
        state,
        wait_reason: None,
        lease_id: None,
        node_id: None,
        gpu_uuids: Vec::new(),
        model_id: Some("bge-m3".to_string()),
        progress_pct: None,
        estimated_remaining_ms: None,
        created_at_ms: 1_000,
        updated_at_ms: 1_000,
        started_at_ms: None,
        completed_at_ms: None,
        error_code: None,
        error_message: None,
        kernel_run_id: None,
        work_id: Some(format!("work-{job_id}")),
        attempt_id: Some(format!("att-{job_id}")),
        requested_priority: ComputePriority::P3,
        effective_priority: ComputePriority::P3,
        checkpoint_ref: None,
        parent_job_id: None,
        latest_receipt_id: None,
        preempt_round: 0,
        input_version: Some("v1".into()),
        model_version: Some("bge-m3@1.0".into()),
        chunk_range: Some("chunk-00..chunk-09".into()),
        input_digest: Some("a".repeat(64)),
        chunk_digests: None,
        batch_digest_algo: None,
        target_store: None,
    }
}

fn verified_dev_verif(id: &str, lease_id: &str, ts: u64) -> DeviceVerificationRecord {
    DeviceVerificationRecord {
        verification_id: id.to_string(),
        lease_id: Some(lease_id.to_string()),
        job_id: None,
        node_id: Some("node-1".to_string()),
        gpu_uuids: vec!["GPU-1".to_string()],
        verifier_mode: "simulated".to_string(),
        status: DeviceReleaseStatus::VerifiedReleased,
        verified: true,
        worker_stop_confirmed: true,
        device_free_confirmed: true,
        client_claimed_verified: Some(true),
        evidence_id: Some(format!("ev-{id}")),
        failure_reason: None,
        conflict_detail: None,
        verified_at_ms: ts,
    }
}

fn unverified_dev_verif(
    id: &str,
    lease_id: Option<&str>,
    status: DeviceReleaseStatus,
    reason: &str,
    ts: u64,
) -> DeviceVerificationRecord {
    DeviceVerificationRecord {
        verification_id: id.to_string(),
        lease_id: lease_id.map(str::to_string),
        job_id: None,
        node_id: Some("node-1".to_string()),
        gpu_uuids: vec!["GPU-1".to_string()],
        verifier_mode: "simulated".to_string(),
        status,
        verified: false,
        worker_stop_confirmed: false,
        device_free_confirmed: false,
        client_claimed_verified: Some(true),
        evidence_id: None,
        failure_reason: Some(reason.to_string()),
        conflict_detail: Some(reason.to_string()),
        verified_at_ms: ts,
    }
}

fn stop_ev(id: &str, stopped_at: u64, last_exec: u64) -> WorkerStopEvidence {
    WorkerStopEvidence {
        worker_stopped: true,
        stopped_at_ms: Some(stopped_at),
        last_valid_exec_at_ms: Some(last_exec),
        worker_ack_at_ms: Some(stopped_at + 10),
        evidence_id: Some(id.to_string()),
        evidence_timestamp_ms: Some(stopped_at + 10),
        checkpoint_ref: Some("ckpt://ev".to_string()),
        source: Some("sim_worker".to_string()),
    }
}

#[test]
fn cross_project_same_idempotency_key_and_v10_schema_migration() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");

    let mut req_a = lease_req("lease-a", "node-1", vec!["GPU-1"], 4_096, false);
    req_a.project_id = "proj-a".to_string();
    req_a.caller = CallerSystem::Sms;
    req_a.idempotency_key = Some("shared-idem-key".to_string());

    let mut req_b = lease_req("lease-b", "node-1", vec!["GPU-1"], 4_096, false);
    req_b.project_id = "proj-b".to_string();
    req_b.caller = CallerSystem::Sms;
    req_b.idempotency_key = Some("shared-idem-key".to_string());

    let la = store.acquire_lease(&req_a, 1_000).expect("proj-a lease");
    let lb = store.acquire_lease(&req_b, 1_010).expect("proj-b lease");
    assert_ne!(la.lease_id, lb.lease_id);
    assert!(lb.fencing_token > la.fencing_token);

    // Same project + same key + different payload => 409 conflict.
    let mut req_a_conflict = req_a;
    req_a_conflict.reserved_vram_mib = 8_192;
    let err = store
        .acquire_lease(&req_a_conflict, 1_020)
        .expect_err("conflict");
    assert!(matches!(err, ComputeError::IdempotencyConflict { .. }));

    // Simulate upgrading a legacy V1.0 DB where aecp_leases had idempotency_key TEXT UNIQUE.
    let dir = tempdir().expect("tempdir");
    let legacy_path = dir.path().join("legacy_v10.db");
    {
        let conn = rusqlite::Connection::open(&legacy_path).expect("open raw");
        conn.execute_batch(
            "CREATE TABLE aecp_leases (
                lease_id TEXT PRIMARY KEY,
                state TEXT NOT NULL,
                node_id TEXT NOT NULL,
                caller TEXT NOT NULL,
                expires_at_ms INTEGER NOT NULL CHECK (expires_at_ms >= 0),
                grace_deadline_ms INTEGER NOT NULL CHECK (grace_deadline_ms >= 0),
                generation INTEGER NOT NULL CHECK (generation >= 1),
                fencing_token INTEGER NOT NULL UNIQUE CHECK (fencing_token >= 1),
                worker_release_acked INTEGER NOT NULL DEFAULT 0 CHECK (worker_release_acked IN (0, 1)),
                idempotency_key TEXT UNIQUE,
                record_json TEXT NOT NULL
            );",
        )
        .expect("create legacy");
    }
    let mut migrated = ComputeStore::open(&legacy_path).expect("migrate");
    migrated.register_node(sample_node("n-m")).expect("node");
    migrated
        .upsert_gpu(sample_gpu("n-m", "G-M", 16_384))
        .expect("gpu");
    let mut r1 = lease_req("lm-1", "n-m", vec!["G-M"], 2_048, false);
    r1.project_id = "p1".into();
    r1.idempotency_key = Some("dup-key".into());
    let mut r2 = lease_req("lm-2", "n-m", vec!["G-M"], 2_048, false);
    r2.project_id = "p2".into();
    r2.idempotency_key = Some("dup-key".into());
    migrated.acquire_lease(&r1, 1_000).expect("p1");
    migrated.acquire_lease(&r2, 1_010).expect("p2");
}

#[test]
fn fencing_token_floor_above_2_pow_53_never_regresses() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 16_384))
        .expect("gpu");

    let floor = 9_007_199_254_740_992_u64; // 2^53
    assert_eq!(
        store.set_fencing_token_floor(floor, 1_000).expect("floor"),
        floor
    );
    // Attempted regression is ignored.
    assert_eq!(
        store.set_fencing_token_floor(42, 1_010).expect("no regress"),
        floor
    );
    let l1 = store
        .acquire_lease(&lease_req("l-big-1", "node-1", vec!["GPU-1"], 2_048, false), 1_020)
        .expect("l1");
    assert_eq!(l1.fencing_token, 9_007_199_254_740_993);
    let l2 = store
        .acquire_lease(&lease_req("l-big-2", "node-1", vec!["GPU-1"], 2_048, false), 1_030)
        .expect("l2");
    assert_eq!(l2.fencing_token, 9_007_199_254_740_994);
}

#[test]
fn receipt_lifecycle_ordering_replay_conflict_and_drain_rejection() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");
    store
        .set_fencing_token_floor(9_007_199_254_740_992, 1_000)
        .expect("floor");

    let mut lreq = lease_req("l-rcpt", "node-1", vec!["GPU-1"], 4_096, true);
    lreq.task_id = "job-rcpt".to_string();
    lreq.caller = CallerSystem::Sms;
    lreq.project_id = "proj-sms".to_string();
    lreq.preemptible = true;
    let job = sample_job("job-rcpt", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    let scope = idempotency_scope(CallerSystem::Sms, "proj-sms", "submit_job");
    let (bound_job, lease) = store
        .commit_dispatched_job_and_lease(
            &lreq,
            &job,
            &scope,
            Some("sub-1"),
            &"1".repeat(64),
            None,
            1_000,
        )
        .expect("dispatch");
    assert_eq!(bound_job.lease_id.as_deref(), Some("l-rcpt"));
    assert_eq!(lease.fencing_token, 9_007_199_254_740_993);

    let base_rcpt = ComputeReceiptRequest {
        job_id: "job-rcpt".into(),
        lease_id: lease.lease_id.clone(),
        generation: lease.generation,
        fencing_token: lease.fencing_token,
        attempt_id: "att-job-rcpt".into(),
        receipt_id: "rcpt-1".into(),
        chunk_id: "chunk-01".into(),
        input_digest: "a".repeat(64),
        result_digest: "b".repeat(64),
        model_version: Some("bge-m3@1.0".into()),
        manifest_digest: None,
        result_ref: Some("artifact://chunk-01".into()),
        checkpoint_ref: Some("ckpt://1".into()),
        idempotency_key: Some("rk-1".into()),
        work_id: Some("work-job-rcpt".into()),
        input_version: Some("v1".into()),
        target_store: None,
    };

    // Missing job -> 404.
    let mut missing = base_rcpt.clone();
    missing.job_id = "job-nope".into();
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-sms", &missing, 1_100),
        Err(ComputeError::JobNotFound { .. })
    ));

    // Wrong project -> 403.
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-other", &base_rcpt, 1_100),
        Err(ComputeError::PermissionDenied { .. })
    ));

    // Wrong lease_id -> 409 FencingTokenStale.
    let mut bad_lease = base_rcpt.clone();
    bad_lease.lease_id = "l-other".into();
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-sms", &bad_lease, 1_100),
        Err(ComputeError::FencingTokenStale { .. })
    ));

    // Stale fencing while active -> 409.
    let mut stale_tok = base_rcpt.clone();
    stale_tok.fencing_token -= 1;
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-sms", &stale_tok, 1_100),
        Err(ComputeError::FencingTokenStale { .. })
    ));

    // Valid first receipt accepted.
    let (rec, replayed) = store
        .accept_receipt(CallerSystem::Sms, "proj-sms", &base_rcpt, 1_200)
        .expect("accept");
    assert!(!replayed);
    assert_eq!(rec.verdict, ReceiptVerdict::Accepted);
    assert_eq!(rec.fencing_token, 9_007_199_254_740_993);

    let updated_job = store.get_job("job-rcpt").expect("get").expect("exists");
    assert_eq!(updated_job.latest_receipt_id.as_deref(), Some("rcpt-1"));
    assert_eq!(updated_job.checkpoint_ref.as_deref(), Some("ckpt://1"));

    // Same receipt_id with different digest -> 409 conflict, original untouched.
    let mut conflict = base_rcpt.clone();
    conflict.result_digest = "f".repeat(64);
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-sms", &conflict, 1_300),
        Err(ComputeError::IdempotencyConflict { .. })
    ));
    assert_eq!(store.list_receipts_for_job("job-rcpt").unwrap().len(), 1);
    assert_eq!(store.list_all_receipts().unwrap().len(), 1);

    // First-time receipt arriving after expiry -> 410 LeaseExpired.
    let mut late_rcpt = base_rcpt.clone();
    late_rcpt.receipt_id = "rcpt-late".into();
    late_rcpt.chunk_id = "chunk-02".into();
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-sms", &late_rcpt, 15_000),
        Err(ComputeError::LeaseExpired { .. })
    ));

    // Exact replay of already-accepted rcpt-1 STILL succeeds read-only even after expiry!
    let (replayed_rec, is_replay) = store
        .accept_receipt(CallerSystem::Sms, "proj-sms", &base_rcpt, 15_000)
        .expect("replay after expiry");
    assert!(is_replay);
    assert_eq!(replayed_rec.payload_sha256, rec.payload_sha256);

    // Preemption bumps generation & round; no new execution receipts accepted during drain.
    let preempted = store
        .request_preempt(&lease.lease_id, "higher priority", 2_000)
        .expect("preempt");
    assert_eq!(preempted.preempt_round, 1);
    assert_eq!(preempted.generation, 2);
    let mut drain_rcpt_old_gen = base_rcpt.clone();
    drain_rcpt_old_gen.receipt_id = "rcpt-drain-old".into();
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-sms", &drain_rcpt_old_gen, 2_100),
        Err(ComputeError::FencingTokenStale { .. })
    ));
    let mut drain_rcpt_new_gen = base_rcpt;
    drain_rcpt_new_gen.receipt_id = "rcpt-drain-new".into();
    drain_rcpt_new_gen.generation = preempted.generation;
    assert!(matches!(
        store.accept_receipt(CallerSystem::Sms, "proj-sms", &drain_rcpt_new_gen, 2_100),
        Err(ComputeError::InvalidStateTransition { .. })
    ));
}

#[test]
fn atomic_queue_dispatch_cancel_preempt_ack_and_idempotency_prune() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");

    // Queue job 1 and cancel atomically.
    let q1 = sample_job("job-q1", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    let scope = idempotency_scope(CallerSystem::Sms, "proj-sms", "submit_job");
    store
        .commit_queued_job(&q1, r#"{"request_id":"req-job-q1"}"#, &scope, Some("kq1"), &"2".repeat(64), 1_000)
        .expect("queue q1");
    assert_eq!(store.list_queued_requests().unwrap().len(), 1);

    let cancel_q1 = store
        .cancel_job_atomic("job-q1", CallerSystem::Sms, "proj-sms", false, None, "user cancel", 1_100)
        .expect("cancel q1");
    assert!(!cancel_q1.already_terminal);
    assert!(!cancel_q1.release_required);
    assert!(store.list_queued_requests().unwrap().is_empty());

    // Repeat cancel returns already_terminal = true.
    let cancel_q1_again = store
        .cancel_job_atomic("job-q1", CallerSystem::Sms, "proj-sms", false, None, "repeat", 1_200)
        .expect("repeat cancel");
    assert!(cancel_q1_again.already_terminal);

    // Attempting to dispatch already-cancelled job fails without locking GPU.
    let mut bad_lreq = lease_req("l-bad", "node-1", vec!["GPU-1"], 4_096, true);
    bad_lreq.task_id = "job-q1".into();
    assert!(matches!(
        store.commit_dispatched_job_and_lease(&bad_lreq, &q1, &scope, None, &"2".repeat(64), Some("job-q1"), 1_300),
        Err(ComputeError::InvalidStateTransition { .. })
    ));
    assert_eq!(store.get_gpu("GPU-1").unwrap().unwrap().state, ResourceState::Idle);

    // Queue job 2, verify restart recovery surfaces it, then promote queued -> dispatched.
    let q2 = sample_job("job-q2", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    store
        .commit_queued_job(&q2, r#"{"request_id":"req-job-q2"}"#, &scope, Some("kq2"), &"3".repeat(64), 1_400)
        .expect("queue q2");
    let rec = store.recover_on_restart(1_500).expect("recover");
    assert_eq!(rec.queued_requests.len(), 1);
    assert_eq!(rec.queued_requests[0].job_id, "job-q2");

    let mut lreq2 = lease_req("l-q2", "node-1", vec!["GPU-1"], 4_096, true);
    lreq2.task_id = "job-q2".into();
    lreq2.caller = CallerSystem::Sms;
    lreq2.project_id = "proj-sms".into();
    lreq2.preemptible = true;
    let (_, lease2) = store
        .commit_dispatched_job_and_lease(&lreq2, &q2, &scope, Some("kq2"), &"3".repeat(64), Some("job-q2"), 1_600)
        .expect("promote q2");
    assert!(store.list_queued_requests().unwrap().is_empty());

    // Preempt + drain-window heartbeat (no TTL extension) + preempt-ack unverified -> quarantined.
    let p_lease = store
        .request_preempt(&lease2.lease_id, "urgent p1", 1_700)
        .expect("preempt");
    assert_eq!(p_lease.preempt_round, 1);
    assert_eq!(p_lease.generation, 2);
    assert_eq!(store.get_job("job-q2").unwrap().unwrap().preempt_round, 1);
    // Heartbeat with old gen returns drain info WITHOUT extending expires_at_ms.
    let hb_old = store
        .renew_lease_v101(
            &lease2.lease_id,
            Some(CallerSystem::Sms),
            Some("proj-sms"),
            Some("job-q2"),
            1,
            lease2.fencing_token,
            30_000,
            1_800,
        )
        .expect("drain hb");
    assert_eq!(hb_old.expires_at_ms, lease2.expires_at_ms);
    assert_eq!(hb_old.generation, 2);
    assert_eq!(hb_old.preempt_round, 1);

    // Unverified preempt-ack quarantines GPU and keeps claims blocked.
    let unv = store
        .ack_release_v101(
            &ReleaseAckRequest {
                lease_id: lease2.lease_id.clone(),
                caller: Some(CallerSystem::Sms),
                project_id: Some("proj-sms".into()),
                job_id: Some("job-q2".into()),
                generation: 2,
                fencing_token: lease2.fencing_token,
                is_preempt_ack: true,
                preempt_round: Some(1),
                checkpoint_ref: Some("ckpt://drain".into()),
                worker_stop_evidence: None,
                verification: unverified_dev_verif(
                    "ver-unv-q2",
                    Some(&lease2.lease_id),
                    DeviceReleaseStatus::ConflictEvidence,
                    "unload uncertain",
                    1_900,
                ),
                reason: "unload uncertain".into(),
            },
            1_900,
        )
        .expect("unverified ack");
    assert!(unv.quarantined);
    assert!(!unv.lease.worker_release_acked);
    assert!(!unv.lease.device_release_verified);
    assert_eq!(store.get_gpu("GPU-1").unwrap().unwrap().state, ResourceState::Quarantined);

    // Now test verified release on a fresh job + exact replay + bound cancel.
    store
        .transition_gpu_state("GPU-1", ResourceState::Idle, 2_000, "verified", "ops", true, None, None)
        .expect("recover gpu");
    store
        .ack_release(&lease2.lease_id, 2, lease2.fencing_token, "force clear", 2_010)
        .expect("clear unacked claim");

    let j3 = sample_job("job-3", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    let mut lreq3 = lease_req("l-3", "node-1", vec!["GPU-1"], 4_096, true);
    lreq3.task_id = "job-3".into();
    lreq3.caller = CallerSystem::Sms;
    lreq3.project_id = "proj-sms".into();
    let (_, lease3) = store
        .commit_dispatched_job_and_lease(&lreq3, &j3, &scope, Some("k3"), &"4".repeat(64), None, 2_100)
        .expect("dispatch j3");

    // Bound cancel missing fencing -> 400; wrong fencing -> 409; valid -> RELEASING, GPU held.
    assert!(matches!(
        store.cancel_job_atomic("job-3", CallerSystem::Sms, "proj-sms", false, None, "no fence", 2_150),
        Err(ComputeError::InvalidRequest { .. })
    ));
    assert!(matches!(
        store.cancel_job_atomic(
            "job-3",
            CallerSystem::Sms,
            "proj-sms",
            false,
            Some((&lease3.lease_id, lease3.generation, lease3.fencing_token + 1)),
            "bad fence",
            2_150,
        ),
        Err(ComputeError::FencingTokenStale { .. })
    ));
    let cancel_j3 = store
        .cancel_job_atomic(
            "job-3",
            CallerSystem::Sms,
            "proj-sms",
            false,
            Some((&lease3.lease_id, lease3.generation, lease3.fencing_token)),
            "valid cancel",
            2_160,
        )
        .expect("cancel j3");
    assert!(!cancel_j3.gpu_released);
    assert!(cancel_j3.release_required);
    assert_eq!(cancel_j3.lease.unwrap().state, LeaseState::Releasing);

    // Verified release frees GPU; exact replay returns replayed=true and leaves successor untouched.
    let rel_req = ReleaseAckRequest {
        lease_id: lease3.lease_id.clone(),
        caller: Some(CallerSystem::Sms),
        project_id: Some("proj-sms".into()),
        job_id: Some("job-3".into()),
        generation: lease3.generation,
        fencing_token: lease3.fencing_token,
        is_preempt_ack: false,
        preempt_round: None,
        checkpoint_ref: Some("ckpt://final".into()),
        worker_stop_evidence: Some(stop_ev("ev-3", 2_180, 2_170)),
        verification: verified_dev_verif("ver-3", &lease3.lease_id, 2_200),
        reason: "clean stop".into(),
    };
    let out3 = store.ack_release_v101(&rel_req, 2_200).expect("release 3");
    assert!(!out3.replayed);
    assert!(!out3.quarantined);
    assert_eq!(out3.lease.state, LeaseState::Released);
    assert!(out3.lease.device_release_verified);
    assert_eq!(store.get_gpu("GPU-1").unwrap().unwrap().state, ResourceState::Idle);

    // Acquire successor lease on GPU-1, then replay lease3 release -> successor untouched!
    let l4 = store
        .acquire_lease(&lease_req("l-4", "node-1", vec!["GPU-1"], 4_096, true), 2_250)
        .expect("l4");
    let replay3_again = store.ack_release_v101(&rel_req, 2_300).expect("replay release 3");
    assert!(replay3_again.replayed);
    let gpu_now = store.get_gpu("GPU-1").unwrap().unwrap();
    assert_eq!(gpu_now.state, ResourceState::Reserved);
    assert_eq!(gpu_now.active_leases, vec![l4.lease_id]);

    // Expired idempotency pruning: active job-q2 kept, terminal job-q1/job-3 pruned.
    let later = 2_500 + IDEMPOTENCY_RETENTION_MS + 1;
    let pruned = store.prune_expired_idempotency(later).expect("prune");
    assert!(pruned >= 2);
    assert!(store.lookup_idempotency(&scope, "kq1").unwrap().is_none());
    assert!(store.lookup_idempotency(&scope, "k3").unwrap().is_none());
    assert!(store.lookup_idempotency(&scope, "kq2").unwrap().is_some());
}

#[test]
fn verified_release_and_revoke_transition_jobs_to_terminal_states() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");
    let scope = idempotency_scope(CallerSystem::Sms, "proj-sms", "submit_job");

    // 1. Verified normal release WITHOUT any receipt transitions job to Completed (frees quota).
    let j_rel = sample_job("job-rel-no-rcpt", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    let mut l_rel_req = lease_req("l-rel-no-rcpt", "node-1", vec!["GPU-1"], 4_096, true);
    l_rel_req.task_id = "job-rel-no-rcpt".into();
    l_rel_req.caller = CallerSystem::Sms;
    l_rel_req.project_id = "proj-sms".into();
    let (_, l_rel) = store
        .commit_dispatched_job_and_lease(&l_rel_req, &j_rel, &scope, Some("k-rel"), &"5".repeat(64), None, 1_000)
        .expect("dispatch rel");
    assert!(!store.get_job("job-rel-no-rcpt").unwrap().unwrap().state.is_terminal());

    let out_rel = store
        .ack_release_v101(
            &ReleaseAckRequest {
                lease_id: l_rel.lease_id.clone(),
                caller: Some(CallerSystem::Sms),
                project_id: Some("proj-sms".into()),
                job_id: Some("job-rel-no-rcpt".into()),
                generation: l_rel.generation,
                fencing_token: l_rel.fencing_token,
                is_preempt_ack: false,
                preempt_round: None,
                checkpoint_ref: None,
                worker_stop_evidence: Some(stop_ev("ev-no-rcpt", 1_180, 1_150)),
                verification: verified_dev_verif("ver-no-rcpt", &l_rel.lease_id, 1_200),
                reason: "done without receipt".into(),
            },
            1_200,
        )
        .expect("verified release");
    assert!(!out_rel.replayed);
    assert_eq!(out_rel.lease.state, LeaseState::Released);
    let j_rel_after = store.get_job("job-rel-no-rcpt").unwrap().unwrap();
    assert_eq!(j_rel_after.state, ComputeJobState::Completed);
    assert_eq!(j_rel_after.completed_at_ms, Some(1_200));

    // 2. Grace-timeout revocation without worker ack transitions bound job to UnknownOutcome.
    let j_rev = sample_job("job-rev-timeout", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    let mut l_rev_req = lease_req("l-rev-timeout", "node-1", vec!["GPU-1"], 4_096, true);
    l_rev_req.task_id = "job-rev-timeout".into();
    l_rev_req.caller = CallerSystem::Sms;
    l_rev_req.project_id = "proj-sms".into();
    let (_, l_rev) = store
        .commit_dispatched_job_and_lease(&l_rev_req, &j_rev, &scope, Some("k-rev"), &"6".repeat(64), None, 2_000)
        .expect("dispatch rev");
    // expires_at_ms = 12_000, grace_deadline_ms = 17_000
    let reap = store.reap_expired_leases(17_001).expect("reap revoke");
    assert_eq!(reap.revoked_lease_ids, vec![l_rev.lease_id]);
    let j_rev_after = store.get_job("job-rev-timeout").unwrap().unwrap();
    assert_eq!(j_rev_after.state, ComputeJobState::UnknownOutcome);
    assert_eq!(j_rev_after.completed_at_ms, Some(17_001));
    assert_eq!(j_rev_after.error_code.as_deref(), Some("lease_revoked"));
}

#[test]
fn r2_receipt_metadata_validation_counters_and_timeline_events() {
    assert!(chunk_in_range("chunk-05", "chunk-00..chunk-09"));
    assert!(!chunk_in_range("chunk-10", "chunk-00..chunk-09"));
    assert!(chunk_in_range("3", "0-5"));
    assert!(chunk_in_range("b", "a, b, c"));
    assert!(!chunk_in_range("d", "a, b, c"));

    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");
    let mut job = sample_job("job-meta", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    job.input_version = Some("v1".into());
    job.model_version = Some("bge-m3@1.0".into());
    job.chunk_range = Some("chunk-00..chunk-09".into());
    job.input_digest = Some("a".repeat(64));

    let mut lreq = lease_req("l-meta", "node-1", vec!["GPU-1"], 4_096, true);
    lreq.task_id = "job-meta".into();
    lreq.caller = CallerSystem::Sms;
    lreq.project_id = "proj-sms".into();
    let scope = idempotency_scope(CallerSystem::Sms, "proj-sms", "submit_job");
    let (_, lease) = store
        .commit_dispatched_job_and_lease(&lreq, &job, &scope, Some("km"), &"9".repeat(64), None, 1_000)
        .expect("dispatch");

    let valid = ComputeReceiptRequest {
        job_id: "job-meta".into(),
        lease_id: lease.lease_id.clone(),
        generation: lease.generation,
        fencing_token: lease.fencing_token,
        attempt_id: "att-job-meta".into(),
        receipt_id: "rcpt-meta-1".into(),
        chunk_id: "chunk-05".into(),
        input_digest: "a".repeat(64),
        result_digest: "b".repeat(64),
        model_version: Some("bge-m3@1.0".into()),
        manifest_digest: None,
        result_ref: Some("artifact://c5".into()),
        checkpoint_ref: None,
        idempotency_key: Some("rk-meta".into()),
        work_id: Some("work-job-meta".into()),
        input_version: Some("v1".into()),
        target_store: None,
    };

    for mutate in [
        Box::new(|r: &mut ComputeReceiptRequest| r.attempt_id = "wrong-att".into())
            as Box<dyn FnOnce(&mut ComputeReceiptRequest)>,
        Box::new(|r: &mut ComputeReceiptRequest| r.work_id = Some("wrong-work".into())),
        Box::new(|r: &mut ComputeReceiptRequest| r.input_digest = "c".repeat(64)),
        Box::new(|r: &mut ComputeReceiptRequest| r.model_version = Some("wrong-model".into())),
        Box::new(|r: &mut ComputeReceiptRequest| r.chunk_id = "chunk-99".into()),
    ] {
        let mut bad = valid.clone();
        bad.receipt_id = "rcpt-bad".into();
        mutate(&mut bad);
        assert!(matches!(
            store.accept_receipt(CallerSystem::Sms, "proj-sms", &bad, 1_100),
            Err(ComputeError::ReceiptBindingMismatch { .. })
        ));
    }
    assert_eq!(store.get_counter(COUNTER_RECEIPT_REJECTED).unwrap(), 5);
    assert_eq!(store.get_counter(COUNTER_RECEIPT_ACCEPTED).unwrap(), 0);

    let (_, replay_first) = store
        .accept_receipt(CallerSystem::Sms, "proj-sms", &valid, 1_200)
        .expect("accept valid");
    assert!(!replay_first);
    let (_, replay_second) = store
        .accept_receipt(CallerSystem::Sms, "proj-sms", &valid, 1_250)
        .expect("replay valid");
    assert!(replay_second);
    assert_eq!(store.get_counter(COUNTER_RECEIPT_ACCEPTED).unwrap(), 1);
    assert_eq!(store.get_counter(COUNTER_IDEMPOTENCY_HIT).unwrap(), 1);
    assert_eq!(store.get_counter(COUNTER_RECEIPT_REJECTED).unwrap(), 5);

    let events = store.list_timeline_events(50).expect("timeline");
    assert!(events.iter().any(|e| e.event_type == "LAST_VALID_EXEC"));
}

#[test]
fn r2_isolated_single_gpu_recovery_audit_and_restart_persistence() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("r2_gpu_recovery.db");
    let lease_info;
    {
        let mut store = ComputeStore::open(&db_path).expect("open");
        store.register_node(sample_node("node-1")).expect("node");
        store
            .upsert_gpu(sample_gpu("node-1", "GPU-1", 16_384))
            .expect("gpu1");
        store
            .upsert_gpu(sample_gpu("node-1", "GPU-2", 16_384))
            .expect("gpu2");
        let j = sample_job("job-q", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
        let mut lr = lease_req("l-q", "node-1", vec!["GPU-1"], 4_096, true);
        lr.task_id = "job-q".into();
        lr.caller = CallerSystem::Sms;
        lr.project_id = "proj-sms".into();
        let scope = idempotency_scope(CallerSystem::Sms, "proj-sms", "submit_job");
        let (_, l) = store
            .commit_dispatched_job_and_lease(&lr, &j, &scope, Some("kq"), &"7".repeat(64), None, 1_000)
            .expect("dispatch");
        lease_info = l;

        // While lease is live, verify-recover rejects with ResourceBusy (409).
        assert!(matches!(
            store.recover_gpu_from_quarantine(
                "GPU-1",
                &verified_dev_verif("ver-busy", &lease_info.lease_id, 1_100),
                Some("ops"),
                "too early",
                1_100,
            ),
            Err(ComputeError::ResourceBusy { .. })
        ));

        // Unverified release quarantines GPU-1 while node-1 and GPU-2 stay IDLE.
        let unv_out = store
            .ack_release_v101(
                &ReleaseAckRequest {
                    lease_id: lease_info.lease_id.clone(),
                    caller: Some(CallerSystem::Sms),
                    project_id: Some("proj-sms".into()),
                    job_id: Some("job-q".into()),
                    generation: lease_info.generation,
                    fencing_token: lease_info.fencing_token,
                    is_preempt_ack: false,
                    preempt_round: None,
                    checkpoint_ref: None,
                    worker_stop_evidence: None,
                    verification: unverified_dev_verif(
                        "ver-miss",
                        Some(&lease_info.lease_id),
                        DeviceReleaseStatus::MissingEvidence,
                        "missing worker stop evidence",
                        1_200,
                    ),
                    reason: "missing evidence".into(),
                },
                1_200,
            )
            .expect("quarantine");
        assert!(unv_out.quarantined);
        assert_eq!(store.count_resource_claims().unwrap(), 1);
    }

    // Reopen across restart: GPU-1 still QUARANTINED; failed recovery commits audit + returns 409.
    let mut store = ComputeStore::open(&db_path).expect("reopen");
    assert_eq!(store.get_gpu("GPU-1").unwrap().unwrap().state, ResourceState::Quarantined);
    assert_eq!(store.get_gpu("GPU-2").unwrap().unwrap().state, ResourceState::Idle);
    assert_eq!(store.get_node("node-1").unwrap().unwrap().state, ResourceState::Idle);
    let node_gen_before = store.get_node("node-1").unwrap().unwrap().generation;
    let gpu2_gen_before = store.get_gpu("GPU-2").unwrap().unwrap().generation;

    let fail_err = store
        .recover_gpu_from_quarantine(
            "GPU-1",
            &unverified_dev_verif(
                "ver-stub",
                None,
                DeviceReleaseStatus::UnverifiedRealGpuProbePending,
                "probe pending",
                1_300,
            ),
            Some("ops"),
            "stub rejected",
            1_300,
        )
        .expect_err("must reject unverified");
    assert!(matches!(
        fail_err,
        ComputeError::QuarantineRequiresVerification { .. }
    ));
    assert_eq!(store.list_gpu_recoveries(Some("GPU-1")).unwrap().len(), 1);
    assert!(!store.list_gpu_recoveries(Some("GPU-1")).unwrap()[0].verified);

    // Verified recovery clears ONLY GPU-1, revokes stale releasing lease, preserves node-1 & GPU-2.
    let (gpu1_after, rec) = store
        .recover_gpu_from_quarantine(
            "GPU-1",
            &verified_dev_verif("ver-ok", &lease_info.lease_id, 1_400),
            Some("ops"),
            "simulated probe free",
            1_400,
        )
        .expect("recover ok");
    assert_eq!(gpu1_after.state, ResourceState::Idle);
    assert!(!rec.idempotent_noop);
    assert_eq!(rec.stale_leases_revoked, vec![lease_info.lease_id.clone()]);
    assert_eq!(store.count_resource_claims().unwrap(), 0);
    assert_eq!(store.get_lease(&lease_info.lease_id).unwrap().unwrap().state, LeaseState::Revoked);
    assert_eq!(store.get_job("job-q").unwrap().unwrap().state, ComputeJobState::UnknownOutcome);
    assert_eq!(store.get_node("node-1").unwrap().unwrap().generation, node_gen_before);
    assert_eq!(store.get_gpu("GPU-2").unwrap().unwrap().generation, gpu2_gen_before);

    // Repeat recovery on now-IDLE GPU-1 returns idempotent_noop=true.
    let (_, noop) = store
        .recover_gpu_from_quarantine(
            "GPU-1",
            &verified_dev_verif("ver-ok-2", &lease_info.lease_id, 1_500),
            Some("ops"),
            "repeat",
            1_500,
        )
        .expect("noop");
    assert!(noop.idempotent_noop);
    assert!(store.list_device_verifications(Some(&lease_info.lease_id)).unwrap().len() >= 3);
    assert!(
        store
            .list_timeline_events(100)
            .unwrap()
            .iter()
            .any(|e| e.event_type == "GPU_RECOVERED")
    );
}

#[test]
fn r3_sms_legacy_job_missing_attempt_id_rejects_receipt_without_backfill() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");

    // Simulate legacy R2 SMS job missing mandatory identity fields (attempt_id: None).
    let mut job = sample_job("job-legacy-sms", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    job.attempt_id = None;
    let mut lr = lease_req("l-legacy-sms", "node-1", vec!["GPU-1"], 4_096, true);
    lr.task_id = "job-legacy-sms".into();
    lr.caller = CallerSystem::Sms;
    lr.project_id = "proj-sms".into();
    let scope = idempotency_scope(CallerSystem::Sms, "proj-sms", "submit_job");
    let (_, lease) = store
        .commit_dispatched_job_and_lease(&lr, &job, &scope, Some("kl"), &"1".repeat(64), None, 1_000)
        .expect("dispatch legacy");

    let rcpt = ComputeReceiptRequest {
        job_id: "job-legacy-sms".into(),
        lease_id: lease.lease_id,
        generation: lease.generation,
        fencing_token: lease.fencing_token,
        attempt_id: "att-supplied-late".into(),
        receipt_id: "rcpt-legacy-1".into(),
        chunk_id: "chunk-01".into(),
        input_digest: "a".repeat(64),
        result_digest: "b".repeat(64),
        model_version: Some("bge-m3@1.0".into()),
        manifest_digest: None,
        result_ref: Some("artifact://c1".into()),
        checkpoint_ref: None,
        idempotency_key: Some("rk-legacy".into()),
        work_id: Some("work-job-legacy-sms".into()),
        input_version: Some("v1".into()),
        target_store: None,
    };

    let err = store
        .accept_receipt(CallerSystem::Sms, "proj-sms", &rcpt, 1_100)
        .expect_err("legacy SMS job missing attempt_id must NOT accept receipt");
    assert_eq!(err.code(), "receipt_binding_mismatch");
    assert_eq!(err.http_status(), 409);
    assert!(store.list_receipts_for_job("job-legacy-sms").unwrap().is_empty());
    assert!(store.get_job("job-legacy-sms").unwrap().unwrap().attempt_id.is_none());
    let audits = store.list_receipt_audits(Some("job-legacy-sms")).unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].verdict, "REJECTED");
    assert_eq!(audits[0].error_code.as_deref(), Some("receipt_binding_mismatch"));
}

#[test]
fn r3_multi_chunk_out_of_order_dup_chunk_audit_started_at_and_case_id_migration() {
    let mut store = ComputeStore::open_in_memory().expect("open");
    store.register_node(sample_node("node-1")).expect("node");
    store
        .upsert_gpu(sample_gpu("node-1", "GPU-1", 24_576))
        .expect("gpu");

    let mut map = std::collections::BTreeMap::new();
    let d0 = "0".repeat(64);
    let d1 = "1".repeat(64);
    let d2 = "2".repeat(64);
    map.insert("chunk-00".to_string(), d0.clone());
    map.insert("chunk-01".to_string(), d1.clone());
    map.insert("chunk-02".to_string(), d2.clone());
    let batch_digest = compute_batch_digest_v1(&map);

    let mut q_job = sample_job("job-mc", CallerSystem::Sms, "proj-sms", ComputeJobState::Queued);
    q_job.chunk_range = Some("chunk-00..chunk-02".into());
    q_job.input_digest = Some(batch_digest.clone());
    q_job.chunk_digests = Some(map);
    q_job.batch_digest_algo = Some(BATCH_DIGEST_ALGO_V1.into());
    q_job.target_store = Some("qdrant-local".into());

    let scope = idempotency_scope(CallerSystem::Sms, "proj-sms", "submit_job");
    store
        .commit_queued_job(&q_job, r#"{"request_id":"req-job-mc"}"#, &scope, Some("kmc"), &"5".repeat(64), 1_000)
        .expect("queue mc");

    let mut lr = lease_req("l-mc", "node-1", vec!["GPU-1"], 4_096, true);
    lr.task_id = "job-mc".into();
    lr.caller = CallerSystem::Sms;
    lr.project_id = "proj-sms".into();
    let (dispatched, lease) = store
        .commit_dispatched_job_and_lease(&lr, &q_job, &scope, Some("kmc"), &"5".repeat(64), Some("job-mc"), 1_100)
        .expect("dispatch mc");
    assert_eq!(dispatched.started_at_ms, Some(1_100));
    assert_eq!(dispatched.input_digest.as_deref(), Some(batch_digest.as_str()));
    assert_eq!(dispatched.target_store.as_deref(), Some("qdrant-local"));

    let make_rcpt = |rid: &str, cid: &str, in_d: &str| ComputeReceiptRequest {
        job_id: "job-mc".into(),
        lease_id: lease.lease_id.clone(),
        generation: lease.generation,
        fencing_token: lease.fencing_token,
        attempt_id: "att-job-mc".into(),
        receipt_id: rid.into(),
        chunk_id: cid.into(),
        input_digest: in_d.into(),
        result_digest: "f".repeat(64),
        model_version: Some("bge-m3@1.0".into()),
        manifest_digest: None,
        result_ref: Some(format!("artifact://{cid}")),
        checkpoint_ref: None,
        idempotency_key: Some(format!("ik-{rid}")),
        work_id: Some("work-job-mc".into()),
        input_version: Some("v1".into()),
        target_store: Some("qdrant-local".into()),
    };

    // Wrong chunk digest on unaccepted chunk-02 -> 409 receipt_binding_mismatch.
    assert_eq!(
        store
            .accept_receipt(CallerSystem::Sms, "proj-sms", &make_rcpt("r2-bad-d", "chunk-02", &"9".repeat(64)), 1_190)
            .unwrap_err()
            .code(),
        "receipt_binding_mismatch"
    );

    // Out-of-order acceptance: chunk-02, chunk-00, chunk-01.
    for (rid, cid, d) in [("r2", "chunk-02", &d2), ("r0", "chunk-00", &d0), ("r1", "chunk-01", &d1)] {
        let (rec, replayed) = store
            .accept_receipt(CallerSystem::Sms, "proj-sms", &make_rcpt(rid, cid, d), 1_200)
            .expect("accept chunk");
        assert!(!replayed);
        assert_eq!(rec.target_store.as_deref(), Some("qdrant-local"));
    }

    // Exact replay increments idempotency_hit_count.
    let (_, replayed) = store
        .accept_receipt(CallerSystem::Sms, "proj-sms", &make_rcpt("r0", "chunk-00", &d0), 1_250)
        .expect("replay r0");
    assert!(replayed);
    assert_eq!(store.get_counter(COUNTER_IDEMPOTENCY_HIT).unwrap(), 1);

    // Same (job_id, chunk_id) under different receipt_id -> 409 idempotency_conflict.
    let dup_chunk = store
        .accept_receipt(CallerSystem::Sms, "proj-sms", &make_rcpt("r0-dup", "chunk-00", &d0), 1_300)
        .expect_err("dup chunk diff receipt_id");
    assert_eq!(dup_chunk.code(), "idempotency_conflict");
    assert_eq!(dup_chunk.http_status(), 409);

    // Wrong chunk digest, wrong target_store, and out-of-range chunk -> 409 receipt_binding_mismatch.
    assert_eq!(
        store
            .accept_receipt(CallerSystem::Sms, "proj-sms", &make_rcpt("r-bad-d", "chunk-00", &"9".repeat(64)), 1_300)
            .unwrap_err()
            .code(),
        "idempotency_conflict" // caught by dup (job_id, chunk_id) first since chunk-00 accepted!
    );
    let mut bad_store = make_rcpt("r-bad-ts", "chunk-03", &d0);
    bad_store.target_store = Some("other-store".into());
    assert_eq!(
        store
            .accept_receipt(CallerSystem::Sms, "proj-sms", &bad_store, 1_300)
            .unwrap_err()
            .code(),
        "receipt_binding_mismatch"
    );

    let audits = store.list_receipt_audits(Some("job-mc")).unwrap();
    assert_eq!(audits.iter().filter(|a| a.verdict == "ACCEPTED").count(), 3);
    assert_eq!(audits.iter().filter(|a| a.verdict == "REJECTED").count(), 4);

    store
        .record_timeline_event_with_case(
            "CASE_MARKER",
            1_400,
            Some("job-mc"),
            Some(&lease.lease_id),
            None,
            Some("node-1"),
            Some("C34"),
            &serde_json::json!({"ok": true}),
        )
        .expect("timeline with case_id");
    let tl = store.list_timeline_events(50).unwrap();
    assert!(tl.iter().any(|e| e.case_id.as_deref() == Some("C34")));

    // Simulate legacy DB whose aecp_timeline_events lacks case_id column.
    let dir = tempdir().expect("tempdir");
    let legacy_path = dir.path().join("legacy_tl.db");
    {
        let conn = rusqlite::Connection::open(&legacy_path).expect("raw open");
        conn.execute_batch(
            "CREATE TABLE aecp_timeline_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                timestamp_ms INTEGER NOT NULL CHECK (timestamp_ms >= 0),
                job_id TEXT,
                lease_id TEXT,
                gpu_uuid TEXT,
                node_id TEXT,
                detail_json TEXT NOT NULL
            );",
        )
        .expect("create legacy timeline");
    }
    let mut migrated = ComputeStore::open(&legacy_path).expect("migrate legacy timeline");
    migrated
        .record_timeline_event_with_case(
            "POST_MIGRATE",
            1_500,
            None,
            None,
            None,
            None,
            Some("C35"),
            &serde_json::json!({}),
        )
        .expect("write case_id after migration");
    assert_eq!(
        migrated.list_timeline_events(10).unwrap()[0].case_id.as_deref(),
        Some("C35")
    );
}

#[test]
fn r3_timeline_pagination_unbounded_and_true_high_water_mark() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("r3_page.db");
    let mut store = ComputeStore::open(&db_path).expect("open store");
    store
        .set_active_context(Some("run-page"), Some("round_3"), Some("C34"), 1_000)
        .expect("set context");

    for i in 1..=617 {
        let etype = match i % 3 {
            0 => "WORKER_STOP_ACK",
            1 => "NODE_HEARTBEAT_CLOCK_SKEW",
            _ => "PREEMPT_REQUESTED",
        };
        let id = store
            .record_timeline_event(
                etype,
                1_000 + i,
                Some(&format!("job-{i}")),
                None,
                None,
                Some("node-1"),
                &serde_json::json!({"seq": i}),
            )
            .expect("insert event");
        assert_eq!(id, i as i64);
    }
    let id_exec = store
        .record_timeline_event(
            "LAST_VALID_EXEC",
            2_000,
            Some("job-tail"),
            Some("lease-tail-1"),
            Some("GPU-tail"),
            Some("node-1"),
            &serde_json::json!({"receipt_id": "rcpt-tail-618"}),
        )
        .expect("tail exec");
    let id_rel = store
        .record_timeline_event(
            "DEVICE_RELEASE_VERIFIED",
            2_001,
            Some("job-tail"),
            Some("lease-tail-1"),
            Some("GPU-tail"),
            Some("node-1"),
            &serde_json::json!({"verification_id": "dv-tail-619", "gpu_uuids": ["GPU-tail"]}),
        )
        .expect("tail release");
    let id_succ = store
        .record_timeline_event(
            "SUCCESSOR_LEASE_ISSUED",
            2_002,
            Some("job-tail-2"),
            Some("lease-tail-2"),
            Some("GPU-tail"),
            Some("node-1"),
            &serde_json::json!({"generation": 1, "fencing_token": 99}),
        )
        .expect("tail successor");
    assert_eq!((id_exec, id_rel, id_succ), (618, 619, 620));

    // True high-water mark & total count come directly from SQL, never page size.
    assert_eq!(store.timeline_event_stats().expect("stats"), (620, 620));

    // Unbounded read returns all 620 events with has_more = false.
    let (all, has_more_all) = store.list_timeline_events_page(0, None).expect("all events");
    assert!(!has_more_all);
    assert_eq!(all.len(), 620);
    assert_eq!(all.last().unwrap().event_id, 620);
    assert_eq!(all.last().unwrap().event_type, "SUCCESSOR_LEASE_ISSUED");

    // Cursor pagination with limit=200 stitches all 620 events with zero gaps/dups.
    let mut cursor = 0_i64;
    let mut collected = Vec::new();
    let mut page_sizes = Vec::new();
    loop {
        let (page, has_more) = store
            .list_timeline_events_page(cursor, Some(200))
            .expect("page");
        page_sizes.push((page.len(), has_more));
        if let Some(last) = page.last() {
            cursor = last.event_id;
        }
        collected.extend(page);
        if !has_more {
            break;
        }
    }
    assert_eq!(
        page_sizes,
        vec![(200, true), (200, true), (200, true), (20, false)]
    );
    let ids: Vec<i64> = collected.iter().map(|e| e.event_id).collect();
    let expected_ids: Vec<i64> = (1..=620).collect();
    assert_eq!(ids, expected_ids);
    assert_eq!(collected[617].event_type, "LAST_VALID_EXEC");
    assert_eq!(collected[618].event_type, "DEVICE_RELEASE_VERIFIED");
    assert_eq!(collected[619].event_type, "SUCCESSOR_LEASE_ISSUED");
}

#[test]
fn r3_immutable_write_time_event_attribution_persists_across_reopen() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("r3_attr.db");

    {
        let mut store = ComputeStore::open(&db_path).expect("open store");
        store
            .set_active_context(Some("run-x"), Some("round_1"), Some("C01"), 1_000)
            .expect("ctx c01");
        let e1 = store
            .record_timeline_event(
                "LAST_VALID_EXEC",
                1_001,
                Some("job-c01"),
                Some("lease-c01"),
                Some("GPU-1"),
                Some("node-1"),
                &serde_json::json!({"receipt_id": "rcpt-r1-c01"}),
            )
            .expect("e1");
        assert_eq!(e1, 1);

        store
            .set_active_context(Some("run-x"), Some("round_1"), Some("C02"), 1_010)
            .expect("ctx c02");
        store
            .record_timeline_event("DEVICE_RELEASE_VERIFIED", 1_011, None, None, None, None, &serde_json::json!({}))
            .expect("e2");

        store
            .set_active_context(Some("run-x"), Some("round_1"), Some("C05"), 1_020)
            .expect("ctx c05");
        store
            .record_timeline_event("SUCCESSOR_LEASE_ISSUED", 1_021, None, None, None, None, &serde_json::json!({}))
            .expect("e3");
    }

    // Reopen SQLite and simulate startup merge_active_context (must not clobber round_1/C05).
    let mut reopened = ComputeStore::open(&db_path).expect("reopen store");
    assert_eq!(
        reopened.get_active_context().expect("get ctx"),
        (
            Some("run-x".into()),
            Some("round_1".into()),
            Some("C05".into())
        )
    );
    let merged = reopened
        .merge_active_context(Some("run-x"), None, None, 2_000)
        .expect("merge run_id");
    assert_eq!(
        merged,
        (
            Some("run-x".into()),
            Some("round_1".into()),
            Some("C05".into())
        )
    );

    // Switch to ROUND_END / None and append Event #4.
    reopened
        .set_active_context(Some("run-x"), Some("ROUND_END"), None, 2_010)
        .expect("ctx round_end");
    reopened
        .record_timeline_event("NODE_HEARTBEAT_CLOCK_SKEW", 2_011, None, None, None, None, &serde_json::json!({}))
        .expect("e4");

    let (events, has_more) = reopened.list_timeline_events_page(0, None).expect("all");
    assert!(!has_more);
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].run_id.as_deref(), Some("run-x"));
    assert_eq!(events[0].round_id.as_deref(), Some("round_1"));
    assert_eq!(events[0].case_id.as_deref(), Some("C01"));
    assert_eq!(events[1].case_id.as_deref(), Some("C02"));
    assert_eq!(events[2].case_id.as_deref(), Some("C05"));
    assert_eq!(events[3].run_id.as_deref(), Some("run-x"));
    assert_eq!(events[3].round_id.as_deref(), Some("ROUND_END"));
    assert_eq!(events[3].case_id, None);
}
