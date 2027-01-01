//! Integration tests for AECP V1.0 scheduler, admission, preemption, power advisories,
//! 25+ fault-injection scenarios (task spec section 26), and 7/14/30-node offline simulations.

use std::sync::{Arc, Barrier};
use std::thread;

use axon_core::compute::{
    CallerSystem, CapabilitySpec, ComputeError, ComputeJobRecord, ComputeJobState,
    ComputePriority, ComputeRequest, DataScope, ModelRecord, ModelState, PowerAction,
    ResourceSpec, ResourceState, SchedulingMode, SchedulingPolicy, SchedulingSpec,
    ScoringWeights, StorageNetworkView, WaitReason, WorkloadKind,
};
use axon_pool_scheduler::compute::{
    AdmissionConfig, BaselineKind, CallerAuthContext, ComputeOrchestrator, OrchestratorConfig,
    SimulationConfig, SubmitJobOutcome, run_baseline_comparison, run_simulation,
    seed_orchestrator_topology, verify_model_version_digest,
};
use axon_store::compute::{ComputeStore, ControlFlags, GpuHeartbeat, NodeHeartbeat};
use tempfile::tempdir;

fn make_request(
    req_id: &str,
    project: &str,
    caller: CallerSystem,
    workload: WorkloadKind,
    priority: ComputePriority,
    min_vram_mib: u64,
) -> ComputeRequest {
    ComputeRequest {
        request_id: req_id.to_string(),
        project_id: project.to_string(),
        caller,
        workload_type: workload,
        priority,
        resources: ResourceSpec {
            min_vram_mib,
            preferred_vram_mib: Some(min_vram_mib),
            gpu_count: 1,
            cpu_cores: 2,
            memory_mib: 2_048,
            storage_mib: 512,
            exclusive_gpu: true,
            allow_cpu_fallback: false,
        },
        capabilities: CapabilitySpec::default(),
        scheduling: SchedulingSpec {
            ttl_ms: 30_000,
            grace_period_ms: 10_000,
            preemptible: false,
            allow_preemption: false,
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

fn setup_7_node_orch(config: OrchestratorConfig) -> ComputeOrchestrator {
    let orch = ComputeOrchestrator::from_in_memory(config).expect("in-memory orchestrator");
    seed_orchestrator_topology(&orch, 7).expect("seed 7-node topology");
    orch
}

fn table_counts(store: &ComputeStore) -> Vec<(&'static str, i64)> {
    let tables = [
        "aecp_meta",
        "aecp_nodes",
        "aecp_gpus",
        "aecp_models",
        "aecp_state_transitions",
        "aecp_leases",
        "aecp_lease_gpus",
        "aecp_idempotency",
        "aecp_jobs",
        "aecp_perf_observations",
    ];
    tables
        .iter()
        .map(|&tbl| {
            let count: i64 = store
                .connection()
                .query_row(&format!("SELECT COUNT(*) FROM {tbl}"), [], |r| r.get(0))
                .expect("count query");
            (tbl, count)
        })
        .collect()
}

#[test]
fn fault_01_non_contiguous_56gb_vram_honestly_rejected() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    let overview = orch.overview(10_000).expect("overview");
    assert_eq!(overview.total_gpus, 7);
    assert_eq!(overview.max_single_gpu_vram_mib, 8_192);
    assert_eq!(overview.total_non_contiguous_vram_mib, 57_344);

    let auth = CallerAuthContext::default_for(CallerSystem::Scm, "scm-train");
    for req_vram in [8_193_u64, 12_288, 24_576, 57_344] {
        let req = make_request(
            &format!("big-{req_vram}"),
            "scm-train",
            CallerSystem::Scm,
            WorkloadKind::SftTraining,
            ComputePriority::P2,
            req_vram,
        );
        let err = orch.preview(&req, &auth, 10_000).expect_err("must reject >8GB");
        match err {
            ComputeError::InsufficientVram {
                required_mib,
                available_mib,
            } => {
                assert_eq!(required_mib, req_vram);
                assert_eq!(available_mib, 8_192);
            }
            other => panic!("expected InsufficientVram, got {other:?}"),
        }
    }
}

#[test]
fn fault_02_preview_strictly_zero_side_effects_across_all_tables() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("aecp_preview.db");
    let orch = ComputeOrchestrator::new(
        ComputeStore::open(&db_path).expect("open db"),
        OrchestratorConfig::default(),
    );
    seed_orchestrator_topology(&orch, 7).expect("seed topology");

    let reader = ComputeStore::open_read_only(&db_path).expect("ro store");
    let before = table_counts(&reader);

    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "synoe-dev");
    let mut req = make_request(
        "prev-1",
        "synoe-dev",
        CallerSystem::Synoe,
        WorkloadKind::CodeGeneration,
        ComputePriority::P1,
        4_096,
    );
    req.model_id = Some("qwen2.5-coder-7b-q4".to_string());
    req.scheduling.allow_preemption = true;
    req.scheduling.allow_wake_advisory = true;

    let p1 = orch.preview(&req, &auth, 10_000).expect("preview 1");
    let p2 = orch.preview(&req, &auth, 10_000).expect("preview 2");
    assert!(!p1.side_effects);
    assert!(p1.admitted);
    assert_eq!(p1.decision_sha256, p2.decision_sha256);
    assert_eq!(p1.selected_node_id, p2.selected_node_id);

    let after = table_counts(&reader);
    assert_eq!(before, after, "preview() must leave every aecp_* table untouched");
}

#[test]
fn fault_03_caller_self_escalation_to_p0_denied() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    for caller in [CallerSystem::Sms, CallerSystem::Scm, CallerSystem::Synoe] {
        let auth = CallerAuthContext::default_for(caller, "proj");
        let req = make_request(
            &format!("esc-{caller}"),
            "proj",
            caller,
            WorkloadKind::LlmInference,
            ComputePriority::P0,
            2_048,
        );
        let err = orch
            .preview(&req, &auth, 10_000)
            .expect_err("must deny P0 escalation");
        assert!(matches!(err, ComputeError::PriorityEscalationDenied { .. }));
        assert_eq!(err.http_status(), 403);
    }

    // Admin override flag explicitly allows P0.
    let mut admin_auth = CallerAuthContext::default_for(CallerSystem::Synoe, "proj");
    admin_auth.allow_p0_override = true;
    let req = make_request(
        "esc-ok",
        "proj",
        CallerSystem::Synoe,
        WorkloadKind::LlmInference,
        ComputePriority::P0,
        2_048,
    );
    assert!(orch.preview(&req, &admin_auth, 10_000).expect("override ok").admitted);
}

#[test]
fn fault_04_multithread_same_gpu_exclusive_contention() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("aecp_race.db");
    let orch = Arc::new(ComputeOrchestrator::new(
        ComputeStore::open(&db_path).expect("open db"),
        OrchestratorConfig::default(),
    ));
    seed_orchestrator_topology(&orch, 1).expect("seed single GPU");

    let threads = 8;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::new();
    for i in 0..threads {
        let o = Arc::clone(&orch);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "race");
            let req = make_request(
                &format!("race-{i}"),
                "race",
                CallerSystem::Synoe,
                WorkloadKind::GpuKernelBenchmark,
                ComputePriority::P1,
                4_096,
            );
            b.wait();
            o.acquire_lease_for_request(&req, &auth, 10_000)
        }));
    }
    let mut winners = 0;
    for h in handles {
        if h.join().expect("thread join").is_ok() {
            winners += 1;
        }
    }
    assert_eq!(winners, 1, "exactly one thread may win exclusive single-GPU lease");
    let mismatches: Vec<_> = orch
        .reconcile_gpu_vram()
        .expect("reconcile")
        .into_iter()
        .filter(|r| !r.consistent)
        .collect();
    assert!(mismatches.is_empty());
}

#[test]
fn fault_05_heartbeat_expiry_and_grace_quarantine() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let req = make_request("exp-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    let lease = orch.acquire_lease_for_request(&req, &auth, 10_000).expect("lease");

    let reap1 = orch.reap_expired_leases(45_000).expect("reap 1");
    assert_eq!(reap1.expired_lease_ids, vec![lease.lease_id.clone()]);
    assert!(reap1.quarantined_gpu_uuids.is_empty());

    let reap2 = orch.reap_expired_leases(60_000).expect("reap 2");
    assert_eq!(reap2.revoked_lease_ids, vec![lease.lease_id]);
    assert_eq!(reap2.quarantined_gpu_uuids, lease.gpu_uuids);

    let health = orch.health(60_000).expect("health");
    assert!(!health.ok);
    assert_eq!(health.quarantined_gpu_uuids, lease.gpu_uuids);
}

#[test]
fn fault_06_restart_recovery_retains_active_claims_and_quarantine() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("aecp_restart.db");
    let gpu_uuid;
    {
        let orch = ComputeOrchestrator::new(
            ComputeStore::open(&db_path).expect("open db"),
            OrchestratorConfig::default(),
        );
        let topo = seed_orchestrator_topology(&orch, 2).expect("seed");
        gpu_uuid = topo[0].1.gpu_uuid.clone();
        let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
        let mut req = make_request("rec-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
        req.scheduling.preferred_node_id = Some("node-01".to_string());
        req.scheduling.mode_override = Some(SchedulingMode::ManualReservation);
        let _ = orch.acquire_lease_for_request(&req, &auth, 10_000).expect("lease");
        orch.transition_gpu_state(&topo[1].1.gpu_uuid, ResourceState::Quarantined, 10_100, "oom", "worker", false)
            .expect("quarantine");
    }
    let reopened = ComputeOrchestrator::new(
        ComputeStore::open(&db_path).expect("reopen"),
        OrchestratorConfig::default(),
    );
    let report = reopened.recover_on_restart(12_000).expect("recover");
    assert_eq!(report.active_lease_ids.len(), 1);
    assert_eq!(report.retained_gpu_claims, 1);
    assert_eq!(report.quarantined_gpu_uuids.len(), 1);
    assert!(report.vram_mismatches.is_empty());
    let _ = gpu_uuid;
}

#[test]
fn fault_07_oom_blocks_unverified_auto_recovery_to_idle() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    let gpu_uuid = "GPU-AECP-0001";
    orch.transition_gpu_state(gpu_uuid, ResourceState::Error, 10_000, "cuda_oom", "worker", false)
        .expect("mark error");
    let err = orch
        .transition_gpu_state(gpu_uuid, ResourceState::Idle, 11_000, "auto_reset", "watchdog", false)
        .expect_err("unverified recovery must fail");
    assert!(matches!(err, ComputeError::QuarantineRequiresVerification { .. }));
    orch.transition_gpu_state(gpu_uuid, ResourceState::Idle, 12_000, "verified_ok", "ops", true)
        .expect("verified recovery succeeds");
}

#[test]
fn fault_08_diskless_model_download_throttling_max_2_of_7() {
    let cfg = OrchestratorConfig {
        max_concurrent_model_downloads: 2,
        ..OrchestratorConfig::default()
    };
    let orch = setup_7_node_orch(cfg);

    let mut admitted = 0;
    let mut throttled = 0;
    for i in 1..=7 {
        let node = format!("node-{i:02}");
        if orch.begin_model_download(&node, "qwen2.5-coder-7b-q4").expect("slot") {
            admitted += 1;
        } else {
            throttled += 1;
        }
    }
    assert_eq!(admitted, 2);
    assert_eq!(throttled, 5);
    assert_eq!(orch.active_model_downloads().expect("count"), 2);

    orch.finish_model_download("node-01").expect("finish");
    assert!(orch.begin_model_download("node-03", "qwen2.5-coder-7b-q4").expect("retry"));
}

#[test]
fn fault_09_late_and_stale_fencing_receipt_rejected() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let req = make_request("fence-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    let lease = orch.acquire_lease_for_request(&req, &auth, 10_000).expect("lease");

    let err = orch
        .submit_result_check(&lease.lease_id, lease.generation, lease.fencing_token - 1, 12_000)
        .expect_err("stale token");
    assert!(matches!(err, ComputeError::FencingTokenStale { .. }));

    let expired_err = orch
        .submit_result_check(&lease.lease_id, lease.generation, lease.fencing_token, 50_000)
        .expect_err("expired receipt");
    assert!(matches!(expired_err, ComputeError::LeaseExpired { .. }));
}

#[test]
fn fault_10_network_partition_offline_node_and_wake_advisory() {
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");
    orch.transition_node_state("node-01", ResourceState::Offline, 10_000, "net_partition", "monitor", false)
        .expect("offline");

    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let mut req = make_request("wake-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    req.scheduling.allow_wake_advisory = true;

    let preview = orch.preview(&req, &auth, 11_000).expect("preview");
    assert!(!preview.admitted);
    let adv = preview.power_advisory.expect("wake advisory");
    assert_eq!(adv.action, PowerAction::WakeNode);
    assert!(adv.recommended_only);
}

#[test]
fn fault_11_lost_release_ack_blocks_reallocation() {
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let req1 = make_request("lost-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    let lease = orch.acquire_lease_for_request(&req1, &auth, 10_000).expect("lease");
    orch.reap_expired_leases(45_000).expect("expire without ack");

    let req2 = make_request("lost-2", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    let p = orch.preview(&req2, &auth, 46_000).expect("preview");
    assert!(!p.admitted, "unacked expired lease must block reallocation");

    orch.ack_release(&lease.lease_id, lease.generation, lease.fencing_token, "late_ack", 47_000)
        .expect("late ack");
    assert!(orch.preview(&req2, &auth, 48_000).expect("preview after ack").admitted);
}

#[test]
fn fault_12_idempotency_replay_and_payload_conflict() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let mut req = make_request("idem-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    req.idempotency_key = Some("idem-key-abc".to_string());
    let l1 = orch.acquire_lease_for_request(&req, &auth, 10_000).expect("first");
    let l2 = orch.acquire_lease_for_request(&req, &auth, 11_000).expect("replay");
    assert_eq!(l1.lease_id, l2.lease_id);
    assert_eq!(l1.fencing_token, l2.fencing_token);

    let mut conflict = req.clone();
    conflict.resources.min_vram_mib = 5_120;
    let err = orch
        .acquire_lease_for_request(&conflict, &auth, 12_000)
        .expect_err("payload mismatch must conflict");
    assert!(matches!(err, ComputeError::IdempotencyConflict { .. }));
    assert_eq!(err.http_status(), 409);
}

#[test]
fn fault_13_high_priority_preemption_protects_p0_and_plans_victim() {
    let cfg = OrchestratorConfig {
        min_victim_residency_ms: 1_000,
        preemption_cooldown_ms: 5_000,
        ..OrchestratorConfig::default()
    };
    let orch = ComputeOrchestrator::from_in_memory(cfg).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");

    let bg_auth = CallerAuthContext::default_for(CallerSystem::Scm, "bg");
    let mut bg = make_request("bg-1", "bg", CallerSystem::Scm, WorkloadKind::QloraTraining, ComputePriority::P4, 6_144);
    bg.scheduling.preemptible = true;
    bg.checkpoint_interval_secs = Some(60);
    let victim = orch.acquire_lease_for_request(&bg, &bg_auth, 10_000).expect("bg lease");

    let mut hi = make_request("hi-1", "dev", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    hi.scheduling.allow_preemption = true;
    let plan = orch
        .request_preemption_plan(&hi, 12_000)
        .expect("plan")
        .expect("must propose victim");
    assert_eq!(plan.victim_lease_ids, vec![victim.lease_id]);
    assert!(plan.requires_checkpoint);
}

#[test]
fn fault_14_preemption_cooldown_and_min_residency_prevent_thrashing() {
    let cfg = OrchestratorConfig {
        min_victim_residency_ms: 10_000,
        preemption_cooldown_ms: 30_000,
        ..OrchestratorConfig::default()
    };
    let orch = ComputeOrchestrator::from_in_memory(cfg).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");

    let bg_auth = CallerAuthContext::default_for(CallerSystem::Sms, "bg");
    let mut bg = make_request("bg-2", "bg", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P4, 4_096);
    bg.scheduling.preemptible = true;
    let _ = orch.acquire_lease_for_request(&bg, &bg_auth, 10_000).expect("bg");

    let mut hi = make_request("hi-2", "dev", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    hi.scheduling.allow_preemption = true;

    // Inside min_victim_residency_ms -> must NOT preempt.
    assert!(orch.request_preemption_plan(&hi, 15_000).expect("plan").is_none());

    // After residency -> allowed once.
    let plan = orch.request_preemption_plan(&hi, 25_000).expect("plan").expect("allowed");
    orch.execute_preemption_plan(&plan, "urgent_p1", 25_000).expect("exec");

    // Immediately inside cooldown -> blocked.
    assert!(orch.request_preemption_plan(&hi, 30_000).expect("plan").is_none());
}

#[test]
fn fault_15_uncheckpointed_formal_training_never_preempted() {
    let cfg = OrchestratorConfig {
        min_victim_residency_ms: 0,
        ..OrchestratorConfig::default()
    };
    let orch = ComputeOrchestrator::from_in_memory(cfg).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");

    let auth = CallerAuthContext::default_for(CallerSystem::Scm, "train");
    let mut train = make_request("train-unckpt", "train", CallerSystem::Scm, WorkloadKind::SftTraining, ComputePriority::P4, 6_144);
    train.scheduling.preemptible = true; // Even if caller sets preemptible=true...
    train.checkpoint_interval_secs = None; // ...missing checkpoint MUST protect formal training!
    train.capabilities.require_checkpoint_support = false;
    let _ = orch.acquire_lease_for_request(&train, &auth, 10_000).expect("train lease");

    let mut hi = make_request("hi-3", "dev", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    hi.scheduling.allow_preemption = true;
    assert!(
        orch.request_preemption_plan(&hi, 50_000).expect("plan").is_none(),
        "uncheckpointed training must NEVER be selected as preemption victim"
    );
}

#[test]
fn fault_16_insufficient_host_memory_and_storage_rejected() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");

    let mut big_ram = make_request("ram-1", "p", CallerSystem::Synoe, WorkloadKind::DataProcessing, ComputePriority::P2, 0);
    big_ram.resources.gpu_count = 0;
    big_ram.resources.memory_mib = 512_000;
    assert!(matches!(
        orch.preview(&big_ram, &auth, 10_000),
        Err(ComputeError::NoCompatibleGpu { .. })
    ));

    let mut big_disk = make_request("disk-1", "p", CallerSystem::Synoe, WorkloadKind::DatasetPreparation, ComputePriority::P3, 0);
    big_disk.resources.gpu_count = 0;
    big_disk.resources.storage_mib = 9_999_999;
    let err = orch.preview(&big_disk, &auth, 10_000).expect_err("storage check");
    assert!(matches!(err, ComputeError::StorageInsufficient { .. }));
    assert_eq!(err.http_status(), 507);
}

#[test]
fn fault_17_model_version_and_digest_mismatch_rejected() {
    let model = ModelRecord {
        model_id: "qwen2.5-coder-7b-q4".to_string(),
        version: "1.2.0".to_string(),
        weights_sha256: Some("abc123".to_string()),
        quant_format: Some("q4_k_m".to_string()),
        precision: Some("fp16".to_string()),
        context_len: Some(8192),
        state: ModelState::Ready,
        vram_mib: 5_120,
        cold_start_ms: Some(12_000),
        tokens_per_sec: Some(45),
        unload_ms: Some(1_000),
        lora_adapters: Vec::new(),
        compatible_gpus: Vec::new(),
    };
    assert!(verify_model_version_digest("qwen2.5-coder-7b-q4", "1.2.0", Some("abc123"), &model).is_ok());
    assert!(verify_model_version_digest("qwen2.5-coder-7b-q4", "2.0.0", Some("abc123"), &model).is_err());
    assert!(verify_model_version_digest("qwen2.5-coder-7b-q4", "1.2.0", Some("deadbeef"), &model).is_err());

    let cfg = OrchestratorConfig {
        admission: AdmissionConfig {
            expected_model_versions: vec![("qwen2.5-coder-7b-q4".to_string(), "2.0.0".to_string())],
            ..AdmissionConfig::default()
        },
        ..OrchestratorConfig::default()
    };
    let orch = setup_7_node_orch(cfg);
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let mut req = make_request("mv-1", "p", CallerSystem::Synoe, WorkloadKind::CodeGeneration, ComputePriority::P1, 4_096);
    req.model_id = Some("qwen2.5-coder-7b-q4".to_string());
    assert!(matches!(
        orch.preview(&req, &auth, 10_000),
        Err(ComputeError::InvalidRequest { .. })
    ));
}

#[test]
fn fault_18_diskless_node_reregistration_recovers_identity_and_claims() {
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    let topo = seed_orchestrator_topology(&orch, 1).expect("seed");
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let req = make_request("id-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    let lease = orch.acquire_lease_for_request(&req, &auth, 10_000).expect("lease");

    let mut rebooted_gpu = topo[0].1.clone();
    rebooted_gpu.state = ResourceState::Idle;
    rebooted_gpu.reserved_vram_mib = 0;
    rebooted_gpu.active_leases = Vec::new();
    let updated = orch.upsert_gpu(rebooted_gpu).expect("re-register");
    assert!(updated.generation > topo[0].1.generation);
    assert_eq!(updated.active_leases, vec![lease.lease_id]);
    assert_eq!(updated.reserved_vram_mib, 4_096);
}

#[test]
fn fault_19_unknown_outcome_is_terminal_and_policy_weights_validated() {
    let mut store = ComputeStore::open_in_memory().expect("store");
    let job = ComputeJobRecord {
        job_id: "job-unk".to_string(),
        request_id: "req-unk".to_string(),
        project_id: "p".to_string(),
        caller: CallerSystem::Synoe,
        workload_type: WorkloadKind::LlmInference,
        priority: ComputePriority::P1,
        state: ComputeJobState::Running,
        wait_reason: None,
        lease_id: None,
        node_id: None,
        gpu_uuids: Vec::new(),
        model_id: None,
        progress_pct: Some(50),
        estimated_remaining_ms: None,
        created_at_ms: 1_000,
        updated_at_ms: 2_000,
        started_at_ms: Some(1_000),
        completed_at_ms: None,
        error_code: None,
        error_message: None,
        kernel_run_id: None,
        work_id: None,
        attempt_id: None,
        requested_priority: ComputePriority::P1,
        effective_priority: ComputePriority::P1,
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
    store.upsert_job(&job).expect("upsert");
    store
        .transition_job_state("job-unk", ComputeJobState::UnknownOutcome, 3_000, "worker_lost", "watchdog")
        .expect("unknown outcome");
    assert!(
        store
            .transition_job_state("job-unk", ComputeJobState::Completed, 4_000, "illegal", "watchdog")
            .is_err()
    );

    let bad_policy = SchedulingPolicy {
        weights: ScoringWeights {
            completion_time: 50,
            model_residency: 50,
            vram_headroom: 10,
            historical_perf: 0,
            node_health: 0,
            energy_cost: 0,
            network_cost: 0,
        },
        ..SchedulingPolicy::default()
    };
    assert!(store.set_policy(&bad_policy, 5_000).is_err());
}

#[test]
fn fault_20_power_advisories_readonly_and_protect_active_leases() {
    let cfg = OrchestratorConfig {
        idle_sleep_after_ms: 60_000,
        ..OrchestratorConfig::default()
    };
    let orch = ComputeOrchestrator::from_in_memory(cfg).expect("orch");
    seed_orchestrator_topology(&orch, 2).expect("seed");

    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let mut req = make_request("pwr-1", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 4_096);
    req.scheduling.preferred_node_id = Some("node-01".to_string());
    req.scheduling.mode_override = Some(SchedulingMode::ManualReservation);
    let _ = orch.acquire_lease_for_request(&req, &auth, 10_000).expect("lease on node-01");

    let advisories = orch.power_advisories(100_000).expect("advisories");
    for adv in &advisories {
        assert!(adv.recommended_only, "power advisories must be recommended_only");
    }
    let n1 = advisories.iter().find(|a| a.node_id == "node-01").expect("node-01");
    let n2 = advisories.iter().find(|a| a.node_id == "node-02").expect("node-02");
    assert_ne!(n1.action, PowerAction::IdlePowerOff);
    assert_eq!(n2.action, PowerAction::IdlePowerOff);
}

#[test]
fn fault_21_aging_prevents_starvation_and_policy_flags_enforced() {
    let cfg = OrchestratorConfig {
        aging_step_ms: 10_000,
        aging_max_boost: 2,
        ..OrchestratorConfig::default()
    };
    let orch = ComputeOrchestrator::from_in_memory(cfg).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");

    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "p");
    let blocker = make_request("blk", "p", CallerSystem::Synoe, WorkloadKind::LlmInference, ComputePriority::P1, 6_144);
    let _ = orch.acquire_lease_for_request(&blocker, &auth, 10_000).expect("blocker");

    let bg_auth = CallerAuthContext::default_for(CallerSystem::Scm, "bg");
    let low = make_request("low-aged", "bg", CallerSystem::Scm, WorkloadKind::OfflineAnalysis, ComputePriority::P5, 4_096);
    let q = orch.submit_job(&low, &bg_auth, 10_000).expect("queued");
    assert!(matches!(q, SubmitJobOutcome::Queued { .. }));

    let view = orch.queue(35_000).expect("queue");
    assert_eq!(view[0].aging_boost, 2);
    assert_eq!(view[0].effective_priority, ComputePriority::P3);

    orch.set_control_flags(
        ControlFlags {
            scheduler_paused: true,
            background_enabled: false,
        },
        36_000,
    )
    .expect("pause");
    let err = orch.preview(&low, &bg_auth, 37_000).expect_err("paused");
    assert!(matches!(err, ComputeError::ResourceBusy { .. }));
}

#[test]
fn fault_22_all_six_scheduling_modes_and_observability_snapshots() {
    let orch = setup_7_node_orch(OrchestratorConfig::default());
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "obs");
    let mut req = make_request("mode-1", "obs", CallerSystem::Synoe, WorkloadKind::CodeGeneration, ComputePriority::P1, 4_096);
    req.model_id = Some("qwen2.5-coder-7b-q4".to_string());

    for mode in SchedulingMode::ALL {
        req.scheduling.mode_override = Some(mode);
        let p = orch.preview(&req, &auth, 10_000).expect("preview");
        assert_eq!(p.mode, mode);
        assert!(!p.side_effects);
        assert_eq!(p.decision_sha256.len(), 64);
    }

    let hb_n = NodeHeartbeat {
        node_id: "node-01".to_string(),
        timestamp_ms: 15_000,
        cpu_usage_pct: None,
        memory_available_mib: None,
        network_status: None,
        worker_version: None,
    };
    let hb_g = GpuHeartbeat {
        gpu_uuid: "GPU-AECP-0001".to_string(),
        timestamp_ms: 15_000,
        vram_used_mib: None,
        vram_available_mib: None,
        gpu_utilization_pct: None,
        memory_utilization_pct: None,
        temperature_celsius: Some(61),
        power_draw_watts: None,
        power_limit_watts: None,
        loaded_models: None,
        active_workloads: None,
        health_score: Some(99),
    };
    orch.record_heartbeat(&hb_n, &[hb_g]).expect("heartbeat");
    orch.update_storage_view(StorageNetworkView {
        node_id: "node-01".to_string(),
        storage_total_mib: Some(262_144),
        storage_available_mib: Some(100_000),
        cache_available_mib: Some(16_384),
        network_status: "online".to_string(),
        link_speed_mbps: Some(1_000),
        latency_ms: Some(1),
    })
    .expect("storage");

    orch.transition_node_state("node-02", ResourceState::Draining, 12_000, "maintenance_prep", "ops", false)
        .expect("drain transition");
    let ov = orch.overview(15_000).expect("overview");
    assert_eq!(ov.total_nodes, 7);
    let hist = orch.history(10_000, 15_000).expect("history");
    assert!(!hist.transitions.is_empty());
    assert!(hist.transitions.iter().all(|t| t.timestamp_ms >= 5_000));
    let _ = WaitReason::ALL;
}

#[test]
fn sim_7_14_30_nodes_and_baseline_a_to_f_comparison() {
    for node_count in [7_usize, 14, 30] {
        let mut cfg = SimulationConfig::for_nodes(node_count, 2026_1230);
        cfg.baseline = BaselineKind::FHistoryPredictive;
        let report = run_simulation(&cfg).expect("simulation");
        assert!(report.simulated, "simulation must explicitly mark simulated=true");
        assert_eq!(report.exclusive_double_allocations, 0);
        assert_eq!(report.stale_lease_overwrites, 0);
        assert_eq!(report.max_single_gpu_vram_mib, 8_192);
        assert_eq!(report.rejected_jobs, 1, "oversized >8GB probe must be honestly rejected");
        assert_eq!(report.completed_jobs + report.rejected_jobs, report.total_jobs);
        println!(
            "[SIM simulated=true nodes={node_count}] baseline={} completed={}/{} rejected={} double_alloc={} stale_ow={} preview_p95_us={} acq_p95_us={} thr={:.1}/h util={:.1}% wait_avg={}ms wait_p95={}ms preempt={} cold={} warm={} energy={:.2}Wh",
            report.baseline.as_str(),
            report.completed_jobs,
            report.total_jobs,
            report.rejected_jobs,
            report.exclusive_double_allocations,
            report.stale_lease_overwrites,
            report.preview_latency_p95_us,
            report.idle_acquire_latency_p95_us,
            report.throughput_jobs_per_hour,
            report.gpu_utilization_pct,
            report.avg_wait_ms,
            report.p95_wait_ms,
            report.preemption_count,
            report.cold_model_loads,
            report.warm_model_hits,
            report.estimated_energy_wh,
        );
    }

    let cmp = run_baseline_comparison(7, 2026_1230).expect("baseline A-F comparison");
    assert!(cmp.simulated);
    assert_eq!(cmp.results.len(), 6);
    println!("[SIM simulated=true BASELINE A-F COMPARISON (7 nodes: 4x3060Ti + 3x2060S)]");
    for r in &cmp.results {
        assert!(r.simulated);
        assert_eq!(r.exclusive_double_allocations, 0);
        assert_eq!(r.stale_lease_overwrites, 0);
        assert_eq!(r.rejected_jobs, 1);
        println!(
            "  {} | thr={:.1}/h | util={:.1}% | avg_wait={}ms | p95_wait={}ms | preempt={} | warm={} | cold={} | energy={:.2}Wh",
            r.baseline.as_str(),
            r.throughput_jobs_per_hour,
            r.gpu_utilization_pct,
            r.avg_wait_ms,
            r.p95_wait_ms,
            r.preemption_count,
            r.warm_model_hits,
            r.cold_model_loads,
            r.estimated_energy_wh,
        );
    }
}

#[test]
fn v101_c03_acquire_lease_busy_leaves_no_ghost_queued_job() {
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");
    let auth = CallerAuthContext::default_for(CallerSystem::Sms, "proj-sms");
    let mut r1 = make_request("r1", "proj-sms", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    r1.idempotency_key = Some("k1".to_string());
    let (j1, l1) = orch.acquire_lease_and_job_for_request(&r1, &auth, 10_000).expect("first lease");
    assert_eq!(j1.lease_id.as_deref(), Some(l1.lease_id.as_str()));

    let mut r2 = make_request("r2", "proj-sms", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    r2.idempotency_key = Some("k2".to_string());
    assert!(matches!(
        orch.acquire_lease_for_request(&r2, &auth, 10_100),
        Err(ComputeError::ResourceBusy { .. })
    ));
    // Must leave ZERO queued job or persisted queued request.
    assert!(orch.get_job("job-r2").expect("get").is_none());
    assert!(orch.queue(10_100).expect("queue").is_empty());

    // After releasing l1, dispatch_next_queued must NOT produce any ghost job.
    orch.ack_release(&l1.lease_id, l1.generation, l1.fencing_token, "done", 10_200).expect("release");
    let dispatched = orch.dispatch_next_queued(10_300).expect("dispatch");
    assert!(dispatched.is_empty());
}

#[test]
fn v101_c02_c04_c05_queued_idempotency_restart_and_terminal_replay() {
    use axon_pool_scheduler::compute::SubmitJobV101Outcome;
    let dir = tempdir().expect("dir");
    let db = dir.path().join("aecp.sqlite");
    let auth_a = CallerAuthContext::default_for(CallerSystem::Sms, "proj-a");
    let auth_b = CallerAuthContext::default_for(CallerSystem::Sms, "proj-b");

    let (blocker_lease, queued_job_id) = {
        let orch = ComputeOrchestrator::new_at(ComputeStore::open(&db).expect("open"), OrchestratorConfig::default(), 10_000);
        seed_orchestrator_topology(&orch, 1).expect("seed");
        let mut r1 = make_request("blk", "proj-a", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
        r1.idempotency_key = Some("shared-key".to_string());
        let (_, l1) = orch.acquire_lease_and_job_for_request(&r1, &auth_a, 10_000).expect("blk");

        let mut rq = make_request("qjob", "proj-a", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
        rq.idempotency_key = Some("q-key".to_string());
        let q1 = orch.submit_job_v101(&rq, &auth_a, 10_100).expect("queue 1");
        let q2 = orch.submit_job_v101(&rq, &auth_a, 10_200).expect("queue replay");
        let qid = match q1 {
            SubmitJobV101Outcome::Queued { job, replayed, .. } => {
                assert!(!replayed);
                assert!(job.lease_id.is_none());
                job.job_id
            }
            other => panic!("expected queued, got {other:?}"),
        };
        assert!(matches!(q2, SubmitJobV101Outcome::Queued { replayed: true, .. }));
        assert_eq!(orch.queue(10_200).expect("queue").len(), 1);

        // Same key in different project must not conflict (C05).
        let mut r_other = make_request("other", "proj-b", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
        r_other.idempotency_key = Some("shared-key".to_string());
        assert!(matches!(
            orch.submit_job_v101(&r_other, &auth_b, 10_250),
            Ok(SubmitJobV101Outcome::Queued { replayed: false, .. })
        ));
        (l1, qid)
    };

    // Simulate restart via new_at; queued job must reload and replay cleanly without re-creating.
    let reopened = ComputeOrchestrator::new_at(ComputeStore::open(&db).expect("reopen"), OrchestratorConfig::default(), 10_500);
    let mut rq = make_request("qjob", "proj-a", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    rq.idempotency_key = Some("q-key".to_string());
    let replayed = reopened.submit_job_v101(&rq, &auth_a, 10_500).expect("replay after restart");
    assert!(matches!(replayed, SubmitJobV101Outcome::Queued { ref job, replayed: true, .. } if job.job_id == queued_job_id));

    // Payload mismatch with same key -> IdempotencyConflict (409).
    let mut bad = rq.clone();
    bad.resources.min_vram_mib = 2_048;
    assert!(matches!(reopened.submit_job_v101(&bad, &auth_a, 10_600), Err(ComputeError::IdempotencyConflict { .. })));

    // Release blocker, dispatch queued, cancel terminal, replay must return TerminalReplay (never re-dispatch!).
    reopened.ack_release(&blocker_lease.lease_id, blocker_lease.generation, blocker_lease.fencing_token, "done", 10_700).expect("rel");
    let dispatched = reopened.dispatch_next_queued(10_800).expect("dispatch");
    assert!(dispatched.iter().any(|o| matches!(o, SubmitJobOutcome::Dispatched { job, .. } if job.job_id == queued_job_id)));
    let j = reopened.get_job(&queued_job_id).expect("get").expect("exists");
    let lid = j.lease_id.clone().expect("bound lease");
    let l = reopened.get_lease(&lid).expect("get lease").expect("lease exists");
    let cancelled = reopened.cancel_job(&queued_job_id, CallerSystem::Sms, "proj-a", false, Some((&l.lease_id, l.generation, l.fencing_token)), "stop", 10_900).expect("cancel");
    assert!(!cancelled.gpu_released);
    assert!(cancelled.release_required);
    let term_replay = reopened.submit_job_v101(&rq, &auth_a, 11_000).expect("terminal replay");
    assert!(matches!(term_replay, SubmitJobV101Outcome::TerminalReplay { already_terminal: true, replayed: true, .. }));
}

#[test]
fn v101_c08_cancel_queued_prevents_dispatch_and_c06_large_fencing() {
    use axon_pool_scheduler::compute::SubmitJobV101Outcome;
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");
    let floor = 9_007_199_254_740_992_u64;
    orch.set_fencing_token_floor(floor, 10_000).expect("seed floor");

    let auth = CallerAuthContext::default_for(CallerSystem::Sms, "p-sms");
    let r1 = make_request("first", "p-sms", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    let (_, l1) = orch.acquire_lease_and_job_for_request(&r1, &auth, 10_000).expect("acquire");
    assert_eq!(l1.fencing_token, 9_007_199_254_740_993_u64);

    let rq = make_request("cancel-me", "p-sms", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    assert!(matches!(orch.submit_job_v101(&rq, &auth, 10_100), Ok(SubmitJobV101Outcome::Queued { .. })));
    let c1 = orch.cancel_job("job-cancel-me", CallerSystem::Sms, "p-sms", false, None, "user_abort", 10_200).expect("cancel queued");
    assert_eq!(c1.job.state, ComputeJobState::Cancelled);
    assert!(!c1.already_terminal);
    let c2 = orch.cancel_job("job-cancel-me", CallerSystem::Sms, "p-sms", false, None, "repeat", 10_250).expect("cancel repeat");
    assert!(c2.already_terminal);

    // Release l1 and verify cancelled job is NOT dispatched.
    orch.ack_release(&l1.lease_id, l1.generation, l1.fencing_token, "done", 10_300).expect("rel");
    assert!(orch.dispatch_next_queued(10_400).expect("dispatch").is_empty());

    // C13: SMS forbidden from requesting P0 or P1.
    let p1 = make_request("sms-p1", "p-sms", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P1, 4_096);
    assert!(matches!(
        orch.submit_job_v101(&p1, &auth, 10_500),
        Err(ComputeError::PriorityEscalationDenied { .. })
    ));
}

#[test]
fn v101_cpu_fallback_lease_clears_gpu_metadata() {
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");
    let auth = CallerAuthContext::default_for(CallerSystem::Sms, "p-cpu");
    let blocker = make_request("gpu-blk", "p-cpu", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    let (_, _) = orch.acquire_lease_and_job_for_request(&blocker, &auth, 10_000).expect("blk");

    let mut cpu_req = make_request("cpu-fb", "p-cpu", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    cpu_req.resources.allow_cpu_fallback = true;
    cpu_req.resources.exclusive_gpu = true;
    let (_, cpu_lease) = orch.acquire_lease_and_job_for_request(&cpu_req, &auth, 10_100).expect("cpu fallback");
    assert!(cpu_lease.gpu_uuids.is_empty());
    assert_eq!(cpu_lease.resource_type, "cpu");
    assert_eq!(cpu_lease.reserved_vram_mib, 0);
}

#[test]
fn v101_cold_model_download_slots_release_and_never_deadlock() {
    use axon_pool_scheduler::compute::SubmitJobV101Outcome;
    let cfg = OrchestratorConfig {
        max_concurrent_model_downloads: 2,
        ..OrchestratorConfig::default()
    };
    let orch = ComputeOrchestrator::from_in_memory(cfg).expect("orch");
    seed_orchestrator_topology(&orch, 2).expect("seed 2 nodes");
    let auth = CallerAuthContext::default_for(CallerSystem::Sms, "p-cold");

    // 4 consecutive cold-model cycles (> max_concurrent_model_downloads=2) must all dispatch and release cleanly.
    for i in 0..4 {
        let mut req = make_request(
            &format!("cold-{i}"),
            "p-cold",
            CallerSystem::Sms,
            WorkloadKind::Embedding,
            ComputePriority::P3,
            4_096,
        );
        req.model_id = Some("bge-m3-embed".to_string());
        req.idempotency_key = Some(format!("cold-k-{i}"));
        let out = orch.submit_job_v101(&req, &auth, 10_000 + i * 1_000).expect("submit cold");
        let lease = match out {
            SubmitJobV101Outcome::Dispatched { lease, .. } => lease,
            other => panic!("cycle {i}: expected dispatched, got {other:?}"),
        };
        let params = axon_pool_scheduler::compute::ReleaseAckParams {
            lease_id: lease.lease_id.clone(),
            caller: Some(CallerSystem::Sms),
            project_id: Some("p-cold".to_string()),
            job_id: Some(lease.task_id.clone()),
            generation: lease.generation,
            fencing_token: lease.fencing_token,
            is_preempt_ack: false,
            preempt_round: None,
            checkpoint_ref: None,
            worker_stop_evidence: Some(axon_core::compute::WorkerStopEvidence {
                worker_stopped: true,
                stopped_at_ms: Some(10_500 + i * 1_000),
                evidence_id: Some(format!("ev-cold-{i}")),
                evidence_timestamp_ms: Some(10_500 + i * 1_000),
                ..axon_core::compute::WorkerStopEvidence::default()
            }),
            client_claimed_verified: None,
            reason: "done".to_string(),
        };
        let out = orch.ack_release_r2(params, false, 10_500 + i * 1_000).expect("release");
        assert!(!out.quarantined);
        assert_eq!(orch.active_model_downloads().expect("count"), 0, "download slot leaked at cycle {i}");
    }
}

#[test]
fn r2_default_deny_verifier_stub_and_isolated_recovery() {
    use axon_core::compute::{DeviceReleaseStatus, WorkerStopEvidence};
    use axon_pool_scheduler::compute::{
        ReleaseAckParams, SimulatedDeviceEntry, VerifierMode,
    };
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");
    let auth = CallerAuthContext::default_for(CallerSystem::Sms, "p-r2");
    let req = make_request("r2-1", "p-r2", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    let (_, l1) = orch.acquire_lease_and_job_for_request(&req, &auth, 10_000).expect("acquire");

    // Deprecated client claim alone without WorkerStopEvidence -> MissingEvidence quarantine.
    let miss = orch
        .ack_release_r2(
            ReleaseAckParams {
                lease_id: l1.lease_id.clone(),
                caller: Some(CallerSystem::Sms),
                project_id: Some("p-r2".into()),
                job_id: Some(l1.task_id.clone()),
                generation: l1.generation,
                fencing_token: l1.fencing_token,
                is_preempt_ack: false,
                preempt_round: None,
                checkpoint_ref: None,
                worker_stop_evidence: None,
                client_claimed_verified: Some(true),
                reason: "claim_only".into(),
            },
            false,
            10_100,
        )
        .expect("ack outcome");
    assert!(miss.quarantined);
    assert_eq!(miss.device_verification.unwrap().status, DeviceReleaseStatus::MissingEvidence);

    // RealGpuProbeStubVerifier always denies release and recovery.
    orch.set_verifier_mode(VerifierMode::RealGpuProbeStub);
    let stub_ack = orch
        .ack_release_r2(
            ReleaseAckParams {
                lease_id: l1.lease_id.clone(),
                caller: Some(CallerSystem::Sms),
                project_id: Some("p-r2".into()),
                job_id: Some(l1.task_id.clone()),
                generation: l1.generation,
                fencing_token: l1.fencing_token,
                is_preempt_ack: false,
                preempt_round: None,
                checkpoint_ref: None,
                worker_stop_evidence: Some(WorkerStopEvidence {
                    worker_stopped: true,
                    stopped_at_ms: Some(10_200),
                    evidence_id: Some("ev-1".into()),
                    ..WorkerStopEvidence::default()
                }),
                client_claimed_verified: Some(true),
                reason: "stub".into(),
            },
            false,
            10_200,
        )
        .expect("stub ack");
    assert!(stub_ack.quarantined);
    assert_eq!(stub_ack.device_verification.unwrap().status, DeviceReleaseStatus::UnverifiedRealGpuProbePending);

    // Back to simulated mode, conflict on occupied device blocks recovery.
    orch.set_verifier_mode(VerifierMode::Simulated);
    let gpu_uuid = l1.gpu_uuids[0].clone();
    orch.set_simulated_device_state(
        &gpu_uuid,
        SimulatedDeviceEntry { occupied: true, residual_vram_mib: 2048, ..SimulatedDeviceEntry::default() },
    );
    assert!(matches!(
        orch.verify_and_recover_gpu(&gpu_uuid, true, None, Some("ops"), "still_busy", 10_300),
        Err(ComputeError::QuarantineRequiresVerification { .. })
    ));

    // Clear conflict -> recovery succeeds; repeat returns idempotent_noop=true.
    orch.clear_simulated_device_state(Some(&gpu_uuid));
    let (gpu, rec1, _) = orch.verify_and_recover_gpu(&gpu_uuid, true, None, Some("ops"), "verified_free", 10_400).expect("recover");
    assert_eq!(gpu.state, ResourceState::Idle);
    assert!(!rec1.idempotent_noop);
    let (_, rec2, _) = orch.verify_and_recover_gpu(&gpu_uuid, true, None, Some("ops"), "repeat", 10_500).expect("repeat");
    assert!(rec2.idempotent_noop);
}

#[test]
fn r3_c32_sms_identity_enforced_with_zero_residue_and_c34_multichunk() {
    use std::collections::BTreeMap;
    use axon_core::compute::{BATCH_DIGEST_ALGO_V1, ComputeReceiptRequest, compute_batch_digest_v1};
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default()).expect("orch");
    seed_orchestrator_topology(&orch, 1).expect("seed");
    let auth = CallerAuthContext::default_for(CallerSystem::Sms, "p-r3");

    // C32: Missing attempt_id rejected on BOTH submit_job_v101 AND acquire_lease_and_job_for_request.
    let mut bad = make_request("bad-id", "p-r3", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    bad.attempt_id = None;
    bad.idempotency_key = Some("k-bad-1".into());
    assert!(matches!(orch.submit_job_v101(&bad, &auth, 10_000), Err(ComputeError::InvalidRequest { .. })));
    assert!(matches!(orch.acquire_lease_and_job_for_request(&bad, &auth, 10_000), Err(ComputeError::InvalidRequest { .. })));
    assert!(orch.get_job("job-bad-id").expect("get").is_none());
    assert!(orch.queue(10_000).expect("q").is_empty());

    // C34: Multi-chunk digest map, out-of-order acceptance, dup (job, chunk) conflict, wrong chunk digest mismatch.
    let d0 = axon_core::sha256_hex(b"chunk-0");
    let d1 = axon_core::sha256_hex(b"chunk-1");
    let mut digests = BTreeMap::new();
    digests.insert("c0".to_string(), d0.clone());
    digests.insert("c1".to_string(), d1.clone());
    let batch = compute_batch_digest_v1(&digests);
    let mut mc = make_request("mc-1", "p-r3", CallerSystem::Sms, WorkloadKind::Embedding, ComputePriority::P3, 4_096);
    mc.chunk_range = Some("c0..c1".into());
    mc.chunk_digests = Some(digests);
    mc.batch_digest_algo = Some(BATCH_DIGEST_ALGO_V1.into());
    mc.input_digest = Some(batch);
    mc.target_store = Some("qdrant-test".into());
    mc.idempotency_key = Some("k-mc-1".into());
    let (job, lease) = orch.acquire_lease_and_job_for_request(&mc, &auth, 10_100).expect("mc acquire");
    assert!(job.started_at_ms.is_some());

    // Out-of-order chunk c1 accepted first.
    let res1 = axon_core::sha256_hex(b"res-1");
    let r_c1 = ComputeReceiptRequest {
        job_id: job.job_id.clone(),
        lease_id: lease.lease_id.clone(),
        generation: lease.generation,
        fencing_token: lease.fencing_token,
        attempt_id: job.attempt_id.clone().unwrap(),
        receipt_id: "rc-c1".into(),
        chunk_id: "c1".into(),
        input_digest: d1,
        result_digest: res1.clone(),
        model_version: Some("bge-v1".into()),
        manifest_digest: None,
        result_ref: None,
        checkpoint_ref: None,
        idempotency_key: None,
        work_id: job.work_id.clone(),
        input_version: Some("v1".into()),
        target_store: Some("qdrant-test".into()),
    };
    let (_, replayed) = orch.accept_receipt(CallerSystem::Sms, "p-r3", &r_c1, 10_200).expect("c1 ok");
    assert!(!replayed);

    // Duplicate (job_id, chunk_id) with different receipt_id -> IdempotencyConflict (409).
    let mut dup_chunk = r_c1.clone();
    dup_chunk.receipt_id = "rc-c1-dup".into();
    assert!(matches!(
        orch.accept_receipt(CallerSystem::Sms, "p-r3", &dup_chunk, 10_250),
        Err(ComputeError::IdempotencyConflict { .. })
    ));

    // Wrong chunk digest -> ReceiptBindingMismatch (409).
    let mut wrong_digest = r_c1.clone();
    wrong_digest.receipt_id = "rc-c0-bad".into();
    wrong_digest.chunk_id = "c0".into();
    wrong_digest.input_digest = axon_core::sha256_hex(b"wrong");
    assert!(matches!(
        orch.accept_receipt(CallerSystem::Sms, "p-r3", &wrong_digest, 10_300),
        Err(ComputeError::ReceiptBindingMismatch { .. })
    ));

    // Ledger snapshot includes receipt_audits & event_seq.
    let snap = orch.export_ledger_snapshot().expect("snap");
    assert!(snap.receipt_audits.len() >= 3);
    assert_eq!(snap.receipt_accepted_count, 1);
    assert_eq!(snap.receipt_rejected_count, 2);
}

#[test]
fn r3_ledger_export_over_500_events_unbounded_and_paginated() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("r3_sim.db");
    let orch = ComputeOrchestrator::new_at(
        axon_store::compute::ComputeStore::open(&db_path).expect("open store"),
        OrchestratorConfig::default(),
        10_000,
    );
    orch.set_active_context(Some("run-sim"), Some("round_3"), Some("C36"), 10_000)
        .expect("ctx");

    // Seed 620 timeline events directly via the store inside a single DB, ending with
    // LAST_VALID_EXEC (618), DEVICE_RELEASE_VERIFIED (619), SUCCESSOR_LEASE_ISSUED (620).
    {
        let mut store = axon_store::compute::ComputeStore::open(&db_path).expect("store handle");
        for i in 1..=617 {
            store
                .record_timeline_event(
                    "WORKER_STOP_ACK",
                    10_000 + i,
                    Some(&format!("job-{i}")),
                    None,
                    None,
                    Some("node-1"),
                    &serde_json::json!({"i": i}),
                )
                .expect("ev");
        }
        store
            .record_timeline_event(
                "LAST_VALID_EXEC",
                20_000,
                Some("job-tail"),
                Some("lease-tail"),
                Some("GPU-1"),
                Some("node-1"),
                &serde_json::json!({"receipt_id": "rcpt-tail-618"}),
            )
            .expect("exec");
        store
            .record_timeline_event(
                "DEVICE_RELEASE_VERIFIED",
                20_001,
                Some("job-tail"),
                Some("lease-tail"),
                Some("GPU-1"),
                Some("node-1"),
                &serde_json::json!({"gpu_uuids": ["GPU-1"]}),
            )
            .expect("rel");
        store
            .record_timeline_event(
                "SUCCESSOR_LEASE_ISSUED",
                20_002,
                Some("job-next"),
                Some("lease-next"),
                Some("GPU-1"),
                Some("node-1"),
                &serde_json::json!({"generation": 1}),
            )
            .expect("succ");
    }

    // Unbounded export sees ALL 620 events with zero truncation.
    let full = orch.export_ledger_snapshot().expect("full snap");
    assert_eq!(full.event_seq, 620);
    assert_eq!(full.timeline_events_total, 620);
    assert_eq!(full.events_returned, 620);
    assert_eq!(full.timeline_events.len(), 620);
    assert_eq!(full.page_first_event_id, Some(1));
    assert_eq!(full.page_last_event_id, Some(620));
    assert!(!full.has_more);
    assert!(!full.events_truncated);
    assert_eq!(full.next_after_id, None);
    assert_eq!(full.timeline_events[617].event_type, "LAST_VALID_EXEC");
    assert_eq!(full.timeline_events[618].event_type, "DEVICE_RELEASE_VERIFIED");
    assert_eq!(full.timeline_events[619].event_type, "SUCCESSOR_LEASE_ISSUED");

    // Paginated export (limit=200) reports true event_seq == 620 on EVERY page and stitches 1..=620.
    let mut after = 0_i64;
    let mut stitched = Vec::new();
    let mut pages = 0usize;
    loop {
        let p = orch
            .export_ledger_snapshot_paginated(Some(after), Some(200))
            .expect("page snap");
        pages += 1;
        assert_eq!(p.event_seq, 620, "true high-water mark must not depend on page size");
        assert_eq!(p.timeline_events_total, 620);
        assert_eq!(p.events_returned, p.timeline_events.len());
        assert_eq!(p.events_truncated, p.has_more);
        if p.has_more {
            after = p.next_after_id.expect("next_after_id required when has_more");
        }
        stitched.extend(p.timeline_events.into_iter().map(|e| e.event_id));
        if !p.has_more {
            break;
        }
    }
    assert_eq!(pages, 4);
    assert_eq!(stitched, (1..=620).collect::<Vec<i64>>());
}
