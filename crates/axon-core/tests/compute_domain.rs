//! Unit and contract tests for the AECP V1.0 pure domain model (`axon_core::compute`).

use std::collections::BTreeSet;

use axon_core::compute::{
    BATCH_DIGEST_ALGO_V1, CallerSystem, CandidateExplanation, CapabilitySpec, ComputeError,
    ComputeJobRecord, ComputeJobState, ComputeLease, ComputePriority, ComputeReceiptRequest,
    ComputeRequest, CpuPoolView, DataScope, DeviceReleaseStatus, DeviceVerificationRecord,
    ExcludedCandidate, GpuRecord, GpuRecoveryRecord, LeaseState, ModelRecord, ModelState,
    NodeRecord, PerfObservation, PerfSummary, PowerAction, PowerAdvisory, PreemptionPlan,
    ReceiptAuditRecord, ReceiptVerdict, ResourceSpec, ResourceState, SchedulePreviewResponse,
    SchedulingMode, SchedulingPolicy, SchedulingSpec, ScoringWeights, StateTransitionRecord,
    StorageNetworkView, TimelineEventRecord, WaitReason, WorkerStopEvidence, WorkloadCategory,
    WorkloadKind, can_transition, check_raw_receipt_json, chunk_in_range, compute_batch_digest_v1,
    is_valid_sha256_hex, validate_chunk_range_expr, validate_transition, validate_transition_for,
};

fn sample_node(cpu_usage_pct: Option<f64>) -> NodeRecord {
    NodeRecord {
        node_id: "node-gpu-01".to_string(),
        hostname: "gpu-box-01".to_string(),
        node_type: "gpu_worker".to_string(),
        operating_system: "linux".to_string(),
        state: ResourceState::Idle,
        cpu_model: "AMD Ryzen 7".to_string(),
        cpu_cores: 8,
        cpu_threads: 16,
        cpu_usage_pct,
        memory_total_mib: 65_536,
        memory_available_mib: 49_152,
        network_status: "online".to_string(),
        capabilities: vec!["cuda".to_string(), "docker".to_string()],
        worker_version: Some("1.0.0".to_string()),
        last_heartbeat_ms: 1_700_000_000_000,
        resource_owner: None,
        enabled: true,
        maintenance_mode: false,
        power_controllable: true,
        idle_power_watts: Some(55),
        max_power_watts: Some(320),
        endpoint_id_ref: Some("local-gpu".to_string()),
        generation: 3,
        tags: vec!["lan".to_string()],
    }
}

fn sample_gpu() -> GpuRecord {
    GpuRecord {
        gpu_id: "0".to_string(),
        gpu_uuid: "GPU-11111111-2222-3333-4444-555555555555".to_string(),
        node_id: "node-gpu-01".to_string(),
        gpu_model: "RTX 3070".to_string(),
        architecture: "Ampere".to_string(),
        compute_capability: "8.6".to_string(),
        driver_version: "550.54".to_string(),
        cuda_version: "12.4".to_string(),
        vram_total_mib: 8192,
        vram_used_mib: 1024,
        vram_available_mib: 7168,
        reserved_vram_mib: 2048,
        gpu_utilization_pct: Some(12),
        memory_utilization_pct: None,
        temperature_celsius: Some(41),
        power_draw_watts: Some(35),
        power_limit_watts: Some(220),
        supported_precision: vec!["fp16".to_string(), "int8".to_string()],
        supported_backends: vec!["cuda".to_string(), "llama.cpp".to_string()],
        loaded_models: vec!["qwen2.5-coder-7b".to_string()],
        active_workloads: vec![],
        active_leases: vec![],
        state: ResourceState::Idle,
        generation: 5,
        last_heartbeat_ms: 1_700_000_000_000,
        health_score: 98,
    }
}

#[test]
fn resource_state_has_15_unique_states_and_case_insensitive_serde() {
    assert_eq!(ResourceState::ALL.len(), 15);
    let mut names = BTreeSet::new();
    for state in ResourceState::ALL {
        assert!(names.insert(state.as_str()));
        assert!(!state.label_zh().is_empty());

        let json = serde_json::to_string(&state).unwrap();
        assert_eq!(json, format!("\"{}\"", state.as_str()));

        let decoded: ResourceState = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, state);

        let lower = format!("\"{}\"", state.as_str().to_ascii_lowercase());
        let decoded_lower: ResourceState = serde_json::from_str(&lower).unwrap();
        assert_eq!(decoded_lower, state);
    }
    assert_eq!(ResourceState::default(), ResourceState::Unknown);
    assert!(ResourceState::Idle.is_schedulable());
    assert!(!ResourceState::Running.is_schedulable());
}

#[test]
fn faulted_states_cannot_auto_recover_without_verification() {
    for faulted in [
        ResourceState::Error,
        ResourceState::Quarantined,
        ResourceState::Offline,
        ResourceState::Unknown,
    ] {
        assert!(faulted.requires_verification_for_recovery());
        let err = validate_transition(faulted, ResourceState::Idle, false).unwrap_err();
        assert_eq!(err.code(), "quarantine_requires_verification");
        assert_eq!(err.http_status(), 409);
        assert!(validate_transition(faulted, ResourceState::Idle, true).is_ok());
    }

    let q_init = validate_transition_for(
        "gpu",
        "GPU-1",
        ResourceState::Quarantined,
        ResourceState::Initializing,
        false,
    )
    .unwrap_err();
    assert_eq!(q_init.code(), "quarantine_requires_verification");
    assert!(
        validate_transition_for(
            "gpu",
            "GPU-1",
            ResourceState::Quarantined,
            ResourceState::Initializing,
            true,
        )
        .is_ok()
    );
}

#[test]
fn resource_state_lifecycle_matrix_enforces_legal_and_illegal_transitions() {
    assert!(!can_transition(ResourceState::Idle, ResourceState::Idle));
    assert!(!can_transition(
        ResourceState::Discovered,
        ResourceState::Running
    ));
    assert!(!can_transition(
        ResourceState::Disabled,
        ResourceState::Running
    ));

    let happy_path = [
        ResourceState::Discovered,
        ResourceState::Initializing,
        ResourceState::Idle,
        ResourceState::Reserved,
        ResourceState::Loading,
        ResourceState::Running,
        ResourceState::Draining,
        ResourceState::Cooling,
        ResourceState::Idle,
    ];
    for pair in happy_path.windows(2) {
        assert!(validate_transition(pair[0], pair[1], true).is_ok());
    }

    let err = validate_transition(ResourceState::Discovered, ResourceState::Running, true)
        .unwrap_err();
    assert_eq!(err.code(), "invalid_state_transition");
    assert_eq!(err.http_status(), 409);

    let record = StateTransitionRecord::for_resource(
        "node",
        "node-gpu-01",
        ResourceState::Running,
        ResourceState::Preempting,
        1_700_000_001_000,
        "preempted by P1 inference",
        Some("task-1".to_string()),
        Some("lease-1".to_string()),
        "scheduler",
        true,
    );
    let json = serde_json::to_string(&record).unwrap();
    let roundtrip: StateTransitionRecord = serde_json::from_str(&json).unwrap();
    assert_eq!(roundtrip, record);
}

#[test]
fn model_and_lease_state_machines_roundtrip() {
    assert_eq!(ModelState::ALL.len(), 7);
    assert!(ModelState::Unloaded.can_transition_to(ModelState::Loading));
    assert!(ModelState::Loading.can_transition_to(ModelState::Ready));
    assert!(!ModelState::Unloaded.can_transition_to(ModelState::Busy));
    assert_eq!(
        serde_json::from_str::<ModelState>("\"READY\"").unwrap(),
        ModelState::Ready
    );

    assert_eq!(LeaseState::ALL.len(), 7);
    assert!(LeaseState::Reserved.can_transition_to(LeaseState::Active));
    assert!(LeaseState::Active.can_transition_to(LeaseState::PreemptRequested));
    assert!(LeaseState::PreemptRequested.can_transition_to(LeaseState::Releasing));
    assert!(LeaseState::Releasing.can_transition_to(LeaseState::Released));
    assert!(!LeaseState::Released.can_transition_to(LeaseState::Active));
    assert!(LeaseState::Active.holds_resources());
    assert!(LeaseState::Released.is_terminal());
    assert!(!LeaseState::Released.holds_resources());
    assert!(LeaseState::Revoked.is_terminal());
    assert!(LeaseState::Expired.is_terminal());
}

#[test]
fn workload_taxonomy_has_30_unique_variants_across_5_categories() {
    assert_eq!(WorkloadKind::ALL.len(), 30);
    let mut names = BTreeSet::new();
    let (mut inf, mut trn, mut sms, mut eng, mut bg) = (0, 0, 0, 0, 0);

    for kind in WorkloadKind::ALL {
        assert!(names.insert(kind.as_str()));
        let flags = [
            kind.is_inference(),
            kind.is_training(),
            kind.is_sms(),
            kind.is_engineering(),
            kind.is_background(),
        ];
        assert_eq!(flags.iter().filter(|&&b| b).count(), 1);

        match kind.category() {
            WorkloadCategory::AiInference => inf += 1,
            WorkloadCategory::ModelTraining => trn += 1,
            WorkloadCategory::SmsMemory => sms += 1,
            WorkloadCategory::Engineering => eng += 1,
            WorkloadCategory::Background => bg += 1,
        }

        let profile = kind.default_profile();
        assert!(profile.estimated_runtime_secs > 0);
        let json = serde_json::to_string(&kind).unwrap();
        let decoded: WorkloadKind = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, kind);
    }

    assert_eq!((inf, trn, sms, eng, bg), (6, 7, 6, 6, 5));
    assert!(WorkloadKind::QloraTraining.default_profile().exclusive_gpu_default);
    assert!(WorkloadKind::Embedding.default_profile().supports_cpu_fallback);
    assert_eq!(WorkloadKind::Compilation.default_profile().default_min_vram_mib, 0);
}

#[test]
fn priority_ordering_and_preemption_rules() {
    assert!(ComputePriority::P0.is_higher_than(ComputePriority::P1));
    assert!(ComputePriority::P1.rank() < ComputePriority::P5.rank());
    assert!(!ComputePriority::P2.can_preempt(ComputePriority::P2, true, true));
    assert!(!ComputePriority::P4.can_preempt(ComputePriority::P2, true, true));
    assert!(!ComputePriority::P0.can_preempt(ComputePriority::P0, true, true));
    assert!(!ComputePriority::P0.can_preempt(ComputePriority::P4, false, true));
    assert!(!ComputePriority::P1.can_preempt(ComputePriority::P4, true, false));
    assert!(ComputePriority::P1.can_preempt(ComputePriority::P4, true, true));

    assert_eq!(CallerSystem::Synoe.default_max_priority(), ComputePriority::P1);
    assert_eq!(CallerSystem::Sms.default_max_priority(), ComputePriority::P2);
    assert_eq!(CallerSystem::Scm.default_max_priority(), ComputePriority::P2);
    assert_eq!(
        CallerSystem::AxonInternal.default_max_priority(),
        ComputePriority::P0
    );
    assert_eq!(
        serde_json::to_string(&CallerSystem::Sms).unwrap(),
        "\"sms\""
    );
}

#[test]
fn scheduling_modes_and_scoring_weights_are_valid() {
    assert_eq!(SchedulingMode::ALL.len(), 6);
    assert_eq!(SchedulingMode::default(), SchedulingMode::AutoBalanced);
    let default_w = ScoringWeights::default();
    assert_eq!(
        (
            default_w.completion_time,
            default_w.model_residency,
            default_w.vram_headroom,
            default_w.historical_perf,
            default_w.node_health,
            default_w.energy_cost,
            default_w.network_cost,
        ),
        (30, 20, 15, 10, 10, 10, 5)
    );
    assert!(default_w.is_valid());

    for mode in SchedulingMode::ALL {
        let w = ScoringWeights::for_mode(mode);
        assert_eq!(w.sum(), 100, "mode {mode} weights must sum to 100");
        assert!(w.is_valid());
        assert!(!mode.label_zh().is_empty());
        let json = serde_json::to_string(&mode).unwrap();
        assert_eq!(serde_json::from_str::<SchedulingMode>(&json).unwrap(), mode);
    }

    let bad = ScoringWeights {
        completion_time: 50,
        ..default_w
    };
    assert!(!bad.is_valid());
}

#[test]
fn node_gpu_model_lease_and_advisory_contracts() {
    let node_zero_pos = sample_node(Some(0.0));
    let node_zero_neg = sample_node(Some(-0.0));
    let node_nan_a = sample_node(Some(f64::NAN));
    let node_nan_b = sample_node(Some(f64::NAN));
    let node_none = sample_node(None);

    assert_eq!(node_zero_pos, node_zero_neg);
    assert_eq!(node_nan_a, node_nan_b);
    assert_ne!(node_none, node_zero_pos);

    let json_node = serde_json::to_string(&node_none).unwrap();
    let rt_node: NodeRecord = serde_json::from_str(&json_node).unwrap();
    assert_eq!(rt_node, node_none);

    let gpu = sample_gpu();
    assert_eq!(gpu.vram_unreserved_mib(), 5120);
    assert!(gpu.has_model_loaded("qwen2.5-coder-7b"));
    assert!(!gpu.has_model_loaded("other"));

    let model = ModelRecord {
        model_id: "qwen2.5-coder-7b".to_string(),
        version: "q4_k_m-v1".to_string(),
        weights_sha256: Some("abc".to_string()),
        quant_format: Some("GGUF".to_string()),
        precision: Some("Q4_K_M".to_string()),
        context_len: Some(32768),
        state: ModelState::Ready,
        vram_mib: 5120,
        cold_start_ms: Some(4500),
        tokens_per_sec: Some(58),
        unload_ms: Some(600),
        lora_adapters: vec![],
        compatible_gpus: vec!["RTX 3070".to_string()],
    };
    assert_eq!(
        serde_json::from_str::<ModelRecord>(&serde_json::to_string(&model).unwrap()).unwrap(),
        model
    );

    let mut lease = ComputeLease {
        lease_id: "lease-1".to_string(),
        request_id: "req-1".to_string(),
        task_id: "task-1".to_string(),
        project_id: "proj-synoe".to_string(),
        owner_id: "synoe".to_string(),
        caller: CallerSystem::Synoe,
        node_id: "node-gpu-01".to_string(),
        gpu_uuids: vec![gpu.gpu_uuid.clone()],
        resource_type: "gpu".to_string(),
        cpu_cores: 4,
        memory_mib: 8192,
        reserved_vram_mib: 4096,
        priority: ComputePriority::P1,
        model_id: Some("qwen2.5-coder-7b".to_string()),
        created_at_ms: 1000,
        expires_at_ms: 5000,
        last_heartbeat_ms: 2000,
        grace_deadline_ms: 9000,
        preemptible: false,
        checkpoint_supported: false,
        generation: 2,
        fencing_token: 42,
        state: LeaseState::Active,
        worker_release_acked: false,
        worker_release_ack_at_ms: None,
        release_reason: None,
        idempotency_key: Some("idem-1".to_string()),
        kernel_run_id: Some("run-1".to_string()),
        preempt_round: 0,
        drain_requested_at_ms: None,
        drain_deadline_ms: None,
        checkpoint_ref: None,
        drain_advisory: None,
        worker_stop_confirmed: false,
        worker_stopped_new_batch_at_ms: None,
        last_valid_exec_at_ms: None,
        device_release_verified: false,
        device_verified_at_ms: None,
        device_verification_status: None,
        device_verification_id: None,
        device_verification_reason: None,
    };
    assert!(lease.matches_fencing(2, 42));
    assert!(!lease.matches_fencing(2, 41));
    assert!(!lease.is_expired(5000));
    assert!(lease.is_expired(5001));
    assert!(lease.blocks_reallocation(6000));
    lease.state = LeaseState::Expired;
    assert!(lease.blocks_reallocation(8000));
    assert!(!lease.blocks_reallocation(9000));
    lease.worker_release_acked = true;
    assert!(!lease.blocks_reallocation(6000));

    let advisory = PowerAdvisory::new(
        PowerAction::DrainForSleep,
        "node-gpu-01",
        "idle > 900s",
        true,
        0,
        55,
    );
    assert!(advisory.recommended_only);
    let _cpu = CpuPoolView::default();
    let _sn = StorageNetworkView {
        node_id: "node-gpu-01".to_string(),
        storage_total_mib: None,
        storage_available_mib: None,
        cache_available_mib: None,
        network_status: "online".to_string(),
        link_speed_mbps: Some(2500),
        latency_ms: Some(1),
    };
    let _obs = PerfObservation {
        observation_id: "obs-1".to_string(),
        node_id: "node-gpu-01".to_string(),
        gpu_model: "RTX 3070".to_string(),
        workload: WorkloadKind::Embedding,
        model_id: Some("bge-m3".to_string()),
        duration_ms: 120,
        peak_vram_mib: 1400,
        avg_power_watts: Some(85),
        succeeded: true,
        oom: false,
        recorded_at_ms: 1000,
    };
    let _sum = PerfSummary {
        node_id: "node-gpu-01".to_string(),
        gpu_model: "RTX 3070".to_string(),
        workload: WorkloadKind::Embedding,
        model_id: Some("bge-m3".to_string()),
        sample_count: 10,
        p50_ms: 110,
        p95_ms: 160,
        p99_ms: 190,
        ewma_ms: 118,
        peak_vram_mib: 1500,
        avg_power_watts: Some(88),
        oom_rate_bps: 0,
        failure_rate_bps: 0,
    };
}

#[test]
fn request_validation_preview_jobs_and_errors() {
    let mut req = ComputeRequest {
        request_id: "req-100".to_string(),
        project_id: "proj-sms".to_string(),
        caller: CallerSystem::Sms,
        workload_type: WorkloadKind::Embedding,
        priority: ComputePriority::P2,
        resources: ResourceSpec {
            min_vram_mib: 1024,
            preferred_vram_mib: Some(2048),
            gpu_count: 1,
            cpu_cores: 2,
            memory_mib: 2048,
            storage_mib: 512,
            exclusive_gpu: false,
            allow_cpu_fallback: true,
        },
        capabilities: CapabilitySpec::default(),
        scheduling: SchedulingSpec::default(),
        data_scope: DataScope::default(),
        idempotency_key: Some("sms-embed-1".to_string()),
        model_id: Some("bge-m3".to_string()),
        checkpoint_interval_secs: None,
        kernel_run_id: None,
        work_id: None,
        attempt_id: None,
        input_version: None,
        model_version: None,
        chunk_range: None,
        input_digest: None,
        parent_job_id: None,
        checkpoint_ref: None,
        chunk_digests: None,
        batch_digest_algo: None,
        target_store: None,
    };
    assert!(req.validate().is_ok());

    req.resources.preferred_vram_mib = Some(512);
    assert_eq!(req.validate().unwrap_err().code(), "invalid_request");

    req.resources.preferred_vram_mib = None;
    req.scheduling.ttl_ms = 0;
    assert_eq!(req.validate().unwrap_err().code(), "invalid_request");

    assert_eq!(WaitReason::ALL.len(), 8);
    for r in WaitReason::ALL {
        assert!(!r.label_zh().is_empty());
    }
    assert_eq!(ComputeJobState::ALL.len(), 10);
    assert!(ComputeJobState::Completed.is_terminal());
    assert!(ComputeJobState::UnknownOutcome.is_terminal());
    assert!(!ComputeJobState::AwaitingRecovery.is_terminal());

    let preview = SchedulePreviewResponse {
        admitted: true,
        mode: SchedulingMode::AutoBalanced,
        side_effects: false,
        selected_node_id: Some("node-gpu-01".to_string()),
        selected_gpu_uuids: vec!["GPU-1".to_string()],
        candidates: vec![CandidateExplanation {
            node_id: "node-gpu-01".to_string(),
            gpu_uuids: vec!["GPU-1".to_string()],
            total_score: 88,
            completion_time_score: 25,
            model_residency_score: 20,
            vram_headroom_score: 14,
            historical_perf_score: 9,
            node_health_score: 9,
            energy_cost_score: 7,
            network_cost_score: 4,
            reasons: vec!["model resident".to_string()],
        }],
        excluded: vec![ExcludedCandidate {
            node_id: "node-gpu-02".to_string(),
            gpu_uuid: None,
            reason: WaitReason::InsufficientVram,
            detail: "available 512 < required 1024".to_string(),
        }],
        estimated_wait_ms: 0,
        estimated_runtime_ms: 30_000,
        requires_model_load: false,
        requires_preemption: false,
        preemption_plan: Some(PreemptionPlan {
            victim_lease_ids: vec![],
            target_node_id: "node-gpu-01".to_string(),
            freed_vram_mib: 0,
            grace_period_ms: 15_000,
            requires_checkpoint: false,
        }),
        power_advisory: None,
        decision_sha256: "0".repeat(64),
        rejection_reason: None,
    };
    assert!(!preview.side_effects);
    assert_eq!(
        serde_json::from_str::<SchedulePreviewResponse>(
            &serde_json::to_string(&preview).unwrap()
        )
        .unwrap(),
        preview
    );

    let _job = ComputeJobRecord {
        job_id: "job-1".to_string(),
        request_id: "req-100".to_string(),
        project_id: "proj-sms".to_string(),
        caller: CallerSystem::Sms,
        workload_type: WorkloadKind::Embedding,
        priority: ComputePriority::P2,
        state: ComputeJobState::Queued,
        wait_reason: Some(WaitReason::ModelNotLoaded),
        lease_id: None,
        node_id: None,
        gpu_uuids: vec![],
        model_id: Some("bge-m3".to_string()),
        progress_pct: None,
        estimated_remaining_ms: None,
        created_at_ms: 1000,
        updated_at_ms: 1000,
        started_at_ms: None,
        completed_at_ms: None,
        error_code: None,
        error_message: None,
        kernel_run_id: None,
        work_id: None,
        attempt_id: None,
        requested_priority: ComputePriority::P2,
        effective_priority: ComputePriority::P2,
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
    let _policy = SchedulingPolicy::default();

    let errors = [
        ComputeError::InvalidStateTransition {
            entity_kind: "node".into(),
            entity_id: "n1".into(),
            from: "IDLE".into(),
            to: "UNKNOWN".into(),
            reason: "test".into(),
        },
        ComputeError::QuarantineRequiresVerification {
            entity_kind: "gpu".into(),
            entity_id: "g1".into(),
            from: "ERROR".into(),
            to: "IDLE".into(),
        },
        ComputeError::FencingTokenStale {
            lease_id: "l1".into(),
            expected_generation: 2,
            actual_generation: 1,
            expected_fencing_token: 9,
            actual_fencing_token: 8,
        },
        ComputeError::IdempotencyConflict {
            idempotency_key: "k1".into(),
            reason: "payload mismatch".into(),
        },
        ComputeError::ReceiptBindingMismatch {
            receipt_id: "r1".into(),
            job_id: "j1".into(),
            field: "attempt_id".into(),
            reason: "mismatch".into(),
        },
        ComputeError::InsufficientVram {
            required_mib: 8192,
            available_mib: 4096,
        },
        ComputeError::NoCompatibleGpu {
            reason: "fp8 unsupported".into(),
        },
        ComputeError::PermissionDenied {
            caller: "sms".into(),
            action: "power_off".into(),
            reason: "admin only".into(),
        },
        ComputeError::PriorityEscalationDenied {
            caller: "scm".into(),
            requested: "P0".into(),
            max_allowed: "P2".into(),
        },
        ComputeError::BudgetExceeded {
            project_id: "p1".into(),
            reason: "quota reached".into(),
        },
        ComputeError::StorageInsufficient {
            required_mib: 100,
            available_mib: 10,
        },
        ComputeError::ResourceBusy {
            resource_id: "g1".into(),
            reason: "exclusive lease".into(),
        },
        ComputeError::LeaseNotFound {
            lease_id: "l2".into(),
        },
        ComputeError::LeaseExpired {
            lease_id: "l3".into(),
            expires_at_ms: 100,
            now_ms: 200,
        },
        ComputeError::NodeNotFound {
            node_id: "n2".into(),
        },
        ComputeError::GpuNotFound {
            gpu_uuid: "g2".into(),
        },
        ComputeError::InvalidRequest {
            field: "ttl_ms".into(),
            reason: "zero".into(),
        },
        ComputeError::NotPreemptible {
            lease_id: "l4".into(),
            reason: "P0".into(),
        },
        ComputeError::JobNotFound {
            job_id: "j404".into(),
        },
        ComputeError::ServiceUnavailable {
            reason: "db busy".into(),
        },
        ComputeError::Internal {
            message: "boom".into(),
        },
    ];
    let mut codes = BTreeSet::new();
    for err in &errors {
        assert!(codes.insert(err.code()));
        let resp = err.to_error_response();
        assert!(!resp.ok);
        assert_eq!(resp.code, err.code());
        assert_eq!(resp.http_status, err.http_status());
    }
    assert_eq!(codes.len(), 21);
}

#[test]
fn v101_errors_receipt_validation_and_legacy_serde_compat() {
    let not_found = ComputeError::JobNotFound {
        job_id: "job-missing".into(),
    };
    assert_eq!(not_found.code(), "job_not_found");
    assert_eq!(not_found.http_status(), 404);
    assert!(!not_found.is_retryable());

    let unavail = ComputeError::ServiceUnavailable {
        reason: "overloaded".into(),
    };
    assert_eq!(unavail.code(), "service_unavailable");
    assert_eq!(unavail.http_status(), 503);
    assert!(unavail.is_retryable());
    assert!(
        ComputeError::ResourceBusy {
            resource_id: "g".into(),
            reason: "busy".into(),
        }
        .is_retryable()
    );
    assert!(
        ComputeError::InsufficientVram {
            required_mib: 8,
            available_mib: 4,
        }
        .is_retryable()
    );

    let big_token: u64 = 9_007_199_254_740_993; // 2^53 + 1
    let mut receipt = ComputeReceiptRequest {
        job_id: "job-1".into(),
        lease_id: "lease-1".into(),
        generation: 1,
        fencing_token: big_token,
        attempt_id: "att-1".into(),
        receipt_id: "rcpt-1".into(),
        chunk_id: "chunk-001".into(),
        input_digest: "a".repeat(64),
        result_digest: "b".repeat(64),
        model_version: Some("bge-m3@1.0".into()),
        manifest_digest: None,
        result_ref: Some("artifact://sms/chunk-001".into()),
        checkpoint_ref: Some("ckpt://sms/c1".into()),
        idempotency_key: Some("k-1".into()),
        work_id: Some("work-42".into()),
        input_version: Some("v1".into()),
        target_store: Some("qdrant-local".into()),
    };
    assert!(receipt.validate().is_ok());
    assert_eq!(ReceiptVerdict::Accepted.as_str(), "ACCEPTED");
    assert_eq!(
        serde_json::to_string(&ReceiptVerdict::Accepted).unwrap(),
        "\"ACCEPTED\""
    );

    let roundtrip: ComputeReceiptRequest =
        serde_json::from_str(&serde_json::to_string(&receipt).unwrap()).unwrap();
    assert_eq!(roundtrip.fencing_token, big_token);

    // Payload digest ignores transport-level idempotency_key.
    let sha1 = receipt.payload_sha256().unwrap();
    let mut receipt_other_key = receipt.clone();
    receipt_other_key.idempotency_key = Some("k-2".into());
    assert_eq!(sha1, receipt_other_key.payload_sha256().unwrap());

    // Valid with manifest_digest only.
    receipt.model_version = None;
    receipt.manifest_digest = Some("c".repeat(64));
    assert!(receipt.validate().is_ok());

    // Missing both model_version and manifest_digest fails.
    receipt.manifest_digest = None;
    assert_eq!(receipt.validate().unwrap_err().code(), "invalid_request");
    receipt.model_version = Some("m1".into());

    // Reject zero fencing/generation and inline data URI refs.
    let mut bad = receipt.clone();
    bad.fencing_token = 0;
    assert_eq!(bad.validate().unwrap_err().code(), "invalid_request");
    let mut bad_ref = receipt.clone();
    bad_ref.result_ref = Some("data:text/plain;base64,SGVsbG8=".into());
    assert_eq!(bad_ref.validate().unwrap_err().code(), "invalid_request");

    // Reject private raw body fields via both raw JSON check and deny_unknown_fields.
    let mut raw_val = serde_json::to_value(&receipt).unwrap();
    raw_val["raw_body"] = serde_json::json!("private text");
    assert_eq!(
        check_raw_receipt_json(&raw_val).unwrap_err().code(),
        "invalid_request"
    );
    assert!(serde_json::from_value::<ComputeReceiptRequest>(raw_val).is_err());

    // Legacy V1.0 ComputeJobRecord JSON without V1.0.1 fields deserializes cleanly and
    // inherits requested_priority / effective_priority from priority.
    let legacy_job = serde_json::json!({
        "job_id": "job-legacy",
        "request_id": "req-legacy",
        "project_id": "proj-sms",
        "caller": "sms",
        "workload_type": "embedding",
        "priority": "P2",
        "state": "QUEUED",
        "wait_reason": null,
        "lease_id": null,
        "node_id": null,
        "gpu_uuids": [],
        "model_id": null,
        "progress_pct": null,
        "estimated_remaining_ms": null,
        "created_at_ms": 1000,
        "updated_at_ms": 1000,
        "started_at_ms": null,
        "completed_at_ms": null,
        "error_code": null,
        "error_message": null,
        "kernel_run_id": null
    });
    let parsed_job: ComputeJobRecord = serde_json::from_value(legacy_job).unwrap();
    assert_eq!(parsed_job.requested_priority, ComputePriority::P2);
    assert_eq!(parsed_job.effective_priority, ComputePriority::P2);
    assert_eq!(parsed_job.preempt_round, 0);
    assert!(parsed_job.work_id.is_none());
    assert!(parsed_job.latest_receipt_id.is_none());

    // Legacy V1.0 ComputeLease JSON without V1.0.1 drain fields deserializes cleanly.
    let legacy_lease = serde_json::json!({
        "lease_id": "l-legacy",
        "request_id": "r-legacy",
        "task_id": "job-legacy",
        "project_id": "proj-sms",
        "owner_id": "sms",
        "caller": "sms",
        "node_id": "n1",
        "gpu_uuids": [],
        "resource_type": "gpu",
        "cpu_cores": 2,
        "memory_mib": 1024,
        "reserved_vram_mib": 512,
        "priority": "P2",
        "model_id": null,
        "created_at_ms": 1000,
        "expires_at_ms": 5000,
        "last_heartbeat_ms": 1000,
        "grace_deadline_ms": 9000,
        "preemptible": true,
        "checkpoint_supported": true,
        "generation": 1,
        "fencing_token": big_token,
        "state": "ACTIVE",
        "worker_release_acked": false,
        "worker_release_ack_at_ms": null,
        "release_reason": null,
        "idempotency_key": null,
        "kernel_run_id": null
    });
    let parsed_lease: ComputeLease = serde_json::from_value(legacy_lease).unwrap();
    assert_eq!(parsed_lease.fencing_token, big_token);
    assert_eq!(parsed_lease.preempt_round, 0);
    assert!(parsed_lease.drain_requested_at_ms.is_none());
    assert!(parsed_lease.drain_advisory.is_none());
    assert!(!parsed_lease.worker_stop_confirmed);
    assert!(!parsed_lease.device_release_verified);
    assert!(parsed_lease.device_verification_status.is_none());
}

#[test]
fn r2_release_evidence_status_recovery_and_timeline_types_roundtrip() {
    for (status, expected) in [
        (DeviceReleaseStatus::VerifiedReleased, "VERIFIED_RELEASED"),
        (DeviceReleaseStatus::MissingEvidence, "MISSING_EVIDENCE"),
        (DeviceReleaseStatus::StaleEvidence, "STALE_EVIDENCE"),
        (DeviceReleaseStatus::ConflictEvidence, "CONFLICT_EVIDENCE"),
        (
            DeviceReleaseStatus::UnverifiedRealGpuProbePending,
            "UNVERIFIED_REAL_GPU_PROBE_PENDING",
        ),
    ] {
        assert_eq!(status.as_str(), expected);
        let j = serde_json::to_string(&status).unwrap();
        assert_eq!(j, format!("\"{expected}\""));
        assert_eq!(serde_json::from_str::<DeviceReleaseStatus>(&j).unwrap(), status);
    }

    let ev = WorkerStopEvidence {
        worker_stopped: true,
        stopped_at_ms: Some(1_100),
        last_valid_exec_at_ms: Some(1_050),
        worker_ack_at_ms: Some(1_200),
        evidence_id: Some("ev-1".into()),
        evidence_timestamp_ms: Some(1_200),
        checkpoint_ref: Some("ckpt://1".into()),
        source: Some("sim_worker".into()),
    };
    assert_eq!(
        serde_json::from_str::<WorkerStopEvidence>(&serde_json::to_string(&ev).unwrap()).unwrap(),
        ev
    );

    let ver = DeviceVerificationRecord {
        verification_id: "ver-1".into(),
        lease_id: Some("lease-1".into()),
        job_id: Some("job-1".into()),
        node_id: Some("node-1".into()),
        gpu_uuids: vec!["GPU-1".into()],
        verifier_mode: "simulated".into(),
        status: DeviceReleaseStatus::VerifiedReleased,
        verified: true,
        worker_stop_confirmed: true,
        device_free_confirmed: true,
        client_claimed_verified: Some(true),
        evidence_id: Some("ev-1".into()),
        failure_reason: None,
        conflict_detail: None,
        verified_at_ms: 1_250,
    };
    assert_eq!(
        serde_json::from_str::<DeviceVerificationRecord>(&serde_json::to_string(&ver).unwrap())
            .unwrap(),
        ver
    );

    let rec = GpuRecoveryRecord {
        recovery_id: "rec-1".into(),
        gpu_uuid: "GPU-1".into(),
        node_id: "node-1".into(),
        from_state: ResourceState::Quarantined,
        to_state: ResourceState::Idle,
        verified: true,
        idempotent_noop: false,
        operator: Some("admin".into()),
        reason: "probe ok".into(),
        verification_id: "ver-1".into(),
        stale_leases_revoked: vec!["lease-old".into()],
        verified_at_ms: 2_000,
    };
    assert_eq!(
        serde_json::from_str::<GpuRecoveryRecord>(&serde_json::to_string(&rec).unwrap()).unwrap(),
        rec
    );

    let tl = TimelineEventRecord {
        event_id: 7,
        event_type: "DEVICE_RELEASE_VERIFIED".into(),
        timestamp_ms: 1_250,
        job_id: Some("job-1".into()),
        lease_id: Some("lease-1".into()),
        gpu_uuid: Some("GPU-1".into()),
        node_id: Some("node-1".into()),
        run_id: Some("run-1".into()),
        round_id: Some("round-1".into()),
        case_id: Some("C01".into()),
        detail: serde_json::json!({"ok": true}),
    };
    assert_eq!(
        serde_json::from_str::<TimelineEventRecord>(&serde_json::to_string(&tl).unwrap()).unwrap(),
        tl
    );
}

#[test]
fn r3_sms_identity_chunk_ranges_batch_digest_and_receipt_binding_error() {
    let err = ComputeError::ReceiptBindingMismatch {
        receipt_id: "rcpt-1".into(),
        job_id: "job-1".into(),
        field: "attempt_id".into(),
        reason: "mismatch".into(),
    };
    assert_eq!(err.code(), "receipt_binding_mismatch");
    assert_eq!(err.http_status(), 409);
    assert!(!err.is_retryable());

    let d1 = "1".repeat(64);
    let d2 = "2".repeat(64);
    assert!(is_valid_sha256_hex(&d1));
    assert!(!is_valid_sha256_hex(&"A".repeat(64)));
    assert!(!is_valid_sha256_hex("short"));

    for ok_range in ["c0", "docA#part1", "c0,c1,c2", "0..9", "0-9", "chunk-0..chunk-15"] {
        assert!(validate_chunk_range_expr(ok_range).is_ok(), "should accept {ok_range}");
    }
    for bad_range in ["", "   ", "c0,,c1", "10..5", "10-5", "..5", "5..", "chunk-10..chunk-5", "c0\n1"] {
        assert!(validate_chunk_range_expr(bad_range).is_err(), "should reject {bad_range}");
    }
    assert!(chunk_in_range("chunk-05", "chunk-00..chunk-10"));
    assert!(!chunk_in_range("chunk-11", "chunk-00..chunk-10"));

    let mut map = std::collections::BTreeMap::new();
    map.insert("chunk-01".to_string(), d2.clone());
    map.insert("chunk-00".to_string(), d1.clone());
    let batch_digest = compute_batch_digest_v1(&map);
    assert!(is_valid_sha256_hex(&batch_digest));

    let mut sms_req = ComputeRequest {
        request_id: "req-sms".into(),
        project_id: "proj-sms".into(),
        caller: CallerSystem::Sms,
        workload_type: WorkloadKind::Embedding,
        priority: ComputePriority::P2,
        resources: ResourceSpec::default(),
        capabilities: CapabilitySpec::default(),
        scheduling: SchedulingSpec::default(),
        data_scope: DataScope::default(),
        idempotency_key: Some("k-sms".into()),
        model_id: Some("bge-m3".into()),
        checkpoint_interval_secs: None,
        kernel_run_id: None,
        work_id: Some("work-1".into()),
        attempt_id: Some("att-1".into()),
        input_version: Some("v1".into()),
        model_version: Some("bge-m3@1.0".into()),
        chunk_range: Some("chunk-00..chunk-01".into()),
        input_digest: Some(batch_digest.clone()),
        parent_job_id: None,
        checkpoint_ref: None,
        chunk_digests: Some(map),
        batch_digest_algo: Some(BATCH_DIGEST_ALGO_V1.into()),
        target_store: Some("qdrant-local".into()),
    };
    assert!(sms_req.validate_sms_business_identity().is_ok());

    // Non-SMS callers skip SMS mandatory identity checks.
    let mut synoe_req = sms_req.clone();
    synoe_req.caller = CallerSystem::Synoe;
    synoe_req.work_id = None;
    synoe_req.attempt_id = None;
    assert!(synoe_req.validate_sms_business_identity().is_ok());

    // Missing/invalid SMS fields fail with 400 invalid_request.
    let mut missing = sms_req.clone();
    missing.work_id = None;
    assert_eq!(missing.validate_sms_business_identity().unwrap_err().http_status(), 400);

    let mut bad_digest = sms_req.clone();
    bad_digest.input_digest = Some("0".repeat(64));
    assert_eq!(bad_digest.validate_sms_business_identity().unwrap_err().code(), "invalid_request");

    let mut bad_algo = sms_req.clone();
    bad_algo.batch_digest_algo = Some("md5".into());
    assert_eq!(bad_algo.validate_sms_business_identity().unwrap_err().code(), "invalid_request");

    sms_req.chunk_range = Some("chunk-00".into());
    assert_eq!(sms_req.validate_sms_business_identity().unwrap_err().code(), "invalid_request");

    let aud = ReceiptAuditRecord {
        audit_id: "aud-1".into(),
        receipt_id: "rcpt-1".into(),
        job_id: "job-1".into(),
        lease_id: "lease-1".into(),
        attempt_id: "att-1".into(),
        work_id: Some("work-1".into()),
        chunk_id: "chunk-00".into(),
        verdict: "REJECTED".into(),
        error_code: Some("receipt_binding_mismatch".into()),
        reason: "receipt_binding_mismatch".into(),
        timestamp_ms: 1_234,
    };
    assert_eq!(
        serde_json::from_str::<ReceiptAuditRecord>(&serde_json::to_string(&aud).unwrap()).unwrap(),
        aud
    );
}
