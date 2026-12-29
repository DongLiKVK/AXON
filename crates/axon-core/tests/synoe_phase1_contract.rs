//! Integration tests for Synoe A-side Phase 1 contracts (V1.1.2 §19.2–19.6 / §20.3).

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use axon_core::{
    ALLOWED_ENVELOPE_KINDS, BlockReason, CommandAuthorization, ControlPriority, ControlState,
    DeliveryContract, DeliveryStatus, DestinationPolicy, EscalationTrigger, ExecutionPath,
    FreeFaultBudgetLedger, FreeFaultSubLimit, IntentKind, IntentStatus, InteractiveEditResult,
    LEGACY_STAGE_MAX_BYTES, LedgerRequestState, MAX_AUTO_ATTEMPTS, MAX_AUTO_REWORKS,
    ManagedCommandKind, ManagedScope, ManagedTaskRecord, ManagedTaskStateMachine,
    MilestoneEvidence, MilestoneStage, OperationIntent, PUBLIC_COMMAND_KIND_ALIASES,
    PayloadSizeScope, ReconcileOutcome, RouteInput, SYNOE_CONTRACT_VERSION, SYNOE_PROTOCOL_VERSION,
    SpendPermit, SynoeBudgetError, SynoeEnvelope, SynoeProtocolError, SynoeStateError,
    SynoeTerminalState, VerificationObservation, authorize_envelope, check_legacy_stage_utf8_limit,
    classify_execution_path, is_legal_control_transition, sha256_hex,
};
use serde_json::Value;

const TREE_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TREE_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const ARTIFACT_HEX: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const PAYLOAD_HEX: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

fn contracts_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("contracts")
        .join("synoe_v1")
}

fn make_permit(
    request_id: &str,
    task_id: &str,
    root_task_id: &str,
    generation: u64,
    tokens: u64,
    is_free: bool,
) -> SpendPermit {
    SpendPermit {
        permit_id: format!("permit-{request_id}"),
        request_id: request_id.to_string(),
        run_id: "run-1".to_string(),
        task_id: task_id.to_string(),
        root_task_id: root_task_id.to_string(),
        attempt_id: "att-1".to_string(),
        generation,
        policy_version: 1,
        model: "free-model-a".to_string(),
        destination: "free_pool_a".to_string(),
        payload_digest: PAYLOAD_HEX.to_string(),
        max_output_tokens: tokens / 4,
        max_reasoning_tokens: tokens / 4,
        reserved_tokens: tokens,
        is_free_verified_no_billing: is_free,
        issued_at_ms: 1_767_000_000_000,
    }
}

fn milestone(stage: MilestoneStage, tree: &str, cv: &str, generation: u64) -> MilestoneEvidence {
    MilestoneEvidence {
        stage,
        candidate_tree_digest: tree.to_string(),
        contract_version: cv.to_string(),
        generation,
        evidence_ref: format!("ev-{}-{}", stage.label(), generation),
        recorded_at_ms: 1_767_000_000_100,
        valid: true,
        invalidated_reason: None,
    }
}

fn normalize_crlf_to_lf(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'\r' && raw.get(i + 1) == Some(&b'\n') {
            out.push(b'\n');
            i += 2;
        } else {
            out.push(raw[i]);
            i += 1;
        }
    }
    out
}

#[test]
fn manifest_sha256_and_fixtures_match_exactly() {
    let dir = contracts_dir();
    let manifest_raw = fs::read(dir.join("manifest.json")).expect("read manifest.json");
    let manifest: Value = serde_json::from_slice(&manifest_raw).expect("parse manifest");
    assert_eq!(
        manifest["version"].as_u64(),
        Some(SYNOE_PROTOCOL_VERSION as u64)
    );
    assert_eq!(
        manifest["contract_version"].as_str(),
        Some(SYNOE_CONTRACT_VERSION)
    );

    assert_eq!(
        manifest["schema_digest_status"].as_str(),
        Some("single_side_pending_alignment")
    );
    assert_eq!(
        manifest["legacy_stage_max_bytes_scope"].as_str(),
        Some("serialized_utf8_envelope_bytes_aligned_with_axon_cli_harness_pool_6144")
    );

    let files = manifest["files"].as_object().expect("files object");
    assert!(files.contains_key("valid_envelopes.json"));
    assert!(files.contains_key("invalid_envelopes.json"));
    assert!(files.contains_key("managed-v1-stop.json"));
    for (name, entry) in files {
        let raw = fs::read(dir.join(name)).expect("read fixture file");
        if entry["eol"].as_str() == Some("none") {
            assert!(
                !raw.ends_with(b"\n") && !raw.ends_with(b"\r"),
                "{name} must have no EOL"
            );
        }
        let content = normalize_crlf_to_lf(&raw);
        let actual_sha = sha256_hex(&content);
        assert_eq!(
            entry["sha256"].as_str(),
            Some(actual_sha.as_str()),
            "sha256 mismatch for {name}"
        );
        assert_eq!(
            entry["byte_len"].as_u64(),
            Some(content.len() as u64),
            "byte_len mismatch for {name}"
        );
    }
    // Confirm CRLF normalization preserves canonical LF digest under core.autocrlf=true checkouts.
    assert_eq!(normalize_crlf_to_lf(b"a\r\nb\nc\r\n"), b"a\nb\nc\n");
}

#[test]
fn valid_envelopes_cover_all_12_kinds_and_l01_paths() {
    let raw = fs::read(contracts_dir().join("valid_envelopes.json")).expect("read valid");
    let doc: Value = serde_json::from_slice(&raw).expect("parse valid");
    let now_ms = doc["reference_now_ms"].as_u64().expect("reference_now_ms");
    let envelopes = doc["envelopes"].as_array().expect("envelopes array");

    let mut seen_kinds = BTreeSet::new();
    for env_val in envelopes {
        let bytes = serde_json::to_vec(env_val).expect("serialize envelope");
        let parsed = SynoeEnvelope::parse_and_validate(&bytes, 1, now_ms, LEGACY_STAGE_MAX_BYTES)
            .unwrap_or_else(|e| panic!("expected valid envelope, got {e:?}"));
        seen_kinds.insert(parsed.kind.clone());
    }
    let expected_kinds: BTreeSet<String> = ALLOWED_ENVELOPE_KINDS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    assert_eq!(seen_kinds, expected_kinds);

    let cases = doc["l01_routing_cases"]
        .as_array()
        .expect("l01_routing_cases");
    assert_eq!(cases.len(), 4);
    let mut seen_paths = BTreeSet::new();
    for case in cases {
        let input: RouteInput = serde_json::from_value(case["input"].clone()).expect("route input");
        let expected_path: ExecutionPath =
            serde_json::from_value(case["expected_path"].clone()).expect("expected path");
        let expected_stop = case["expected_stop_before_write"].as_bool().expect("bool");
        let decision = classify_execution_path(&input);
        assert_eq!(decision.path, expected_path, "case {}", case["name"]);
        assert_eq!(
            decision.stop_before_write, expected_stop,
            "case {}",
            case["name"]
        );
        assert_eq!(
            decision.extra_model_calls, 0,
            "L01 forbids extra routing model calls"
        );
        seen_paths.insert(decision.path);
    }
    assert_eq!(seen_paths.len(), 4);
}

#[test]
fn invalid_envelopes_are_all_rejected_with_expected_codes() {
    let raw = fs::read(contracts_dir().join("invalid_envelopes.json")).expect("read invalid");
    let doc: Value = serde_json::from_slice(&raw).expect("parse invalid");
    let now_ms = doc["reference_now_ms"].as_u64().expect("reference_now_ms");
    let cases = doc["cases"].as_array().expect("cases array");
    assert!(!cases.is_empty());

    for case in cases {
        let name = case["name"].as_str().expect("name");
        let min_gen = case["min_generation"].as_u64().expect("min_generation");
        let expected_code = case["expected_error"].as_str().expect("expected_error");
        let mut env_val = case["envelope"].clone();
        if name == "oversized_payload_over_6144_bytes" {
            env_val["payload"]["blob"] = Value::String("x".repeat(LEGACY_STAGE_MAX_BYTES + 100));
        }
        let bytes = serde_json::to_vec(&env_val).expect("serialize");
        let err =
            SynoeEnvelope::parse_and_validate(&bytes, min_gen, now_ms, LEGACY_STAGE_MAX_BYTES)
                .expect_err(&format!("expected rejection for {name}"));
        assert_eq!(
            err.code(),
            expected_code,
            "wrong error code for {name}: {err:?}"
        );
    }

    let utf8_err =
        SynoeEnvelope::parse_and_validate(&[0xFF, 0xFE], 1, now_ms, LEGACY_STAGE_MAX_BYTES)
            .expect_err("invalid utf8 must fail");
    assert_eq!(
        utf8_err,
        SynoeProtocolError::InvalidUtf8(
            "invalid utf-8 sequence of 1 bytes from index 0".to_string()
        )
    );
}

#[test]
fn l02_escalation_and_l03_interactive_edit_isolation() {
    let input = RouteInput {
        is_read_only: false,
        user_present: true,
        reversible: true,
        explicit_target: true,
        requires_unattended: false,
        multi_module: false,
        touches_shared_interface: true,
        touches_permission: false,
        touches_credentials: false,
        touches_dependencies: false,
        touches_build_config: false,
        touches_db_migration: false,
        touches_baseline_tests: true,
        has_parallel_writer: true,
    };
    let decision = classify_execution_path(&input);
    assert_eq!(decision.path, ExecutionPath::CollaborativeDev);
    assert!(decision.stop_before_write);
    assert_eq!(decision.extra_model_calls, 0);
    assert!(
        decision
            .triggers
            .contains(&EscalationTrigger::SharedInterface)
    );
    assert!(
        decision
            .triggers
            .contains(&EscalationTrigger::BaselineTestChange)
    );
    assert!(
        decision
            .triggers
            .contains(&EscalationTrigger::ParallelWriter)
    );

    for res in [
        InteractiveEditResult::PatchPresented {
            baseline_digest: TREE_A.to_string(),
            patch_digest: ARTIFACT_HEX.to_string(),
            written: false,
        },
        InteractiveEditResult::EditApplied {
            op_id: "op-1".to_string(),
            policy_version: 2,
            digest_before: TREE_A.to_string(),
            digest_after: TREE_B.to_string(),
            diff_digest: ARTIFACT_HEX.to_string(),
        },
        InteractiveEditResult::EditConflict {
            expected_digest: TREE_A.to_string(),
            actual_digest: TREE_B.to_string(),
            affected_path: "src/lib.rs".to_string(),
            stopped_at: "pre_write_check".to_string(),
        },
    ] {
        assert!(!res.advances_milestones());
        assert!(!res.advances_delivery());
    }
}

#[test]
fn u05_destination_policy_only_tightens_and_increments_version() {
    let initial: BTreeSet<String> = ["pool_a", "pool_b", "local"]
        .into_iter()
        .map(String::from)
        .collect();
    let mut policy = DestinationPolicy::new(initial);
    assert_eq!(policy.policy_version, 1);

    let wider: BTreeSet<String> = ["pool_a", "pool_b", "local", "paid_cloud"]
        .into_iter()
        .map(String::from)
        .collect();
    assert!(!policy.tighten(&wider).unwrap());
    assert_eq!(policy.policy_version, 1);
    assert!(!policy.allows("paid_cloud"));

    let restricted: BTreeSet<String> = ["local"].into_iter().map(String::from).collect();
    assert!(policy.tighten(&restricted).unwrap());
    assert_eq!(policy.policy_version, 2);
    assert!(!policy.allows("pool_a"));
    assert!(policy.allows("local"));

    let candidate_widened = DestinationPolicy {
        policy_version: 2,
        allowed_destinations: wider,
    };
    assert!(matches!(
        policy.assert_not_widened(&candidate_widened),
        Err(SynoeStateError::DestinationWidened { .. })
    ));

    assert!(policy.tighten_unknown_source().unwrap());
    assert_eq!(policy.policy_version, 3);
    assert!(policy.allowed_destinations.is_empty());
}

#[test]
fn control_priority_awaiting_resume_rework_cap_and_artifact_only_terminal() {
    let mut rec = ManagedTaskStateMachine::new_task(
        "task-a",
        "root-a",
        1,
        DeliveryContract::ArtifactOnly {
            contract_version: "v1.1.2".to_string(),
        },
        "v1.1.2",
        ["free_pool_a"].into_iter().map(String::from).collect(),
    )
    .unwrap();
    assert_eq!(
        ManagedTaskStateMachine::effective_priority(&rec),
        ControlPriority::Ready
    );

    ManagedTaskStateMachine::add_block_reason(&mut rec, BlockReason::Permission);
    assert_eq!(
        ManagedTaskStateMachine::effective_priority(&rec),
        ControlPriority::OtherBlocked
    );

    ManagedTaskStateMachine::enter_awaiting_resume(&mut rec, 2).unwrap();
    assert_eq!(
        ManagedTaskStateMachine::effective_priority(&rec),
        ControlPriority::PendingVerification
    );
    assert!(ManagedTaskStateMachine::can_start_or_consume(&rec, 2).is_err());

    ManagedTaskStateMachine::request_pause(&mut rec);
    assert_eq!(
        ManagedTaskStateMachine::effective_priority(&rec),
        ControlPriority::UserPause
    );
    ManagedTaskStateMachine::reach_pause_safe_point(&mut rec);

    ManagedTaskStateMachine::request_cancel(&mut rec);
    assert_eq!(
        ManagedTaskStateMachine::effective_priority(&rec),
        ControlPriority::CancelOrExit
    );

    // Build a clean task to test intent reconciliation, resume, rework cap, milestones, and ArtifactOnly.
    let mut task = ManagedTaskStateMachine::new_task(
        "task-art",
        "root-art",
        2,
        DeliveryContract::ArtifactOnly {
            contract_version: "v1.1.2".to_string(),
        },
        "v1.1.2",
        ["free_pool_a"].into_iter().map(String::from).collect(),
    )
    .unwrap();

    // Persist an intent and enter awaiting resume: cannot resume while intent is Pending.
    ManagedTaskStateMachine::record_intent(
        &mut task,
        OperationIntent {
            op_id: "op-1".to_string(),
            task_id: "task-art".to_string(),
            attempt_id: "att-1".to_string(),
            generation: 2,
            kind: IntentKind::ArtifactExport,
            target_ref: "artifacts/out.patch".to_string(),
            digest_before: None,
            expected_digest_after: Some(ARTIFACT_HEX.to_string()),
            status: IntentStatus::Pending,
            created_at_ms: 10,
            updated_at_ms: 10,
        },
    )
    .unwrap();
    ManagedTaskStateMachine::enter_awaiting_resume(&mut task, 3).unwrap();
    assert!(matches!(
        ManagedTaskStateMachine::explicit_resume(&mut task, 3, true),
        Err(SynoeStateError::UnresolvedIntent { .. })
    ));
    // Reconciling stale-generation intent is allowed and unblocks explicit resume.
    assert_eq!(
        ManagedTaskStateMachine::reconcile_intent(
            &mut task,
            "op-1",
            VerificationObservation::NotWritten,
            20
        )
        .unwrap(),
        IntentStatus::VerifiedNotWritten
    );
    ManagedTaskStateMachine::explicit_resume(&mut task, 3, true).unwrap();
    assert_eq!(task.control_state, ControlState::Ready);
    assert_eq!(task.manual_resume_count, 1);
    assert_eq!(task.auto_reworks_used, 0);

    // Single active executor + auto rework limit (max 2 reworks / 3 auto attempts).
    ManagedTaskStateMachine::claim_executor(&mut task, "att-1", 3, false).unwrap();
    assert!(matches!(
        ManagedTaskStateMachine::claim_executor(&mut task, "att-dup", 3, false),
        Err(SynoeStateError::SingleExecutorViolation { .. })
    ));
    ManagedTaskStateMachine::release_executor(&mut task, "att-1").unwrap();
    ManagedTaskStateMachine::claim_executor(&mut task, "att-2", 3, true).unwrap();
    ManagedTaskStateMachine::release_executor(&mut task, "att-2").unwrap();
    ManagedTaskStateMachine::claim_executor(&mut task, "att-3", 3, true).unwrap();
    ManagedTaskStateMachine::release_executor(&mut task, "att-3").unwrap();
    assert_eq!(task.auto_reworks_used, MAX_AUTO_REWORKS);
    assert_eq!(task.auto_attempts_used, MAX_AUTO_ATTEMPTS);
    assert!(matches!(
        ManagedTaskStateMachine::claim_executor(&mut task, "att-4", 3, true),
        Err(SynoeStateError::AutoReworkLimitExceeded { .. })
    ));

    // Stale generation milestone rejected.
    assert!(matches!(
        ManagedTaskStateMachine::record_milestone(
            &mut task,
            milestone(MilestoneStage::ExecutionCompleted, TREE_A, "v1.1.2", 2)
        ),
        Err(SynoeStateError::StaleGeneration { .. })
    ));

    // Accumulate milestones on TREE_A, then mutate tree to invalidate old evidence.
    for stage in [
        MilestoneStage::ExecutionCompleted,
        MilestoneStage::CandidateProduced,
        MilestoneStage::TestsPassed,
    ] {
        ManagedTaskStateMachine::record_milestone(&mut task, milestone(stage, TREE_A, "v1.1.2", 3))
            .unwrap();
    }
    assert_eq!(
        ManagedTaskStateMachine::highest_valid_milestone(&task),
        Some(MilestoneStage::TestsPassed)
    );
    let invalidated = ManagedTaskStateMachine::update_candidate_or_contract(
        &mut task,
        Some(TREE_B),
        None,
        "candidate tree updated",
    )
    .unwrap();
    assert_eq!(invalidated, 3);
    assert_eq!(
        ManagedTaskStateMachine::highest_valid_milestone(&task),
        None
    );
    assert!(task.milestones.iter().all(|m| !m.valid));

    // Re-run all five stages on TREE_B and export artifact.
    for stage in [
        MilestoneStage::ExecutionCompleted,
        MilestoneStage::CandidateProduced,
        MilestoneStage::TestsPassed,
        MilestoneStage::ReviewPassed,
        MilestoneStage::AcceptancePassed,
    ] {
        ManagedTaskStateMachine::record_milestone(&mut task, milestone(stage, TREE_B, "v1.1.2", 3))
            .unwrap();
    }
    ManagedTaskStateMachine::export_artifact(
        &mut task,
        3,
        "artifacts/task-art.patch",
        ARTIFACT_HEX,
        "64c3fba16336aad0b892a4268ebb3afaa1a393b5",
        1_767_000_000_500,
    )
    .unwrap();
    assert!(matches!(
        task.terminal_state,
        SynoeTerminalState::ArtifactExported { .. }
    ));
    assert_ne!(task.four_state.delivery_status, DeliveryStatus::Delivered);
    assert!(task.four_state.check_invariants_static(None, None).is_ok());

    // MergeToBranch task must never close as ArtifactOnly.
    let mut merge_task = ManagedTaskStateMachine::new_task(
        "task-merge",
        "root-merge",
        1,
        DeliveryContract::MergeToBranch {
            target_branch: "main".to_string(),
        },
        "v1.1.2",
        BTreeSet::new(),
    )
    .unwrap();
    for stage in [
        MilestoneStage::ExecutionCompleted,
        MilestoneStage::CandidateProduced,
        MilestoneStage::TestsPassed,
        MilestoneStage::ReviewPassed,
        MilestoneStage::AcceptancePassed,
    ] {
        ManagedTaskStateMachine::record_milestone(
            &mut merge_task,
            milestone(stage, TREE_B, "v1.1.2", 1),
        )
        .unwrap();
    }
    assert!(matches!(
        ManagedTaskStateMachine::export_artifact(
            &mut merge_task,
            1,
            "artifacts/bad.patch",
            ARTIFACT_HEX,
            "64c3fba16336aad0b892a4268ebb3afaa1a393b5",
            1_767_000_000_600
        ),
        Err(SynoeStateError::MergeContractCannotExportAsArtifact { .. })
    ));
}

#[test]
fn l05_free_fault_budget_worked_example_and_u01_paid_hold() {
    let mut ledger = FreeFaultBudgetLedger::new(200_000, 10);
    ledger.register_root("root-1", 200_000, 10).unwrap();
    assert!(!ledger.can_auto_recover_free_fault("root-1"));
    assert!(matches!(
        ledger.set_fault_sub_limit(FreeFaultSubLimit {
            max_fault_calls: 5,
            max_fault_tokens: 250_000
        }),
        Err(SynoeBudgetError::FaultSubLimitExceedsCap { .. })
    ));
    ledger
        .set_fault_sub_limit(FreeFaultSubLimit {
            max_fault_calls: 4,
            max_fault_tokens: 200_000,
        })
        .unwrap();

    // Child task shares root bucket; spawning children cannot bypass hard cap.
    let child_root = ledger.register_child_task("child-1", "root-1").unwrap();
    assert_eq!(child_root, "root-1");
    assert!(matches!(
        ledger.reserve(
            make_permit("bad-root", "child-1", "root-1", 1, 1000, true),
            2
        ),
        Err(SynoeBudgetError::StaleGeneration { .. })
    ));

    // L05: 200k initial -> 3 x 60k free 502 unknown -> 180k conservative used, 20k left.
    for req_id in ["req-1", "req-2", "req-3"] {
        ledger
            .reserve(make_permit(req_id, "child-1", "root-1", 1, 60_000, true), 1)
            .unwrap();
        let state = ledger
            .mark_unknown_on_transport_failure(req_id, true, "http_502_no_upstream_query")
            .unwrap();
        assert_eq!(
            state,
            LedgerRequestState::UnknownConservativeFree {
                upper_bound_tokens: 60_000
            }
        );
        assert_eq!(state.actual_tokens(), None);
        assert!(ledger.requests[req_id].local_slot_released);
    }
    assert_eq!(ledger.available_tokens_root("root-1"), Some(20_000));
    assert_eq!(
        ledger.roots["root-1"].conservative_free_unknown_tokens,
        180_000
    );
    assert_eq!(ledger.roots["root-1"].calls_used, 3);

    // 4th request needing 30k is rejected before send.
    assert!(matches!(
        ledger.reserve(
            make_permit("req-4", "child-1", "root-1", 1, 30_000, true),
            1
        ),
        Err(SynoeBudgetError::InsufficientBudget {
            scope: "global",
            resource: "tokens",
            requested: 30_000,
            available: 20_000
        })
    ));

    // Late authoritative receipt for req-1 (actual 10k) restores balance to 70k.
    let outcome = ledger.reconcile_receipt("req-1", "rcpt-1", 10_000).unwrap();
    assert_eq!(
        outcome,
        ReconcileOutcome::Applied {
            request_id: "req-1".to_string(),
            receipt_id: "rcpt-1".to_string(),
            actual_tokens: 10_000,
            restored_tokens: 50_000,
            root_available_tokens: 70_000,
            global_available_tokens: 70_000,
        }
    );
    assert_eq!(ledger.available_tokens_root("root-1"), Some(70_000));

    // Replaying the exact same receipt changes nothing.
    let dup = ledger.reconcile_receipt("req-1", "rcpt-1", 10_000).unwrap();
    assert_eq!(
        dup,
        ReconcileOutcome::DuplicateIgnored {
            request_id: "req-1".to_string(),
            receipt_id: "rcpt-1".to_string(),
            root_available_tokens: 70_000,
            global_available_tokens: 70_000,
        }
    );
    assert_eq!(ledger.available_tokens_root("root-1"), Some(70_000));

    // U01: Paid/ambiguous account remains UnknownHeldPaid across restart serialization.
    let mut paid_ledger = FreeFaultBudgetLedger::new(100_000, 5);
    paid_ledger.register_root("paid-root", 100_000, 5).unwrap();
    paid_ledger
        .reserve(
            make_permit("paid-1", "paid-root", "paid-root", 1, 40_000, false),
            1,
        )
        .unwrap();
    let paid_state = paid_ledger
        .mark_unknown_on_transport_failure("paid-1", true, "timeout_ambiguous")
        .unwrap();
    assert!(matches!(
        paid_state,
        LedgerRequestState::UnknownHeldPaid {
            held_tokens: 40_000,
            ..
        }
    ));
    assert_eq!(paid_ledger.available_tokens_root("paid-root"), Some(60_000));
    let json = serde_json::to_string(&paid_ledger).unwrap();
    let restored: FreeFaultBudgetLedger = serde_json::from_str(&json).unwrap();
    assert_eq!(restored.available_tokens_root("paid-root"), Some(60_000));
    assert_eq!(restored.requests["paid-1"].state.actual_tokens(), None);
}

#[test]
fn managed_v1_stop_fixture_parses_with_exact_bytes() {
    let raw = fs::read(contracts_dir().join("managed-v1-stop.json")).expect("read stop fixture");
    assert!(!raw.starts_with(&[0xEF, 0xBB, 0xBF]));
    assert!(!raw.ends_with(b"\n") && !raw.ends_with(b"\r"));
    assert_eq!(raw.len(), 180);
    assert_eq!(
        sha256_hex(&raw),
        "fbb868978e74d2fffe8daf4b5e29f0d1614fe1620287410e398e851d58fcdee8"
    );
    let parsed =
        SynoeEnvelope::parse_and_validate(&raw, 7, 1_767_000_000_000, LEGACY_STAGE_MAX_BYTES)
            .unwrap_or_else(|err| panic!("expected stop fixture to parse, got {err:?}"));
    assert_eq!(parsed.generation, 7);
    assert_eq!(parsed.kind, "stop");
    assert_eq!(
        parsed.canonical_command_kind(),
        Ok(ManagedCommandKind::StopExecution)
    );
    assert_eq!(parsed.canonical_kind(), Ok("stop_execution"));
    assert!(parsed.is_stop_command());
    assert!(PUBLIC_COMMAND_KIND_ALIASES.contains(&("stop", "stop_execution")));
    assert_eq!(
        ManagedCommandKind::parse_kind("stop_execution"),
        Some(ManagedCommandKind::StopExecution)
    );
}

#[test]
fn stop_authorization_scope_and_legacy_utf8_boundaries() {
    let raw = fs::read(contracts_dir().join("managed-v1-stop.json")).expect("read stop fixture");
    let env = SynoeEnvelope::parse_and_validate(&raw, 7, 1_767_000_000_000, LEGACY_STAGE_MAX_BYTES)
        .expect("valid stop envelope");

    // Stale generation (6 vs 7), bad version (2), and high-risk payload field are rejected.
    assert_eq!(
        SynoeEnvelope::parse_and_validate(&raw, 8, 1_767_000_000_000, LEGACY_STAGE_MAX_BYTES)
            .unwrap_err()
            .code(),
        "invalid_generation"
    );
    let mut v2: Value = serde_json::from_slice(&raw).unwrap();
    v2["protocol_version"] = Value::from(2);
    assert_eq!(
        SynoeEnvelope::parse_and_validate(
            &serde_json::to_vec(&v2).unwrap(),
            7,
            1_767_000_000_000,
            LEGACY_STAGE_MAX_BYTES
        )
        .unwrap_err()
        .code(),
        "unsupported_protocol_version"
    );
    let mut g6: Value = serde_json::from_slice(&raw).unwrap();
    g6["generation"] = Value::from(6);
    assert_eq!(
        SynoeEnvelope::parse_and_validate(
            &serde_json::to_vec(&g6).unwrap(),
            7,
            1_767_000_000_000,
            LEGACY_STAGE_MAX_BYTES
        )
        .unwrap_err()
        .code(),
        "invalid_generation"
    );
    let mut danger: Value = serde_json::from_slice(&raw).unwrap();
    danger["payload"]["bypass_policy"] = Value::from(true);
    assert_eq!(
        SynoeEnvelope::parse_and_validate(
            &serde_json::to_vec(&danger).unwrap(),
            7,
            1_767_000_000_000,
            LEGACY_STAGE_MAX_BYTES
        )
        .unwrap_err()
        .code(),
        "forbidden_payload_field"
    );

    // Matching scope + explicit grant succeeds; sample alone confers no authority.
    let scope = ManagedScope {
        project_id: "p1".into(),
        session_id: "s1".into(),
        goal_id: "g1".into(),
        run_id: "r1".into(),
        task_id: "t1".into(),
        attempt_id: "a1".into(),
    };
    let grant = CommandAuthorization {
        granted_project_id: "p1".into(),
        granted_session_id: Some("s1".into()),
        granted_goal_id: Some("g1".into()),
        granted_run_id: Some("r1".into()),
        granted_task_id: Some("t1".into()),
        granted_attempt_id: Some("a1".into()),
        allowed_commands: [ManagedCommandKind::StopExecution].into_iter().collect(),
        min_policy_version: 0,
        revoked: false,
    };
    assert_eq!(
        authorize_envelope(&env, Some(&scope), &grant),
        Ok(ManagedCommandKind::StopExecution)
    );

    let mut empty_grant = grant.clone();
    empty_grant.allowed_commands.clear();
    assert_eq!(
        authorize_envelope(&env, Some(&scope), &empty_grant)
            .unwrap_err()
            .code(),
        "unauthorized"
    );
    let mut wrong_cmd_grant = grant.clone();
    wrong_cmd_grant.allowed_commands = [ManagedCommandKind::PauseTask].into_iter().collect();
    assert_eq!(
        authorize_envelope(&env, Some(&scope), &wrong_cmd_grant)
            .unwrap_err()
            .code(),
        "unauthorized"
    );
    let mut revoked_grant = grant.clone();
    revoked_grant.revoked = true;
    assert_eq!(
        authorize_envelope(&env, Some(&scope), &revoked_grant)
            .unwrap_err()
            .code(),
        "unauthorized"
    );
    let mut low_policy_grant = grant.clone();
    low_policy_grant.min_policy_version = 1;
    assert_eq!(
        authorize_envelope(&env, Some(&scope), &low_policy_grant)
            .unwrap_err()
            .code(),
        "policy_version_too_low"
    );

    for (field, mutate) in [
        (
            "project_id",
            (|s: &mut ManagedScope| s.project_id = "p2".into()) as fn(&mut ManagedScope),
        ),
        (
            "session_id",
            (|s: &mut ManagedScope| s.session_id = "s2".into()) as fn(&mut ManagedScope),
        ),
        (
            "goal_id",
            (|s: &mut ManagedScope| s.goal_id = "g2".into()) as fn(&mut ManagedScope),
        ),
        (
            "run_id",
            (|s: &mut ManagedScope| s.run_id = "r2".into()) as fn(&mut ManagedScope),
        ),
        (
            "task_id",
            (|s: &mut ManagedScope| s.task_id = "t2".into()) as fn(&mut ManagedScope),
        ),
        (
            "attempt_id",
            (|s: &mut ManagedScope| s.attempt_id = "a2".into()) as fn(&mut ManagedScope),
        ),
    ] {
        let mut bad_scope = scope.clone();
        mutate(&mut bad_scope);
        let err = authorize_envelope(&env, Some(&bad_scope), &grant).unwrap_err();
        assert_eq!(
            err.code(),
            "scope_identity_mismatch",
            "expected mismatch for {field}, got {err:?}"
        );
    }

    let mut env_no_run = env.clone();
    env_no_run.run_id = None;
    assert_eq!(
        authorize_envelope(&env_no_run, Some(&scope), &grant)
            .unwrap_err()
            .code(),
        "scope_identity_mismatch"
    );

    // 6144 UTF-8 byte boundary (including multibyte CJK where chars < 6144 but bytes > 6144).
    let _scope_kind = PayloadSizeScope::LegacyStageSerializedUtf8Envelope;
    assert_eq!(check_legacy_stage_utf8_limit(&vec![b'a'; 6144]), Ok(6144));
    assert_eq!(
        check_legacy_stage_utf8_limit(&vec![b'a'; 6145])
            .unwrap_err()
            .code(),
        "payload_too_large"
    );
    let cjk = "汉".repeat(2049);
    assert!(cjk.chars().count() < LEGACY_STAGE_MAX_BYTES);
    assert!(cjk.len() > LEGACY_STAGE_MAX_BYTES);
    assert_eq!(
        check_legacy_stage_utf8_limit(cjk.as_bytes())
            .unwrap_err()
            .code(),
        "payload_too_large"
    );
}

#[test]
fn control_transition_table_stop_pause_block_and_recovery_matrix() {
    use ControlState::{AwaitingResume, Blocked, Interrupted, Paused, Pausing, Ready, Stopping};
    let all = [
        Ready,
        Blocked {
            reasons: [BlockReason::Permission].into_iter().collect(),
        },
        Pausing,
        Paused,
        Stopping,
        Interrupted,
        AwaitingResume,
    ];
    for from in &all {
        for to in &all {
            let expected = matches!(
                (from, to),
                (Ready | Blocked { .. }, _)
                    | (
                        Pausing,
                        Pausing | Paused | Stopping | Interrupted | AwaitingResume
                    )
                    | (
                        Paused,
                        Paused | Ready | Blocked { .. } | Stopping | Interrupted | AwaitingResume
                    )
                    | (Stopping, Stopping | Interrupted | AwaitingResume)
                    | (Interrupted, Interrupted | AwaitingResume)
                    | (
                        AwaitingResume,
                        AwaitingResume | Ready | Blocked { .. } | Paused | Stopping | Interrupted
                    )
            );
            assert_eq!(
                is_legal_control_transition(from, to),
                expected,
                "mismatch for {from:?} -> {to:?}"
            );
        }
    }

    // Backward-compatible deserialization when `scope` is absent in older JSON records.
    let mut task = ManagedTaskStateMachine::new_task(
        "t1",
        "r1",
        7,
        DeliveryContract::CandidateOnly,
        "v1.1.2",
        BTreeSet::new(),
    )
    .unwrap();
    let mut val = serde_json::to_value(&task).unwrap();
    val.as_object_mut().unwrap().remove("scope");
    let decoded: ManagedTaskRecord = serde_json::from_value(val).unwrap();
    assert_eq!(decoded.scope, None);

    ManagedTaskStateMachine::bind_scope(
        &mut task,
        ManagedScope {
            project_id: "p1".into(),
            session_id: "s1".into(),
            goal_id: "g1".into(),
            run_id: "r1".into(),
            task_id: "t1".into(),
            attempt_id: "a1".into(),
        },
    );
    assert!(task.scope.is_some());

    // Partial block: clearing one reason keeps task blocked while independent task B runs.
    let mut task_b = ManagedTaskStateMachine::new_task(
        "t-b",
        "r1",
        7,
        DeliveryContract::CandidateOnly,
        "v1.1.2",
        BTreeSet::new(),
    )
    .unwrap();
    ManagedTaskStateMachine::add_block_reason(&mut task, BlockReason::Permission);
    ManagedTaskStateMachine::add_block_reason(&mut task, BlockReason::Resource);
    ManagedTaskStateMachine::clear_block_reason(&mut task, BlockReason::Resource);
    assert!(matches!(task.control_state, ControlState::Blocked { .. }));
    assert!(ManagedTaskStateMachine::can_start_or_consume(&task, 7).is_err());
    ManagedTaskStateMachine::claim_executor(&mut task_b, "att-b", 7, false).unwrap();

    // Pause flow: ordinary block clear never clears user pause.
    ManagedTaskStateMachine::request_pause(&mut task);
    assert_eq!(task.control_state, ControlState::Pausing);
    ManagedTaskStateMachine::reach_pause_safe_point(&mut task);
    assert_eq!(task.control_state, ControlState::Paused);
    ManagedTaskStateMachine::clear_block_reason(&mut task, BlockReason::Permission);
    assert!(task.user_paused);
    assert_eq!(task.control_state, ControlState::Paused);

    // Checked stop rejects stale gen, preserves pause/blocks, halts dispatch, and blocks direct resume.
    assert!(matches!(
        ManagedTaskStateMachine::request_stop_checked(&mut task, 6),
        Err(SynoeStateError::StaleGeneration {
            caller: 6,
            current: 7
        })
    ));
    ManagedTaskStateMachine::add_block_reason(&mut task, BlockReason::Dependency);
    ManagedTaskStateMachine::request_stop_checked(&mut task, 8).unwrap();
    assert_eq!(task.generation, 8);
    assert_eq!(task.control_state, ControlState::Stopping);
    assert!(task.user_paused);
    assert!(task.saved_block_reasons.contains(&BlockReason::Dependency));
    assert!(ManagedTaskStateMachine::claim_executor(&mut task, "att-x", 8, false).is_err());
    assert!(matches!(
        ManagedTaskStateMachine::explicit_resume(&mut task, 8, true),
        Err(SynoeStateError::ControlStateBlocked {
            state: "stopping",
            ..
        })
    ));

    // Stopping -> Interrupted -> AwaitingResume requires reconciling unresolved intent before resume.
    ManagedTaskStateMachine::mark_interrupted(&mut task);
    assert!(matches!(
        ManagedTaskStateMachine::explicit_resume(&mut task, 8, true),
        Err(SynoeStateError::ControlStateBlocked {
            state: "interrupted",
            ..
        })
    ));
    task.intents.insert(
        "op-unk".into(),
        OperationIntent {
            op_id: "op-unk".into(),
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            generation: 7,
            kind: IntentKind::FileWrite,
            target_ref: "src/lib.rs".into(),
            digest_before: None,
            expected_digest_after: None,
            status: IntentStatus::Unknown,
            created_at_ms: 1,
            updated_at_ms: 1,
        },
    );
    ManagedTaskStateMachine::enter_awaiting_resume(&mut task, 9).unwrap();
    assert!(matches!(
        ManagedTaskStateMachine::explicit_resume(&mut task, 9, true),
        Err(SynoeStateError::UnresolvedIntent { .. })
    ));
    ManagedTaskStateMachine::reconcile_intent(
        &mut task,
        "op-unk",
        VerificationObservation::NotWritten,
        2,
    )
    .unwrap();
    ManagedTaskStateMachine::clear_block_reason(&mut task, BlockReason::Dependency);
    ManagedTaskStateMachine::explicit_resume(&mut task, 9, true).unwrap();
    assert_eq!(task.control_state, ControlState::Ready);

    // Stale generation receipt (gen 8 vs 9) cannot advance milestones; terminal rejects checked stop.
    assert!(matches!(
        ManagedTaskStateMachine::record_milestone(
            &mut task,
            milestone(MilestoneStage::ExecutionCompleted, TREE_A, "v1.1.2", 8)
        ),
        Err(SynoeStateError::StaleGeneration {
            caller: 8,
            current: 9
        })
    ));
    ManagedTaskStateMachine::finalize_cancel(&mut task, "user_cancel").unwrap();
    assert!(matches!(
        ManagedTaskStateMachine::request_stop_checked(&mut task, 10),
        Err(SynoeStateError::TerminalStateLocked { .. })
    ));
}
