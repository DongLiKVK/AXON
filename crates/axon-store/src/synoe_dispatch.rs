//! Transactional command handlers for Synoe v1 control-plane envelopes.

use std::collections::BTreeSet;

use axon_core::{
    IntentStatus, ManagedScope, ManagedTaskRecord, ManagedTaskStateMachine, MilestoneEvidence,
    OperationIntent, SynoeEnvelope,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use crate::synoe_control::SynoeStoreError;
use crate::synoe_control::synoe_schema::{
    de_json, delivery_status_label, intent_kind_label, intent_status_db_label, load_task_record,
    parse_delivery_contract, parse_intent_kind, parse_milestone_stage, parse_observation,
    save_task_record, ser_json, terminal_state_label, to_i64, upsert_epoch_stopped,
};

pub(super) struct TaskTransitionOutcome {
    pub run_id: String,
    pub task_id: String,
    pub deduplicated: bool,
    pub control_state: String,
    pub terminal_state: String,
    pub delivery_status: String,
    pub event_payload: Value,
}

fn outcome_from_task(
    run_id: String,
    rec: &ManagedTaskRecord,
    deduplicated: bool,
    event_payload: Value,
) -> TaskTransitionOutcome {
    TaskTransitionOutcome {
        run_id,
        task_id: rec.task_id.clone(),
        deduplicated,
        control_state: rec.control_state.label().to_string(),
        terminal_state: terminal_state_label(&rec.terminal_state).to_string(),
        delivery_status: delivery_status_label(rec.four_state.delivery_status).to_string(),
        event_payload,
    }
}

fn require_task(
    tx: &Transaction<'_>,
    task_id: &str,
) -> Result<(String, ManagedTaskRecord), SynoeStoreError> {
    load_task_record(tx, task_id)?.ok_or_else(|| SynoeStoreError::TaskNotFound {
        task_id: task_id.to_string(),
    })
}

fn require_payload_str<'a>(env: &'a SynoeEnvelope, key: &str) -> Result<&'a str, SynoeStoreError> {
    env.payload
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| SynoeStoreError::InvalidPayload {
            reason: format!("{} requires string field `{key}`", env.kind),
        })
}

pub(super) fn apply_submit_task(
    tx: &Transaction<'_>,
    env: &SynoeEnvelope,
    run_id: &str,
    now_ms: u64,
) -> Result<TaskTransitionOutcome, SynoeStoreError> {
    let logical_key = env
        .payload
        .get("logical_work_key")
        .and_then(Value::as_str)
        .unwrap_or(&env.task_id);
    let existing: Option<String> = tx
        .query_row(
            "SELECT record_json FROM synoe_tasks
             WHERE run_id = ?1 AND project_id = ?2 AND goal_id = ?3 AND logical_work_key = ?4",
            params![run_id, env.project_id, env.goal_id, logical_key],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(json_str) = existing {
        let rec: ManagedTaskRecord = de_json(&json_str)?;
        return Ok(outcome_from_task(
            run_id.to_string(),
            &rec,
            true,
            json!({ "command_id": env.command_id, "task_id": rec.task_id, "logical_work_key": logical_key, "deduplicated": true }),
        ));
    }
    let (contract, contract_version) = parse_delivery_contract(env)?;
    let root_id = env
        .payload
        .get("root_task_id")
        .and_then(Value::as_str)
        .unwrap_or(&env.task_id);
    let mut rec = ManagedTaskStateMachine::new_task(
        &env.task_id,
        root_id,
        env.generation,
        contract,
        &contract_version,
        BTreeSet::new(),
    )?;
    ManagedTaskStateMachine::bind_scope(
        &mut rec,
        ManagedScope {
            project_id: env.project_id.clone(),
            session_id: env.session_id.clone(),
            goal_id: env.goal_id.clone(),
            run_id: run_id.to_string(),
            task_id: env.task_id.clone(),
            attempt_id: env.attempt_id.clone(),
        },
    );
    tx.execute(
        "INSERT INTO synoe_tasks (task_id, run_id, project_id, goal_id, logical_work_key,
         generation, control_state, terminal_state, delivery_status, record_json, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            rec.task_id,
            run_id,
            env.project_id,
            env.goal_id,
            logical_key,
            to_i64("generation", rec.generation)?,
            rec.control_state.label(),
            terminal_state_label(&rec.terminal_state),
            delivery_status_label(rec.four_state.delivery_status),
            ser_json(&rec)?,
            to_i64("now_ms", now_ms)?
        ],
    )?;
    Ok(outcome_from_task(
        run_id.to_string(),
        &rec,
        false,
        json!({ "command_id": env.command_id, "task_id": rec.task_id, "logical_work_key": logical_key, "deduplicated": false }),
    ))
}

pub(super) fn apply_record_intent(
    tx: &Transaction<'_>,
    env: &SynoeEnvelope,
    now_ms: u64,
) -> Result<TaskTransitionOutcome, SynoeStoreError> {
    let (run_id, mut rec) = require_task(tx, &env.task_id)?;
    let op_id = env
        .op_id
        .as_deref()
        .or_else(|| env.payload.get("op_id").and_then(Value::as_str))
        .ok_or_else(|| SynoeStoreError::InvalidPayload {
            reason: "record_intent requires op_id".into(),
        })?;
    let intent_kind = parse_intent_kind(require_payload_str(env, "intent_kind")?)?;
    let target_ref = require_payload_str(env, "target_ref")?;
    let digest_before = env
        .payload
        .get("digest_before")
        .and_then(Value::as_str)
        .map(str::to_string);
    let expected_digest_after = env
        .payload
        .get("expected_digest_after")
        .and_then(Value::as_str)
        .map(str::to_string);
    let status = if env
        .payload
        .get("unknown_pending")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        IntentStatus::Unknown
    } else {
        IntentStatus::Pending
    };
    let intent = OperationIntent {
        op_id: op_id.to_string(),
        task_id: env.task_id.clone(),
        attempt_id: env.attempt_id.clone(),
        generation: env.generation,
        kind: intent_kind,
        target_ref: target_ref.to_string(),
        digest_before: digest_before.clone(),
        expected_digest_after: expected_digest_after.clone(),
        status,
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
    };
    ManagedTaskStateMachine::record_intent(&mut rec, intent)?;
    let db_status = intent_status_db_label(status);
    tx.execute(
        "INSERT INTO synoe_op_intents (op_id, run_id, task_id, attempt_id, generation, intent_kind,
         target_ref, digest_before, expected_digest_after, status, observation_json, created_at_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, ?11, ?11)",
        params![op_id, run_id, env.task_id, env.attempt_id, to_i64("generation", env.generation)?,
            intent_kind_label(intent_kind), target_ref, digest_before, expected_digest_after, db_status, to_i64("now_ms", now_ms)?],
    )?;
    save_task_record(tx, &rec, now_ms)?;
    Ok(outcome_from_task(
        run_id,
        &rec,
        false,
        json!({ "command_id": env.command_id, "op_id": op_id, "status": db_status }),
    ))
}

pub(super) fn apply_reconcile_intent(
    tx: &Transaction<'_>,
    env: &SynoeEnvelope,
    now_ms: u64,
) -> Result<TaskTransitionOutcome, SynoeStoreError> {
    let op_id = env
        .op_id
        .as_deref()
        .or_else(|| env.payload.get("op_id").and_then(Value::as_str))
        .ok_or_else(|| SynoeStoreError::InvalidPayload {
            reason: "reconcile_intent requires op_id".into(),
        })?;
    let task_id: String = tx
        .query_row(
            "SELECT task_id FROM synoe_op_intents WHERE op_id = ?1",
            params![op_id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| SynoeStoreError::IntentNotFound {
            op_id: op_id.to_string(),
        })?;
    let (run_id, mut rec) = require_task(tx, &task_id)?;
    let obs = parse_observation(&env.payload)?;
    let db_status = intent_status_db_label(ManagedTaskStateMachine::reconcile_intent(
        &mut rec,
        op_id,
        obs.clone(),
        now_ms,
    )?);
    tx.execute(
        "UPDATE synoe_op_intents SET status = ?2, observation_json = ?3, updated_at_ms = ?4 WHERE op_id = ?1",
        params![op_id, db_status, ser_json(&obs)?, to_i64("now_ms", now_ms)?],
    )?;
    save_task_record(tx, &rec, now_ms)?;
    Ok(outcome_from_task(
        run_id,
        &rec,
        false,
        json!({ "command_id": env.command_id, "op_id": op_id, "status": db_status }),
    ))
}

pub(super) fn apply_task_mutation(
    tx: &Transaction<'_>,
    env: &SynoeEnvelope,
    now_ms: u64,
) -> Result<TaskTransitionOutcome, SynoeStoreError> {
    let (run_id, mut rec) = require_task(tx, &env.task_id)?;
    match env.kind.as_str() {
        "pause_task" => ManagedTaskStateMachine::request_pause(&mut rec),
        "resume_task" => {
            let clear = env
                .payload
                .get("clear_user_pause")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            ManagedTaskStateMachine::explicit_resume(&mut rec, env.generation, clear)?;
        }
        "record_acceptance" => {
            let stage = parse_milestone_stage(
                env.payload
                    .get("milestone")
                    .and_then(Value::as_str)
                    .unwrap_or("acceptance_passed"),
            )?;
            let digest = env
                .candidate_digest
                .as_deref()
                .or_else(|| env.payload.get("candidate_digest").and_then(Value::as_str))
                .ok_or_else(|| SynoeStoreError::InvalidPayload {
                    reason: "record_acceptance requires candidate_digest".into(),
                })?;
            let contract_version = env
                .contract_version
                .as_deref()
                .unwrap_or(&rec.contract_version)
                .to_string();
            let evidence_ref = env
                .payload
                .get("evidence_ref")
                .and_then(Value::as_str)
                .or_else(|| env.content_refs.first().map(|c| c.digest.as_str()))
                .or_else(|| env.payload.get("verifier_id").and_then(Value::as_str))
                .unwrap_or(&env.command_id)
                .to_string();
            ManagedTaskStateMachine::record_milestone(
                &mut rec,
                MilestoneEvidence {
                    stage,
                    candidate_tree_digest: digest.to_string(),
                    contract_version,
                    generation: env.generation,
                    evidence_ref,
                    recorded_at_ms: now_ms,
                    valid: true,
                    invalidated_reason: None,
                },
            )?;
        }
        "export_artifact" => {
            let path = require_payload_str(env, "artifact_path")?;
            let digest = require_payload_str(env, "artifact_digest")?;
            let head = require_payload_str(env, "expected_target_head")?;
            ManagedTaskStateMachine::export_artifact(
                &mut rec,
                env.generation,
                path,
                digest,
                head,
                now_ms,
            )?;
        }
        other => {
            return Err(SynoeStoreError::InvalidPayload {
                reason: format!("unsupported task mutation `{other}`"),
            });
        }
    }
    save_task_record(tx, &rec, now_ms)?;
    Ok(outcome_from_task(
        run_id,
        &rec,
        false,
        json!({ "command_id": env.command_id, "task_id": rec.task_id, "control_state": rec.control_state.label(),
            "terminal_state": terminal_state_label(&rec.terminal_state), "delivery_status": delivery_status_label(rec.four_state.delivery_status) }),
    ))
}

pub(super) fn apply_stop_execution(
    tx: &Transaction<'_>,
    env: &SynoeEnvelope,
    run_id: &str,
    now_ms: u64,
) -> Result<TaskTransitionOutcome, SynoeStoreError> {
    upsert_epoch_stopped(tx, env.generation, true, now_ms)?;
    let reason = env.payload.get("reason").cloned().unwrap_or(Value::Null);
    if let Some((_, mut rec)) = load_task_record(tx, &env.task_id)? {
        ManagedTaskStateMachine::request_stop_checked(&mut rec, env.generation)?;
        save_task_record(tx, &rec, now_ms)?;
        return Ok(outcome_from_task(
            run_id.to_string(),
            &rec,
            false,
            json!({
                "command_id": env.command_id,
                "task_id": rec.task_id,
                "raw_kind": env.kind,
                "canonical_kind": "stop_execution",
                "reason": reason,
            }),
        ));
    }
    Ok(TaskTransitionOutcome {
        run_id: run_id.to_string(),
        task_id: env.task_id.clone(),
        deduplicated: false,
        control_state: "stopping".to_string(),
        terminal_state: "active".to_string(),
        delivery_status: "pending".to_string(),
        event_payload: json!({
            "command_id": env.command_id,
            "task_id": env.task_id,
            "raw_kind": env.kind,
            "canonical_kind": "stop_execution",
            "reason": reason,
        }),
    })
}

pub(super) fn apply_audit_only(
    tx: &Transaction<'_>,
    env: &SynoeEnvelope,
    run_id: &str,
) -> Result<TaskTransitionOutcome, SynoeStoreError> {
    if let Some((_, rec)) = load_task_record(tx, &env.task_id)? {
        return Ok(outcome_from_task(
            run_id.to_string(),
            &rec,
            false,
            json!({ "command_id": env.command_id, "task_id": env.task_id, "kind": env.kind }),
        ));
    }
    Ok(TaskTransitionOutcome {
        run_id: run_id.to_string(),
        task_id: env.task_id.clone(),
        deduplicated: false,
        control_state: "none".to_string(),
        terminal_state: "none".to_string(),
        delivery_status: "pending".to_string(),
        event_payload: json!({ "command_id": env.command_id, "task_id": env.task_id, "kind": env.kind }),
    })
}
