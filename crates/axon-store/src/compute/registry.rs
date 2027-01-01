//! Persistent resource registry, telemetry heartbeats, state audit, and VRAM reconciliation.

use axon_core::compute::{
    ComputeError, GpuRecord, ModelRecord, NodeRecord, ResourceState, StateTransitionRecord,
    validate_transition_for,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::ComputeStore;
use super::schema::{de_json, from_i64, insert_transition, ser_json, sqlite_err, to_i64};

/// Partial node heartbeat payload. `None` fields leave existing telemetry untouched.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeHeartbeat {
    pub node_id: String,
    pub timestamp_ms: u64,
    pub cpu_usage_pct: Option<f64>,
    pub memory_available_mib: Option<u64>,
    pub network_status: Option<String>,
    pub worker_version: Option<String>,
}

/// Partial GPU heartbeat payload. `None` fields leave existing telemetry untouched.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuHeartbeat {
    pub gpu_uuid: String,
    pub timestamp_ms: u64,
    pub vram_used_mib: Option<u64>,
    pub vram_available_mib: Option<u64>,
    pub gpu_utilization_pct: Option<u8>,
    pub memory_utilization_pct: Option<u8>,
    pub temperature_celsius: Option<u32>,
    pub power_draw_watts: Option<u32>,
    pub power_limit_watts: Option<u32>,
    pub loaded_models: Option<Vec<String>>,
    pub active_workloads: Option<Vec<String>>,
    pub health_score: Option<u8>,
}

/// Single-GPU VRAM consistency report comparing `aecp_gpus` against `aecp_lease_gpus`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VramReconciliationReport {
    pub gpu_uuid: String,
    pub node_id: String,
    pub recorded_reserved_vram_mib: u64,
    pub lease_table_reserved_vram_mib: u64,
    pub vram_available_mib: u64,
    pub blocking_lease_ids: Vec<String>,
    pub consistent: bool,
    pub detail: Option<String>,
}

pub(crate) fn load_node(conn: &Connection, node_id: &str) -> Result<Option<NodeRecord>, ComputeError> {
    conn.query_row(
        "SELECT record_json FROM aecp_nodes WHERE node_id = ?1",
        params![node_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sqlite_err)?
    .map(|raw| de_json(&raw))
    .transpose()
}

pub(crate) fn save_node(conn: &Connection, node: &NodeRecord) -> Result<(), ComputeError> {
    let json = ser_json(node)?;
    conn.execute(
        "INSERT INTO aecp_nodes \
         (node_id, state, enabled, maintenance_mode, power_controllable, last_heartbeat_ms, generation, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(node_id) DO UPDATE SET \
           state = excluded.state, \
           enabled = excluded.enabled, \
           maintenance_mode = excluded.maintenance_mode, \
           power_controllable = excluded.power_controllable, \
           last_heartbeat_ms = excluded.last_heartbeat_ms, \
           generation = excluded.generation, \
           record_json = excluded.record_json",
        params![
            node.node_id,
            node.state.as_str(),
            i64::from(node.enabled),
            i64::from(node.maintenance_mode),
            i64::from(node.power_controllable),
            to_i64(node.last_heartbeat_ms, "last_heartbeat_ms")?,
            to_i64(node.generation, "generation")?,
            json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

pub(crate) fn load_gpu(conn: &Connection, gpu_uuid: &str) -> Result<Option<GpuRecord>, ComputeError> {
    conn.query_row(
        "SELECT record_json FROM aecp_gpus WHERE gpu_uuid = ?1",
        params![gpu_uuid],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sqlite_err)?
    .map(|raw| de_json(&raw))
    .transpose()
}

pub(crate) fn save_gpu(conn: &Connection, gpu: &GpuRecord) -> Result<(), ComputeError> {
    let json = ser_json(gpu)?;
    conn.execute(
        "INSERT INTO aecp_gpus \
         (gpu_uuid, node_id, state, vram_total_mib, vram_available_mib, reserved_vram_mib, health_score, generation, last_heartbeat_ms, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
         ON CONFLICT(gpu_uuid) DO UPDATE SET \
           node_id = excluded.node_id, \
           state = excluded.state, \
           vram_total_mib = excluded.vram_total_mib, \
           vram_available_mib = excluded.vram_available_mib, \
           reserved_vram_mib = excluded.reserved_vram_mib, \
           health_score = excluded.health_score, \
           generation = excluded.generation, \
           last_heartbeat_ms = excluded.last_heartbeat_ms, \
           record_json = excluded.record_json",
        params![
            gpu.gpu_uuid,
            gpu.node_id,
            gpu.state.as_str(),
            to_i64(gpu.vram_total_mib, "vram_total_mib")?,
            to_i64(gpu.vram_available_mib, "vram_available_mib")?,
            to_i64(gpu.reserved_vram_mib, "reserved_vram_mib")?,
            i64::from(gpu.health_score.min(100)),
            to_i64(gpu.generation, "generation")?,
            to_i64(gpu.last_heartbeat_ms, "last_heartbeat_ms")?,
            json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

/// Returns `(blocking_lease_ids, sum_reserved_vram_mib, any_exclusive)` for a GPU.
pub(crate) fn blocking_gpu_claims(
    conn: &Connection,
    gpu_uuid: &str,
) -> Result<(Vec<String>, u64, bool), ComputeError> {
    let mut stmt = conn
        .prepare(
            "SELECT lg.lease_id, lg.reserved_vram_mib, lg.exclusive \
             FROM aecp_lease_gpus lg \
             JOIN aecp_leases l ON l.lease_id = lg.lease_id \
             WHERE lg.gpu_uuid = ?1 \
               AND l.worker_release_acked = 0 \
               AND l.state IN ('RESERVED', 'ACTIVE', 'PREEMPT_REQUESTED', 'RELEASING', 'EXPIRED', 'REVOKED') \
             ORDER BY lg.lease_id ASC",
        )
        .map_err(sqlite_err)?;
    let rows = stmt
        .query_map(params![gpu_uuid], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .map_err(sqlite_err)?;
    let mut ids = Vec::new();
    let mut total_vram: u64 = 0;
    let mut any_exclusive = false;
    for row in rows {
        let (lease_id, vram, excl) = row.map_err(sqlite_err)?;
        ids.push(lease_id);
        total_vram = total_vram.saturating_add(from_i64(vram));
        if excl != 0 {
            any_exclusive = true;
        }
    }
    Ok((ids, total_vram, any_exclusive))
}

fn apply_node_heartbeat(conn: &Connection, hb: &NodeHeartbeat) -> Result<NodeRecord, ComputeError> {
    let mut node = load_node(conn, &hb.node_id)?.ok_or_else(|| ComputeError::NodeNotFound {
        node_id: hb.node_id.clone(),
    })?;
    node.last_heartbeat_ms = node.last_heartbeat_ms.max(hb.timestamp_ms);
    if let Some(cpu) = hb.cpu_usage_pct {
        node.cpu_usage_pct = Some(cpu);
    }
    if let Some(mem) = hb.memory_available_mib {
        node.memory_available_mib = mem;
    }
    if let Some(ref net) = hb.network_status {
        node.network_status = net.clone();
    }
    if let Some(ref ver) = hb.worker_version {
        node.worker_version = Some(ver.clone());
    }
    save_node(conn, &node)?;
    Ok(node)
}

fn apply_gpu_heartbeat(conn: &Connection, hb: &GpuHeartbeat) -> Result<GpuRecord, ComputeError> {
    let mut gpu = load_gpu(conn, &hb.gpu_uuid)?.ok_or_else(|| ComputeError::GpuNotFound {
        gpu_uuid: hb.gpu_uuid.clone(),
    })?;
    gpu.last_heartbeat_ms = gpu.last_heartbeat_ms.max(hb.timestamp_ms);
    if let Some(used) = hb.vram_used_mib {
        gpu.vram_used_mib = used;
    }
    if let Some(avail) = hb.vram_available_mib {
        gpu.vram_available_mib = avail;
    }
    if let Some(util) = hb.gpu_utilization_pct {
        gpu.gpu_utilization_pct = Some(util);
    }
    if let Some(mem_util) = hb.memory_utilization_pct {
        gpu.memory_utilization_pct = Some(mem_util);
    }
    if let Some(temp) = hb.temperature_celsius {
        gpu.temperature_celsius = Some(temp);
    }
    if let Some(power) = hb.power_draw_watts {
        gpu.power_draw_watts = Some(power);
    }
    if let Some(limit) = hb.power_limit_watts {
        gpu.power_limit_watts = Some(limit);
    }
    if let Some(ref models) = hb.loaded_models {
        gpu.loaded_models = models.clone();
    }
    if let Some(ref workloads) = hb.active_workloads {
        gpu.active_workloads = workloads.clone();
    }
    if let Some(health) = hb.health_score {
        gpu.health_score = health.min(100);
    }
    save_gpu(conn, &gpu)?;
    Ok(gpu)
}

impl ComputeStore {
    /// Registers or re-registers a node, advancing `generation` monotonically across restarts.
    pub fn register_node(&mut self, mut node: NodeRecord) -> Result<NodeRecord, ComputeError> {
        if node.node_id.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "node_id".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        let tx = self.begin_immediate()?;
        let existing = load_node(&tx, &node.node_id)?;
        let (from_state, should_audit) = match existing {
            Some(prev) => {
                node.generation = prev.generation.max(node.generation).saturating_add(1);
                if prev.state.requires_verification_for_recovery()
                    && node.state == ResourceState::Idle
                {
                    node.state = prev.state;
                }
                (prev.state, prev.state != node.state)
            }
            None => {
                node.generation = node.generation.max(1);
                (ResourceState::Discovered, true)
            }
        };
        save_node(&tx, &node)?;
        if should_audit {
            let rec = StateTransitionRecord::for_resource(
                "node",
                &node.node_id,
                from_state,
                node.state,
                node.last_heartbeat_ms,
                "node registration",
                None,
                None,
                "registry",
                false,
            );
            insert_transition(&tx, &rec)?;
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(node)
    }

    /// Registers or re-registers a GPU keyed by `gpu_uuid`.
    ///
    /// Preserves monotonic `generation`, active lease reservations, and unverified quarantine state
    /// across diskless node restarts.
    pub fn upsert_gpu(&mut self, mut gpu: GpuRecord) -> Result<GpuRecord, ComputeError> {
        if gpu.gpu_uuid.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "gpu_uuid".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        let tx = self.begin_immediate()?;
        if load_node(&tx, &gpu.node_id)?.is_none() {
            return Err(ComputeError::NodeNotFound {
                node_id: gpu.node_id,
            });
        }
        let existing = load_gpu(&tx, &gpu.gpu_uuid)?;
        let (claim_ids, claim_vram, _) = blocking_gpu_claims(&tx, &gpu.gpu_uuid)?;
        let (from_state, should_audit) = match existing {
            Some(prev) => {
                gpu.generation = prev.generation.max(gpu.generation).saturating_add(1);
                gpu.reserved_vram_mib = claim_vram;
                gpu.active_leases = claim_ids;
                if prev.state.requires_verification_for_recovery()
                    && gpu.state == ResourceState::Idle
                {
                    gpu.state = prev.state;
                }
                (prev.state, prev.state != gpu.state)
            }
            None => {
                gpu.generation = gpu.generation.max(1);
                gpu.reserved_vram_mib = claim_vram;
                gpu.active_leases = claim_ids;
                (ResourceState::Discovered, true)
            }
        };
        gpu.health_score = gpu.health_score.min(100);
        save_gpu(&tx, &gpu)?;
        if should_audit {
            let rec = StateTransitionRecord::for_resource(
                "gpu",
                &gpu.gpu_uuid,
                from_state,
                gpu.state,
                gpu.last_heartbeat_ms,
                "gpu upsert",
                None,
                None,
                "registry",
                false,
            );
            insert_transition(&tx, &rec)?;
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(gpu)
    }

    /// Atomically applies a node heartbeat and zero or more GPU heartbeats.
    pub fn record_heartbeat(
        &mut self,
        node: &NodeHeartbeat,
        gpus: &[GpuHeartbeat],
    ) -> Result<(), ComputeError> {
        let tx = self.begin_immediate()?;
        apply_node_heartbeat(&tx, node)?;
        for gpu_hb in gpus {
            apply_gpu_heartbeat(&tx, gpu_hb)?;
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    /// Applies a partial heartbeat update to a single node.
    pub fn record_node_heartbeat(
        &mut self,
        hb: &NodeHeartbeat,
    ) -> Result<NodeRecord, ComputeError> {
        let tx = self.begin_immediate()?;
        let updated = apply_node_heartbeat(&tx, hb)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(updated)
    }

    /// Applies a partial heartbeat update to a single GPU.
    pub fn record_gpu_heartbeat(&mut self, hb: &GpuHeartbeat) -> Result<GpuRecord, ComputeError> {
        let tx = self.begin_immediate()?;
        let updated = apply_gpu_heartbeat(&tx, hb)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(updated)
    }

    /// Validates and persists a node lifecycle state transition with an audit log entry.
    #[allow(clippy::too_many_arguments)]
    pub fn transition_node_state(
        &mut self,
        node_id: &str,
        to: ResourceState,
        timestamp_ms: u64,
        reason: &str,
        source: &str,
        verified: bool,
        task_id: Option<&str>,
        lease_id: Option<&str>,
    ) -> Result<NodeRecord, ComputeError> {
        let tx = self.begin_immediate()?;
        let mut node = load_node(&tx, node_id)?.ok_or_else(|| ComputeError::NodeNotFound {
            node_id: node_id.to_string(),
        })?;
        let from = node.state;
        validate_transition_for("node", node_id, from, to, verified)?;
        node.state = to;
        node.generation = node.generation.saturating_add(1);
        node.last_heartbeat_ms = node.last_heartbeat_ms.max(timestamp_ms);
        save_node(&tx, &node)?;
        let rec = StateTransitionRecord::for_resource(
            "node",
            node_id,
            from,
            to,
            timestamp_ms,
            reason,
            task_id.map(str::to_string),
            lease_id.map(str::to_string),
            source,
            verified,
        );
        insert_transition(&tx, &rec)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(node)
    }

    /// Validates and persists a GPU lifecycle state transition with an audit log entry.
    #[allow(clippy::too_many_arguments)]
    pub fn transition_gpu_state(
        &mut self,
        gpu_uuid: &str,
        to: ResourceState,
        timestamp_ms: u64,
        reason: &str,
        source: &str,
        verified: bool,
        task_id: Option<&str>,
        lease_id: Option<&str>,
    ) -> Result<GpuRecord, ComputeError> {
        let tx = self.begin_immediate()?;
        let mut gpu = load_gpu(&tx, gpu_uuid)?.ok_or_else(|| ComputeError::GpuNotFound {
            gpu_uuid: gpu_uuid.to_string(),
        })?;
        let from = gpu.state;
        validate_transition_for("gpu", gpu_uuid, from, to, verified)?;
        gpu.state = to;
        gpu.generation = gpu.generation.saturating_add(1);
        gpu.last_heartbeat_ms = gpu.last_heartbeat_ms.max(timestamp_ms);
        save_gpu(&tx, &gpu)?;
        let rec = StateTransitionRecord::for_resource(
            "gpu",
            gpu_uuid,
            from,
            to,
            timestamp_ms,
            reason,
            task_id.map(str::to_string),
            lease_id.map(str::to_string),
            source,
            verified,
        );
        insert_transition(&tx, &rec)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(gpu)
    }

    pub fn get_node(&self, node_id: &str) -> Result<Option<NodeRecord>, ComputeError> {
        load_node(&self.conn, node_id)
    }

    pub fn list_nodes(&self) -> Result<Vec<NodeRecord>, ComputeError> {
        let mut stmt = self
            .conn
            .prepare("SELECT record_json FROM aecp_nodes ORDER BY node_id ASC")
            .map_err(sqlite_err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(de_json(&row.map_err(sqlite_err)?)?);
        }
        Ok(out)
    }

    pub fn get_gpu(&self, gpu_uuid: &str) -> Result<Option<GpuRecord>, ComputeError> {
        load_gpu(&self.conn, gpu_uuid)
    }

    pub fn list_gpus(&self) -> Result<Vec<GpuRecord>, ComputeError> {
        let mut stmt = self
            .conn
            .prepare("SELECT record_json FROM aecp_gpus ORDER BY gpu_uuid ASC")
            .map_err(sqlite_err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(de_json(&row.map_err(sqlite_err)?)?);
        }
        Ok(out)
    }

    pub fn upsert_model(&mut self, model: &ModelRecord) -> Result<(), ComputeError> {
        let tx = self.begin_immediate()?;
        let json = ser_json(model)?;
        tx.execute(
            "INSERT INTO aecp_models (model_id, state, vram_mib, record_json) \
             VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT(model_id) DO UPDATE SET \
               state = excluded.state, \
               vram_mib = excluded.vram_mib, \
               record_json = excluded.record_json",
            params![
                model.model_id,
                model.state.as_str(),
                to_i64(model.vram_mib, "vram_mib")?,
                json,
            ],
        )
        .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    pub fn get_model(&self, model_id: &str) -> Result<Option<ModelRecord>, ComputeError> {
        self.conn
            .query_row(
                "SELECT record_json FROM aecp_models WHERE model_id = ?1",
                params![model_id],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sqlite_err)?
            .map(|raw| de_json(&raw))
            .transpose()
    }

    pub fn list_models(&self) -> Result<Vec<ModelRecord>, ComputeError> {
        let mut stmt = self
            .conn
            .prepare("SELECT record_json FROM aecp_models ORDER BY model_id ASC")
            .map_err(sqlite_err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(de_json(&row.map_err(sqlite_err)?)?);
        }
        Ok(out)
    }

    pub fn list_transitions(
        &self,
        entity_kind: Option<&str>,
        entity_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StateTransitionRecord>, ComputeError> {
        self.list_transitions_inner(entity_kind, entity_id, Some(limit.max(1)))
    }

    /// Lists all persisted state transitions without a row cap (used by ledger snapshots).
    pub fn list_transitions_unbounded(
        &self,
        entity_kind: Option<&str>,
        entity_id: Option<&str>,
    ) -> Result<Vec<StateTransitionRecord>, ComputeError> {
        self.list_transitions_inner(entity_kind, entity_id, None)
    }

    fn list_transitions_inner(
        &self,
        entity_kind: Option<&str>,
        entity_id: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<StateTransitionRecord>, ComputeError> {
        let mut sql = String::from(
            "SELECT entity_kind, entity_id, from_state, to_state, timestamp_ms, reason, task_id, lease_id, source, verified \
             FROM aecp_state_transitions WHERE 1=1",
        );
        let mut bound: Vec<String> = Vec::new();
        if let Some(kind) = entity_kind {
            sql.push_str(" AND entity_kind = ?");
            bound.push(kind.to_string());
        }
        if let Some(id) = entity_id {
            sql.push_str(" AND entity_id = ?");
            bound.push(id.to_string());
        }
        sql.push_str(" ORDER BY id DESC");
        if let Some(lim) = limit {
            let max_rows = i64::try_from(lim.max(1)).unwrap_or(i64::MAX);
            sql.push_str(" LIMIT ");
            sql.push_str(&max_rows.to_string());
        }

        let mut stmt = self.conn.prepare(&sql).map_err(sqlite_err)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(bound.iter()), |row| {
                Ok(StateTransitionRecord {
                    entity_kind: row.get(0)?,
                    entity_id: row.get(1)?,
                    from_state: row.get(2)?,
                    to_state: row.get(3)?,
                    timestamp_ms: from_i64(row.get(4)?),
                    reason: row.get(5)?,
                    task_id: row.get(6)?,
                    lease_id: row.get(7)?,
                    source: row.get(8)?,
                    verified: row.get::<_, i64>(9)? != 0,
                })
            })
            .map_err(sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(sqlite_err)?);
        }
        Ok(out)
    }

    /// Reconciles every GPU's recorded `reserved_vram_mib` against blocking `aecp_lease_gpus` claims.
    pub fn reconcile_gpu_vram(&self) -> Result<Vec<VramReconciliationReport>, ComputeError> {
        reconcile_gpu_vram_conn(&self.conn)
    }
}

pub(crate) fn reconcile_gpu_vram_conn(
    conn: &Connection,
) -> Result<Vec<VramReconciliationReport>, ComputeError> {
    let mut stmt = conn
        .prepare("SELECT record_json FROM aecp_gpus ORDER BY gpu_uuid ASC")
        .map_err(sqlite_err)?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sqlite_err)?;
    let mut reports = Vec::new();
    for row in rows {
        let gpu: GpuRecord = de_json(&row.map_err(sqlite_err)?)?;
        let (claim_ids, claim_vram, _) = blocking_gpu_claims(conn, &gpu.gpu_uuid)?;
        let vram_ok = gpu.reserved_vram_mib == claim_vram;
        let leases_ok = {
            let mut recorded = gpu.active_leases.clone();
            recorded.sort();
            recorded == claim_ids
        };
        let over_reserved = claim_vram > gpu.vram_available_mib;
        let consistent = vram_ok && leases_ok && !over_reserved;
        let detail = if consistent {
            None
        } else {
            Some(format!(
                "reserved_match={vram_ok} (gpu={} vs leases={claim_vram}), leases_match={leases_ok}, over_reserved={over_reserved}",
                gpu.reserved_vram_mib
            ))
        };
        reports.push(VramReconciliationReport {
            gpu_uuid: gpu.gpu_uuid,
            node_id: gpu.node_id,
            recorded_reserved_vram_mib: gpu.reserved_vram_mib,
            lease_table_reserved_vram_mib: claim_vram,
            vram_available_mib: gpu.vram_available_mib,
            blocking_lease_ids: claim_ids,
            consistent,
            detail,
        });
    }
    Ok(reports)
}
