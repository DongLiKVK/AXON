use super::native_writer::{Baseline, overlaps};
use std::collections::HashSet;
use std::thread::{self, JoinHandle};

use serde_json::{Value, json};
use uuid::Uuid;

const MAX_SLOTS: usize = 8;
const FORBIDDEN_PORT: u16 = 4770;
const MAX_MODEL_LEN: usize = 128;

#[derive(Debug)]
struct ActiveJob {
    id: String,
    owned: Vec<String>,
    handle: JoinHandle<Result<Value, String>>,
    evidence_lines: Option<HashSet<String>>,
}

#[derive(Debug)]
struct Slot {
    port: u16,
    model: String,
    active: Option<ActiveJob>,
}

#[derive(Debug)]
pub(super) struct NativePool {
    slots: Vec<Slot>,
    next: usize,
    baseline: Option<Baseline>,
}

impl NativePool {
    pub(super) fn new(models: &[String]) -> Result<Self, String> {
        if models.is_empty() {
            return Err("native pool requires at least one PORT/MODEL slot".to_string());
        }
        if models.len() > MAX_SLOTS {
            return Err(format!("native pool supports at most {MAX_SLOTS} slots"));
        }

        let mut seen_ports = HashSet::with_capacity(models.len());
        let mut slots = Vec::with_capacity(models.len());
        for raw in models {
            let (port, model) = parse_slot_spec(raw)?;
            if !seen_ports.insert(port) {
                return Err(format!("duplicate native slot port: {port}"));
            }
            slots.push(Slot {
                port,
                model,
                active: None,
            });
        }
        Ok(Self {
            slots,
            next: 0,
            baseline: None,
        })
    }

    pub(super) fn enable_writer(&mut self, root: &std::path::Path) -> Result<(), String> {
        self.baseline = Some(Baseline::capture(root)?);
        Ok(())
    }

    pub(super) fn writer_enabled(&self) -> bool {
        self.baseline.is_some()
    }

    pub(super) fn status(&self) -> Value {
        let free_idle = self.slots.iter().filter(|s| s.active.is_none()).count();
        json!({
            "mode": "native",
            "readyForDispatch": free_idle > 0,
            "freeReadonlyIdle": free_idle,
            "configuredSlots": self.slots.len(),
            "reachability": "unchecked",
            "freeWriterIdle": if self.writer_enabled() { free_idle } else { 0 },
            "writerEnabled": self.writer_enabled(),
            "localScan": true,
        })
    }

    pub(super) fn submit(
        &mut self,
        mut prompt: String,
        evidence_lines: Option<HashSet<String>>,
        owned: Vec<String>,
    ) -> Result<Value, String> {
        if prompt.trim().is_empty() {
            return Err("prompt must not be empty".to_string());
        }
        let count = self.slots.len();
        let index = (0..count)
            .map(|offset| (self.next + offset) % count)
            .find(|&i| self.slots[i].active.is_none())
            .ok_or_else(|| "no idle native slot available".to_string())?;
        let plan = if owned.is_empty() {
            None
        } else {
            let base = self
                .baseline
                .as_ref()
                .ok_or("Native model slots are read-only")?;
            if self
                .slots
                .iter()
                .filter_map(|s| s.active.as_ref())
                .flat_map(|j| &j.owned)
                .any(|p| owned.iter().any(|q| overlaps(p, q)))
            {
                return Err("ownedFiles overlap an active writer".into());
            }
            base.prepare(&owned, &mut prompt)?;
            Some((base.clone(), owned.clone()))
        };
        let slot = &mut self.slots[index];

        let job_id = Uuid::new_v4().to_string();
        let port = slot.port;
        let model = slot.model.clone();
        let thread_model = model.clone();
        let handle = thread::Builder::new()
            .name(format!("axon-native-{port}"))
            .spawn(move || {
                let response = super::transport::complete(port, &thread_model, &prompt);
                match plan {
                    None => response,
                    Some((base, files)) => {
                        let data = response.map_err(|_| "native writer completion failed")?;
                        base.deliver(&files, data["output"].as_str().ok_or("missing output")?)
                    }
                }
            })
            .map_err(|err| format!("failed to spawn native worker thread: {err}"))?;

        slot.active = Some(ActiveJob {
            id: job_id.clone(),
            owned,
            handle,
            evidence_lines,
        });
        self.next = (index + 1) % count;
        Ok(json!({
            "jobId": job_id,
            "status": "submitted",
            "model": model,
        }))
    }

    pub(super) fn poll(&mut self, id: &str) -> Result<Value, String> {
        let slot = self
            .slots
            .iter_mut()
            .find(|s| s.active.as_ref().is_some_and(|job| job.id == id))
            .ok_or("unknown job in this session")?;

        if !slot
            .active
            .as_ref()
            .is_some_and(|job| job.handle.is_finished())
        {
            return Ok(json!({ "jobId": id, "status": "running" }));
        }

        let job = slot.active.take().ok_or("unknown job in this session")?;
        let payload = job
            .handle
            .join()
            .map_err(|_| "native worker thread panicked".to_string())??;

        if !job.owned.is_empty() {
            let mut report = payload;
            report["jobId"] = json!(job.id);
            report["model"] = json!(slot.model);
            return Ok(report);
        }
        let output = payload
            .get("output")
            .and_then(Value::as_str)
            .ok_or_else(|| "native completion missing string output".to_string())?;
        if output.trim().is_empty() {
            return Err("native completion output must not be blank".to_string());
        }

        let usage = payload.get("usage").cloned().unwrap_or(Value::Null);
        let mut report = json!({
            "jobId": job.id,
            "status": "completed",
            "verified": false,
            "model": slot.model,
            "output": output,
            "usage": usage,
        });
        super::pool::apply_evidence_status(&mut report, output, job.evidence_lines.as_ref());
        Ok(report)
    }
}

fn parse_slot_spec(raw: &str) -> Result<(u16, String), String> {
    let (port_str, model) = raw
        .split_once('/')
        .ok_or("invalid slot spec: expected PORT/MODEL")?;

    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid port in slot spec".into());
    }
    let port = port_str
        .parse::<u16>()
        .map_err(|_| "invalid port in slot spec")?;
    if port == 0 || port == FORBIDDEN_PORT {
        return Err("disallowed port in slot spec".into());
    }
    if model.is_empty()
        || model.len() > MAX_MODEL_LEN
        || model.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err("invalid model name in slot spec".into());
    }
    Ok((port, model.to_string()))
}
