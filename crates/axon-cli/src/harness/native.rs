use super::native_writer::{Baseline, overlaps};
use super::pool::{
    RetentionPolicy, Role, TerminalRecord, TerminalStatus, TerminalStore, classify_error_status,
    sanitize_usage,
};
use std::collections::HashSet;
use std::thread::{self, JoinHandle};
use std::time::Instant;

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
    terminal: TerminalStore,
}

impl NativePool {
    pub(super) fn new(models: &[String]) -> Result<Self, String> {
        Self::with_retention(models, RetentionPolicy::default())
    }

    pub(super) fn with_retention(
        models: &[String],
        policy: RetentionPolicy,
    ) -> Result<Self, String> {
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
            terminal: TerminalStore::new(policy),
        })
    }

    pub(super) fn enable_writer(&mut self, root: &std::path::Path) -> Result<(), String> {
        self.baseline = Some(Baseline::capture(root)?);
        Ok(())
    }

    pub(super) fn writer_enabled(&self) -> bool {
        self.baseline.is_some()
    }

    pub(super) fn has_idle_model(&self, model: &str) -> bool {
        self.slots
            .iter()
            .any(|s| s.model == model && s.active.is_none())
    }

    // The stdio owner holds the pool for the entire synchronous phase. Never race a
    // pending job, use an ambiguous endpoint or fall back to another slot.
    pub(super) fn frozen_lane(&self, model: &str) -> Result<(&Baseline, u16), String> {
        let base = self.baseline.as_ref().ok_or("native writer required")?;
        let mut matches = self.slots.iter().filter(|s| s.model == model);
        let slot = matches.next().ok_or("exact native model unavailable")?;
        if matches.next().is_some() || self.slots.iter().any(|s| s.active.is_some()) {
            return Err("ambiguous or busy native lane".into());
        }
        Ok((base, slot.port))
    }

    pub(super) fn status(&self) -> Value {
        let free_idle = self.slots.iter().filter(|s| s.active.is_none()).count();
        json!({
            "mode": "native",
            "readyForDispatch": free_idle > 0,
            "freeReadonlyIdle": free_idle,
            "configuredSlots": self.slots.len(),
            "reachability": "unchecked",
            "placementVerified":false, "placementMode":"loopback_only",
            "freeRoutes":self.slots.iter().enumerate().map(|(i,s)|json!({"slot":i+1,"model":super::placement::public_model(&s.model).then_some(&s.model),"idle":s.active.is_none(),"placementVerified":false})).collect::<Vec<_>>(),
            "freeWriterIdle": if self.writer_enabled() { free_idle } else { 0 },
            "writerEnabled": self.writer_enabled(),
            "localScan": true,
        })
    }

    #[cfg(test)]
    pub(super) fn submit(
        &mut self,
        prompt: String,
        evidence_lines: Option<HashSet<String>>,
        owned: Vec<String>,
    ) -> Result<Value, String> {
        self.submit_with_exclusions(prompt, evidence_lines, owned, None, &Default::default())
    }

    pub(super) fn submit_with_exclusions(
        &mut self,
        mut prompt: String,
        evidence_lines: Option<HashSet<String>>,
        owned: Vec<String>,
        required: Option<&str>,
        hints: &super::phase::DispatchHints,
    ) -> Result<Value, String> {
        if prompt.trim().is_empty() {
            return Err("prompt must not be empty".to_string());
        }
        let count = self.slots.len();
        let index = (0..count)
            .map(|offset| (self.next + offset) % count)
            .find(|&i| {
                self.slots[i].active.is_none()
                    && required.is_none_or(|model| self.slots[i].model == model)
                    && !hints
                        .exclude_slots
                        .iter()
                        .any(|slot| slot == &format!("native:{}", self.slots[i].port))
                    && !model_is_excluded(
                        &self.slots[i].model,
                        &hints.exclude_models,
                        &hints.exclude_families,
                    )
            })
            .ok_or_else(|| {
                if required.is_some() {
                    "no matching native model available".to_string()
                } else {
                    "no idle native slot available".to_string()
                }
            })?;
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

        let mut job_id = Uuid::new_v4().to_string();
        let now = Instant::now();
        if self.terminal.has_seen(&job_id, now) {
            job_id = Uuid::new_v4().to_string();
            if self.terminal.has_seen(&job_id, now) {
                return Err("duplicate jobId generated".into());
            }
        }
        let port = slot.port;
        let model = slot.model.clone();
        let thread_model = model.clone();
        let max_tokens = hints.max_output_tokens.or(hints.remaining_tokens);
        let idempotency_key = hints.idempotency_key.clone();
        let handle = thread::Builder::new()
            .name(format!("axon-native-{port}"))
            .spawn(move || {
                let data = super::transport::complete_with_options(
                    port,
                    &thread_model,
                    &prompt,
                    max_tokens,
                    idempotency_key.as_deref(),
                )?;
                if data["status"] == "failed" {
                    return Ok(data);
                }
                let Some((base, files)) = plan else {
                    return Ok(data);
                };
                let mut report = base
                    .deliver(&files, data["output"].as_str().ok_or("missing output")?)
                    .unwrap_or_else(|error| json!({"status":"failed","error":error}));
                report["usage"] = data["usage"].clone();
                Ok(report)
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
            "slotId": format!("native:{port}"),
            "model": model,
        }))
    }

    pub(super) fn poll(&mut self, id: &str) -> Result<Value, String> {
        let Some(slot_index) = self
            .slots
            .iter()
            .position(|s| s.active.as_ref().is_some_and(|job| job.id == id))
        else {
            return self.terminal.poll_non_active(id, Instant::now());
        };

        if !self.slots[slot_index]
            .active
            .as_ref()
            .is_some_and(|job| job.handle.is_finished())
        {
            return Ok(json!({ "jobId": id, "status": "running", "receiptState": "active" }));
        }

        let model = self.slots[slot_index].model.clone();
        let port = self.slots[slot_index].port;
        let slot_id = format!("native:{port}");
        let job = self.slots[slot_index]
            .active
            .take()
            .ok_or("Unknown job in this session: jobId was never submitted in this session.")?;
        let role = if job.owned.is_empty() {
            Role::Readonly
        } else {
            Role::Writer
        };
        let payload = match job
            .handle
            .join()
            .map_err(|_| "native worker thread panicked".to_string())
            .and_then(|res| res)
        {
            Ok(payload) => payload,
            Err(err) => {
                let mut record = TerminalRecord::failed(
                    id,
                    classify_error_status(&err),
                    role,
                    job.owned,
                    err.clone(),
                );
                record.model = Some(model);
                self.terminal.insert(record, Instant::now());
                return Err(err);
            }
        };

        if payload["status"] == "failed" {
            let mut report = payload;
            report["jobId"] = json!(job.id);
            report["verified"] = json!(false);
            let mut record = TerminalRecord::failed(
                id,
                TerminalStatus::Failed,
                role,
                job.owned,
                report["error"]
                    .as_str()
                    .unwrap_or("native completion failed")
                    .to_owned(),
            );
            record.usage = sanitize_usage(report.get("usage"));
            record.model = Some(model);
            self.terminal.insert(record, Instant::now());
            return Ok(report);
        }
        if !job.owned.is_empty() {
            let mut report = payload;
            report["jobId"] = json!(job.id);
            report["slotId"] = json!(slot_id);
            report["model"] = json!(model);
            let output_text = report.get("output").and_then(Value::as_str);
            let changed_files = report
                .get("changedFiles")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                });
            let record = TerminalRecord {
                job_id: job.id,
                status: TerminalStatus::Completed,
                role,
                finished_at: Instant::now(),
                output_bytes: output_text.map(str::len),
                output_chars: output_text.map(|s| s.chars().count()),
                truncated: Some(false),
                reason: None,
                model: Some(model),
                usage: sanitize_usage(report.get("usage")),
                worktree_path: report
                    .get("worktreePath")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                owned_files: job.owned,
                changed_files,
                base_head: report
                    .get("baseHead")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                review_count: 0,
            };
            self.terminal.annotate_fresh(&mut report);
            self.terminal.insert(record, Instant::now());
            return Ok(report);
        }
        let output = match payload
            .get("output")
            .and_then(Value::as_str)
            .ok_or_else(|| "native completion missing string output".to_string())
            .and_then(|s| {
                if s.trim().is_empty() {
                    Err("native completion output must not be blank".to_string())
                } else {
                    Ok(s)
                }
            }) {
            Ok(out) => out,
            Err(err) => {
                let mut record = TerminalRecord::failed(
                    id,
                    TerminalStatus::Failed,
                    role,
                    job.owned,
                    err.clone(),
                );
                record.model = Some(model);
                self.terminal.insert(record, Instant::now());
                return Err(err);
            }
        };

        let usage = payload.get("usage").cloned().unwrap_or(Value::Null);
        let safe_usage = sanitize_usage(Some(&usage));
        let mut report = json!({
            "jobId": job.id,
            "status": "completed",
            "verified": false,
            "slotId": slot_id,
            "model": model,
            "output": output,
            "usage": usage,
        });
        super::pool::apply_evidence_status(&mut report, output, job.evidence_lines.as_ref());
        let status = if report["status"] == "needs_evidence" {
            TerminalStatus::NeedsEvidence
        } else {
            TerminalStatus::Completed
        };
        let reason = report
            .get("reason")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let record = TerminalRecord {
            job_id: job.id,
            status,
            role,
            finished_at: Instant::now(),
            output_bytes: Some(output.len()),
            output_chars: Some(output.chars().count()),
            truncated: Some(false),
            reason,
            model: Some(model),
            usage: safe_usage,
            worktree_path: None,
            owned_files: Vec::new(),
            changed_files: None,
            base_head: None,
            review_count: 0,
        };
        self.terminal.annotate_fresh(&mut report);
        self.terminal.insert(record, Instant::now());
        Ok(report)
    }
}

fn model_is_excluded(model: &str, exclude_models: &[String], exclude_families: &[String]) -> bool {
    if exclude_models.iter().any(|m| m.eq_ignore_ascii_case(model)) {
        return true;
    }
    if exclude_families.is_empty() {
        return false;
    }
    let lower = model.to_ascii_lowercase();
    let fam = if lower.starts_with("gpt-")
        || lower.starts_with("o1-")
        || lower.starts_with("o3-")
        || lower.starts_with("o4-")
    {
        Some("openai")
    } else if lower.starts_with("claude-") {
        Some("anthropic")
    } else if lower.starts_with("gemini-") {
        Some("gemini")
    } else if lower.starts_with("deepseek-") {
        Some("deepseek")
    } else {
        None
    };
    fam.is_some_and(|f| exclude_families.iter().any(|ex| ex.eq_ignore_ascii_case(f)))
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    fn spawn_ok_model(reply_text: &'static str) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(sock.try_clone().unwrap());
            let mut len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.strip_prefix("Content-Length: ") {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; len];
            let _ = reader.read_exact(&mut body);
            let resp = json!({
                "choices": [{"message": {"role": "assistant", "content": reply_text}, "finish_reason": "stop"}],
                "usage": {"total_tokens": 7}
            })
            .to_string();
            write!(
                sock,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp.len(),
                resp
            )
            .unwrap();
        });
        (port, handle)
    }

    fn poll_to_terminal(pool: &mut NativePool, id: &str) -> Result<Value, String> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let v = pool.poll(id)?;
            if v["status"] != "running" {
                return Ok(v);
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn native_pool_enforces_capacity_eviction_and_ttl_expiry() {
        let (p1, h1) = spawn_ok_model("first-done");
        let (p2, h2) = spawn_ok_model("second-done");
        let mut cap_pool = NativePool::with_retention(
            &[format!("{p1}/m1"), format!("{p2}/m2")],
            RetentionPolicy {
                capacity: 1,
                ttl: Duration::from_secs(60),
                tombstone_capacity: 8,
            },
        )
        .unwrap();
        let id1 = cap_pool.submit("one".into(), None, Vec::new()).unwrap()["jobId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            poll_to_terminal(&mut cap_pool, &id1).unwrap()["status"],
            "completed"
        );
        let id2 = cap_pool.submit("two".into(), None, Vec::new()).unwrap()["jobId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            poll_to_terminal(&mut cap_pool, &id2).unwrap()["status"],
            "completed"
        );
        h1.join().unwrap();
        h2.join().unwrap();

        let evicted = cap_pool.poll(&id1).unwrap();
        assert_eq!(evicted["status"], "expired");
        assert_eq!(evicted["expiredReason"], "capacity_evicted");
        let kept = cap_pool.poll(&id2).unwrap();
        assert_eq!(kept["status"], "completed");
        assert_eq!(kept["receiptState"], "claimed");

        let (p3, h3) = spawn_ok_model("ttl-done");
        let mut ttl_pool = NativePool::with_retention(
            &[format!("{p3}/m3")],
            RetentionPolicy {
                capacity: 4,
                ttl: Duration::from_millis(40),
                tombstone_capacity: 8,
            },
        )
        .unwrap();
        let id3 = ttl_pool.submit("three".into(), None, Vec::new()).unwrap()["jobId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            poll_to_terminal(&mut ttl_pool, &id3).unwrap()["status"],
            "completed"
        );
        h3.join().unwrap();
        thread::sleep(Duration::from_millis(60));
        let expired = ttl_pool.poll(&id3).unwrap();
        assert_eq!(expired["status"], "expired");
        assert_eq!(expired["expiredReason"], "ttl_exceeded");
        assert!(ttl_pool.poll("never-existed").is_err());
    }
}
