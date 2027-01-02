//! Bounded terminal job receipt retention, tombstones, and usage sanitization.

use super::Role;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

pub(in crate::harness) const DEFAULT_TERMINAL_CAPACITY: usize = 64;
pub(in crate::harness) const DEFAULT_TERMINAL_TTL: Duration = Duration::from_secs(15 * 60);
pub(in crate::harness) const DEFAULT_TOMBSTONE_CAPACITY: usize = 1024;
pub(in crate::harness) const MAX_REASON_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::harness) struct RetentionPolicy {
    pub(in crate::harness) capacity: usize,
    pub(in crate::harness) ttl: Duration,
    pub(in crate::harness) tombstone_capacity: usize,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_TERMINAL_CAPACITY,
            ttl: DEFAULT_TERMINAL_TTL,
            tombstone_capacity: DEFAULT_TOMBSTONE_CAPACITY,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::harness) enum TerminalStatus {
    Completed,
    NeedsEvidence,
    Failed,
    Cancelled,
    Timeout,
}

impl TerminalStatus {
    pub(in crate::harness) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::NeedsEvidence => "needs_evidence",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::harness) enum EvictionReason {
    TtlExpired,
    CapacityEvicted,
}

impl EvictionReason {
    pub(in crate::harness) fn as_str(self) -> &'static str {
        match self {
            Self::TtlExpired => "ttl_exceeded",
            Self::CapacityEvicted => "capacity_evicted",
        }
    }
}

#[derive(Clone, Debug)]
pub(in crate::harness) struct TerminalRecord {
    pub(in crate::harness) job_id: String,
    pub(in crate::harness) status: TerminalStatus,
    pub(in crate::harness) role: Role,
    pub(in crate::harness) finished_at: Instant,
    pub(in crate::harness) output_bytes: Option<usize>,
    pub(in crate::harness) output_chars: Option<usize>,
    pub(in crate::harness) truncated: Option<bool>,
    pub(in crate::harness) reason: Option<String>,
    pub(in crate::harness) model: Option<String>,
    pub(in crate::harness) usage: Option<Value>,
    pub(in crate::harness) worktree_path: Option<String>,
    pub(in crate::harness) owned_files: Vec<String>,
    pub(in crate::harness) changed_files: Option<Vec<String>>,
    pub(in crate::harness) base_head: Option<String>,
    pub(in crate::harness) review_count: u64,
}

impl TerminalRecord {
    pub(in crate::harness) fn failed(
        job_id: &str,
        status: TerminalStatus,
        role: Role,
        owned_files: Vec<String>,
        reason: String,
    ) -> Self {
        Self {
            job_id: job_id.to_owned(),
            status,
            role,
            finished_at: Instant::now(),
            output_bytes: None,
            output_chars: None,
            truncated: None,
            reason: Some(reason),
            model: None,
            usage: None,
            worktree_path: None,
            owned_files,
            changed_files: None,
            base_head: None,
            review_count: 0,
        }
    }
}

#[derive(Debug)]
pub(in crate::harness) enum TerminalLookup<'a> {
    Claimed(&'a TerminalRecord),
    Expired(EvictionReason),
    Unknown,
}

#[derive(Debug)]
pub(in crate::harness) struct TerminalStore {
    policy: RetentionPolicy,
    entries: HashMap<String, TerminalRecord>,
    order: VecDeque<String>,
    tombstones: HashMap<String, EvictionReason>,
    tombstone_order: VecDeque<String>,
}

fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_owned()
}

pub(in crate::harness) fn classify_error_status(message: &str) -> TerminalStatus {
    let lower = message.to_ascii_lowercase();
    if lower.contains("timed out") || lower.contains("timeout") {
        TerminalStatus::Timeout
    } else if lower.contains("cancel") {
        TerminalStatus::Cancelled
    } else {
        TerminalStatus::Failed
    }
}

pub(in crate::harness) fn sanitize_usage(usage: Option<&Value>) -> Option<Value> {
    let obj = usage?.as_object()?;
    let count = |key: &str, alt: &str| {
        obj.get(key)
            .and_then(Value::as_u64)
            .or_else(|| obj.get(alt).and_then(Value::as_u64))
    };
    let prompt_tokens = count("promptTokens", "prompt_tokens");
    let cached_prompt_tokens = count("cachedPromptTokens", "cached_prompt_tokens")
        .or_else(|| count("cachedTokens", "cached_tokens"))
        .or_else(|| {
            obj.get("prompt_tokens_details")
                .and_then(|d| d.get("cached_tokens"))
                .or_else(|| {
                    obj.get("promptTokensDetails")
                        .and_then(|d| d.get("cachedTokens"))
                })
                .and_then(Value::as_u64)
        });
    let completion_tokens = count("completionTokens", "completion_tokens");
    let total_tokens = count("totalTokens", "total_tokens");
    let explicit_known = obj
        .get("usageKnown")
        .or_else(|| obj.get("usage_known"))
        .and_then(Value::as_bool);
    let explicit_complete = obj
        .get("usageComplete")
        .or_else(|| obj.get("usage_complete"))
        .and_then(Value::as_bool);
    let usage_known = if explicit_known == Some(false) || explicit_complete == Some(false) {
        Some(false)
    } else {
        explicit_known
    };
    let mut out = json!({
        "promptTokens": prompt_tokens,
        "cachedPromptTokens": cached_prompt_tokens,
        "completionTokens": completion_tokens,
        "totalTokens": total_tokens,
        "usageKnown": usage_known,
        "costKnown": false,
    });
    if let Some(complete) = explicit_complete {
        out["usageComplete"] = json!(complete);
    }
    Some(out)
}

impl TerminalStore {
    pub(in crate::harness) fn new(policy: RetentionPolicy) -> Self {
        Self {
            policy,
            entries: HashMap::new(),
            order: VecDeque::new(),
            tombstones: HashMap::new(),
            tombstone_order: VecDeque::new(),
        }
    }

    fn record_tombstone(&mut self, id: String, reason: EvictionReason) {
        if self.policy.tombstone_capacity == 0 {
            return;
        }
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.tombstones.entry(id.clone())
        {
            entry.insert(reason);
            return;
        }
        while self.tombstones.len() >= self.policy.tombstone_capacity {
            let Some(oldest) = self.tombstone_order.pop_front() else {
                break;
            };
            self.tombstones.remove(&oldest);
        }
        self.tombstone_order.push_back(id.clone());
        self.tombstones.insert(id, reason);
    }

    pub(in crate::harness) fn prune_expired(&mut self, now: Instant) {
        if self.policy.ttl.is_zero() {
            while let Some(id) = self.order.pop_front() {
                if self.entries.remove(&id).is_some() {
                    self.record_tombstone(id, EvictionReason::TtlExpired);
                }
            }
            return;
        }
        let mut kept = VecDeque::with_capacity(self.order.len());
        while let Some(id) = self.order.pop_front() {
            let expired = self.entries.get(&id).is_some_and(|rec| {
                now.saturating_duration_since(rec.finished_at) >= self.policy.ttl
            });
            if expired {
                self.entries.remove(&id);
                self.record_tombstone(id, EvictionReason::TtlExpired);
            } else if self.entries.contains_key(&id) {
                kept.push_back(id);
            }
        }
        self.order = kept;
    }

    pub(in crate::harness) fn insert(&mut self, mut record: TerminalRecord, now: Instant) {
        record.reason = record
            .reason
            .take()
            .map(|s| truncate_utf8_bytes(&s, MAX_REASON_BYTES));
        record.review_count = 0;
        self.prune_expired(now);
        if self.policy.capacity == 0 {
            self.record_tombstone(record.job_id, EvictionReason::CapacityEvicted);
            return;
        }
        if self.policy.ttl.is_zero()
            || now.saturating_duration_since(record.finished_at) >= self.policy.ttl
        {
            self.record_tombstone(record.job_id, EvictionReason::TtlExpired);
            return;
        }
        let id = record.job_id.clone();
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.entries.entry(id.clone())
        {
            entry.insert(record);
            return;
        }
        while self.entries.len() >= self.policy.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if self.entries.remove(&oldest).is_some() {
                self.record_tombstone(oldest, EvictionReason::CapacityEvicted);
            }
        }
        self.order.push_back(id.clone());
        self.entries.insert(id, record);
    }

    pub(in crate::harness) fn has_seen(&mut self, id: &str, now: Instant) -> bool {
        self.prune_expired(now);
        self.entries.contains_key(id) || self.tombstones.contains_key(id)
    }

    pub(in crate::harness) fn lookup(&mut self, id: &str, now: Instant) -> TerminalLookup<'_> {
        self.prune_expired(now);
        if let Some(rec) = self.entries.get_mut(id) {
            rec.review_count = rec.review_count.saturating_add(1);
            return TerminalLookup::Claimed(rec);
        }
        if let Some(&reason) = self.tombstones.get(id) {
            return TerminalLookup::Expired(reason);
        }
        TerminalLookup::Unknown
    }

    pub(in crate::harness) fn claimed_receipt(&self, rec: &TerminalRecord) -> Value {
        let next = match rec.status {
            TerminalStatus::Completed => {
                "Terminal receipt already claimed in this session. Full output is not cached long-term; this query did not re-dispatch or re-settle the job."
            }
            TerminalStatus::NeedsEvidence => {
                "Terminal needs_evidence receipt already claimed in this session (verified: false). Full output is not cached long-term; inspect source excerpts or submit a new task without expecting automatic re-dispatch."
            }
            TerminalStatus::Failed | TerminalStatus::Cancelled | TerminalStatus::Timeout => {
                "Terminal failure receipt already claimed in this session. This query did not re-dispatch or re-settle the job; inspect the pool before submitting a new task."
            }
        };
        let mut receipt = json!({
            "jobId": rec.job_id,
            "status": rec.status.as_str(),
            "verified": false,
            "receiptState": "claimed",
            "alreadyClaimed": true,
            "reviewCount": rec.review_count,
            "role": rec.role.as_str(),
            "outputOmitted": true,
            "retentionSeconds": self.policy.ttl.as_secs(),
            "retentionCapacity": self.policy.capacity,
            "next": next,
        });
        if let Some(bytes) = rec.output_bytes {
            receipt["outputBytes"] = json!(bytes);
        }
        if let Some(chars) = rec.output_chars {
            receipt["outputChars"] = json!(chars);
        }
        if let Some(truncated) = rec.truncated {
            receipt["truncated"] = json!(truncated);
        }
        if let Some(reason) = rec.reason.as_deref() {
            receipt["reason"] = json!(reason);
            if matches!(
                rec.status,
                TerminalStatus::Failed | TerminalStatus::Cancelled | TerminalStatus::Timeout
            ) {
                receipt["error"] = json!(reason);
            }
        }
        if let Some(wt) = rec.worktree_path.as_deref() {
            receipt["worktreePath"] = json!(wt);
        }
        if !rec.owned_files.is_empty() {
            receipt["ownedFiles"] = json!(rec.owned_files);
        }
        if let Some(changed) = rec.changed_files.as_ref() {
            receipt["changedFiles"] = json!(changed);
        }
        if let Some(head) = rec.base_head.as_deref() {
            receipt["baseHead"] = json!(head);
        }
        if let Some(model) = rec.model.as_deref() {
            receipt["model"] = json!(model);
        }
        if let Some(usage) = rec.usage.as_ref() {
            receipt["usage"] = usage.clone();
        }
        receipt
    }

    pub(in crate::harness) fn expired_receipt(&self, id: &str, reason: EvictionReason) -> Value {
        json!({
            "jobId": id,
            "status": "expired",
            "verified": false,
            "receiptState": "expired",
            "expiredReason": reason.as_str(),
            "retentionSeconds": self.policy.ttl.as_secs(),
            "retentionCapacity": self.policy.capacity,
            "next": "This job reached a terminal state in this session, but its receipt is no longer retained. It is not running; submit a new task if fresh results are required."
        })
    }

    pub(in crate::harness) fn annotate_fresh(&self, report: &mut Value) {
        report["receiptState"] = json!("fresh");
        report["alreadyClaimed"] = json!(false);
        report["retentionSeconds"] = json!(self.policy.ttl.as_secs());
        report["retentionCapacity"] = json!(self.policy.capacity);
    }

    pub(in crate::harness) fn poll_non_active(
        &mut self,
        id: &str,
        now: Instant,
    ) -> Result<Value, String> {
        match self.lookup(id, now) {
            TerminalLookup::Claimed(rec) => {
                let rec = rec.clone();
                Ok(self.claimed_receipt(&rec))
            }
            TerminalLookup::Expired(reason) => Ok(self.expired_receipt(id, reason)),
            TerminalLookup::Unknown => Err(
                "Unknown job in this session: jobId was never submitted in this session.".into(),
            ),
        }
    }
}
