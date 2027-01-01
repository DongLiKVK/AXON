use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const SPEC: &str = include_str!("job-v2.json");

#[derive(Deserialize)]
struct Profile {
    v: u64,
    cap: String,
    max_bytes: usize,
    roles: BTreeMap<String, [String; 2]>,
    ids: Vec<String>,
    deadline_skew_ms: u64,
    repairs: u64,
}

fn profile() -> Result<Profile, String> {
    serde_json::from_str(SPEC).map_err(|e| format!("invalid job profile: {e}"))
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub v: u64,
    pub attempt: u64,
    pub seq: u64,
    pub issued: u64,
    pub budget: u64,
    pub used: u64,
    pub cap: String,
    pub kind: String,
    pub project: String,
    pub parent: String,
    pub task: String,
    pub job: String,
    pub base: String,
    pub model: String,
    pub policy: String,
    pub candidate: String,
    pub decision: String,
}

fn validate(
    f: &Frame,
    sender: &str,
    receiver: &str,
    now: u64,
    spec: &Profile,
) -> Result<(), String> {
    if f.v != spec.v || f.cap != spec.cap {
        return Err("job profile mismatch".into());
    }
    let [from, to] = spec.roles.get(&f.kind).ok_or("unknown kind")?;
    if sender != from.as_str() || receiver != to.as_str() {
        return Err("invalid role direction".into());
    }
    if now.abs_diff(f.issued) > spec.deadline_skew_ms {
        return Err("issuance time outside skew limit".into());
    }
    for id in &spec.ids {
        let value = match id.as_str() {
            "project" => &f.project,
            "parent" => &f.parent,
            "task" => &f.task,
            "job" => &f.job,
            "base" => &f.base,
            "model" => &f.model,
            "policy" => &f.policy,
            _ => return Err(format!("unknown profile ID: {id}")),
        };
        if value.trim().is_empty() {
            return Err(format!("blank ID: {id}"));
        }
    }
    if !(1..=3).contains(&f.attempt) || f.attempt - 1 > spec.repairs {
        return Err("invalid attempt".into());
    }
    if f.seq == 0 || f.budget == 0 || f.used > f.budget {
        return Err("invalid sequence or budget".into());
    }
    if f.kind == "submit" && (f.seq != 1 || f.used != 0) {
        return Err("invalid initial sequence or usage".into());
    }

    let needs_decision = matches!(f.kind.as_str(), "receipt" | "verdict");
    if needs_decision || matches!(f.kind.as_str(), "finish" | "review") {
        if f.candidate.len() != 64
            || !f
                .candidate
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err("invalid candidate digest".into());
        }
    } else if !f.candidate.is_empty() {
        return Err("unexpected candidate".into());
    }
    if needs_decision {
        if !matches!(f.decision.as_str(), "accepted" | "returned" | "manual") {
            return Err("invalid decision".into());
        }
    } else if !f.decision.is_empty() {
        return Err("unexpected decision".into());
    }
    Ok(())
}

pub fn receive(
    raw: &[u8],
    sender: &str,
    receiver: &str,
    now: u64,
    expected: &Frame,
) -> Result<Frame, String> {
    let spec = profile()?;
    if raw.len() > spec.max_bytes {
        return Err("incoming frame too large".into());
    }
    // Serde's derived struct decoder also accepts positional arrays.
    if raw.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err("expected a JSON object".into());
    }
    let frame: Frame = serde_json::from_slice(raw).map_err(|e| e.to_string())?;
    validate(&frame, sender, receiver, now, &spec)?;
    if &frame != expected {
        return Err("frame differs from trusted expectation".into());
    }
    Ok(frame)
}

pub fn send(f: &Frame, sender: &str, receiver: &str, now: u64) -> Result<Vec<u8>, String> {
    let spec = profile()?;
    validate(f, sender, receiver, now, &spec)?;
    let raw = serde_json::to_vec(f).map_err(|e| e.to_string())?;
    if raw.len() > spec.max_bytes {
        return Err("outgoing frame too large".into());
    }
    Ok(raw)
}
