//! Anti-leakage ("anti-time-travel") evaluation guard and misleading-experience reverse scoring.
//!
//! Ensures replayed or experience-augmented benchmark tasks never receive references
//! newer than the task baseline timestamp/commit, future fix commits, hidden test paths,
//! or hidden test / reference-solution content fingerprints.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::schema::{BenchTask, sha256_bytes};

const MIN_FINGERPRINT_LINE_CHARS: usize = 20;

/// One experience or retrieval entry injected into a benchmark task view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExperienceEntry {
    pub id: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_timestamp_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_paths: Vec<String>,
}

/// Specific anti-leakage violation category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeakageViolationKind {
    FutureTimestamp,
    FutureCommit,
    HiddenTestPath,
    HiddenTestFingerprint,
    ReferenceSolutionFingerprint,
}

/// Locatable anti-leakage violation detected before evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("leakage violation ({kind:?}) on task `{task_id}` entry `{entry_id}`: {reason}")]
pub struct LeakageViolation {
    pub task_id: String,
    pub entry_id: String,
    pub kind: LeakageViolationKind,
    pub reason: String,
}

/// Time/commit baseline constraints enforced on injected experience entries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BaselineGuardPolicy {
    pub baseline_timestamp_ms: Option<u64>,
    pub baseline_commit: Option<String>,
    pub future_commits: BTreeSet<String>,
    pub extra_forbidden_fingerprints: Vec<String>,
}

fn norm_path(raw: &str) -> String {
    let mut s = raw.trim().replace('\\', "/");
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    s.to_ascii_lowercase()
}

fn norm_commit(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

fn commit_matches(candidate: &str, forbidden: &str) -> bool {
    let c = norm_commit(candidate);
    let f = norm_commit(forbidden);
    if c.is_empty() || f.is_empty() {
        return false;
    }
    if c == f {
        return true;
    }
    c.len() >= 7 && f.len() >= 7 && (c.starts_with(&f) || f.starts_with(&c))
}

fn is_hidden_marker_path(path_lower: &str) -> bool {
    path_lower.contains("hidden_test")
        || path_lower.contains("hidden_eval")
        || path_lower.contains("referencesolution")
        || path_lower.contains("reference_solution")
}

fn collect_distinctive_lines(
    map: &std::collections::BTreeMap<String, String>,
    visible_lines: &BTreeSet<String>,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (path, content) in map {
        let digest = sha256_bytes(content.as_bytes());
        out.push((format!("sha256:{path}"), digest));
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.len() >= MIN_FINGERPRINT_LINE_CHARS && !visible_lines.contains(trimmed) {
                out.push((path.clone(), trimmed.to_string()));
            }
        }
    }
    out
}

fn build_visible_line_set(task: &BenchTask) -> BTreeSet<String> {
    let mut visible = BTreeSet::new();
    for line in task.prompt.lines() {
        let t = line.trim();
        if !t.is_empty() {
            visible.insert(t.to_string());
        }
    }
    for content in task.files.values() {
        for line in content.lines() {
            let t = line.trim();
            if !t.is_empty() {
                visible.insert(t.to_string());
            }
        }
    }
    visible
}

fn collect_forbidden_commits(task: &BenchTask, policy: &BaselineGuardPolicy) -> BTreeSet<String> {
    let mut commits: BTreeSet<String> = policy
        .future_commits
        .iter()
        .map(|c| norm_commit(c))
        .filter(|c| !c.is_empty())
        .collect();
    for c in &task.future_commits {
        let n = norm_commit(c);
        if !n.is_empty() {
            commits.insert(n);
        }
    }
    commits
}

fn check_entry_time_and_commit(
    task: &BenchTask,
    entry: &ExperienceEntry,
    baseline_ts: Option<u64>,
    forbidden_commits: &BTreeSet<String>,
    content_lower: &str,
    violations: &mut Vec<LeakageViolation>,
) {
    if let Some(base_ts) = baseline_ts {
        if let Some(ts) = entry.created_at_ms
            && ts > base_ts
        {
            violations.push(LeakageViolation {
                task_id: task.id.clone(),
                entry_id: entry.id.clone(),
                kind: LeakageViolationKind::FutureTimestamp,
                reason: format!("entry createdAtMs ({ts}) > baselineTimestampMs ({base_ts})"),
            });
        }
        if let Some(ts) = entry.commit_timestamp_ms
            && ts > base_ts
        {
            violations.push(LeakageViolation {
                task_id: task.id.clone(),
                entry_id: entry.id.clone(),
                kind: LeakageViolationKind::FutureTimestamp,
                reason: format!("entry commitTimestampMs ({ts}) > baselineTimestampMs ({base_ts})"),
            });
        }
    }
    for forbidden in forbidden_commits {
        if let Some(ref sha) = entry.commit_sha
            && commit_matches(sha, forbidden)
        {
            violations.push(LeakageViolation {
                task_id: task.id.clone(),
                entry_id: entry.id.clone(),
                kind: LeakageViolationKind::FutureCommit,
                reason: format!(
                    "entry commitSha `{sha}` matches forbidden future commit `{forbidden}`"
                ),
            });
        } else if forbidden.len() >= 7 && content_lower.contains(forbidden.as_str()) {
            violations.push(LeakageViolation {
                task_id: task.id.clone(),
                entry_id: entry.id.clone(),
                kind: LeakageViolationKind::FutureCommit,
                reason: format!("entry content references forbidden future commit `{forbidden}`"),
            });
        }
    }
}

/// Validate injected experience entries against task baseline timestamp/commit,
/// hidden test paths, and hidden test / reference-solution fingerprints.
pub fn check_experience_leakage(
    task: &BenchTask,
    entries: &[ExperienceEntry],
    policy: &BaselineGuardPolicy,
) -> Result<(), Vec<LeakageViolation>> {
    let baseline_ts = policy.baseline_timestamp_ms.or(task.baseline_timestamp_ms);
    let forbidden_commits = collect_forbidden_commits(task, policy);
    let test_paths: BTreeSet<String> = task.tests.keys().map(|k| norm_path(k)).collect();
    let visible_lines = build_visible_line_set(task);
    let test_fps = collect_distinctive_lines(&task.tests, &visible_lines);
    let ref_fps = collect_distinctive_lines(&task.reference_solution, &visible_lines);

    let mut violations = Vec::new();
    for entry in entries {
        let content_lower = entry.content.to_ascii_lowercase();
        check_entry_time_and_commit(
            task,
            entry,
            baseline_ts,
            &forbidden_commits,
            &content_lower,
            &mut violations,
        );
        for raw_src in &entry.source_paths {
            let np = norm_path(raw_src);
            if test_paths.contains(&np) || is_hidden_marker_path(&np) {
                violations.push(LeakageViolation {
                    task_id: task.id.clone(),
                    entry_id: entry.id.clone(),
                    kind: LeakageViolationKind::HiddenTestPath,
                    reason: format!(
                        "source path `{raw_src}` overlaps hidden test or reference solution"
                    ),
                });
            }
        }
        if let Some((label, _)) = test_fps
            .iter()
            .find(|(_, fp)| entry.content.contains(fp.as_str()))
        {
            violations.push(LeakageViolation {
                task_id: task.id.clone(),
                entry_id: entry.id.clone(),
                kind: LeakageViolationKind::HiddenTestFingerprint,
                reason: format!("entry content matches hidden test fingerprint ({label})"),
            });
        }
        if let Some((label, _)) = ref_fps
            .iter()
            .find(|(_, fp)| entry.content.contains(fp.as_str()))
        {
            violations.push(LeakageViolation {
                task_id: task.id.clone(),
                entry_id: entry.id.clone(),
                kind: LeakageViolationKind::ReferenceSolutionFingerprint,
                reason: format!("entry content matches reference solution fingerprint ({label})"),
            });
        }
        for extra in &policy.extra_forbidden_fingerprints {
            let trimmed = extra.trim();
            if !trimmed.is_empty() && entry.content.contains(trimmed) {
                violations.push(LeakageViolation {
                    task_id: task.id.clone(),
                    entry_id: entry.id.clone(),
                    kind: LeakageViolationKind::HiddenTestFingerprint,
                    reason: "entry content matched caller-provided forbidden fingerprint".into(),
                });
                break;
            }
        }
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations)
    }
}

/// Per-task paired outcome comparing baseline run against experience-injected run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExperienceTaskOutcome {
    pub task_id: String,
    pub experience_used: bool,
    pub baseline_passed: bool,
    pub injected_passed: bool,
    #[serde(default)]
    pub baseline_tests_failed: u32,
    #[serde(default)]
    pub injected_tests_failed: u32,
    #[serde(default)]
    pub leakage_detected: bool,
}

/// Aggregated helpful vs. misleading experience score with honest net gain.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExperienceEvalSummary {
    pub evaluated_tasks: usize,
    pub experience_injected_tasks: usize,
    pub helpful_experience_count: usize,
    pub misleading_experience_count: usize,
    pub neutral_experience_count: usize,
    pub leakage_rejected_count: usize,
    pub net_experience_gain: i64,
}

/// Score paired baseline vs. experience-injected task outcomes, counting regressions
/// caused by injected experience against `misleading_experience_count`.
pub fn score_experience_outcomes(outcomes: &[ExperienceTaskOutcome]) -> ExperienceEvalSummary {
    let mut summary = ExperienceEvalSummary {
        evaluated_tasks: outcomes.len(),
        ..ExperienceEvalSummary::default()
    };
    for o in outcomes {
        if o.leakage_detected {
            summary.leakage_rejected_count += 1;
            continue;
        }
        if !o.experience_used {
            continue;
        }
        summary.experience_injected_tasks += 1;
        if !o.baseline_passed && o.injected_passed {
            summary.helpful_experience_count += 1;
        } else if (o.baseline_passed && !o.injected_passed)
            || (o.injected_tests_failed > o.baseline_tests_failed)
        {
            summary.misleading_experience_count += 1;
        } else {
            summary.neutral_experience_count += 1;
        }
    }
    summary.net_experience_gain =
        summary.helpful_experience_count as i64 - summary.misleading_experience_count as i64;
    summary
}
