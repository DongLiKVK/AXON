//! Independent `ReviewAudit` verdict parsing, escalation policy, and prompt builders.

use axon_router::RunMode;
use serde::{Deserialize, Serialize};

pub const MAX_AUDIT_ROUNDS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditVerdict {
    Approved { summary: String },
    ChangesRequested { findings: String, summary: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditNextStep {
    CommitToStaging,
    SameSlotFix { feedback: String },
    Escalate { feedback: String },
    LandOnBranchDiverged { reason: String, summary: String },
}

#[derive(Debug, Deserialize)]
struct RawAuditJson {
    verdict: Option<String>,
    findings: Option<String>,
    summary: Option<String>,
}

pub fn parse_audit_verdict(raw_text: &str) -> AuditVerdict {
    let trimmed = raw_text.trim();
    if trimmed.is_empty() {
        return AuditVerdict::ChangesRequested {
            findings: "empty audit response".to_string(),
            summary: "empty audit response".to_string(),
        };
    }

    if let Some(parsed) = parse_json_verdict(trimmed) {
        return parsed;
    }

    if let Some(parsed) = parse_verdict_line(trimmed) {
        return parsed;
    }

    let upper = trimmed.to_ascii_uppercase();
    let first = first_non_empty_line(trimmed);
    if has_defect_signal(&upper) {
        return AuditVerdict::ChangesRequested {
            findings: trimmed.to_string(),
            summary: first,
        };
    }
    if has_approval_signal(&upper) {
        return AuditVerdict::Approved { summary: first };
    }

    AuditVerdict::ChangesRequested {
        findings: trimmed.to_string(),
        summary: "unrecognized audit verdict format".to_string(),
    }
}

pub fn decide_audit_next_step(
    verdict: &AuditVerdict,
    same_slot_fix_used: bool,
    audit_rounds_completed: u32,
    at_highest_tier: bool,
) -> AuditNextStep {
    match verdict {
        AuditVerdict::Approved { .. } => AuditNextStep::CommitToStaging,
        AuditVerdict::ChangesRequested { findings, summary } => {
            let feedback = format_feedback(findings, summary);
            if !same_slot_fix_used {
                AuditNextStep::SameSlotFix { feedback }
            } else if audit_rounds_completed >= MAX_AUDIT_ROUNDS && at_highest_tier {
                AuditNextStep::LandOnBranchDiverged {
                    reason: format!(
                        "audit changes requested after {audit_rounds_completed} round(s) at highest tier"
                    ),
                    summary: non_empty_or(summary, findings, "audit diverged"),
                }
            } else if same_slot_fix_used && !at_highest_tier {
                AuditNextStep::Escalate { feedback }
            } else {
                AuditNextStep::LandOnBranchDiverged {
                    reason: "audit changes requested at highest tier after same-slot fix"
                        .to_string(),
                    summary: non_empty_or(summary, findings, "audit diverged"),
                }
            }
        }
    }
}

pub fn build_review_audit_prompt(
    goal: &str,
    diff_summary: &str,
    touched_existing_tests: bool,
    repo_habits: Option<&str>,
) -> String {
    let clean_goal = strip_recursion_hints(goal);
    let mut prompt = String::from(
        "You are an independent read-only code reviewer for an Axon mission.\n\
         You do NOT have access to `axon_mission` or `axon_dispatch`; do not attempt to delegate or recurse.\n\n",
    );
    prompt.push_str("## Goal\n");
    prompt.push_str(&clean_goal);
    prompt.push_str("\n\n## Diff Summary\n");
    prompt.push_str(diff_summary.trim());
    if touched_existing_tests {
        prompt.push_str(
            "\n\n## Existing Test Scrutiny\n\
             Existing tests were modified. Verify that assertions were not weakened, skipped, or bypassed.",
        );
    }
    if let Some(habits) = repo_habits
        .map(strip_recursion_hints)
        .filter(|s| !s.is_empty())
    {
        prompt.push_str("\n\n## Repository Habits\n");
        prompt.push_str(&habits);
    }
    prompt.push_str(
        "\n\n## Required Output\n\
         Return ONLY strict JSON matching:\n\
         {\"verdict\": \"approve\" | \"changes_requested\", \"findings\": \"...\", \"summary\": \"...\"}",
    );
    prompt
}

pub fn should_run_review_audit(
    run_mode: RunMode,
    is_high_risk: bool,
    touched_existing_tests: bool,
    changed_file_count: usize,
) -> bool {
    match run_mode {
        RunMode::Economy | RunMode::Auto => is_high_risk || touched_existing_tests,
        RunMode::Max => changed_file_count > 1 || is_high_risk || touched_existing_tests,
    }
}

pub fn prefer_heterogeneous_family(writer_family: Option<&str>) -> Option<String> {
    writer_family
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
}

pub fn audit_exclude_families(writer_family: Option<&str>) -> Vec<String> {
    prefer_heterogeneous_family(writer_family)
        .into_iter()
        .collect()
}

fn parse_json_verdict(text: &str) -> Option<AuditVerdict> {
    let candidate = extract_json_candidate(text)?;
    let parsed: RawAuditJson = serde_json::from_str(candidate).ok()?;
    let verdict = parsed.verdict?.trim().to_ascii_lowercase();
    let findings = parsed.findings.unwrap_or_default().trim().to_string();
    let summary = parsed.summary.unwrap_or_default().trim().to_string();
    match verdict.as_str() {
        "approve" | "approved" | "pass" | "ok" => Some(AuditVerdict::Approved {
            summary: non_empty_or(&summary, &findings, "approved"),
        }),
        "changes_requested" | "changes-requested" | "reject" | "rejected" | "fail" | "failed" => {
            Some(AuditVerdict::ChangesRequested {
                findings: non_empty_or(&findings, &summary, "changes requested"),
                summary: non_empty_or(&summary, &findings, "changes requested"),
            })
        }
        _ => None,
    }
}

fn extract_json_candidate(text: &str) -> Option<&str> {
    if text.starts_with('{') && text.ends_with('}') {
        return Some(text);
    }
    if let Some(rest) = text.split("```json").nth(1)
        && let Some(block) = rest.split("```").next()
    {
        return Some(block.trim());
    }
    if let Some(rest) = text.split("```").nth(1) {
        let block = rest.trim();
        if block.starts_with('{') && block.ends_with('}') {
            return Some(block);
        }
    }
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    (end > start).then_some(text[start..=end].trim())
}

fn parse_verdict_line(text: &str) -> Option<AuditVerdict> {
    let mut lines = text.lines();
    let first = lines.next()?.trim();
    let rest = lines.collect::<Vec<_>>().join("\n").trim().to_string();
    let upper = first.to_ascii_uppercase();
    let value = upper.strip_prefix("VERDICT:")?.trim();
    if value.starts_with("APPROVE") {
        return Some(AuditVerdict::Approved {
            summary: non_empty_or(&rest, "", "approved"),
        });
    }
    if value.starts_with("CHANGES_REQUESTED")
        || value.starts_with("REJECT")
        || value.starts_with("FAIL")
    {
        let detail = non_empty_or(&rest, first, "changes requested");
        return Some(AuditVerdict::ChangesRequested {
            findings: detail.clone(),
            summary: detail,
        });
    }
    None
}

fn strip_recursion_hints(text: &str) -> String {
    text.lines()
        .filter(|line| {
            let lower = line.to_ascii_lowercase();
            !lower.contains("axon_mission")
                && !lower.contains("axon_dispatch")
                && !line.contains("递归派工")
        })
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

fn has_defect_signal(upper: &str) -> bool {
    upper.contains("CHANGES_REQUESTED")
        || upper.contains("FAIL")
        || upper.contains("REJECT")
        || upper.contains("BLOCKING")
}

fn has_approval_signal(upper: &str) -> bool {
    upper.contains("APPROVE") || upper.contains("LGTM") || upper.contains("LOOKS GOOD")
}

fn first_non_empty_line(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("audit response")
        .to_string()
}

fn format_feedback(findings: &str, summary: &str) -> String {
    match (findings.trim(), summary.trim()) {
        ("", s) if !s.is_empty() => s.to_string(),
        (f, "") if !f.is_empty() => f.to_string(),
        (f, s) if f == s => f.to_string(),
        (f, s) => format!("{s}: {f}"),
    }
}

fn non_empty_or(primary: &str, fallback: &str, default: &str) -> String {
    if !primary.trim().is_empty() {
        primary.trim().to_string()
    } else if !fallback.trim().is_empty() {
        fallback.trim().to_string()
    } else {
        default.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_audit_verdict_handles_json_line_and_fallbacks() {
        let json =
            "```json\n{\"verdict\":\"approve\",\"findings\":\"\",\"summary\":\"clean\"}\n```";
        assert_eq!(
            parse_audit_verdict(json),
            AuditVerdict::Approved {
                summary: "clean".into()
            }
        );
        assert!(matches!(
            parse_audit_verdict("VERDICT: CHANGES_REQUESTED\nmissing check"),
            AuditVerdict::ChangesRequested { .. }
        ));
        assert!(matches!(
            parse_audit_verdict("   "),
            AuditVerdict::ChangesRequested { .. }
        ));
        assert!(matches!(
            parse_audit_verdict("FAIL: broken invariant"),
            AuditVerdict::ChangesRequested { .. }
        ));
    }

    #[test]
    fn decide_audit_next_step_follows_v41_escalation_policy() {
        let req = AuditVerdict::ChangesRequested {
            findings: "bug".into(),
            summary: "fix".into(),
        };
        assert_eq!(
            decide_audit_next_step(
                &AuditVerdict::Approved {
                    summary: "ok".into()
                },
                false,
                0,
                false
            ),
            AuditNextStep::CommitToStaging
        );
        assert!(matches!(
            decide_audit_next_step(&req, false, 0, false),
            AuditNextStep::SameSlotFix { .. }
        ));
        assert!(matches!(
            decide_audit_next_step(&req, true, 1, false),
            AuditNextStep::Escalate { .. }
        ));
        assert!(matches!(
            decide_audit_next_step(&req, true, MAX_AUDIT_ROUNDS, true),
            AuditNextStep::LandOnBranchDiverged { .. }
        ));
    }

    #[test]
    fn should_run_review_audit_matches_run_mode_table() {
        assert!(!should_run_review_audit(RunMode::Economy, false, false, 3));
        assert!(should_run_review_audit(RunMode::Economy, true, false, 1));
        assert!(should_run_review_audit(RunMode::Auto, false, true, 1));
        assert!(!should_run_review_audit(RunMode::Max, false, false, 1));
        assert!(should_run_review_audit(RunMode::Max, false, false, 2));
    }
}
