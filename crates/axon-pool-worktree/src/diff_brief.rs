//! Compact structured diff review brief for isolated writer worktrees.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use axon_store::worktree_git::git_bytes;
use serde::{Deserialize, Serialize};

use crate::file_budget::inspect_owned_file_budgets;
use crate::test_guard::audit_test_anti_dilution;

pub const MAX_DIFF_BRIEF_BYTES: usize = 1800;
const MAX_SIG_LEN: usize = 120;
const MAX_SIG_ITEMS: usize = 12;
const MAX_REASON_ITEMS: usize = 8;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffBriefFileEntry {
    pub path: String,
    pub added: usize,
    pub removed: usize,
    pub untracked: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffBriefBudgetWarning {
    pub path: String,
    pub prod_lines: usize,
    pub ceiling: usize,
    pub headroom: isize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffBrief {
    pub files: Vec<DiffBriefFileEntry>,
    pub total_added: usize,
    pub total_removed: usize,
    pub pub_signature_changes: Vec<String>,
    pub tests_added: usize,
    pub tests_removed: usize,
    pub budget_warnings: Vec<DiffBriefBudgetWarning>,
    pub test_weakening_detected: bool,
    pub test_weakening_reasons: Vec<String>,
    pub truncated: bool,
}

pub fn build_diff_brief_from_unified_diff(
    unified_diff: &str,
    untracked_files: &[(String, usize)],
    budget_warnings: Vec<DiffBriefBudgetWarning>,
    anti_dilution_violations: Vec<String>,
) -> DiffBrief {
    let mut file_map: BTreeMap<String, (usize, usize, bool)> = BTreeMap::new();
    let mut current_file = String::new();
    let mut pub_sigs = Vec::new();
    let mut seen_sigs = BTreeSet::new();
    let mut tests_added = 0usize;
    let mut tests_removed = 0usize;
    let mut asserts_added = 0usize;
    let mut asserts_removed = 0usize;
    let mut ignore_added = 0usize;

    for line in unified_diff.lines() {
        if let Some(rest) = line.strip_prefix("diff --git ") {
            if let Some((_, b)) = rest.rsplit_once(" b/") {
                current_file = b.trim().to_string();
                file_map
                    .entry(current_file.clone())
                    .or_insert((0, 0, false));
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("+++ b/") {
            let p = rest.trim();
            if p != "/dev/null" {
                current_file = p.to_string();
                file_map
                    .entry(current_file.clone())
                    .or_insert((0, 0, false));
            }
            continue;
        }
        if line.starts_with("+++") || line.starts_with("---") || line.starts_with("@@") {
            continue;
        }
        if let Some(content) = line.strip_prefix('+') {
            if !current_file.is_empty() {
                file_map
                    .entry(current_file.clone())
                    .or_insert((0, 0, false))
                    .0 += 1;
            }
            if is_test_attr(content) {
                tests_added += 1;
            }
            asserts_added += count_assert_tokens(content);
            if content.contains("#[ignore") {
                ignore_added += 1;
            }
            record_pub_sig('+', &current_file, content, &mut seen_sigs, &mut pub_sigs);
        } else if let Some(content) = line.strip_prefix('-') {
            if !current_file.is_empty() {
                file_map
                    .entry(current_file.clone())
                    .or_insert((0, 0, false))
                    .1 += 1;
            }
            if is_test_attr(content) {
                tests_removed += 1;
            }
            asserts_removed += count_assert_tokens(content);
            record_pub_sig('-', &current_file, content, &mut seen_sigs, &mut pub_sigs);
        }
    }

    for (path, lines) in untracked_files {
        file_map.insert(path.clone(), (*lines, 0, true));
    }

    let mut total_added = 0usize;
    let mut total_removed = 0usize;
    let files: Vec<DiffBriefFileEntry> = file_map
        .into_iter()
        .map(|(path, (added, removed, untracked))| {
            total_added += added;
            total_removed += removed;
            DiffBriefFileEntry {
                path,
                added,
                removed,
                untracked,
            }
        })
        .collect();

    let mut reasons = anti_dilution_violations;
    if asserts_removed > asserts_added {
        reasons.push(format!(
            "assertions decreased in diff ({asserts_removed} removed vs {asserts_added} added)"
        ));
    }
    if ignore_added > 0 {
        reasons.push(format!("added {ignore_added} #[ignore] marker(s)"));
    }
    reasons.truncate(MAX_REASON_ITEMS);
    let test_weakening_detected = !reasons.is_empty();

    let mut brief = DiffBrief {
        files,
        total_added,
        total_removed,
        pub_signature_changes: pub_sigs,
        tests_added,
        tests_removed,
        budget_warnings,
        test_weakening_detected,
        test_weakening_reasons: reasons,
        truncated: false,
    };
    enforce_size_budget(&mut brief);
    brief
}

pub fn compute_worktree_diff_brief(
    repo_root: &Path,
    base_head: &str,
    worktree_path: &Path,
    changed_files: &[String],
    untracked_files: &[String],
) -> DiffBrief {
    let unified_diff = if changed_files.is_empty() {
        String::new()
    } else {
        let mut args = vec![
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--unified=0",
            "HEAD",
            "--",
        ];
        for p in changed_files {
            args.push(p.as_str());
        }
        git_bytes(worktree_path, &args)
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .unwrap_or_default()
    };

    let untracked_counts: Vec<(String, usize)> = untracked_files
        .iter()
        .map(|rel| {
            let count = fs::read_to_string(worktree_path.join(rel))
                .map(|s| s.lines().count())
                .unwrap_or(0);
            (rel.clone(), count)
        })
        .collect();

    let mut all_files = changed_files.to_vec();
    all_files.extend(untracked_files.iter().cloned());
    all_files.sort();
    all_files.dedup();

    let budget_warnings = inspect_owned_file_budgets(worktree_path, &all_files)
        .into_iter()
        .map(|h| DiffBriefBudgetWarning {
            path: h.path,
            prod_lines: h.prod_lines,
            ceiling: h.ceiling,
            headroom: h.headroom,
        })
        .collect();

    let anti_dilution = audit_test_anti_dilution(repo_root, base_head, worktree_path, &all_files)
        .map(|rep| {
            rep.violations
                .into_iter()
                .map(|v| format!("{}: {} ({})", v.file_path, v.kind, v.detail))
                .collect()
        })
        .unwrap_or_default();

    build_diff_brief_from_unified_diff(
        &unified_diff,
        &untracked_counts,
        budget_warnings,
        anti_dilution,
    )
}

fn is_test_attr(content: &str) -> bool {
    let t = content.trim();
    t.starts_with("#[test]") || t.starts_with("#[tokio::test")
}

fn count_assert_tokens(content: &str) -> usize {
    let t = content.trim();
    if t.starts_with("//") {
        return 0;
    }
    [
        "assert!",
        "assert_eq!",
        "assert_ne!",
        "assert_matches!",
        "expect(",
    ]
    .iter()
    .map(|pat| t.matches(pat).count())
    .sum()
}

fn record_pub_sig(
    sign: char,
    file: &str,
    content: &str,
    seen: &mut BTreeSet<String>,
    out: &mut Vec<String>,
) {
    if out.len() >= MAX_SIG_ITEMS {
        return;
    }
    let t = content.trim();
    let is_pub = t.starts_with("pub ")
        || t.starts_with("pub(crate) ")
        || t.starts_with("pub(super) ")
        || t.starts_with("pub(in ");
    if !is_pub {
        return;
    }
    const DECLS: &[&str] = &[
        "fn ",
        "async fn ",
        "unsafe fn ",
        "const fn ",
        "struct ",
        "enum ",
        "trait ",
        "type ",
        "const ",
        "static ",
    ];
    if !DECLS.iter().any(|k| t.contains(k)) {
        return;
    }
    let sig_part = t.split('{').next().unwrap_or(t).trim();
    let mut entry = format!("{sign}{file}: {sig_part}");
    if entry.chars().count() > MAX_SIG_LEN {
        entry = entry.chars().take(MAX_SIG_LEN - 3).collect::<String>() + "...";
    }
    if seen.insert(entry.clone()) {
        out.push(entry);
    }
}

fn enforce_size_budget(brief: &mut DiffBrief) {
    while serde_json::to_vec(brief).map(|b| b.len()).unwrap_or(0) > MAX_DIFF_BRIEF_BYTES {
        brief.truncated = true;
        if !brief.pub_signature_changes.is_empty() {
            brief.pub_signature_changes.pop();
        } else if !brief.test_weakening_reasons.is_empty() {
            brief.test_weakening_reasons.pop();
        } else if !brief.budget_warnings.is_empty() {
            brief.budget_warnings.pop();
        } else if !brief.files.is_empty() {
            brief.files.pop();
        } else {
            break;
        }
    }
}
