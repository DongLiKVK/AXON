#![allow(dead_code)]
//! Deterministic, order-independent multi-worktree candidate assembly.
//!
//! Reads staged blob bytes from every writer branch via a temporary `GIT_INDEX_FILE`, rejects
//! conflicts, duplicates, missing worktrees, unsafe modes, incomplete branches, and base drift,
//! and synthesizes one real Git tree/commit/binary-diff containing all disjoint changes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use axon_core::sha256_hex;

use super::phase_candidate::{
    BranchCandidateArtifact, CandidateArtifact, TempIndexGuard, fingerprint_path,
    is_valid_commit_hex, is_within_allowed_owned, normalize_rel_path, push_unique,
    run_git_bytes, run_git_utf8, run_git_with_stdin,
};

/// Single writer branch descriptor passed into multi-worktree candidate assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterBranchInput {
    pub task_id: String,
    pub worktree_path: Option<PathBuf>,
    pub owned_files: Vec<String>,
    pub task_completed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BranchFileOp {
    Upsert { mode: String, bytes: Vec<u8> },
    Delete,
}

#[derive(Debug)]
struct InspectedBranch {
    artifact: BranchCandidateArtifact,
    canon_path: Option<PathBuf>,
    owned_norm: Vec<String>,
    ops: BTreeMap<String, BranchFileOp>,
}

fn push_all_unique(dst: &mut Vec<String>, items: &[String]) {
    for item in items { push_unique(dst, item); }
}

fn combine_fingerprints(branches: &[InspectedBranch]) -> String {
    let joined = branches.iter().map(|b| b.artifact.worktree_fingerprint.as_str()).collect::<Vec<_>>().join("\n");
    sha256_hex(joined.as_bytes())
}

fn blocked_artifact(expected: &str, global_reasons: &[String], branches: Vec<InspectedBranch>) -> CandidateArtifact {
    let mut reasons = Vec::new();
    push_all_unique(&mut reasons, global_reasons);
    for b in &branches { push_all_unique(&mut reasons, &b.artifact.rejection_reasons); }
    reasons.sort();
    let fp = combine_fingerprints(&branches);
    CandidateArtifact {
        base_head: expected.to_owned(), candidate_commit: None, candidate_tree: None,
        diff_sha256: None, diff_bytes: 0, changed_files: Vec::new(), worktree_fingerprint: fp,
        has_changes: false, acceptable_for_preaccept: false, rejection_reasons: reasons,
        assembly_mode: Some("blocked".into()), branches: branches.into_iter().map(|b| b.artifact).collect(),
    }
}

fn failed_branch(
    entry: &WriterBranchInput, base_head: &str, fp: String, owned_norm: Vec<String>, mut reasons: Vec<String>,
) -> InspectedBranch {
    if !entry.task_completed { push_unique(&mut reasons, "incomplete_branch_candidate"); }
    reasons.sort();
    InspectedBranch {
        artifact: BranchCandidateArtifact {
            task_id: entry.task_id.clone(), worktree_fingerprint: fp, base_head: base_head.to_owned(),
            candidate_commit: None, candidate_tree: None, diff_sha256: None, diff_bytes: 0,
            changed_files: Vec::new(), has_changes: false, acceptable_for_preaccept: false, rejection_reasons: reasons,
        },
        canon_path: None, owned_norm, ops: BTreeMap::new(),
    }
}

fn parse_raw_diff_ops(canon: &Path, idx: &Path, expected: &str) -> Result<BTreeMap<String, BranchFileOp>, String> {
    let raw = run_git_utf8(canon, Some(idx), false, &["diff", "--cached", "--raw", "--no-abbrev", "-z", "--no-renames", expected])?;
    let mut parts = raw.split('\0');
    let mut ops = BTreeMap::new();
    while let Some(meta) = parts.next() {
        if meta.is_empty() { continue; }
        let path_raw = parts.next().ok_or_else(|| "git_inspect_failed".to_string())?;
        let header = meta.strip_prefix(':').ok_or_else(|| "git_inspect_failed".to_string())?;
        let mut f = header.split_ascii_whitespace();
        let (Some(old_mode), Some(new_mode), Some(_), Some(new_oid), Some(status)) =
            (f.next(), f.next(), f.next(), f.next(), f.next()) else { return Err("git_inspect_failed".into()); };
        if matches!(old_mode, "120000" | "160000") || matches!(new_mode, "120000" | "160000") {
            return Err("unsafe_git_mode".into());
        }
        let path = path_raw.trim().replace('\\', "/");
        if path.is_empty() { return Err("git_inspect_failed".into()); }
        match status {
            "D" => { ops.insert(path, BranchFileOp::Delete); }
            "A" | "M" | "T" => {
                if !matches!(new_mode, "100644" | "100755") { return Err("unsafe_git_mode".into()); }
                if !is_valid_commit_hex(new_oid) { return Err("git_inspect_failed".into()); }
                let bytes = run_git_bytes(canon, None, false, &["cat-file", "blob", new_oid])?;
                ops.insert(path, BranchFileOp::Upsert { mode: new_mode.to_owned(), bytes });
            }
            _ => return Err("git_inspect_failed".into()),
        }
    }
    Ok(ops)
}

fn read_cached_tree_diff(canon: &Path, idx: &Path, expected: &str) -> (String, Vec<u8>) {
    let tree = run_git_utf8(canon, Some(idx), false, &["write-tree"])
        .map(|s| s.trim().to_ascii_lowercase()).unwrap_or_default();
    let diff = run_git_bytes(
        canon, Some(idx), false,
        &["diff", "--cached", "--binary", "--full-index", "--no-ext-diff", "--no-textconv", expected],
    ).unwrap_or_default();
    (tree, diff)
}

fn commit_cached_tree(canon: &Path, idx: &Path, tree: &str, expected: &str) -> Option<String> {
    if !is_valid_commit_hex(tree) { return None; }
    let out = run_git_utf8(
        canon, Some(idx), true,
        &["commit-tree", tree, "-p", expected, "-m", "axon candidate snapshot"],
    ).ok()?;
    let commit = out.trim().to_ascii_lowercase();
    is_valid_commit_hex(&commit).then_some(commit)
}

fn inspect_single_branch(
    entry: &WriterBranchInput, expected: &str, canon: PathBuf, fp: String, is_dup: bool,
) -> InspectedBranch {
    let owned_norm: Vec<String> = entry.owned_files.iter().map(|p| normalize_rel_path(p)).filter(|p| !p.is_empty()).collect();
    if is_dup { return failed_branch(entry, expected, fp, owned_norm, vec!["duplicate_writer_worktree".into()]); }
    let mut reasons = Vec::new();
    if !entry.task_completed { push_unique(&mut reasons, "incomplete_branch_candidate"); }
    if !is_valid_commit_hex(expected) { return failed_branch(entry, expected, fp, owned_norm, vec!["base_head_mismatch".into()]); }
    let Ok(head) = run_git_utf8(&canon, None, false, &["rev-parse", "--verify", "HEAD^{commit}"]) else {
        return failed_branch(entry, expected, fp, owned_norm, vec!["git_inspect_failed".into()]);
    };
    if head.trim().to_ascii_lowercase() != expected {
        return failed_branch(entry, expected, fp, owned_norm, vec!["base_head_mismatch".into()]);
    }
    let Ok(temp_idx) = TempIndexGuard::create(None) else {
        return failed_branch(entry, expected, fp, owned_norm, vec!["git_inspect_failed".into()]);
    };
    if run_git_bytes(&canon, Some(&temp_idx.path), false, &["read-tree", expected]).is_err()
        || run_git_bytes(&canon, Some(&temp_idx.path), false, &["add", "--all"]).is_err()
    {
        return failed_branch(entry, expected, fp, owned_norm, vec!["git_inspect_failed".into()]);
    }
    let ops = match parse_raw_diff_ops(&canon, &temp_idx.path, expected) {
        Ok(ops) => ops,
        Err(code) => return failed_branch(entry, expected, fp, owned_norm, vec![code]),
    };
    let (tree, diff_raw) = read_cached_tree_diff(&canon, &temp_idx.path, expected);
    let changed_files: Vec<String> = ops.keys().cloned().collect();
    let diff_bytes = diff_raw.len() as u64;
    let has_changes = !changed_files.is_empty() && diff_bytes > 0;
    let diff_sha256 = has_changes.then(|| sha256_hex(&diff_raw));
    let candidate_commit = if has_changes {
        if changed_files.iter().any(|f| !is_within_allowed_owned(f, &owned_norm)) {
            push_unique(&mut reasons, "out_of_bounds_file");
        }
        let c = commit_cached_tree(&canon, &temp_idx.path, &tree, expected);
        if c.is_none() { push_unique(&mut reasons, "git_inspect_failed"); }
        c
    } else {
        push_unique(&mut reasons, "empty_worktree");
        None
    };
    let candidate_tree = is_valid_commit_hex(&tree).then_some(tree);
    if candidate_tree.is_none() { push_unique(&mut reasons, "git_inspect_failed"); }
    reasons.sort();
    let acceptable = reasons.is_empty() && has_changes
        && candidate_tree.is_some() && candidate_commit.is_some() && diff_sha256.is_some();
    InspectedBranch {
        artifact: BranchCandidateArtifact {
            task_id: entry.task_id.clone(), worktree_fingerprint: fp, base_head: expected.to_owned(),
            candidate_commit, candidate_tree, diff_sha256, diff_bytes, changed_files,
            has_changes, acceptable_for_preaccept: acceptable, rejection_reasons: reasons,
        },
        canon_path: Some(canon), owned_norm, ops,
    }
}

fn has_cross_branch_path_conflict(branches: &[InspectedBranch]) -> bool {
    let entries: Vec<(String, usize)> = branches.iter().enumerate()
        .flat_map(|(i, b)| b.artifact.changed_files.iter().map(move |p| (normalize_rel_path(p), i)))
        .collect();
    for i in 0..entries.len() {
        for j in (i + 1)..entries.len() {
            if entries[i].1 == entries[j].1 { continue; }
            let (a, b) = (&entries[i].0, &entries[j].0);
            if a == b || b.strip_prefix(a.as_str()).is_some_and(|r| r.starts_with('/'))
                || a.strip_prefix(b.as_str()).is_some_and(|r| r.starts_with('/'))
            { return true; }
        }
    }
    false
}

fn apply_ops_to_index(canon: &Path, idx: &Path, ops: &BTreeMap<String, BranchFileOp>) -> Result<(), String> {
    for (path, op) in ops {
        match op {
            BranchFileOp::Delete => {
                run_git_bytes(canon, Some(idx), false, &["update-index", "--force-remove", "--", path])?;
            }
            BranchFileOp::Upsert { mode, bytes } => {
                let raw = run_git_with_stdin(canon, None, false, bytes, &["hash-object", "-w", "--stdin"])?;
                let oid = String::from_utf8(raw).map_err(|_| "git_invalid_utf8".to_string())?.trim().to_ascii_lowercase();
                if !is_valid_commit_hex(&oid) { return Err("git_inspect_failed".into()); }
                let info = format!("{mode},{oid},{path}");
                run_git_bytes(canon, Some(idx), false, &["update-index", "--add", "--cacheinfo", &info])?;
            }
        }
    }
    Ok(())
}

fn verify_assembled_commit(
    canon: &Path, commit: &str, assembled_files: &[String], diff_bytes: usize,
    merged_ops: &BTreeMap<String, BranchFileOp>, union_owned: &[String],
) -> bool {
    let expected_files: Vec<String> = merged_ops.keys().cloned().collect();
    if diff_bytes == 0 || assembled_files != expected_files.as_slice()
        || assembled_files.iter().any(|f| !is_within_allowed_owned(f, union_owned))
    { return false; }
    let Ok(ls_raw) = run_git_utf8(canon, None, false, &["ls-tree", "-r", "--name-only", "-z", commit]) else { return false; };
    let tree_files: BTreeSet<String> = ls_raw.split('\0').map(str::trim).filter(|s| !s.is_empty()).map(|s| s.replace('\\', "/")).collect();
    merged_ops.iter().all(|(p, op)| match op {
        BranchFileOp::Upsert { .. } => tree_files.contains(p),
        BranchFileOp::Delete => !tree_files.contains(p),
    })
}

fn synthesize_multi_branch(expected: &str, branches: Vec<InspectedBranch>) -> CandidateArtifact {
    let Some(canon) = branches[0].canon_path.clone() else {
        return blocked_artifact(expected, &["assembly_verification_failed".into()], branches);
    };
    let mut merged_ops: BTreeMap<String, BranchFileOp> = BTreeMap::new();
    let mut union_owned: Vec<String> = Vec::new();
    for b in &branches {
        push_all_unique(&mut union_owned, &b.owned_norm);
        for (path, op) in &b.ops { merged_ops.insert(path.clone(), op.clone()); }
    }
    let Ok(temp_idx) = TempIndexGuard::create(None) else {
        return blocked_artifact(expected, &["git_inspect_failed".into()], branches);
    };
    if run_git_bytes(&canon, Some(&temp_idx.path), false, &["read-tree", expected]).is_err()
        || apply_ops_to_index(&canon, &temp_idx.path, &merged_ops).is_err()
    {
        return blocked_artifact(expected, &["assembly_verification_failed".into()], branches);
    }
    let (tree, diff_raw) = read_cached_tree_diff(&canon, &temp_idx.path, expected);
    let names_raw = run_git_utf8(
        &canon, Some(&temp_idx.path), false,
        &["diff", "--cached", "--name-only", "-z", "--no-renames", expected],
    ).unwrap_or_default();
    let assembled_files: Vec<String> = names_raw.split('\0').map(str::trim).filter(|s| !s.is_empty())
        .map(|s| s.replace('\\', "/")).collect::<BTreeSet<_>>().into_iter().collect();
    let Some(commit) = commit_cached_tree(&canon, &temp_idx.path, &tree, expected) else {
        return blocked_artifact(expected, &["assembly_verification_failed".into()], branches);
    };
    if !is_valid_commit_hex(&tree)
        || !verify_assembled_commit(&canon, &commit, &assembled_files, diff_raw.len(), &merged_ops, &union_owned)
    {
        return blocked_artifact(expected, &["assembly_verification_failed".into()], branches);
    }
    let fp = combine_fingerprints(&branches);
    CandidateArtifact {
        base_head: expected.to_owned(), candidate_commit: Some(commit), candidate_tree: Some(tree),
        diff_sha256: Some(sha256_hex(&diff_raw)), diff_bytes: diff_raw.len() as u64,
        changed_files: assembled_files, worktree_fingerprint: fp, has_changes: true,
        acceptable_for_preaccept: true, rejection_reasons: Vec::new(),
        assembly_mode: Some("multi_worktree_assembled".into()),
        branches: branches.into_iter().map(|b| b.artifact).collect(),
    }
}

fn resolve_branch_paths(entries: &[WriterBranchInput]) -> (Vec<Result<(PathBuf, String), (String, &'static str)>>, BTreeMap<String, usize>) {
    let mut resolved = Vec::with_capacity(entries.len());
    let mut fp_counts = BTreeMap::new();
    for entry in entries {
        match entry.worktree_path.as_deref() {
            None => resolved.push(Err((sha256_hex(format!("missing:{}", entry.task_id).as_bytes()), "missing_worktree_path"))),
            Some(path) if !path.is_dir() => resolved.push(Err((fingerprint_path(path), "missing_worktree_path"))),
            Some(path) => match path.canonicalize() {
                Ok(canon) => {
                    let fp = fingerprint_path(&canon);
                    *fp_counts.entry(fp.clone()).or_insert(0) += 1;
                    resolved.push(Ok((canon, fp)));
                }
                Err(_) => resolved.push(Err((fingerprint_path(path), "git_inspect_failed"))),
            },
        }
    }
    (resolved, fp_counts)
}

/// Inspect and deterministically assemble one or more writer worktree candidates.
///
/// Returns `None` when `entries` is empty. When any branch fails validation, drifts from
/// `expected_base_head`, duplicates a worktree, or collides on a path, returns a blocked
/// `CandidateArtifact` with null commit/tree/diff and all branch summaries preserved.
pub fn assemble_worktree_candidates(
    expected_base_head: &str, live_session_head: Option<&str>, entries: &[WriterBranchInput],
) -> Option<CandidateArtifact> {
    if entries.is_empty() { return None; }
    let expected = expected_base_head.trim().to_ascii_lowercase();
    let mut global_reasons = Vec::new();
    if !is_valid_commit_hex(&expected) { push_unique(&mut global_reasons, "base_head_mismatch"); }
    if let Some(live) = live_session_head && live.trim().to_ascii_lowercase() != expected {
        push_unique(&mut global_reasons, "base_head_mismatch");
    }
    let (resolved, fp_counts) = resolve_branch_paths(entries);
    let mut branches = Vec::with_capacity(entries.len());
    for (entry, res) in entries.iter().zip(resolved) {
        match res {
            Ok((canon, fp)) => {
                let dup = fp_counts.get(&fp).copied().unwrap_or(0) > 1;
                if dup { push_unique(&mut global_reasons, "duplicate_writer_worktree"); }
                branches.push(inspect_single_branch(entry, &expected, canon, fp, dup));
            }
            Err((fp, reason)) => {
                let owned_norm = entry.owned_files.iter().map(|p| normalize_rel_path(p)).filter(|p| !p.is_empty()).collect();
                branches.push(failed_branch(entry, &expected, fp, owned_norm, vec![reason.into()]));
            }
        }
    }
    branches.sort_by(|a, b| a.artifact.worktree_fingerprint.cmp(&b.artifact.worktree_fingerprint).then_with(|| a.artifact.task_id.cmp(&b.artifact.task_id)));
    if has_cross_branch_path_conflict(&branches) { push_unique(&mut global_reasons, "candidate_path_conflict"); }
    if !global_reasons.is_empty() || branches.iter().any(|b| !b.artifact.acceptable_for_preaccept) {
        return Some(blocked_artifact(&expected, &global_reasons, branches));
    }
    if branches.len() == 1 {
        let b = branches.pop()?.artifact;
        return Some(CandidateArtifact {
            base_head: b.base_head.clone(), candidate_commit: b.candidate_commit.clone(),
            candidate_tree: b.candidate_tree.clone(), diff_sha256: b.diff_sha256.clone(),
            diff_bytes: b.diff_bytes, changed_files: b.changed_files.clone(),
            worktree_fingerprint: b.worktree_fingerprint.clone(), has_changes: b.has_changes,
            acceptable_for_preaccept: b.acceptable_for_preaccept, rejection_reasons: b.rejection_reasons.clone(),
            assembly_mode: Some("single_worktree".into()), branches: vec![b],
        });
    }
    Some(synthesize_multi_branch(&expected, branches))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::process::{Command, Stdio};

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git").current_dir(dir).args(args)
            .env("GIT_AUTHOR_NAME", "test").env("GIT_AUTHOR_EMAIL", "test@local")
            .env("GIT_COMMITTER_NAME", "test").env("GIT_COMMITTER_EMAIL", "test@local")
            .stdin(Stdio::null()).output().expect("git");
        assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8(out.stdout).expect("utf8")
    }

    fn init_repo_with_two_worktrees() -> (tempfile::TempDir, String, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        git(dir.path(), &["init"]);
        fs::write(dir.path().join("a.rs"), "pub fn a() -> i32 { 1 }\n").expect("a");
        fs::write(dir.path().join("b.rs"), "pub fn b() -> i32 { 1 }\n").expect("b");
        git(dir.path(), &["add", "."]);
        git(dir.path(), &["commit", "-m", "base"]);
        let head = git(dir.path(), &["rev-parse", "--verify", "HEAD^{commit}"]).trim().to_owned();
        let (wt_a, wt_b) = (dir.path().join(".wt_a"), dir.path().join(".wt_b"));
        git(dir.path(), &["worktree", "add", "--detach", wt_a.to_str().unwrap(), &head]);
        git(dir.path(), &["worktree", "add", "--detach", wt_b.to_str().unwrap(), &head]);
        (dir, head, wt_a, wt_b)
    }

    fn branch_in(id: &str, wt: &Path, owned: &str, completed: bool) -> WriterBranchInput {
        WriterBranchInput { task_id: id.into(), worktree_path: Some(wt.to_path_buf()), owned_files: vec![owned.into()], task_completed: completed }
    }

    #[test]
    fn single_branch_and_order_independent_multi_assembly() {
        let (dir, head, wt_a, wt_b) = init_repo_with_two_worktrees();
        fs::write(wt_a.join("a.rs"), "pub fn a() -> i32 { 10 }\n").expect("edit a");
        fs::write(wt_b.join("b.rs"), "pub fn b() -> i32 { 20 }\n").expect("edit b");
        let (a, b) = (branch_in("ta", &wt_a, "a.rs", true), branch_in("tb", &wt_b, "b.rs", true));
        let single = assemble_worktree_candidates(&head, Some(&head), std::slice::from_ref(&a)).unwrap();
        assert_eq!(single.assembly_mode.as_deref(), Some("single_worktree"));
        assert!(single.acceptable_for_preaccept && single.branches.len() == 1);
        let ab = assemble_worktree_candidates(&head, Some(&head), &[a.clone(), b.clone()]).unwrap();
        let ba = assemble_worktree_candidates(&head, Some(&head), &[b, a]).unwrap();
        assert_eq!(ab.assembly_mode.as_deref(), Some("multi_worktree_assembled"));
        assert!(ab.acceptable_for_preaccept && ba.acceptable_for_preaccept);
        assert_eq!((&ab.candidate_commit, &ab.candidate_tree, &ab.diff_sha256, &ab.worktree_fingerprint),
            (&ba.candidate_commit, &ba.candidate_tree, &ba.diff_sha256, &ba.worktree_fingerprint));
        assert_eq!(ab.changed_files, vec!["a.rs", "b.rs"]);
        let c = ab.candidate_commit.as_deref().unwrap();
        assert!(git(dir.path(), &["show", &format!("{c}:a.rs")]).contains("10"));
        assert!(git(dir.path(), &["show", &format!("{c}:b.rs")]).contains("20"));
    }

    #[test]
    fn blocks_path_conflict_and_duplicate_worktree() {
        let (_dir, head, wt_a, wt_b) = init_repo_with_two_worktrees();
        fs::write(wt_a.join("a.rs"), "pub fn a() -> i32 { 2 }\n").expect("a1");
        fs::write(wt_b.join("a.rs"), "pub fn a() -> i32 { 3 }\n").expect("a2");
        let conflict = assemble_worktree_candidates(&head, Some(&head), &[branch_in("ta", &wt_a, "a.rs", true), branch_in("tb", &wt_b, "a.rs", true)]).unwrap();
        assert!(!conflict.acceptable_for_preaccept && conflict.candidate_commit.is_none());
        assert_eq!(conflict.assembly_mode.as_deref(), Some("blocked"));
        assert!(conflict.rejection_reasons.contains(&"candidate_path_conflict".to_string()));
        let dup = assemble_worktree_candidates(&head, Some(&head), &[branch_in("ta", &wt_a, "a.rs", true), branch_in("tb", &wt_a, "a.rs", true)]).unwrap();
        assert!(!dup.acceptable_for_preaccept && dup.candidate_commit.is_none());
        assert!(dup.rejection_reasons.contains(&"duplicate_writer_worktree".to_string()));
    }

    #[test]
    fn blocks_incomplete_branch_missing_path_and_base_drift() {
        let (_dir, head, wt_a, wt_b) = init_repo_with_two_worktrees();
        fs::write(wt_a.join("a.rs"), "pub fn a() -> i32 { 5 }\n").expect("a");
        fs::write(wt_b.join("b.rs"), "pub fn b() -> i32 { 6 }\n").expect("b");
        let inc = assemble_worktree_candidates(&head, Some(&head), &[branch_in("ta", &wt_a, "a.rs", true), branch_in("tb", &wt_b, "b.rs", false)]).unwrap();
        assert!(!inc.acceptable_for_preaccept && inc.rejection_reasons.contains(&"incomplete_branch_candidate".to_string()));
        let missing = WriterBranchInput { task_id: "tm".into(), worktree_path: None, owned_files: vec!["b.rs".into()], task_completed: true };
        let mr = assemble_worktree_candidates(&head, Some(&head), &[branch_in("ta", &wt_a, "a.rs", true), missing]).unwrap();
        assert!(!mr.acceptable_for_preaccept && mr.rejection_reasons.contains(&"missing_worktree_path".to_string()));
        let drifted = assemble_worktree_candidates(&head, Some(&"0".repeat(40)), &[branch_in("ta", &wt_a, "a.rs", true)]).unwrap();
        assert!(!drifted.acceptable_for_preaccept && drifted.rejection_reasons.contains(&"base_head_mismatch".to_string()));
    }
}
