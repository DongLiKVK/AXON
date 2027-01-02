//! Wave 3 `att_02` closure tests for deterministic multi-worktree candidate assembly.
//!
//! Proves single-branch, AB == BA, 3-branch ABC == CAB, blank-worktree git-apply replay,
//! conflict/duplicate/drift/incomplete blocking, non-ASCII/deletion/100755 handling,
//! and real `axon mcp --native-writer` subprocess end-to-end assembly + reconciliation.

mod harness {
    #[path = "../../src/harness/phase_candidate.rs"]
    pub mod phase_candidate;
    #[path = "../../src/harness/phase_candidate_assemble.rs"]
    pub mod phase_candidate_assemble;
    #[path = "../../src/harness/phase_projection.rs"]
    pub mod phase_projection;
}

use std::collections::VecDeque;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use axon_core::sha256_hex;
use harness::phase_candidate::{
    CandidateArtifact, build_runtime_test_evidence, evaluate_phase_acceptability,
};
use harness::phase_candidate_assemble::{WriterBranchInput, assemble_worktree_candidates};
use harness::phase_projection::{ProjectionInput, ProjectionState, build_synoe_projection};
use serde_json::{Value, json};
use tempfile::TempDir;

const TIMEOUT: Duration = Duration::from_secs(15);

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "QA")
        .env("GIT_AUTHOR_EMAIL", "qa@local")
        .env("GIT_COMMITTER_NAME", "QA")
        .env("GIT_COMMITTER_EMAIL", "qa@local")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("git run");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("utf8").trim().to_owned()
}

fn run_git_bytes(dir: &Path, args: &[&str]) -> Vec<u8> {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("git bytes");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

fn apply_patch_to_blank_worktree(
    repo: &Path,
    base_head: &str,
    candidate_commit: &str,
    expected_sha256: &str,
) -> (TempDir, PathBuf) {
    let diff = run_git_bytes(
        repo,
        &[
            "diff",
            "--binary",
            "--full-index",
            "--no-ext-diff",
            "--no-textconv",
            base_head,
            candidate_commit,
        ],
    );
    assert_eq!(sha256_hex(&diff), expected_sha256, "exported diff sha256 mismatch");
    let parent = TempDir::new().expect("blank wt parent");
    let wt = parent.path().join("blank-replay");
    run_git(repo, &["worktree", "add", "--detach", wt.to_str().unwrap(), base_head]);
    let patch_path = parent.path().join("candidate.patch");
    fs::write(&patch_path, &diff).unwrap();
    run_git(&wt, &["apply", "--index", patch_path.to_str().unwrap()]);
    (parent, wt)
}

fn ls_tree_files(repo: &Path, commit: &str) -> Vec<String> {
    let raw = run_git(repo, &["ls-tree", "-r", "--name-only", "-z", commit]);
    raw.split('\0')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.replace('\\', "/"))
        .collect()
}

struct MultiWtFixture {
    repo: TempDir,
    wt_root: TempDir,
    head: String,
    wts: Vec<PathBuf>,
}

impl MultiWtFixture {
    fn new(count: usize) -> Self {
        let repo = TempDir::new().expect("repo");
        run_git(repo.path(), &["init", "-b", "main"]);
        run_git(repo.path(), &["config", "core.autocrlf", "false"]);
        fs::write(repo.path().join("base.txt"), "base\n").unwrap();
        fs::write(repo.path().join("a.txt"), "a0\n").unwrap();
        fs::write(repo.path().join("b.txt"), "b0\n").unwrap();
        fs::write(repo.path().join("c.txt"), "c0\n").unwrap();
        fs::write(repo.path().join("shared.txt"), "s0\n").unwrap();
        fs::write(repo.path().join("delete_me.txt"), "bye\n").unwrap();
        fs::write(repo.path().join("run.sh"), "#!/bin/sh\necho v0\n").unwrap();
        run_git(repo.path(), &["add", "."]);
        run_git(repo.path(), &["update-index", "--chmod=+x", "run.sh"]);
        run_git(repo.path(), &["commit", "-m", "base"]);
        let head = run_git(repo.path(), &["rev-parse", "HEAD"]);
        let wt_root = TempDir::new().expect("wt_root");
        let mut wts = Vec::with_capacity(count);
        for i in 0..count {
            let p = wt_root.path().join(format!("wt-{i}"));
            run_git(repo.path(), &["worktree", "add", "--detach", p.to_str().unwrap(), &head]);
            wts.push(p);
        }
        Self { repo, wt_root, head, wts }
    }

    fn branch(&self, idx: usize, task_id: &str, owned: &[&str], completed: bool) -> WriterBranchInput {
        WriterBranchInput {
            task_id: task_id.into(),
            worktree_path: Some(self.wts[idx].clone()),
            owned_files: owned.iter().map(|s| (*s).to_owned()).collect(),
            task_completed: completed,
        }
    }
}

impl Drop for MultiWtFixture {
    fn drop(&mut self) {
        let _ = &self.wt_root;
        for wt in &self.wts {
            let _ = Command::new("git")
                .current_dir(self.repo.path())
                .args(["worktree", "remove", "--force", wt.to_str().unwrap_or("")])
                .output();
        }
    }
}

fn project_candidate(head: &str, cand: &CandidateArtifact, tasks: Value) -> (Value, Value) {
    let report = json!({
        "status": "completed",
        "usageComplete": true,
        "tasks": tasks,
    });
    let (_ok, reasons) = evaluate_phase_acceptability(&report, Some(cand));
    let ev = build_runtime_test_evidence(&report, Some(cand), &reasons);
    let proj = build_synoe_projection(ProjectionInput {
        project: Some("demo"),
        goal_id: Some("goal_mwt"),
        run_id: Some("run_mwt01"),
        attempt_id: Some("att-2"),
        epoch: Some(1),
        baseline_commit: Some(head),
        root_fingerprint: &"f".repeat(64),
        phase_id: Some("phase-mwt"),
        idempotency_key: Some("idem:mwt"),
        request_sha256: &"1".repeat(64),
        execution_path: "direct_return",
        job_id: None,
        state: ProjectionState::CompletedUnverified,
        acceptance_state: "completed_unverified",
        observation_degraded: false,
        execution_source: Some("fixture"),
        report: Some(&report),
        candidate: Some(cand),
        test_evidence: Some(&ev),
    });
    (proj, serde_json::to_value(ev).unwrap())
}

struct OpenAiStub {
    port: u16,
    done: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl OpenAiStub {
    fn start(replies: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().unwrap().port();
        let done = Arc::new(AtomicBool::new(false));
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let dn = Arc::clone(&done);
        let handle = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(45);
            while !dn.load(Ordering::Relaxed) && Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let (mut len, mut line) = (0usize, String::new());
                        if reader.read_line(&mut line).unwrap_or(0) == 0 { continue; }
                        loop {
                            line.clear();
                            if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" || line == "\n" { break; }
                            if let Some((k, v)) = line.split_once(':') && k.trim().eq_ignore_ascii_case("content-length") {
                                len = v.trim().parse().unwrap_or(0);
                            }
                        }
                        let mut buf = vec![0u8; len];
                        let _ = reader.read_exact(&mut buf);
                        if let Some(val) = queue.lock().unwrap().pop_front() {
                            let text = val.to_string();
                            let _ = write!(
                                stream,
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                text.len(), text
                            );
                            let _ = stream.flush();
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(10)),
                    Err(_) => break,
                }
            }
        });
        Self { port, done, handle: Some(handle) }
    }
}

impl Drop for OpenAiStub {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn chat_ok(model: &str, content: &str) -> Value {
    json!({
        "model": model,
        "choices": [{ "finish_reason": "stop", "message": { "role": "assistant", "content": content } }],
        "usage": { "prompt_tokens": 25, "completion_tokens": 15, "total_tokens": 40 }
    })
}

struct McpClient {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<String>,
    next_id: usize,
}

impl McpClient {
    fn spawn(args: &[String]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_axon"))
            .arg("mcp")
            .args(args)
            .env_remove("AXON_MCP_TOKEN")
            .env_remove("AXON_WORKER")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn axon mcp");
        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let (mut r, mut buf) = (BufReader::new(stdout), String::new());
            while r.read_line(&mut buf).unwrap_or(0) > 0 && tx.send(std::mem::take(&mut buf)).is_ok() {}
        });
        let init = json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": { "name": "mwt", "version": "1" } }
        });
        writeln!(stdin, "{init}").unwrap();
        stdin.flush().unwrap();
        let _ = rx.recv_timeout(TIMEOUT).expect("init reply");
        Self { child, stdin: Some(stdin), rx, next_id: 2 }
    }

    fn call_json(&mut self, name: &str, args: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": { "name": name, "arguments": args } });
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(stdin, "{req}").unwrap();
        stdin.flush().unwrap();
        let rpc: Value = serde_json::from_str(&self.rx.recv_timeout(TIMEOUT).expect("reply")).unwrap();
        assert_eq!(rpc["result"]["isError"], false, "tool error: {rpc}");
        serde_json::from_str(rpc["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn single_branch_a_and_b_assembly_and_git_verification() {
    let fix = MultiWtFixture::new(2);
    fs::write(fix.wts[0].join("a.txt"), "a1\n").unwrap();
    fs::write(fix.wts[1].join("b.txt"), "b1\n").unwrap();

    for (idx, tid, file, body) in [(0, "wa", "a.txt", "a1\n"), (1, "wb", "b.txt", "b1\n")] {
        let entry = fix.branch(idx, tid, &[file], true);
        let cand = assemble_worktree_candidates(&fix.head, Some(&fix.head), &[entry]).unwrap();
        assert_eq!(cand.assembly_mode.as_deref(), Some("single_worktree"));
        assert!(cand.acceptable_for_preaccept);
        assert_eq!(cand.changed_files, vec![file]);
        assert_eq!(cand.diff_sha256.as_deref().map(str::len), Some(64));
        assert_eq!(cand.branches.len(), 1);
        let commit = cand.candidate_commit.as_deref().unwrap();
        assert!(ls_tree_files(fix.repo.path(), commit).contains(&file.to_owned()));
        assert_eq!(run_git(fix.repo.path(), &["show", &format!("{commit}:{file}")]), body.trim());
    }
}

#[test]
fn ab_vs_ba_order_independent_assembly_and_blank_worktree_replay() {
    let fix = MultiWtFixture::new(2);
    let main_idx_before = fs::read(fix.repo.path().join(".git").join("index")).unwrap();
    fs::write(fix.wts[0].join("a.txt"), "alpha-from-A\n").unwrap();
    fs::write(fix.wts[1].join("b.txt"), "beta-from-B\n").unwrap();
    let wt0_idx_path = run_git(&fix.wts[0], &["rev-parse", "--git-path", "index"]);
    let wt0_idx_before = fs::read(fix.wts[0].join(&wt0_idx_path)).unwrap();

    let a = fix.branch(0, "wa", &["a.txt"], true);
    let b = fix.branch(1, "wb", &["b.txt"], true);
    let ab = assemble_worktree_candidates(&fix.head, Some(&fix.head), &[a.clone(), b.clone()]).unwrap();
    let ba = assemble_worktree_candidates(&fix.head, Some(&fix.head), &[b, a]).unwrap();

    assert_eq!(ab.assembly_mode.as_deref(), Some("multi_worktree_assembled"));
    assert_eq!(ba.assembly_mode.as_deref(), Some("multi_worktree_assembled"));
    assert!(ab.acceptable_for_preaccept && ba.acceptable_for_preaccept);
    assert_eq!(ab.candidate_commit, ba.candidate_commit);
    assert_eq!(ab.candidate_tree, ba.candidate_tree);
    assert_eq!(ab.diff_sha256, ba.diff_sha256);
    assert_eq!(ab.diff_bytes, ba.diff_bytes);
    assert_eq!(ab.changed_files, vec!["a.txt", "b.txt"]);
    assert_eq!(ba.changed_files, vec!["a.txt", "b.txt"]);
    assert_eq!(ab.worktree_fingerprint, ba.worktree_fingerprint);
    println!(
        "AB_EQ_BA_DIRECT commit={} tree={} diff_sha256={} diff_bytes={}",
        ab.candidate_commit.as_deref().unwrap(),
        ab.candidate_tree.as_deref().unwrap(),
        ab.diff_sha256.as_deref().unwrap(),
        ab.diff_bytes
    );

    let commit = ab.candidate_commit.as_deref().unwrap();
    let tree_files = ls_tree_files(fix.repo.path(), commit);
    assert!(tree_files.contains(&"a.txt".to_owned()) && tree_files.contains(&"b.txt".to_owned()));

    let (_guard, replay_wt) = apply_patch_to_blank_worktree(
        fix.repo.path(),
        &fix.head,
        commit,
        ab.diff_sha256.as_deref().unwrap(),
    );
    assert_eq!(fs::read_to_string(replay_wt.join("a.txt")).unwrap(), "alpha-from-A\n");
    assert_eq!(fs::read_to_string(replay_wt.join("b.txt")).unwrap(), "beta-from-B\n");
    let _ = Command::new("git")
        .current_dir(fix.repo.path())
        .args(["worktree", "remove", "--force", replay_wt.to_str().unwrap()])
        .output();

    assert_eq!(main_idx_before, fs::read(fix.repo.path().join(".git").join("index")).unwrap());
    assert_eq!(wt0_idx_before, fs::read(fix.wts[0].join(&wt0_idx_path)).unwrap());
    assert!(run_git(fix.repo.path(), &["status", "--porcelain"]).is_empty());
}

#[test]
fn three_branch_abc_vs_cab_order_independent_and_patch_replay() {
    let fix = MultiWtFixture::new(3);
    fs::write(fix.wts[0].join("a.txt"), "A-three\n").unwrap();
    fs::write(fix.wts[1].join("b.txt"), "B-three\n").unwrap();
    fs::write(fix.wts[2].join("c.txt"), "C-three\n").unwrap();

    let a = fix.branch(0, "wa", &["a.txt"], true);
    let b = fix.branch(1, "wb", &["b.txt"], true);
    let c = fix.branch(2, "wc", &["c.txt"], true);
    let abc = assemble_worktree_candidates(&fix.head, Some(&fix.head), &[a.clone(), b.clone(), c.clone()]).unwrap();
    let cab = assemble_worktree_candidates(&fix.head, Some(&fix.head), &[c, a, b]).unwrap();

    assert!(abc.acceptable_for_preaccept && cab.acceptable_for_preaccept);
    assert_eq!(abc.assembly_mode.as_deref(), Some("multi_worktree_assembled"));
    assert_eq!(abc.candidate_commit, cab.candidate_commit);
    assert_eq!(abc.candidate_tree, cab.candidate_tree);
    assert_eq!(abc.diff_sha256, cab.diff_sha256);
    assert_eq!(abc.diff_bytes, cab.diff_bytes);
    assert_eq!(abc.changed_files, vec!["a.txt", "b.txt", "c.txt"]);
    assert_eq!(abc.branches.len(), 3);

    let commit = abc.candidate_commit.as_deref().unwrap();
    let files = ls_tree_files(fix.repo.path(), commit);
    for f in ["a.txt", "b.txt", "c.txt"] {
        assert!(files.contains(&f.to_owned()), "missing {f} in ls-tree");
    }
    let (_guard, replay_wt) = apply_patch_to_blank_worktree(
        fix.repo.path(),
        &fix.head,
        commit,
        abc.diff_sha256.as_deref().unwrap(),
    );
    assert_eq!(fs::read_to_string(replay_wt.join("a.txt")).unwrap(), "A-three\n");
    assert_eq!(fs::read_to_string(replay_wt.join("b.txt")).unwrap(), "B-three\n");
    assert_eq!(fs::read_to_string(replay_wt.join("c.txt")).unwrap(), "C-three\n");
    let _ = Command::new("git")
        .current_dir(fix.repo.path())
        .args(["worktree", "remove", "--force", replay_wt.to_str().unwrap()])
        .output();
}

#[test]
fn duplicate_worktree_exact_and_path_variant_blocked_in_projection() {
    let fix = MultiWtFixture::new(1);
    fs::write(fix.wts[0].join("a.txt"), "dup\n").unwrap();
    let exact_a = fix.branch(0, "w1", &["a.txt"], true);
    let exact_b = fix.branch(0, "w2", &["a.txt"], true);

    let alt_path = if cfg!(windows) {
        PathBuf::from(fix.wts[0].to_string_lossy().replace('\\', "/").to_ascii_lowercase())
    } else {
        fix.wts[0].join(".")
    };
    let variant_b = WriterBranchInput {
        task_id: "w2".into(),
        worktree_path: Some(alt_path),
        owned_files: vec!["a.txt".into()],
        task_completed: true,
    };

    for pair in [[exact_a.clone(), exact_b], [exact_a, variant_b]] {
        let cand = assemble_worktree_candidates(&fix.head, Some(&fix.head), &pair).unwrap();
        assert_eq!(cand.assembly_mode.as_deref(), Some("blocked"));
        assert!(!cand.acceptable_for_preaccept);
        assert!(cand.candidate_commit.is_none() && cand.candidate_tree.is_none() && cand.diff_sha256.is_none());
        assert!(cand.rejection_reasons.contains(&"duplicate_writer_worktree".to_string()));
        assert_eq!(cand.branches.len(), 2);

        let (proj, ev) = project_candidate(
            &fix.head,
            &cand,
            json!([
                { "taskId": "w1", "role": "writer", "status": "completed", "ownedFiles": ["a.txt"], "receipt": { "changedFiles": ["a.txt"] } },
                { "taskId": "w2", "role": "writer", "status": "completed", "ownedFiles": ["a.txt"], "receipt": { "changedFiles": ["a.txt"] } }
            ]),
        );
        assert_eq!(proj["acceptableForPreaccept"], false);
        assert_eq!(proj["candidateBound"], false);
        let w_ev = ev["items"].as_array().unwrap().iter().find(|i| i["name"] == "writer_scope_and_candidate").unwrap();
        assert_eq!(w_ev["status"], "failed");
    }
}

#[test]
fn cross_branch_path_conflicts_exact_case_and_prefix_blocked() {
    // 1. Exact duplicate path `shared.txt`
    let fix1 = MultiWtFixture::new(2);
    fs::write(fix1.wts[0].join("shared.txt"), "one\n").unwrap();
    fs::write(fix1.wts[1].join("shared.txt"), "two\n").unwrap();
    let c1 = assemble_worktree_candidates(
        &fix1.head,
        Some(&fix1.head),
        &[fix1.branch(0, "w1", &["shared.txt"], true), fix1.branch(1, "w2", &["shared.txt"], true)],
    )
    .unwrap();

    // 2. Case-insensitive collision `Foo.txt` vs `foo.txt`
    let fix2 = MultiWtFixture::new(2);
    fs::write(fix2.wts[0].join("Foo.txt"), "upper\n").unwrap();
    fs::write(fix2.wts[1].join("foo.txt"), "lower\n").unwrap();
    let c2 = assemble_worktree_candidates(
        &fix2.head,
        Some(&fix2.head),
        &[fix2.branch(0, "w1", &["Foo.txt"], true), fix2.branch(1, "w2", &["foo.txt"], true)],
    )
    .unwrap();

    // 3. File vs directory prefix collision `dir` vs `dir/file.txt`
    let fix3 = MultiWtFixture::new(2);
    fs::write(fix3.wts[0].join("dir"), "file-at-dir\n").unwrap();
    fs::create_dir_all(fix3.wts[1].join("dir")).unwrap();
    fs::write(fix3.wts[1].join("dir/file.txt"), "nested\n").unwrap();
    let c3 = assemble_worktree_candidates(
        &fix3.head,
        Some(&fix3.head),
        &[fix3.branch(0, "w1", &["dir"], true), fix3.branch(1, "w2", &["dir/file.txt"], true)],
    )
    .unwrap();

    for (label, head, cand) in [
        ("exact", &fix1.head, c1),
        ("case", &fix2.head, c2),
        ("prefix", &fix3.head, c3),
    ] {
        assert_eq!(cand.assembly_mode.as_deref(), Some("blocked"), "{label}: {cand:?}");
        assert!(!cand.acceptable_for_preaccept, "{label}");
        assert!(cand.candidate_commit.is_none() && cand.candidate_tree.is_none() && cand.diff_sha256.is_none());
        assert!(cand.rejection_reasons.contains(&"candidate_path_conflict".to_string()), "{label}: {:?}", cand.rejection_reasons);
        assert_eq!(cand.branches.len(), 2, "{label} must retain all branches");
        let (proj, _) = project_candidate(head, &cand, json!([{ "taskId": "w1", "role": "writer", "status": "completed", "ownedFiles": ["a.txt"], "receipt": { "changedFiles": ["a.txt"] } }]));
        assert_eq!(proj["acceptableForPreaccept"], false, "{label}");
        assert_eq!(proj["candidateBound"], false, "{label}");
    }
}

#[test]
fn baseline_drift_branch_head_and_live_session_head_blocked() {
    let fix = MultiWtFixture::new(2);
    fs::write(fix.wts[0].join("a.txt"), "a-ok\n").unwrap();
    fs::write(fix.wts[1].join("b.txt"), "b-drifted-commit\n").unwrap();
    run_git(&fix.wts[1], &["add", "b.txt"]);
    run_git(&fix.wts[1], &["commit", "-m", "branch drift"]);
    let drifted_head = run_git(&fix.wts[1], &["rev-parse", "HEAD"]);
    fs::write(fix.wts[1].join("b.txt"), "b-after-drift\n").unwrap();

    // Branch B HEAD drifted from base.
    let branch_drift = assemble_worktree_candidates(
        &fix.head,
        Some(&fix.head),
        &[fix.branch(0, "wa", &["a.txt"], true), fix.branch(1, "wb", &["b.txt"], true)],
    )
    .unwrap();
    assert_eq!(branch_drift.assembly_mode.as_deref(), Some("blocked"));
    assert!(branch_drift.candidate_commit.is_none());
    assert!(branch_drift.rejection_reasons.contains(&"base_head_mismatch".to_string()));
    let (proj1, _) = project_candidate(&fix.head, &branch_drift, json!([{ "taskId": "wa", "role": "writer", "status": "completed", "ownedFiles": ["a.txt"], "receipt": { "changedFiles": ["a.txt"] } }]));
    assert_eq!(proj1["acceptableForPreaccept"], false);
    assert_eq!(proj1["candidateBound"], false);

    // Live session HEAD drifted even while branch A itself is still on base.
    let live_drift = assemble_worktree_candidates(
        &fix.head,
        Some(&drifted_head),
        &[fix.branch(0, "wa", &["a.txt"], true)],
    )
    .unwrap();
    assert_eq!(live_drift.assembly_mode.as_deref(), Some("blocked"));
    assert!(live_drift.candidate_commit.is_none());
    assert!(live_drift.rejection_reasons.contains(&"base_head_mismatch".to_string()));
    let (proj2, _) = project_candidate(&fix.head, &live_drift, json!([{ "taskId": "wa", "role": "writer", "status": "completed", "ownedFiles": ["a.txt"], "receipt": { "changedFiles": ["a.txt"] } }]));
    assert_eq!(proj2["acceptableForPreaccept"], false);
    assert_eq!(proj2["candidateBound"], false);
}

#[test]
fn incomplete_branches_missing_empty_oob_and_failed_status_blocked() {
    let fix = MultiWtFixture::new(3);
    fs::write(fix.wts[0].join("a.txt"), "valid-a\n").unwrap();
    // wts[1] stays empty; wts[2] edits out-of-bounds `c.txt` when only `b.txt` is owned.
    fs::write(fix.wts[2].join("c.txt"), "oob-edit\n").unwrap();

    let valid_a = fix.branch(0, "wa", &["a.txt"], true);
    let cases: [(&str, WriterBranchInput, &str); 4] = [
        (
            "missing_wt",
            WriterBranchInput { task_id: "wb".into(), worktree_path: None, owned_files: vec!["b.txt".into()], task_completed: true },
            "missing_worktree_path",
        ),
        ("empty_wt", fix.branch(1, "wb", &["b.txt"], true), "empty_worktree"),
        ("oob_file", fix.branch(2, "wb", &["b.txt"], true), "out_of_bounds_file"),
        ("failed_task", fix.branch(0, "wb", &["a.txt"], false), "incomplete_branch_candidate"),
    ];
    for (label, bad_b, expected_reason) in cases {
        let pair = if label == "failed_task" {
            let fix2 = MultiWtFixture::new(2);
            fs::write(fix2.wts[0].join("a.txt"), "ok-a\n").unwrap();
            fs::write(fix2.wts[1].join("b.txt"), "failed-b\n").unwrap();
            let cand = assemble_worktree_candidates(
                &fix2.head,
                Some(&fix2.head),
                &[fix2.branch(0, "wa", &["a.txt"], true), fix2.branch(1, "wb", &["b.txt"], false)],
            )
            .unwrap();
            assert_eq!(cand.assembly_mode.as_deref(), Some("blocked"), "{label}");
            assert!(cand.candidate_commit.is_none(), "{label}");
            assert!(cand.rejection_reasons.contains(&expected_reason.to_string()), "{label}: {:?}", cand.rejection_reasons);
            assert_eq!(cand.branches.len(), 2);
            let (proj, _) = project_candidate(&fix2.head, &cand, json!([{ "taskId": "wa", "role": "writer", "status": "completed", "ownedFiles": ["a.txt"], "receipt": { "changedFiles": ["a.txt"] } }]));
            assert_eq!(proj["acceptableForPreaccept"], false);
            assert_eq!(proj["candidateBound"], false);
            continue;
        } else {
            [valid_a.clone(), bad_b]
        };
        let cand = assemble_worktree_candidates(&fix.head, Some(&fix.head), &pair).unwrap();
        assert_eq!(cand.assembly_mode.as_deref(), Some("blocked"), "{label}");
        assert!(!cand.acceptable_for_preaccept && cand.candidate_commit.is_none(), "{label}");
        assert!(cand.rejection_reasons.contains(&expected_reason.to_string()), "{label}: {:?}", cand.rejection_reasons);
        assert_eq!(cand.branches.len(), 2, "{label} must keep both branch summaries");
        let (proj, _) = project_candidate(&fix.head, &cand, json!([{ "taskId": "wa", "role": "writer", "status": "completed", "ownedFiles": ["a.txt"], "receipt": { "changedFiles": ["a.txt"] } }]));
        assert_eq!(proj["acceptableForPreaccept"], false, "{label}");
        assert_eq!(proj["candidateBound"], false, "{label}");
    }
}

#[test]
fn edge_cases_non_ascii_deletion_and_executable_mode() {
    let fix = MultiWtFixture::new(3);
    let non_ascii = "文档_notes.txt";
    fs::write(fix.wts[0].join(non_ascii), "utf8-content\n").unwrap();
    fs::remove_file(fix.wts[1].join("delete_me.txt")).unwrap();
    fs::write(fix.wts[2].join("run.sh"), "#!/bin/sh\necho v1\n").unwrap();

    let entries = [
        fix.branch(0, "w_utf8", &[non_ascii], true),
        fix.branch(1, "w_del", &["delete_me.txt"], true),
        fix.branch(2, "w_exec", &["run.sh"], true),
    ];
    let cand = assemble_worktree_candidates(&fix.head, Some(&fix.head), &entries).unwrap();
    assert_eq!(cand.assembly_mode.as_deref(), Some("multi_worktree_assembled"), "{cand:?}");
    assert!(cand.acceptable_for_preaccept, "{cand:?}");
    let commit = cand.candidate_commit.as_deref().unwrap();
    let files = ls_tree_files(fix.repo.path(), commit);
    assert!(files.contains(&non_ascii.to_owned()), "missing non-ASCII file: {files:?}");
    assert!(!files.contains(&"delete_me.txt".to_owned()), "deleted file still in tree: {files:?}");
    let mode_line = run_git(fix.repo.path(), &["ls-tree", commit, "--", "run.sh"]);
    assert!(mode_line.starts_with("100755 "), "expected 100755 mode on run.sh, got: {mode_line}");

    let (_guard, replay_wt) = apply_patch_to_blank_worktree(
        fix.repo.path(),
        &fix.head,
        commit,
        cand.diff_sha256.as_deref().unwrap(),
    );
    assert_eq!(fs::read_to_string(replay_wt.join(non_ascii)).unwrap(), "utf8-content\n");
    assert!(!replay_wt.join("delete_me.txt").exists());
    assert_eq!(fs::read_to_string(replay_wt.join("run.sh")).unwrap(), "#!/bin/sh\necho v1\n");
    let _ = Command::new("git")
        .current_dir(fix.repo.path())
        .args(["worktree", "remove", "--force", replay_wt.to_str().unwrap()])
        .output();
}

#[test]
fn e2e_mcp_native_writer_ab_vs_ba_reconcile_and_evidence_separation() {
    let fix = MultiWtFixture::new(1);
    let session_wt = &fix.wts[0];
    let main_idx_before = fs::read(fix.repo.path().join(".git").join("index")).unwrap();
    let jdir = TempDir::new().unwrap();
    let model = "local-mwt";
    let edit_a = json!({ "files": [{ "path": "a.txt", "content": "e2e-alpha\n" }] }).to_string();
    let edit_b = json!({ "files": [{ "path": "b.txt", "content": "e2e-beta\n" }] }).to_string();
    let stub = OpenAiStub::start(vec![
        chat_ok(model, &edit_a),
        chat_ok(model, &edit_b),
        chat_ok(model, &edit_b),
        chat_ok(model, &edit_a),
    ]);
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), session_wt.display().to_string(),
        "--free-model".into(), format!("{}/{model}", stub.port),
        "--native-writer".into(), "--require-git-root".into(), "--worktree-only".into(),
        "--project".into(), "demo".into(), "--expected-head".into(), fix.head.clone(),
        "--journal-dir".into(), jdir.path().display().to_string(),
    ]);

    let rep_ab = mcp.call_json("axon_phase", json!({
        "tasks": [
            { "taskId": "wa", "role": "writer", "ownedFiles": ["a.txt"], "prompt": "edit a" },
            { "taskId": "wb", "role": "writer", "ownedFiles": ["b.txt"], "prompt": "edit b" }
        ],
        "project": "demo", "goalId": "goal_ab", "runId": "run_e2emwt_ab",
        "attemptId": "att-2", "epoch": 1, "expectedHead": fix.head,
        "idempotencyKey": "idem:e2e:ab"
    }));
    let rep_ba = mcp.call_json("axon_phase", json!({
        "tasks": [
            { "taskId": "wb", "role": "writer", "ownedFiles": ["b.txt"], "prompt": "edit b" },
            { "taskId": "wa", "role": "writer", "ownedFiles": ["a.txt"], "prompt": "edit a" }
        ],
        "project": "demo", "goalId": "goal_ba", "runId": "run_e2emwt_ba",
        "attemptId": "att-2", "epoch": 1, "expectedHead": fix.head,
        "idempotencyKey": "idem:e2e:ba"
    }));

    let (ca, cb) = (&rep_ab["candidate"], &rep_ba["candidate"]);
    assert_eq!(ca["assemblyMode"], "multi_worktree_assembled", "ca={ca}");
    assert_eq!(cb["assemblyMode"], "multi_worktree_assembled", "cb={cb}");
    assert_eq!(ca["acceptableForPreaccept"], true);
    assert_eq!(cb["acceptableForPreaccept"], true);
    assert_eq!(ca["candidateCommit"], cb["candidateCommit"]);
    assert_eq!(ca["candidateTree"], cb["candidateTree"]);
    assert_eq!(ca["diffSha256"], cb["diffSha256"]);
    assert_eq!(ca["diffBytes"], cb["diffBytes"]);
    assert_eq!(ca["changedFiles"], json!(["a.txt", "b.txt"]));
    assert_eq!(cb["changedFiles"], json!(["a.txt", "b.txt"]));
    assert_eq!(ca["branches"].as_array().unwrap().len(), 2);
    println!(
        "AB_EQ_BA_E2E commit={} tree={} diff_sha256={} diff_bytes={}",
        ca["candidateCommit"].as_str().unwrap(),
        ca["candidateTree"].as_str().unwrap(),
        ca["diffSha256"].as_str().unwrap(),
        ca["diffBytes"]
    );

    let commit = ca["candidateCommit"].as_str().unwrap();
    let tree_files = ls_tree_files(fix.repo.path(), commit);
    assert!(tree_files.contains(&"a.txt".to_owned()) && tree_files.contains(&"b.txt".to_owned()));
    let (_guard, replay_wt) = apply_patch_to_blank_worktree(
        fix.repo.path(),
        &fix.head,
        commit,
        ca["diffSha256"].as_str().unwrap(),
    );
    assert_eq!(fs::read_to_string(replay_wt.join("a.txt")).unwrap(), "e2e-alpha\n");
    assert_eq!(fs::read_to_string(replay_wt.join("b.txt")).unwrap(), "e2e-beta\n");
    let _ = Command::new("git")
        .current_dir(fix.repo.path())
        .args(["worktree", "remove", "--force", replay_wt.to_str().unwrap()])
        .output();

    // Verify reconcile via axon_status preserves multi-worktree candidate & evidence separation.
    let rec = mcp.call_json("axon_status", json!({ "reconcile": { "idempotencyKey": "idem:e2e:ab" } }));
    let proj = &rec["synoeProjection"];
    assert_eq!(proj["candidate"]["assemblyMode"], "multi_worktree_assembled");
    assert_eq!(proj["candidate"]["candidateCommit"], ca["candidateCommit"]);
    assert_eq!(proj["candidate"]["candidateTree"], ca["candidateTree"]);
    assert_eq!(proj["candidate"]["diffSha256"], ca["diffSha256"]);
    assert_eq!(proj["candidate"]["branches"].as_array().unwrap().len(), 2);
    assert_eq!(proj["acceptableForPreaccept"], true);
    assert_eq!(proj["candidateBound"], true);

    let ev = &proj["testEvidence"];
    assert_eq!(ev["phaseChecksPassed"], true);
    assert_eq!(ev["projectTestsExecuted"], false);
    assert!(ev["projectTestsPassed"].is_null());
    assert_eq!(ev["hasUnverifiedItems"], true);
    let items = ev["items"].as_array().unwrap();
    assert!(items.iter().any(|i| i["name"] == "writer_scope_and_candidate" && i["evidenceKind"] == "phase_check" && i["status"] == "passed"));
    assert!(items.iter().any(|i| i["name"] == "project_tests" && i["evidenceKind"] == "project_test" && i["status"] == "not_run" && i["source"] == "not_run"));
    assert_eq!(main_idx_before, fs::read(fix.repo.path().join(".git").join("index")).unwrap());
    assert!(run_git(session_wt, &["status", "--porcelain"]).is_empty());
}

#[test]
fn e2e_mcp_native_writer_incomplete_second_branch_blocks_and_reconciles() {
    let fix = MultiWtFixture::new(1);
    let jdir = TempDir::new().unwrap();
    let model = "local-mwt-inc";
    let edit_a = json!({ "files": [{ "path": "a.txt", "content": "valid-a-only\n" }] }).to_string();
    let noop_b = json!({ "files": [{ "path": "b.txt", "content": "b0\n" }] }).to_string();
    let stub = OpenAiStub::start(vec![chat_ok(model, &edit_a), chat_ok(model, &noop_b)]);
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wts[0].display().to_string(),
        "--free-model".into(), format!("{}/{model}", stub.port),
        "--native-writer".into(), "--require-git-root".into(), "--worktree-only".into(),
        "--project".into(), "demo".into(), "--expected-head".into(), fix.head.clone(),
        "--journal-dir".into(), jdir.path().display().to_string(),
    ]);
    let rep = mcp.call_json("axon_phase", json!({
        "tasks": [
            { "taskId": "wa", "role": "writer", "ownedFiles": ["a.txt"], "prompt": "edit a" },
            { "taskId": "wb", "role": "writer", "ownedFiles": ["b.txt"], "prompt": "noop b" }
        ],
        "maxRetries": 0, "project": "demo", "idempotencyKey": "idem:e2e:partial"
    }));
    assert_eq!(rep["acceptableForPreaccept"], false, "rep={rep}");
    assert_eq!(rep["candidate"]["assemblyMode"], "blocked", "cand={}", rep["candidate"]);
    assert!(rep["candidate"]["candidateCommit"].is_null());
    assert_eq!(rep["candidate"]["branches"].as_array().unwrap().len(), 2);
    assert_eq!(rep["synoeProjection"]["candidateBound"], false);
    assert_eq!(rep["synoeProjection"]["acceptableForPreaccept"], false);
    let w_ev = rep["testEvidence"]["items"].as_array().unwrap().iter()
        .find(|i| i["name"] == "writer_scope_and_candidate").unwrap();
    assert_eq!(w_ev["status"], "failed");

    let rec = mcp.call_json("axon_status", json!({ "reconcile": { "idempotencyKey": "idem:e2e:partial" } }));
    let proj = &rec["synoeProjection"];
    assert_eq!(proj["acceptableForPreaccept"], false, "reconciled blocked must stay false: {proj}");
    assert_eq!(proj["candidateBound"], false);
    assert_eq!(proj["candidate"]["assemblyMode"], "blocked");
    assert!(proj["candidate"]["candidateCommit"].is_null());
}
