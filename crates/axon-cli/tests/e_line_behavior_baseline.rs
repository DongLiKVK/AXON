//! E-line 5-path behavioral baseline and differential re-verification harness.
//!
//! Runs all five core Axon CLI paths end-to-end against the real `axon` binary in isolated
//! temporary Git repositories and SQLite databases:
//! 1. `exec_success`
//! 2. `fail_retry` (plus `forbidden_test_overwrite` subcase)
//! 3. `unknown_cost`
//! 4. `repeat_recovery` (stall server -> kill -> double reclaim -> double reconcile -> conflict)
//! 5. `post_merge_rollback` (dirty tracked WIP + untracked gate file preserved byte-for-byte)
//!
//! Optional env-var hooks:
//! - `AXON_ELINE_RAW_OUT`: write pretty raw JSON report
//! - `AXON_ELINE_NORM_OUT`: write pretty normalized JSON report
//! - `AXON_ELINE_COMPARE_BASELINE`: read a normalized baseline JSON and assert zero diffs
//! - `AXON_ELINE_DIFF_OUT`: write pretty JSON diff summary `{ ok, diffCount, diffs }`

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axon_core::{EventPayload, sha256_hex};
use axon_store::SqliteStore;
use serde_json::{Map, Value, json};
use tempfile::TempDir;

const SEED: u64 = 20261224;
const PREFIX_P1: &str = "eline-p1-seed-20261224";
const PREFIX_P2: &str = "eline-p2-seed-20261224";
const PREFIX_P2_FORBID: &str = "eline-p2-forbid-20261224";
const PREFIX_P3: &str = "eline-p3-seed-20261224";
const PREFIX_P4: &str = "eline-p4-seed-20261224";
const PREFIX_P5: &str = "eline-p5-seed-20261224";

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn run_id_for_prefix(prefix: &str) -> String {
    format!("run_{}", &sha256_hex(prefix.as_bytes())[..24])
}

fn event_type_label(payload: &EventPayload) -> &'static str {
    match payload {
        EventPayload::RunInitialized { .. } => "run_initialized",
        EventPayload::TaskCreated { .. } => "task_created",
        EventPayload::BudgetReserved { .. } => "budget_reserved",
        EventPayload::AttemptDispatched { .. } => "attempt_dispatched",
        EventPayload::ExecutionFinished { .. } => "execution_finished",
        EventPayload::VerificationRecorded { .. } => "verification_recorded",
        EventPayload::BaselineChecked { .. } => "baseline_checked",
        EventPayload::MergeRecorded { .. } => "merge_recorded",
        EventPayload::PostMergeVerificationRecorded { .. } => "post_merge_verification_recorded",
        EventPayload::DeliveryRecorded { .. } => "delivery_recorded",
        EventPayload::BudgetSettled { .. } => "budget_settled",
        EventPayload::BudgetMarkedUnknown { .. } => "budget_marked_unknown",
        EventPayload::BudgetUnknownReconciled { .. } => "budget_unknown_reconciled",
        EventPayload::BudgetReleased { .. } => "budget_released",
        EventPayload::TaskCancelled { .. } => "task_cancelled",
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap_or_else(|e| panic!("failed to spawn git {args:?} in {}: {e}", dir.display()));
    assert!(
        out.status.success(),
        "git {args:?} failed in {}: {}",
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn git_head(dir: &Path) -> String {
    git(dir, &["rev-parse", "HEAD"])
}

fn count_worktrees(dir: &Path) -> usize {
    git(dir, &["worktree", "list", "--porcelain"])
        .lines()
        .filter(|line| line.starts_with("worktree "))
        .count()
}

fn init_single_file_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "Axon E-Line Baseline"]);
    git(dir, &["config", "user.email", "eline@example.invalid"]);
    git(dir, &["config", "core.autocrlf", "false"]);
    fs::write(
        dir.join("src/math.mjs"),
        "export function mul(a, b) { return a + b; }\n",
    )
    .unwrap();
    fs::write(
        dir.join("test/math.test.mjs"),
        "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { mul } from '../src/math.mjs';\ntest('mul', () => {\n  assert.equal(mul(3, 4), 12);\n  assert.equal(mul(-2, 5), -10);\n});\n",
    )
    .unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "init single-file math repo"]);
    git_head(dir)
}

fn init_multi_file_rollback_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "Axon E-Line Baseline"]);
    git(dir, &["config", "user.email", "eline@example.invalid"]);
    git(dir, &["config", "core.autocrlf", "false"]);
    fs::write(
        dir.join("src/a.mjs"),
        "export function inc(x) { return x; }\n",
    )
    .unwrap();
    fs::write(
        dir.join("src/b.mjs"),
        "import { inc } from './a.mjs';\nexport function incTwice(x) { return inc(x); }\n",
    )
    .unwrap();
    fs::write(
        dir.join("src/user_wip.mjs"),
        "export const wip = 'committed-base';\n",
    )
    .unwrap();
    fs::write(
        dir.join("test/multi.test.mjs"),
        "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport fs from 'node:fs';\nimport { incTwice } from '../src/b.mjs';\ntest('incTwice', () => {\n  assert.equal(incTwice(5), 7);\n  assert.equal(fs.existsSync('UNTRACKED_GATE.flag'), false);\n});\n",
    )
    .unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "init multi-file rollback repo"]);
    git_head(dir)
}

struct CliRunResult {
    exit_code: i32,
    success: bool,
    stdout_json: Value,
    stderr: String,
}

fn run_axon_json(args: &[&str], case_tmp: &Path) -> CliRunResult {
    let out = Command::new(axon_bin())
        .args(args)
        .env("TMP", case_tmp)
        .env("TEMP", case_tmp)
        .env("TMPDIR", case_tmp)
        .output()
        .unwrap_or_else(|e| panic!("failed to run axon {args:?}: {e}"));
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    let stdout_json = if out.stdout.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "expected JSON stdout for axon {args:?}, parse error={e}; stdout={}; stderr={stderr}",
                String::from_utf8_lossy(&out.stdout)
            )
        })
    };
    CliRunResult {
        exit_code: out.status.code().unwrap_or(-1),
        success: out.status.success(),
        stdout_json,
        stderr,
    }
}

fn cli_result_to_json(res: &CliRunResult) -> Value {
    json!({
        "exitCode": res.exit_code,
        "success": res.success,
        "stdout": res.stdout_json,
        "stderr": res.stderr,
    })
}

fn capture_db_readonly_snapshot(db_path: &Path, run_id: &str) -> Value {
    let store = SqliteStore::open_read_only(db_path)
        .unwrap_or_else(|e| panic!("open_read_only({}) failed: {e}", db_path.display()));
    let events: Vec<Value> = store
        .load_events(run_id, 0)
        .unwrap()
        .into_iter()
        .map(|ev| {
            json!({
                "seq": ev.seq,
                "eventType": event_type_label(&ev.payload),
                "idempotencyKey": ev.idempotency_key,
                "eventId": ev.event_id,
                "timestampMs": ev.timestamp_ms,
            })
        })
        .collect();
    let budgets = serde_json::to_value(store.query_budget_rows(run_id).unwrap()).unwrap();
    let tasks = serde_json::to_value(store.query_task_rows(run_id).unwrap()).unwrap();
    let replay_verify = serde_json::to_value(store.replay_verify(run_id).unwrap()).unwrap();
    json!({
        "events": events,
        "budgets": budgets,
        "tasks": tasks,
        "replayVerify": replay_verify,
    })
}

struct StallServer {
    addr: SocketAddr,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    held: Arc<Mutex<Vec<TcpStream>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl StallServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let held = Arc::new(Mutex::new(Vec::new()));
        let held_bg = Arc::clone(&held);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(cloned) = stream.try_clone() else {
                    break;
                };
                let mut reader = BufReader::new(cloned);
                let mut content_length = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_length = v.trim().parse().unwrap_or(0);
                    }
                }
                if content_length > 0 {
                    let mut body = vec![0u8; content_length];
                    let _ = reader.read_exact(&mut body);
                }
                hits_bg.fetch_add(1, Ordering::AcqRel);
                held_bg.lock().unwrap().push(stream);
            }
        });
        Self {
            addr,
            hits,
            stop,
            held,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }
}

impl Drop for StallServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Ok(mut guard) = self.held.lock() {
            guard.clear();
        }
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(250));
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

struct NormalizationContext {
    tmp_variants: Vec<String>,
    base_commit: String,
    merged_commit: Option<String>,
    fixed_run_id: String,
}

impl NormalizationContext {
    fn new(
        case_tmp: &Path,
        base_commit: String,
        merged_commit: Option<String>,
        fixed_run_id: String,
    ) -> Self {
        let mut variants = Vec::new();
        let mut push_path = |p: &Path| {
            let raw = p.to_string_lossy().to_string();
            let fwd = raw.replace('\\', "/");
            let back = raw.replace('/', "\\");
            for v in [raw, fwd, back] {
                let trimmed = v.trim_end_matches(['/', '\\']).to_string();
                if !trimmed.is_empty() && !variants.contains(&trimmed) {
                    variants.push(trimmed);
                }
            }
        };
        push_path(case_tmp);
        if let Ok(canon) = fs::canonicalize(case_tmp) {
            push_path(&canon);
        }
        // Sort longest first so more-specific canonical prefixes replace before shorter ones.
        variants.sort_by_key(|a| std::cmp::Reverse(a.len()));
        Self {
            tmp_variants: variants,
            base_commit,
            merged_commit,
            fixed_run_id,
        }
    }
}

fn is_timestamp_or_duration_key(key: &str) -> bool {
    matches!(
        key,
        "durationMs"
            | "createdAtMs"
            | "updatedAtMs"
            | "startedAtMs"
            | "finishedAtMs"
            | "latencyMs"
            | "verifyMs"
            | "acquiredAtMs"
            | "heartbeatAtMs"
            | "leaseUntilMs"
            | "releasedAtMs"
            | "queueWaitMs"
            | "worktreeMs"
            | "llmWaitMs"
            | "teardownMs"
            | "nowMs"
            | "reclaimNowMs"
            | "timestampMs"
            | "cleanedAtMs"
    )
}

fn is_hash_key(key: &str) -> bool {
    matches!(
        key,
        "stateSha256" | "state_sha256" | "routingSnapshotSha256"
    )
}

fn is_commit_key(key: &str) -> bool {
    matches!(
        key,
        "baselineCommit" | "mergedCommit" | "observedHead" | "observedBaselineCommit"
    )
}

fn replace_case_insensitive(haystack: &str, needle: &str, replacement: &str) -> String {
    if needle.is_empty() {
        return haystack.to_string();
    }
    let hay_lower = haystack.to_ascii_lowercase();
    let needle_lower = needle.to_ascii_lowercase();
    let mut out = String::with_capacity(haystack.len());
    let mut cursor = 0usize;
    while let Some(rel) = hay_lower[cursor..].find(&needle_lower) {
        let idx = cursor + rel;
        out.push_str(&haystack[cursor..idx]);
        out.push_str(replacement);
        cursor = idx + needle.len();
    }
    out.push_str(&haystack[cursor..]);
    out
}

fn is_hex_byte(b: u8) -> bool {
    b.is_ascii_hexdigit()
}

fn replace_40_hex_commits(input: &str, ctx: &NormalizationContext) -> String {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;
    while i < len {
        let prev_is_hex = i > 0 && is_hex_byte(bytes[i - 1]);
        if !prev_is_hex && i + 40 <= len {
            let mut j = i;
            while j < len && is_hex_byte(bytes[j]) {
                j += 1;
            }
            if j - i == 40 {
                let tok = &input[i..j];
                if tok.eq_ignore_ascii_case(&ctx.base_commit) {
                    out.push_str("<BASE_COMMIT>");
                } else if ctx
                    .merged_commit
                    .as_deref()
                    .is_some_and(|m| tok.eq_ignore_ascii_case(m))
                {
                    out.push_str("<MERGED_COMMIT>");
                } else {
                    out.push_str("<OTHER_COMMIT>");
                }
                i = j;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn replace_uuids(input: &str) -> String {
    // Match 8-4-4-4-12 lowercase/uppercase hex UUIDs.
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;
    while i < len {
        let prev_is_hex = i > 0 && is_hex_byte(bytes[i - 1]);
        if !prev_is_hex && i + 36 <= len {
            let s = &bytes[i..i + 36];
            let next_is_hex = i + 36 < len && is_hex_byte(bytes[i + 36]);
            let is_uuid = !next_is_hex
                && s[8] == b'-'
                && s[13] == b'-'
                && s[18] == b'-'
                && s[23] == b'-'
                && s[0..8].iter().all(|&b| is_hex_byte(b))
                && s[9..13].iter().all(|&b| is_hex_byte(b))
                && s[14..18].iter().all(|&b| is_hex_byte(b))
                && s[19..23].iter().all(|&b| is_hex_byte(b))
                && s[24..36].iter().all(|&b| is_hex_byte(b));
            if is_uuid {
                out.push_str("<UUID>");
                i += 36;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn replace_prefixed_token(input: &str, prefix: &str, replacement: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;
    while let Some(rel) = input[cursor..].find(prefix) {
        let idx = cursor + rel;
        let prev_ok = idx == 0
            || !input.as_bytes()[idx - 1].is_ascii_alphanumeric()
                && input.as_bytes()[idx - 1] != b'_';
        if !prev_ok {
            out.push_str(&input[cursor..idx + prefix.len()]);
            cursor = idx + prefix.len();
            continue;
        }
        let start_val = idx + prefix.len();
        let mut end = start_val;
        while end < input.len() {
            let b = input.as_bytes()[end];
            if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' {
                end += 1;
            } else {
                break;
            }
        }
        if end > start_val {
            out.push_str(&input[cursor..idx]);
            out.push_str(replacement);
            cursor = end;
        } else {
            out.push_str(&input[cursor..idx + prefix.len()]);
            cursor = idx + prefix.len();
        }
    }
    out.push_str(&input[cursor..]);
    out
}

fn replace_loopback_ports(input: &str) -> String {
    let mut s = input.to_string();
    for host in ["127.0.0.1:", "localhost:", "[::1]:"] {
        let mut out = String::with_capacity(s.len());
        let mut cursor = 0usize;
        while let Some(rel) = s[cursor..].find(host) {
            let idx = cursor + rel;
            let start_port = idx + host.len();
            let mut end = start_port;
            while end < s.len() && s.as_bytes()[end].is_ascii_digit() {
                end += 1;
            }
            if end > start_port {
                out.push_str(&s[cursor..start_port]);
                out.push_str("<PORT>");
                cursor = end;
            } else {
                out.push_str(&s[cursor..start_port]);
                cursor = start_port;
            }
        }
        out.push_str(&s[cursor..]);
        s = out;
    }
    s
}

fn replace_timing_substrings(input: &str) -> String {
    // 1. Replace `(<num>ms)` and `(<num>.<num>ms)` -> `(<DUR>ms)`
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    while i < len {
        if bytes[i] == b'(' {
            let mut j = i + 1;
            let mut digits = 0usize;
            while j < len && (bytes[j].is_ascii_digit() || bytes[j] == b'.') {
                if bytes[j].is_ascii_digit() {
                    digits += 1;
                }
                j += 1;
            }
            if digits > 0 && j + 3 <= len && &bytes[j..j + 3] == b"ms)" {
                out.push_str("(<DUR>ms)");
                i = j + 3;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    // 2. Replace `duration_ms <num>` (Node TAP output) -> `duration_ms <DUR>`
    let mut out2 = String::with_capacity(out.len());
    let mut cursor = 0usize;
    let marker = "duration_ms ";
    while let Some(rel) = out[cursor..].find(marker) {
        let idx = cursor + rel;
        let start_num = idx + marker.len();
        let mut end = start_num;
        let mut digits = 0usize;
        while end < out.len()
            && (out.as_bytes()[end].is_ascii_digit() || out.as_bytes()[end] == b'.')
        {
            if out.as_bytes()[end].is_ascii_digit() {
                digits += 1;
            }
            end += 1;
        }
        if digits > 0 {
            out2.push_str(&out[cursor..start_num]);
            out2.push_str("<DUR>");
            cursor = end;
        } else {
            out2.push_str(&out[cursor..start_num]);
            cursor = start_num;
        }
    }
    out2.push_str(&out[cursor..]);
    out2
}

fn replace_flag_timestamps(input: &str) -> String {
    let mut s = input.to_string();
    for flag in [
        "--reclaim-now-ms ",
        "--now-ms ",
        "lease_until_ms=",
        "now_ms=",
    ] {
        let mut out = String::with_capacity(s.len());
        let mut cursor = 0usize;
        while let Some(rel) = s[cursor..].find(flag) {
            let idx = cursor + rel;
            let start = idx + flag.len();
            let mut end = start;
            while end < s.len() && s.as_bytes()[end].is_ascii_digit() {
                end += 1;
            }
            if end > start {
                out.push_str(&s[cursor..start]);
                out.push_str("<TS_MS>");
                cursor = end;
            } else {
                out.push_str(&s[cursor..start]);
                cursor = start;
            }
        }
        out.push_str(&s[cursor..]);
        s = out;
    }
    s
}

fn normalize_string(raw: &str, ctx: &NormalizationContext) -> String {
    let mut s = raw.to_string();
    for variant in &ctx.tmp_variants {
        #[cfg(windows)]
        {
            s = replace_case_insensitive(&s, variant, "<TMP>");
        }
        #[cfg(not(windows))]
        {
            s = s.replace(variant.as_str(), "<TMP>");
            // Also normalize backslash-escaped occurrences if any
            let _ = replace_case_insensitive;
        }
    }
    // Normalize Windows separators inside `<TMP>\...` paths to `/` for cross-platform stability.
    if s.contains("<TMP>\\") {
        s = s.replace('\\', "/");
    }
    s = replace_prefixed_token(&s, "axon-lpac-", "axon-<RAND>");
    s = replace_prefixed_token(&s, "axon-wt-", "axon-<RAND>");
    s = replace_prefixed_token(&s, "swt_", "<WORKTREE_INSTANCE_ID>");
    s = replace_prefixed_token(&s, "wt_", "<WORKTREE_INSTANCE_ID>");
    s = replace_prefixed_token(&s, "run-pid-", "run-pid-<PID>");
    s = replace_prefixed_token(&s, "lease_", "<LEASE_TOKEN>");
    s = replace_uuids(&s);
    s = replace_40_hex_commits(&s, ctx);
    s = replace_loopback_ports(&s);
    s = replace_timing_substrings(&s);
    s = replace_flag_timestamps(&s);
    s
}

fn normalize_commit_value(val: &Value, ctx: &NormalizationContext) -> Value {
    match val.as_str() {
        Some(s) if s.eq_ignore_ascii_case(&ctx.base_commit) => {
            Value::String("<BASE_COMMIT>".into())
        }
        Some(s)
            if ctx
                .merged_commit
                .as_deref()
                .is_some_and(|m| s.eq_ignore_ascii_case(m)) =>
        {
            Value::String("<MERGED_COMMIT>".into())
        }
        Some(_) => Value::String("<OTHER_COMMIT>".into()),
        None => Value::Null,
    }
}

fn normalize_event_id(raw: &str, ctx: &NormalizationContext) -> String {
    if let Some(idx) = raw.rfind("-ev-") {
        let prefix = &raw[..idx];
        let suffix = &raw[idx..];
        if prefix == ctx.fixed_run_id {
            return raw.to_string();
        }
        return format!("<RUN_ID>{suffix}");
    }
    normalize_string(raw, ctx)
}

fn normalize_value(val: &Value, ctx: &NormalizationContext) -> Value {
    match val {
        Value::Null | Value::Bool(_) | Value::Number(_) => val.clone(),
        Value::String(s) => Value::String(normalize_string(s, ctx)),
        Value::Array(items) => {
            Value::Array(items.iter().map(|v| normalize_value(v, ctx)).collect())
        }
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                let normalized = if is_timestamp_or_duration_key(k) {
                    if v.is_null() {
                        Value::Null
                    } else {
                        Value::String("<TS_OR_DUR_MS>".into())
                    }
                } else if is_hash_key(k) {
                    if v.is_null() {
                        Value::Null
                    } else {
                        Value::String("<HASH>".into())
                    }
                } else if is_commit_key(k) {
                    normalize_commit_value(v, ctx)
                } else if k == "leaseToken" {
                    Value::String("<LEASE_TOKEN>".into())
                } else if k == "branch" || k == "branchRef" {
                    Value::String("<BRANCH>".into())
                } else if k == "worktree" || k == "worktreePath" || k == "worktree_path" {
                    Value::String("<WORKTREE>".into())
                } else if k == "instanceId" {
                    Value::String("<WORKTREE_INSTANCE_ID>".into())
                } else if k == "eventId" || k == "event_id" {
                    match v.as_str() {
                        Some(s) => Value::String(normalize_event_id(s, ctx)),
                        None => Value::Null,
                    }
                } else if k == "runId" || k == "run_id" {
                    match v.as_str() {
                        Some(s) if s == ctx.fixed_run_id => Value::String(s.to_string()),
                        Some(_) => Value::String("<RUN_ID>".into()),
                        None => Value::Null,
                    }
                } else {
                    normalize_value(v, ctx)
                };
                out.insert(k.clone(), normalized);
            }
            Value::Object(out)
        }
    }
}

fn diff_json_values(path: &str, baseline: &Value, candidate: &Value, diffs: &mut Vec<Value>) {
    if baseline == candidate {
        return;
    }
    match (baseline, candidate) {
        (Value::Object(b_map), Value::Object(c_map)) => {
            let mut keys: BTreeMap<&String, ()> = BTreeMap::new();
            for k in b_map.keys() {
                keys.insert(k, ());
            }
            for k in c_map.keys() {
                keys.insert(k, ());
            }
            for k in keys.keys() {
                let child_path = format!("{path}/{k}");
                match (b_map.get(*k), c_map.get(*k)) {
                    (Some(bv), Some(cv)) => diff_json_values(&child_path, bv, cv, diffs),
                    (Some(bv), None) => diffs.push(json!({
                        "path": child_path,
                        "baseline": bv,
                        "candidate": Value::Null,
                    })),
                    (None, Some(cv)) => diffs.push(json!({
                        "path": child_path,
                        "baseline": Value::Null,
                        "candidate": cv,
                    })),
                    (None, None) => {}
                }
            }
        }
        (Value::Array(b_arr), Value::Array(c_arr)) => {
            let max_len = b_arr.len().max(c_arr.len());
            for idx in 0..max_len {
                let child_path = format!("{path}/{idx}");
                match (b_arr.get(idx), c_arr.get(idx)) {
                    (Some(bv), Some(cv)) => diff_json_values(&child_path, bv, cv, diffs),
                    (Some(bv), None) => diffs.push(json!({
                        "path": child_path,
                        "baseline": bv,
                        "candidate": Value::Null,
                    })),
                    (None, Some(cv)) => diffs.push(json!({
                        "path": child_path,
                        "baseline": Value::Null,
                        "candidate": cv,
                    })),
                    (None, None) => {}
                }
            }
        }
        _ => {
            diffs.push(json!({
                "path": path,
                "baseline": baseline,
                "candidate": candidate,
            }));
        }
    }
}

fn write_pretty_json(path: &Path, val: &Value) {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).unwrap();
    }
    let text = serde_json::to_string_pretty(val).unwrap();
    fs::write(path, format!("{text}\n")).unwrap();
}

fn run_path1_exec_success() -> (Value, Value) {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base_commit = init_single_file_repo(&repo);
    let db = tmp.path().join("p1.db");
    let task_path = tmp.path().join("task.json");
    let script_path = tmp.path().join("script.json");

    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "p1-exec-success",
            "title": "Fix mul helper (Path 1)",
            "prompt": "Fix multiplication in src/math.mjs",
            "testFiles": ["test/math.test.mjs"],
            "allowFiles": ["src/math.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 2,
            "model": "mock-scripted"
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [
                {
                    "edits": { "src/math.mjs": "export function mul(a, b) { return a * b; }\n" },
                    "summary": "fix mul to return a * b",
                    "actualCost": 15
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let run_res = run_axon_json(
        &[
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script_path.to_str().unwrap(),
            "--idempotency-prefix",
            PREFIX_P1,
            "--json",
        ],
        tmp.path(),
    );
    assert!(
        run_res.success,
        "Path 1 run failed: exit={} stderr={} stdout={}",
        run_res.exit_code, run_res.stderr, run_res.stdout_json
    );
    let report = &run_res.stdout_json;
    assert_eq!(report["ok"], true);
    assert_eq!(report["deliveryStatus"], "delivered");
    assert_eq!(report["merge"]["status"], "applied");
    assert_eq!(report["settlement"]["settled"], 15);
    assert_eq!(report["settlement"]["available"], 85);
    assert_eq!(report["replay"]["ok"], true);

    let run_id = report["runId"].as_str().unwrap().to_string();
    assert_eq!(run_id, run_id_for_prefix(PREFIX_P1));

    let replay_res = run_axon_json(
        &[
            "replay",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--json",
        ],
        tmp.path(),
    );
    assert!(
        replay_res.success,
        "Path 1 replay failed: {}",
        replay_res.stderr
    );
    assert_eq!(replay_res.stdout_json["ok"], true);

    let db_snapshot = capture_db_readonly_snapshot(&db, &run_id);
    let head_after = git_head(&repo);
    let head_changed = head_after != base_commit;
    assert!(head_changed, "Path 1 HEAD must advance from base");
    let wt_count = count_worktrees(&repo);
    assert_eq!(wt_count, 1, "Path 1 worktree count must be 1");
    let edited_sha = sha256_hex(&fs::read(repo.join("src/math.mjs")).unwrap());

    let raw = json!({
        "run": cli_result_to_json(&run_res),
        "replay": cli_result_to_json(&replay_res),
        "dbSnapshot": db_snapshot,
        "relations": {
            "headChangedFromBase": head_changed,
            "worktreeCountAfter": wt_count,
            "editedFileSha256": edited_sha,
        }
    });
    let ctx = NormalizationContext::new(tmp.path(), base_commit, Some(head_after), run_id);
    let norm = normalize_value(&raw, &ctx);
    (raw, norm)
}

fn run_path2_fail_retry() -> (Value, Value) {
    // Primary case: attempt 1 fails, attempt 2 succeeds.
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base_commit = init_single_file_repo(&repo);
    let db = tmp.path().join("p2.db");
    let task_path = tmp.path().join("task.json");
    let script_path = tmp.path().join("script.json");

    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "p2-fail-retry",
            "title": "Fix mul helper with retry (Path 2)",
            "prompt": "Fix multiplication in src/math.mjs",
            "testFiles": ["test/math.test.mjs"],
            "allowFiles": ["src/math.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 3,
            "model": "mock-scripted"
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [
                {
                    "edits": { "src/math.mjs": "export function mul(a, b) { return a - b; }\n" },
                    "summary": "wrong attempt 1 returning a - b",
                    "actualCost": 10
                },
                {
                    "edits": { "src/math.mjs": "export function mul(a, b) { return a * b; }\n" },
                    "summary": "fixed attempt 2 returning a * b",
                    "actualCost": 15
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let run_res = run_axon_json(
        &[
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script_path.to_str().unwrap(),
            "--idempotency-prefix",
            PREFIX_P2,
            "--json",
        ],
        tmp.path(),
    );
    assert!(
        run_res.success,
        "Path 2 run failed: exit={} stderr={} stdout={}",
        run_res.exit_code, run_res.stderr, run_res.stdout_json
    );
    let report = &run_res.stdout_json;
    assert_eq!(report["ok"], true);
    assert_eq!(report["deliveryStatus"], "delivered");
    assert_eq!(report["attempts"].as_array().unwrap().len(), 2);
    assert_eq!(report["settlement"]["settled"], 25);
    assert_eq!(report["settlement"]["available"], 75);
    assert_eq!(report["replay"]["ok"], true);

    let run_id = report["runId"].as_str().unwrap().to_string();
    assert_eq!(run_id, run_id_for_prefix(PREFIX_P2));

    let replay_res = run_axon_json(
        &[
            "replay",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--json",
        ],
        tmp.path(),
    );
    assert!(replay_res.success);
    assert_eq!(replay_res.stdout_json["ok"], true);

    let db_snapshot = capture_db_readonly_snapshot(&db, &run_id);
    let head_after = git_head(&repo);
    let head_changed = head_after != base_commit;
    assert!(head_changed);
    let wt_count = count_worktrees(&repo);
    assert_eq!(wt_count, 1);
    let edited_sha = sha256_hex(&fs::read(repo.join("src/math.mjs")).unwrap());

    let primary_raw = json!({
        "run": cli_result_to_json(&run_res),
        "replay": cli_result_to_json(&replay_res),
        "dbSnapshot": db_snapshot,
        "relations": {
            "headChangedFromBase": head_changed,
            "worktreeCountAfter": wt_count,
            "editedFileSha256": edited_sha,
        }
    });
    let primary_ctx = NormalizationContext::new(tmp.path(), base_commit, Some(head_after), run_id);
    let primary_norm = normalize_value(&primary_raw, &primary_ctx);

    // Subcase: forbidden_test_overwrite
    let tmp_f = TempDir::new().unwrap();
    let repo_f = tmp_f.path().join("repo");
    let base_f = init_single_file_repo(&repo_f);
    let db_f = tmp_f.path().join("p2_forbid.db");
    let task_f = tmp_f.path().join("task_forbid.json");
    let script_f = tmp_f.path().join("script_forbid.json");

    fs::write(
        &task_f,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "p2-forbid-test-overwrite",
            "title": "Refuse test overwrite (Path 2 subcase)",
            "prompt": "Fix multiplication",
            "testFiles": ["test/math.test.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 2,
            "model": "mock-scripted"
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script_f,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [
                {
                    "edits": { "test/math.test.mjs": "import test from 'node:test'; test('fake', () => {});\n" },
                    "summary": "attempt to overwrite read-only test file",
                    "actualCost": 5
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let forbid_res = run_axon_json(
        &[
            "run",
            "--task",
            task_f.to_str().unwrap(),
            "--repo",
            repo_f.to_str().unwrap(),
            "--db",
            db_f.to_str().unwrap(),
            "--provider-script",
            script_f.to_str().unwrap(),
            "--idempotency-prefix",
            PREFIX_P2_FORBID,
            "--json",
        ],
        tmp_f.path(),
    );
    assert!(
        !forbid_res.success,
        "forbidden_test_overwrite must exit non-zero"
    );
    assert_ne!(forbid_res.stdout_json["deliveryStatus"], "delivered");
    let head_f_after = git_head(&repo_f);
    let head_f_eq_base = head_f_after == base_f;
    assert!(
        head_f_eq_base,
        "forbidden_test_overwrite must not move HEAD"
    );
    let wt_f_count = count_worktrees(&repo_f);
    assert_eq!(wt_f_count, 1);

    let mut combined_errors = Vec::new();
    if let Some(errs) = forbid_res.stdout_json["errors"].as_array() {
        for e in errs {
            if let Some(s) = e.as_str() {
                combined_errors.push(s.to_ascii_lowercase());
            }
        }
    }
    if let Some(attempts) = forbid_res.stdout_json["attempts"].as_array() {
        for a in attempts {
            if let Some(s) = a["error"].as_str() {
                combined_errors.push(s.to_ascii_lowercase());
            }
        }
    }
    let joined_err = combined_errors.join(" | ");
    let mentions_readonly_or_rejected = joined_err.contains("read-only")
        || joined_err.contains("readonly")
        || joined_err.contains("test file")
        || joined_err.contains("rejected")
        || joined_err.contains("forbidden");
    assert!(
        mentions_readonly_or_rejected,
        "expected read-only test file / rejected edit error, got: {joined_err}"
    );

    let run_id_f = forbid_res.stdout_json["runId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(run_id_f, run_id_for_prefix(PREFIX_P2_FORBID));
    let replay_f_res = run_axon_json(
        &[
            "replay",
            "--db",
            db_f.to_str().unwrap(),
            "--run-id",
            &run_id_f,
            "--json",
        ],
        tmp_f.path(),
    );
    assert!(replay_f_res.success);
    assert_eq!(replay_f_res.stdout_json["ok"], true);
    let db_f_snapshot = capture_db_readonly_snapshot(&db_f, &run_id_f);

    let forbid_raw = json!({
        "run": cli_result_to_json(&forbid_res),
        "replay": cli_result_to_json(&replay_f_res),
        "dbSnapshot": db_f_snapshot,
        "relations": {
            "headEqualsBase": head_f_eq_base,
            "worktreeCountAfter": wt_f_count,
            "errorMentionsReadOnlyOrRejected": mentions_readonly_or_rejected,
        }
    });
    let forbid_ctx = NormalizationContext::new(tmp_f.path(), base_f, None, run_id_f);
    let forbid_norm = normalize_value(&forbid_raw, &forbid_ctx);

    let raw = json!({
        "retryDelivered": primary_raw,
        "forbiddenTestOverwrite": forbid_raw,
    });
    let norm = json!({
        "retryDelivered": primary_norm,
        "forbiddenTestOverwrite": forbid_norm,
    });
    (raw, norm)
}

fn run_path3_unknown_cost() -> (Value, Value) {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base_commit = init_single_file_repo(&repo);
    let db = tmp.path().join("p3.db");
    let task_path = tmp.path().join("task.json");
    let script_path = tmp.path().join("script.json");

    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "p3-unknown-cost",
            "title": "Unknown cost blocks delivery (Path 3)",
            "prompt": "Fix multiplication in src/math.mjs",
            "testFiles": ["test/math.test.mjs"],
            "allowFiles": ["src/math.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 2,
            "model": "mock-scripted"
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [
                {
                    "edits": { "src/math.mjs": "export function mul(a, b) { return a * b; }\n" },
                    "summary": "fix mul with unknown billing outcome",
                    "markUnknown": true,
                    "unknownReason": "billing timeout"
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let run_res = run_axon_json(
        &[
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script_path.to_str().unwrap(),
            "--idempotency-prefix",
            PREFIX_P3,
            "--json",
        ],
        tmp.path(),
    );
    assert!(!run_res.success, "Path 3 must exit non-zero");
    let report = &run_res.stdout_json;
    assert_ne!(report["deliveryStatus"], "delivered");
    assert_eq!(report["settlement"]["unknownHeld"], 30);
    assert_eq!(report["settlement"]["unknownPendingCount"], 1);
    assert_eq!(report["replay"]["ok"], true);

    let artifacts = report["artifacts"].as_array().unwrap();
    let has_patch = artifacts
        .iter()
        .any(|a| a.as_str().is_some_and(|s| s.ends_with(".patch")));
    let has_diag = artifacts
        .iter()
        .any(|a| a.as_str().is_some_and(|s| s.ends_with(".diagnostic.txt")));
    assert!(
        has_patch && has_diag,
        "Path 3 artifacts must include both .patch and .diagnostic.txt, got {artifacts:?}"
    );

    let head_after = git_head(&repo);
    let head_eq_base = head_after == base_commit;
    assert!(head_eq_base, "Path 3 HEAD must equal base");
    let wt_count = count_worktrees(&repo);
    assert_eq!(wt_count, 1, "Path 3 worktree count must be 1");

    let run_id = report["runId"].as_str().unwrap().to_string();
    assert_eq!(run_id, run_id_for_prefix(PREFIX_P3));

    let replay_res = run_axon_json(
        &[
            "replay",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--json",
        ],
        tmp.path(),
    );
    assert!(replay_res.success);
    assert_eq!(replay_res.stdout_json["ok"], true);

    let db_snapshot = capture_db_readonly_snapshot(&db, &run_id);

    let raw = json!({
        "run": cli_result_to_json(&run_res),
        "replay": cli_result_to_json(&replay_res),
        "dbSnapshot": db_snapshot,
        "relations": {
            "headEqualsBase": head_eq_base,
            "worktreeCountAfter": wt_count,
            "artifactsHasPatch": has_patch,
            "artifactsHasDiagnostic": has_diag,
        }
    });
    let ctx = NormalizationContext::new(tmp.path(), base_commit, None, run_id);
    let norm = normalize_value(&raw, &ctx);
    (raw, norm)
}

fn run_path4_repeat_recovery() -> (Value, Value) {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base_commit = init_single_file_repo(&repo);
    let db = tmp.path().join("p4.db");
    let task_path = tmp.path().join("task.json");
    let run_id = run_id_for_prefix(PREFIX_P4);

    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "p4-repeat-recovery",
            "title": "Crash recovery and idempotent reconciliation (Path 4)",
            "prompt": "Fix multiplication in src/math.mjs",
            "testFiles": ["test/math.test.mjs"],
            "allowFiles": ["src/math.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 35,
            "maxAttempts": 2,
            "model": "mock-loopback"
        }))
        .unwrap(),
    )
    .unwrap();

    let stall = StallServer::start();
    let mut child = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-url",
            &stall.url(),
            "--timeout-ms",
            "30000",
            "--idempotency-prefix",
            PREFIX_P4,
            "--json",
        ])
        .env("TMP", tmp.path())
        .env("TEMP", tmp.path())
        .env("TMPDIR", tmp.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut observed_dispatched_res1 = false;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("Path 4 child exited early before kill: {status}");
        }
        let server_hit = stall.hits.load(Ordering::Acquire) > 0;
        if server_hit
            && db.exists()
            && let Ok(ro) = SqliteStore::open_read_only(&db)
        {
            let diag_has_res1 = ro
                .diagnose_recovery(&db, &run_id, wall_now_ms())
                .ok()
                .is_some_and(|d| {
                    d.active_leases
                        .iter()
                        .chain(d.expired_leases.iter())
                        .any(|l| l.dispatched && l.reservation_id.as_deref() == Some("res-1"))
                });
            let queue_has_res1 = ro.list_queue_payloads(&run_id).ok().is_some_and(|rows| {
                rows.iter()
                    .any(|(_, status, _)| status == "dispatched" || status == "leased")
            });
            if diag_has_res1 && queue_has_res1 {
                observed_dispatched_res1 = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    let _ = child.kill();
    let _ = child.wait();
    drop(stall);
    assert!(
        observed_dispatched_res1,
        "Path 4 timed out waiting for res-1 to be reserved/dispatched while stall server held request"
    );

    // Determine exp_ms strictly past lease expiration using read-only diagnose_recovery.
    let exp_ms = {
        let mut chosen = None;
        let poll_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < poll_deadline {
            if let Ok(ro) = SqliteStore::open_read_only(&db)
                && let Ok(diag_now) = ro.diagnose_recovery(&db, &run_id, wall_now_ms())
            {
                let max_lease_until = diag_now
                    .active_leases
                    .iter()
                    .chain(diag_now.expired_leases.iter())
                    .map(|l| l.lease_until_ms)
                    .max()
                    .unwrap_or(0);
                let candidate =
                    (wall_now_ms() + 180_000).max(max_lease_until.saturating_add(5_000));
                let diag_exp = ro.diagnose_recovery(&db, &run_id, candidate).unwrap();
                assert_eq!(
                    diag_exp.expired_leases.len(),
                    1,
                    "expected exactly 1 expired lease at exp_ms={candidate}, diag={diag_exp:?}"
                );
                chosen = Some(candidate);
                break;
            }
            thread::sleep(Duration::from_millis(40));
        }
        chosen.expect("failed to diagnose expired lease after child kill")
    };
    let exp_ms_str = exp_ms.to_string();
    let reconcile_ms_str = (exp_ms + 500).to_string();

    // 1st reclaim
    let reclaim1 = run_axon_json(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reclaim-now-ms",
            &exp_ms_str,
            "--json",
        ],
        tmp.path(),
    );
    assert!(!reclaim1.success, "1st reclaim must exit non-zero");
    assert_eq!(reclaim1.stdout_json["reclaim"]["expiredLeases"], 1);
    assert_eq!(
        reclaim1.stdout_json["reclaim"]["reservationsMarkedUnknown"][0],
        "res-1"
    );
    let wt_after_reclaim1 = count_worktrees(&repo);
    assert_eq!(
        wt_after_reclaim1, 1,
        "worktree count must return to 1 after 1st reclaim"
    );
    let reclaim1_seq = reclaim1.stdout_json["diagnosis"]["replay"]["finalSeq"]
        .as_u64()
        .unwrap();

    // 2nd reclaim (idempotent repeat)
    let reclaim2 = run_axon_json(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reclaim-now-ms",
            &exp_ms_str,
            "--json",
        ],
        tmp.path(),
    );
    assert!(!reclaim2.success, "2nd reclaim must exit non-zero");
    assert_eq!(reclaim2.stdout_json["reclaim"]["expiredLeases"], 0);
    let reclaim2_seq = reclaim2.stdout_json["diagnosis"]["replay"]["finalSeq"]
        .as_u64()
        .unwrap();
    let reclaim_repeat_seq_unchanged = reclaim2_seq == reclaim1_seq;
    assert!(
        reclaim_repeat_seq_unchanged,
        "2nd reclaim must not advance finalSeq ({reclaim1_seq} -> {reclaim2_seq})"
    );

    // 1st reconcile
    let reconcile1 = run_axon_json(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reconcile",
            "res-1",
            "--actual",
            "18",
            "--note",
            "confirmed offline",
            "--now-ms",
            &reconcile_ms_str,
            "--json",
        ],
        tmp.path(),
    );
    assert!(
        reconcile1.success,
        "1st reconcile failed: stderr={} stdout={}",
        reconcile1.stderr, reconcile1.stdout_json
    );
    assert_eq!(reconcile1.stdout_json["ok"], true);
    assert_eq!(reconcile1.stdout_json["diagnosis"]["replay"]["ok"], true);
    assert_eq!(
        reconcile1.stdout_json["diagnosis"]["replay"]["budgets"][0]["settled"],
        18
    );
    assert_eq!(
        reconcile1.stdout_json["diagnosis"]["replay"]["budgets"][0]["available"],
        82
    );
    let reconcile1_seq = reconcile1.stdout_json["diagnosis"]["replay"]["finalSeq"]
        .as_u64()
        .unwrap();

    // 2nd reconcile (idempotent repeat)
    let reconcile2 = run_axon_json(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reconcile",
            "res-1",
            "--actual",
            "18",
            "--note",
            "confirmed offline",
            "--now-ms",
            &reconcile_ms_str,
            "--json",
        ],
        tmp.path(),
    );
    assert!(reconcile2.success, "2nd reconcile must exit 0");
    assert_eq!(reconcile2.stdout_json["ok"], true);
    let reconcile2_seq = reconcile2.stdout_json["diagnosis"]["replay"]["finalSeq"]
        .as_u64()
        .unwrap();
    let reconcile_repeat_seq_unchanged = reconcile2_seq == reconcile1_seq;
    assert!(
        reconcile_repeat_seq_unchanged,
        "2nd reconcile must not advance finalSeq ({reconcile1_seq} -> {reconcile2_seq})"
    );

    // Conflicting reconcile (idempotency conflict)
    let conflict = run_axon_json(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reconcile",
            "res-1",
            "--actual",
            "18",
            "--note",
            "tampered note",
            "--now-ms",
            &reconcile_ms_str,
            "--json",
        ],
        tmp.path(),
    );
    assert!(
        !conflict.success,
        "conflicting reconcile must exit non-zero"
    );

    let replay_res = run_axon_json(
        &[
            "replay",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--json",
        ],
        tmp.path(),
    );
    assert!(replay_res.success);
    assert_eq!(replay_res.stdout_json["ok"], true);
    let post_conflict_seq = replay_res.stdout_json["finalSeq"].as_u64().unwrap();
    let conflict_seq_unchanged = post_conflict_seq == reconcile1_seq;
    assert!(
        conflict_seq_unchanged,
        "conflicting reconcile must not advance finalSeq ({reconcile1_seq} -> {post_conflict_seq})"
    );

    let db_snapshot = capture_db_readonly_snapshot(&db, &run_id);
    let head_eq_base = git_head(&repo) == base_commit;
    assert!(head_eq_base, "Path 4 HEAD must equal base");
    let wt_final = count_worktrees(&repo);
    assert_eq!(wt_final, 1);

    let raw = json!({
        "reclaim1": cli_result_to_json(&reclaim1),
        "reclaim2": cli_result_to_json(&reclaim2),
        "reconcile1": cli_result_to_json(&reconcile1),
        "reconcile2": cli_result_to_json(&reconcile2),
        "reconcileConflict": cli_result_to_json(&conflict),
        "replay": cli_result_to_json(&replay_res),
        "dbSnapshot": db_snapshot,
        "relations": {
            "headEqualsBase": head_eq_base,
            "worktreeCountAfterReclaim1": wt_after_reclaim1,
            "worktreeCountFinal": wt_final,
            "reclaimRepeatSeqUnchanged": reclaim_repeat_seq_unchanged,
            "reconcileRepeatSeqUnchanged": reconcile_repeat_seq_unchanged,
            "conflictSeqUnchanged": conflict_seq_unchanged,
        }
    });
    let ctx = NormalizationContext::new(tmp.path(), base_commit, None, run_id);
    let norm = normalize_value(&raw, &ctx);
    (raw, norm)
}

fn run_path5_post_merge_rollback() -> (Value, Value) {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base_commit = init_multi_file_rollback_repo(&repo);
    let db = tmp.path().join("p5.db");
    let task_path = tmp.path().join("task.json");
    let script_path = tmp.path().join("script.json");

    // Write untracked gate file and modify dirty tracked user_wip.mjs after base commit.
    let untracked_path = repo.join("UNTRACKED_GATE.flag");
    let user_wip_path = repo.join("src/user_wip.mjs");
    fs::write(&untracked_path, "gate=fail-post-merge\n").unwrap();
    fs::write(
        &user_wip_path,
        "export const wip = 'dirty-tracked-user-work-20261224';\n",
    )
    .unwrap();
    let untracked_sha_before = sha256_hex(&fs::read(&untracked_path).unwrap());
    let user_wip_sha_before = sha256_hex(&fs::read(&user_wip_path).unwrap());

    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "p5-post-merge-rollback",
            "title": "Post-merge failure rolls back cleanly (Path 5)",
            "prompt": "Fix src/a.mjs and src/b.mjs",
            "testFiles": ["test/multi.test.mjs"],
            "allowFiles": ["src/a.mjs", "src/b.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 2,
            "model": "mock-scripted"
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [
                {
                    "edits": {
                        "src/a.mjs": "export function inc(x) { return x + 1; }\n",
                        "src/b.mjs": "import { inc } from './a.mjs';\nexport function incTwice(x) { return inc(inc(x)); }\n"
                    },
                    "summary": "fix inc and incTwice",
                    "actualCost": 9
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let run_res = run_axon_json(
        &[
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script_path.to_str().unwrap(),
            "--idempotency-prefix",
            PREFIX_P5,
            "--json",
        ],
        tmp.path(),
    );
    assert!(!run_res.success, "Path 5 must exit non-zero");
    let report = &run_res.stdout_json;
    assert_eq!(report["merge"]["status"], "rolled_back");
    assert_eq!(report["merge"]["rolledBack"], true);
    assert_eq!(report["deliveryStatus"], "rolled_back");
    assert_eq!(report["settlement"]["settled"], 9);
    assert_eq!(report["settlement"]["available"], 91);
    assert_eq!(report["replay"]["ok"], true);

    let merged_commit = report["merge"]["mergedCommit"]
        .as_str()
        .map(ToOwned::to_owned);
    let head_after = git_head(&repo);
    let head_eq_base = head_after == base_commit;
    assert!(head_eq_base, "Path 5 HEAD must equal base after rollback");
    let wt_count = count_worktrees(&repo);
    assert_eq!(wt_count, 1, "Path 5 worktree count must be 1");

    let untracked_sha_after = sha256_hex(&fs::read(&untracked_path).unwrap());
    let user_wip_sha_after = sha256_hex(&fs::read(&user_wip_path).unwrap());
    let untracked_unchanged = untracked_sha_after == untracked_sha_before;
    let user_wip_unchanged = user_wip_sha_after == user_wip_sha_before;
    assert!(
        untracked_unchanged,
        "UNTRACKED_GATE.flag SHA-256 changed across rollback"
    );
    assert!(
        user_wip_unchanged,
        "src/user_wip.mjs SHA-256 changed across rollback"
    );

    let run_id = report["runId"].as_str().unwrap().to_string();
    assert_eq!(run_id, run_id_for_prefix(PREFIX_P5));

    let replay_res = run_axon_json(
        &[
            "replay",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--json",
        ],
        tmp.path(),
    );
    assert!(replay_res.success);
    assert_eq!(replay_res.stdout_json["ok"], true);

    let db_snapshot = capture_db_readonly_snapshot(&db, &run_id);

    let raw = json!({
        "run": cli_result_to_json(&run_res),
        "replay": cli_result_to_json(&replay_res),
        "dbSnapshot": db_snapshot,
        "relations": {
            "headEqualsBase": head_eq_base,
            "worktreeCountAfter": wt_count,
            "userWipSha256Unchanged": user_wip_unchanged,
            "untrackedGateSha256Unchanged": untracked_unchanged,
        }
    });
    let ctx = NormalizationContext::new(tmp.path(), base_commit, merged_commit, run_id);
    let norm = normalize_value(&raw, &ctx);
    (raw, norm)
}

#[test]
fn e_line_five_path_behavioral_baseline() {
    let (p1_raw, p1_norm) = run_path1_exec_success();
    let (p2_raw, p2_norm) = run_path2_fail_retry();
    let (p3_raw, p3_norm) = run_path3_unknown_cost();
    let (p4_raw, p4_norm) = run_path4_repeat_recovery();
    let (p5_raw, p5_norm) = run_path5_post_merge_rollback();

    let raw_doc = json!({
        "seed": SEED,
        "paths": {
            "exec_success": p1_raw,
            "fail_retry": p2_raw,
            "unknown_cost": p3_raw,
            "repeat_recovery": p4_raw,
            "post_merge_rollback": p5_raw,
        }
    });

    let normalized_doc = json!({
        "seed": SEED,
        "normalizationPolicy": {
            "normalized": [
                "tempDirPaths",
                "timestampAndDurationKeys",
                "stateSha256AndRoutingSnapshotSha256",
                "nonFixedIdsLeaseTokensBranchesWorktrees",
                "commitShas",
                "loopbackPorts",
                "pidsAndTimingSubstrings"
            ],
            "preserved": [
                "budgetAmounts",
                "statusEnumsAndBooleans",
                "eventSeqTypeIdempotencyOrder",
                "exitCodes",
                "errorKeywordsAndClasses",
                "fileScopesAndRelationBooleans"
            ]
        },
        "paths": {
            "exec_success": p1_norm,
            "fail_retry": p2_norm,
            "unknown_cost": p3_norm,
            "repeat_recovery": p4_norm,
            "post_merge_rollback": p5_norm,
        }
    });

    if let Ok(raw_out) = std::env::var("AXON_ELINE_RAW_OUT")
        && !raw_out.trim().is_empty()
    {
        write_pretty_json(&PathBuf::from(raw_out), &raw_doc);
    }
    if let Ok(norm_out) = std::env::var("AXON_ELINE_NORM_OUT")
        && !norm_out.trim().is_empty()
    {
        write_pretty_json(&PathBuf::from(norm_out), &normalized_doc);
    }
    if let Ok(baseline_path) = std::env::var("AXON_ELINE_COMPARE_BASELINE")
        && !baseline_path.trim().is_empty()
    {
        let baseline_bytes = fs::read(&baseline_path).unwrap_or_else(|e| {
            panic!("failed to read AXON_ELINE_COMPARE_BASELINE `{baseline_path}`: {e}")
        });
        let baseline_doc: Value = serde_json::from_slice(&baseline_bytes).unwrap_or_else(|e| {
            panic!("failed to parse AXON_ELINE_COMPARE_BASELINE `{baseline_path}`: {e}")
        });
        let mut diffs = Vec::new();
        diff_json_values("", &baseline_doc, &normalized_doc, &mut diffs);
        if let Ok(diff_out) = std::env::var("AXON_ELINE_DIFF_OUT")
            && !diff_out.trim().is_empty()
        {
            let diff_doc = json!({
                "ok": diffs.is_empty(),
                "diffCount": diffs.len(),
                "diffs": diffs,
            });
            write_pretty_json(&PathBuf::from(diff_out), &diff_doc);
        }
        if !diffs.is_empty() {
            let preview: Vec<String> = diffs
                .iter()
                .take(20)
                .map(|d| serde_json::to_string(d).unwrap())
                .collect();
            panic!(
                "E-line behavioral baseline mismatch: {} diffs (showing first {}):\n{}",
                diffs.len(),
                preview.len(),
                preview.join("\n")
            );
        }
    }
}
