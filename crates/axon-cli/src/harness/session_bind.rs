#![allow(dead_code)]
//! Fail-closed session root, Git worktree, project scope, and capability binding.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fmt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) const CONTRACT_VERSION: &str = "axon.checked.phase/1";
pub(super) const MAX_TASKS: usize = 32;
pub(super) const MAX_OWNED_FILES: usize = 32;
pub(super) const MAX_CONTEXT_FILES: usize = 10;
pub(super) const MAX_ACCEPTANCE_CRITERIA: usize = 16;
pub(super) const MAX_PROMPT_BYTES: usize = 6_144;
pub(super) const MAX_RETRIES: u8 = 2;

#[derive(Debug, Clone)]
pub(super) struct SessionBindingConfig {
    pub(super) project: Option<String>,
    pub(super) expected_head: Option<String>,
    pub(super) require_git_root: bool,
    pub(super) worktree_only: bool,
    pub(super) auth_expires_at: Option<u64>,
    pub(super) journal_dir: Option<PathBuf>,
    pub(super) writer_enabled: bool,
    pub(super) max_cost_tier: String,
    pub(super) allow_recursion: bool,
}

impl Default for SessionBindingConfig {
    fn default() -> Self {
        Self {
            project: None,
            expected_head: None,
            require_git_root: false,
            worktree_only: false,
            auth_expires_at: None,
            journal_dir: None,
            writer_enabled: false,
            max_cost_tier: "free_pool".into(),
            allow_recursion: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LiveGitSnapshot {
    pub(super) canonical_root_verified: bool,
    pub(super) git_root_verified: bool,
    pub(super) is_umbrella_root: bool,
    pub(super) is_linked_worktree: bool,
    pub(super) current_head: Option<String>,
    pub(super) working_tree_clean: bool,
    pub(super) head_drifted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct BindingViolation {
    pub(super) reason_code: String,
    pub(super) message: String,
}

impl BindingViolation {
    pub(super) fn new(reason_code: &str, message: impl Into<String>) -> Self {
        Self { reason_code: reason_code.to_owned(), message: message.into() }
    }
}

impl fmt::Display for BindingViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.reason_code, self.message)
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct PhaseBindingCheck {
    pub(super) project: Option<String>,
    pub(super) expected_head: Option<String>,
    pub(super) expires_at: Option<u64>,
    pub(super) requires_writer: bool,
    pub(super) attempted_root_override: bool,
}

#[derive(Debug, Clone)]
pub(super) struct SessionBinding {
    canonical_root: PathBuf,
    root_fingerprint: String,
    common_dir_fingerprint: Option<String>,
    project: Option<String>,
    expected_head: Option<String>,
    initial_head: Option<String>,
    require_git_root: bool,
    worktree_only: bool,
    auth_expires_at: Option<u64>,
    journal_dir: Option<PathBuf>,
    writer_enabled: bool,
    git_root_verified: bool,
    is_umbrella_root: bool,
    is_linked_worktree: bool,
    strict: bool,
}

pub(super) fn is_lower_hex_commit(value: &str) -> bool {
    matches!(value.len(), 40 | 64)
        && value.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(super) fn validate_project_name(project: &str) -> Result<(), String> {
    if (1..=128).contains(&project.len())
        && project
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        Ok(())
    } else {
        Err("invalid_project_scope: project must be 1..=128 chars of [A-Za-z0-9._-]".into())
    }
}

fn detect_umbrella_root(root: &Path) -> bool {
    root.join(".synoe").join("projects.json").is_file() || root.join(".synoe").is_dir()
}

fn git_path(path: &Path) -> Result<String, String> {
    let raw = path.to_str().ok_or("non UTF-8 workspace path")?;
    if !cfg!(windows) {
        return Ok(raw.to_owned());
    }
    let normalized = if let Some(tail) = raw.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{tail}")
    } else {
        raw.strip_prefix(r"\\?\").unwrap_or(raw).to_owned()
    };
    let tail = if let Some(unc) = normalized.strip_prefix(r"\\") {
        if unc.split('\\').count() < 2 {
            return Err("invalid UNC workspace path".into());
        }
        unc
    } else if normalized.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && normalized.get(1..3) == Some(":\\")
    {
        &normalized[3..]
    } else {
        return Err("unsupported Windows workspace path prefix".into());
    };
    if tail.split('\\').any(|seg| {
        seg.is_empty()
            || seg.ends_with(['.', ' '])
            || seg.contains([':', '/', '?', '*', '"', '<', '>', '|'])
            || seg.chars().any(char::is_control)
    }) {
        return Err("ambiguous Windows workspace path".into());
    }
    Ok(normalized)
}

fn git_stdout(root: &Path, args: &[&str]) -> Result<String, String> {
    let mut cmd = Command::new("git");
    axon_store::worktree_git::hide_console_window(&mut cmd);
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().to_ascii_uppercase().starts_with("GIT_") {
            cmd.env_remove(key);
        }
    }
    let out = cmd
        .current_dir(git_path(root)?)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .args([
            "-c", "core.hooksPath=/dev/null",
            "-c", "core.fsmonitor=false",
            "-c", "submodule.recurse=false",
            "-c", "core.untrackedCache=false",
        ])
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|_| "git invocation failed".to_string())?;
    if !out.status.success() {
        return Err("git command exited non-zero".into());
    }
    String::from_utf8(out.stdout).map_err(|_| "git output is not valid UTF-8".into())
}

fn probe_git(canonical_root: &Path) -> (LiveGitSnapshot, Option<String>) {
    let is_umbrella_root = detect_umbrella_root(canonical_root);
    let is_linked_worktree = canonical_root.join(".git").is_file();
    let rev_path = |flag: &str| {
        git_stdout(canonical_root, &["rev-parse", "--path-format=absolute", flag])
            .ok()
            .and_then(|s| Path::new(s.trim_end_matches(['\r', '\n'])).canonicalize().ok())
    };
    let toplevel_canon = rev_path("--show-toplevel");
    let at_toplevel = toplevel_canon.as_deref() == Some(canonical_root);
    let git_root_verified = at_toplevel && !is_umbrella_root;
    let common_dir_fingerprint = at_toplevel
        .then(|| rev_path("--git-common-dir"))
        .flatten()
        .and_then(|p| p.to_str().map(|s| axon_core::sha256_hex(s.as_bytes())));
    let (current_head, working_tree_clean) = if git_root_verified {
        let head = git_stdout(canonical_root, &["rev-parse", "--verify", "HEAD^{commit}"])
            .ok()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| is_lower_hex_commit(s));
        let clean = git_stdout(canonical_root, &["status", "--porcelain=v1"])
            .ok()
            .is_some_and(|s| s.trim().is_empty());
        (head, clean)
    } else {
        (None, false)
    };
    let snapshot = LiveGitSnapshot {
        canonical_root_verified: true,
        git_root_verified,
        is_umbrella_root,
        is_linked_worktree,
        current_head,
        working_tree_clean,
        head_drifted: false,
    };
    (snapshot, common_dir_fingerprint)
}

impl SessionBinding {
    pub(super) fn initialize(root: &Path, cfg: SessionBindingConfig) -> Result<Self, String> {
        if cfg.max_cost_tier != "free_pool" {
            return Err("cost_tier_forbidden: only free_pool is permitted".into());
        }
        if cfg.allow_recursion {
            return Err("recursion_forbidden: worker recursion is not permitted".into());
        }
        if let Some(ref project) = cfg.project {
            validate_project_name(project)?;
        }
        if let Some(ref expected) = cfg.expected_head
            && !is_lower_hex_commit(expected)
        {
            return Err("invalid_expected_head: expectedHead must be 40 or 64 lowercase hex chars".into());
        }
        let canonical_root = root
            .canonicalize()
            .map_err(|_| "cannot canonicalize workspace root".to_string())?;
        if !canonical_root.is_dir() || canonical_root.parent().is_none() {
            return Err("workspace root must be a non-root directory".into());
        }
        let root_utf8 = canonical_root
            .to_str()
            .ok_or_else(|| "workspace root is not valid UTF-8".to_string())?;
        let root_fingerprint = axon_core::sha256_hex(root_utf8.as_bytes());
        let strict = cfg.require_git_root
            || cfg.project.is_some()
            || cfg.expected_head.is_some()
            || cfg.worktree_only;
        let (snapshot, common_dir_fingerprint) = probe_git(&canonical_root);
        if strict {
            if snapshot.is_umbrella_root {
                return Err("umbrella_root_forbidden: umbrella directory containing .synoe is rejected".into());
            }
            if !snapshot.git_root_verified {
                return Err("not_a_git_root: workspace root is not a verified git root".into());
            }
            if cfg.worktree_only && !snapshot.is_linked_worktree {
                return Err("worktree_required: workspace root must be a linked git worktree".into());
            }
            if let Some(ref expected) = cfg.expected_head
                && snapshot.current_head.as_deref() != Some(expected.as_str())
            {
                return Err("baseline_head_mismatch: live HEAD does not match configured expectedHead".into());
            }
        }
        let journal_dir = cfg.journal_dir.map(|d| d.canonicalize().unwrap_or(d));
        Ok(Self {
            canonical_root,
            root_fingerprint,
            common_dir_fingerprint,
            project: cfg.project,
            expected_head: cfg.expected_head,
            initial_head: snapshot.current_head,
            require_git_root: cfg.require_git_root,
            worktree_only: cfg.worktree_only,
            auth_expires_at: cfg.auth_expires_at,
            journal_dir,
            writer_enabled: cfg.writer_enabled,
            git_root_verified: snapshot.git_root_verified,
            is_umbrella_root: snapshot.is_umbrella_root,
            is_linked_worktree: snapshot.is_linked_worktree,
            strict,
        })
    }

    pub(super) fn root(&self) -> &Path { &self.canonical_root }
    pub(super) fn root_fingerprint(&self) -> &str { &self.root_fingerprint }
    pub(super) fn common_dir_fingerprint(&self) -> Option<&str> { self.common_dir_fingerprint.as_deref() }
    pub(super) fn project(&self) -> Option<&str> { self.project.as_deref() }
    pub(super) fn initial_head(&self) -> Option<&str> { self.initial_head.as_deref() }
    pub(super) fn live_head(&self) -> Option<String> { probe_git(&self.canonical_root).0.current_head }
    pub(super) fn journal_dir(&self) -> Option<&Path> { self.journal_dir.as_deref() }
    pub(super) fn writer_enabled(&self) -> bool { self.writer_enabled }
    pub(super) fn auth_expires_at(&self) -> Option<u64> { self.auth_expires_at }
    pub(super) fn is_strict(&self) -> bool { self.strict }
    pub(super) fn git_root_verified(&self) -> bool { self.git_root_verified }
    pub(super) fn is_umbrella_root(&self) -> bool { self.is_umbrella_root }
    pub(super) fn is_linked_worktree(&self) -> bool { self.is_linked_worktree }

    pub(super) fn now_unix_sec() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
    }

    pub(super) fn preflight_check(
        &self,
        req: &PhaseBindingCheck,
        now_sec: u64,
    ) -> Result<LiveGitSnapshot, BindingViolation> {
        if req.attempted_root_override {
            return Err(BindingViolation::new("root_override_forbidden", "requests may not override the session-bound workspace root"));
        }
        if self.auth_expires_at.is_some_and(|exp| now_sec >= exp)
            || req.expires_at.is_some_and(|exp| now_sec >= exp)
        {
            return Err(BindingViolation::new("authorization_expired", "session or phase authorization has expired"));
        }
        if req.requires_writer && !self.writer_enabled {
            return Err(BindingViolation::new("writer_capability_disabled", "writer tasks require an enabled writer lane"));
        }
        if let Some(req_project) = req.project.as_deref()
            && self.project.as_deref() != Some(req_project)
        {
            return Err(BindingViolation::new("project_scope_mismatch", "request project does not match the session-bound project"));
        }
        let (mut live, _) = probe_git(&self.canonical_root);
        let scoped = req.project.is_some() || req.expected_head.is_some();
        if (self.is_umbrella_root || live.is_umbrella_root) && (self.strict || scoped) {
            return Err(BindingViolation::new("umbrella_root_forbidden", "umbrella directory containing .synoe is forbidden"));
        }
        if (self.strict || req.expected_head.is_some()) && !live.git_root_verified {
            return Err(BindingViolation::new("not_a_git_root", "workspace root is not a verified git repository root"));
        }
        if self.worktree_only && !live.is_linked_worktree {
            return Err(BindingViolation::new("worktree_required", "workspace root must be a linked git worktree"));
        }
        let mismatch = |want: Option<&str>| want.is_some_and(|w| live.current_head.as_deref() != Some(w));
        live.head_drifted = mismatch(self.initial_head.as_deref())
            || mismatch(self.expected_head.as_deref())
            || mismatch(req.expected_head.as_deref());
        if live.head_drifted {
            return Err(BindingViolation::new("baseline_head_mismatch", "live HEAD drifted from session baseline or request expectedHead"));
        }
        Ok(live)
    }

    pub(super) fn status_payload(&self, now_sec: u64, mode: &str, hard_cap_supported: bool) -> Value {
        let (mut live, _) = probe_git(&self.canonical_root);
        let mismatch = |want: Option<&str>| want.is_some_and(|w| live.current_head.as_deref() != Some(w));
        live.head_drifted = mismatch(self.initial_head.as_deref())
            || mismatch(self.expected_head.as_deref());
        let auth_expired = self.auth_expires_at.is_some_and(|exp| now_sec >= exp);
        json!({
            "sessionBinding": {
                "project": self.project,
                "rootFingerprint": self.root_fingerprint,
                "commonDirFingerprint": self.common_dir_fingerprint,
                "canonicalRootVerified": true,
                "gitRootVerified": live.git_root_verified,
                "isUmbrellaRoot": live.is_umbrella_root,
                "isLinkedWorktree": live.is_linked_worktree,
                "strict": self.strict,
                "requireGitRoot": self.require_git_root,
                "worktreeOnly": self.worktree_only,
                "initialHead": self.initial_head,
                "currentHead": live.current_head,
                "headDrifted": live.head_drifted,
                "workingTreeClean": live.working_tree_clean,
                "expectedHead": self.expected_head,
                "writerEnabled": self.writer_enabled,
                "journalConfigured": self.journal_dir.is_some(),
                "authExpiresAt": self.auth_expires_at,
                "authExpired": auth_expired,
                "authorizationScope": {
                    "maxCostTier": "free_pool",
                    "writerEnabled": self.writer_enabled,
                    "allowRecursion": false,
                    "expiresAt": self.auth_expires_at,
                    "expired": auth_expired
                },
                "maxCostTier": "free_pool",
                "allowRecursion": false,
                "mode": mode
            },
            "capabilities": {
                "contractVersion": CONTRACT_VERSION,
                "supportedTools": ["axon_status", "axon_scan", "axon_dispatch", "axon_job_status", "axon_phase"],
                "phaseFieldMap": {
                    "project": "project", "goalId": "phaseId", "runId": "runId",
                    "attemptId": "attemptId", "epoch": "epoch", "expectedHead": "expectedHead",
                    "idempotencyKey": "idempotencyKey", "expiresAt": "expiresAt",
                    "async": "async", "executionSource": "executionSource"
                },
                "supportedFields": [
                    "mode", "tasks", "goal", "acceptanceCriteria", "contextFiles", "writableFiles",
                    "maxTasks", "maxCostTier", "maxRetries", "plannerModel", "workerModel",
                    "reviewerModel", "lockWorkerModel", "frozenContext", "stopConditions",
                    "maxTotalTokens", "phaseId", "requireHardTokenCap", "retryDeadlineMs", "role",
                    "files", "query", "ownedFiles", "maxLaps", "project", "goalId", "runId",
                    "attemptId", "epoch", "expectedHead", "idempotencyKey", "expiresAt", "async",
                    "executionSource"
                ],
                "unsupportedFields": [
                    "workspaceKey", "repoRoot", "cwd", "worktreePath", "workspace", "root",
                    "allowRecursion", "recursion", "autoMerge", "networkAccess", "paidTier",
                    "allowPaid", "fallbackToDispatch"
                ],
                "limits": {
                    "maxTasks": MAX_TASKS,
                    "maxOwnedFiles": MAX_OWNED_FILES,
                    "maxContextFiles": MAX_CONTEXT_FILES,
                    "maxAcceptanceCriteria": MAX_ACCEPTANCE_CRITERIA,
                    "maxPromptBytes": MAX_PROMPT_BYTES,
                    "maxRetries": MAX_RETRIES,
                    "maxTotalTokensSupported": true,
                    "hardTokenCapGuaranteed": hard_cap_supported,
                    "syncDirectReturnSupported": true,
                    "asyncPhaseSupported": true
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn run_git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .args(args)
            .output()
            .expect("git command should run");
        assert!(out.status.success(), "git {:?} failed", args);
        String::from_utf8(out.stdout).expect("utf8").trim().to_owned()
    }

    fn init_repo() -> (TempDir, String) {
        let dir = TempDir::new().expect("tempdir");
        run_git(dir.path(), &["init", "-b", "main"]);
        fs::write(dir.path().join("README.md"), "hello\n").expect("write");
        run_git(dir.path(), &["add", "."]);
        run_git(dir.path(), &["commit", "-m", "init"]);
        let head = run_git(dir.path(), &["rev-parse", "HEAD"]);
        (dir, head)
    }

    #[test]
    fn legacy_mode_allows_non_git_tempdir() {
        let dir = TempDir::new().expect("tempdir");
        let bind = SessionBinding::initialize(dir.path(), SessionBindingConfig::default())
            .expect("legacy binding should succeed");
        assert!(!bind.is_strict() && !bind.git_root_verified());
        assert!(!bind.is_umbrella_root() && !bind.is_linked_worktree());
        assert!(bind.initial_head().is_none());
        let snap = bind.preflight_check(&PhaseBindingCheck::default(), 100).expect("ok");
        assert!(!snap.git_root_verified);
        let payload = bind.status_payload(100, "local_only", false);
        assert_eq!(payload["capabilities"]["contractVersion"], CONTRACT_VERSION);
        assert_eq!(payload["capabilities"]["limits"]["maxTasks"], 32);
        assert_eq!(payload["capabilities"]["limits"]["hardTokenCapGuaranteed"], false);
        assert!(!payload.to_string().contains(&dir.path().display().to_string()));
    }

    #[test]
    fn strict_rejects_umbrella_dir_and_non_git_dir() {
        let umbrella = TempDir::new().expect("tempdir");
        fs::create_dir_all(umbrella.path().join(".synoe")).expect("mkdir");
        fs::write(umbrella.path().join(".synoe/projects.json"), "{}").expect("write");
        let err = SessionBinding::initialize(
            umbrella.path(),
            SessionBindingConfig { require_git_root: true, ..Default::default() },
        )
        .expect_err("umbrella must fail");
        assert!(err.starts_with("umbrella_root_forbidden"));

        let plain = TempDir::new().expect("tempdir");
        let err = SessionBinding::initialize(
            plain.path(),
            SessionBindingConfig { require_git_root: true, ..Default::default() },
        )
        .expect_err("non-git must fail");
        assert!(err.starts_with("not_a_git_root"));
    }

    #[test]
    fn rejects_paid_tier_and_recursion_at_startup() {
        let dir = TempDir::new().expect("tempdir");
        let err = SessionBinding::initialize(
            dir.path(),
            SessionBindingConfig { max_cost_tier: "paid".into(), ..Default::default() },
        )
        .expect_err("paid tier must fail");
        assert!(err.starts_with("cost_tier_forbidden"));
        let err = SessionBinding::initialize(
            dir.path(),
            SessionBindingConfig { allow_recursion: true, ..Default::default() },
        )
        .expect_err("recursion must fail");
        assert!(err.starts_with("recursion_forbidden"));
    }

    #[test]
    fn linked_worktree_head_drift_and_expiry() {
        let (repo, head) = init_repo();
        let wt_parent = TempDir::new().expect("wt parent");
        let wt_path = wt_parent.path().join("linked-wt");
        let wt_str = wt_path.to_str().expect("utf8");
        run_git(repo.path(), &["worktree", "add", "-b", "wt-branch", wt_str]);

        let err = SessionBinding::initialize(
            repo.path(),
            SessionBindingConfig { worktree_only: true, ..Default::default() },
        )
        .expect_err("main repo is not a linked worktree");
        assert!(err.starts_with("worktree_required"));

        let bind = SessionBinding::initialize(
            &wt_path,
            SessionBindingConfig {
                project: Some("axon".into()),
                expected_head: Some(head),
                require_git_root: true,
                worktree_only: true,
                auth_expires_at: Some(500),
                writer_enabled: true,
                ..Default::default()
            },
        )
        .expect("linked worktree should bind");
        assert!(bind.is_linked_worktree() && bind.git_root_verified());
        assert!(bind.common_dir_fingerprint().is_some());

        assert_eq!(
            bind.preflight_check(&PhaseBindingCheck::default(), 500).unwrap_err().reason_code,
            "authorization_expired"
        );
        assert_eq!(
            bind.preflight_check(
                &PhaseBindingCheck { project: Some("other".into()), ..Default::default() },
                100,
            )
            .unwrap_err()
            .reason_code,
            "project_scope_mismatch"
        );
        assert_eq!(
            bind.preflight_check(
                &PhaseBindingCheck { attempted_root_override: true, ..Default::default() },
                100,
            )
            .unwrap_err()
            .reason_code,
            "root_override_forbidden"
        );

        fs::write(wt_path.join("README.md"), "changed\n").expect("write");
        run_git(&wt_path, &["add", "."]);
        run_git(&wt_path, &["commit", "-m", "drift"]);
        assert_eq!(
            bind.preflight_check(&PhaseBindingCheck::default(), 100).unwrap_err().reason_code,
            "baseline_head_mismatch"
        );
        let _ = Command::new("git")
            .current_dir(repo.path())
            .args(["worktree", "remove", "--force", wt_str])
            .output();
    }
}
