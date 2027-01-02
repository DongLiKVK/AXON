//! Candidates only. Git runs against a trusted, stable local repository, never model arguments.
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use uuid::Uuid;

pub(super) const PREPARE_SUFFIX: &str = "\nReturn ONLY JSON {\"files\":[{\"path\":\"relative/path\",\"content\":\"complete new text\"}]}. No commands, markdown or extra fields. Only changed files from ownedFiles: ";
const PREPARE_REPLACE_SUFFIX: &str = "\nReturn ONLY JSON {\"edits\":[{\"path\":\"relative/path\",\"old\":\"exact unique existing snippet\",\"new\":\"replacement text\"}]}. Each old snippet must match verbatim and uniquely in the target file, and old must differ from new. No commands, markdown or extra fields. Only changed files from ownedFiles: ";

type Result<T> = std::result::Result<T, String>;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Baseline {
    root: PathBuf,
    common: PathBuf,
    head: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    files: Vec<Edit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    path: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplaceReply {
    edits: Vec<ReplaceEdit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplaceEdit {
    path: String,
    old: String,
    new: String,
}

pub(super) fn strip_optional_json_fence(text: &str) -> &str {
    let trimmed = text.trim();
    let Some(after_open) = trimmed.strip_prefix("```") else {
        return trimmed;
    };
    let Some(nl) = after_open.find('\n') else {
        return trimmed;
    };
    let lang = after_open[..nl].trim();
    if !lang.is_empty() && !lang.eq_ignore_ascii_case("json") {
        return trimmed;
    }
    let body = &after_open[nl + 1..];
    let Some(inner) = body.strip_suffix("```") else {
        return trimmed;
    };
    inner.trim()
}

fn parse(text: &str) -> Result<Vec<Edit>> {
    // Serde structs alone also accept positional arrays. Require named fields,
    // then deserialize directly from the wire to catch duplicate JSON keys.
    let shape: Value = serde_json::from_str(text).map_err(|_| "invalid writer JSON")?;
    if !shape["files"]
        .as_array()
        .is_some_and(|a| (1..=32).contains(&a.len()) && a.iter().all(Value::is_object))
    {
        return Err("expected nonempty files array of objects".into());
    }
    let reply: Reply = serde_json::from_str(text).map_err(|_| "invalid writer fields")?;
    if reply
        .files
        .iter()
        .any(|e| e.content.trim().is_empty() || e.content.contains('\0'))
    {
        return Err("expected nonblank text files".into());
    }
    Ok(reply.files)
}

fn parse_replacements(text: &str) -> Result<Vec<ReplaceEdit>> {
    let clean = strip_optional_json_fence(text);
    let shape: Value = serde_json::from_str(clean).map_err(|_| "invalid writer JSON")?;
    if !shape.is_object() {
        return Err("invalid writer JSON".into());
    }
    if !shape["edits"]
        .as_array()
        .is_some_and(|a| (1..=32).contains(&a.len()) && a.iter().all(Value::is_object))
    {
        return Err("expected nonempty edits array of objects".into());
    }
    let reply: ReplaceReply =
        serde_json::from_str(clean).map_err(|_| "invalid writer edit fields")?;
    for edit in &reply.edits {
        if edit.old.is_empty() {
            return Err("writer edit old snippet must be nonempty".into());
        }
        if edit.old == edit.new {
            return Err("writer edit no-op".into());
        }
        if edit.old.contains('\0') || edit.new.contains('\0') {
            return Err("writer edit contains null byte".into());
        }
    }
    Ok(reply.edits)
}

fn apply_single_replacement(content: &str, old: &str, new: &str) -> Result<String> {
    match content.matches(old).count() {
        1 => return Ok(content.replacen(old, new, 1)),
        n if n > 1 => return Err("replacement target ambiguous".into()),
        _ => {}
    }
    if content.contains("\r\n") && old.contains('\n') && !old.contains("\r\n") {
        let old_crlf = old.replace('\n', "\r\n");
        let new_crlf = if new.contains('\n') && !new.contains("\r\n") {
            new.replace('\n', "\r\n")
        } else {
            new.to_owned()
        };
        match content.matches(&old_crlf).count() {
            1 => return Ok(content.replacen(&old_crlf, &new_crlf, 1)),
            n if n > 1 => return Err("replacement target ambiguous".into()),
            _ => {}
        }
    }
    Err("replacement target not found".into())
}

pub(super) fn overlaps(a: &str, b: &str) -> bool {
    let (a, b) = (a.to_ascii_lowercase(), b.to_ascii_lowercase());
    Path::new(&a).starts_with(&b) || Path::new(&b).starts_with(&a)
}

fn check(root: &Path, name: &str) -> Result<()> {
    let mut cursor = root.to_owned();
    for part in name.split('/') {
        let upper = part.to_ascii_uppercase();
        let device = upper.split('.').next().unwrap_or_default();
        if part.is_empty()
            || part.starts_with('.')
            || part.ends_with('.')
            || !part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || matches!(device, "NUL" | "PRN" | "AUX" | "CON")
            || ((device.starts_with("COM") || device.starts_with("LPT"))
                && device.len() == 4
                && device.as_bytes()[3].is_ascii_digit())
        {
            return Err("unsafe writer path".into());
        }
        let parent = cursor.clone();
        cursor.push(part);
        match fs::symlink_metadata(&cursor) {
            Ok(meta) => {
                if meta.is_symlink() || (!meta.is_dir() && !meta.is_file()) {
                    return Err("unsafe writer target".into());
                }
                #[cfg(unix)]
                if meta.is_file() && std::os::unix::fs::MetadataExt::nlink(&meta) != 1 {
                    return Err("hardlink forbidden".into());
                }
                let exact = fs::read_dir(parent)
                    .map_err(|_| "cannot inspect parent")?
                    .any(|entry| entry.is_ok_and(|e| e.file_name() == part));
                if !exact {
                    return Err("ambiguous filename".into());
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(_) => return Err("cannot inspect target".into()),
        }
    }
    if super::scan::owned_path(root, name).as_deref() != Ok(name) {
        return Err("invalid writer target or link".into());
    }
    Ok(())
}

fn validate(root: &Path, names: &[String]) -> Result<()> {
    if !(1..=32).contains(&names.len()) {
        return Err("expected 1 to 32 files".into());
    }
    for (i, name) in names.iter().enumerate() {
        check(root, name)?;
        if names[..i].iter().any(|other| overlaps(name, other)) {
            return Err("duplicate or overlapping files".into());
        }
    }
    Ok(())
}

// Keep canonical paths for filesystem operations. Git for Windows needs DOS/UNC syntax.
fn windows_path(raw: &str) -> Result<String> {
    let path = if let Some(tail) = raw.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{tail}")
    } else {
        raw.strip_prefix(r"\\?\").unwrap_or(raw).to_owned()
    };
    let tail = if let Some(unc) = path.strip_prefix(r"\\") {
        if unc.split('\\').count() < 2 {
            return Err("invalid UNC path".into());
        }
        unc
    } else if path.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && path.get(1..3) == Some(":\\")
    {
        &path[3..]
    } else {
        return Err("unsupported Git path prefix".into());
    };
    if tail.split('\\').any(|s| {
        s.is_empty()
            || s.ends_with(['.', ' '])
            || s.contains([':', '/', '?', '*', '"', '<', '>', '|'])
            || s.chars().any(char::is_control)
    }) {
        return Err("ambiguous Git path".into());
    }
    Ok(path)
}

fn git_path(path: &Path) -> Result<String> {
    let raw = path.to_str().ok_or("non UTF-8 Git path")?;
    if cfg!(windows) {
        windows_path(raw)
    } else {
        Ok(raw.to_owned())
    }
}

fn diagnostic(stage: &str, code: Option<i32>, stderr: &[u8]) -> String {
    let msg = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    let reason = [
        "permission denied",
        "already exists",
        "already registered",
        "not a git repository",
        "invalid path",
        "unable to create",
        "cannot create",
        "could not create",
        "filename too long",
        "no such file or directory",
        "dubious ownership",
        "no space left",
        "invalid reference",
    ]
    .into_iter()
    .find(|s| msg.contains(s))
    .unwrap_or("Git operation rejected");
    format!(
        "git {stage}: exit {} ({reason})",
        code.map_or("signal".into(), |c| c.to_string())
    )
}

fn git(root: &Path, stage: &str, args: &[&str]) -> Result<String> {
    let mut cmd = Command::new("git");
    axon_store::worktree_git::hide_console_window(&mut cmd);
    for (key, _) in std::env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
        {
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
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "submodule.recurse=false",
            "-c",
            "core.untrackedCache=false",
        ])
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("git {stage}: launch failed ({:?})", e.kind()))?;
    if !out.status.success() {
        return Err(diagnostic(stage, out.status.code(), &out.stderr));
    }
    String::from_utf8(out.stdout).map_err(|_| format!("git {stage}: invalid output"))
}

fn canonical(path: &Path) -> Result<PathBuf> {
    path.canonicalize()
        .map_err(|_| "cannot resolve workspace identity".into())
}

fn changes(root: &Path) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
    let raw = git(
        root,
        "status",
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )?;
    let (mut tracked, mut new) = (BTreeSet::new(), BTreeSet::new());
    for line in raw.split_terminator('\0') {
        if let Some(path) = line.strip_prefix(" M ") {
            tracked.insert(path.to_owned());
        } else if let Some(path) = line.strip_prefix("?? ") {
            new.insert(path.to_owned());
        } else {
            return Err("unexpected Git status".into());
        }
    }
    Ok((tracked, new))
}

// Porcelain can report M for a CRLF checkout rewritten with equivalent LF text.
// Require actual line changes (or a binary diff) for every tracked path.
fn tracked_diff(root: &Path) -> Result<BTreeSet<String>> {
    let raw = git(
        root,
        "diff",
        &[
            "diff",
            "--numstat",
            "-z",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--ignore-submodules=none",
            "HEAD",
            "--",
        ],
    )?;
    let mut paths = BTreeSet::new();
    for record in raw.split_terminator('\0') {
        let mut fields = record.splitn(3, '\t');
        let (Some(added), Some(removed), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            return Err("unexpected Git numstat".into());
        };
        if (added, removed) != ("-", "-") {
            let a = added.parse::<u64>().map_err(|_| "invalid Git additions")?;
            let d = removed
                .parse::<u64>()
                .map_err(|_| "invalid Git deletions")?;
            if a == 0 && d == 0 {
                return Err("no content change".into());
            }
        }
        if path.is_empty() || !paths.insert(path.to_owned()) {
            return Err("unexpected Git diff path".into());
        }
    }
    Ok(paths)
}

impl Baseline {
    pub(super) fn capture(path: &Path) -> Result<Self> {
        let root = canonical(path)?;
        let resolve = |flag: &str| -> Result<PathBuf> {
            let text = git(
                &root,
                "identity",
                &["rev-parse", "--path-format=absolute", flag],
            )?;
            canonical(Path::new(text.trim_end_matches(['\r', '\n'])))
        };
        if resolve("--show-toplevel")? != root || root.parent().is_none() {
            return Err("expected Git workspace root".into());
        }
        let common = resolve("--git-common-dir")?;
        let head = git(&root, "HEAD", &["rev-parse", "--verify", "HEAD^{commit}"])?;
        let head = head.trim().to_owned();
        if !matches!(head.len(), 40 | 64) || !head.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("invalid HEAD".into());
        }
        Ok(Self { root, common, head })
    }

    fn clean(&self) -> Result<()> {
        if Self::capture(&self.root)? != *self || changes(&self.root)? != Default::default() {
            return Err("workspace changed or not clean".into());
        }
        Ok(())
    }

    pub(super) fn head(&self) -> &str {
        &self.head
    }

    pub(super) fn journal(&self, key: &str) -> PathBuf {
        self.common.join(format!("axon-frozen-{key}"))
    }

    pub(super) fn recheck_candidate(&self, path: &Path, names: &[String]) -> Result<()> {
        let root = canonical(path)?;
        if root == self.root || git_path(&root)? != path.to_str().ok_or("invalid candidate path")? {
            return Err("invalid candidate root".into());
        }
        self.candidate(&root)?;
        validate(&root, names)?;
        let (tracked, new) = changes(&root)?;
        if tracked_diff(&root)? != tracked
            || tracked.into_iter().chain(new).collect::<BTreeSet<_>>()
                != names.iter().cloned().collect()
        {
            return Err("candidate diff changed".into());
        }
        Ok(())
    }

    pub(super) fn authorize(&self, owned: &[String]) -> Result<()> {
        self.clean()?;
        validate(&self.root, owned)?;
        for name in owned {
            let entry = git(
                &self.root,
                "baseline entry",
                &["ls-tree", "-z", &self.head, "--", name],
            )?;
            let exists = self
                .root
                .join(name)
                .try_exists()
                .map_err(|_| "cannot inspect baseline")?;
            if exists != !entry.is_empty()
                || (exists && !(entry.starts_with("100644 ") || entry.starts_with("100755 ")))
            {
                return Err("not a regular baseline file or new path".into());
            }
        }
        Ok(())
    }

    pub(super) fn prepare_suffix_len(owned: &[String]) -> usize {
        PREPARE_SUFFIX.len() + json!(owned).to_string().len()
    }

    pub(super) fn prepare(&self, owned: &[String], prompt: &mut String) -> Result<()> {
        self.authorize(owned)?;
        prompt.push_str(PREPARE_SUFFIX);
        prompt.push_str(&json!(owned).to_string());
        Ok(())
    }

    #[allow(dead_code)]
    pub(super) fn prepare_replace_suffix_len(owned: &[String]) -> usize {
        PREPARE_REPLACE_SUFFIX.len() + json!(owned).to_string().len()
    }

    pub(super) fn prepare_replace(&self, owned: &[String], prompt: &mut String) -> Result<()> {
        self.authorize(owned)?;
        prompt.push_str(PREPARE_REPLACE_SUFFIX);
        prompt.push_str(&json!(owned).to_string());
        Ok(())
    }

    fn candidate(&self, root: &Path) -> Result<Baseline> {
        let other = Self::capture(root)?;
        if other.root != root
            || other.common != self.common
            || other.head != self.head
            || !root.join(".git").is_file()
        {
            return Err("worktree identity mismatch".into());
        }
        Ok(other)
    }

    pub(super) fn deliver(&self, owned: &[String], text: &str) -> Result<Value> {
        let edits = parse(text)?;
        let names: Vec<_> = edits.iter().map(|e| e.path.clone()).collect();
        if names.iter().any(|n| !owned.contains(n)) {
            return Err("writer output outside ownedFiles".into());
        }
        self.authorize(owned)?;
        validate(&self.root, &names)?;
        let temp = canonical(&std::env::temp_dir())?;
        if temp.starts_with(&self.root) || temp.starts_with(&self.common) {
            return Err("temporary location inside workspace".into());
        }
        let parent = temp.join(format!("axon-{}", Uuid::new_v4()));
        let root = parent.join("candidate");
        let path = git_path(&root)?;
        #[cfg(unix)]
        let reserved = std::os::unix::fs::DirBuilderExt::mode(&mut fs::DirBuilder::new(), 0o700)
            .create(&parent);
        #[cfg(not(unix))]
        let reserved = fs::create_dir(&parent);
        reserved.map_err(|_| "cannot reserve worktree directory")?;
        let result = (|| {
            git(
                &self.root,
                "worktree add",
                &["worktree", "add", "--detach", "--quiet", &path, &self.head],
            )?;
            let tree = self.candidate(&root)?;
            tree.authorize(owned)?;
            for edit in &edits {
                check(&root, &edit.path)?;
                let target = root.join(&edit.path);
                fs::create_dir_all(target.parent().ok_or("invalid parent")?)
                    .map_err(|_| "create parent failed")?;
                check(&root, &edit.path)?;
                let mut file = if target.exists() {
                    fs::OpenOptions::new()
                        .write(true)
                        .truncate(true)
                        .open(target)
                } else {
                    fs::File::create_new(target)
                }
                .map_err(|_| "open candidate failed")?;
                file.write_all(edit.content.as_bytes())
                    .and_then(|_| file.sync_all())
                    .map_err(|_| "write candidate failed")?;
            }
            self.clean()?;
            self.candidate(&root)?;
            validate(&root, &names)?;
            let (tracked, new) = changes(&root)?;
            if tracked_diff(&root)? != tracked {
                return Err("no change or unexpected tracked changes".into());
            }
            let actual: BTreeSet<_> = tracked.into_iter().chain(new).collect();
            if actual != names.into_iter().collect() {
                return Err("no change or unexpected worktree changes".into());
            }
            Ok(
                json!({"status":"completed", "role":"writer", "verified":false,
                "isolation":"worktree", "keepWorktree":true, "worktreePath":path,
                "changedFiles":actual, "baseHead":self.head, "output":"Candidate retained for independent review; not applied."}),
            )
        })();
        if result.is_err() {
            // Never recursively delete an unrecognized directory or prune other registrations.
            if self.candidate(&root).is_ok() {
                let _ = git(
                    &self.root,
                    "worktree remove",
                    &["worktree", "remove", "--force", &path],
                );
            }
            let _ = fs::remove_dir(parent);
        }
        result
    }

    pub(super) fn deliver_replacements(&self, owned: &[String], text: &str) -> Result<Value> {
        let edits = parse_replacements(text)?;
        if edits.iter().any(|e| !owned.contains(&e.path)) {
            return Err("writer output outside ownedFiles".into());
        }
        let mut unique = BTreeSet::new();
        for edit in &edits {
            unique.insert(edit.path.clone());
        }
        let names: Vec<String> = unique.into_iter().collect();
        self.authorize(owned)?;
        validate(&self.root, &names)?;
        let temp = canonical(&std::env::temp_dir())?;
        if temp.starts_with(&self.root) || temp.starts_with(&self.common) {
            return Err("temporary location inside workspace".into());
        }
        let parent = temp.join(format!("axon-{}", Uuid::new_v4()));
        let root = parent.join("candidate");
        let path = git_path(&root)?;
        #[cfg(unix)]
        let reserved = std::os::unix::fs::DirBuilderExt::mode(&mut fs::DirBuilder::new(), 0o700)
            .create(&parent);
        #[cfg(not(unix))]
        let reserved = fs::create_dir(&parent);
        reserved.map_err(|_| "cannot reserve worktree directory")?;
        let result = (|| {
            git(
                &self.root,
                "worktree add",
                &["worktree", "add", "--detach", "--quiet", &path, &self.head],
            )?;
            let tree = self.candidate(&root)?;
            tree.authorize(owned)?;
            let mut originals: BTreeMap<String, String> = BTreeMap::new();
            let mut buffers: BTreeMap<String, String> = BTreeMap::new();
            for edit in &edits {
                check(&root, &edit.path)?;
                if !buffers.contains_key(&edit.path) {
                    let target = root.join(&edit.path);
                    let raw = fs::read_to_string(&target)
                        .map_err(|_| "cannot read replacement target")?;
                    originals.insert(edit.path.clone(), raw.clone());
                    buffers.insert(edit.path.clone(), raw);
                }
                let current = buffers
                    .get(&edit.path)
                    .ok_or("cannot read replacement target")?;
                let next = apply_single_replacement(current, &edit.old, &edit.new)?;
                buffers.insert(edit.path.clone(), next);
            }
            for (rel, updated) in &buffers {
                if updated.trim().is_empty() || updated.contains('\0') {
                    return Err("expected nonblank text files".into());
                }
                if originals.get(rel).is_some_and(|orig| orig == updated) {
                    return Err("writer edit no-op".into());
                }
                check(&root, rel)?;
                let target = root.join(rel);
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .truncate(true)
                    .open(target)
                    .map_err(|_| "open candidate failed")?;
                file.write_all(updated.as_bytes())
                    .and_then(|_| file.sync_all())
                    .map_err(|_| "write candidate failed")?;
            }
            self.clean()?;
            self.candidate(&root)?;
            validate(&root, &names)?;
            let (tracked, new) = changes(&root)?;
            if tracked_diff(&root)? != tracked {
                return Err("no change or unexpected tracked changes".into());
            }
            let actual: BTreeSet<_> = tracked.into_iter().chain(new).collect();
            if actual != names.into_iter().collect() {
                return Err("no change or unexpected worktree changes".into());
            }
            Ok(
                json!({"status":"completed", "role":"writer", "verified":false,
                "isolation":"worktree", "keepWorktree":true, "worktreePath":path,
                "changedFiles":actual, "baseHead":self.head, "output":"Candidate retained for independent review; not applied."}),
            )
        })();
        if result.is_err() {
            // Never recursively delete an unrecognized directory or prune other registrations.
            if self.candidate(&root).is_ok() {
                let _ = git(
                    &self.root,
                    "worktree remove",
                    &["worktree", "remove", "--force", &path],
                );
            }
            let _ = fs::remove_dir(parent);
        }
        result
    }
}

#[cfg(test)]
#[path = "native_writer_tests.rs"]
mod tests;
