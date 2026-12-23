//! Candidates only. Git runs against a trusted, stable local repository, never model arguments.
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use uuid::Uuid;

const PREPARE_SUFFIX: &str = "\nReturn ONLY JSON {\"files\":[{\"path\":\"relative/path\",\"content\":\"complete new text\"}]}. No commands, markdown or extra fields. Only changed files from ownedFiles: ";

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

    fn authorize(&self, owned: &[String]) -> Result<()> {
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
}

#[cfg(test)]
mod tests {
    use super::super::{Options, native::NativePool, pool::Pool};
    use super::*;
    use std::{
        io::{BufRead, BufReader, Read},
        net::TcpListener,
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn explicit_opt_in_only() {
        use clap::{Args, FromArgMatches};
        let parse = |args: &[&str]| {
            let matches = Options::augment_args(clap::Command::new("mcp")).try_get_matches_from(
                ["mcp", "--workspace", "."]
                    .into_iter()
                    .chain(args.iter().copied()),
            )?;
            Options::from_arg_matches(&matches)
        };
        let slot = ["--free-model", "8000/test"];
        assert!(!parse(&slot).unwrap().native_writer);
        assert!(
            parse(&[slot[0], slot[1], "--native-writer"])
                .unwrap()
                .native_writer
        );
        assert!(parse(&["--native-writer"]).is_err());
        for flag in ["--worker", "--allow-writer"] {
            assert!(parse(&[slot[0], slot[1], flag]).is_err());
            assert!(parse(&[slot[0], slot[1], "--native-writer", flag]).is_err());
        }
        assert!(parse(&["--pool-port", "8000", "--native-writer"]).is_err());
        let native = NativePool::new(&["8000/test".into()]).unwrap();
        assert_eq!(native.status()["writerEnabled"], false);
        let mut pool = Pool::new(PathBuf::from("."), None, false, false, Some(native));
        assert!(
            pool.execute(
                "axon_dispatch",
                json!({"prompt":"x","role":"writer","ownedFiles":["x"]})
            )
            .is_err()
        );
    }

    #[test]
    fn windows_git_paths_and_safe_diagnostics() {
        assert_eq!(windows_path(r"\\?\C:\dev\repo").unwrap(), r"C:\dev\repo");
        assert_eq!(
            windows_path(r"\\?\UNC\host\share\a").unwrap(),
            r"\\host\share\a"
        );
        for bad in [r"\\?\GLOBALROOT\x", r"\\.\disk", r"C:foo", r"\\?\C:\bad.\x"] {
            assert!(windows_path(bad).is_err());
        }
        assert_eq!(
            diagnostic(
                "worktree add",
                Some(128),
                b"fatal: /private/path: Permission denied"
            ),
            "git worktree add: exit 128 (permission denied)"
        );
    }

    #[test]
    fn strict_paths_and_reply() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in [
            "",
            "../x",
            "a/../x",
            "*",
            "/x",
            "a//b",
            "C:/foo",
            r"\\server\x",
            "a/.GiT/config",
            "foo.",
            "aux.txt",
            "x:y",
            "x ",
            "a\\b",
            "git~1",
            "a/[x]",
        ] {
            assert!(check(root, name).is_err(), "{name}");
        }
        for name in ["a", "A", "a/b"] {
            assert!(validate(root, &["a".into(), name.into()]).is_err());
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(root, root.join("link")).unwrap();
            assert!(check(root, "link").is_err());
            assert!(check(root, "link/file").is_err());
        }
        for bad in [
            "",
            "bad",
            "{}",
            r#"{"files":[]}"#,
            r#"{"files":[["a","b"]]}"#,
            r#"{"files":[{"path":"a","content":" "}]}"#,
            r#"{"files":[{"path":"a","path":"b","content":"c"}]}"#,
            r#"{"files":[{"path":"a","content":"b","cmd":"x"}]}"#,
        ] {
            assert!(parse(bad).is_err());
        }
    }

    fn fixture() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        assert!(Baseline::capture(root).is_err());
        git(root, "init", &["init", "-q"]).unwrap();
        assert!(Baseline::capture(root).is_err());
        fs::write(root.join("a.rs"), "old").unwrap();
        git(root, "add", &["add", "a.rs"]).unwrap();
        git(
            root,
            "commit",
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "--no-gpg-sign",
                "-qm",
                "fixture",
            ],
        )
        .unwrap();
        dir
    }

    #[test]
    fn rejects_noop_duplicate_and_stale_baseline() {
        let dir = fixture();
        let root = dir.path();
        let mut base = Baseline::capture(root).unwrap();
        let files = ["a.rs".to_owned()];
        let entry = json!({"path":"a.rs","content":"old"});
        let before = git(root, "list", &["worktree", "list", "--porcelain"]).unwrap();
        for edits in [json!([entry]), json!([entry, entry])] {
            assert!(
                base.deliver(&files, &json!({"files":edits}).to_string())
                    .is_err()
            );
        }
        assert_eq!(
            before,
            git(root, "list", &["worktree", "list", "--porcelain"]).unwrap()
        );
        fs::create_dir(root.join("sub")).unwrap();
        assert!(Baseline::capture(&root.join("sub")).is_err());
        base.head.clear();
        assert!(base.authorize(&files).is_err());
    }

    #[test]
    fn autocrlf_requires_real_diff_for_each_tracked_edit() {
        let dir = fixture();
        let root = dir.path();
        git(
            root,
            "autocrlf",
            &["config", "--local", "core.autocrlf", "true"],
        )
        .unwrap();
        fs::write(root.join("ok.txt"), b"old\n").unwrap();
        git(root, "add", &["add", "ok.txt"]).unwrap();
        git(
            root,
            "commit",
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "--no-gpg-sign",
                "-qm",
                "LF fixture",
            ],
        )
        .unwrap();
        let base = Baseline::capture(root).unwrap();
        let owned = ["ok.txt".to_owned(), "a.rs".to_owned(), "new.txt".to_owned()];
        let list = || git(root, "list", &["worktree", "list", "--porcelain"]).unwrap();
        let before = list();
        let unchanged = json!({"path":"ok.txt","content":"old\n"});
        let changed = json!({"path":"a.rs","content":"updated\n"});
        let created = json!({"path":"new.txt","content":"created\n"});
        for files in [json!([unchanged]), json!([changed, unchanged])] {
            assert!(
                base.deliver(&owned, &json!({"files":files}).to_string())
                    .is_err()
            );
            assert_eq!(list(), before);
            base.clean().unwrap();
        }

        let reply = json!({"files":[{"path":"ok.txt","content":"updated\n"}, created]});
        let result = base.deliver(&owned, &reply.to_string()).unwrap();
        assert_eq!(result["changedFiles"], json!(["new.txt", "ok.txt"]));
        let path = result["worktreePath"].as_str().unwrap();
        let tree = Path::new(path);
        assert_eq!(fs::read(tree.join("ok.txt")).unwrap(), b"updated\n");
        assert_eq!(fs::read(tree.join("new.txt")).unwrap(), b"created\n");
        assert_eq!(fs::read(root.join("ok.txt")).unwrap(), b"old\n");
        assert_eq!(fs::read(root.join("a.rs")).unwrap(), b"old");
        assert!(!root.join("new.txt").exists());
        base.clean().unwrap();
        git(root, "cleanup", &["worktree", "remove", "--force", path]).unwrap();
        fs::remove_dir(tree.parent().unwrap()).unwrap();
        assert_eq!(list(), before);
    }

    fn dispatch(pool: &mut Pool) -> Result<Value> {
        let receipt = pool.execute(
            "axon_dispatch",
            json!({"role":"writer", "prompt":"edit",
            "ownedFiles":["a.rs", "src/new.rs"]}),
        )?;
        let job: Value = serde_json::from_str(&receipt).unwrap();
        let start = Instant::now();
        loop {
            let text = pool.execute("axon_job_status", json!({"jobId":job["jobId"]}))?;
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["status"] != "running" {
                return Ok(value);
            }
            assert!(start.elapsed() < Duration::from_secs(45));
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn loopback_denies_mixed_reply_then_retains_real_candidate() {
        let dir = fixture();
        let root = dir.path();
        let base = Baseline::capture(root).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let mock = thread::spawn(move || {
            for second in ["outside.rs", "src/new.rs"] {
                let (mut socket, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(&socket);
                let mut size = 0;
                loop {
                    let mut line = String::new();
                    assert!(reader.read_line(&mut line).unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(length) = line.strip_prefix("Content-Length: ") {
                        size = length.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; size];
                reader.read_exact(&mut body).unwrap();
                assert!(String::from_utf8(body).unwrap().contains("src/new.rs"));
                let content = json!({"files":[{"path":"a.rs","content":"updated"},
                    {"path":second,"content":"created"}]})
                .to_string();
                let reply =
                    json!({"choices":[{"message":{"content":content},"finish_reason":"stop"}]})
                        .to_string();
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    reply.len(),
                    reply
                )
                .unwrap();
            }
        });
        let mut native = NativePool::new(&[format!("{port}/fixture")]).unwrap();
        native.enable_writer(root).unwrap();
        let mut pool = Pool::new(root.to_owned(), None, false, false, Some(native));
        assert_eq!(
            dispatch(&mut pool).unwrap_err(),
            "writer output outside ownedFiles"
        );
        base.clean().unwrap();
        let result = dispatch(&mut pool).unwrap();
        mock.join().unwrap();
        assert_eq!(result["verified"], false);
        assert_eq!(result["changedFiles"], json!(["a.rs", "src/new.rs"]));
        let path = result["worktreePath"].as_str().unwrap();
        let tree = Path::new(path);
        assert_ne!(canonical(tree).unwrap(), base.root);
        assert_eq!(fs::read_to_string(tree.join("a.rs")).unwrap(), "updated");
        assert_eq!(
            fs::read_to_string(tree.join("src/new.rs")).unwrap(),
            "created"
        );
        assert_eq!(fs::read_to_string(root.join("a.rs")).unwrap(), "old");
        assert!(!root.join("src/new.rs").exists());
        assert!(!root.join("outside.rs").exists());
        base.clean().unwrap();
        git(root, "cleanup", &["worktree", "remove", "--force", path]).unwrap();
        fs::remove_dir(tree.parent().unwrap()).unwrap();
    }
}
