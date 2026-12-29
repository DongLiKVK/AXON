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
            let reply = json!({"choices":[{"message":{"content":content},"finish_reason":"stop"}]})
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

#[test]
fn deliver_replacements_unique_crlf_sequential_and_rejections() {
    let dir = fixture();
    let root = dir.path();
    fs::write(root.join("src.rs"), b"fn a() {\r\n    let x = 1;\r\n    let y = 1;\r\n}\r\n")
        .unwrap();
    git(root, "add", &["add", "src.rs"]).unwrap();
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
            "add crlf src.rs",
        ],
    )
    .unwrap();
    let base = Baseline::capture(root).unwrap();
    let owned = ["src.rs".to_owned(), "a.rs".to_owned()];
    let list = || git(root, "list", &["worktree", "list", "--porcelain"]).unwrap();
    let before = list();

    // Reject 0-match, ambiguous match, no-op, empty old, out-of-scope, unknown field, invalid JSON.
    for (payload, expected_err) in [
        ("{", "invalid writer JSON"),
        (
            r#"{"edits":[{"path":"src.rs","old":"missing","new":"ok"}]}"#,
            "replacement target not found",
        ),
        (
            r#"{"edits":[{"path":"src.rs","old":"= 1;","new":"= 2;"}]}"#,
            "replacement target ambiguous",
        ),
        (
            r#"{"edits":[{"path":"src.rs","old":"let x = 1;","new":"let x = 1;"}]}"#,
            "writer edit no-op",
        ),
        (
            r#"{"edits":[{"path":"src.rs","old":"","new":"x"}]}"#,
            "writer edit old snippet must be nonempty",
        ),
        (
            r#"{"edits":[{"path":"outside.rs","old":"old","new":"new"}]}"#,
            "writer output outside ownedFiles",
        ),
        (
            r#"{"edits":[{"path":"src.rs","old":"let x = 1;","new":"let x = 2;","extra":1}]}"#,
            "invalid writer edit fields",
        ),
        (
            r#"{"edits":[{"path":"src.rs","old":"let x = 1;","new":"let x = 2;"},{"path":"src.rs","old":"let x = 2;","new":"let x = 1;"}]}"#,
            "writer edit no-op",
        ),
    ] {
        let err = base.deliver_replacements(&owned, payload).unwrap_err();
        assert_eq!(err, expected_err, "payload: {payload}");
        assert_eq!(list(), before);
        base.clean().unwrap();
    }

    // Success: markdown fence + CRLF adaptation + sequential multi-edit on the same file.
    let fenced = "```json\n{\"edits\":[\
        {\"path\":\"src.rs\",\"old\":\"fn a() {\\n    let x = 1;\",\"new\":\"fn a() {\\n    let x = 10;\"},\
        {\"path\":\"src.rs\",\"old\":\"    let y = 1;\\n}\",\"new\":\"    let y = 20;\\n}\"}\
    ]}\n```";
    let receipt = base.deliver_replacements(&owned, fenced).unwrap();
    assert_eq!(receipt["changedFiles"], json!(["src.rs"]));
    let path = receipt["worktreePath"].as_str().unwrap();
    let tree = Path::new(path);
    assert_eq!(
        fs::read(tree.join("src.rs")).unwrap(),
        b"fn a() {\r\n    let x = 10;\r\n    let y = 20;\r\n}\r\n"
    );
    assert_eq!(
        fs::read(root.join("src.rs")).unwrap(),
        b"fn a() {\r\n    let x = 1;\r\n    let y = 1;\r\n}\r\n"
    );
    base.clean().unwrap();
    git(root, "cleanup", &["worktree", "remove", "--force", path]).unwrap();
    fs::remove_dir(tree.parent().unwrap()).unwrap();
    assert_eq!(list(), before);
}
