#![cfg(all(windows, target_env = "gnu", target_arch = "x86_64"))]

use axon_sandbox::Sandbox;
use std::{
    fs,
    io::Read,
    process::Command,
    thread,
    time::{Duration, Instant},
};

#[test]
fn native_tools_are_private_and_read_only() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path();
    fs::create_dir(repo.join("src")).unwrap();
    for name in ["gcc.exe", "cc1.exe", "ar.exe", "as.exe"] {
        fs::write(repo.join(name), "not an executable").unwrap();
    }
    fs::write(
        repo.join("Cargo.toml"),
        r#"
[package]
name = "probe"
version = "0.1.0"
edition = "2021"
[build-dependencies]
cc = "=1.15.0"
"#,
    )
    .unwrap();
    fs::write(
        repo.join("Cargo.lock"),
        r#"
version = 4
[[package]]
name = "probe"
version = "0.1.0"
dependencies = ["cc"]
[[package]]
name = "cc"
version = "1.15.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "6bcc41d6ea6a5a81790848dd0b869637a838ca83a3947105d9d9e415cb25f915"
dependencies = ["find-msvc-tools", "shlex"]
[[package]]
name = "find-msvc-tools"
version = "0.1.18"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "4bdf85a5bc8b49a7a104626cda0d7687a65acf630529b5486b88f92a0d1160c1"
[[package]]
name = "shlex"
version = "2.0.1"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "f8fadd59c855ef2080decdef8ff161eb6661b86933c9d82e5ba29dc602a55aba"
"#,
    )
    .unwrap();
    fs::write(
        repo.join("probe.c"),
        "#include <stdint.h>\n#include <sys/param.h>\n#include <uchar.h>\nint32_t answer(void) { return 42; }\n",
    )
    .unwrap();
    let has_pinned_mingw =
        std::path::Path::new("D:/mingw64/libexec/gcc/x86_64-w64-mingw32/16.1.0/cc1.exe").is_file();
    if has_pinned_mingw {
        fs::write(
            repo.join("src/lib.rs"),
            r#"
extern "C" { fn answer() -> i32; }
#[test]
fn linked_c() { assert_eq!(unsafe { answer() }, 42); }
"#,
        )
        .unwrap();
        fs::write(
            repo.join("build.rs"),
            r#"
use std::{env,fs,path::PathBuf};
fn main() {
    let root = env::current_dir().unwrap().parent().unwrap().to_owned();
    let bin = root.join("native/bin");
    for (key, name) in [("CC", "gcc.exe"), ("AR", "ar.exe")] {
        let tool = PathBuf::from(env::var_os(key).unwrap());
        assert_eq!(tool, bin.join(name));
        assert!(tool.is_file());
        assert!(fs::OpenOptions::new().write(true).open(tool).is_err());
    }
    assert!(fs::write(bin.join("new"), "").is_err());
    assert!(fs::write("probe.c", "").is_err());
    assert!(fs::read("D:/mingw64/bin/gcc.exe").is_err());
    assert!(!bin.join("ld.exe").exists());
    assert!(env::split_paths(&env::var_os("PATH").unwrap()).all(|p| !p.join("gcc.exe").exists()));
    for key in ["CPATH","LIBRARY_PATH","CFLAGS","GCC_EXEC_PREFIX"] {
        assert!(env::var_os(key).is_none());
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    assert!(out.starts_with(root.join("scratch")));
    fs::write(out.join("ok"), "ok").unwrap();
    let probe = std::process::Command::new(bin.join("gcc.exe")).args(["-v","-c","probe.c","-o"]).arg(out.join("check.o")).output().unwrap();
    assert!(probe.status.success(), "{probe:?}");
    cc::Build::new().file("probe.c").compile("probe");
}
"#,
        )
        .unwrap();
    } else {
        fs::write(
            repo.join("src/lib.rs"),
            r#"
#[test]
fn unpinned_host_failed_closed() { assert_eq!(1 + 1, 2); }
"#,
        )
        .unwrap();
        fs::write(
            repo.join("build.rs"),
            r#"
use std::{env,fs,path::PathBuf};
fn main() {
    let root = env::current_dir().unwrap().parent().unwrap().to_owned();
    let bin = root.join("missing-trusted-mingw");
    for (key, name) in [("CC", "gcc.exe"), ("AR", "ar.exe")] {
        let tool = PathBuf::from(env::var_os(key).unwrap());
        assert_eq!(tool, bin.join(name));
        assert!(!tool.exists());
    }
    assert_eq!(env::var("CC_FORCE_DISABLE").as_deref(), Ok("1"));
    assert!(!root.join("native").exists());
    assert!(fs::write("probe.c", "").is_err());
    assert!(fs::read("D:/mingw64/bin/gcc.exe").is_err());
    assert!(env::split_paths(&env::var_os("PATH").unwrap()).all(|p| !p.join("gcc.exe").exists()));
    for key in ["CPATH","LIBRARY_PATH","CFLAGS","GCC_EXEC_PREFIX"] {
        assert!(env::var_os(key).is_none());
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    assert!(out.starts_with(root.join("scratch")));
    fs::write(out.join("ok"), "ok").unwrap();
    assert!(cc::Build::new().file("probe.c").try_compile("probe").is_err());
}
"#,
        )
        .unwrap();
    }

    let sandbox = Sandbox::new(repo, None).unwrap();
    let mut child = sandbox
        .spawn(Command::new("cargo").args(["test", "--locked", "--offline", "--lib"]))
        .unwrap();
    let drain = |mut pipe: std::io::PipeReader| {
        thread::spawn(move || {
            let mut text = String::new();
            pipe.read_to_string(&mut text).unwrap();
            text
        })
    };
    let stdout = drain(child.stdout.take().unwrap());
    let stderr = drain(child.stderr.take().unwrap());
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(start.elapsed() < Duration::from_secs(90));
        thread::sleep(Duration::from_millis(20));
    };
    let out = stdout.join().unwrap();
    let err = stderr.join().unwrap();
    let expected = if has_pinned_mingw {
        "test linked_c ... ok"
    } else {
        "test unpinned_host_failed_closed ... ok"
    };
    assert!(status.success() && out.contains(expected), "{out}\n{err}");
}
