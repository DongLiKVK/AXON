//! Process isolation for Windows test snapshots. No host path is granted new permissions.
#![cfg(windows)]
#[cfg(all(target_env = "gnu", target_arch = "x86_64"))]
mod cargo_tools;
pub mod emergency_stop;
pub mod platform;
pub mod probe;
pub mod process_tree;
pub mod workspace_exec;
pub use emergency_stop::{
    EmergencyStopOutcome, EmergencyStopState, assign_process_to_job, create_named_managed_job,
    current_process_create_time_100ns, emergency_stop_process_group, process_create_time_100ns,
};
pub use probe::{
    SandboxCleanupState, SandboxProbeReport, evaluate_probe_outcome, probe_native_sandbox_cached,
    probe_native_sandbox_fresh, reset_sandbox_probe_cache,
};
pub use process_tree::{
    AdmissionCloseReason, AdmissionState, EnvironmentPolicy, LaunchFaultInjection, ManagedChild,
    ManagedProcessTree, ManagedSpawnSpec, ProcessOwnershipClass, ProcessTreeError,
    ProcessTreeLimits, ProcessWaitEvidence, SharedServiceLease, TreeReapReceipt,
    UNVERIFIED_PLATFORMS, current_process_handle_count, is_pid_alive_with_create_time,
    tick_count_ms, unbiased_interrupt_time_100ns, wait_pid_exit_verified,
};
pub use workspace_exec::{
    WorkspaceExecError, WorkspaceExecLimits, WorkspaceExecProfile, WorkspaceExecResult,
    WorkspaceExecSpec, WorkspaceProbeJson, execute_workspace_command, validate_workspace_root,
    validate_workspace_root_with_limit, workspace_probe_cached, workspace_probe_fresh,
};

mod windows;
mod windows_acl;
pub use windows::{
    Child, Usage, bind_fleet, bind_swarm, fleet_usage, single_link, stop_fleet, stop_swarm,
    swarm_usage,
};
pub use windows_acl::{
    AclGrantMetrics, AclPrecheckReport, DEFAULT_ACL_PRECHECK_MAX_ENTRIES, precheck_acl_target,
};

use std::{
    collections::BTreeMap,
    env,
    ffi::{OsStr, OsString},
    fs, io,
    os::windows::{ffi::OsStrExt, fs::MetadataExt},
    path::{Path, PathBuf},
    process::Command,
};
use tempfile::TempDir;

/// The same values are installed, read back from the kernel and reported to callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub active_processes: u32,
    pub memory_mib: usize,
    pub cpu_percent: u32,
}

pub fn limits(cargo: bool) -> Limits {
    if cargo {
        Limits {
            active_processes: 48,
            memory_mib: 3072,
            cpu_percent: 50,
        }
    } else {
        Limits {
            active_processes: 1,
            memory_mib: 768,
            cpu_percent: 25,
        }
    }
}

pub struct Sandbox {
    dir: TempDir,
    id: windows::Identity,
    cwd: PathBuf,
    exe: PathBuf,
    cargo: bool,
    env: Vec<u16>,
    acl_grants: Vec<AclGrantMetrics>,
}

fn executable(name: &OsStr) -> io::Result<PathBuf> {
    let p = Path::new(name);
    let file = if p.extension().is_none() {
        p.with_extension("exe")
    } else {
        p.to_owned()
    };
    let path = if file.is_absolute() {
        file
    } else {
        env::split_paths(&env::var_os("PATH").unwrap_or_default())
            .filter(|p| p.is_absolute())
            .map(|p| p.join(&file))
            .find(|f| f.is_file())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, format!("missing tool {name:?}"))
            })?
    };
    if !path.is_file()
        || !path
            .extension()
            .is_some_and(|e| e.eq_ignore_ascii_case("exe"))
    {
        return Err(io::Error::other("expected a native executable"));
    }
    Ok(path)
}

fn mirror(src: &Path, dest: &Path) -> io::Result<()> {
    let md = src.symlink_metadata()?;
    if md.file_attributes() & 0x400 != 0 {
        return Err(io::Error::other("reparse point in sandbox input"));
    }
    if md.is_file() {
        fs::copy(src, dest)?;
    } else if md.is_dir() {
        fs::create_dir_all(dest)?;
        for e in fs::read_dir(src)? {
            let e = e?;
            mirror(&e.path(), &dest.join(e.file_name()))?;
        }
    } else {
        return Err(io::Error::other("unsupported sandbox input"));
    }
    Ok(())
}

fn command_line(exe: &Path, cmd: &Command, node_root: Option<&Path>) -> io::Result<OsString> {
    // Axon only passes file names and fixed CLI switches, never shell fragments.
    let mut line = OsString::new();
    let mut flags = Vec::new();
    if let Some(root) = node_root {
        flags.extend(
            [
                "--preserve-symlinks",
                "--preserve-symlinks-main",
                "--permission",
            ]
            .map(OsString::from),
        );
        for (permission, dir) in [
            ("read", "source"),
            ("read", "scratch"),
            ("write", "scratch"),
        ] {
            flags.push(format!("--allow-fs-{permission}={}", root.join(dir).display()).into());
        }
    }
    for arg in std::iter::once(exe.as_os_str())
        .chain(flags.iter().map(OsString::as_os_str))
        .chain(cmd.get_args())
    {
        let text = arg
            .to_str()
            .ok_or_else(|| io::Error::other("non-Unicode argument"))?;
        if text.contains('"') || text.ends_with('\\') {
            return Err(io::Error::other("invalid sandbox argument"));
        }
        if !line.is_empty() {
            line.push(" ");
        }
        line.push("\"");
        line.push(text);
        line.push("\"");
    }
    Ok(line)
}

impl Sandbox {
    pub fn new(source: &Path, node: Option<&OsStr>) -> io::Result<Self> {
        let dir = tempfile::Builder::new().prefix("axon-lpac-").tempdir()?;
        let id = windows::Identity::new()?;
        let root = dir.path();
        let mut acl_grants = vec![id.grant(root, false)?];
        let cwd = root.join("source");
        mirror(source, &cwd)?;
        let scratch = root.join("scratch");
        fs::create_dir(&scratch)?;
        acl_grants.push(id.grant(&scratch, true)?);
        fs::create_dir_all(scratch.join(id.temp_subdir()))?;
        let system = PathBuf::from(
            env::var_os("SystemRoot").ok_or_else(|| io::Error::other("missing SystemRoot"))?,
        );
        let mut vars = BTreeMap::<&str, OsString>::new();
        vars.insert("SYSTEMROOT", system.clone().into_os_string());
        vars.insert("WINDIR", system.clone().into_os_string());
        for key in [
            "TEMP",
            "TMP",
            "TMPDIR",
            "HOME",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
        ] {
            vars.insert(key, scratch.clone().into_os_string());
        }
        let (exe, _needs_cc) = if let Some(name) = node {
            (executable(name)?, false)
        } else {
            prepare_cargo(root, &cwd, &scratch, &mut vars)?
        };
        let exe_dir = exe
            .parent()
            .ok_or_else(|| io::Error::other("exe has no parent directory"))?
            .to_owned();
        let mut paths = vec![exe_dir, system.join("System32")];
        if node.is_none() && cfg!(target_env = "gnu") {
            // raw-dylib needs dlltool on PATH. Exposing the entire helper
            // directory also makes rustc detect an external MinGW linker,
            // disabling its self-contained CRT and library search.
            let target = format!("{}-pc-windows-gnu", env::consts::ARCH);
            let helpers = root
                .join("rust/lib/rustlib")
                .join(target)
                .join("bin/self-contained");
            if helpers.join("dlltool.exe").is_file() {
                let imports = root.join("imports");
                fs::create_dir(&imports)?;
                for file in ["dlltool.exe", "libwinpthread-1.dll"] {
                    mirror(&helpers.join(file), &imports.join(file))?;
                }
                // GNU dlltool delegates assembly to as.exe. Copy only that
                // executable from the trusted compiler installation. Do not
                // grant access to its parent directory or inherit host PATH.
                #[cfg(all(target_env = "gnu", target_arch = "x86_64"))]
                cargo_tools::prepare(source, root, &imports, _needs_cc, &mut vars)?;
                #[cfg(not(all(target_env = "gnu", target_arch = "x86_64")))]
                if let Ok(assembler) = executable(OsStr::new("as.exe")) {
                    mirror(&assembler, &imports.join("as.exe"))?;
                }
                paths.insert(1, imports);
            }
        }
        vars.insert("PATH", env::join_paths(paths).map_err(io::Error::other)?);
        let mut block = Vec::new();
        for (k, v) in vars {
            block.extend(k.encode_utf16());
            block.push(b'=' as u16);
            block.extend(v.encode_wide());
            block.push(0);
        }
        block.push(0);
        Ok(Self {
            dir,
            id,
            cwd,
            exe,
            cargo: node.is_none(),
            env: block,
            acl_grants,
        })
    }

    /// Diagnostic ACL precheck and `SetNamedSecurityInfoW` duration metrics for this sandbox.
    pub fn acl_grants(&self) -> &[AclGrantMetrics] {
        &self.acl_grants
    }

    /// Total time spent inside `SetNamedSecurityInfoW` across this sandbox's ACL grants.
    pub fn total_acl_grant_ms(&self) -> u64 {
        self.acl_grants.iter().map(|g| g.acl_grant_ms).sum()
    }

    pub fn spawn(&self, cmd: &mut Command) -> io::Result<Child> {
        windows::launch(
            &self.id,
            self.cargo,
            &self.exe,
            &command_line(&self.exe, cmd, (!self.cargo).then_some(self.dir.path()))?,
            &self.cwd,
            &self.env,
        )
    }
}

fn prepare_cargo(
    root: &Path,
    source: &Path,
    scratch: &Path,
    vars: &mut BTreeMap<&str, OsString>,
) -> io::Result<(PathBuf, bool)> {
    // Resolve the installed compiler outside the submitted repository. Never run
    // Cargo, a build script or a rustup override from the snapshot on the host.
    let mut rustc_cmd = Command::new(executable(OsStr::new("rustc"))?);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        rustc_cmd.creation_flags(0x0800_0000);
    }
    let version = rustc_cmd
        .args(["--print", "sysroot"])
        .current_dir(root)
        .output()?;
    if !version.status.success() {
        return Err(io::Error::other("cannot locate installed Rust toolchain"));
    }
    let sysroot = PathBuf::from(
        String::from_utf8(version.stdout)
            .map_err(io::Error::other)?
            .trim(),
    );
    if !sysroot.is_absolute() {
        return Err(io::Error::other("expected absolute Rust sysroot"));
    }
    let tools = root.join("rust");
    let bin = tools.join("bin");
    fs::create_dir_all(&bin)?;
    // Copy only compiler binaries and standard libraries, never rustup or Cargo credentials.
    for entry in fs::read_dir(sysroot.join("bin"))? {
        let e = entry?;
        if e.path().extension().is_some_and(|x| x == "dll")
            || matches!(
                e.file_name().to_str(),
                Some(
                    "cargo.exe"
                        | "cargo-clippy.exe"
                        | "cargo-fmt.exe"
                        | "rustc.exe"
                        | "rustdoc.exe"
                        | "rustfmt.exe"
                        | "clippy-driver.exe"
                )
            )
        {
            mirror(&e.path(), &bin.join(e.file_name()))?;
        }
    }
    let rustlib = Path::new("lib/rustlib");
    for entry in fs::read_dir(sysroot.join(rustlib))? {
        let e = entry?;
        if e.file_name().to_string_lossy().contains("-windows-") && e.file_type()?.is_dir() {
            mirror(&e.path(), &tools.join(rustlib).join(e.file_name()))?;
        }
    }
    let home = scratch.join("cargo");
    fs::create_dir(&home)?;
    let needs_cc = copy_registry(source, &home)?;
    vars.insert("CARGO_HOME", home.into_os_string());
    vars.insert("CARGO_TARGET_DIR", scratch.join("target").into_os_string());
    vars.insert("CARGO_BUILD_JOBS", "4".into());
    vars.insert("CARGO_NET_OFFLINE", "true".into());
    vars.insert("CARGO_TERM_COLOR", "never".into());
    vars.insert("RUSTC", bin.join("rustc.exe").into_os_string());
    Ok((bin.join("cargo.exe"), needs_cc))
}

fn copy_registry(source: &Path, home: &Path) -> io::Result<bool> {
    let src = env::var_os("CARGO_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("USERPROFILE").map(|p| PathBuf::from(p).join(".cargo")))
        .ok_or_else(|| io::Error::other("missing Cargo cache"))?;
    copy_registry_from(source, &src, home)
}

fn copy_registry_from(source: &Path, src: &Path, home: &Path) -> io::Result<bool> {
    const REGISTRY: &str = "index.crates.io-1949cf8c6b5b557f";
    let lock = fs::read_to_string(source.join("Cargo.lock"))?;
    let lock = lock.parse::<toml::Table>().map_err(io::Error::other)?;
    let packages = lock
        .get("package")
        .and_then(toml::Value::as_array)
        .ok_or_else(|| io::Error::other("invalid Cargo.lock packages"))?;
    let index = Path::new("registry/index").join(REGISTRY);
    let cache = Path::new("registry/cache").join(REGISTRY);
    let src_root = Path::new("registry/src").join(REGISTRY);
    fs::create_dir_all(home.join(&index))?;
    fs::create_dir_all(home.join(&cache))?;
    fs::write(
        home.join(&index).join("config.json"),
        r#"{"dl":"https://static.crates.io/crates"}"#,
    )?;
    let mut needs_cc = false;
    for pkg in packages {
        let Some(origin) = pkg.get("source") else {
            continue;
        };
        if origin.as_str() != Some("registry+https://github.com/rust-lang/crates.io-index") {
            return Err(io::Error::other(
                "sandbox only supports cached crates.io or local packages",
            ));
        }
        let name = pkg
            .get("name")
            .and_then(toml::Value::as_str)
            .unwrap_or_default();
        let version = pkg
            .get("version")
            .and_then(toml::Value::as_str)
            .unwrap_or_default();
        if name.is_empty()
            || version.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || !version
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'+' | b'-'))
        {
            return Err(io::Error::other("invalid registry package"));
        }
        needs_cc |= name == "cc";
        let lower = name.to_ascii_lowercase();
        let prefix = match name.len() {
            1 | 2 => name.len().to_string(),
            3 => format!("3/{}", &lower[..1]),
            _ => format!("{}/{}", &lower[..2], &lower[2..4]),
        };
        for rel in [
            index.join(".cache").join(prefix).join(lower),
            cache.join(format!("{name}-{version}.crate")),
        ] {
            let dest = home.join(&rel);
            // Lockfiles may also list packages for unrelated targets that are not cached.
            if !dest.exists() && src.join(&rel).is_file() {
                if let Some(parent) = dest.parent() {
                    fs::create_dir_all(parent)?;
                }
                mirror(&src.join(&rel), &dest)?;
            }
        }
        // Mirror already-unpacked verified crate sources so Cargo never needs to
        // invoke tar::Entry::unpack_in (which calls canonicalize/GetFinalPathNameByHandleW
        // and fails with ACCESS_DENIED inside Windows Server LPAC).
        let unpacked = src_root.join(format!("{name}-{version}"));
        let src_unpacked = src.join(&unpacked);
        let dest_unpacked = home.join(&unpacked);
        if !dest_unpacked.exists()
            && src_unpacked.is_dir()
            && src_unpacked.join(".cargo-ok").is_file()
        {
            mirror(&src_unpacked, &dest_unpacked)?;
        }
    }
    Ok(needs_cc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Read,
        thread,
        time::{Duration, Instant},
    };
    #[test]
    fn node_boundary() {
        let host = tempfile::tempdir().unwrap();
        let work = host.path().join("src");
        fs::create_dir(&work).unwrap();
        let secret = host.path().join("private.txt");
        fs::write(&secret, "host").unwrap();
        fs::write(work.join("check.js"),r#"
const fs = require('node:fs');
const assert = require('node:assert/strict');
const path = require('node:path');
console.log('running');
assert.throws(()=>fs.readFileSync(process.argv[2]), {code:'ERR_ACCESS_DENIED'});
assert.throws(()=>fs.writeFileSync(process.argv[2],'wrong'), {code:'ERR_ACCESS_DENIED'});
assert.throws(()=>fs.writeFileSync(__filename,'wrong'), {code:'ERR_ACCESS_DENIED'});
assert.equal(process.env.CARGO_PKG_NAME, undefined);
fs.writeFileSync(path.join(process.env.TEMP,'ok'),'ok');
assert.throws(() => require('node:child_process').spawnSync(process.execPath), {code:'ERR_ACCESS_DENIED'});
const socket = require('node:net').connect(Number(process.argv[3]), '127.0.0.1');
socket.on('connect', () => assert.fail('loopback unexpectedly open'));
socket.on('error', e => {
  assert.ok(['EACCES','EPERM','ERR_ACCESS_DENIED'].includes(e.code), String(e));
  console.log('isolated');
});
"#).unwrap();
        let s = Sandbox::new(&work, Some(OsStr::new("node"))).unwrap();
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut child = s
            .spawn(
                Command::new("node")
                    .arg("check.js")
                    .arg(&secret)
                    .arg(server.local_addr().unwrap().port().to_string()),
            )
            .unwrap();
        let now = Instant::now();
        let st = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            assert!(now.elapsed() < Duration::from_secs(10));
            thread::sleep(Duration::from_millis(10));
        };
        let mut out = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .unwrap();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .unwrap();
        assert!(st.success() && out.contains("isolated"), "{st:?} {out}");
        assert_eq!(fs::read_to_string(secret).unwrap(), "host");
    }

    #[test]
    fn copy_registry_mirrors_unpacked_src_with_cargo_ok_and_skips_incomplete() {
        const REG: &str = "index.crates.io-1949cf8c6b5b557f";
        let tmp = tempfile::tempdir().unwrap();
        let project = tmp.path().join("project");
        let host_cargo = tmp.path().join("host-cargo");
        let sandbox_cargo = tmp.path().join("sandbox-cargo");
        fs::create_dir_all(&project).unwrap();
        fs::create_dir_all(&sandbox_cargo).unwrap();

        fs::write(
            project.join("Cargo.lock"),
            r#"version = 4

[[package]]
name = "cc"
version = "1.15.0"
source = "registry+https://github.com/rust-lang/crates.io-index"

[[package]]
name = "partial"
version = "0.2.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
"#,
        )
        .unwrap();

        let cache_dir = host_cargo.join("registry/cache").join(REG);
        fs::create_dir_all(&cache_dir).unwrap();
        fs::write(cache_dir.join("cc-1.15.0.crate"), b"cc-tarball").unwrap();
        fs::write(cache_dir.join("partial-0.2.0.crate"), b"partial-tarball").unwrap();
        fs::write(cache_dir.join("unlisted-9.9.9.crate"), b"ignored").unwrap();

        let src_dir = host_cargo.join("registry/src").join(REG);
        let cc_src = src_dir.join("cc-1.15.0");
        fs::create_dir_all(cc_src.join("src")).unwrap();
        fs::write(cc_src.join(".cargo-ok"), r#"{"v":1}"#).unwrap();
        fs::write(cc_src.join("src/lib.rs"), "pub fn ok() {}").unwrap();

        // Missing `.cargo-ok`: must NOT be mirrored into registry/src.
        let partial_src = src_dir.join("partial-0.2.0");
        fs::create_dir_all(&partial_src).unwrap();
        fs::write(partial_src.join("Cargo.toml"), "[package]\n").unwrap();

        // Unlisted package with `.cargo-ok`: must NOT be mirrored.
        let unlisted_src = src_dir.join("unlisted-9.9.9");
        fs::create_dir_all(&unlisted_src).unwrap();
        fs::write(unlisted_src.join(".cargo-ok"), r#"{"v":1}"#).unwrap();

        let needs_cc = copy_registry_from(&project, &host_cargo, &sandbox_cargo).unwrap();
        assert!(needs_cc);

        let dest_src = sandbox_cargo.join("registry/src").join(REG);
        let dest_cache = sandbox_cargo.join("registry/cache").join(REG);
        assert!(dest_src.join("cc-1.15.0/.cargo-ok").is_file());
        assert_eq!(
            fs::read_to_string(dest_src.join("cc-1.15.0/src/lib.rs")).unwrap(),
            "pub fn ok() {}"
        );
        assert!(!dest_src.join("partial-0.2.0").exists());
        assert!(dest_cache.join("partial-0.2.0.crate").is_file());
        assert!(!dest_src.join("unlisted-9.9.9").exists());
        assert!(!dest_cache.join("unlisted-9.9.9.crate").exists());
    }
}
