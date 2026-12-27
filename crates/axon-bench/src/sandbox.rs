//! Only verified LPAC + Job launches are supported. No host process fallback.
use std::{
    io,
    path::{Component, Path},
};

#[cfg(windows)]
pub use axon_sandbox::{Child, Sandbox};

#[cfg(not(windows))]
pub use std::process::Child;
#[cfg(not(windows))]
pub enum Sandbox {}
#[cfg(not(windows))]
impl Sandbox {
    pub fn spawn(&self, _: &mut std::process::Command) -> io::Result<Child> {
        match *self {}
    }
}

fn validate_sandbox_dir(dir: &Path) -> io::Result<()> {
    if dir.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "sandbox directory must not be empty",
        ));
    }
    if let Some(raw) = dir.to_str() {
        if raw.trim().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "sandbox directory must not be whitespace-only",
            ));
        }
        if raw.chars().any(|c| c.is_control()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "sandbox directory must not contain control characters",
            ));
        }
        if raw.split(['/', '\\']).any(|seg| seg.trim() == "..") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "sandbox directory must not contain path traversal",
            ));
        }
    }
    if dir
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "sandbox directory must not contain path traversal",
        ));
    }
    Ok(())
}

fn validate_node_spec(node: &str) -> io::Result<&str> {
    if node.trim().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "node executable must not be empty or whitespace",
        ));
    }
    if node != node.trim() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "node executable must not have leading or trailing whitespace",
        ));
    }
    if node.chars().any(|c| c.is_control()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "node executable must not contain control characters",
        ));
    }
    if node.split(['/', '\\']).any(|seg| seg.trim() == "..")
        || Path::new(node)
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "node executable must not contain path traversal",
        ));
    }
    Ok(node)
}

pub fn prepare(dir: &Path, node: Option<&str>) -> io::Result<Sandbox> {
    validate_sandbox_dir(dir)?;
    let node = node.map(validate_node_spec).transpose()?;
    use axon_security::{Level, Operation};
    let op = if node.is_some() {
        Operation::GeneratedCode
    } else {
        Operation::CargoTests
    };
    op.check(Level::L0)?;
    #[cfg(windows)]
    {
        Sandbox::new(dir, node.map(std::ffi::OsStr::new))
    }
    #[cfg(not(windows))]
    {
        let _ = dir;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "missing L2 launcher",
        ))
    }
}

pub fn stop(child: &mut Child) {
    let _ = child.kill();
    #[cfg(not(windows))]
    let _ = child.wait();
}

/// Keep credentials and local caches out of repository snapshots. This is a
/// filter for known paths, not secret detection inside arbitrary source text.
pub fn private_path(path: &str) -> bool {
    if path.trim().is_empty() || path.chars().any(|c| c.is_control()) {
        return true;
    }
    path.split(['/', '\\']).any(|s| {
        let trimmed = s.trim();
        if trimmed == ".." {
            return true;
        }
        let base = if trimmed.len() == 2
            && trimmed.as_bytes()[1] == b':'
            && trimmed.as_bytes()[0].is_ascii_alphabetic()
        {
            trimmed
        } else {
            trimmed.split(':').next().unwrap_or(trimmed)
        };
        let n = base
            .trim_end_matches(|c: char| c == '.' || c.is_whitespace())
            .to_ascii_lowercase();
        matches!(
            n.as_str(),
            ".git"
                | ".local"
                | ".ssh"
                | ".aws"
                | ".azure"
                | ".gnupg"
                | ".kube"
                | ".npmrc"
                | ".netrc"
                | ".pypirc"
                | "credentials"
                | "credentials.toml"
                | "id_rsa"
                | "id_ed25519"
                | "node_modules"
                | ".env"
        ) || n.starts_with(".env.")
            || [".pem", ".pfx", ".key", ".p12"]
                .iter()
                .any(|suffix| n.ends_with(suffix))
    })
}

fn hide_console_window(cmd: &mut std::process::Command) -> &mut std::process::Command {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000);
    }
    cmd
}

/// Read tracked UTF-8 sources. Preserve only the existence of nonignored
/// untracked names so post-merge drift checks cannot disclose their contents.
pub fn node_inputs(root: &Path) -> io::Result<std::collections::BTreeMap<String, String>> {
    validate_sandbox_dir(root)?;
    let mut cmd = std::process::Command::new("git");
    hide_console_window(&mut cmd);
    let files = cmd
        .current_dir(root)
        .args([
            "-c",
            "core.fsmonitor=false",
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
            "-t",
        ])
        .output()?;
    if !files.status.success() {
        return Err(io::Error::other("cannot enumerate sandbox inputs"));
    }
    let mut out = std::collections::BTreeMap::new();
    'entry: for record in files.stdout.split(|b| *b == 0).filter(|r| !r.is_empty()) {
        let Some((tag, rel)) = std::str::from_utf8(record)
            .ok()
            .and_then(|s| s.split_once(' '))
        else {
            continue;
        };
        if private_path(rel) || rel.contains('\\') {
            continue;
        }
        let Ok(name) = crate::validate_relative_path(rel) else {
            continue;
        };
        if tag == "?" {
            out.entry(rel.to_owned()).or_default();
            continue;
        }
        if tag != "H" {
            continue;
        }
        let mut path = root.to_owned();
        for part in name.components() {
            path.push(part);
            let meta = match std::fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue 'entry,
                Err(e) => return Err(e),
            };
            if meta.is_symlink() {
                continue 'entry;
            }
            #[cfg(windows)]
            if std::os::windows::fs::MetadataExt::file_attributes(&meta) & 0x400 != 0 {
                continue 'entry;
            }
        }
        if path.is_file()
            && let Ok(text) = std::fs::read_to_string(path)
        {
            out.insert(rel.to_owned(), text);
        }
    }
    Ok(out)
}

/// Populated only after a successful OS-enforced launch. Absent on old reports.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxEvidence {
    pub backend: String,
    pub active_processes: u32,
    pub memory_mib: usize,
    pub cpu_percent: u32,
    pub network_capabilities: bool,
}

#[cfg(windows)]
pub fn evidence(cargo: bool) -> Option<SandboxEvidence> {
    let limits = axon_sandbox::limits(cargo);
    Some(SandboxEvidence {
        backend: "windows-lpac-job".into(),
        active_processes: limits.active_processes,
        memory_mib: limits.memory_mib,
        cpu_percent: limits.cpu_percent,
        network_capabilities: false,
    })
}

#[cfg(not(windows))]
pub fn evidence(_: bool) -> Option<SandboxEvidence> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, process::Command};

    #[test]
    fn git_inputs_keep_untracked_contents_and_ignored_files_out() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let git = |args: &[&str]| {
            let status = Command::new("git")
                .current_dir(root)
                .args(args)
                .status()
                .unwrap();
            assert!(status.success());
        };
        git(&["init", "-q"]);
        fs::write(root.join(".gitignore"), "ignored.txt\n").unwrap();
        fs::write(root.join(".env"), "secret").unwrap();
        fs::write(root.join("source.js"), "known").unwrap();
        git(&["add", "."]);
        fs::write(root.join("ignored.txt"), "ignored").unwrap();
        fs::write(root.join("drift.flag"), "private").unwrap();
        let inputs = node_inputs(root).unwrap();
        assert_eq!(inputs["source.js"], "known");
        assert_eq!(inputs["drift.flag"], "");
        assert!(!inputs.contains_key(".env"));
        assert!(!inputs.contains_key("ignored.txt"));
    }

    #[test]
    fn prepare_rejects_empty_whitespace_and_traversal_specs() {
        for bad_dir in ["", "   ", "\t\n", "../escape", "safe\\..\\escape", "dir\0x"] {
            let err = prepare(Path::new(bad_dir), None)
                .err()
                .expect("invalid sandbox dir must fail");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "dir={bad_dir:?}");
        }

        let valid_dir = Path::new("sandbox-work");
        for bad_node in [
            "",
            "   ",
            " node ",
            "../node",
            "bin\\..\\node.exe",
            "node\0evil",
        ] {
            let err = prepare(valid_dir, Some(bad_node))
                .err()
                .expect("invalid node spec must fail");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "node={bad_node:?}");
        }
    }

    #[test]
    fn private_path_rejects_empty_whitespace_traversal_and_padded_secrets() {
        for blocked in [
            "",
            "   ",
            "\t\n",
            "../src/lib.rs",
            "src/../lib.rs",
            "src\\..\\lib.rs",
            "src/ .. /lib.rs",
            " .env ",
            "dir/.env.",
            "dir/.env.local ",
            "certs/tls.key.",
            "certs/tls.pem ",
            ".git./config",
            ".env:ads",
            "src/ok\0.rs",
        ] {
            assert!(
                private_path(blocked),
                "expected private_path({blocked:?}) == true"
            );
        }

        for allowed in ["src/lib.rs", "nested/app.test.js", "C:\\repo\\src\\main.rs"] {
            assert!(
                !private_path(allowed),
                "expected private_path({allowed:?}) == false"
            );
        }
    }

    #[test]
    fn node_inputs_rejects_empty_whitespace_and_traversal_roots() {
        for bad_root in ["", "   ", "../outside", "a\\..\\outside"] {
            let err =
                node_inputs(Path::new(bad_root)).expect_err("invalid node_inputs root must fail");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "root={bad_root:?}");
        }
    }
}
