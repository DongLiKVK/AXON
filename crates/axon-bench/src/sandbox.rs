//! Only verified LPAC + Job launches are supported. No host process fallback.
use std::{io, path::Path};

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

pub fn prepare(dir: &Path, node: Option<&str>) -> io::Result<Sandbox> {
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
    path.split(['/', '\\']).any(|s| {
        let n = s.to_ascii_lowercase();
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

/// Read tracked UTF-8 sources. Preserve only the existence of nonignored
/// untracked names so post-merge drift checks cannot disclose their contents.
pub fn node_inputs(root: &Path) -> io::Result<std::collections::BTreeMap<String, String>> {
    let files = std::process::Command::new("git")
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
}
