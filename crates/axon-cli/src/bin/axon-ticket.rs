#[path = "../native_ticket.rs"]
mod native_ticket;

use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::ExitCode;

// The host pins the approved directory at build time. Never take approval
// from the invoking process's environment or from the command line.
const APPROVED_SPOOL: Option<&str> = option_env!("AXON_TICKET_SPOOL");
const USAGE: &str = "usage: axon-ticket claim ROOT | emit ROOT SEQ USED [DIGEST]";

#[derive(Debug, PartialEq)]
enum Action {
    Claim,
    Emit { seq: u64, used: u64, digest: String },
}

fn number(value: &str, name: &str) -> Result<u64, String> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{name} must be an unsigned decimal integer"));
    }
    value
        .parse()
        .map_err(|_| format!("{name} exceeds u64 range"))
}

fn parse(args: impl IntoIterator<Item = OsString>) -> Result<(PathBuf, Action), String> {
    let args = args
        .into_iter()
        .map(|arg| {
            arg.into_string()
                .map_err(|_| "arguments must be valid UTF-8".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;
    if args
        .iter()
        .any(|s| s.is_empty() || s.chars().any(char::is_control))
    {
        return Err(USAGE.into());
    }
    let (root, action) = match args.as_slice() {
        [cmd, root] if cmd == "claim" => (root, Action::Claim),
        [cmd, root, seq, used, rest @ ..] if cmd == "emit" && rest.len() <= 1 => {
            let digest = rest.first().cloned().unwrap_or_default();
            if digest.chars().any(char::is_whitespace) {
                return Err("invalid digest".into());
            }
            (
                root,
                Action::Emit {
                    seq: number(seq, "SEQ")?,
                    used: number(used, "USED")?,
                    digest,
                },
            )
        }
        _ => return Err(USAGE.into()),
    };
    let root = PathBuf::from(root);
    check_path(&root)?;
    Ok((root, action))
}

fn check_path(path: &Path) -> Result<(), String> {
    let text = path.to_str().ok_or("invalid spool path encoding")?;
    if !path.is_absolute() || text.replace('\\', "/").starts_with("//") {
        return Err("spool must be an absolute local path".into());
    }
    for part in path.components() {
        match part {
            Component::Prefix(p) if matches!(p.kind(), std::path::Prefix::Disk(_)) => (),
            Component::RootDir => (),
            Component::Normal(name) => {
                #[cfg(windows)]
                if name.to_string_lossy().contains(':')
                    || name.to_string_lossy().ends_with([' ', '.'])
                {
                    return Err("ambiguous Windows path component".into());
                }
                #[cfg(not(windows))]
                let _ = name;
            }
            _ => return Err("unsupported spool prefix or parent traversal".into()),
        }
    }
    Ok(())
}

fn authorize(root: &Path, approved: Option<&str>) -> Result<PathBuf, String> {
    let approved =
        Path::new(approved.ok_or("host has not configured AXON_TICKET_SPOOL at build time")?);
    check_path(approved)?;
    check_path(root)?;
    if root.as_os_str() != approved.as_os_str() {
        return Err("root is not the host-approved spool".into());
    }
    let mut current = PathBuf::new();
    for part in approved.components() {
        current.push(part);
        if matches!(part, Component::Prefix(_)) {
            continue;
        }
        let meta = fs::symlink_metadata(&current)
            .map_err(|e| format!("cannot inspect {}: {e}", current.display()))?;
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err(format!("{} is not a direct directory", current.display()));
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            if meta.file_attributes() & 0x400 != 0 {
                return Err("spool path contains a reparse point".into());
            }
        }
    }
    Ok(current)
}

fn execute() -> Result<(), String> {
    let (root, action) = parse(env::args_os().skip(1))?;
    let root = authorize(&root, APPROVED_SPOOL)?;
    match action {
        Action::Claim => native_ticket::run(&root),
        Action::Emit { seq, used, digest } => native_ticket::emit(&root, seq, used, &digest),
    }
}

fn main() -> ExitCode {
    match execute() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("axon-ticket: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT: &str = if cfg!(windows) { r"C:\spool" } else { "/spool" };

    fn cli(args: &[&str]) -> Result<(PathBuf, Action), String> {
        parse(args.iter().copied().map(OsString::from))
    }

    #[test]
    fn valid_commands_and_numeric_limits() {
        assert_eq!(cli(&["claim", ROOT]).unwrap(), (ROOT.into(), Action::Claim));
        assert_eq!(
            cli(&["emit", ROOT, "18446744073709551615", "0"]).unwrap().1,
            Action::Emit {
                seq: u64::MAX,
                used: 0,
                digest: String::new()
            }
        );
        assert_eq!(
            cli(&["emit", ROOT, "4", "12", "aB09"]).unwrap().1,
            Action::Emit {
                seq: 4,
                used: 12,
                digest: "aB09".into()
            }
        );
    }

    #[test]
    fn malformed_commands() {
        let cases: &[&[&str]] = &[
            &[],
            &["claim"],
            &["Claim", ROOT],
            &["claim", ROOT, "extra"],
            &["emit", ROOT, "1"],
            &["emit", ROOT, "1", "2", "x", "y"],
            &["emit", ROOT, "1", "2", ""],
            &["emit", ROOT, "1", "2", "a\nb"],
        ];
        for args in cases {
            assert!(cli(args).is_err(), "{args:?}");
        }
        for bad in ["", "-1", "+1", " 1", "1.0", "0xff", "18446744073709551616"] {
            assert!(cli(&["emit", ROOT, bad, "0"]).is_err());
            assert!(cli(&["emit", ROOT, "0", bad]).is_err());
        }
    }

    #[test]
    fn rejects_unsafe_paths_and_unapproved_roots() {
        for bad in [
            "relative",
            "//server/share",
            r"\\server\share",
            r"\\?\C:\spool",
            r"\\.\PhysicalDrive0",
            "//?/C:/spool",
            "/a/../spool",
            r"C:\a\..\spool",
        ] {
            assert!(cli(&["claim", bad]).is_err(), "{bad}");
        }
        assert!(authorize(Path::new(ROOT), None).is_err());
        assert!(authorize(&Path::new(ROOT).join("other"), Some(ROOT)).is_err());
    }

    #[test]
    fn rejects_regular_file_and_missing_directory() {
        let exe = env::current_exe().unwrap();
        let missing = exe.join("not-a-directory");
        for path in [&exe, &missing] {
            assert!(authorize(path, path.to_str()).is_err());
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rejects_symlink_ancestor() {
        if Path::new("/proc/self").is_symlink() {
            let path = Path::new("/proc/self/fd");
            assert!(authorize(path, path.to_str()).is_err());
        }
    }
}
