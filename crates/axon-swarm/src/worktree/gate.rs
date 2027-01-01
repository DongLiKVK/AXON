use super::{SwarmError, capture_workspace_identity};
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

const LOCK_NAME: &str = "axon-swarm-gate.lock";
const LIMIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(25);

pub(super) fn enter(repo_dir: &Path) -> Result<File, SwarmError> {
    acquire(repo_dir, LIMIT)
}

fn acquire(repo_dir: &Path, limit: Duration) -> Result<File, SwarmError> {
    let common = capture_workspace_identity(repo_dir)?.repo_common_dir;
    let path = common.join(LOCK_NAME);
    let file = open_gate(&path)?;
    let start = Instant::now();
    loop {
        if start.elapsed() >= limit {
            return Err(SwarmError::Invariant(format!(
                "timed out acquiring Git mutation gate {}",
                path.display()
            )));
        }
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) => {
                std::thread::sleep(POLL.min(limit.saturating_sub(start.elapsed())));
            }
            Err(TryLockError::Error(err)) => return Err(err.into()),
        }
    }
}

fn open_gate(path: &Path) -> Result<File, SwarmError> {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    no_follow(&mut options)?;

    // Exclusive creation never follows a dangling link. Reopen an existing
    // inode without truncation: replacing it could split the set of waiters.
    let file = match options.create_new(true).open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            if !path.symlink_metadata()?.is_file() {
                return Err(invalid_gate(path));
            }
            options.create_new(false).open(path)?
        }
        Err(err) => return Err(err.into()),
    };
    if !file.metadata()?.is_file() {
        return Err(invalid_gate(path));
    }
    Ok(file)
}

fn invalid_gate(path: &Path) -> SwarmError {
    SwarmError::Invariant(format!("expected regular gate file: {}", path.display()))
}

// Metadata checks alone race with symlink substitution. std has no portable
// O_NOFOLLOW, so use the target ABI's flag and fail closed on unknown ABIs.
#[cfg(unix)]
fn no_follow(options: &mut OpenOptions) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let flag = if cfg!(any(
        target_vendor = "apple",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )) {
        0x100
    } else if cfg!(any(target_os = "linux", target_os = "android")) {
        if cfg!(any(
            target_arch = "arm",
            target_arch = "aarch64",
            target_arch = "powerpc",
            target_arch = "powerpc64"
        )) {
            0o100000
        } else if cfg!(any(
            target_arch = "x86",
            target_arch = "x86_64",
            target_arch = "riscv64",
            target_arch = "riscv32",
            target_arch = "s390x",
            target_arch = "loongarch64"
        )) {
            0o400000
        } else {
            return Err(io::ErrorKind::Unsupported.into());
        }
    } else {
        return Err(io::ErrorKind::Unsupported.into());
    };
    options.mode(0o600).custom_flags(flag);
    Ok(())
}

#[cfg(windows)]
fn no_follow(options: &mut OpenOptions) -> io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt;
    // FILE_FLAG_OPEN_REPARSE_POINT; disallow deletion while the gate is open.
    options.custom_flags(0x0020_0000).share_mode(0x3);
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn no_follow(_: &mut OpenOptions) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Repo(PathBuf);

    impl Repo {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "axon-gate-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir).unwrap();
            let repo = Self(dir);
            repo.git(&["init", "-q"]);
            repo.git(&["commit", "--allow-empty", "-qm", "initial"]);
            repo
        }

        fn git(&self, args: &[&str]) {
            let output = Command::new("git")
                .current_dir(&self.0)
                .args([
                    "-c",
                    "user.name=Gate Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "-c",
                    "commit.gpgSign=false",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        fn gate(&self) -> PathBuf {
            self.0.join(".git").join(LOCK_NAME)
        }
    }

    impl Drop for Repo {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    const SHORT: Duration = Duration::from_millis(100);

    fn assert_contended(root: &Path) {
        let start = Instant::now();
        assert!(
            matches!(acquire(root, SHORT), Err(SwarmError::Invariant(msg))
            if msg.contains("timed out"))
        );
        assert!(start.elapsed() >= SHORT);
    }

    #[test]
    fn distinct_roots_are_independent() {
        let a = Repo::new();
        let b = Repo::new();
        let _first = enter(&a.0).unwrap();
        let _second = acquire(&b.0, SHORT).unwrap();
        assert!(a.gate().is_file() && b.gate().is_file());
    }

    #[test]
    fn same_root_contends_and_drop_preserves_file() {
        let repo = Repo::new();
        fs::write(repo.gate(), b"keep").unwrap();
        let first = enter(&repo.0).unwrap();
        assert_contended(&repo.0);
        drop(first);
        drop(acquire(&repo.0, SHORT).unwrap());
        assert_eq!(fs::read(repo.gate()).unwrap(), b"keep");
    }

    #[test]
    fn gate_child_process_probe() {
        if let Some(root) = std::env::var_os("AXON_GATE_TEST_CHILD_ROOT") {
            assert_contended(Path::new(&root));
            println!("child observed gate contention");
        }
    }

    #[test]
    fn independent_process_contends() {
        let repo = Repo::new();
        let _held = enter(&repo.0).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["gate_child_process_probe", "--nocapture"])
            .env("AXON_GATE_TEST_CHILD_ROOT", &repo.0)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("child observed gate contention"));
    }

    #[test]
    fn linked_worktree_uses_common_gate() {
        let repo = Repo::new();
        repo.git(&["worktree", "add", "--detach", "linked", "HEAD"]);
        let linked = repo.0.join("linked");
        let first = enter(&linked).unwrap();
        assert!(repo.gate().is_file());
        assert_contended(&repo.0);
        drop(first);
        let _second = acquire(&repo.0, SHORT).unwrap();
        assert_contended(&linked);
    }

    #[cfg(unix)]
    #[test]
    fn rejects_dangling_and_live_links() {
        let repo = Repo::new();
        let target = repo.0.join("target");
        std::os::unix::fs::symlink(&target, repo.gate()).unwrap();
        assert!(enter(&repo.0).is_err());
        assert!(!target.exists());
        fs::write(&target, b"keep").unwrap();
        assert!(enter(&repo.0).is_err());
        assert_eq!(fs::read(target).unwrap(), b"keep");
    }
}
