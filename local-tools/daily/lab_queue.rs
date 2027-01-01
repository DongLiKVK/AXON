use serde_json::{Value, json};
use std::{
    env,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
};

const STATES: [&str; 4] = ["queued", "running", "passed", "failed"];
const ALIAS: Option<&str> = option_env!("AXON_LAB_ALIAS");
const HOST: Option<&str> = option_env!("AXON_LAB_HOST");

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}

fn valid_id(id: &str) -> bool {
    (1..=48).contains(&id.len())
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn valid_alias(name: &str) -> bool {
    name.len() <= 253
        && name.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

fn configuration() -> io::Result<(&'static str, &'static str)> {
    let alias = ALIAS.filter(|s| valid_alias(s)).ok_or_else(|| invalid("invalid AXON_LAB_ALIAS"))?;
    let host = HOST.filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .ok_or_else(|| invalid("invalid AXON_LAB_HOST"))?;
    Ok((alias, host))
}

fn state(value: &Value) -> Option<&str> {
    value.get("state")?.as_str().filter(|s| STATES.contains(s))
}

fn receipt(bytes: &[u8], id: &str, host: &str) -> Option<Value> {
    let v: Value = serde_json::from_slice(bytes).ok()?;
    state(&v)?;
    if v.get("id")?.as_str()? != id || v.get("host")?.as_str()? != host {
        return None;
    }
    let reason = v.get("reason")?.as_str()?;
    if reason.len() > 512 || reason.chars().any(char::is_control) {
        return None;
    }
    let seconds = v.get("seconds")?.as_u64()?;
    Some(json!({"id":id, "host":host, "state":v["state"],
                "reason":reason, "seconds":seconds}))
}

fn queued(id: &str, host: &str, reason: &str) -> Value {
    json!({"id":id, "host":host, "state":"queued", "reason":reason, "seconds":0})
}

fn response(id: &str, host: &str, result: io::Result<(Option<i32>, Vec<u8>)>) -> Value {
    if let Ok((Some(0), bytes)) = result {
        if let Some(v) = receipt(&bytes, id, host) {
            return v;
        }
    }
    queued(id, host, "remote receipt unavailable; retry pending")
}

fn check(id: &str, host: &str) -> Value {
    let result = configuration().and_then(|(alias, _)| {
        Command::new("ssh")
            .args(["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
                   "-o", "ConnectTimeout=5", alias, "work/native1133/verify.sh", id])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .map(|out| (out.status.code(), out.stdout))
    });
    response(id, host, result)
}

struct Job<'a> {
    dir: &'a Path,
    id: &'a str,
}

impl Job<'_> {
    fn path(&self, suffix: &str) -> PathBuf {
        self.dir.join(format!("{}.{suffix}", self.id))
    }

    fn lock(&self) -> io::Result<File> {
        let file = File::options().create(true).truncate(false).read(true).write(true)
            .open(self.path("lock"))?;
        file.try_lock().map_err(io::Error::from)?;
        Ok(file)
    }

    fn load(&self) -> io::Result<Option<(PathBuf, Value)>> {
        let mut found = None;
        for suffix in STATES {
            let path = self.path(suffix);
            if !path.try_exists()? {
                continue;
            }
            if found.is_some() {
                return Err(invalid("multiple job records"));
            }
            let bytes = fs::read(&path)?;
            let v: Value = serde_json::from_slice(&bytes).map_err(|_| invalid("bad snapshot"))?;
            let host = v["host"].as_str().ok_or_else(|| invalid("missing snapshot host"))?;
            let record = receipt(&bytes, self.id, host).ok_or_else(|| invalid("invalid snapshot"))?;
            found = Some((path, record));
        }
        Ok(found)
    }

    // Commit over the existing name first. If interrupted before the second
    // rename, the JSON remains authoritative and there is still just one job.
    fn save(&self, old: Option<&Path>, value: &Value) -> io::Result<()> {
        let target = self.path(state(value).ok_or_else(|| invalid("invalid state"))?);
        let current = old.unwrap_or(&target);
        let tmp = self.path("tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(value.to_string().as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(tmp, current)?;
        if current != target {
            fs::rename(current, &target)?;
        }
        #[cfg(unix)]
        File::open(self.dir)?.sync_all()?;
        Ok(())
    }

    fn run(&self, action: &str, host: &str, remote: impl FnOnce(&str, &str) -> Value)
        -> io::Result<Value>
    {
        if !self.dir.is_absolute() || !valid_id(self.id) || !matches!(action, "enqueue" | "tick") {
            return Err(invalid("invalid directory, action or ID"));
        }
        fs::create_dir_all(self.dir)?;
        let _lock = self.lock()?;
        let Some((path, current)) = self.load()? else {
            if action == "tick" {
                return Err(io::Error::new(io::ErrorKind::NotFound, "unknown job"));
            }
            let initial = queued(self.id, host, "awaiting check");
            self.save(None, &initial)?;
            return Ok(initial);
        };
        if action == "enqueue" || matches!(state(&current), Some("passed" | "failed")) {
            return Ok(current);
        }
        if current["host"] != "" && current["host"] != host {
            return Err(invalid("job belongs to another host"));
        }
        let next = remote(self.id, host);
        self.save(Some(&path), &next)?;
        Ok(next)
    }
}

fn cli() -> io::Result<Value> {
    let args: Vec<_> = env::args_os().collect();
    let [_, dir, action, id] = args.as_slice() else {
        return Err(invalid("usage: lab_queue ABSOLUTE_DIR enqueue|tick ID"));
    };
    let dir = Path::new(dir);
    let id = id.to_str().ok_or_else(|| invalid("invalid ID"))?;
    let action = action.to_str().ok_or_else(|| invalid("invalid action"))?;
    Job { dir, id }.run(action, HOST.unwrap_or(""), check)
}

fn main() -> ExitCode {
    match cli() {
        Ok(value) => { println!("{value}"); ExitCode::SUCCESS }
        Err(err) => { eprintln!("lab_queue: {err}"); ExitCode::FAILURE }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(state: &str) -> Value {
        json!({"id":"test-1", "host":"linux", "state":state, "reason":"ok", "seconds":3})
    }

    #[test]
    fn validation() {
        assert!(valid_id(&"A".repeat(48)));
        for id in ["", "a/b", "x y", "é", "_", &"z".repeat(49)] {
            assert!(!valid_id(id));
        }
        assert!(valid_alias("lab-1.local"));
        for alias in ["", "-oProxyCommand", "x;sh", "a b", "a@b"] {
            assert!(!valid_alias(alias));
        }
        for (key, bad) in [("id", json!("other")), ("host", json!("other")),
            ("state", json!("done")), ("reason", json!("x".repeat(513))),
            ("seconds", json!(0.5)), ("seconds", json!(-1))] {
            let mut v = fixture("passed");
            v[key] = bad;
            assert!(receipt(v.to_string().as_bytes(), "test-1", "linux").is_none());
        }
    }

    #[test]
    fn remote_failures_requeue() {
        let bytes = fixture("passed").to_string().into_bytes();
        for result in [Err(io::Error::other("offline")), Ok((Some(255), bytes)),
                       Ok((None, vec![])), Ok((Some(0), b"unknown".to_vec()))] {
            assert_eq!(response("test-1", "linux", result)["state"], "queued");
        }
        for s in STATES {
            let data = fixture(s).to_string().into_bytes();
            assert_eq!(response("test-1", "linux", Ok((Some(0), data))), fixture(s));
        }
    }

    #[test]
    fn lock_restart_and_transitions() -> io::Result<()> {
        let dir = env::temp_dir().join(format!("lab-queue-test-{}", std::process::id()));
        fs::create_dir(&dir)?;
        let job = Job { dir: &dir, id: "test-1" };
        let lock = job.lock()?;
        assert!(job.lock().is_err());
        drop(lock);
        assert!(job.path("lock").exists());
        let never = |_: &str, _: &str| -> Value { panic!("unexpected check") };
        assert!(job.run("tick", "linux", never).is_err());
        assert_eq!(job.run("enqueue", "linux", never)?["state"], "queued");
        assert!(job.path("queued").exists());
        for s in ["running", "queued", "passed"] {
            job.run("tick", "linux", |_, _| fixture(s))?;
            let reopened = Job { dir: &dir, id: "test-1" };
            assert_eq!(reopened.run("enqueue", "linux", never)?, fixture(s));
            assert!(reopened.path(s).exists());
        }
        fs::rename(job.path("passed"), job.path("running"))?;
        fs::write(job.path("tmp"), "partial")?;
        assert_eq!(job.run("tick", "linux", never)?, fixture("passed"));
        job.save(Some(&job.path("running")), &fixture("failed"))?;
        assert_eq!(job.run("tick", "linux", never)?, fixture("failed"));
        fs::remove_dir_all(dir)
    }
}
