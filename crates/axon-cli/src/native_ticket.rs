use axon_core::native_wire::{Frame, receive, send};
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

fn unix_ms() -> Result<u64, String> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?;
    u64::try_from(elapsed.as_millis()).map_err(|e| e.to_string())
}

fn read(path: &Path) -> Result<Vec<u8>, String> {
    fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))
}

fn parse(bytes: &[u8]) -> Result<Frame, String> {
    serde_json::from_slice(bytes).map_err(|e| format!("invalid ticket: {e}"))
}

fn create(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| format!("create {}: {e}", path.display()))?;
    file.write_all(bytes)
        .map_err(|e| format!("write {}: {e}", path.display()))
}

fn check_submit(f: &Frame) -> Result<(), String> {
    if f.project != "Soma"
        || f.model != "gpt-6.3-astra"
        || f.policy != "roles-zh-v2"
        || f.attempt != 1
        || f.budget > 32_000
        || f.kind != "submit"
        || f.seq != 1
    {
        return Err("invalid Soma submission".into());
    }
    Ok(())
}

pub fn run(root: &Path) -> Result<(), String> {
    let mut expected = parse(&read(&root.join("approved.json"))?)?;
    let bytes = read(&root.join("request.json"))?;
    let request = parse(&bytes)?;
    expected.issued = request.issued;
    check_submit(&expected)?;
    if request != expected {
        return Err("request differs from approval".into());
    }
    let now = unix_ms()?;
    let submit = receive(&bytes, "soma", "axon", now, &expected)?;
    if submit != expected {
        return Err("received frame differs from approval".into());
    }
    let validated = send(&submit, "soma", "axon", now)?;
    create(&root.join("claimed.json"), &validated)?;
    let mut out = io::stdout().lock();
    out.write_all(&validated)
        .and_then(|_| out.write_all(b"\n"))
        .and_then(|_| out.flush())
        .map_err(|e| e.to_string())
}

pub fn emit(root: &Path, seq: u64, used: u64, digest: &str) -> Result<(), String> {
    if seq < 2 {
        return Err("event sequence must start at 2".into());
    }
    let mut f = parse(&read(&root.join("claimed.json"))?)?;
    check_submit(&f)?;
    // Stored frames were admitted earlier; do not expire a running job.
    send(&f, "soma", "axon", f.issued)?;
    let mut last_used = f.used;
    if seq > 2 {
        let previous = seq - 1;
        let prior = parse(&read(&root.join(format!("{previous}.json")))?)?;
        let mut expected = f.clone();
        expected.kind = "progress".into();
        expected.seq = previous;
        expected.issued = prior.issued;
        expected.used = prior.used;
        expected.candidate.clear();
        if prior != expected || prior.used < last_used {
            return Err("expected preceding progress event for this claim".into());
        }
        send(&prior, "axon", "soma", prior.issued)?;
        last_used = prior.used;
    }
    if used < last_used || used > f.budget {
        return Err("usage decreased or exceeded budget".into());
    }

    let now = unix_ms()?;
    let finishing = !digest.is_empty();
    f.kind = if finishing { "finish" } else { "progress" }.into();
    f.seq = seq;
    f.used = used;
    f.issued = now;
    f.candidate = digest.into();
    let event = send(&f, "axon", "soma", now)?;
    let review = if finishing {
        let mut review = f.clone();
        review.kind = "review".into();
        Some(send(&review, "axon", "lydi", now)?)
    } else {
        None
    };
    create(&root.join(format!("{seq}.json")), &event)?;
    if let Some(bytes) = review {
        create(&root.join("review.json"), &bytes)?;
    }
    Ok(())
}
