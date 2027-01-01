use axon_core::native_wire::{Frame, receive, send};
use std::{env, fs, path::PathBuf};

const NOW: u64 = 1000;
const MAX_BYTES: usize = 6144;
const DEADLINE_SKEW_MS: u64 = 30_000;
const REPAIRS: u64 = 2;

const EVENTS: [(&str, u64, &str, &str); 7] = [
    ("submit", 1, "soma", "axon"),
    ("progress", 2, "axon", "soma"),
    ("finish", 3, "axon", "soma"),
    ("review", 4, "axon", "lydi"),
    ("receipt", 5, "lydi", "soma"),
    ("verdict", 6, "lydi", "axon"),
    ("cancel", 2, "soma", "axon"),
];

fn fixture(kind: &str, seq: u64) -> Frame {
    Frame {
        v: 2,
        cap: "synoe.job/2".into(),
        kind: kind.into(),
        seq,
        issued: NOW,
        project: "p".into(),
        parent: "s".into(),
        task: "t".into(),
        job: "j".into(),
        base: "b".into(),
        model: "m".into(),
        policy: "q".into(),
        attempt: 1,
        budget: 100,
        used: if matches!(kind, "submit" | "cancel") {
            0
        } else {
            10
        },
        candidate: match kind {
            "finish" | "review" | "receipt" | "verdict" => "a".repeat(64),
            _ => String::new(),
        },
        decision: match kind {
            "receipt" | "verdict" => "accepted".into(),
            _ => String::new(),
        },
    }
}

fn check_receive(bytes: &[u8], sender: &str, receiver: &str, expected: &Frame) {
    let actual = receive(bytes, sender, receiver, NOW, expected)
        .unwrap_or_else(|e| panic!("receive {}: {}", expected.kind, e));
    assert!(bytes.len() <= MAX_BYTES, "oversized {}", expected.kind);
    assert_eq!(actual.v, expected.v);
    assert_eq!(actual.cap, expected.cap);
    assert_eq!(actual.kind, expected.kind);
    assert_eq!(actual.seq, expected.seq);
    assert_eq!(actual.issued, expected.issued);
    assert_eq!(actual.project, expected.project);
    assert_eq!(actual.parent, expected.parent);
    assert_eq!(actual.task, expected.task);
    assert_eq!(actual.job, expected.job);
    assert_eq!(actual.base, expected.base);
    assert_eq!(actual.model, expected.model);
    assert_eq!(actual.policy, expected.policy);
    assert_eq!(actual.attempt, expected.attempt);
    assert_eq!(actual.budget, expected.budget);
    assert_eq!(actual.used, expected.used);
    assert_eq!(actual.candidate, expected.candidate);
    assert_eq!(actual.decision, expected.decision);
}

#[test]
fn event_round_trips_and_directory_exchange() {
    let input = env::var_os("SYNOE_WIRE_IN").map(PathBuf::from);
    let output = env::var_os("SYNOE_WIRE_OUT").map(PathBuf::from);
    if let Some(dir) = &output {
        fs::create_dir_all(dir).unwrap_or_else(|e| panic!("create {}: {}", dir.display(), e));
    }
    for &(kind, seq, sender, receiver) in &EVENTS {
        let expected = fixture(kind, seq);
        let bytes = send(&expected, sender, receiver, NOW)
            .unwrap_or_else(|e| panic!("send {}: {}", kind, e));
        check_receive(&bytes, sender, receiver, &expected);

        // Validate before writing so a shared directory cannot mask missing or bad input.
        let filename = format!("{}.json", kind);
        if let Some(dir) = &input {
            let path = dir.join(&filename);
            let incoming =
                fs::read(&path).unwrap_or_else(|e| panic!("read {}: {}", path.display(), e));
            check_receive(&incoming, sender, receiver, &expected);
        }
        if let Some(dir) = &output {
            let path = dir.join(&filename);
            fs::write(&path, bytes).unwrap_or_else(|e| panic!("write {}: {}", path.display(), e));
        }
    }
}

fn valid_progress() -> (Frame, Vec<u8>) {
    let frame = fixture("progress", 2);
    let bytes = send(&frame, "axon", "soma", NOW).expect("serialize progress");
    check_receive(&bytes, "axon", "soma", &frame);
    (frame, bytes)
}

#[test]
fn rejects_reversed_roles() {
    let (frame, bytes) = valid_progress();
    assert!(send(&frame, "soma", "axon", NOW).is_err());
    assert!(receive(&bytes, "soma", "axon", NOW, &frame).is_err());
}

#[test]
fn rejects_invalid_version() {
    let (mut frame, _) = valid_progress();
    frame.v = 3;
    assert!(send(&frame, "axon", "soma", NOW).is_err());
}

#[test]
fn rejects_expired_frame() {
    let (frame, bytes) = valid_progress();
    let expired = NOW + DEADLINE_SKEW_MS + 1;
    assert!(receive(&bytes, "axon", "soma", expired, &frame).is_err());
}

#[test]
fn rejects_wrong_generation() {
    let (mut expected, bytes) = valid_progress();
    // A permitted retry is still a different generation from the original attempt.
    expected.attempt += 1;
    assert!(expected.attempt <= 1 + REPAIRS);
    assert!(receive(&bytes, "axon", "soma", NOW, &expected).is_err());
}

fn reject_added_member(member: &str) {
    let (frame, bytes) = valid_progress();
    let mut json = String::from_utf8(bytes).expect("UTF-8 progress JSON");
    let start = json.find('{').expect("progress object");
    json.insert_str(start + 1, &format!("{},", member));
    assert!(json.len() <= MAX_BYTES);
    assert!(receive(json.as_bytes(), "axon", "soma", NOW, &frame).is_err());
}

#[test]
fn rejects_duplicate_key_even_with_identical_value() {
    reject_added_member(r#""v":2"#);
}

#[test]
fn rejects_extra_field() {
    reject_added_member(r#""unexpected":true"#);
}

#[test]
fn rejects_over_budget_usage() {
    let (mut frame, _) = valid_progress();
    frame.used = frame.budget + 1;
    assert!(send(&frame, "axon", "soma", NOW).is_err());
}
