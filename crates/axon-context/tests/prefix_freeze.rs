//! Round 4 tests proving KV-Cache `frozen_prefix` is 100% byte-identical across retries/follow-ups.

use std::collections::BTreeMap;

use axon_context::{ContextMode, RepoIndex, assemble_frozen_prompt, pack_context};

#[test]
fn frozen_prefix_is_byte_identical_across_initial_retry_and_followup_turns() {
    let mut sources = BTreeMap::new();
    sources.insert(
        "src/b.rs".into(),
        "pub fn helper(x: u32) -> u32 { x + 1 }\n".into(),
    );
    sources.insert(
        "src/a.rs".into(),
        "use crate::b::helper;\npub fn run(v: u32) -> u32 { helper(v) * 2 }\n".into(),
    );
    let idx = RepoIndex::rebuild_from_map(&sources).unwrap();
    let packed = pack_context(
        &idx,
        "src/a.rs",
        "run",
        ContextMode::StaticWithDynamicFallback,
    )
    .unwrap();

    let system = "You are a deterministic Rust worker. Do not edit tests.";
    let t1 = assemble_frozen_prompt(system, &packed, "Turn 1: fix run() for overflow.");
    let t2 = assemble_frozen_prompt(
        system,
        &packed,
        "Turn 2 (retry 1, attempt_id=att_2): previous test failed with panic at line 4.",
    );
    let t3 = assemble_frozen_prompt(
        system,
        &packed,
        "Turn 3 (follow-up, ts=999999): explain edge cases.",
    );

    assert_eq!(t1.frozen_prefix, t2.frozen_prefix);
    assert_eq!(t2.frozen_prefix, t3.frozen_prefix);
    assert_eq!(t1.prefix_hash, t2.prefix_hash);
    assert_eq!(t2.prefix_hash, t3.prefix_hash);
    assert_eq!(t1.prefix_bytes, t2.prefix_bytes);
    assert_eq!(t2.prefix_bytes, t3.prefix_bytes);
    assert_eq!(t1.prefix_hash.len(), 64);
    assert!(!t1.frozen_prefix.contains("retry 1"));
    assert!(!t1.frozen_prefix.contains("ts=999999"));
    assert_eq!(t1.as_chat_pairs()[0].0, "system");
    assert_eq!(t1.as_chat_pairs()[1].0, "user");
    assert!(t2.combined_text().starts_with(&t1.frozen_prefix));
}
