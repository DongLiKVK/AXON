use axon_pool_transport::http::{ToolCall, ToolChatMessage, ToolFunctionCall};
use axon_pool_worktree::http_writer::fold::{
    FOLD_KEEP_RECENT_ROUNDS, FOLD_MIN_CONTENT_BYTES, FOLD_MIN_TURN, fold_stale_tool_outputs,
};
use serde_json::{Value, json};

fn assistant_with_call(id: &str, name: &str) -> ToolChatMessage {
    ToolChatMessage {
        role: "assistant".to_string(),
        content: None,
        tool_call_id: None,
        tool_calls: Some(vec![ToolCall {
            id: id.to_string(),
            kind: "function".to_string(),
            function: ToolFunctionCall {
                name: name.to_string(),
                arguments: "{}".to_string(),
            },
            extra_content: None,
        }]),
        extra_content: None,
    }
}

fn tool_msg(id: &str, content: String) -> ToolChatMessage {
    ToolChatMessage::tool_result(id, content)
}

#[test]
fn fold_skips_early_turns_and_preserves_recent_two_rounds() {
    let big_read = json!({
        "ok": true,
        "path": "src/lib.rs",
        "start_line": 1,
        "end_line": 80,
        "content": "fn f() { let x = 1; }\n".repeat(40),
    })
    .to_string();
    assert!(big_read.len() > FOLD_MIN_CONTENT_BYTES);

    let big_verify_fail = json!({
        "ok": false,
        "exitCode": 101,
        "errorSignature": "E0308: mismatched types",
        "output": "error[E0308]: mismatched types\n".repeat(30),
    })
    .to_string();

    let mut msgs = vec![
        ToolChatMessage::system("sys"),
        ToolChatMessage::user("task"),
        assistant_with_call("c1", "read_file"),
        tool_msg("c1", big_read.clone()),
        assistant_with_call("c2", "run_verify"),
        tool_msg("c2", big_verify_fail.clone()),
        assistant_with_call("c3", "find_symbol"),
        tool_msg("c3", big_read.clone()),
        assistant_with_call("c4", "edit_file"),
        tool_msg("c4", big_read.clone()),
    ];
    let orig_ids: Vec<_> = msgs.iter().map(|m| m.tool_call_id.clone()).collect();

    // Turns 1..=3 must never fold.
    assert_eq!(FOLD_MIN_TURN, 4);
    assert_eq!(FOLD_KEEP_RECENT_ROUNDS, 2);
    assert_eq!(fold_stale_tool_outputs(&mut msgs, 3), 0);

    // Turn 4 folds c1 and c2 while leaving c3 and c4 completely verbatim.
    let folded = fold_stale_tool_outputs(&mut msgs, 4);
    assert_eq!(folded, 2);

    let cp1: Value = serde_json::from_str(msgs[3].content.as_deref().unwrap()).unwrap();
    assert_eq!(cp1["folded"], true);
    assert_eq!(cp1["tool"], "read_file");
    assert_eq!(cp1["path"], "src/lib.rs");
    assert_eq!(cp1["start_line"], 1);
    assert!(msgs[3].content.as_deref().unwrap().len() < big_read.len() / 2);

    let cp2: Value = serde_json::from_str(msgs[5].content.as_deref().unwrap()).unwrap();
    assert_eq!(cp2["folded"], true);
    assert_eq!(cp2["ok"], false);
    assert_eq!(cp2["exitCode"], 101);
    assert_eq!(cp2["errorSignature"], "E0308: mismatched types");

    // Recent 2 rounds stay untouched.
    assert_eq!(msgs[7].content.as_deref(), Some(big_read.as_str()));
    assert_eq!(msgs[9].content.as_deref(), Some(big_read.as_str()));

    // Pairing & order remain strictly preserved.
    let after_ids: Vec<_> = msgs.iter().map(|m| m.tool_call_id.clone()).collect();
    assert_eq!(orig_ids, after_ids);

    // Idempotent on second call.
    assert_eq!(fold_stale_tool_outputs(&mut msgs, 5), 0);
}
