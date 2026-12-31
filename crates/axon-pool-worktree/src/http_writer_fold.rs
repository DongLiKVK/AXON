//! GCC-style stale/failed tool-output context folding for the HTTP writer loop.
//!
//! Preserves exact OpenAI `assistant(tool_calls) -> tool(tool_call_id)` pairing and order
//! by rewriting only older (>2 rounds prior) large `tool` message bodies in place into
//! compact JSON checkpoints retaining path, ok status, error signature, and key counts.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use axon_pool_transport::http::ToolChatMessage;

/// First turn index at which stale tool outputs become eligible for folding.
pub const FOLD_MIN_TURN: usize = 4;
/// Number of most-recent tool-call rounds kept completely verbatim.
pub const FOLD_KEEP_RECENT_ROUNDS: usize = 2;
/// Minimum content length in bytes before an older tool output is folded.
pub const FOLD_MIN_CONTENT_BYTES: usize = 512;

/// Fold stale (>2 rounds old) large (`>512B`) `tool` messages in place while preserving
/// exact `tool_call_id` pairing and order. Returns the number of folded messages.
pub fn fold_stale_tool_outputs(messages: &mut [ToolChatMessage], current_turn: usize) -> usize {
    if current_turn < FOLD_MIN_TURN {
        return 0;
    }
    let round_indices: Vec<usize> = messages
        .iter()
        .enumerate()
        .filter(|(_, m)| {
            m.role == "assistant"
                && m.tool_calls.as_ref().is_some_and(|tcs| !tcs.is_empty())
        })
        .map(|(i, _)| i)
        .collect();
    if round_indices.len() <= FOLD_KEEP_RECENT_ROUNDS {
        return 0;
    }
    let cutoff = round_indices.len() - FOLD_KEEP_RECENT_ROUNDS;
    let mut stale_ids: BTreeMap<String, String> = BTreeMap::new();
    for &idx in &round_indices[..cutoff] {
        if let Some(ref tcs) = messages[idx].tool_calls {
            for tc in tcs {
                stale_ids.insert(tc.id.clone(), tc.function.name.clone());
            }
        }
    }
    if stale_ids.is_empty() {
        return 0;
    }

    let mut folded_count = 0usize;
    for msg in messages.iter_mut() {
        if msg.role != "tool" {
            continue;
        }
        let Some(ref call_id) = msg.tool_call_id else {
            continue;
        };
        let Some(tool_name) = stale_ids.get(call_id) else {
            continue;
        };
        let Some(ref raw) = msg.content else {
            continue;
        };
        if raw.len() <= FOLD_MIN_CONTENT_BYTES || raw.contains("\"folded\":true") {
            continue;
        }
        let orig_bytes = raw.len();
        let checkpoint = build_checkpoint(tool_name, raw, orig_bytes);
        if checkpoint.len() < orig_bytes {
            msg.content = Some(checkpoint);
            folded_count += 1;
        }
    }
    folded_count
}

fn build_checkpoint(tool_name: &str, raw: &str, orig_bytes: usize) -> String {
    let parsed: Option<Value> = serde_json::from_str(raw).ok();
    let Some(val) = parsed else {
        let preview = first_utf8_chars(raw, 120);
        return json!({
            "folded": true,
            "tool": tool_name,
            "origBytes": orig_bytes,
            "summary": preview,
        })
        .to_string();
    };

    let mut cp = serde_json::Map::new();
    cp.insert("folded".into(), json!(true));
    cp.insert("tool".into(), json!(tool_name));
    cp.insert("origBytes".into(), json!(orig_bytes));
    if let Some(ok) = val.get("ok") {
        cp.insert("ok".into(), ok.clone());
    }
    for key in [
        "path",
        "start_line",
        "end_line",
        "startLine",
        "endLine",
        "total_lines",
        "totalLines",
        "exitCode",
        "exit_code",
        "errorSignature",
        "matchCount",
        "definitionCount",
        "callerCount",
        "count",
        "truncated",
        "name",
        "query",
    ] {
        if let Some(v) = val.get(key) {
            cp.insert(key.into(), v.clone());
        }
    }
    if let Some(err) = val.get("error").and_then(Value::as_str) {
        cp.insert("error".into(), json!(first_utf8_chars(err, 160)));
    }
    if let Some(out) = val
        .get("output")
        .or_else(|| val.get("stderr"))
        .and_then(Value::as_str)
    {
        cp.insert("outputHint".into(), json!(first_utf8_chars(out, 140)));
    }
    Value::Object(cp).to_string()
}

fn first_utf8_chars(s: &str, max_bytes: usize) -> String {
    let norm = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if norm.len() <= max_bytes {
        return norm;
    }
    let mut end = max_bytes;
    while end > 0 && !norm.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &norm[..end])
}
