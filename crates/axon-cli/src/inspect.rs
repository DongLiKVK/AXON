//! Strictly read-only run diagnostics, timeline reconstruction, secret redaction,
//! and JSON/text/HTML rendering (`axon inspect`).

#[path = "inspect_bundle.rs"]
mod inspect_bundle;
#[path = "inspect_mcp.rs"]
mod inspect_mcp;
pub use inspect_bundle::{
    FailureClusterEntry, NegativeResultDigest, NegativeResultsSummary, PercentilePair,
    ProfileTraceSummary, ProxyGapSummary, StageTimingPercentiles, TokenAndCacheSummary,
    TraceDiagnosticBundle, build_trace_bundle,
};
pub use inspect_mcp::{
    HostMcpCheck, McpHandshakeProbe, MultiHostInspectReport, inspect_multi_host_setup,
    probe_http_mcp_handshake, render_multi_host_text,
};

use std::fmt::Write as _;
use std::path::Path;

use axon_core::EventPayload;
use axon_store::{SqliteStore, StoredBudgetRow, StoredDispatchRow, StoredTaskRow};
use serde::Serialize;

/// Output format for `axon inspect`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InspectFormat {
    Json,
    Text,
    Html,
}

/// Single event timeline row inside [`InspectReport`].
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineEntry {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub event_kind: String,
    pub summary: String,
}

/// Read-only inspection report emitted by `axon inspect`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectReport {
    pub schema_version: u32,
    #[serde(rename = "runId")]
    pub run_id: String,
    pub replay_ok: bool,
    pub has_scheduler_tables: bool,
    #[serde(default)]
    pub has_pool_tables: bool,
    pub event_count: usize,
    pub timeline: Vec<TimelineEntry>,
    pub budgets: Vec<StoredBudgetRow>,
    pub tasks: Vec<StoredTaskRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pool_dispatches: Vec<StoredDispatchRow>,
    pub failure_attributions: Vec<String>,
    pub recovery_commands: Vec<String>,
    pub warnings: Vec<String>,
}

/// Open `db_path` strictly read-only (`query_only = ON`) and inspect `run_id` safely.
/// Tolerates missing scheduler tables and degraded/corrupt event streams without panicking
/// or writing a single byte to the database.
pub fn inspect_run(db_path: &Path, run_id: &str) -> InspectReport {
    let mut report = InspectReport {
        schema_version: 1,
        run_id: redact_secrets(run_id),
        replay_ok: false,
        has_scheduler_tables: false,
        has_pool_tables: false,
        event_count: 0,
        timeline: Vec::new(),
        budgets: Vec::new(),
        tasks: Vec::new(),
        pool_dispatches: Vec::new(),
        failure_attributions: Vec::new(),
        recovery_commands: Vec::new(),
        warnings: Vec::new(),
    };

    let store = match SqliteStore::open_read_only(db_path) {
        Ok(s) => s,
        Err(e) => {
            report
                .warnings
                .push(redact_secrets(&format!("failed to open DB read-only: {e}")));
            return report;
        }
    };

    populate_recovery_diagnostics(&store, db_path, run_id, &mut report);
    populate_event_timeline(&store, run_id, &mut report);
    populate_pool_dispatches(&store, run_id, &mut report);

    if report.recovery_commands.is_empty() && !report.replay_ok {
        report.recovery_commands.push(redact_secrets(&format!(
            "axon recover --db \"{}\" --run-id \"{run_id}\" --json",
            db_path.display()
        )));
    }
    report
}

fn populate_recovery_diagnostics(
    store: &SqliteStore,
    db_path: &Path,
    run_id: &str,
    report: &mut InspectReport,
) {
    match store.diagnose_recovery(db_path, run_id, 0) {
        Ok(diag) => {
            report.has_scheduler_tables = diag.has_scheduler_tables;
            report.replay_ok = diag.replay.ok;
            report.budgets = diag.replay.budgets;
            report.tasks = diag.replay.tasks;
            for m in diag.replay.mismatches {
                report.failure_attributions.push(redact_secrets(&m));
            }
            for cmd in diag.recommended_commands {
                report.recovery_commands.push(redact_secrets(&cmd));
            }
            for u in diag.unknown_reservations {
                report.failure_attributions.push(redact_secrets(&format!(
                    "unknown reservation `{}` on task `{}` holds {} {} ({})",
                    u.reservation_id, u.task_id, u.held_amount, u.unit, u.reason
                )));
            }
            for o in diag.orphaned_active_reservations {
                report.failure_attributions.push(redact_secrets(&format!(
                    "orphaned active reservation `{}` on task `{}` holds {} {} ({})",
                    o.reservation_id, o.task_id, o.held_amount, o.unit, o.reason
                )));
            }
            for q in diag.reconciliation_pending_tasks {
                report.failure_attributions.push(redact_secrets(&format!(
                    "queue task `{}` in reconciliation_pending (epoch {}): {}",
                    q.task_id,
                    q.fencing_epoch,
                    q.last_error.unwrap_or_default()
                )));
            }
            for pm in diag.pending_post_merge_tasks {
                report.failure_attributions.push(redact_secrets(&format!(
                    "pending post-merge task `{}` (merged={}, receipt_present={}): {}",
                    pm.task_id,
                    pm.merged_commit.unwrap_or_else(|| "<unknown>".into()),
                    pm.merge_receipt_present,
                    pm.reason
                )));
            }
            for wd in diag.worktree_diagnostics {
                report.failure_attributions.push(redact_secrets(&wd));
            }
        }
        Err(e) => {
            report
                .warnings
                .push(redact_secrets(&format!("diagnose_recovery degraded: {e}")));
            if let Ok(rv) = store.replay_verify(run_id) {
                report.replay_ok = rv.ok;
                report.budgets = rv.budgets;
                report.tasks = rv.tasks;
                for m in rv.mismatches {
                    report.failure_attributions.push(redact_secrets(&m));
                }
            } else {
                report.warnings.push(format!(
                    "replay_verify unavailable for run `{}`",
                    redact_secrets(run_id)
                ));
            }
            if let Ok(b) = store.query_budget_rows(run_id) {
                report.budgets = b;
            }
            if let Ok(t) = store.query_task_rows(run_id) {
                report.tasks = t;
            }
        }
    }
}

fn populate_event_timeline(store: &SqliteStore, run_id: &str, report: &mut InspectReport) {
    match store.load_events(run_id, 0) {
        Ok(events) => {
            report.event_count = events.len();
            for env in events {
                let (kind, raw_summary) = summarize_event(&env.payload);
                if matches!(
                    env.payload,
                    EventPayload::BudgetMarkedUnknown { .. } | EventPayload::TaskCancelled { .. }
                ) || raw_summary.contains("failed")
                    || raw_summary.contains("drifted")
                    || raw_summary.contains("conflict")
                    || raw_summary.contains("rolled_back")
                {
                    report
                        .failure_attributions
                        .push(redact_secrets(&format!("seq {}: {}", env.seq, raw_summary)));
                }
                report.timeline.push(TimelineEntry {
                    seq: env.seq,
                    timestamp_ms: env.timestamp_ms,
                    event_kind: kind.to_string(),
                    summary: redact_secrets(&raw_summary),
                });
            }
        }
        Err(e) => {
            report
                .warnings
                .push(redact_secrets(&format!("load_events degraded: {e}")));
        }
    }
}

fn populate_pool_dispatches(store: &SqliteStore, run_id: &str, report: &mut InspectReport) {
    if let Ok(has_pool) = store.has_pool_tables() {
        report.has_pool_tables = has_pool;
        if has_pool && let Ok(rows) = store.query_dispatch_logs_for_run(run_id) {
            report.pool_dispatches = rows
                .into_iter()
                .map(|mut r| {
                    r.error_code = r.error_code.map(|e| redact_secrets(&e));
                    r.routing_reason = r.routing_reason.map(|e| redact_secrets(&e));
                    r.redaction_categories = r.redaction_categories.map(|e| redact_secrets(&e));
                    r.failure_signature = r.failure_signature.map(|e| redact_secrets(&e));
                    r.task_profile_key = r.task_profile_key.map(|e| redact_secrets(&e));
                    r
                })
                .collect();
        }
    }
}

fn summarize_event(payload: &EventPayload) -> (&'static str, String) {
    match payload {
        EventPayload::BudgetReserved { .. }
        | EventPayload::BudgetSettled { .. }
        | EventPayload::BudgetMarkedUnknown { .. }
        | EventPayload::BudgetUnknownReconciled { .. }
        | EventPayload::BudgetReleased { .. } => summarize_budget_event(payload),
        EventPayload::VerificationRecorded { .. }
        | EventPayload::BaselineChecked { .. }
        | EventPayload::MergeRecorded { .. }
        | EventPayload::PostMergeVerificationRecorded { .. }
        | EventPayload::DeliveryRecorded { .. } => summarize_delivery_event(payload),
        EventPayload::RunInitialized { budgets } => (
            "run_initialized",
            format!("initialized {} budget unit(s)", budgets.len()),
        ),
        EventPayload::TaskCreated { task_id, title } => {
            ("task_created", format!("task `{task_id}` created: {title}"))
        }
        EventPayload::AttemptDispatched {
            task_id,
            attempt_id,
            attempt_number,
            ..
        } => (
            "attempt_dispatched",
            format!("dispatched {task_id}/{attempt_id} (#{attempt_number})"),
        ),
        EventPayload::ExecutionFinished {
            task_id,
            attempt_id,
            status,
            summary,
        } => (
            "execution_finished",
            format!("{task_id}/{attempt_id} execution={status:?}: {summary}"),
        ),
        EventPayload::TaskCancelled { task_id, reason } => (
            "task_cancelled",
            format!("cancelled task `{task_id}`: {reason}"),
        ),
    }
}

fn summarize_delivery_event(payload: &EventPayload) -> (&'static str, String) {
    match payload {
        EventPayload::VerificationRecorded {
            task_id,
            attempt_id,
            status,
            tests_run,
            tests_failed,
            summary,
            ..
        } => (
            "verification_recorded",
            format!(
                "{task_id}/{attempt_id} verification={status:?} ({tests_run} run, {tests_failed} failed): {summary}"
            ),
        ),
        EventPayload::BaselineChecked {
            task_id,
            attempt_id,
            clean,
            reason,
            ..
        } => (
            "baseline_checked",
            format!(
                "{task_id}/{attempt_id} baseline_clean={clean} {}",
                reason.as_deref().unwrap_or("")
            ),
        ),
        EventPayload::MergeRecorded {
            task_id,
            attempt_id,
            status,
            diagnostic,
            ..
        } => (
            "merge_recorded",
            format!(
                "{task_id}/{attempt_id} merge={status:?} {}",
                diagnostic.as_deref().unwrap_or("")
            ),
        ),
        EventPayload::PostMergeVerificationRecorded {
            task_id,
            attempt_id,
            status,
            summary,
            ..
        } => (
            "post_merge_verification_recorded",
            format!("{task_id}/{attempt_id} post_merge={status:?}: {summary}"),
        ),
        EventPayload::DeliveryRecorded {
            task_id,
            attempt_id,
        } => (
            "delivery_recorded",
            format!("{task_id}/{attempt_id} delivered"),
        ),
        _ => unreachable!("non-delivery event routed to summarize_delivery_event"),
    }
}

fn summarize_budget_event(payload: &EventPayload) -> (&'static str, String) {
    match payload {
        EventPayload::BudgetReserved {
            reservation_id,
            task_id,
            unit,
            amount,
        } => (
            "budget_reserved",
            format!("reserved {amount} {unit} ({reservation_id}) for {task_id}"),
        ),
        EventPayload::BudgetSettled {
            reservation_id,
            unit,
            actual_amount,
            note,
            ..
        } => (
            "budget_settled",
            format!(
                "settled {actual_amount} {unit} ({reservation_id}) {}",
                note.as_deref().unwrap_or("")
            ),
        ),
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            unit,
            held_amount,
            reason,
            ..
        } => (
            "budget_marked_unknown",
            format!("marked unknown {held_amount} {unit} ({reservation_id}): {reason}"),
        ),
        EventPayload::BudgetUnknownReconciled {
            reservation_id,
            unit,
            actual_amount,
            note,
            ..
        } => (
            "budget_unknown_reconciled",
            format!(
                "reconciled {actual_amount} {unit} ({reservation_id}) {}",
                note.as_deref().unwrap_or("")
            ),
        ),
        EventPayload::BudgetReleased {
            reservation_id,
            unit,
            released_amount,
            reason,
            ..
        } => (
            "budget_released",
            format!("released {released_amount} {unit} ({reservation_id}): {reason}"),
        ),
        _ => unreachable!("non-budget event routed to summarize_budget_event"),
    }
}

/// Recursively redact secrets across all string leaves and object keys in a JSON value.
pub fn redact_json_value(val: &mut serde_json::Value) {
    match val {
        serde_json::Value::String(s) => {
            let redacted = redact_secrets(s);
            if redacted != *s {
                *s = redacted;
            }
        }
        serde_json::Value::Array(arr) => {
            for elem in arr {
                redact_json_value(elem);
            }
        }
        serde_json::Value::Object(map) => {
            let old_map = std::mem::take(map);
            for (k, mut v) in old_map {
                redact_json_value(&mut v);
                map.insert(redact_secrets(&k), v);
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

/// Deterministically redact common credential/token patterns (case-insensitive).
pub fn redact_secrets(input: &str) -> String {
    let (mut s, _, _) = axon_security::l0_redact::redact_text_lossless(input);
    // Keep legacy case-insensitive key/prefix coverage.
    for prefix in [
        "authorization:",
        "authorization=",
        "api_key=",
        "api_key:",
        "apikey=",
        "apikey:",
        "bearer ",
    ] {
        s = redact_after_prefix_ci(&s, prefix, "<REDACTED>");
    }
    for token_prefix in ["sk-", "tk_", "mdcg1."] {
        s = redact_token_prefix_ci(&s, token_prefix);
    }
    s
}

fn redact_after_prefix_ci(text: &str, prefix_lower: &str, replacement: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let plen = prefix_lower.len();
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    while let Some(rel) = lower[cursor..].find(prefix_lower) {
        let start = cursor + rel;
        let val_start_raw = start + plen;
        out.push_str(&text[cursor..val_start_raw]);
        let mut i = val_start_raw;
        while i < text.len() && matches!(text.as_bytes()[i], b' ' | b'\t') {
            out.push(text.as_bytes()[i] as char);
            i += 1;
        }
        // Preserve leading quote if present.
        let quote = text
            .as_bytes()
            .get(i)
            .copied()
            .filter(|&b| b == b'"' || b == b'\'');
        if let Some(q) = quote {
            out.push(q as char);
            i += 1;
        }
        // If `authorization:` value begins with `Bearer `, keep scheme word and redact token.
        if prefix_lower.starts_with("authorization") && lower[i..].starts_with("bearer ") {
            out.push_str(&text[i..i + 7]);
            i += 7;
        }
        let end = text[i..]
            .find(|c: char| {
                c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | ')' | ']' | '}')
            })
            .map_or(text.len(), |off| i + off);
        if end > i {
            out.push_str(replacement);
            cursor = end;
        } else {
            cursor = i;
        }
    }
    out.push_str(&text[cursor..]);
    out
}

fn redact_token_prefix_ci(text: &str, prefix_lower: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let plen = prefix_lower.len();
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    while let Some(rel) = lower[cursor..].find(prefix_lower) {
        let start = cursor + rel;
        let prev_is_alnum = text[..start]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric());
        if prev_is_alnum {
            out.push_str(&text[cursor..start + plen]);
            cursor = start + plen;
            continue;
        }
        let body_start = start + plen;
        let body_end = text[body_start..]
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')))
            .map_or(text.len(), |off| body_start + off);
        if body_end.saturating_sub(body_start) >= 6 {
            out.push_str(&text[cursor..body_start]);
            out.push_str("<REDACTED>");
            cursor = body_end;
        } else {
            out.push_str(&text[cursor..body_start]);
            cursor = body_start;
        }
    }
    out.push_str(&text[cursor..]);
    out
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

/// Render [`InspectReport`] as concise human-readable text.
pub fn render_text(report: &InspectReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "AXON inspect run_id={} replay_ok={} events={} scheduler_tables={}",
        report.run_id, report.replay_ok, report.event_count, report.has_scheduler_tables
    );
    if !report.budgets.is_empty() {
        let _ = writeln!(out, "Budgets:");
        for b in &report.budgets {
            let _ = writeln!(
                out,
                "  - {}: initial={} available={} reserved={} settled={} unknown_held={}",
                b.unit, b.initial, b.available, b.reserved, b.settled, b.unknown_held
            );
        }
    }
    if !report.tasks.is_empty() {
        let _ = writeln!(out, "Tasks:");
        for t in &report.tasks {
            let _ = writeln!(
                out,
                "  - {}: phase={} exec={} verify={} merge={} delivery={}",
                t.task_id,
                t.phase,
                t.execution_status,
                t.verification_status,
                t.merge_status,
                t.delivery_status
            );
        }
    }
    if !report.timeline.is_empty() {
        let _ = writeln!(out, "Timeline:");
        for e in &report.timeline {
            let _ = writeln!(
                out,
                "  [{}] t={} {} | {}",
                e.seq, e.timestamp_ms, e.event_kind, e.summary
            );
        }
    }
    if !report.pool_dispatches.is_empty() {
        let _ = writeln!(out, "Pool Dispatches:");
        for d in &report.pool_dispatches {
            let _ = writeln!(
                out,
                "  - {} slot={} status={} empty={} cost_known={} fc={} fr={} llm_ms={} redaction_hits={} prefix_bytes={}",
                d.request_id,
                d.slot_id,
                d.status,
                d.empty_output,
                d.cost_known,
                d.failure_class.as_deref().unwrap_or("-"),
                d.failure_reason.as_deref().unwrap_or("-"),
                d.timings.llm_wait_ms,
                d.redaction_hits,
                d.prefix_bytes
            );
        }
    }
    if !report.failure_attributions.is_empty() {
        let _ = writeln!(out, "Failures / Attributions:");
        for f in &report.failure_attributions {
            let _ = writeln!(out, "  - {f}");
        }
    }
    if !report.recovery_commands.is_empty() {
        let _ = writeln!(out, "Recovery Commands:");
        for c in &report.recovery_commands {
            let _ = writeln!(out, "  $ {c}");
        }
    }
    if !report.warnings.is_empty() {
        let _ = writeln!(out, "Warnings:");
        for w in &report.warnings {
            let _ = writeln!(out, "  ! {w}");
        }
    }
    out
}

/// Render [`InspectReport`] as a self-contained, HTML-escaped read-only replay report.
pub fn render_html(report: &InspectReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>AXON Inspect {}</title>\
         <style>body{{font-family:system-ui,sans-serif;max-width:960px;margin:2rem auto;padding:0 1rem;background:#111;color:#eee}}table{{width:100%;border-collapse:collapse;margin:1rem 0}}th,td{{border:1px solid #333;padding:.4rem .6rem;text-align:left;font-size:.9rem}}th{{background:#222}}code,pre{{background:#1c1c1c;padding:.15rem .35rem;border-radius:3px}}.bad{{color:#ff8080}}.ok{{color:#80ffaa}}</style></head><body>",
        escape_html(&report.run_id)
    );
    let status_cls = if report.replay_ok { "ok" } else { "bad" };
    let _ = writeln!(
        out,
        "<h1>AXON Run Inspect: <code>{}</code></h1><p>replay_ok=<strong class=\"{status_cls}\">{}</strong> | events={} | scheduler_tables={}</p>",
        escape_html(&report.run_id),
        report.replay_ok,
        report.event_count,
        report.has_scheduler_tables
    );
    let _ = writeln!(
        out,
        "<h2>Budgets</h2><table><tr><th>Unit</th><th>Initial</th><th>Available</th><th>Reserved</th><th>Settled</th><th>Unknown Held</th></tr>"
    );
    for b in &report.budgets {
        let _ = writeln!(
            out,
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape_html(&b.unit),
            b.initial,
            b.available,
            b.reserved,
            b.settled,
            b.unknown_held
        );
    }
    let _ = writeln!(
        out,
        "</table><h2>Timeline</h2><table><tr><th>Seq</th><th>Timestamp</th><th>Event</th><th>Summary</th></tr>"
    );
    for e in &report.timeline {
        let _ = writeln!(
            out,
            "<tr><td>{}</td><td>{}</td><td><code>{}</code></td><td>{}</td></tr>",
            e.seq,
            e.timestamp_ms,
            escape_html(&e.event_kind),
            escape_html(&e.summary)
        );
    }
    let _ = writeln!(out, "</table>");
    if !report.pool_dispatches.is_empty() {
        let _ = writeln!(
            out,
            "<h2>Pool Dispatches</h2><table><tr><th>Request</th><th>Slot</th><th>Status</th><th>Cost Known</th><th>Failure</th><th>Redaction Hits</th><th>Prefix Bytes</th><th>Routing</th></tr>"
        );
        for d in &report.pool_dispatches {
            let failure = match (d.failure_class.as_deref(), d.failure_reason.as_deref()) {
                (Some(c), Some(r)) => format!("{c}/{r}"),
                (Some(c), None) => c.to_string(),
                _ => "-".to_string(),
            };
            let _ = writeln!(
                out,
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                escape_html(&d.request_id),
                escape_html(&d.slot_id),
                escape_html(&d.status),
                d.cost_known,
                escape_html(&failure),
                d.redaction_hits,
                d.prefix_bytes,
                escape_html(d.routing_reason.as_deref().unwrap_or("-"))
            );
        }
        let _ = writeln!(out, "</table>");
    }
    if !report.failure_attributions.is_empty() {
        let _ = writeln!(out, "<h2>Failures / Attributions</h2><ul>");
        for f in &report.failure_attributions {
            let _ = writeln!(out, "<li>{}</li>", escape_html(f));
        }
        let _ = writeln!(out, "</ul>");
    }
    if !report.recovery_commands.is_empty() {
        let _ = writeln!(out, "<h2>Recovery Commands</h2><pre>");
        for c in &report.recovery_commands {
            let _ = writeln!(out, "{}", escape_html(c));
        }
        let _ = writeln!(out, "</pre>");
    }
    if !report.warnings.is_empty() {
        let _ = writeln!(out, "<h2>Warnings</h2><ul>");
        for w in &report.warnings {
            let _ = writeln!(out, "<li>{}</li>", escape_html(w));
        }
        let _ = writeln!(out, "</ul>");
    }
    let _ = writeln!(out, "</body></html>");
    out
}
