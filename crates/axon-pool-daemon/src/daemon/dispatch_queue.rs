use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use axon_pool_scheduler::scheduler::{
    AdmissionCheck, DispatchLiveCallback, DispatchLiveEvent, PoolScheduler, wall_now_ms,
};
use axon_pool_transport::cli_driver::CliProgressEvent;

use super::super::lifecycle::ServerBlockingState;
use super::super::{
    AdmissionOutcome, AdmissionSender, DaemonJob, DaemonState, MAX_TITLE_CHARS, QueuedEntry,
};

pub(super) struct QueueAdmissionCtx<'a> {
    pub(super) job_id: &'a str,
    pub(super) role: &'static str,
    pub(super) pinned_slot: Option<&'a str>,
    pub(super) enqueued_at_ms: u64,
    pub(super) cancel_flag: &'a AtomicBool,
    pub(super) admission_tx: &'a Option<AdmissionSender>,
}

enum InitialAdmission<P> {
    Acquired(P),
    Enqueued,
    Terminated,
}

const BLOCKED_EPOCH_REPROBE_MS: u64 = 200;

fn is_entry_blocked_for_epoch(entry: &QueuedEntry, epoch: u64, now_ms: u64) -> bool {
    entry.blocked_epoch == Some(epoch)
        && entry
            .blocked_at_ms
            .is_some_and(|t| now_ms.saturating_sub(t) < BLOCKED_EPOCH_REPROBE_MS)
}

fn has_same_pinned_slot_ahead(
    entry: &QueuedEntry,
    role: &'static str,
    pinned_slot: Option<&str>,
) -> bool {
    pinned_slot.is_some() && entry.role == role && entry.pinned_slot.as_deref() == pinned_slot
}

fn is_queue_turn(
    queue: &VecDeque<QueuedEntry>,
    job_id: &str,
    role: &'static str,
    pinned_slot: Option<&str>,
    epoch: u64,
    now_ms: u64,
    role_fast_lane_free: bool,
) -> bool {
    let filter_role = role_fast_lane_free && matches!(role, "readonly" | "writer");
    for entry in queue {
        if filter_role && entry.role != role {
            continue;
        }
        if entry.job_id == job_id {
            return !is_entry_blocked_for_epoch(entry, epoch, now_ms);
        }
        // Strict FIFO for jobs explicitly pinned to the same slot: never bypass an earlier
        // waiter even if its prior probe hit blocked_epoch before a slot release raced in.
        if has_same_pinned_slot_ahead(entry, role, pinned_slot) {
            return false;
        }
        if !is_entry_blocked_for_epoch(entry, epoch, now_ms) {
            return false;
        }
    }
    false
}

pub(in crate::daemon) fn remove_from_queue(state: &DaemonState, job_id: &str) {
    let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
    let before = queue.len();
    queue.retain(|e| e.job_id != job_id);
    if queue.len() != before {
        state.queue_turn_seq.fetch_add(1, Ordering::Release);
    }
}

pub(in crate::daemon) fn queue_position(state: &DaemonState, job_id: &str) -> Option<usize> {
    let queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
    queue
        .iter()
        .position(|e| e.job_id == job_id)
        .map(|idx| idx + 1)
}

fn mark_job_running(state: &DaemonState, job_id: &str, queue_wait_ms: u64) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id)
        && job.status == "queued"
        && !job.cancel_flag.load(Ordering::Acquire)
    {
        job.status = "running";
        job.started_at_ms = Some(now);
        job.queue_wait_ms = queue_wait_ms;
        job.stage = "probing_slots".to_string();
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.blocking_state = None;
        job.blocking_reason = None;
        job.last_event = Some("已获准执行".into());
    }
}

fn remove_job(state: &DaemonState, job_id: &str) {
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    jobs.map.remove(job_id);
    jobs.order.retain(|id| id != job_id);
    state.job_events.notify_all();
}

fn send_admission(tx: &Option<AdmissionSender>, val: AdmissionOutcome) {
    if let Some(sender) = tx {
        let _ = sender.send(val);
    }
}

pub(super) fn new_queued_daemon_job(
    job_id: String,
    role: &'static str,
    title: String,
    enqueued_at_ms: u64,
    cancel_flag: Arc<AtomicBool>,
    workspace: Option<(PathBuf, Vec<String>)>,
) -> DaemonJob {
    let (workspace_root, owned_files) = match workspace {
        Some((root, files)) => (Some(root), files),
        None => (None, Vec::new()),
    };
    DaemonJob {
        job_id,
        role,
        title,
        status: "queued",
        stage: "queued".to_string(),
        slot_id: None,
        slot_display_name: None,
        family: None,
        model: None,
        cost_tier: None,
        backend_kind: None,
        result: None,
        error: None,
        workspace_root,
        owned_files,
        worktree_path: None,
        enqueued_at_ms,
        started_at_ms: None,
        queue_wait_ms: 0,
        finished_at_ms: None,
        stage_changed_at_ms: enqueued_at_ms,
        last_activity_at_ms: enqueued_at_ms,
        tool_calls: 0,
        last_tool_name: None,
        stream_bytes: 0,
        heartbeat_count: 0,
        last_event: None,
        cancel_flag,
        cancel_requested_at_ms: None,
        retry_meta: None,
        blocking_state: None,
        blocking_reason: None,
        archived: false,
        swarm_id: None,
        parent_job_id: None,
        prefill_elapsed_ms: None,
        estimated_context_tokens: None,
        warnings: Vec::new(),
    }
}

pub(super) fn parse_string_array(args: &Value, key: &str) -> Vec<String> {
    args.get(key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn parse_timeout_ms(args: &Value) -> Result<Option<u64>, String> {
    match args.get("timeoutMs") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => match v.as_u64() {
            Some(ms) if ms >= 50 => Ok(Some(ms.min(600_000))),
            _ => Err("invalid timeoutMs: expected integer >= 50".into()),
        },
    }
}

pub(super) fn parse_hedge_after_ms(args: &Value) -> Result<Option<u64>, String> {
    match args.get("hedgeAfterMs") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => match v.as_u64() {
            Some(0) => Ok(Some(0)),
            Some(ms) if (50..=300_000).contains(&ms) => Ok(Some(ms)),
            _ => Err("invalid hedgeAfterMs: expected 0 or integer in 50..=300000".into()),
        },
    }
}

pub(super) fn build_async_dispatch_response(
    job_id: &str,
    (initial_status, queue_pos): (&'static str, Option<usize>),
) -> Value {
    let mut resp = json!({
        "ok": true,
        "jobId": job_id,
        "status": initial_status,
    });
    if let Some(pos) = queue_pos {
        resp["queuePosition"] = json!(pos);
    }
    resp
}

fn try_initial_admission<P, R, F>(
    state: &DaemonState,
    sched: &PoolScheduler,
    ctx: &QueueAdmissionCtx<'_>,
    try_reserve: &mut R,
    has_fast_lane_free: &mut F,
) -> Result<InitialAdmission<P>, String>
where
    R: FnMut(u64) -> Result<P, AdmissionCheck>,
    F: FnMut(u64) -> bool,
{
    let policy = &sched.config().policy;
    let max_queue_depth = policy.max_queue_depth;
    let queue_wait_ms = policy.queue_wait_ms;

    if ctx.cancel_flag.load(Ordering::Acquire) {
        finish_cancelled(state, ctx.job_id);
        send_admission(ctx.admission_tx, Ok(("cancelled", None)));
        return Ok(InitialAdmission::Terminated);
    }

    let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
    let epoch = sched.slot_release_epoch();
    let fast_lane_free = has_fast_lane_free(ctx.enqueued_at_ms);
    let same_pinned_ahead = queue
        .iter()
        .any(|e| has_same_pinned_slot_ahead(e, ctx.role, ctx.pinned_slot));
    let can_try_immediately = !same_pinned_ahead
        && (queue
            .iter()
            .all(|e| is_entry_blocked_for_epoch(e, epoch, ctx.enqueued_at_ms))
            || (fast_lane_free
                && matches!(ctx.role, "readonly" | "writer")
                && queue
                    .iter()
                    .filter(|e| e.role == ctx.role)
                    .all(|e| is_entry_blocked_for_epoch(e, epoch, ctx.enqueued_at_ms))));
    let mut initial_blocked = (None, None);
    if can_try_immediately {
        match try_reserve(ctx.enqueued_at_ms) {
            Ok(permit) => {
                drop(queue);
                mark_job_running(state, ctx.job_id, 0);
                send_admission(ctx.admission_tx, Ok(("running", None)));
                return Ok(InitialAdmission::Acquired(permit));
            }
            Err(AdmissionCheck::PermanentUnavailable(msg)) => {
                drop(queue);
                finish_failed(state, ctx.job_id, msg);
                send_admission(ctx.admission_tx, Ok(("failed", None)));
                return Ok(InitialAdmission::Terminated);
            }
            Err(AdmissionCheck::BusyWaitable | AdmissionCheck::ReadyNow) => {
                initial_blocked = (Some(epoch), Some(ctx.enqueued_at_ms));
            }
        }
    }

    if max_queue_depth == 0 || queue_wait_ms == 0 {
        drop(queue);
        remove_job(state, ctx.job_id);
        let msg = "all eligible slots are busy (queueing disabled)".to_string();
        send_admission(ctx.admission_tx, Err(msg.clone()));
        return Err(msg);
    }
    if queue.len() >= max_queue_depth {
        let len = queue.len();
        drop(queue);
        remove_job(state, ctx.job_id);
        let msg = format!("dispatch queue is full ({len}/{max_queue_depth})");
        send_admission(ctx.admission_tx, Err(msg.clone()));
        return Err(msg);
    }

    queue.push_back(QueuedEntry {
        job_id: ctx.job_id.to_string(),
        role: ctx.role,
        pinned_slot: ctx.pinned_slot.map(str::to_string),
        enqueued_at_ms: ctx.enqueued_at_ms,
        blocked_epoch: initial_blocked.0,
        blocked_at_ms: initial_blocked.1,
    });
    let pos = queue.len();
    state.queue_turn_seq.fetch_add(1, Ordering::Release);
    drop(queue);
    send_admission(ctx.admission_tx, Ok(("queued", Some(pos))));
    Ok(InitialAdmission::Enqueued)
}

fn wait_for_queued_permit<P, R, F>(
    state: &DaemonState,
    sched: &PoolScheduler,
    ctx: &QueueAdmissionCtx<'_>,
    try_reserve: &mut R,
    has_fast_lane_free: &mut F,
) -> Option<(P, u64)>
where
    R: FnMut(u64) -> Result<P, AdmissionCheck>,
    F: FnMut(u64) -> bool,
{
    let queue_wait_ms = sched.config().policy.queue_wait_ms;
    let wait_t0 = Instant::now();
    let deadline = wait_t0 + Duration::from_millis(queue_wait_ms);
    loop {
        if state.shutdown.load(Ordering::Acquire) {
            remove_from_queue(state, ctx.job_id);
            finish_failed(state, ctx.job_id, "daemon shutting down".into());
            sched.notify_all_waiters();
            return None;
        }
        if ctx.cancel_flag.load(Ordering::Acquire) {
            remove_from_queue(state, ctx.job_id);
            finish_cancelled(state, ctx.job_id);
            sched.notify_all_waiters();
            return None;
        }
        if Instant::now() >= deadline {
            remove_from_queue(state, ctx.job_id);
            finish_failed(
                state,
                ctx.job_id,
                format!("queue wait timeout after {queue_wait_ms}ms"),
            );
            sched.notify_all_waiters();
            return None;
        }

        let turn_seq = state.queue_turn_seq.load(Ordering::Acquire);
        let epoch;
        let now_ms = wall_now_ms();
        let mut self_blocked = false;
        let mut woke_successor = false;
        {
            let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
            epoch = sched.slot_release_epoch();
            let fast_lane_free = has_fast_lane_free(now_ms);
            if is_queue_turn(
                &queue,
                ctx.job_id,
                ctx.role,
                ctx.pinned_slot,
                epoch,
                now_ms,
                fast_lane_free,
            ) {
                match try_reserve(now_ms) {
                    Ok(permit) => {
                        queue.retain(|e| e.job_id != ctx.job_id);
                        state.queue_turn_seq.fetch_add(1, Ordering::Release);
                        drop(queue);
                        let waited = wait_t0.elapsed().as_millis() as u64;
                        mark_job_running(state, ctx.job_id, waited);
                        sched.notify_all_waiters();
                        return Some((permit, waited));
                    }
                    Err(AdmissionCheck::PermanentUnavailable(msg)) => {
                        queue.retain(|e| e.job_id != ctx.job_id);
                        state.queue_turn_seq.fetch_add(1, Ordering::Release);
                        drop(queue);
                        finish_failed(state, ctx.job_id, msg);
                        sched.notify_all_waiters();
                        return None;
                    }
                    Err(AdmissionCheck::BusyWaitable | AdmissionCheck::ReadyNow) => {
                        if let Some(entry) = queue.iter_mut().find(|e| e.job_id == ctx.job_id) {
                            entry.blocked_epoch = Some(epoch);
                            entry.blocked_at_ms = Some(now_ms);
                        }
                        state.queue_turn_seq.fetch_add(1, Ordering::Release);
                        self_blocked = true;
                        woke_successor = true;
                    }
                }
            } else if let Some(entry) = queue.iter().find(|e| e.job_id == ctx.job_id) {
                self_blocked = is_entry_blocked_for_epoch(entry, epoch, now_ms);
            }
        }
        if woke_successor {
            sched.wake_waiters_same_epoch();
        }

        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            continue;
        }
        if self_blocked {
            let _ = sched.wait_for_slot_release(epoch, rem.min(Duration::from_millis(200)));
        } else if state.queue_turn_seq.load(Ordering::Acquire) == turn_seq
            && sched.slot_release_epoch() == epoch
        {
            let _ = sched.wait_for_slot_or_turn(epoch, rem.min(Duration::from_millis(200)));
        }
    }
}

pub(super) fn acquire_queued_permit<P, R, F>(
    state: &DaemonState,
    sched: &PoolScheduler,
    ctx: &QueueAdmissionCtx<'_>,
    mut try_reserve: R,
    mut has_fast_lane_free: F,
) -> Result<Option<(P, u64)>, String>
where
    R: FnMut(u64) -> Result<P, AdmissionCheck>,
    F: FnMut(u64) -> bool,
{
    match try_initial_admission(state, sched, ctx, &mut try_reserve, &mut has_fast_lane_free)? {
        InitialAdmission::Acquired(permit) => Ok(Some((permit, 0))),
        InitialAdmission::Terminated => Ok(None),
        InitialAdmission::Enqueued => Ok(wait_for_queued_permit(
            state,
            sched,
            ctx,
            &mut try_reserve,
            &mut has_fast_lane_free,
        )),
    }
}

pub(super) fn finish_failed(state: &DaemonState, job_id: &str, error: String) {
    let now = wall_now_ms();
    let needs_human = axon_pool_transport::cli_driver::is_blocked_human_error(&error);
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        job.status = "failed";
        job.stage = "failed".to_string();
        if needs_human {
            job.blocking_state = Some(ServerBlockingState::NeedsHuman);
            job.blocking_reason = Some(error.clone());
        }
        job.error = Some(error);
        job.finished_at_ms = Some(now);
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("执行失败".into());
    }
    state.job_events.notify_all();
}

pub(in crate::daemon) fn finish_cancelled(state: &DaemonState, job_id: &str) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        job.status = "cancelled";
        job.stage = "cancelled".to_string();
        job.error = Some("cancelled by user".into());
        job.blocking_state = Some(ServerBlockingState::Stopped);
        job.blocking_reason = Some("cancelled by user".into());
        job.finished_at_ms = Some(now);
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("任务已取消".into());
    }
    state.job_events.notify_all();
}

pub(super) fn make_job_title(prompt: &str) -> String {
    let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(prompt);
    let collapsed = redacted.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= MAX_TITLE_CHARS {
        collapsed
    } else {
        let mut out: String = collapsed
            .chars()
            .take(MAX_TITLE_CHARS.saturating_sub(1))
            .collect();
        out.push('…');
        out
    }
}

pub(in crate::daemon) fn stage_label_zh(stage: &str) -> &'static str {
    match stage {
        "queued" => "排队中",
        "creating_worktree" => "创建隔离工作树",
        "probing_slots" => "探测可用槽位",
        "models" => "读取模型列表",
        "usage" => "检查账号额度",
        "prefill" => "首字预填充",
        "running_model" | "running" => "模型执行中",
        "thinking" => "思考中",
        "tool" => "调用工具",
        "text" => "生成输出",
        "verifying" => "运行验证命令",
        "quota_after" => "收尾额度采样",
        "inspecting_changes" => "核查工作树改动",
        "cancelling" => "终止中",
        "completed" => "已完成",
        "failed" => "失败",
        "cancelled" => "已取消",
        _ => "执行中",
    }
}

pub(super) fn set_job_stage(
    state: &DaemonState,
    job_id: &str,
    stage: &str,
    last_event: Option<&str>,
) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        if job.stage != stage {
            job.stage = stage.to_string();
            job.stage_changed_at_ms = now;
        }
        if job.cancel_requested_at_ms.is_none()
            && !matches!(stage, "cancelling" | "failed" | "cancelled")
        {
            job.blocking_state = None;
            job.blocking_reason = None;
        }
        job.last_activity_at_ms = now;
        if let Some(ev) = last_event {
            job.last_event = Some(ev.to_string());
        }
    }
}

fn apply_progress_event(job: &mut DaemonJob, ev: CliProgressEvent, now: u64) {
    job.heartbeat_count = job.heartbeat_count.saturating_add(1);
    job.last_activity_at_ms = now;
    if job.cancel_requested_at_ms.is_none() {
        job.blocking_state = None;
        job.blocking_reason = None;
    }
    if let Some(m) = ev.model.filter(|s| !s.is_empty()) {
        job.model = Some(m);
    }
    if let Some(tc) = ev.tool_calls {
        job.tool_calls = job.tool_calls.max(tc);
    }
    if let Some(b) = ev.bytes {
        job.stream_bytes = job.stream_bytes.max(b);
    }
    if let Some(tn) = ev.tool_name.filter(|s| !s.is_empty()) {
        job.last_tool_name = Some(tn);
    }
    let next_stage = ev
        .stage
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(ev.step_state.as_deref().filter(|s| !s.is_empty()));
    if let Some(st) = next_stage
        && job.cancel_requested_at_ms.is_none()
        && job.stage != st
    {
        job.stage = st.to_string();
        job.stage_changed_at_ms = now;
    }
    let readable = if next_stage == Some("tool") {
        match (job.tool_calls > 0, job.last_tool_name.as_deref()) {
            (true, Some(tool)) => format!("调用工具 #{} · {tool}", job.tool_calls),
            (false, Some(tool)) => format!("调用工具 {tool}"),
            (true, None) => format!("调用工具 #{}", job.tool_calls),
            (false, None) => stage_label_zh("tool").to_string(),
        }
    } else if let Some(st) = next_stage {
        stage_label_zh(st).to_string()
    } else if ev.bytes.is_some() {
        format!("已接收 {} B", job.stream_bytes)
    } else {
        "收到执行心跳".to_string()
    };
    job.last_event = Some(readable);
}

pub(super) fn make_live_observer(state: &Arc<DaemonState>, job_id: &str) -> DispatchLiveCallback {
    let state_bg = Arc::clone(state);
    let job_id_owned = job_id.to_string();
    Arc::new(move |event: DispatchLiveEvent| {
        let now = wall_now_ms();
        let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get_mut(&job_id_owned) else {
            return;
        };
        match event {
            DispatchLiveEvent::Stage { stage, detail } => {
                if job.cancel_requested_at_ms.is_none() && job.stage != stage {
                    job.stage = stage.to_string();
                    job.stage_changed_at_ms = now;
                }
                job.last_activity_at_ms = now;
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_event = Some(detail.unwrap_or_else(|| stage_label_zh(stage).to_string()));
            }
            DispatchLiveEvent::SlotSelected {
                slot_id,
                display_name,
                family,
                model,
                cost_tier,
                backend_kind,
            } => {
                job.slot_id = Some(slot_id);
                job.slot_display_name = Some(display_name.clone());
                job.family = Some(family);
                job.model = Some(model.clone());
                job.cost_tier = Some(cost_tier.as_str().to_string());
                job.backend_kind = Some(backend_kind);
                job.last_activity_at_ms = now;
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_event = Some(format!("已分配 {display_name} ({model})"));
            }
            DispatchLiveEvent::Progress(ev) => apply_progress_event(job, ev, now),
            DispatchLiveEvent::PrefillHeartbeat {
                elapsed_ms,
                estimated_context_tokens,
                ..
            } => {
                if job.cancel_requested_at_ms.is_none() {
                    if job.stage != "prefill" {
                        job.stage = "prefill".to_string();
                        job.stage_changed_at_ms = now;
                    }
                    job.blocking_state = None;
                    job.blocking_reason = None;
                }
                job.prefill_elapsed_ms = Some(elapsed_ms);
                job.estimated_context_tokens = Some(estimated_context_tokens);
                job.last_activity_at_ms = now;
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_event = Some(format!(
                    "首字预填充中 · {:.1}s · ~{} tok",
                    elapsed_ms as f64 / 1000.0,
                    estimated_context_tokens
                ));
            }
        }
    })
}

pub(in crate::daemon) fn compute_activity_state(
    status: &str,
    role: &str,
    cancel_requested: bool,
    heartbeat_count: u64,
    touched_recently: bool,
    elapsed_ms: u64,
    idle_ms: u64,
) -> &'static str {
    if cancel_requested || status == "cancelling" {
        return "cancelling";
    }
    if status == "queued" {
        return "queued";
    }
    if status != "running" {
        return "working";
    }
    if touched_recently || (heartbeat_count > 0 && idle_ms <= 30_000) {
        return "active";
    }
    if elapsed_ms <= 15_000 {
        return "starting";
    }
    let stall_threshold_ms = if role == "writer" { 180_000 } else { 120_000 };
    if idle_ms >= stall_threshold_ms {
        return "possibly_stalled";
    }
    "working"
}
