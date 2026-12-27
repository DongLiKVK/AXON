//! Prefill silence heartbeat tracker for slow local models.
//!
//! Emits bounded heartbeat samples when no response bytes arrive from an upstream
//! provider for more than [`DEFAULT_PREFILL_SILENCE_MS`] (default 10s), repeating
//! every [`DEFAULT_PREFILL_REPEAT_MS`] (default 5s) until the first byte arrives.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::cli_driver::CliProgressEvent;
use crate::config::CostTier;

/// Default silence threshold before emitting the first prefill heartbeat (10 seconds).
pub const DEFAULT_PREFILL_SILENCE_MS: u64 = 10_000;

/// Default interval between repeated prefill heartbeats while still silent (5 seconds).
pub const DEFAULT_PREFILL_REPEAT_MS: u64 = 5_000;

/// One prefill silence heartbeat observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrefillHeartbeatSample {
    pub elapsed_ms: u64,
    pub estimated_context_tokens: u64,
    pub prompt_bytes: usize,
}

/// Rough token estimate for a chat prompt from UTF-8 byte length and message count.
pub fn estimate_context_tokens(prompt_bytes: usize, message_count: usize) -> u64 {
    (prompt_bytes as u64)
        .div_ceil(4)
        .saturating_add((message_count as u64).saturating_mul(4))
}

/// Tracks elapsed silence before the first response byte and throttles heartbeat emission.
#[derive(Debug, Clone)]
pub struct PrefillTracker {
    started_at: Instant,
    last_emit_at: Option<Instant>,
    threshold: Duration,
    repeat: Duration,
    prompt_bytes: usize,
    estimated_context_tokens: u64,
    first_byte_seen: bool,
}

impl PrefillTracker {
    /// Create a tracker using [`DEFAULT_PREFILL_SILENCE_MS`] and [`DEFAULT_PREFILL_REPEAT_MS`].
    pub fn new(prompt_bytes: usize, message_count: usize) -> Self {
        Self::with_thresholds(
            prompt_bytes,
            message_count,
            DEFAULT_PREFILL_SILENCE_MS,
            DEFAULT_PREFILL_REPEAT_MS,
        )
    }

    /// Create a tracker with explicit silence threshold and repeat interval in milliseconds.
    pub fn with_thresholds(
        prompt_bytes: usize,
        message_count: usize,
        threshold_ms: u64,
        repeat_ms: u64,
    ) -> Self {
        Self {
            started_at: Instant::now(),
            last_emit_at: None,
            threshold: Duration::from_millis(threshold_ms),
            repeat: Duration::from_millis(repeat_ms),
            prompt_bytes,
            estimated_context_tokens: estimate_context_tokens(prompt_bytes, message_count),
            first_byte_seen: false,
        }
    }

    /// Record that the first response byte has arrived, silencing all further heartbeats.
    pub fn mark_first_byte(&mut self) {
        self.first_byte_seen = true;
    }

    /// Whether the first response byte has already been observed.
    pub fn first_byte_seen(&self) -> bool {
        self.first_byte_seen
    }

    /// Emit a heartbeat sample if still silent past threshold and repeat interval has elapsed.
    pub fn maybe_emit(&mut self, now: Instant) -> Option<PrefillHeartbeatSample> {
        if self.first_byte_seen {
            return None;
        }
        let elapsed = now.saturating_duration_since(self.started_at);
        if elapsed < self.threshold {
            return None;
        }
        if let Some(last) = self.last_emit_at
            && now.saturating_duration_since(last) < self.repeat
        {
            return None;
        }
        self.last_emit_at = Some(now);
        Some(PrefillHeartbeatSample {
            elapsed_ms: elapsed.as_millis() as u64,
            estimated_context_tokens: self.estimated_context_tokens,
            prompt_bytes: self.prompt_bytes,
        })
    }
}

/// Live execution transition emitted while a dispatch is running.
#[derive(Debug, Clone)]
pub enum DispatchLiveEvent {
    Stage {
        stage: &'static str,
        detail: Option<String>,
    },
    SlotSelected {
        slot_id: String,
        display_name: String,
        family: String,
        model: String,
        cost_tier: CostTier,
        backend_kind: &'static str,
    },
    Progress(CliProgressEvent),
    PrefillHeartbeat {
        elapsed_ms: u64,
        estimated_context_tokens: u64,
        prompt_bytes: usize,
        model: String,
    },
}

/// Thread-safe callback invoked live while a dispatch executes (never called under ledger mutex).
pub type DispatchLiveCallback = Arc<dyn Fn(DispatchLiveEvent) + Send + Sync>;

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn call_openai_with_observer(
    ep: &crate::config::EndpointConfig,
    api_key: Option<&str>,
    model: &str,
    messages: &[axon_provider::ChatMessage],
    max_tokens: Option<u32>,
    timeout_ms: u64,
    cancel: &std::sync::atomic::AtomicBool,
    observer: Option<&DispatchLiveCallback>,
) -> Result<crate::http::EndpointCallResult, crate::PoolError> {
    let cb = |s: PrefillHeartbeatSample| {
        if let Some(obs) = observer {
            obs(DispatchLiveEvent::PrefillHeartbeat {
                elapsed_ms: s.elapsed_ms,
                estimated_context_tokens: s.estimated_context_tokens,
                prompt_bytes: s.prompt_bytes,
                model: model.to_string(),
            });
        }
    };
    let on_prefill = observer
        .is_some()
        .then_some(&cb as &dyn Fn(PrefillHeartbeatSample));
    crate::http::post_openai_chat_with_stream_and_prefill(
        &ep.base_url,
        api_key,
        &ep.headers,
        model,
        messages,
        max_tokens,
        ep.stream,
        timeout_ms,
        cancel,
        on_prefill,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimate_context_tokens_matches_formula() {
        assert_eq!(estimate_context_tokens(0, 0), 0);
        assert_eq!(estimate_context_tokens(1, 1), 5);
        assert_eq!(estimate_context_tokens(4, 2), 9);
        assert_eq!(estimate_context_tokens(400, 3), 112);
    }

    #[test]
    fn silent_below_threshold_returns_none() {
        let mut tracker = PrefillTracker::new(1000, 2);
        let t = tracker.started_at + Duration::from_millis(DEFAULT_PREFILL_SILENCE_MS - 1);
        assert_eq!(tracker.maybe_emit(t), None);
        assert!(!tracker.first_byte_seen());
    }

    #[test]
    fn silent_at_or_above_threshold_emits_and_respects_repeat_interval() {
        let mut tracker = PrefillTracker::new(800, 2);
        let expected_tokens = estimate_context_tokens(800, 2);

        let t1 = tracker.started_at + Duration::from_millis(DEFAULT_PREFILL_SILENCE_MS);
        assert_eq!(
            tracker.maybe_emit(t1),
            Some(PrefillHeartbeatSample {
                elapsed_ms: DEFAULT_PREFILL_SILENCE_MS,
                estimated_context_tokens: expected_tokens,
                prompt_bytes: 800,
            })
        );

        let t2 = t1 + Duration::from_millis(DEFAULT_PREFILL_REPEAT_MS - 1);
        assert_eq!(tracker.maybe_emit(t2), None);

        let t3 = t1 + Duration::from_millis(DEFAULT_PREFILL_REPEAT_MS);
        assert_eq!(
            tracker.maybe_emit(t3),
            Some(PrefillHeartbeatSample {
                elapsed_ms: DEFAULT_PREFILL_SILENCE_MS + DEFAULT_PREFILL_REPEAT_MS,
                estimated_context_tokens: expected_tokens,
                prompt_bytes: 800,
            })
        );
    }

    #[test]
    fn mark_first_byte_stops_further_emission() {
        let mut tracker = PrefillTracker::with_thresholds(200, 1, 100, 50);
        let t1 = tracker.started_at + Duration::from_millis(120);
        assert!(tracker.maybe_emit(t1).is_some());

        tracker.mark_first_byte();
        assert!(tracker.first_byte_seen());

        let t2 = t1 + Duration::from_millis(500);
        assert_eq!(tracker.maybe_emit(t2), None);
    }
}
