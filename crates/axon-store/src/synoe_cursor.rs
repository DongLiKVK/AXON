//! In-memory-first `StopGate`, persistent event records, subscriber cursors,
//! catch-up planning, and non-blocking slow-subscriber isolation (V1.1.2 §8.4–8.5, U04).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Default number of retained trailing events before a lagging cursor requires a snapshot.
pub const DEFAULT_RETENTION_WINDOW: u64 = 1000;

/// Default bounded capacity for per-subscriber notification signal channels.
pub const DEFAULT_SUBSCRIBER_CHANNEL_CAPACITY: usize = 64;

/// Errors raised by `StopGate` or cursor operations.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CursorError {
    #[error("generation rollback rejected: requested={requested}, current={current}")]
    GenerationRollback { requested: u64, current: u64 },
    #[error("invalid generation 0: must be >= 1")]
    InvalidZeroGeneration,
    #[error("invalid retention_window 0: must be >= 1")]
    InvalidRetentionWindow,
    #[error("invalid subscriber_id: {reason}")]
    InvalidSubscriberId { reason: String },
    #[error("subscriber channel capacity must be >= 1")]
    InvalidChannelCapacity,
}

/// Lifecycle stage of a memory-first stop request relative to durable persistence (U04).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopStage {
    Active,
    SendClosedPendingPersist,
    SendClosedPersistenceFaulted,
    Persisted,
}

/// Context retained in memory for a stop accepted before durable persistence succeeds (U04).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct PendingStopCommand {
    pub command_id: String,
    pub request_sha256: String,
    pub run_id: String,
    pub task_id: String,
    pub generation: u64,
    pub raw_kind: String,
    pub reason: Option<String>,
}

#[derive(Debug)]
struct StopGateInner {
    stopped: AtomicBool,
    generation: AtomicU64,
    storage_faulted: AtomicBool,
    accepted_stop_generation: AtomicU64,
    persisted_stop_generation: AtomicU64,
    pending_stops: Mutex<BTreeMap<String, PendingStopCommand>>,
}

/// Lock-free, memory-first outbound stop gate (U04).
///
/// Stopping always flips the in-memory atomic flag and monotonically advances
/// `generation` without waiting on SQLite persistence. Clearing a storage fault
/// never clears `stopped`, and reopening after recovery does not auto-resume.
#[derive(Debug, Clone)]
pub struct StopGate {
    inner: Arc<StopGateInner>,
}

impl StopGate {
    /// Create a new gate starting at `initial_generation` (floored at 1).
    #[must_use]
    pub fn new(initial_generation: u64) -> Self {
        Self::with_state(initial_generation, false)
    }

    /// Create a gate with an explicit initial stopped state (e.g., on reopen after halt).
    #[must_use]
    pub fn with_state(initial_generation: u64, stopped: bool) -> Self {
        let gen_floor = initial_generation.max(1);
        let stop_gen = if stopped { gen_floor } else { 0 };
        Self {
            inner: Arc::new(StopGateInner {
                stopped: AtomicBool::new(stopped),
                generation: AtomicU64::new(gen_floor),
                storage_faulted: AtomicBool::new(false),
                accepted_stop_generation: AtomicU64::new(stop_gen),
                persisted_stop_generation: AtomicU64::new(stop_gen),
                pending_stops: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Return the current monotonic gate generation.
    #[must_use]
    pub fn current_generation(&self) -> u64 {
        self.inner.generation.load(Ordering::SeqCst)
    }

    /// Return `true` if execution has been stopped in memory.
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.inner.stopped.load(Ordering::SeqCst)
    }

    /// Return `true` if a storage fault has been latched on this gate.
    #[must_use]
    pub fn is_storage_faulted(&self) -> bool {
        self.inner.storage_faulted.load(Ordering::SeqCst)
    }

    /// Return `true` iff sends for `generation` are currently allowed.
    #[must_use]
    pub fn allow_send(&self, generation: u64) -> bool {
        if generation == 0 {
            return false;
        }
        if self.inner.stopped.load(Ordering::SeqCst) {
            return false;
        }
        if self.inner.storage_faulted.load(Ordering::SeqCst) {
            return false;
        }
        self.inner.generation.load(Ordering::SeqCst) == generation
    }

    /// Immediately accept a stop request and close outbound sends in memory before persistence.
    ///
    /// Advances `accepted_stop_generation` and `generation` monotonically without touching
    /// `persisted_stop_generation` (which advances only after durable commit).
    pub fn accept_stop_and_close_send(&self, new_generation: u64) -> u64 {
        let floor = new_generation.max(1);
        self.inner.stopped.store(true, Ordering::SeqCst);
        self.inner
            .accepted_stop_generation
            .fetch_max(floor, Ordering::SeqCst);
        let prev = self.inner.generation.fetch_max(floor, Ordering::SeqCst);
        prev.max(floor)
    }

    /// Record that a stop at `persisted_generation` has been durably committed.
    pub fn mark_stop_persisted(&self, persisted_generation: u64) -> u64 {
        let floor = persisted_generation.max(1);
        self.inner.stopped.store(true, Ordering::SeqCst);
        self.inner
            .accepted_stop_generation
            .fetch_max(floor, Ordering::SeqCst);
        let prev_persisted = self
            .inner
            .persisted_stop_generation
            .fetch_max(floor, Ordering::SeqCst);
        self.inner.generation.fetch_max(floor, Ordering::SeqCst);
        prev_persisted.max(floor)
    }

    /// Return `true` if a stop request has been accepted in memory.
    #[must_use]
    pub fn is_stop_accepted(&self) -> bool {
        self.inner.stopped.load(Ordering::SeqCst)
            || self.inner.accepted_stop_generation.load(Ordering::SeqCst) > 0
    }

    /// Return `true` if outbound sends are currently closed due to stop or storage fault.
    #[must_use]
    pub fn is_send_closed(&self) -> bool {
        self.inner.stopped.load(Ordering::SeqCst)
            || self.inner.storage_faulted.load(Ordering::SeqCst)
    }

    /// Return `true` if the highest accepted stop generation has been durably persisted.
    #[must_use]
    pub fn is_stop_persisted(&self) -> bool {
        let accepted = self.accepted_stop_generation();
        accepted > 0 && self.persisted_stop_generation() >= accepted
    }

    /// Return the highest stop generation accepted in memory (`0` if none).
    #[must_use]
    pub fn accepted_stop_generation(&self) -> u64 {
        self.inner.accepted_stop_generation.load(Ordering::SeqCst)
    }

    /// Return the highest stop generation durably persisted (`0` if none).
    #[must_use]
    pub fn persisted_stop_generation(&self) -> u64 {
        self.inner.persisted_stop_generation.load(Ordering::SeqCst)
    }

    /// Return the current lifecycle stage of the stop gate.
    #[must_use]
    pub fn stop_stage(&self) -> StopStage {
        if !self.is_stopped() {
            return StopStage::Active;
        }
        let accepted = self.accepted_stop_generation();
        let persisted = self.persisted_stop_generation();
        if accepted > 0 && persisted >= accepted {
            StopStage::Persisted
        } else if self.is_storage_faulted() {
            StopStage::SendClosedPersistenceFaulted
        } else {
            StopStage::SendClosedPendingPersist
        }
    }

    /// Record in-memory context for a stop accepted ahead of durable persistence.
    pub fn record_pending_stop(&self, pending: PendingStopCommand) {
        let mut guard = self
            .inner
            .pending_stops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(pending.command_id.clone(), pending);
    }

    /// Look up retained context for a pending stop by `command_id`.
    #[must_use]
    pub fn get_pending_stop(&self, command_id: &str) -> Option<PendingStopCommand> {
        self.inner
            .pending_stops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(command_id)
            .cloned()
    }

    /// Remove a pending stop context after it has been durably persisted or reconciled.
    pub fn clear_pending_stop(&self, command_id: &str) {
        self.inner
            .pending_stops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(command_id);
    }

    /// Remove all pending stop contexts belonging to `run_id`.
    pub fn clear_pending_stops_for_run(&self, run_id: &str) {
        self.inner
            .pending_stops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|_, p| p.run_id != run_id);
    }

    /// Immediately trip stop in memory and monotonically advance generation without disk I/O.
    pub fn trip_stop(&self, new_generation: u64) -> u64 {
        self.accept_stop_and_close_send(new_generation)
    }

    /// Latch or clear the storage-fault flag. Clearing never clears `stopped`.
    pub fn mark_storage_faulted(&self, faulted: bool) {
        self.inner.storage_faulted.store(faulted, Ordering::SeqCst);
    }

    /// Explicitly reset the gate to allow sends for a new monotonic epoch.
    ///
    /// Rejects generation 0 or rollbacks below the current generation. Does not
    /// clear `storage_faulted`; callers must explicitly mark storage healthy first.
    pub fn reset_for_new_epoch(&self, new_generation: u64) -> Result<u64, CursorError> {
        if new_generation == 0 {
            return Err(CursorError::InvalidZeroGeneration);
        }
        let mut current = self.inner.generation.load(Ordering::SeqCst);
        loop {
            if new_generation < current {
                return Err(CursorError::GenerationRollback {
                    requested: new_generation,
                    current,
                });
            }
            match self.inner.generation.compare_exchange_weak(
                current,
                new_generation,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
        self.inner
            .accepted_stop_generation
            .store(0, Ordering::SeqCst);
        self.inner
            .persisted_stop_generation
            .store(0, Ordering::SeqCst);
        self.inner.stopped.store(false, Ordering::SeqCst);
        Ok(new_generation)
    }
}

/// Persisted ordered control-plane event record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct EventRecord {
    pub run_id: String,
    pub event_seq: u64,
    pub generation: u64,
    pub event_kind: String,
    pub payload_json: String,
    pub created_at_ms: u64,
}

/// Durable subscriber cursor tracking the last acknowledged event sequence for a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct SubscriberCursor {
    pub subscriber_id: String,
    pub run_id: String,
    pub last_event_seq: u64,
    pub updated_at_ms: u64,
}

/// Result of catching a subscriber cursor up against durable event storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CatchUpOutcome {
    Delta {
        events: Vec<EventRecord>,
        next_seq: u64,
    },
    SnapshotRequired {
        snapshot_seq: u64,
        snapshot_json: String,
        delta_events: Vec<EventRecord>,
        next_seq: u64,
    },
}

/// Configuration controlling event retention window for cursor catch-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CursorConfig {
    pub retention_window: u64,
}

impl Default for CursorConfig {
    fn default() -> Self {
        Self {
            retention_window: DEFAULT_RETENTION_WINDOW,
        }
    }
}

impl CursorConfig {
    /// Construct a cursor configuration with a non-zero retention window.
    pub fn new(retention_window: u64) -> Result<Self, CursorError> {
        if retention_window == 0 {
            return Err(CursorError::InvalidRetentionWindow);
        }
        Ok(Self { retention_window })
    }

    /// Return the snapshot cutoff sequence if `last_event_seq` lags beyond `retention_window`.
    #[must_use]
    pub fn snapshot_cutoff(&self, latest_seq: u64, last_event_seq: u64) -> Option<u64> {
        if latest_seq.saturating_sub(last_event_seq) > self.retention_window {
            Some(latest_seq.saturating_sub(self.retention_window))
        } else {
            None
        }
    }
}

#[derive(Debug)]
struct SubscriberSlot {
    tx: SyncSender<u64>,
    dropped: Arc<AtomicU64>,
    disconnected: bool,
}

/// Consumer handle for non-blocking event sequence notifications.
///
/// Missed signals are counted in `dropped_count`; consumers recover exact order
/// by pulling from the durable SQLite cursor.
#[derive(Debug)]
pub struct SubscriberHandle {
    subscriber_id: String,
    rx: Receiver<u64>,
    dropped: Arc<AtomicU64>,
}

impl SubscriberHandle {
    /// Return the subscriber identifier.
    #[must_use]
    pub fn subscriber_id(&self) -> &str {
        &self.subscriber_id
    }

    /// Non-blocking poll for the next notified event sequence number.
    #[must_use]
    pub fn try_recv_seq(&self) -> Option<u64> {
        self.rx.try_recv().ok()
    }

    /// Total number of notification signals dropped because this subscriber lagged.
    #[must_use]
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

/// Non-blocking fan-out hub isolating slow subscribers from `StopGate` and control writes.
#[derive(Debug, Clone, Default)]
pub struct EventNotifier {
    subscribers: Arc<Mutex<Vec<SubscriberSlot>>>,
}

impl EventNotifier {
    /// Create an empty notifier hub.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a bounded notification channel for `subscriber_id`.
    pub fn register(
        &self,
        subscriber_id: impl Into<String>,
        capacity: usize,
    ) -> Result<SubscriberHandle, CursorError> {
        let subscriber_id = subscriber_id.into();
        if subscriber_id.is_empty() || subscriber_id.trim() != subscriber_id {
            return Err(CursorError::InvalidSubscriberId {
                reason: "must be non-empty without edge whitespace".into(),
            });
        }
        if capacity == 0 {
            return Err(CursorError::InvalidChannelCapacity);
        }
        let (tx, rx) = mpsc::sync_channel(capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        let slot = SubscriberSlot {
            tx,
            dropped: Arc::clone(&dropped),
            disconnected: false,
        };
        let mut guard = self
            .subscribers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.push(slot);
        Ok(SubscriberHandle {
            subscriber_id,
            rx,
            dropped,
        })
    }

    /// Emit `event_seq` to all subscribers without blocking.
    ///
    /// Full subscriber queues drop the notification signal and increment that
    /// subscriber's dropped counter instead of applying backpressure.
    /// Returns the number of dropped signals during this broadcast.
    pub fn notify_non_blocking(&self, event_seq: u64) -> u64 {
        let Ok(mut guard) = self.subscribers.try_lock() else {
            return 0;
        };
        let mut dropped_now = 0u64;
        for slot in guard.iter_mut() {
            match slot.tx.try_send(event_seq) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    slot.dropped.fetch_add(1, Ordering::Relaxed);
                    dropped_now = dropped_now.saturating_add(1);
                }
                Err(TrySendError::Disconnected(_)) => {
                    slot.disconnected = true;
                }
            }
        }
        guard.retain(|slot| !slot.disconnected);
        dropped_now
    }

    /// Number of currently registered active subscribers.
    #[must_use]
    pub fn subscriber_count(&self) -> usize {
        self.subscribers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}
