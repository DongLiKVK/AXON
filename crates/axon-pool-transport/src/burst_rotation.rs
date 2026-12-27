//! Burst slot-rotation helpers for spreading concurrent first-start dispatches across
//! equivalent top-ranked slots while preserving sticky affinity per logical task ID.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};

/// Maximum number of logical task IDs retained in the sticky seed cache.
pub const BURST_STICKY_MAX: usize = 128;

#[derive(Debug, Default)]
struct BurstState {
    next_seq: u64,
    sticky: HashMap<String, u64>,
    order: VecDeque<String>,
}

/// Thread-safe tracker assigning monotonically incrementing rotation seeds with bounded
/// sticky affinity per non-empty logical task ID.
#[derive(Debug, Default)]
pub struct BurstRotationTracker {
    inner: Mutex<BurstState>,
}

impl BurstRotationTracker {
    /// Create a fresh tracker starting at sequence `0`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Resolve a deterministic rotation seed for `logical_task_id`.
    ///
    /// When `logical_task_id` is `Some` and non-empty after trimming, the first call allocates
    /// the next sequence number and caches it so retries/resumes of the same logical task keep
    /// sticky prompt-cache affinity. Unkeyed or blank requests receive a fresh sequence number.
    pub fn resolve_seed(&self, logical_task_id: Option<&str>) -> u64 {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let key = logical_task_id.map(str::trim).filter(|s| !s.is_empty());
        if let Some(k) = key
            && let Some(&existing) = st.sticky.get(k)
        {
            return existing;
        }

        let seed = st.next_seq;
        st.next_seq = st.next_seq.wrapping_add(1);

        if let Some(k) = key {
            let owned = k.to_string();
            st.sticky.insert(owned.clone(), seed);
            st.order.push_back(owned);
            while st.order.len() > BURST_STICKY_MAX {
                if let Some(evicted) = st.order.pop_front() {
                    st.sticky.remove(&evicted);
                }
            }
        }
        seed
    }
}

static DEFAULT_TRACKER: OnceLock<BurstRotationTracker> = OnceLock::new();

/// Resolve a burst-rotation seed from the process-wide default [`BurstRotationTracker`].
pub fn resolve_burst_rotation_seed(logical_task_id: Option<&str>) -> u64 {
    DEFAULT_TRACKER
        .get_or_init(BurstRotationTracker::new)
        .resolve_seed(logical_task_id)
}

/// Rotate only the leading prefix of `items` whose elements share the exact same key as
/// `items[0]`, spreading concurrent starts across equivalent top candidates without ever
/// demoting a better-ranked candidate behind a worse one.
pub fn rotate_equivalent_prefix<T, K: Eq>(items: &mut [T], seed: u64, key_fn: impl Fn(&T) -> K) {
    if items.len() < 2 {
        return;
    }
    let first_key = key_fn(&items[0]);
    let prefix_len = items
        .iter()
        .take_while(|it| key_fn(it) == first_key)
        .count();
    if prefix_len >= 2 {
        items[..prefix_len].rotate_left((seed as usize) % prefix_len);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sticky_seed_preserves_affinity_and_evicts_oldest() {
        let tracker = BurstRotationTracker::new();
        assert_eq!(tracker.resolve_seed(Some(" task-a ")), 0);
        assert_eq!(tracker.resolve_seed(Some("task-a")), 0);
        assert_eq!(tracker.resolve_seed(None), 1);
        assert_eq!(tracker.resolve_seed(Some("   ")), 2);
        assert_eq!(tracker.resolve_seed(Some("task-b")), 3);

        for idx in 0..BURST_STICKY_MAX {
            let _ = tracker.resolve_seed(Some(&format!("evict-{idx}")));
        }
        // `task-a` was evicted after BURST_STICKY_MAX newer keys were inserted.
        let renewed = tracker.resolve_seed(Some("task-a"));
        assert!(renewed > 3);
    }

    #[test]
    fn rotate_equivalent_prefix_only_rotates_tied_leaders() {
        let mut items = vec![("a", 1), ("b", 1), ("c", 1), ("d", 2), ("e", 2)];
        rotate_equivalent_prefix(&mut items, 1, |it| it.1);
        assert_eq!(
            items,
            vec![("b", 1), ("c", 1), ("a", 1), ("d", 2), ("e", 2)]
        );

        let mut single_leader = vec![("a", 0), ("b", 1), ("c", 1)];
        rotate_equivalent_prefix(&mut single_leader, 5, |it| it.1);
        assert_eq!(single_leader, vec![("a", 0), ("b", 1), ("c", 1)]);
    }
}
