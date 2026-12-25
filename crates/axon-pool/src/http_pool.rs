//! Bounded HTTP/1.1 Keep-Alive connection pool for OpenAI-compatible JSON requests.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use super::http_transport::Transport;

const MAX_IDLE_PER_HOST: usize = 8;
const MAX_IDLE_TOTAL: usize = 32;
const IDLE_TTL: Duration = Duration::from_secs(45);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PoolKey {
    pub(super) tls: bool,
    pub(super) host: String,
    pub(super) port: u16,
}

type PoolMap = BTreeMap<PoolKey, VecDeque<(Transport, Instant)>>;

fn global_pool() -> &'static Mutex<PoolMap> {
    static POOL: OnceLock<Mutex<PoolMap>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn evict_expired(map: &mut PoolMap, now: Instant) {
    for queue in map.values_mut() {
        while let Some((_, inserted)) = queue.front() {
            if now.duration_since(*inserted) >= IDLE_TTL {
                queue.pop_front();
            } else {
                break;
            }
        }
    }
    map.retain(|_, q| !q.is_empty());
}

fn total_idle(map: &PoolMap) -> usize {
    map.values().map(VecDeque::len).sum()
}

pub(super) fn take(key: &PoolKey) -> Option<Transport> {
    let now = Instant::now();
    let mut map = global_pool().lock().unwrap_or_else(|e| e.into_inner());
    evict_expired(&mut map, now);
    let queue = map.get_mut(key)?;
    // LIFO keeps the warmest socket active and lets cold sockets age out.
    let (transport, _) = queue.pop_back()?;
    if queue.is_empty() {
        map.remove(key);
    }
    Some(transport)
}

pub(super) fn put(key: PoolKey, transport: Transport) {
    let now = Instant::now();
    let mut map = global_pool().lock().unwrap_or_else(|e| e.into_inner());
    evict_expired(&mut map, now);
    if total_idle(&map) >= MAX_IDLE_TOTAL {
        let oldest_key = map
            .iter()
            .filter_map(|(k, q)| q.front().map(|(_, ts)| (*ts, k.clone())))
            .min_by_key(|(ts, _)| *ts)
            .map(|(_, k)| k);
        if let Some(evict_k) = oldest_key
            && let Some(q) = map.get_mut(&evict_k)
        {
            q.pop_front();
            if q.is_empty() {
                map.remove(&evict_k);
            }
        }
    }
    let queue = map.entry(key).or_default();
    while queue.len() >= MAX_IDLE_PER_HOST {
        queue.pop_front();
    }
    queue.push_back((transport, now));
}
