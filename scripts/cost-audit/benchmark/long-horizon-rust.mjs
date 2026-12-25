/**
 * Long-horizon Rust multi-file benchmark repo (`ext-rust-kvstore`) and 4 tasks:
 *   - lh-t01 (tuning, medium): WAL CRC32 framing, torn-tail truncation, replay watermark
 *   - lh-h01 (heldout, hard):  MVCC snapshot isolation, write-write conflict detection
 *   - lh-h02 (heldout, hard):  Watermark-aware GC compaction preserving snapshot views
 *   - lh-h03 (heldout, hard):  Atomic WriteBatch + half-open [start, end) range scan
 *
 * Pure Node ESM, zero external dependencies. Generated Rust crate uses stdlib only.
 */
import { readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';

const CARGO_TOML = `[package]
name = "ext-rust-kvstore"
version = "0.1.0"
edition = "2021"
`;

const SRC_LIB_RS = `pub mod compactor;
pub mod engine;
pub mod memtable;
pub mod mvcc;
pub mod wal;

pub use engine::{KvEngine, KvError, WriteBatch};
pub use memtable::{ValueEntry, Version};
pub use mvcc::Transaction;
pub use wal::WalOp;
`;

const SRC_WAL_RS = `use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    Put { key: String, value: String },
    Delete { key: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub seq: u64,
    pub op: WalOp,
}

/// Standard CRC32 (IEEE 802.3 polynomial 0xEDB88320).
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

pub fn encode_frame(record: &WalRecord) -> Vec<u8> {
    let (op_tag, key_bytes, val_bytes) = match &record.op {
        WalOp::Put { key, value } => (1u8, key.as_bytes(), value.as_bytes()),
        WalOp::Delete { key } => (2u8, key.as_bytes(), &[][..]),
    };
    let mut payload = Vec::with_capacity(8 + 1 + 4 + 4 + key_bytes.len() + val_bytes.len());
    payload.extend_from_slice(&record.seq.to_le_bytes());
    payload.push(op_tag);
    payload.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
    payload.extend_from_slice(&(val_bytes.len() as u32).to_le_bytes());
    payload.extend_from_slice(key_bytes);
    payload.extend_from_slice(val_bytes);

    let checksum = crc32(&payload);
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

fn decode_payload(payload: &[u8]) -> Option<WalRecord> {
    if payload.len() < 17 {
        return None;
    }
    let seq = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let op_tag = payload[8];
    let key_len = u32::from_le_bytes(payload[9..13].try_into().ok()?) as usize;
    let val_len = u32::from_le_bytes(payload[13..17].try_into().ok()?) as usize;
    let expected = 17usize.checked_add(key_len)?.checked_add(val_len)?;
    if payload.len() != expected {
        return None;
    }
    let key = String::from_utf8(payload[17..17 + key_len].to_vec()).ok()?;
    match op_tag {
        1 => {
            let value = String::from_utf8(payload[17 + key_len..expected].to_vec()).ok()?;
            Some(WalRecord {
                seq,
                op: WalOp::Put { key, value },
            })
        }
        2 => {
            if val_len != 0 {
                return None;
            }
            Some(WalRecord {
                seq,
                op: WalOp::Delete { key },
            })
        }
        _ => None,
    }
}

pub struct Wal {
    path: PathBuf,
}

impl Wal {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let p = path.as_ref().to_path_buf();
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        if !p.exists() {
            File::create(&p)?;
        }
        Ok(Self { path: p })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn append(&self, record: &WalRecord) -> io::Result<()> {
        let frame = encode_frame(record);
        let mut f = OpenOptions::new().create(true).append(true).open(&self.path)?;
        f.write_all(&frame)?;
        f.flush()
    }

    /// Reads valid records from the start of the WAL, stopping at and truncating
    /// the first torn or checksum-mismatched frame.
    pub fn recover(&self) -> io::Result<(Vec<WalRecord>, bool)> {
        let mut data = Vec::new();
        File::open(&self.path)?.read_to_end(&mut data)?;

        let mut records = Vec::new();
        let mut offset = 0usize;
        let mut truncated = false;

        while offset < data.len() {
            if data.len() - offset < 8 {
                truncated = true;
                break;
            }
            let len = u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap()) as usize;
            let expected_crc =
                u32::from_le_bytes(data[offset + 4..offset + 8].try_into().unwrap());
            let payload_start = offset + 8;
            let Some(payload_end) = payload_start.checked_add(len) else {
                truncated = true;
                break;
            };
            if payload_end > data.len() {
                truncated = true;
                break;
            }
            let payload = &data[payload_start..payload_end];
            if crc32(payload) != expected_crc {
                truncated = true;
                break;
            }
            match decode_payload(payload) {
                Some(rec) => {
                    records.push(rec);
                    offset = payload_end;
                }
                None => {
                    truncated = true;
                    break;
                }
            }
        }

        if truncated {
            let f = OpenOptions::new().write(true).open(&self.path)?;
            f.set_len(offset as u64)?;
            f.sync_all()?;
        }

        Ok((records, truncated))
    }
}
`;

const SRC_MEMTABLE_RS = `use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueEntry {
    Put(String),
    Tombstone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub seq: u64,
    pub entry: ValueEntry,
}

/// Multi-versioned ordered table storing versions sorted by descending sequence number.
#[derive(Debug, Clone, Default)]
pub struct MemTable {
    inner: BTreeMap<String, Vec<Version>>,
}

impl MemTable {
    pub fn new() -> Self {
        Self {
            inner: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, key: String, seq: u64, entry: ValueEntry) {
        let versions = self.inner.entry(key).or_default();
        versions.push(Version { seq, entry });
        versions.sort_by(|a, b| b.seq.cmp(&a.seq));
    }

    /// Returns the newest version with \`version.seq <= read_ts\`, if any.
    pub fn get_version_at(&self, key: &str, read_ts: u64) -> Option<&Version> {
        self.inner
            .get(key)?
            .iter()
            .find(|v| v.seq <= read_ts)
    }

    /// Returns the live value at \`read_ts\`, returning \`None\` if absent or shadowed by a tombstone.
    pub fn get_at(&self, key: &str, read_ts: u64) -> Option<String> {
        match &self.get_version_at(key, read_ts)?.entry {
            ValueEntry::Put(val) => Some(val.clone()),
            ValueEntry::Tombstone => None,
        }
    }

    /// Returns the highest sequence number ever written to \`key\`.
    pub fn latest_seq(&self, key: &str) -> Option<u64> {
        self.inner.get(key)?.first().map(|v| v.seq)
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.inner.keys()
    }

    pub fn map(&self) -> &BTreeMap<String, Vec<Version>> {
        &self.inner
    }

    pub fn map_mut(&mut self) -> &mut BTreeMap<String, Vec<Version>> {
        &mut self.inner
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn clear(&mut self) {
        self.inner.clear();
    }
}
`;

const SRC_MVCC_RS = `use std::collections::{BTreeMap, HashMap};

use crate::memtable::ValueEntry;

/// Tracks active snapshot read timestamps and pending transaction buffers.
#[derive(Debug, Default)]
pub struct MvccManager {
    active_snapshots: HashMap<u64, u64>,
    next_txn_id: u64,
}

impl MvccManager {
    pub fn new() -> Self {
        Self {
            active_snapshots: HashMap::new(),
            next_txn_id: 1,
        }
    }

    pub fn register_snapshot(&mut self, read_ts: u64) -> u64 {
        let id = self.next_txn_id;
        self.next_txn_id += 1;
        self.active_snapshots.insert(id, read_ts);
        id
    }

    pub fn release_snapshot(&mut self, txn_id: u64) {
        self.active_snapshots.remove(&txn_id);
    }

    /// Returns the oldest active snapshot timestamp, or \`u64::MAX\` if no snapshots are active.
    pub fn oldest_active_snapshot(&self) -> u64 {
        self.active_snapshots
            .values()
            .copied()
            .min()
            .unwrap_or(u64::MAX)
    }

    pub fn active_count(&self) -> usize {
        self.active_snapshots.len()
    }
}

/// Snapshot-isolated transaction with read-your-own-writes buffer.
#[derive(Debug, Clone)]
pub struct Transaction {
    pub id: u64,
    pub snapshot_ts: u64,
    pub write_set: BTreeMap<String, ValueEntry>,
}

impl Transaction {
    pub fn new(id: u64, snapshot_ts: u64) -> Self {
        Self {
            id,
            snapshot_ts,
            write_set: BTreeMap::new(),
        }
    }

    pub fn put(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.write_set.insert(key.into(), ValueEntry::Put(value.into()));
    }

    pub fn delete(&mut self, key: impl Into<String>) {
        self.write_set.insert(key.into(), ValueEntry::Tombstone);
    }

    /// Checks the transaction's own write buffer first; returns \`Some(Some(v))\` for buffered Put,
    /// \`Some(None)\` for buffered Delete, or \`None\` to fall through to snapshot read.
    pub fn read_buffered(&self, key: &str) -> Option<Option<String>> {
        self.write_set.get(key).map(|entry| match entry {
            ValueEntry::Put(v) => Some(v.clone()),
            ValueEntry::Tombstone => None,
        })
    }
}
`;

const SRC_COMPACTOR_RS = `use std::collections::BTreeMap;

use crate::memtable::{MemTable, ValueEntry, Version};

/// Merges active, frozen, and compacted layers and garbage-collects obsolete versions
/// strictly older than what any active snapshot (\`safe_ts\`) can observe.
pub fn compact_layers(
    base: &MemTable,
    frozen: &[MemTable],
    active: &MemTable,
    safe_ts: u64,
) -> MemTable {
    let mut merged: BTreeMap<String, Vec<Version>> = BTreeMap::new();

    for layer in std::iter::once(base)
        .chain(frozen.iter())
        .chain(std::iter::once(active))
    {
        for (key, versions) in layer.map() {
            merged
                .entry(key.clone())
                .or_default()
                .extend(versions.iter().cloned());
        }
    }

    let mut out = MemTable::new();
    for (key, mut versions) in merged {
        // Descending seq order; deduplicate identical seq keeping the last inserted (already newest layer).
        versions.sort_by(|a, b| b.seq.cmp(&a.seq));
        versions.dedup_by(|a, b| a.seq == b.seq);

        let mut kept: Vec<Version> = Vec::new();
        let mut kept_anchor_at_or_below_safe = false;

        for v in versions {
            if v.seq > safe_ts {
                kept.push(v);
            } else if !kept_anchor_at_or_below_safe {
                kept_anchor_at_or_below_safe = true;
                kept.push(v);
            }
            // Any older version strictly superseded by the anchor at <= safe_ts is dropped.
        }

        // Only drop a bottom-most tombstone when it is strictly below safe_ts and no older live
        // version remains below it (and safe_ts itself is no longer pinning it for a snapshot).
        if safe_ts == u64::MAX {
            while let Some(last) = kept.last() {
                if matches!(last.entry, ValueEntry::Tombstone) {
                    kept.pop();
                } else {
                    break;
                }
            }
        } else {
            while let Some(last) = kept.last() {
                if last.seq < safe_ts && matches!(last.entry, ValueEntry::Tombstone) {
                    kept.pop();
                } else {
                    break;
                }
            }
        }

        if !kept.is_empty() {
            out.map_mut().insert(key, kept);
        }
    }

    out
}
`;

const SRC_ENGINE_RS = `use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;

use crate::compactor::compact_layers;
use crate::memtable::{MemTable, ValueEntry, Version};
use crate::mvcc::{MvccManager, Transaction};
use crate::wal::{Wal, WalOp, WalRecord};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvError {
    EmptyKey,
    WriteConflict { key: String, conflict_seq: u64, snapshot_ts: u64 },
    Io(String),
}

impl From<io::Error> for KvError {
    fn from(err: io::Error) -> Self {
        Self::Io(err.to_string())
    }
}

#[derive(Debug, Default, Clone)]
pub struct WriteBatch {
    ops: Vec<WalOp>,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self { ops: Vec::new() }
    }

    pub fn put(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.ops.push(WalOp::Put {
            key: key.into(),
            value: value.into(),
        });
    }

    pub fn delete(&mut self, key: impl Into<String>) {
        self.ops.push(WalOp::Delete { key: key.into() });
    }

    pub fn ops(&self) -> &[WalOp] {
        &self.ops
    }
}

pub struct KvEngine {
    wal: Wal,
    base: MemTable,
    frozen: Vec<MemTable>,
    active: MemTable,
    mvcc: MvccManager,
    next_seq: u64,
    last_applied_seq: u64,
    replayed_count: usize,
    wal_truncated: bool,
}

impl KvEngine {
    pub fn open(wal_path: impl AsRef<Path>) -> Result<Self, KvError> {
        Self::open_with_watermark(wal_path, 0)
    }

    pub fn open_with_watermark(
        wal_path: impl AsRef<Path>,
        initial_watermark: u64,
    ) -> Result<Self, KvError> {
        let wal = Wal::open(wal_path)?;
        let (records, wal_truncated) = wal.recover()?;
        let mut active = MemTable::new();
        let mut last_applied_seq = initial_watermark;
        let mut max_seen_seq = initial_watermark;
        let mut replayed_count = 0usize;

        for rec in records {
            if rec.seq > max_seen_seq {
                max_seen_seq = rec.seq;
            }
            if rec.seq <= last_applied_seq {
                continue;
            }
            match rec.op {
                WalOp::Put { key, value } => {
                    active.insert(key, rec.seq, ValueEntry::Put(value));
                }
                WalOp::Delete { key } => {
                    active.insert(key, rec.seq, ValueEntry::Tombstone);
                }
            }
            last_applied_seq = rec.seq;
            replayed_count += 1;
        }

        Ok(Self {
            wal,
            base: MemTable::new(),
            frozen: Vec::new(),
            active,
            mvcc: MvccManager::new(),
            next_seq: max_seen_seq + 1,
            last_applied_seq,
            replayed_count,
            wal_truncated,
        })
    }

    pub fn last_applied_seq(&self) -> u64 {
        self.last_applied_seq
    }

    pub fn replayed_count(&self) -> usize {
        self.replayed_count
    }

    pub fn wal_truncated(&self) -> bool {
        self.wal_truncated
    }

    pub fn current_seq(&self) -> u64 {
        self.last_applied_seq
    }

    pub fn put(&mut self, key: impl Into<String>, value: impl Into<String>) -> Result<u64, KvError> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.write_batch(batch)
    }

    pub fn delete(&mut self, key: impl Into<String>) -> Result<u64, KvError> {
        let mut batch = WriteBatch::new();
        batch.delete(key);
        self.write_batch(batch)
    }

    pub fn write_batch(&mut self, batch: WriteBatch) -> Result<u64, KvError> {
        // Validate the entire batch atomically before mutating WAL or memtable.
        for op in batch.ops() {
            let key = match op {
                WalOp::Put { key, .. } | WalOp::Delete { key } => key,
            };
            if key.is_empty() {
                return Err(KvError::EmptyKey);
            }
        }
        if batch.ops().is_empty() {
            return Ok(self.last_applied_seq);
        }

        let seq = self.next_seq;
        self.next_seq += 1;

        for op in batch.ops() {
            self.wal.append(&WalRecord {
                seq,
                op: op.clone(),
            })?;
        }
        for op in batch.ops() {
            match op {
                WalOp::Put { key, value } => {
                    self.active
                        .insert(key.clone(), seq, ValueEntry::Put(value.clone()));
                }
                WalOp::Delete { key } => {
                    self.active.insert(key.clone(), seq, ValueEntry::Tombstone);
                }
            }
        }
        self.last_applied_seq = seq;
        Ok(seq)
    }

    pub fn freeze_active(&mut self) {
        if !self.active.is_empty() {
            let old = std::mem::take(&mut self.active);
            self.frozen.push(old);
        }
    }

    pub fn compact(&mut self) {
        let safe_ts = self.mvcc.oldest_active_snapshot();
        self.base = compact_layers(&self.base, &self.frozen, &self.active, safe_ts);
        self.frozen.clear();
        self.active.clear();
    }

    pub fn get_version_at(&self, key: &str, read_ts: u64) -> Option<Version> {
        let mut best: Option<&Version> = None;
        for layer in std::iter::once(&self.base)
            .chain(self.frozen.iter())
            .chain(std::iter::once(&self.active))
        {
            if let Some(v) = layer.get_version_at(key, read_ts) {
                match best {
                    None => best = Some(v),
                    Some(prev) if v.seq >= prev.seq => best = Some(v),
                    _ => {}
                }
            }
        }
        best.cloned()
    }

    pub fn get_at(&self, key: &str, read_ts: u64) -> Option<String> {
        match self.get_version_at(key, read_ts)?.entry {
            ValueEntry::Put(val) => Some(val),
            ValueEntry::Tombstone => None,
        }
    }

    pub fn get(&self, key: &str) -> Option<String> {
        self.get_at(key, self.last_applied_seq)
    }

    fn latest_seq(&self, key: &str) -> Option<u64> {
        let mut best: Option<u64> = None;
        for layer in std::iter::once(&self.base)
            .chain(self.frozen.iter())
            .chain(std::iter::once(&self.active))
        {
            if let Some(seq) = layer.latest_seq(key) {
                best = Some(best.map_or(seq, |prev| prev.max(seq)));
            }
        }
        best
    }

    /// Returns live \`(key, value)\` pairs for keys in the half-open range \`[start, end)\` at latest seq.
    pub fn scan(&self, start: &str, end: &str) -> Vec<(String, String)> {
        self.scan_at(start, end, self.last_applied_seq)
    }

    pub fn scan_at(&self, start: &str, end: &str, read_ts: u64) -> Vec<(String, String)> {
        if start >= end {
            return Vec::new();
        }
        let mut keys = BTreeSet::new();
        for layer in std::iter::once(&self.base)
            .chain(self.frozen.iter())
            .chain(std::iter::once(&self.active))
        {
            for k in layer.keys() {
                if k.as_str() >= start && k.as_str() < end {
                    keys.insert(k.clone());
                }
            }
        }

        let mut results = Vec::new();
        for k in keys {
            if let Some(val) = self.get_at(&k, read_ts) {
                results.push((k, val));
            }
        }
        results
    }

    pub fn begin_txn(&mut self) -> Transaction {
        let snapshot_ts = self.last_applied_seq;
        let id = self.mvcc.register_snapshot(snapshot_ts);
        Transaction::new(id, snapshot_ts)
    }

    pub fn txn_get(&self, txn: &Transaction, key: &str) -> Option<String> {
        if let Some(buffered) = txn.read_buffered(key) {
            return buffered;
        }
        self.get_at(key, txn.snapshot_ts)
    }

    pub fn commit_txn(&mut self, txn: Transaction) -> Result<u64, KvError> {
        let res = (|| {
            for key in txn.write_set.keys() {
                if key.is_empty() {
                    return Err(KvError::EmptyKey);
                }
                if let Some(conflict_seq) = self.latest_seq(key) {
                    if conflict_seq > txn.snapshot_ts {
                        return Err(KvError::WriteConflict {
                            key: key.clone(),
                            conflict_seq,
                            snapshot_ts: txn.snapshot_ts,
                        });
                    }
                }
            }
            let mut batch = WriteBatch::new();
            for (k, entry) in txn.write_set {
                match entry {
                    ValueEntry::Put(v) => batch.put(k, v),
                    ValueEntry::Tombstone => batch.delete(k),
                }
            }
            self.write_batch(batch)
        })();
        self.mvcc.release_snapshot(txn.id);
        res
    }

    pub fn abort_txn(&mut self, txn: Transaction) {
        self.mvcc.release_snapshot(txn.id);
    }

    pub fn total_versions_stored(&self) -> usize {
        std::iter::once(&self.base)
            .chain(self.frozen.iter())
            .chain(std::iter::once(&self.active))
            .flat_map(|l| l.map().values())
            .map(|vs| vs.len())
            .sum()
    }

    pub fn snapshot_debug_map(&self) -> BTreeMap<String, Vec<Version>> {
        self.base.map().clone()
    }
}
`;

const PUBLIC_T01 = `use std::fs::OpenOptions;
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::KvEngine;

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_t01_{tag}_{nanos}.wal"))
}

#[test]
fn wal_truncates_corrupt_tail_and_skips_replayed_watermark() {
    let path = temp_wal("pub");
    let _ = std::fs::remove_file(&path);
    {
        let mut db = KvEngine::open(&path).unwrap();
        db.put("a", "1").unwrap();
        db.put("b", "2").unwrap();
    }
    // Append a torn tail frame.
    {
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[0x10, 0x00, 0x00, 0x00, 0xAA, 0xBB]).unwrap();
    }
    let db = KvEngine::open(&path).unwrap();
    assert!(db.wal_truncated());
    assert_eq!(db.get("a").as_deref(), Some("1"));
    assert_eq!(db.get("b").as_deref(), Some("2"));

    // Reopen with watermark=1: only seq=2 should be replayed.
    let db2 = KvEngine::open_with_watermark(&path, 1).unwrap();
    assert_eq!(db2.replayed_count(), 1);
    assert_eq!(db2.get("a"), None);
    assert_eq!(db2.get("b").as_deref(), Some("2"));
    let _ = std::fs::remove_file(&path);
}
`;

const HIDDEN_T01 = `use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::KvEngine;

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_t01_{tag}_{nanos}.wal"))
}

#[test]
fn wal_rejects_bitflip_crc_and_truncates_before_subsequent_valid_records() {
    let path = temp_wal("hid_crc");
    let _ = fs::remove_file(&path);
    {
        let mut db = KvEngine::open(&path).unwrap();
        db.put("k1", "v1").unwrap();
        db.put("k2", "v2").unwrap();
        db.put("k3", "v3").unwrap();
    }
    let mut bytes = fs::read(&path).unwrap();
    // Flip a byte inside the second frame's payload.
    let first_len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let second_payload_start = 8 + first_len + 8;
    bytes[second_payload_start + 10] ^= 0xFF;
    fs::write(&path, &bytes).unwrap();

    let db = KvEngine::open(&path).unwrap();
    assert!(db.wal_truncated());
    assert_eq!(db.get("k1").as_deref(), Some("v1"));
    assert_eq!(db.get("k2"), None);
    assert_eq!(db.get("k3"), None);
    // File length must now equal exactly the first valid frame.
    assert_eq!(fs::metadata(&path).unwrap().len() as usize, 8 + first_len);
    let _ = fs::remove_file(&path);
}

#[test]
fn wal_high_watermark_skips_all_old_records_and_continues_next_seq() {
    let path = temp_wal("hid_wm");
    let _ = fs::remove_file(&path);
    {
        let mut db = KvEngine::open(&path).unwrap();
        db.put("x", "10").unwrap();
        db.put("y", "20").unwrap();
    }
    let mut db = KvEngine::open_with_watermark(&path, 5).unwrap();
    assert_eq!(db.replayed_count(), 0);
    let next_seq = db.put("z", "30").unwrap();
    assert_eq!(next_seq, 6);
    let _ = fs::remove_file(&path);
}
`;

const PUBLIC_H01 = `use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::{KvEngine, KvError};

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_h01_{tag}_{nanos}.wal"))
}

#[test]
fn mvcc_read_your_writes_and_conflict_detection() {
    let path = temp_wal("pub");
    let _ = std::fs::remove_file(&path);
    let mut db = KvEngine::open(&path).unwrap();
    db.put("k", "v1").unwrap();

    let mut t1 = db.begin_txn();
    let mut t2 = db.begin_txn();
    t1.put("k", "v2");
    assert_eq!(db.txn_get(&t1, "k").as_deref(), Some("v2"));
    assert_eq!(db.txn_get(&t2, "k").as_deref(), Some("v1"));

    db.commit_txn(t1).unwrap();
    t2.put("k", "v3");
    let err = db.commit_txn(t2).unwrap_err();
    assert!(matches!(err, KvError::WriteConflict { key, .. } if key == "k"));
    assert_eq!(db.get("k").as_deref(), Some("v2"));
    let _ = std::fs::remove_file(&path);
}
`;

const HIDDEN_H01 = `use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::{KvEngine, KvError};

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_h01_{tag}_{nanos}.wal"))
}

#[test]
fn mvcc_tombstone_isolation_and_disjoint_commits() {
    let path = temp_wal("hid");
    let _ = std::fs::remove_file(&path);
    let mut db = KvEngine::open(&path).unwrap();
    db.put("a", "1").unwrap();
    db.put("b", "2").unwrap();

    let mut reader = db.begin_txn();
    let mut deleter = db.begin_txn();
    let mut writer_b = db.begin_txn();

    deleter.delete("a");
    assert_eq!(db.txn_get(&deleter, "a"), None);
    assert_eq!(db.txn_get(&reader, "a").as_deref(), Some("1"));
    db.commit_txn(deleter).unwrap();

    // Disjoint key write succeeds cleanly.
    writer_b.put("b", "20");
    db.commit_txn(writer_b).unwrap();

    // Reader still sees original snapshot of both a and b.
    assert_eq!(db.txn_get(&reader, "a").as_deref(), Some("1"));
    assert_eq!(db.txn_get(&reader, "b").as_deref(), Some("2"));
    db.abort_txn(reader);

    assert_eq!(db.get("a"), None);
    assert_eq!(db.get("b").as_deref(), Some("20"));

    // Write-write conflict on deleted key.
    let mut t_old = db.begin_txn();
    db.put("a", "resurrected").unwrap();
    t_old.put("a", "stale");
    assert!(matches!(db.commit_txn(t_old), Err(KvError::WriteConflict { .. })));
    let _ = std::fs::remove_file(&path);
}
`;

const PUBLIC_H02 = `use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::KvEngine;

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_h02_{tag}_{nanos}.wal"))
}

#[test]
fn compaction_preserves_oldest_snapshot_and_drops_obsolete_after_release() {
    let path = temp_wal("pub");
    let _ = std::fs::remove_file(&path);
    let mut db = KvEngine::open(&path).unwrap();
    db.put("k", "v1").unwrap();
    let snap_old = db.begin_txn();
    db.put("k", "v2").unwrap();
    db.put("k", "v3").unwrap();
    db.compact();

    assert_eq!(db.txn_get(&snap_old, "k").as_deref(), Some("v1"));
    assert_eq!(db.get("k").as_deref(), Some("v3"));

    db.abort_txn(snap_old);
    db.compact();
    assert_eq!(db.total_versions_stored(), 1);
    assert_eq!(db.get("k").as_deref(), Some("v3"));
    let _ = std::fs::remove_file(&path);
}
`;

const HIDDEN_H02 = `use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::KvEngine;

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_h02_{tag}_{nanos}.wal"))
}

#[test]
fn compaction_respects_min_of_multiple_snapshots_and_tombstones() {
    let path = temp_wal("hid");
    let _ = std::fs::remove_file(&path);
    let mut db = KvEngine::open(&path).unwrap();
    db.put("k", "v1").unwrap();
    let s1 = db.begin_txn(); // pinned at seq 1
    db.put("k", "v2").unwrap();
    let s2 = db.begin_txn(); // pinned at seq 2
    db.delete("k").unwrap(); // seq 3 tombstone
    db.freeze_active();
    db.compact();

    assert_eq!(db.txn_get(&s1, "k").as_deref(), Some("v1"));
    assert_eq!(db.txn_get(&s2, "k").as_deref(), Some("v2"));
    assert_eq!(db.get("k"), None);

    // Release s1 only: s2 still needs v2, tombstone stays at seq 3 > s2.
    db.abort_txn(s1);
    db.compact();
    assert_eq!(db.txn_get(&s2, "k").as_deref(), Some("v2"));
    assert_eq!(db.get("k"), None);

    // Release s2: tombstone can now be reclaimed completely.
    db.abort_txn(s2);
    db.compact();
    assert_eq!(db.total_versions_stored(), 0);
    assert_eq!(db.get("k"), None);
    let _ = std::fs::remove_file(&path);
}
`;

const PUBLIC_H03 = `use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::{KvEngine, KvError, WriteBatch};

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_h03_{tag}_{nanos}.wal"))
}

#[test]
fn atomic_batch_and_half_open_range_scan() {
    let path = temp_wal("pub");
    let _ = std::fs::remove_file(&path);
    let mut db = KvEngine::open(&path).unwrap();

    let mut bad = WriteBatch::new();
    bad.put("a", "1");
    bad.put("", "boom");
    assert_eq!(db.write_batch(bad), Err(KvError::EmptyKey));
    assert_eq!(db.get("a"), None);

    let mut good = WriteBatch::new();
    good.put("a", "1");
    good.put("b", "2");
    good.put("c", "3");
    db.write_batch(good).unwrap();
    db.freeze_active();
    db.delete("b").unwrap();

    assert_eq!(
        db.scan("a", "c"),
        vec![("a".to_string(), "1".to_string())]
    );
    let _ = std::fs::remove_file(&path);
}
`;

const HIDDEN_H03 = `use std::time::{SystemTime, UNIX_EPOCH};

use ext_rust_kvstore::{KvEngine, WriteBatch};

fn temp_wal(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("kv_lh_h03_{tag}_{nanos}.wal"))
}

#[test]
fn range_scan_merges_layers_with_newest_wins_and_reopened_consistency() {
    let path = temp_wal("hid");
    let _ = std::fs::remove_file(&path);
    {
        let mut db = KvEngine::open(&path).unwrap();
        let mut b1 = WriteBatch::new();
        b1.put("k1", "old1");
        b1.put("k2", "old2");
        b1.put("k3", "old3");
        b1.put("k4", "old4");
        db.write_batch(b1).unwrap();
        db.freeze_active();
        db.compact();

        db.put("k2", "new2").unwrap();
        db.freeze_active();
        db.delete("k3").unwrap();
        db.put("k1", "newest1").unwrap();

        assert_eq!(
            db.scan("k1", "k4"),
            vec![
                ("k1".to_string(), "newest1".to_string()),
                ("k2".to_string(), "new2".to_string()),
            ]
        );
        assert!(db.scan("k4", "k1").is_empty());
    }
    let reopened = KvEngine::open(&path).unwrap();
    assert_eq!(
        reopened.scan("k1", "k4"),
        vec![
            ("k1".to_string(), "newest1".to_string()),
            ("k2".to_string(), "new2".to_string()),
        ]
    );
    let _ = std::fs::remove_file(&path);
}
`;

function replaceOnce(filePath, before, after, label) {
  const src = readFileSync(filePath, 'utf8');
  if (!src.includes(before)) {
    throw new Error(`${label}: seed not found in ${filePath}`);
  }
  writeFileSync(filePath, src.replace(before, after), 'utf8');
}

export function buildRustLongHorizonRepoFiles() {
  return {
    'Cargo.toml': CARGO_TOML,
    'src/lib.rs': SRC_LIB_RS,
    'src/wal.rs': SRC_WAL_RS,
    'src/memtable.rs': SRC_MEMTABLE_RS,
    'src/mvcc.rs': SRC_MVCC_RS,
    'src/compactor.rs': SRC_COMPACTOR_RS,
    'src/engine.rs': SRC_ENGINE_RS,
    'tests/public_lh_t01.rs': PUBLIC_T01,
    'tests/public_lh_h01.rs': PUBLIC_H01,
    'tests/public_lh_h02.rs': PUBLIC_H02,
    'tests/public_lh_h03.rs': PUBLIC_H03,
  };
}

export const RUST_LONG_HORIZON_TASK_SPECS = [
  {
    taskId: 'lh-t01',
    suite: 'long-horizon',
    split: 'tuning',
    language: 'rust',
    repoId: 'ext-rust-kvstore',
    difficulty: 'medium',
    summary: 'Fix WAL CRC32 verification/tail truncation and idempotent replay watermark on reopen.',
    ownedFiles: ['src/wal.rs', 'src/engine.rs'],
    contextFiles: ['src/lib.rs', 'src/memtable.rs', 'src/mvcc.rs', 'src/compactor.rs'],
    prompt: [
      'In `ext-rust-kvstore`, WAL recovery in `src/wal.rs` and replay in `src/engine.rs` are broken:',
      '1. `Wal::recover` must verify each frame CRC32 checksum, stop at the first torn or corrupt frame, and truncate the WAL file to the last valid offset (setting `truncated = true`).',
      '2. `KvEngine::open_with_watermark` must skip WAL records with `rec.seq <= last_applied_seq` (idempotent replay watermark) while still tracking `max_seen_seq` so `next_seq` starts at `max_seen_seq + 1`.',
      'Fix ONLY `src/wal.rs` and `src/engine.rs`. Read-only context files are provided for reference.',
      'Verify with `cargo test --offline --test public_lh_t01`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_t01.rs'],
    hiddenTestFiles: { 'tests/hidden_lh_t01.rs': HIDDEN_T01 },
    _publicCmd: ['cargo', ['test', '--offline', '--test', 'public_lh_t01']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'src/wal.rs'),
        '            if crc32(payload) != expected_crc {\n                truncated = true;\n                break;\n            }',
        '            let _ = expected_crc;',
        'lh-t01 wal crc',
      );
      replaceOnce(
        path.join(workdir, 'src/wal.rs'),
        '        if truncated {\n            let f = OpenOptions::new().write(true).open(&self.path)?;\n            f.set_len(offset as u64)?;\n            f.sync_all()?;\n        }',
        '        let _ = offset;',
        'lh-t01 wal truncate',
      );
      replaceOnce(
        path.join(workdir, 'src/engine.rs'),
        '            if rec.seq <= last_applied_seq {\n                continue;\n            }',
        '            let _ = last_applied_seq;',
        'lh-t01 engine watermark',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'src/wal.rs'), SRC_WAL_RS, 'utf8');
      writeFileSync(path.join(workdir, 'src/engine.rs'), SRC_ENGINE_RS, 'utf8');
    },
  },
  {
    taskId: 'lh-h01',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'rust',
    repoId: 'ext-rust-kvstore',
    difficulty: 'hard',
    summary: 'Fix MVCC read-your-own-writes, snapshot visibility (<= read_ts + tombstone), and write-write conflict detection.',
    ownedFiles: ['src/mvcc.rs', 'src/memtable.rs', 'src/engine.rs'],
    contextFiles: ['src/lib.rs', 'src/wal.rs', 'src/compactor.rs'],
    prompt: [
      'In `ext-rust-kvstore`, MVCC snapshot isolation spans `src/mvcc.rs`, `src/memtable.rs`, and `src/engine.rs`:',
      '1. `Transaction::read_buffered` / `KvEngine::txn_get` must return buffered uncommitted writes (including buffered tombstones as `None`) before falling back to snapshot reads.',
      '2. `MemTable::get_version_at` must return the newest version with `v.seq <= read_ts` (inclusive), and `get_at` must shadow deleted keys when that newest version is `ValueEntry::Tombstone`.',
      '3. `KvEngine::commit_txn` must check every key in `txn.write_set` and return `Err(KvError::WriteConflict { key, conflict_seq, snapshot_ts })` whenever `latest_seq(key) > txn.snapshot_ts`, releasing the snapshot whether commit succeeds or fails.',
      'Fix ONLY `src/mvcc.rs`, `src/memtable.rs`, and `src/engine.rs`.',
      'Verify with `cargo test --offline --test public_lh_h01`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_h01.rs'],
    hiddenTestFiles: { 'tests/hidden_lh_h01.rs': HIDDEN_H01 },
    _publicCmd: ['cargo', ['test', '--offline', '--test', 'public_lh_h01']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'src/mvcc.rs'),
        '    pub fn read_buffered(&self, key: &str) -> Option<Option<String>> {\n        self.write_set.get(key).map(|entry| match entry {\n            ValueEntry::Put(v) => Some(v.clone()),\n            ValueEntry::Tombstone => None,\n        })\n    }',
        '    pub fn read_buffered(&self, _key: &str) -> Option<Option<String>> {\n        None\n    }',
        'lh-h01 mvcc buffer',
      );
      replaceOnce(
        path.join(workdir, 'src/memtable.rs'),
        '            .find(|v| v.seq <= read_ts)',
        '            .find(|v| v.seq < read_ts)',
        'lh-h01 memtable ts',
      );
      replaceOnce(
        path.join(workdir, 'src/engine.rs'),
        '                    if conflict_seq > txn.snapshot_ts {\n                        return Err(KvError::WriteConflict {\n                            key: key.clone(),\n                            conflict_seq,\n                            snapshot_ts: txn.snapshot_ts,\n                        });\n                    }',
        '                    let _ = conflict_seq;',
        'lh-h01 engine conflict',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'src/mvcc.rs'), SRC_MVCC_RS, 'utf8');
      writeFileSync(path.join(workdir, 'src/memtable.rs'), SRC_MEMTABLE_RS, 'utf8');
      writeFileSync(path.join(workdir, 'src/engine.rs'), SRC_ENGINE_RS, 'utf8');
    },
  },
  {
    taskId: 'lh-h02',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'rust',
    repoId: 'ext-rust-kvstore',
    difficulty: 'hard',
    summary: 'Fix watermark-aware GC compaction preserving min active snapshot and safe tombstone reclamation.',
    ownedFiles: ['src/compactor.rs', 'src/mvcc.rs', 'src/engine.rs'],
    contextFiles: ['src/lib.rs', 'src/wal.rs', 'src/memtable.rs'],
    prompt: [
      'In `ext-rust-kvstore`, GC compaction loses pinned snapshot versions and mishandles tombstones across `src/compactor.rs`, `src/mvcc.rs`, and `src/engine.rs`:',
      '1. `MvccManager::oldest_active_snapshot` must return the MINIMUM active snapshot timestamp (or `u64::MAX` when no snapshots are active).',
      '2. `KvEngine::compact` must pass `self.mvcc.oldest_active_snapshot()` as `safe_ts` to `compact_layers`.',
      '3. `compact_layers` must keep all versions with `seq > safe_ts` plus the newest anchor version `<= safe_ts`, and only reclaim bottom-most tombstones when `safe_ts == u64::MAX` or `tombstone.seq < safe_ts`.',
      'Fix ONLY `src/compactor.rs`, `src/mvcc.rs`, and `src/engine.rs`.',
      'Verify with `cargo test --offline --test public_lh_h02`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_h02.rs'],
    hiddenTestFiles: { 'tests/hidden_lh_h02.rs': HIDDEN_H02 },
    _publicCmd: ['cargo', ['test', '--offline', '--test', 'public_lh_h02']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'src/mvcc.rs'),
        '        self.active_snapshots\n            .values()\n            .copied()\n            .min()\n            .unwrap_or(u64::MAX)',
        '        self.active_snapshots\n            .values()\n            .copied()\n            .max()\n            .unwrap_or(u64::MAX)',
        'lh-h02 mvcc min',
      );
      replaceOnce(
        path.join(workdir, 'src/engine.rs'),
        '        let safe_ts = self.mvcc.oldest_active_snapshot();',
        '        let safe_ts = u64::MAX;',
        'lh-h02 engine safe_ts',
      );
      replaceOnce(
        path.join(workdir, 'src/compactor.rs'),
        '                if last.seq < safe_ts && matches!(last.entry, ValueEntry::Tombstone) {',
        '                if matches!(last.entry, ValueEntry::Tombstone) {',
        'lh-h02 compactor tombstone',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'src/compactor.rs'), SRC_COMPACTOR_RS, 'utf8');
      writeFileSync(path.join(workdir, 'src/mvcc.rs'), SRC_MVCC_RS, 'utf8');
      writeFileSync(path.join(workdir, 'src/engine.rs'), SRC_ENGINE_RS, 'utf8');
    },
  },
  {
    taskId: 'lh-h03',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'rust',
    repoId: 'ext-rust-kvstore',
    difficulty: 'hard',
    summary: 'Fix atomic WriteBatch validation and half-open [start, end) multi-layer range scan with tombstone shadowing.',
    ownedFiles: ['src/engine.rs', 'src/memtable.rs'],
    contextFiles: ['src/lib.rs', 'src/wal.rs', 'src/mvcc.rs', 'src/compactor.rs'],
    prompt: [
      'In `ext-rust-kvstore`, atomic batch writes and multi-layer range scans have defects in `src/engine.rs` and `src/memtable.rs`:',
      '1. `KvEngine::write_batch` must validate ALL operations (rejecting empty keys with `Err(KvError::EmptyKey)`) BEFORE appending to WAL or modifying `active`, so failed batches leave state untouched.',
      '2. `KvEngine::scan_at` must scan the half-open range `[start, end)` (`k >= start && k < end`), merge `base`, `frozen`, and `active` choosing the highest version `seq <= read_ts`, and omit keys whose newest visible version is a `Tombstone`.',
      '3. `MemTable::get_at` must return `None` for `ValueEntry::Tombstone` instead of leaking deleted values.',
      'Fix ONLY `src/engine.rs` and `src/memtable.rs`.',
      'Verify with `cargo test --offline --test public_lh_h03`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_h03.rs'],
    hiddenTestFiles: { 'tests/hidden_lh_h03.rs': HIDDEN_H03 },
    _publicCmd: ['cargo', ['test', '--offline', '--test', 'public_lh_h03']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'src/engine.rs'),
        '        for op in batch.ops() {\n            let key = match op {\n                WalOp::Put { key, .. } | WalOp::Delete { key } => key,\n            };\n            if key.is_empty() {\n                return Err(KvError::EmptyKey);\n            }\n        }',
        '        let _ = batch.ops().is_empty();',
        'lh-h03 batch atomic',
      );
      replaceOnce(
        path.join(workdir, 'src/engine.rs'),
        '                if k.as_str() >= start && k.as_str() < end {',
        '                if k.as_str() >= start && k.as_str() <= end {',
        'lh-h03 scan range',
      );
      replaceOnce(
        path.join(workdir, 'src/memtable.rs'),
        '        match &self.get_version_at(key, read_ts)?.entry {\n            ValueEntry::Put(val) => Some(val.clone()),\n            ValueEntry::Tombstone => None,\n        }',
        '        self.inner.get(key)?.iter().find_map(|v| match &v.entry {\n            ValueEntry::Put(val) if v.seq <= read_ts => Some(val.clone()),\n            _ => None,\n        })',
        'lh-h03 memtable tombstone leak',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'src/engine.rs'), SRC_ENGINE_RS, 'utf8');
      writeFileSync(path.join(workdir, 'src/memtable.rs'), SRC_MEMTABLE_RS, 'utf8');
    },
  },
];
