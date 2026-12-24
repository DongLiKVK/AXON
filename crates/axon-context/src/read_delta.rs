use std::{collections::BTreeMap, fs, path::Path};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::index::ContextError;

pub const MAX_READ_DELTA_ENTRIES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadDeltaKind {
    Full,
    Unchanged,
    Changed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadDeltaResult {
    pub path: String,
    pub kind: ReadDeltaKind,
    pub sha256: String,
    pub previous_sha256: Option<String>,
    pub total_lines: usize,
    pub raw_bytes: usize,
    pub emitted_bytes: usize,
    pub approx_tokens_saved: usize,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaEntry {
    sha256: String,
    total_lines: usize,
    content: String,
    updated_seq: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadDeltaStore {
    next_seq: u64,
    entries: BTreeMap<String, DeltaEntry>,
}

impl ReadDeltaStore {
    pub fn load_or_default(path: &Path) -> Self {
        fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    pub fn save_atomic(&self, path: &Path) -> Result<(), ContextError> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let bytes = serde_json::to_vec(self)
            .map_err(|e| ContextError::Parser(format!("cannot serialize read delta store: {e}")))?;
        let mut name = path.file_name().unwrap_or_default().to_os_string();
        name.push(format!(".{}.tmp", std::process::id()));
        let temp = path.with_file_name(name);
        fs::write(&temp, bytes)?;
        fs::rename(temp, path)?;
        Ok(())
    }

    fn record(&mut self, key: String, sha256: String, content: String, total_lines: usize) {
        self.next_seq = self.next_seq.saturating_add(1);
        self.entries.insert(
            key,
            DeltaEntry {
                sha256,
                total_lines,
                content,
                updated_seq: self.next_seq,
            },
        );
        while self.entries.len() > MAX_READ_DELTA_ENTRIES {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.updated_seq);
            let Some(key) = oldest.map(|(key, _)| key.clone()) else {
                break;
            };
            self.entries.remove(&key);
        }
    }
}

fn compute_sha256_hex(content: &str) -> String {
    let digest = Sha256::digest(content.as_bytes());
    format!("{digest:x}")
}

fn build_changed_window(
    display_name: &str,
    prev_sha: &str,
    new_sha: &str,
    old: &str,
    new: &str,
) -> Option<String> {
    let old_lines = old.lines().collect::<Vec<_>>();
    let new_lines = new.lines().collect::<Vec<_>>();
    let total_lines = new_lines.len();
    let prefix = old_lines
        .iter()
        .zip(&new_lines)
        .take_while(|(a, b)| a == b)
        .count();
    let suffix = old_lines[prefix..]
        .iter()
        .rev()
        .zip(new_lines[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let win_start = prefix.saturating_sub(2);
    let win_end = (total_lines.saturating_sub(suffix) + 2).min(total_lines);
    let mut rows = vec![format!(
        "[axon-delta:changed path={display_name} prev={} sha256={} lines={total_lines}]\n@@ L{}..L{} @@",
        prev_sha.get(..12)?,
        &new_sha[..12],
        win_start + 1,
        win_end.max(win_start + 1)
    )];
    for (offset, line) in new_lines[win_start..win_end].iter().enumerate() {
        rows.push(format!("{}: {line}", win_start + offset + 1));
    }
    let delta_text = rows.join("\n");
    (delta_text.len() * 10 < new.len() * 6).then_some(delta_text)
}

pub fn read_file_with_delta(
    store: &mut ReadDeltaStore,
    file_path: &Path,
    raw_bypass: bool,
) -> Result<ReadDeltaResult, ContextError> {
    let bytes = fs::read(file_path)?;
    let content = String::from_utf8(bytes)
        .map_err(|e| ContextError::Parser(format!("file is not valid UTF-8: {e}")))?;
    let digest = compute_sha256_hex(&content);
    let key = file_path
        .canonicalize()
        .unwrap_or_else(|_| file_path.to_path_buf())
        .to_string_lossy()
        .replace('\\', "/");
    let display_name = file_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(&key);
    let total_lines = content.lines().count();
    let raw_bytes = content.len();
    let prev = store.entries.get(&key).cloned();
    let (kind, text) = match prev.as_ref().filter(|_| !raw_bypass) {
        Some(entry) if entry.sha256 == digest => (
            ReadDeltaKind::Unchanged,
            format!(
                "[axon-delta:unchanged path={display_name} sha256={} lines={total_lines}]",
                &digest[..12]
            ),
        ),
        Some(entry) => build_changed_window(
            display_name,
            &entry.sha256,
            &digest,
            &entry.content,
            &content,
        )
        .map(|text| (ReadDeltaKind::Changed, text))
        .unwrap_or_else(|| (ReadDeltaKind::Full, content.clone())),
        None => (ReadDeltaKind::Full, content.clone()),
    };
    store.record(key.clone(), digest.clone(), content, total_lines);
    let emitted_bytes = text.len();
    let approx_tokens_saved = raw_bytes.saturating_sub(emitted_bytes) / 4;
    Ok(ReadDeltaResult {
        path: key,
        kind,
        sha256: digest,
        previous_sha256: prev.map(|p| p.sha256),
        total_lines,
        raw_bytes,
        emitted_bytes,
        approx_tokens_saved,
        text,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn rereads_emit_only_small_changes_unless_bypassed() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("sample.txt");
        let mut store = ReadDeltaStore::default();
        let original: String = (1..=40).map(|i| format!("original line {i}\n")).collect();
        fs::write(&path, &original).unwrap();
        let first = read_file_with_delta(&mut store, &path, false).unwrap();
        assert_eq!(first.kind, ReadDeltaKind::Full);
        assert_eq!(first.text, original);
        assert_eq!(first.total_lines, 40);

        let same = read_file_with_delta(&mut store, &path, false).unwrap();
        assert_eq!(same.kind, ReadDeltaKind::Unchanged);
        assert_eq!(same.previous_sha256, Some(first.sha256));
        assert!(same.approx_tokens_saved > 0);

        fs::write(&path, original.replace("original line 20", "edited line")).unwrap();
        let edit = read_file_with_delta(&mut store, &path, false).unwrap();
        assert_eq!(edit.kind, ReadDeltaKind::Changed);
        assert!(edit.text.contains("@@ L18..L22 @@"));
        assert!(edit.text.contains("20: edited line"));
        assert!(edit.approx_tokens_saved > 0);

        let rewrite = "completely different text\n".repeat(40);
        fs::write(&path, &rewrite).unwrap();
        let full = read_file_with_delta(&mut store, &path, false).unwrap();
        assert_eq!(full.kind, ReadDeltaKind::Full);
        assert_eq!(full.text, rewrite);
        let raw = read_file_with_delta(&mut store, &path, true).unwrap();
        assert_eq!(raw.kind, ReadDeltaKind::Full);
        assert_eq!(raw.text, rewrite);
    }

    #[test]
    fn store_roundtrips_and_fails_open() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("sample.txt");
        let cache = dir.path().join("cache/delta.json");
        let mut store = ReadDeltaStore::load_or_default(&cache);
        assert_eq!(store, ReadDeltaStore::default());
        fs::write(&path, "persisted content").unwrap();
        read_file_with_delta(&mut store, &path, false).unwrap();
        store.save_atomic(&cache).unwrap();
        let mut loaded = ReadDeltaStore::load_or_default(&cache);
        assert_eq!(loaded, store);
        let same = read_file_with_delta(&mut loaded, &path, false).unwrap();
        assert_eq!(same.kind, ReadDeltaKind::Unchanged);
        fs::write(&cache, "not json").unwrap();
        assert_eq!(
            ReadDeltaStore::load_or_default(&cache),
            ReadDeltaStore::default()
        );
    }
}
