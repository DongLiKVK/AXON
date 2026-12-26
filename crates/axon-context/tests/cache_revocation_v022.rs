//! v0.2.2 regression tests for WP-3B (context cache revocation tombstones preventing resurrection).

use std::fs;

use axon_context::{RepoIndex, revocation_tombstone_path};
use tempfile::TempDir;

#[test]
fn wp3b_revoked_path_tombstone_prevents_old_cache_resurrection() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let cache = tmp.path().join("ctx-cache.json");
    let stale_backup = tmp.path().join("ctx-cache-stale.json");
    fs::create_dir_all(repo.join("src/secret")).unwrap();

    fs::write(repo.join("src/public.rs"), "pub fn pub_ok() -> u32 { 1 }\n").unwrap();
    fs::write(
        repo.join("src/secret/token.rs"),
        "pub fn revoked_secret() -> &'static str { \"SECRET\" }\n",
    )
    .unwrap();

    let mut idx = RepoIndex::new();
    let stats = idx.sync_repo_dir(&repo, &[]).unwrap();
    assert_eq!(stats.scanned, 2);
    idx.save_cache(&cache).unwrap();
    // Simulate an older cache snapshot written BEFORE revocation.
    fs::copy(&cache, &stale_backup).unwrap();

    // Revoke src/secret and persist tombstone.
    let evicted = idx.revoke_path_and_persist(&cache, "src/secret").unwrap();
    assert_eq!(evicted, vec!["src/secret/token.rs".to_string()]);
    assert!(!idx.files.contains_key("src/secret/token.rs"));
    assert!(idx.files.contains_key("src/public.rs"));
    assert!(revocation_tombstone_path(&cache).is_file());

    // Overwrite cache file with the STALE snapshot (simulating stale restore/rollback),
    // while keeping the sidecar revocation tombstone.
    fs::copy(&stale_backup, &cache).unwrap();

    let strict_loaded = RepoIndex::load_cache(&cache).unwrap();
    assert!(strict_loaded.files.contains_key("src/public.rs"));
    assert!(!strict_loaded.files.contains_key("src/secret/token.rs"));
    assert!(strict_loaded.is_path_revoked("src/secret/token.rs"));

    let outcome = RepoIndex::load_cache_or_rebuild(&cache);
    assert!(outcome.loaded_from_cache);
    assert_eq!(outcome.revoked_filtered_count, 1);
    assert!(!outcome.index.files.contains_key("src/secret/token.rs"));

    // Subsequent sync_repo_dir and upsert_file MUST keep revoked path excluded.
    let mut reloaded = outcome.index;
    assert!(
        !reloaded
            .upsert_file("src/secret/token.rs", "pub fn back() {}\n")
            .unwrap()
    );
    let resync = reloaded.sync_repo_dir(&repo, &[]).unwrap();
    assert!(resync.excluded >= 1);
    assert!(!reloaded.files.contains_key("src/secret/token.rs"));
}

#[test]
fn wp3b_corrupt_cache_rebuild_preserves_valid_revocation_tombstone() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let cache = tmp.path().join("ctx-cache.json");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::write(repo.join("src/keep.rs"), "pub fn keep() {}\n").unwrap();
    fs::write(repo.join("src/drop.rs"), "pub fn drop_me() {}\n").unwrap();

    let mut idx = RepoIndex::new();
    idx.sync_repo_dir(&repo, &[]).unwrap();
    idx.save_cache(&cache).unwrap();
    idx.revoke_path_and_persist(&cache, "src/drop.rs").unwrap();

    // Corrupt main cache file; tombstone remains intact.
    fs::write(&cache, "{corrupt json").unwrap();
    let outcome = RepoIndex::load_cache_or_rebuild(&cache);
    assert!(!outcome.loaded_from_cache);
    assert!(outcome.rebuilt_from_corrupt);
    let mut rebuilt = outcome.index;
    assert!(rebuilt.is_path_revoked("src/drop.rs"));

    rebuilt.sync_repo_dir(&repo, &[]).unwrap();
    assert!(rebuilt.files.contains_key("src/keep.rs"));
    assert!(!rebuilt.files.contains_key("src/drop.rs"));
}
