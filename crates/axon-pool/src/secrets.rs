//! Local secret store (`~/.axon-rs/secrets.toml`) keeping `pool.toml` strictly secret-free.
//!
//! Stores API keys keyed by allowlisted `api_key_env` names in a private TOML file
//! (`0o600` on Unix, atomic temp-file rename) and resolves keys in memory without `unsafe`
//! `std::env::set_var` mutations, falling back to process environment variables.

use std::collections::BTreeMap;
use std::env;
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::PoolError;
use crate::config::validate_api_key_env_name;

pub const SECRET_STORE_SCHEMA_VERSION: u32 = 1;

fn default_schema_version() -> u32 {
    SECRET_STORE_SCHEMA_VERSION
}

#[derive(Serialize, Deserialize)]
struct SecretStoreDoc {
    #[serde(default = "default_schema_version")]
    schema_version: u32,
    #[serde(default)]
    keys: BTreeMap<String, String>,
}

impl Default for SecretStoreDoc {
    fn default() -> Self {
        Self {
            schema_version: SECRET_STORE_SCHEMA_VERSION,
            keys: BTreeMap::new(),
        }
    }
}

/// Derive `secrets.toml` path inside a daemon `state_dir`.
pub fn secrets_path_for_state_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("secrets.toml")
}

/// Derive `secrets.toml` beside a `pool.toml` config path.
pub fn secrets_path_for_config(config_path: &Path) -> PathBuf {
    let parent = config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    parent.join("secrets.toml")
}

/// Thread-safe API key store backed optionally by `secrets.toml` with `std::env` fallback.
#[derive(Default)]
pub struct SecretStore {
    path: RwLock<Option<PathBuf>>,
    keys: RwLock<BTreeMap<String, String>>,
}

impl fmt::Debug for SecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let path = self.path.read().unwrap_or_else(|e| e.into_inner()).clone();
        let key_names: Vec<String> = self
            .keys
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        f.debug_struct("SecretStore")
            .field("path", &path)
            .field("stored_key_names", &key_names)
            .finish()
    }
}

impl SecretStore {
    /// Construct an empty, memory-only store (falls back exclusively to `std::env`).
    pub fn empty() -> Self {
        Self {
            path: RwLock::new(None),
            keys: RwLock::new(BTreeMap::new()),
        }
    }

    /// Return true when this store is bound to a backing `secrets.toml` path.
    pub fn is_persistent(&self) -> bool {
        self.path
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// Load an existing `secrets.toml` if present, or bind a fresh store to `path`.
    pub fn load_or_create(path: PathBuf) -> Result<Self, PoolError> {
        let store = Self::empty();
        store.bind_path_and_load(path)?;
        Ok(store)
    }

    /// Bind this store to `path` in-place, loading and merging validated entries if present.
    pub fn bind_path_and_load(&self, path: PathBuf) -> Result<(), PoolError> {
        let mut loaded = BTreeMap::new();
        if path.is_file() {
            let raw = fs::read_to_string(&path)?;
            let doc: SecretStoreDoc = toml::from_str(&raw)?;
            if doc.schema_version != SECRET_STORE_SCHEMA_VERSION {
                return Err(PoolError::InvalidConfig(format!(
                    "unsupported secrets.toml schema_version {}, expected {SECRET_STORE_SCHEMA_VERSION}",
                    doc.schema_version
                )));
            }
            for (name, val) in doc.keys {
                validate_api_key_env_name(&name)
                    .map_err(|msg| PoolError::InvalidConfig(format!("secrets.toml: {msg}")))?;
                let trimmed = val.trim();
                if trimmed.is_empty() {
                    continue;
                }
                validate_secret_value(trimmed).map_err(|msg| {
                    PoolError::InvalidConfig(format!("secrets.toml `{name}`: {msg}"))
                })?;
                loaded.insert(name, trimmed.to_string());
            }
        }
        {
            let mut keys_guard = self.keys.write().unwrap_or_else(|e| e.into_inner());
            for (k, v) in loaded {
                keys_guard.entry(k).or_insert(v);
            }
        }
        *self.path.write().unwrap_or_else(|e| e.into_inner()) = Some(path);
        Ok(())
    }

    /// Resolve `env_name` from the local secret vault first, then from process environment.
    pub fn resolve(&self, env_name: &str) -> Option<String> {
        {
            let guard = self.keys.read().unwrap_or_else(|e| e.into_inner());
            if let Some(v) = guard.get(env_name)
                && !v.is_empty()
            {
                return Some(v.clone());
            }
        }
        env::var(env_name).ok().filter(|v| !v.is_empty())
    }

    /// Check whether `env_name` resolves to a non-empty key in either vault or process env.
    pub fn has_key(&self, env_name: &str) -> bool {
        {
            let guard = self.keys.read().unwrap_or_else(|e| e.into_inner());
            if guard.get(env_name).is_some_and(|v| !v.is_empty()) {
                return true;
            }
        }
        env::var_os(env_name).is_some_and(|v| !v.is_empty())
    }

    /// Check whether `env_name` is explicitly stored in the local `secrets.toml` vault.
    pub fn has_stored_key(&self, env_name: &str) -> bool {
        self.keys
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(env_name)
            .is_some_and(|v| !v.is_empty())
    }

    /// Validate, store in memory, and atomically persist `(env_name, raw_secret)`.
    pub fn set_key(&self, env_name: &str, raw_secret: &str) -> Result<(), PoolError> {
        validate_api_key_env_name(env_name).map_err(PoolError::InvalidConfig)?;
        let secret = raw_secret.trim();
        validate_secret_value(secret).map_err(PoolError::InvalidConfig)?;

        let path_opt = self.path.read().unwrap_or_else(|e| e.into_inner()).clone();
        let mut guard = self.keys.write().unwrap_or_else(|e| e.into_inner());
        let prev = guard.insert(env_name.to_string(), secret.to_string());
        if let Some(ref path) = path_opt
            && let Err(e) = persist_secret_map(path, &guard)
        {
            match prev {
                Some(old) => {
                    guard.insert(env_name.to_string(), old);
                }
                None => {
                    guard.remove(env_name);
                }
            }
            return Err(e);
        }
        Ok(())
    }

    /// Remove `env_name` from the vault and persist `secrets.toml` if modified.
    pub fn remove_key(&self, env_name: &str) -> Result<bool, PoolError> {
        let path_opt = self.path.read().unwrap_or_else(|e| e.into_inner()).clone();
        let mut guard = self.keys.write().unwrap_or_else(|e| e.into_inner());
        let Some(prev) = guard.remove(env_name) else {
            return Ok(false);
        };
        if let Some(ref path) = path_opt
            && let Err(e) = persist_secret_map(path, &guard)
        {
            guard.insert(env_name.to_string(), prev);
            return Err(e);
        }
        Ok(true)
    }
}

pub fn validate_secret_value(secret: &str) -> Result<(), String> {
    if secret.is_empty() {
        return Err("API Key 不能为空".into());
    }
    if secret.len() > 4096 {
        return Err("API Key 长度超出上限 (4096 bytes)".into());
    }
    if secret.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        return Err("API Key 不能包含换行或控制字符".into());
    }
    Ok(())
}

fn persist_secret_map(path: &Path, keys: &BTreeMap<String, String>) -> Result<(), PoolError> {
    let doc = SecretStoreDoc {
        schema_version: SECRET_STORE_SCHEMA_VERSION,
        keys: keys.clone(),
    };
    let encoded = toml::to_string_pretty(&doc)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(encoded.as_bytes())?;
    tmp.as_file().sync_all()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o600));
    }
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn secret_store_roundtrips_and_never_exposes_values_in_debug() {
        let tmp = TempDir::new().unwrap();
        let path = secrets_path_for_state_dir(tmp.path());
        let store = SecretStore::load_or_create(path.clone()).unwrap();
        assert!(store.is_persistent());

        let fake_val = format!("{}-{}", "unit", "alpha_98765");
        store.set_key("AXON_RELAY_TEST_API_KEY", &fake_val).unwrap();
        assert!(store.has_key("AXON_RELAY_TEST_API_KEY"));
        assert!(store.has_stored_key("AXON_RELAY_TEST_API_KEY"));
        assert_eq!(
            store.resolve("AXON_RELAY_TEST_API_KEY").as_deref(),
            Some(fake_val.as_str())
        );

        let dbg = format!("{store:?}");
        assert!(dbg.contains("AXON_RELAY_TEST_API_KEY"));
        assert!(!dbg.contains(&fake_val));

        let reloaded = SecretStore::empty();
        assert!(!reloaded.is_persistent());
        reloaded.bind_path_and_load(path).unwrap();
        assert!(reloaded.is_persistent());
        assert_eq!(
            reloaded.resolve("AXON_RELAY_TEST_API_KEY").as_deref(),
            Some(fake_val.as_str())
        );

        assert!(reloaded.remove_key("AXON_RELAY_TEST_API_KEY").unwrap());
        assert!(!reloaded.has_stored_key("AXON_RELAY_TEST_API_KEY"));
        assert!(!reloaded.remove_key("AXON_RELAY_TEST_API_KEY").unwrap());
    }

    #[test]
    fn secret_store_rejects_disallowed_env_names_and_control_chars() {
        let store = SecretStore::empty();
        assert!(store.set_key("AWS_SECRET_ACCESS_KEY", "abc").is_err());
        assert!(store.set_key("PATH", "abc").is_err());
        assert!(store.set_key("AXON_OK_API_KEY", "bad\nline").is_err());
        assert!(store.set_key("AXON_OK_API_KEY", "   ").is_err());
        assert!(store.set_key("AXON_OK_API_KEY", &"x".repeat(4097)).is_err());
    }
}
