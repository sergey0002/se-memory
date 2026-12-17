//! Optional embedded KV store (task 23, spec §6.1/§6.2/§14).
//!
//! The `KvStore` trait follows spec §6.1 (`get`/`put` plus minimal
//! delete/contains/scan/clear operations). The backend is selected at runtime
//! from `kv.backend`; only the benchmarked `redb` backend is linked (under the
//! `kv` cargo feature). See `.doc/state/kv-vectorizer.md` for the benchmark
//! numbers and selection rationale.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use crate::config::AppConfig;

const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("se_memory_kv");

/// Errors returned by the KV layer. No variant stores values or secrets.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KvError {
    #[error("kv configuration error: {0}")]
    InvalidConfig(String),
    #[error("kv backend error: {0}")]
    Backend(String),
    #[error("kv background task failed: {0}")]
    Task(String),
}

/// Minimal asynchronous key-value interface (spec §6.1). Keys and values are
/// arbitrary byte strings, isolated by namespace.
#[async_trait]
pub trait KvStore: Send + Sync {
    async fn get(&self, ns: &str, key: &[u8]) -> Result<Option<Vec<u8>>, KvError>;
    async fn put(&self, ns: &str, key: &[u8], val: &[u8]) -> Result<(), KvError>;
    async fn delete(&self, ns: &str, key: &[u8]) -> Result<bool, KvError>;
    async fn contains(&self, ns: &str, key: &[u8]) -> Result<bool, KvError>;
    /// Return all `(key, value)` pairs of `ns` whose key starts with `prefix`,
    /// ordered lexicographically by key.
    async fn scan(&self, ns: &str, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError>;
    /// Remove every key in `ns`; returns the number of removed entries.
    async fn clear(&self, ns: &str) -> Result<usize, KvError>;
}

/// Maximum namespace byte length (kept bounded and checked; never truncated).
pub const MAX_NAMESPACE_BYTES: usize = 255;

/// Key encoding: `[u32 BE namespace length][namespace bytes][key bytes]`.
/// This keeps namespaces isolated and makes prefix scans a contiguous range.
fn encode_key(ns: &str, key: &[u8]) -> Result<Vec<u8>, KvError> {
    if ns.is_empty() {
        return Err(KvError::InvalidConfig(
            "kv namespace must not be empty".to_string(),
        ));
    }
    if ns.len() > MAX_NAMESPACE_BYTES {
        return Err(KvError::InvalidConfig(format!(
            "kv namespace is too long: {} bytes (max {MAX_NAMESPACE_BYTES})",
            ns.len()
        )));
    }
    let ns_len = u32::try_from(ns.len())
        .map_err(|_| KvError::InvalidConfig("kv namespace length overflow".to_string()))?;
    let mut out = Vec::with_capacity(4 + ns.len() + key.len());
    out.extend_from_slice(&ns_len.to_be_bytes());
    out.extend_from_slice(ns.as_bytes());
    out.extend_from_slice(key);
    Ok(out)
}

fn encode_ns_prefix(ns: &str, prefix: &[u8]) -> Result<Vec<u8>, KvError> {
    encode_key(ns, prefix)
}

/// Embedded redb backend: pure Rust, ACID, single file.
#[derive(Clone)]
pub struct RedbKvStore {
    db: Arc<Database>,
}

impl std::fmt::Debug for RedbKvStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedbKvStore").finish_non_exhaustive()
    }
}

impl RedbKvStore {
    /// Open (or create) a single-file redb database. Parent directories are
    /// created automatically.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, KvError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|error| KvError::Backend(format!("create kv directory: {error}")))?;
        }
        let db = Database::create(path)
            .map_err(|error| KvError::Backend(format!("open redb database: {error}")))?;
        // Ensure the table exists even for a freshly created/empty database.
        let write = db
            .begin_write()
            .map_err(|error| KvError::Backend(error.to_string()))?;
        {
            write
                .open_table(TABLE)
                .map_err(|error| KvError::Backend(error.to_string()))?;
        }
        write
            .commit()
            .map_err(|error| KvError::Backend(error.to_string()))?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Open the backend selected by `kv.backend` from the application config.
    pub fn open_configured(config: &AppConfig) -> Result<Self, KvError> {
        match config.kv.backend.trim() {
            "redb" => {
                if config.kv.path.trim().is_empty() {
                    return Err(KvError::InvalidConfig(
                        "kv.path must not be empty".to_string(),
                    ));
                }
                Self::open(&config.kv.path)
            }
            other => Err(KvError::InvalidConfig(format!(
                "unsupported kv.backend \"{other}\" (expected redb)"
            ))),
        }
    }

    fn run_blocking<T, F>(&self, op: F) -> impl std::future::Future<Output = Result<T, KvError>>
    where
        T: Send + 'static,
        F: FnOnce(&Database) -> Result<T, KvError> + Send + 'static,
    {
        let db = Arc::clone(&self.db);
        async move {
            tokio::task::spawn_blocking(move || op(&db))
                .await
                .map_err(|error| KvError::Task(error.to_string()))?
        }
    }
}

#[async_trait]
impl KvStore for RedbKvStore {
    async fn get(&self, ns: &str, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        let encoded = encode_key(ns, key)?;
        self.run_blocking(move |db| {
            let txn = db
                .begin_read()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            let table = txn
                .open_table(TABLE)
                .map_err(|error| KvError::Backend(error.to_string()))?;
            let value = table
                .get(&encoded[..])
                .map_err(|error| KvError::Backend(error.to_string()))?
                .map(|guard| guard.value().to_vec());
            Ok(value)
        })
        .await
    }

    async fn put(&self, ns: &str, key: &[u8], val: &[u8]) -> Result<(), KvError> {
        let encoded = encode_key(ns, key)?;
        let val = val.to_vec();
        self.run_blocking(move |db| {
            let txn = db
                .begin_write()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            {
                let mut table = txn
                    .open_table(TABLE)
                    .map_err(|error| KvError::Backend(error.to_string()))?;
                table
                    .insert(&encoded[..], &val[..])
                    .map_err(|error| KvError::Backend(error.to_string()))?;
            }
            txn.commit()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            Ok(())
        })
        .await
    }

    async fn delete(&self, ns: &str, key: &[u8]) -> Result<bool, KvError> {
        let encoded = encode_key(ns, key)?;
        self.run_blocking(move |db| {
            let txn = db
                .begin_write()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            let existed = {
                let mut table = txn
                    .open_table(TABLE)
                    .map_err(|error| KvError::Backend(error.to_string()))?;
                let removed = table
                    .remove(&encoded[..])
                    .map_err(|error| KvError::Backend(error.to_string()))?;
                removed.is_some()
            };
            txn.commit()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            Ok(existed)
        })
        .await
    }

    async fn contains(&self, ns: &str, key: &[u8]) -> Result<bool, KvError> {
        Ok(self.get(ns, key).await?.is_some())
    }

    async fn scan(&self, ns: &str, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        let encoded_prefix = encode_ns_prefix(ns, prefix)?;
        let ns_len = 4 + ns.len();
        self.run_blocking(move |db| {
            let txn = db
                .begin_read()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            let table = txn
                .open_table(TABLE)
                .map_err(|error| KvError::Backend(error.to_string()))?;
            let mut entries = Vec::new();
            if encoded_prefix.len() < ns_len {
                return Ok(entries);
            }
            let iter = table
                .range(encoded_prefix.as_slice()..)
                .map_err(|error| KvError::Backend(error.to_string()))?;
            for item in iter {
                let (key_guard, value_guard) =
                    item.map_err(|error| KvError::Backend(error.to_string()))?;
                let encoded_key = key_guard.value();
                if !encoded_key.starts_with(&encoded_prefix) {
                    break;
                }
                entries.push((encoded_key[ns_len..].to_vec(), value_guard.value().to_vec()));
            }
            Ok(entries)
        })
        .await
    }

    async fn clear(&self, ns: &str) -> Result<usize, KvError> {
        let ns_prefix = encode_ns_prefix(ns, &[])?;
        let ns_len = 4 + ns.len();
        self.run_blocking(move |db| {
            let txn = db
                .begin_write()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            let mut keys: Vec<Vec<u8>> = Vec::new();
            {
                let table = txn
                    .open_table(TABLE)
                    .map_err(|error| KvError::Backend(error.to_string()))?;
                if ns_prefix.len() >= ns_len {
                    let iter = table
                        .range(ns_prefix.as_slice()..)
                        .map_err(|error| KvError::Backend(error.to_string()))?;
                    for item in iter {
                        let (key_guard, _value_guard) =
                            item.map_err(|error| KvError::Backend(error.to_string()))?;
                        let encoded_key = key_guard.value();
                        if !encoded_key.starts_with(&ns_prefix) {
                            break;
                        }
                        keys.push(encoded_key.to_vec());
                    }
                }
            }
            let mut removed = 0usize;
            {
                let mut table = txn
                    .open_table(TABLE)
                    .map_err(|error| KvError::Backend(error.to_string()))?;
                for key in keys {
                    if table
                        .remove(&key[..])
                        .map_err(|error| KvError::Backend(error.to_string()))?
                        .is_some()
                    {
                        removed += 1;
                    }
                }
            }
            txn.commit()
                .map_err(|error| KvError::Backend(error.to_string()))?;
            Ok(removed)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn temp_path(label: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("se-memory-kv-{label}-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("kv.redb")
    }

    #[test]
    fn key_encoding_keeps_namespaces_separate_and_prefix_scan_correct() {
        assert_ne!(
            encode_key("a", b"bc").unwrap(),
            encode_key("ab", b"c").unwrap()
        );
        let prefix = encode_ns_prefix("ns", b"pre").unwrap();
        assert!(encode_key("ns", b"prefix").unwrap().starts_with(&prefix));
        assert!(!encode_key("ns", b"other").unwrap().starts_with(&prefix));
        assert!(matches!(
            encode_key("", b"k"),
            Err(KvError::InvalidConfig(_))
        ));
        let too_long = "x".repeat(MAX_NAMESPACE_BYTES + 1);
        assert!(matches!(
            encode_key(&too_long, b"k"),
            Err(KvError::InvalidConfig(_))
        ));
        let max_len = "x".repeat(MAX_NAMESPACE_BYTES);
        assert!(encode_key(&max_len, b"k").is_ok());
    }

    #[test]
    fn open_configured_rejects_unsupported_backend_and_accepts_redb() {
        let mut cfg = AppConfig::default();
        cfg.kv.backend = "sled".to_string();
        assert!(matches!(
            RedbKvStore::open_configured(&cfg),
            Err(KvError::InvalidConfig(_))
        ));
        let path = temp_path("cfg");
        cfg.kv.backend = "redb".to_string();
        cfg.kv.path = path.to_string_lossy().into_owned();
        assert!(RedbKvStore::open_configured(&cfg).is_ok());
        let parent = path.parent().unwrap().to_path_buf();
        drop(path);
        let _ = std::fs::remove_dir_all(parent);
    }

    #[tokio::test]
    async fn redb_basic_operations_and_scan_order() {
        let path = temp_path("basic");
        let store = RedbKvStore::open(&path).unwrap();
        assert_eq!(store.get("ns", b"missing").await.unwrap(), None);
        assert!(!store.contains("ns", b"missing").await.unwrap());
        store.put("ns", b"a", b"1").await.unwrap();
        store.put("ns", b"b", b"2").await.unwrap();
        store.put("ns", b"ba", b"3").await.unwrap();
        store.put("other", b"a", b"x").await.unwrap();
        assert_eq!(store.get("ns", b"a").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(store.get("other", b"a").await.unwrap(), Some(b"x".to_vec()));
        assert!(store.contains("ns", b"b").await.unwrap());
        let scanned = store.scan("ns", b"b").await.unwrap();
        assert_eq!(
            scanned,
            vec![
                (b"b".to_vec(), b"2".to_vec()),
                (b"ba".to_vec(), b"3".to_vec())
            ]
        );
        assert!(store.delete("ns", b"a").await.unwrap());
        assert!(!store.delete("ns", b"a").await.unwrap());
        assert_eq!(store.clear("ns").await.unwrap(), 2);
        assert!(store.scan("ns", b"").await.unwrap().is_empty());
        assert_eq!(store.get("other", b"a").await.unwrap(), Some(b"x".to_vec()));
        let parent = path.parent().unwrap().to_path_buf();
        drop(store);
        let _ = std::fs::remove_dir_all(parent);
    }

    #[tokio::test]
    async fn redb_second_open_is_rejected_and_cloned_store_allows_concurrent_access() {
        let path = temp_path("double-open");
        let store = RedbKvStore::open(&path).unwrap();
        // redb default ExclusiveWriter mode rejects a second writable open of
        // the same file while the first store is alive.
        let err = RedbKvStore::open(&path);
        assert!(err.is_err(), "second writable open must fail: {err:?}");
        store.put("ns", b"before", b"ok").await.unwrap();

        // Cloned handles share the same Database and can be used concurrently.
        let a = store.clone();
        let b = store.clone();
        let t1 = tokio::spawn(async move {
            for i in 0..20u8 {
                a.put("concurrent", &[b'a', i], &[i]).await.unwrap();
            }
        });
        let t2 = tokio::spawn(async move {
            for i in 0..20u8 {
                b.put("concurrent", &[b'b', i], &[i + 100]).await.unwrap();
            }
        });
        t1.await.unwrap();
        t2.await.unwrap();
        let entries = store.scan("concurrent", b"").await.unwrap();
        assert_eq!(entries.len(), 40);
        assert_eq!(
            store.get("ns", b"before").await.unwrap(),
            Some(b"ok".to_vec())
        );
        let parent = path.parent().unwrap().to_path_buf();
        drop(store);
        let reopened = RedbKvStore::open(&path).unwrap();
        assert_eq!(reopened.scan("concurrent", b"").await.unwrap().len(), 40);
        assert_eq!(reopened.scan("concurrent", b"a").await.unwrap().len(), 20);
        drop(reopened);
        let _ = std::fs::remove_dir_all(parent);
    }
}
