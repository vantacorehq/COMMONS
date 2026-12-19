//! Embedded ordered key-value store backed by the COMMONS durable journal.
//!
//! Each mutation is appended and synchronized before the in-memory index is
//! changed. Reopening the store rebuilds the index by replaying its journal.

use commons_core::{DurableJournal, DurableJournalError, NewEvent, Topic};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

const PUT_TOPIC: &str = "kv.put";
const DELETE_TOPIC: &str = "kv.delete";

/// Key-value engine errors.
#[derive(Debug, Error)]
pub enum KvError {
    #[error("journal error: {0}")]
    Journal(#[from] DurableJournalError),
    #[error("key must contain 1 to 1024 bytes and no ASCII control characters")]
    InvalidKey,
    #[error("malformed key-value journal event at sequence {0}")]
    MalformedEvent(u64),
}

/// Embedded key-value database with a sorted in-memory index and file-backed WAL.
pub struct KvStore {
    journal: DurableJournal,
    index: BTreeMap<String, Value>,
}

impl KvStore {
    /// Open or create a database and rebuild its index from the journal.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, KvError> {
        let journal = DurableJournal::open(path)?;
        let mut index = BTreeMap::new();

        for event in journal.iter() {
            match event.topic.as_str() {
                PUT_TOPIC => {
                    let key = event
                        .payload
                        .get("key")
                        .and_then(Value::as_str)
                        .ok_or(KvError::MalformedEvent(event.sequence))?;
                    let value = event
                        .payload
                        .get("value")
                        .cloned()
                        .ok_or(KvError::MalformedEvent(event.sequence))?;
                    validate_key(key)?;
                    index.insert(key.to_owned(), value);
                }
                DELETE_TOPIC => {
                    let key = event
                        .payload
                        .get("key")
                        .and_then(Value::as_str)
                        .ok_or(KvError::MalformedEvent(event.sequence))?;
                    validate_key(key)?;
                    index.remove(key);
                }
                _ => {}
            }
        }

        Ok(Self { journal, index })
    }

    /// Insert or replace a value. Returns the journal sequence of the mutation.
    pub fn put(&mut self, key: impl Into<String>, value: Value) -> Result<u64, KvError> {
        let key = key.into();
        validate_key(&key)?;
        let sequence = self.next_sequence();
        let event = NewEvent::new(
            format!("commons-kv-{sequence}"),
            now_ms(),
            Topic::new(PUT_TOPIC).expect("static topic is valid"),
            json!({"key": key, "value": value}),
        );
        let persisted = self.journal.append(event)?.sequence;
        self.index.insert(key, value);
        Ok(persisted)
    }

    /// Remove a key. Returns false without writing a tombstone when absent.
    pub fn delete(&mut self, key: &str) -> Result<bool, KvError> {
        validate_key(key)?;
        if !self.index.contains_key(key) {
            return Ok(false);
        }

        let sequence = self.next_sequence();
        let event = NewEvent::new(
            format!("commons-kv-{sequence}"),
            now_ms(),
            Topic::new(DELETE_TOPIC).expect("static topic is valid"),
            json!({"key": key}),
        );
        self.journal.append(event)?;
        self.index.remove(key);
        Ok(true)
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        self.index.get(key)
    }

    /// Return matching entries in lexicographic key order.
    pub fn scan_prefix(&self, prefix: &str) -> Vec<(String, Value)> {
        self.index
            .range(prefix.to_owned()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    fn next_sequence(&self) -> u64 {
        self.journal.len() as u64 + 1
    }
}

fn validate_key(key: &str) -> Result<(), KvError> {
    if key.is_empty() || key.len() > 1024 || key.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(KvError::InvalidKey);
    }
    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    fn path() -> std::path::PathBuf {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("commons-kv-{}-{id}.wal", std::process::id()))
    }

    #[test]
    fn persists_and_recovers_values() {
        let path = path();
        {
            let mut store = KvStore::open(&path).unwrap();
            store.put("users/42", json!({"name": "Ada"})).unwrap();
            store.put("users/43", json!({"name": "Lin"})).unwrap();
            store
                .put("users/42", json!({"name": "Ada Lovelace"}))
                .unwrap();
        }

        let store = KvStore::open(&path).unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store.get("users/42").unwrap()["name"], "Ada Lovelace");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn deletion_survives_recovery() {
        let path = path();
        {
            let mut store = KvStore::open(&path).unwrap();
            store.put("cache/item", json!(7)).unwrap();
            assert!(store.delete("cache/item").unwrap());
            assert!(!store.delete("cache/item").unwrap());
        }

        let store = KvStore::open(&path).unwrap();
        assert!(store.get("cache/item").is_none());
        assert!(store.is_empty());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn prefix_scan_is_sorted_and_bounded() {
        let path = path();
        let mut store = KvStore::open(&path).unwrap();
        store.put("acct/20", json!(20)).unwrap();
        store.put("acct/10", json!(10)).unwrap();
        store.put("account/1", json!(1)).unwrap();

        let keys: Vec<_> = store
            .scan_prefix("acct/")
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert_eq!(keys, vec!["acct/10", "acct/20"]);
        drop(store);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_invalid_keys_without_mutating_store() {
        let path = path();
        let mut store = KvStore::open(&path).unwrap();
        assert!(matches!(store.put("", json!(1)), Err(KvError::InvalidKey)));
        assert!(matches!(
            store.put("bad\nkey", json!(1)),
            Err(KvError::InvalidKey)
        ));
        assert!(store.is_empty());
        drop(store);
        fs::remove_file(path).unwrap();
    }
}
