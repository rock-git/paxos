//! Storage abstraction for Acceptor state persistence.

use crate::{ProposalNumber, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Storage trait for persisting Acceptor state
///
/// This trait abstracts the storage layer, allowing for different
/// implementations (in-memory, disk, distributed, etc.)
pub trait Storage: Send + Sync {
    /// Load the highest promised proposal number for this acceptor
    fn load_promised(&self) -> Option<ProposalNumber>;

    /// Save a promised proposal number
    fn save_promised(&self, n: ProposalNumber);

    /// Load the accepted value (proposal number and value)
    fn load_accepted(&self) -> Option<(ProposalNumber, Value)>;

    /// Save an accepted proposal
    fn save_accepted(&self, n: ProposalNumber, value: Value);
}

/// In-memory storage implementation using a mutex-protected HashMap
#[derive(Debug, Clone)]
pub struct InMemoryStorage {
    state: Arc<Mutex<HashMap<String, StorageEntry>>>,
}

#[derive(Debug, Clone)]
enum StorageEntry {
    Promised(ProposalNumber),
    Accepted(ProposalNumber, Value),
}

impl InMemoryStorage {
    /// Create a new in-memory storage instance
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl Storage for InMemoryStorage {
    fn load_promised(&self) -> Option<ProposalNumber> {
        let state = self.state.lock().unwrap();
        state.get("promised").and_then(|entry| match entry {
            StorageEntry::Promised(n) => Some(*n),
            StorageEntry::Accepted(n, _) => Some(*n),
        })
    }

    fn save_promised(&self, n: ProposalNumber) {
        let mut state = self.state.lock().unwrap();
        state.insert("promised".to_string(), StorageEntry::Promised(n));
    }

    fn load_accepted(&self) -> Option<(ProposalNumber, Value)> {
        let state = self.state.lock().unwrap();
        state.get("accepted").and_then(|entry| match entry {
            StorageEntry::Accepted(n, v) => Some((*n, v.clone())),
            _ => None,
        })
    }

    fn save_accepted(&self, n: ProposalNumber, value: Value) {
        let mut state = self.state.lock().unwrap();
        // Also update promised to ensure consistency
        state.insert("promised".to_string(), StorageEntry::Accepted(n, value.clone()));
        state.insert("accepted".to_string(), StorageEntry::Accepted(n, value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_in_memory_storage_basic() {
        let storage = InMemoryStorage::new();

        // Initially empty
        assert_eq!(storage.load_promised(), None);
        assert_eq!(storage.load_accepted(), None);

        // Save promised
        let n1 = ProposalNumber::new(1, 1);
        storage.save_promised(n1);
        assert_eq!(storage.load_promised(), Some(n1));
        assert_eq!(storage.load_accepted(), None);

        // Save accepted
        let n2 = ProposalNumber::new(2, 1);
        let value = "test_value".to_string();
        storage.save_accepted(n2, value.clone());
        assert_eq!(storage.load_promised(), Some(n2)); // promised is updated too
        assert_eq!(storage.load_accepted(), Some((n2, value)));
    }

    #[test]
    fn test_storage_concurrent_access() {
        use std::thread;

        let storage = InMemoryStorage::new();
        let mut handles = vec![];

        // Spawn multiple threads writing to storage
        for i in 0..10 {
            let storage_clone = storage.clone();
            let handle = thread::spawn(move || {
                let n = ProposalNumber::new(i as u64, 1);
                storage_clone.save_promised(n);
                storage_clone.save_accepted(n, format!("value_{}", i));
            });
            handles.push(handle);
        }

        // Wait for all threads
        for handle in handles {
            handle.join().unwrap();
        }

        // Storage should have some final value (last writer wins)
        assert!(storage.load_promised().is_some());
        assert!(storage.load_accepted().is_some());
    }
}
