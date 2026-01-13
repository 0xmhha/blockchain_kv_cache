use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// LRU (Least Recently Used) eviction policy for cache entries.
///
/// This module provides a simple LRU tracking mechanism that can be integrated
/// with the cache to evict entries when the cache exceeds its capacity.
///
/// The implementation uses a combination of:
/// - A counter-based access timestamp for tracking recency
/// - A mutex-protected map for thread-safe access tracking
#[derive(Debug)]
pub struct LruTracker {
    /// Counter that increments on each access, providing ordering
    access_counter: AtomicU64,
    /// Maps keys to their last access timestamp
    access_times: Mutex<HashMap<Vec<u8>, u64>>,
    /// Maximum number of entries to track
    capacity: usize,
}

impl LruTracker {
    /// Creates a new LRU tracker with the specified capacity.
    ///
    /// When the number of tracked entries exceeds capacity, the tracker
    /// can provide a list of least recently used keys for eviction.
    pub fn new(capacity: usize) -> Self {
        Self {
            access_counter: AtomicU64::new(0),
            access_times: Mutex::new(HashMap::with_capacity(capacity)),
            capacity,
        }
    }

    /// Records an access to the specified key.
    ///
    /// This should be called whenever a key is read or written to update
    /// its recency.
    pub fn record_access(&self, key: &[u8]) {
        let timestamp = self.access_counter.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut access_times) = self.access_times.lock() {
            access_times.insert(key.to_vec(), timestamp);
        }
    }

    /// Removes tracking for a key.
    ///
    /// Should be called when a key is explicitly deleted from the cache.
    pub fn remove(&self, key: &[u8]) {
        if let Ok(mut access_times) = self.access_times.lock() {
            access_times.remove(key);
        }
    }

    /// Returns the current number of tracked entries.
    pub fn len(&self) -> usize {
        self.access_times
            .lock()
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// Returns true if no entries are being tracked.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the capacity of the tracker.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Checks if eviction is needed.
    pub fn needs_eviction(&self) -> bool {
        self.len() > self.capacity
    }

    /// Returns keys that should be evicted based on LRU policy.
    ///
    /// Returns up to `count` keys that are least recently used.
    pub fn get_eviction_candidates(&self, count: usize) -> Vec<Vec<u8>> {
        let access_times = match self.access_times.lock() {
            Ok(guard) => guard,
            Err(_) => return vec![],
        };

        if access_times.len() <= self.capacity {
            return vec![];
        }

        // Collect all entries with their access times
        let mut entries: Vec<(Vec<u8>, u64)> = access_times
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect();

        // Sort by access time (oldest first)
        entries.sort_by_key(|(_, timestamp)| *timestamp);

        // Return the least recently used keys
        entries
            .into_iter()
            .take(count)
            .map(|(key, _)| key)
            .collect()
    }

    /// Returns keys to evict to bring cache under capacity.
    ///
    /// Returns enough keys to evict to bring the tracked count
    /// back to the capacity limit.
    pub fn get_keys_to_evict(&self) -> Vec<Vec<u8>> {
        let current_len = self.len();
        if current_len <= self.capacity {
            return vec![];
        }

        let eviction_count = current_len - self.capacity;
        self.get_eviction_candidates(eviction_count)
    }

    /// Clears all tracked entries.
    pub fn clear(&self) {
        if let Ok(mut access_times) = self.access_times.lock() {
            access_times.clear();
        }
    }

    /// Resets the access counter.
    ///
    /// This can be called periodically to prevent counter overflow,
    /// though with u64 this is unlikely in practice.
    pub fn reset_counter(&self) {
        self.access_counter.store(0, Ordering::Relaxed);
    }
}

impl Default for LruTracker {
    fn default() -> Self {
        Self::new(10000) // Default capacity of 10,000 entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lru_tracker_new() {
        let tracker = LruTracker::new(100);
        assert_eq!(tracker.capacity(), 100);
        assert!(tracker.is_empty());
    }

    #[test]
    fn test_lru_tracker_default() {
        let tracker = LruTracker::default();
        assert_eq!(tracker.capacity(), 10000);
    }

    #[test]
    fn test_lru_record_access() {
        let tracker = LruTracker::new(10);

        tracker.record_access(b"key1");
        tracker.record_access(b"key2");
        tracker.record_access(b"key3");

        assert_eq!(tracker.len(), 3);
    }

    #[test]
    fn test_lru_remove() {
        let tracker = LruTracker::new(10);

        tracker.record_access(b"key1");
        tracker.record_access(b"key2");
        assert_eq!(tracker.len(), 2);

        tracker.remove(b"key1");
        assert_eq!(tracker.len(), 1);
    }

    #[test]
    fn test_lru_needs_eviction() {
        let tracker = LruTracker::new(2);

        tracker.record_access(b"key1");
        tracker.record_access(b"key2");
        assert!(!tracker.needs_eviction());

        tracker.record_access(b"key3");
        assert!(tracker.needs_eviction());
    }

    #[test]
    fn test_lru_eviction_candidates() {
        let tracker = LruTracker::new(2);

        // Add keys in order: key1, key2, key3
        tracker.record_access(b"key1");
        tracker.record_access(b"key2");
        tracker.record_access(b"key3");

        // key1 should be the oldest, so it should be evicted first
        let candidates = tracker.get_eviction_candidates(1);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0], b"key1".to_vec());
    }

    #[test]
    fn test_lru_get_keys_to_evict() {
        let tracker = LruTracker::new(2);

        tracker.record_access(b"key1");
        tracker.record_access(b"key2");
        tracker.record_access(b"key3");
        tracker.record_access(b"key4");

        // Should suggest evicting 2 keys to get back to capacity of 2
        let to_evict = tracker.get_keys_to_evict();
        assert_eq!(to_evict.len(), 2);
        // Should be the oldest keys (key1 and key2)
        assert!(to_evict.contains(&b"key1".to_vec()));
        assert!(to_evict.contains(&b"key2".to_vec()));
    }

    #[test]
    fn test_lru_update_access() {
        let tracker = LruTracker::new(2);

        // Initial access order: key1, key2, key3
        tracker.record_access(b"key1");
        tracker.record_access(b"key2");
        tracker.record_access(b"key3");

        // Now access key1 again, making it the most recent
        tracker.record_access(b"key1");

        // key2 should now be the oldest
        let candidates = tracker.get_eviction_candidates(1);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0], b"key2".to_vec());
    }

    #[test]
    fn test_lru_clear() {
        let tracker = LruTracker::new(10);

        tracker.record_access(b"key1");
        tracker.record_access(b"key2");
        assert_eq!(tracker.len(), 2);

        tracker.clear();
        assert!(tracker.is_empty());
    }

    #[test]
    fn test_lru_no_eviction_under_capacity() {
        let tracker = LruTracker::new(10);

        tracker.record_access(b"key1");
        tracker.record_access(b"key2");

        let to_evict = tracker.get_keys_to_evict();
        assert!(to_evict.is_empty());
    }
}
