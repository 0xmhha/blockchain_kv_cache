//! Integration tests for kv-cache
//!
//! These tests verify the full cache workflow including CacheDB, CacheGlobal, and CacheLocal.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use kv_cache::types::{DataBase, ReadAction, Transaction, WriteAction};
use kv_cache::{CacheDB, CacheGlobal, CacheLocal};

/// Mock database implementation for testing
#[derive(Debug, Clone)]
pub struct MockDB {
    data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
}

impl MockDB {
    pub fn new() -> Self {
        Self {
            data: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }
}

impl DataBase for MockDB {
    type Action<'a> = MockAction<'a>;
    type Transaction<'a> = MockTransaction<'a>;

    fn open(_open_config: &[u8]) -> Result<Self, String> {
        Ok(MockDB::new())
    }

    fn tx_begin<'a>(&'a self) -> Result<Self::Transaction<'a>, String> {
        Ok(MockTransaction::new(self.data.clone()))
    }
}

/// Mock action for read operations
pub struct MockAction<'a> {
    data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> ReadAction for MockAction<'a> {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        Ok(data.get(key).cloned())
    }

    fn range_begin_with(
        &mut self,
        prefix: &[u8],
        _start_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_between(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        end_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| {
                k.starts_with(prefix)
                    && start_key.map_or(true, |s| k.as_slice() >= s)
                    && end_key.map_or(true, |e| k.as_slice() <= e)
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_eq(
        &mut self,
        prefix: &[u8],
        key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && key.map_or(true, |target| k.as_slice() == target))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_ne(
        &mut self,
        prefix: &[u8],
        comp_target: &[u8],
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && k.as_slice() != comp_target)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_le(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && end_key.map_or(true, |e| k.as_slice() <= e))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_lt(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && end_key.map_or(true, |e| k.as_slice() < e))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_ge(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && start_key.map_or(true, |s| k.as_slice() >= s))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_gt(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && start_key.map_or(true, |s| k.as_slice() > s))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }
}

impl<'a> WriteAction for MockAction<'a> {
    fn put(&mut self, key: &[u8], val: &[u8]) -> Result<(), String> {
        let mut data = self.data.lock().map_err(|e| e.to_string())?;
        data.insert(key.to_vec(), val.to_vec());
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), String> {
        let mut data = self.data.lock().map_err(|e| e.to_string())?;
        data.remove(key);
        Ok(())
    }
}

/// Mock transaction for database operations
pub struct MockTransaction<'a> {
    data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
    pending: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    #[allow(dead_code)]
    committed: bool,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> MockTransaction<'a> {
    fn new(data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>) -> Self {
        Self {
            data,
            pending: BTreeMap::new(),
            committed: false,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<'a> ReadAction for MockTransaction<'a> {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        // Check pending first
        if let Some(val) = self.pending.get(key) {
            return Ok(val.clone());
        }
        // Then check committed data
        let data = self.data.lock().map_err(|e| e.to_string())?;
        Ok(data.get(key).cloned())
    }

    fn range_begin_with(
        &mut self,
        prefix: &[u8],
        _start_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_between(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        end_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| {
                k.starts_with(prefix)
                    && start_key.map_or(true, |s| k.as_slice() >= s)
                    && end_key.map_or(true, |e| k.as_slice() <= e)
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_eq(
        &mut self,
        prefix: &[u8],
        key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && key.map_or(true, |target| k.as_slice() == target))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_ne(
        &mut self,
        prefix: &[u8],
        comp_target: &[u8],
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && k.as_slice() != comp_target)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_le(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && end_key.map_or(true, |e| k.as_slice() <= e))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_lt(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && end_key.map_or(true, |e| k.as_slice() < e))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_ge(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && start_key.map_or(true, |s| k.as_slice() >= s))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn range_gt(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        _next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let data = self.data.lock().map_err(|e| e.to_string())?;
        let mut results: Vec<_> = data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && start_key.map_or(true, |s| k.as_slice() > s))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        if !is_asc {
            results.reverse();
        }
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }
}

impl<'a> WriteAction for MockTransaction<'a> {
    fn put(&mut self, key: &[u8], val: &[u8]) -> Result<(), String> {
        self.pending.insert(key.to_vec(), Some(val.to_vec()));
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), String> {
        self.pending.insert(key.to_vec(), None);
        Ok(())
    }
}

impl<'a> Transaction for MockTransaction<'a> {
    fn commit(mut self) -> Result<(), String> {
        let mut data = self.data.lock().map_err(|e| e.to_string())?;
        for (key, val) in std::mem::take(&mut self.pending) {
            match val {
                Some(v) => {
                    data.insert(key, v);
                }
                None => {
                    data.remove(&key);
                }
            }
        }
        self.committed = true;
        Ok(())
    }

    fn rollback(mut self) -> Result<(), String> {
        self.pending.clear();
        Ok(())
    }
}

// ============================================================================
// Integration Tests
// ============================================================================

/// Helper to create test cache infrastructure
fn create_test_cache() -> Arc<CacheGlobal<MockDB>> {
    let mock_db = Arc::new(MockDB::new());
    let cache_db = CacheDB::new(mock_db, 10);
    let cache_db_arc = Arc::new(Mutex::new(cache_db));
    Arc::new(CacheGlobal::new(cache_db_arc))
}

#[test]
fn test_cache_global_metrics_tracking() {
    let cache_global = create_test_cache();

    // Verify initial metrics
    let metrics = cache_global.metrics();
    assert_eq!(metrics.get_count(), 0);
    assert_eq!(metrics.set_count(), 0);
    assert_eq!(metrics.hits(), 0);
    assert_eq!(metrics.misses(), 0);
}

#[test]
fn test_cache_global_lru_tracking() {
    let cache_global = create_test_cache();

    // Verify initial LRU state
    assert!(!cache_global.needs_eviction());
    assert_eq!(cache_global.lru_tracked_count(), 0);

    // Create with custom capacity
    let mock_db = Arc::new(MockDB::new());
    let cache_db = CacheDB::new(mock_db, 10);
    let cache_db_arc = Arc::new(Mutex::new(cache_db));
    let cache_global_custom = CacheGlobal::new_with_capacity(cache_db_arc, 100);

    assert_eq!(cache_global_custom.lru().capacity(), 100);
}

#[test]
fn test_cache_local_creation() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global.clone());

    // Verify metrics are initialized
    let metrics = cache_local.metrics();
    assert_eq!(metrics.get_count(), 0);
    assert_eq!(metrics.set_count(), 0);
}

#[test]
fn test_cache_local_set_and_get() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global);

    // Set a value
    let key = b"test_key";
    let value = b"test_value";
    cache_local.set(key, value).unwrap();

    // Verify metrics
    assert_eq!(cache_local.metrics().set_count(), 1);

    // Get the value back (with include_pending_key = true)
    let result = cache_local.get(true, key).unwrap();
    assert_eq!(result, Some(value.to_vec()));

    // Verify get metrics
    assert_eq!(cache_local.metrics().get_count(), 1);
    assert_eq!(cache_local.metrics().hits(), 1);
}

#[test]
fn test_cache_local_delete() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global);

    // Set and delete
    let key = b"test_key";
    cache_local.set(key, b"value").unwrap();
    cache_local.delete(key).unwrap();

    // Verify delete metrics
    assert_eq!(cache_local.metrics().delete_count(), 1);

    // Value should be None after delete
    let result = cache_local.get(true, key).unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_cache_local_set_sub_sorted() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global);

    // Set sorted subset values
    let main_key = b"sorted_main";
    cache_local.set_sub_sorted(main_key, b"sub1", b"val1").unwrap();
    cache_local.set_sub_sorted(main_key, b"sub2", b"val2").unwrap();

    // Verify metrics
    assert_eq!(cache_local.metrics().set_count(), 2);

    // Get values back
    let result1 = cache_local.get_sub(true, main_key, b"sub1", true).unwrap();
    let result2 = cache_local.get_sub(true, main_key, b"sub2", true).unwrap();

    assert_eq!(result1, Some(b"val1".to_vec()));
    assert_eq!(result2, Some(b"val2".to_vec()));
}

#[test]
fn test_cache_local_set_sub_unsorted() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global);

    // Set unsorted subset values
    let main_key = b"unsorted_main";
    cache_local.set_sub_unsorted(main_key, b"sub1", b"val1").unwrap();
    cache_local.set_sub_unsorted(main_key, b"sub2", b"val2").unwrap();

    // Verify metrics
    assert_eq!(cache_local.metrics().set_count(), 2);

    // Get values back
    let result1 = cache_local.get_sub(true, main_key, b"sub1", false).unwrap();
    let result2 = cache_local.get_sub(true, main_key, b"sub2", false).unwrap();

    assert_eq!(result1, Some(b"val1".to_vec()));
    assert_eq!(result2, Some(b"val2".to_vec()));
}

#[test]
fn test_cache_local_miss_delegates_to_global() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global);

    // Try to get a non-existent key
    let result = cache_local.get(true, b"nonexistent").unwrap();
    assert_eq!(result, None);

    // Verify miss was recorded
    assert_eq!(cache_local.metrics().misses(), 1);
}

#[test]
fn test_lru_tracker_basic_operations() {
    use kv_cache::LruTracker;

    let tracker = LruTracker::new(3);

    // Record accesses
    tracker.record_access(b"key1");
    tracker.record_access(b"key2");
    tracker.record_access(b"key3");

    assert_eq!(tracker.len(), 3);
    assert!(!tracker.needs_eviction());

    // Add one more to exceed capacity
    tracker.record_access(b"key4");
    assert!(tracker.needs_eviction());

    // Get eviction candidates
    let candidates = tracker.get_keys_to_evict();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0], b"key1".to_vec()); // Oldest key
}

#[test]
fn test_lru_tracker_update_access() {
    use kv_cache::LruTracker;

    let tracker = LruTracker::new(2);

    // Record initial accesses
    tracker.record_access(b"key1");
    tracker.record_access(b"key2");
    tracker.record_access(b"key3");

    // Update key1 to be most recent
    tracker.record_access(b"key1");

    // key2 should now be the oldest
    let candidates = tracker.get_eviction_candidates(1);
    assert_eq!(candidates[0], b"key2".to_vec());
}

#[test]
fn test_metrics_snapshot() {
    use kv_cache::CacheMetrics;

    let metrics = CacheMetrics::new();

    // Record some operations
    metrics.record_get();
    metrics.record_get();
    metrics.record_hit();
    metrics.record_miss();
    metrics.record_set();

    // Take snapshot
    let snapshot = metrics.snapshot();

    assert_eq!(snapshot.get_count, 2);
    assert_eq!(snapshot.hits, 1);
    assert_eq!(snapshot.misses, 1);
    assert_eq!(snapshot.set_count, 1);

    // hit_rate is a percentage (50.0%)
    assert!((snapshot.hit_rate - 50.0).abs() < f64::EPSILON);
}

#[test]
fn test_cache_global_eviction() {
    let mock_db = Arc::new(MockDB::new());
    let cache_db = CacheDB::new(mock_db, 10);
    let cache_db_arc = Arc::new(Mutex::new(cache_db));
    let cache_global = CacheGlobal::new_with_capacity(cache_db_arc, 2);

    // Manually simulate LRU tracking
    let lru = cache_global.lru();
    lru.record_access(b"key1");
    lru.record_access(b"key2");
    lru.record_access(b"key3");

    // Should need eviction now
    assert!(cache_global.needs_eviction());

    // Evict LRU entries
    let evicted = cache_global.evict_lru();
    assert_eq!(evicted, 1); // Should evict 1 entry to get back to capacity
}

#[test]
fn test_cache_local_write_to_global() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global.clone());

    // Set values in local cache
    cache_local.set(b"key1", b"value1").unwrap();
    cache_local.set(b"key2", b"value2").unwrap();

    // Write to global cache
    cache_local.write().unwrap();

    // Create a new local cache and verify values are accessible via global
    // (through include_pending_key = true since they're in pending state)
    let cache_local2 = CacheLocal::new(cache_global);

    // Values should be in pending state of global cache
    let result1 = cache_local2.get(true, b"key1").unwrap();
    let result2 = cache_local2.get(true, b"key2").unwrap();

    assert_eq!(result1, Some(b"value1".to_vec()));
    assert_eq!(result2, Some(b"value2".to_vec()));
}

#[test]
fn test_cache_local_type_checking() {
    let cache_global = create_test_cache();
    let cache_local = CacheLocal::new(cache_global);

    // Set as scalar
    cache_local.set(b"scalar_key", b"value").unwrap();

    // Trying to set same key as sorted subset should fail
    let result = cache_local.set_sub_sorted(b"scalar_key", b"sub", b"val");
    assert!(result.is_err());
}

#[test]
fn test_metrics_operations_count() {
    use kv_cache::CacheMetrics;

    let metrics = CacheMetrics::new();

    // Test all operation types
    for _ in 0..5 {
        metrics.record_get();
    }
    for _ in 0..3 {
        metrics.record_set();
    }
    for _ in 0..2 {
        metrics.record_delete();
    }
    metrics.record_range();
    metrics.record_commit();
    metrics.record_rollback();

    assert_eq!(metrics.get_count(), 5);
    assert_eq!(metrics.set_count(), 3);
    assert_eq!(metrics.delete_count(), 2);
    assert_eq!(metrics.range_count(), 1);
    assert_eq!(metrics.commit_count(), 1);
    assert_eq!(metrics.rollback_count(), 1);
}

#[test]
fn test_metrics_reset() {
    use kv_cache::CacheMetrics;

    let metrics = CacheMetrics::new();

    metrics.record_hit();
    metrics.record_miss();
    metrics.record_get();
    metrics.record_set();

    assert!(metrics.hits() > 0);

    metrics.reset();

    assert_eq!(metrics.hits(), 0);
    assert_eq!(metrics.misses(), 0);
    assert_eq!(metrics.get_count(), 0);
    assert_eq!(metrics.set_count(), 0);
}
