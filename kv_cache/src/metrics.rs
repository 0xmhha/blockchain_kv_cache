use std::sync::atomic::{AtomicU64, Ordering};

/// Metrics collector for cache operations.
///
/// Tracks cache hits, misses, and various operation counts for monitoring
/// and performance analysis purposes.
#[derive(Debug, Default)]
pub struct CacheMetrics {
    /// Number of cache hits (value found in memory cache)
    cache_hits: AtomicU64,
    /// Number of cache misses (value not in cache, required DB lookup)
    cache_misses: AtomicU64,
    /// Number of get operations
    get_operations: AtomicU64,
    /// Number of set operations
    set_operations: AtomicU64,
    /// Number of delete operations
    delete_operations: AtomicU64,
    /// Number of range query operations
    range_operations: AtomicU64,
    /// Number of committed transactions
    commits: AtomicU64,
    /// Number of rolled back transactions
    rollbacks: AtomicU64,
}

impl CacheMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a cache hit
    pub fn record_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a cache miss
    pub fn record_miss(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a get operation
    pub fn record_get(&self) {
        self.get_operations.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a set operation
    pub fn record_set(&self) {
        self.set_operations.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a delete operation
    pub fn record_delete(&self) {
        self.delete_operations.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a range query operation
    pub fn record_range(&self) {
        self.range_operations.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a transaction commit
    pub fn record_commit(&self) {
        self.commits.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a transaction rollback
    pub fn record_rollback(&self) {
        self.rollbacks.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns the cache hit count
    pub fn hits(&self) -> u64 {
        self.cache_hits.load(Ordering::Relaxed)
    }

    /// Returns the cache miss count
    pub fn misses(&self) -> u64 {
        self.cache_misses.load(Ordering::Relaxed)
    }

    /// Returns the cache hit rate as a percentage (0.0 to 100.0)
    pub fn hit_rate(&self) -> f64 {
        let hits = self.hits();
        let misses = self.misses();
        let total = hits + misses;
        if total == 0 {
            0.0
        } else {
            (hits as f64 / total as f64) * 100.0
        }
    }

    /// Returns the number of get operations
    pub fn get_count(&self) -> u64 {
        self.get_operations.load(Ordering::Relaxed)
    }

    /// Returns the number of set operations
    pub fn set_count(&self) -> u64 {
        self.set_operations.load(Ordering::Relaxed)
    }

    /// Returns the number of delete operations
    pub fn delete_count(&self) -> u64 {
        self.delete_operations.load(Ordering::Relaxed)
    }

    /// Returns the number of range operations
    pub fn range_count(&self) -> u64 {
        self.range_operations.load(Ordering::Relaxed)
    }

    /// Returns the number of commits
    pub fn commit_count(&self) -> u64 {
        self.commits.load(Ordering::Relaxed)
    }

    /// Returns the number of rollbacks
    pub fn rollback_count(&self) -> u64 {
        self.rollbacks.load(Ordering::Relaxed)
    }

    /// Resets all metrics to zero
    pub fn reset(&self) {
        self.cache_hits.store(0, Ordering::Relaxed);
        self.cache_misses.store(0, Ordering::Relaxed);
        self.get_operations.store(0, Ordering::Relaxed);
        self.set_operations.store(0, Ordering::Relaxed);
        self.delete_operations.store(0, Ordering::Relaxed);
        self.range_operations.store(0, Ordering::Relaxed);
        self.commits.store(0, Ordering::Relaxed);
        self.rollbacks.store(0, Ordering::Relaxed);
    }

    /// Returns a snapshot of all metrics
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            hits: self.hits(),
            misses: self.misses(),
            hit_rate: self.hit_rate(),
            get_count: self.get_count(),
            set_count: self.set_count(),
            delete_count: self.delete_count(),
            range_count: self.range_count(),
            commit_count: self.commit_count(),
            rollback_count: self.rollback_count(),
        }
    }
}

/// A point-in-time snapshot of cache metrics
#[derive(Debug, Clone)]
pub struct MetricsSnapshot {
    pub hits: u64,
    pub misses: u64,
    pub hit_rate: f64,
    pub get_count: u64,
    pub set_count: u64,
    pub delete_count: u64,
    pub range_count: u64,
    pub commit_count: u64,
    pub rollback_count: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_basic() {
        let metrics = CacheMetrics::new();

        metrics.record_hit();
        metrics.record_hit();
        metrics.record_miss();

        assert_eq!(metrics.hits(), 2);
        assert_eq!(metrics.misses(), 1);
        assert!((metrics.hit_rate() - 66.666).abs() < 0.01);
    }

    #[test]
    fn test_metrics_reset() {
        let metrics = CacheMetrics::new();

        metrics.record_hit();
        metrics.record_set();
        metrics.record_commit();

        assert_eq!(metrics.hits(), 1);
        assert_eq!(metrics.set_count(), 1);
        assert_eq!(metrics.commit_count(), 1);

        metrics.reset();

        assert_eq!(metrics.hits(), 0);
        assert_eq!(metrics.set_count(), 0);
        assert_eq!(metrics.commit_count(), 0);
    }

    #[test]
    fn test_metrics_snapshot() {
        let metrics = CacheMetrics::new();

        metrics.record_hit();
        metrics.record_miss();
        metrics.record_get();
        metrics.record_set();

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.hits, 1);
        assert_eq!(snapshot.misses, 1);
        assert_eq!(snapshot.hit_rate, 50.0);
        assert_eq!(snapshot.get_count, 1);
        assert_eq!(snapshot.set_count, 1);
    }
}
