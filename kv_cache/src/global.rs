use std::sync::{Arc, Mutex};

use scc::HashMap as SccHashMap;
use sorted_map::SortedMap;
use tracing::{info, instrument, warn};

use crate::db::*;
use crate::lru::LruTracker;
use crate::metrics::CacheMetrics;
use crate::types::*;

/// Default LRU cache capacity (number of entries)
const DEFAULT_LRU_CAPACITY: usize = 10000;

/// Global cache that aggregates local caches and manages key-value data from the database.
///
/// `CacheGlobal` serves as a unified cache layer that:
/// - Retrieves and manages key-value pairs from the actual database
/// - Stores key-value pairs committed from individual local caches for efficient access
/// - Maintains pending changes from local cache writes until block finalization
/// - Manages pending changes through commit or rollback at block finalization time
///
/// The cache operates in three layers:
/// 1. **Pending cache** (`map_pending_kv`): Contains uncommitted changes from local caches
/// 2. **Memory cache** (`map_kv`): Contains committed values loaded from the database
/// 3. **Database**: The persistent storage layer
///
/// Read operations check these layers in order: pending → memory → database.
/// When local caches call `write()`, changes are stored in the pending cache.
/// At block finalization, `tx_commit()` persists changes to the database and updates the memory cache, or `tx_rollback()` discards pending changes.
pub struct CacheGlobal<T: DataBase> {
    map_kv: SccHashMap<Vec<u8>, CacheEntry>,
    map_pending_kv: SccHashMap<Vec<u8>, CacheEntry>,
    cache_db: Arc<Mutex<CacheDB<T>>>,
    metrics: CacheMetrics,
    lru: LruTracker,
}

impl<T: DataBase> CacheGlobal<T> {
    /// Creates a new CacheGlobal with default LRU capacity.
    pub fn new(cache_db: Arc<Mutex<CacheDB<T>>>) -> Self {
        Self::new_with_capacity(cache_db, DEFAULT_LRU_CAPACITY)
    }

    /// Creates a new CacheGlobal with specified LRU cache capacity.
    ///
    /// The capacity determines how many entries are tracked by the LRU eviction policy.
    /// When the cache exceeds this capacity, `evict_lru()` can be called to remove
    /// least recently used entries.
    pub fn new_with_capacity(cache_db: Arc<Mutex<CacheDB<T>>>, lru_capacity: usize) -> Self {
        Self {
            map_kv: SccHashMap::new(),
            map_pending_kv: SccHashMap::new(),
            cache_db,
            metrics: CacheMetrics::new(),
            lru: LruTracker::new(lru_capacity),
        }
    }

    /// Returns a reference to the cache metrics
    pub fn metrics(&self) -> &CacheMetrics {
        &self.metrics
    }

    /// Returns a reference to the LRU tracker
    pub fn lru(&self) -> &LruTracker {
        &self.lru
    }

    /// Checks if the cache needs eviction based on LRU capacity.
    pub fn needs_eviction(&self) -> bool {
        self.lru.needs_eviction()
    }

    /// Returns the number of entries currently tracked by LRU.
    pub fn lru_tracked_count(&self) -> usize {
        self.lru.len()
    }

    /// Evicts least recently used entries to bring cache under capacity.
    ///
    /// Returns the number of entries evicted.
    pub fn evict_lru(&self) -> usize {
        let keys_to_evict = self.lru.get_keys_to_evict();
        let evicted_count = keys_to_evict.len();

        for key in keys_to_evict {
            self.map_kv.remove_sync(&key);
            self.lru.remove(&key);
        }

        if evicted_count > 0 {
            info!(evicted_count, "Evicted LRU cache entries");
        }

        evicted_count
    }

    /// Evicts a specific number of least recently used entries.
    ///
    /// Returns the actual number of entries evicted.
    pub fn evict_lru_count(&self, count: usize) -> usize {
        let candidates = self.lru.get_eviction_candidates(count);
        let evicted_count = candidates.len();

        for key in candidates {
            self.map_kv.remove_sync(&key);
            self.lru.remove(&key);
        }

        if evicted_count > 0 {
            info!(evicted_count, "Evicted LRU cache entries");
        }

        evicted_count
    }

    /// Gets a value from a subset (sorted or unsorted) within the cache.
    ///
    /// Both `get` and `get_sub` follow the same lookup pattern:
    /// 1. If `include_pending_key` is `true`, check the pending cache first
    /// 2. Check the memory cache
    /// 3. Fall back to the database, and cache the result in memory
    pub fn get_sub(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        sub_key: &[u8],
        is_sorted: bool,
    ) -> Result<Option<Vec<u8>>, CacheError> {
        self.metrics.record_get();

        if include_pending_key {
            if let Some(entry) = self.map_pending_kv.get_sync(main_key) {
                match entry.get().clone() {
                    CacheEntry::SubsetUnsorted(hashmap) => {
                        self.metrics.record_hit();
                        return Ok(hashmap.get_sync(sub_key).map(|e| e.get().clone()));
                    }
                    CacheEntry::SubsetSorted(sorted_map) => {
                        self.metrics.record_hit();
                        return Ok(sorted_map.get(sub_key).map(|e| e.value().clone()));
                    }
                    CacheEntry::None => {
                        self.metrics.record_hit();
                        return Ok(None);
                    }
                    _ => return Err(CacheError::GlobalGetSubInvalidType),
                }
            }
        }

        if let Some(entry) = self.map_kv.get_sync(main_key) {
            // Record LRU access for memory cache hit
            self.lru.record_access(main_key);
            match entry.get().clone() {
                CacheEntry::SubsetUnsorted(hashmap) => {
                    self.metrics.record_hit();
                    return Ok(hashmap.get_sync(sub_key).map(|e| e.get().clone()));
                }
                CacheEntry::SubsetSorted(sorted_map) => {
                    self.metrics.record_hit();
                    return Ok(sorted_map.get(sub_key).map(|e| e.value().clone()));
                }
                CacheEntry::None => {
                    self.metrics.record_hit();
                    return Ok(None);
                }
                _ => return Err(CacheError::GlobalGetSubInvalidType),
            }
        }

        // Cache miss - need to go to DB
        self.metrics.record_miss();

        let program_key = TDBKey::program_decode(main_key)?;
        let mut db_lock = self
            .cache_db
            .lock()
            .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;
        let db_opt = db_lock.db_read(&program_key.addr_program)?;
        if db_opt.is_none() {
            return Ok(None);
        }

        let mut db = db_opt.unwrap();
        let db_key = if is_sorted {
            TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, Some(sub_key))
        } else {
            TDBKey::db_encode(DEF_KEY_TAG_SUBSET_UNSORTED, &program_key.key, Some(sub_key))
        };

        let value_opt = db.get(&db_key).map_err(CacheError::GlobalGetFail)?;

        match value_opt {
            Some(value) => {
                // Cache the value in memory (create container if needed)
                if let Some(entry) = self.map_kv.get_sync(main_key) {
                    match entry.get() {
                        CacheEntry::SubsetUnsorted(hashmap) if !is_sorted => {
                            hashmap.upsert_sync(sub_key.to_vec(), value.clone());
                        }
                        CacheEntry::SubsetSorted(sorted_map) if is_sorted => {
                            sorted_map.set(sub_key.to_vec(), value.clone());
                        }
                        CacheEntry::None => {
                            if is_sorted {
                                let sorted_map = SortedMap::new();
                                sorted_map.set(sub_key.to_vec(), value.clone());
                                self.map_kv.upsert_sync(
                                    main_key.to_vec(),
                                    CacheEntry::SubsetSorted(Arc::new(sorted_map)),
                                );
                            } else {
                                let hashmap = SccHashMap::new();
                                hashmap.upsert_sync(sub_key.to_vec(), value.clone());
                                self.map_kv.upsert_sync(
                                    main_key.to_vec(),
                                    CacheEntry::SubsetUnsorted(Arc::new(hashmap)),
                                );
                            }
                        }
                        _ => return Err(CacheError::GlobalGetSubInvalidType),
                    }
                } else {
                    // Create new container
                    if is_sorted {
                        let sorted_map = SortedMap::new();
                        sorted_map.set(sub_key.to_vec(), value.clone());
                        self.map_kv.upsert_sync(
                            main_key.to_vec(),
                            CacheEntry::SubsetSorted(Arc::new(sorted_map)),
                        );
                    } else {
                        let hashmap = SccHashMap::new();
                        hashmap.upsert_sync(sub_key.to_vec(), value.clone());
                        self.map_kv.upsert_sync(
                            main_key.to_vec(),
                            CacheEntry::SubsetUnsorted(Arc::new(hashmap)),
                        );
                    }
                }
                // Record LRU access for newly cached value
                self.lru.record_access(main_key);
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    /// Gets a scalar value from the cache.
    pub fn get(
        &self,
        include_pending_key: bool,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, CacheError> {
        self.metrics.record_get();

        if include_pending_key {
            if let Some(entry) = self.map_pending_kv.get_sync(key) {
                match entry.get() {
                    CacheEntry::Scalar(val) => {
                        self.metrics.record_hit();
                        return Ok(Some(val.clone()));
                    }
                    CacheEntry::None => {
                        self.metrics.record_hit();
                        return Ok(None);
                    }
                    _ => return Err(CacheError::GlobalGetInvalidType),
                }
            }
        }

        if let Some(entry) = self.map_kv.get_sync(key) {
            // Record LRU access for memory cache hit
            self.lru.record_access(key);
            match entry.get() {
                CacheEntry::Scalar(value) => {
                    self.metrics.record_hit();
                    return Ok(Some(value.clone()));
                }
                CacheEntry::None => {
                    self.metrics.record_hit();
                    return Ok(None);
                }
                _ => return Err(CacheError::GlobalGetInvalidType),
            }
        }

        // Cache miss - need to go to DB
        self.metrics.record_miss();

        // DB fallback: must use db_encode
        let program_key = TDBKey::program_decode(key)?;
        let mut db_lock = self
            .cache_db
            .lock()
            .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;
        let db_opt = db_lock.db_read(&program_key.addr_program)?;
        if db_opt.is_none() {
            return Ok(None);
        }

        let mut db = db_opt.unwrap();
        let db_key = TDBKey::db_encode(DEF_KEY_TAG_SCALAR, &program_key.key, None);
        let value_opt = db.get(&db_key).map_err(CacheError::GlobalGetFail)?;

        // Cache in global memory (including negative cache for None values)
        match &value_opt {
            Some(value) => {
                self.map_kv
                    .upsert_sync(key.to_vec(), CacheEntry::Scalar(value.clone()));
                // Record LRU access for newly cached value
                self.lru.record_access(key);
            }
            None => {
                self.map_kv.upsert_sync(key.to_vec(), CacheEntry::None);
            }
        }

        Ok(value_opt)
    }

    /// Performs a range query starting from a given key.
    ///
    /// All range query methods follow the same pattern: they query the database first,
    /// then merge with pending changes if `include_pending_key` is `true`.
    pub fn range_begin_with(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_begin_with(&db_key, start_key, next_key, is_asc, limit)
                .map_err(CacheError::GlobalRangeBeginWithFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        // 캐시 조회
        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        // main key 의 sorted_map 조회
        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_begin_with(main_key, start_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        // 범위 조회 결과 병합 처리
        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Performs a range query between two keys.
    #[allow(clippy::too_many_arguments)]
    pub fn range_between(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        start_key: Option<&[u8]>,
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_between(&db_key, start_key, end_key, next_key, is_asc, limit)
                .map_err(CacheError::GlobalRangeBetweenFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_between(main_key, start_key, end_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Performs a range query for entries equal to a given key.
    pub fn range_eq(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_eq(&db_key, key, is_asc, limit)
                .map_err(CacheError::GlobalRangeEqFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_eq(main_key, key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Performs a range query for entries not equal to a given key.
    pub fn range_ne(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        comp_target: &[u8],
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_ne(&db_key, comp_target, next_key, is_asc, limit)
                .map_err(CacheError::GlobalRangeNeFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_ne(main_key, comp_target, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Performs a range query for entries less than or equal to a given key.
    pub fn range_le(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_le(&db_key, end_key, next_key, is_asc, limit)
                .map_err(CacheError::GlobalRangeLeFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_le(main_key, end_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Performs a range query for entries less than a given key.
    pub fn range_lt(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_lt(&db_key, end_key, next_key, is_asc, limit)
                .map_err(CacheError::GlobalRangeLtFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_lt(main_key, end_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Performs a range query for entries greater than or equal to a given key.
    pub fn range_ge(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_ge(&db_key, start_key, next_key, is_asc, limit)
                .map_err(CacheError::GlobalRangeGeFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_ge(main_key, start_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Performs a range query for entries greater than a given key.
    pub fn range_gt(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        self.metrics.record_range();
        let kv_list_db = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;

            let program_key = TDBKey::program_decode(main_key)?;
            let db_opt = db_lock.db_read(&program_key.addr_program)?;
            if db_opt.is_none() {
                return Ok(vec![]);
            }

            let db_key = TDBKey::db_encode(DEF_KEY_TAG_SUBSET_SORTED, &program_key.key, None);

            let mut db = db_opt.unwrap();
            db.range_gt(&db_key, start_key, next_key, is_asc, limit)
                .map_err(CacheError::GlobalRangeGtFail)?
        };

        if !include_pending_key {
            return Ok(kv_list_db);
        }

        let entry_opt = self.map_pending_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_db);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_gt(main_key, start_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_db),
            _ => return Err(CacheError::GlobalGetSubInvalidType),
        };

        let kv_list_merged = self.merge_kv_sorted(kv_list_db, kv_list_pending, is_asc, limit);
        Ok(kv_list_merged)
    }

    /// Initializes the pending cache at the start of block processing.
    ///
    /// This method clears the pending cache to prepare for storing key-value changes from transactions in the new block.
    pub fn tx_begin(&self) {
        self.map_pending_kv.clear_sync();
    }

    /// Writes a scalar value to the pending cache.
    ///
    /// Called by local caches to store key-value changes that will be committed when the block is finalized.
    pub(crate) fn write_scalar(&self, key: &[u8], value: &[u8]) {
        self.metrics.record_set();
        self.map_pending_kv
            .upsert_sync(key.to_vec(), CacheEntry::Scalar(value.to_vec()));
    }

    /// Marks a scalar key as deleted in the pending cache.
    ///
    /// Called by local caches to mark a key for deletion when the block is finalized.
    pub(crate) fn delete_scalar(&self, key: &[u8]) {
        self.metrics.record_delete();
        self.map_pending_kv
            .upsert_sync(key.to_vec(), CacheEntry::None);
    }

    /// Deletes a value from a subset in the pending cache.
    ///
    /// Note: This only removes from the local pending cache. The actual database
    /// deletion happens during commit when the entry is processed.
    pub(crate) fn delete_subset(
        &self,
        main_key: &[u8],
        sub_key: &[u8],
        is_sorted: bool,
    ) -> Result<(), CacheError> {
        self.metrics.record_delete();
        if let Some(entry) = self.map_pending_kv.get_sync(main_key) {
            match entry.get() {
                CacheEntry::SubsetSorted(sorted_map) if is_sorted => {
                    sorted_map.delete(sub_key);
                }
                CacheEntry::SubsetUnsorted(hashmap) if !is_sorted => {
                    hashmap.remove_sync(sub_key);
                }
                _ => return Err(CacheError::GlobalWriteSubsetTypeMismatch),
            }
        }
        Ok(())
    }

    /// Writes a subset value to the pending cache.
    ///
    /// Called by local caches to store subset key-value changes that will be committed when the block is finalized.
    pub(crate) fn write_subset(
        &self,
        main_key: &[u8],
        sub_key: &[u8],
        value: &[u8],
        is_sorted: bool,
    ) -> Result<(), CacheError> {
        self.metrics.record_set();
        if let Some(entry) = self.map_pending_kv.get_sync(main_key) {
            let cache_entry = entry.get().clone();

            match is_sorted {
                true => match cache_entry {
                    CacheEntry::SubsetSorted(sorted_map) => {
                        sorted_map.set(sub_key.to_vec(), value.to_vec());
                    }
                    _ => return Err(CacheError::GlobalWriteSubsetTypeMismatch),
                },
                false => match cache_entry {
                    CacheEntry::SubsetUnsorted(hashmap) => {
                        hashmap.upsert_sync(sub_key.to_vec(), value.to_vec());
                    }
                    _ => return Err(CacheError::GlobalWriteSubsetTypeMismatch),
                },
            }
        } else {
            match is_sorted {
                true => {
                    let sorted_map = SortedMap::new();
                    sorted_map.set(sub_key.to_vec(), value.to_vec());
                    self.map_pending_kv.upsert_sync(
                        main_key.to_vec(),
                        CacheEntry::SubsetSorted(Arc::new(sorted_map)),
                    );
                }
                false => {
                    let hashmap = SccHashMap::new();
                    hashmap.upsert_sync(sub_key.to_vec(), value.to_vec());
                    self.map_pending_kv.upsert_sync(
                        main_key.to_vec(),
                        CacheEntry::SubsetUnsorted(Arc::new(hashmap)),
                    );
                }
            }
        }
        Ok(())
    }

    /// Commits all pending changes to the database and updates the memory cache.
    ///
    /// Called at block finalization time to persist all key-value changes from local caches.
    /// This method:
    /// 1. Writes all pending changes to the database
    /// 2. Updates the memory cache with committed values
    /// 3. Clears the pending cache
    #[instrument(skip(self), level = "info")]
    pub fn tx_commit(&self) -> Result<(), CacheError> {
        info!("Committing global cache to database");
        {
            let mut cache_db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;
            cache_db_lock.tx_begin()?;

            let mut current = self.map_pending_kv.begin_sync();
            while let Some(entry) = current {
                let main_key = entry.key();

                match entry.get() {
                    CacheEntry::Scalar(value) => {
                        cache_db_lock.tx_set_scalar(main_key.clone(), value.clone())?;
                    }
                    CacheEntry::SubsetUnsorted(hashmap) => {
                        let mut current = hashmap.begin_sync();

                        while let Some(entry) = current {
                            let sub_key = entry.key().clone();
                            let value = entry.get().clone();
                            cache_db_lock.tx_set_sub(main_key.clone(), sub_key, value, false)?;
                            current = entry.next_sync();
                        }
                    }
                    CacheEntry::SubsetSorted(sorted_map) => {
                        for entry in sorted_map.iter() {
                            let sub_key = entry.key().clone();
                            let value = entry.value().clone();
                            cache_db_lock.tx_set_sub(main_key.clone(), sub_key, value, true)?;
                        }
                    }
                    CacheEntry::None => {}
                }

                current = entry.next_sync();
            }

            cache_db_lock.tx_commit()?;
        }

        // Update memory cache
        let mut current = self.map_pending_kv.begin_sync();
        while let Some(entry) = current {
            let main_key = entry.key().clone();

            match entry.get() {
                CacheEntry::Scalar(value) => {
                    self.map_kv
                        .upsert_sync(main_key.clone(), CacheEntry::Scalar(value.clone()));
                    // Record LRU access for newly committed value
                    self.lru.record_access(&main_key);
                }
                CacheEntry::SubsetUnsorted(hashmap) => {
                    let mut current = hashmap.begin_sync();
                    while let Some(entry) = current {
                        let sub_key = entry.key().clone();
                        let value = entry.get().clone();

                        if let Some(existing_entry) = self.map_kv.get_sync(&main_key) {
                            match existing_entry.get() {
                                CacheEntry::SubsetUnsorted(existing_hashmap) => {
                                    existing_hashmap.upsert_sync(sub_key, value);
                                }
                                _ => return Err(CacheError::GlobalTxCommitInvalidTypeSubUnsorted),
                            }
                        } else {
                            let new_hashmap = SccHashMap::new();
                            new_hashmap.upsert_sync(sub_key, value);

                            self.map_kv.upsert_sync(
                                main_key.clone(),
                                CacheEntry::SubsetUnsorted(Arc::new(new_hashmap)),
                            );
                        }
                        current = entry.next_sync();
                    }
                    // Record LRU access for committed subset
                    self.lru.record_access(&main_key);
                }
                CacheEntry::SubsetSorted(sorted_map) => {
                    for entry in sorted_map.iter() {
                        let sub_key = entry.key().clone();
                        let value = entry.value().clone();

                        if let Some(existing_entry) = self.map_kv.get_sync(&main_key) {
                            match existing_entry.get() {
                                CacheEntry::SubsetSorted(existing_sorted_map) => {
                                    existing_sorted_map.set(sub_key, value);
                                }
                                _ => {
                                    return Err(CacheError::GlobalTxCommitInvalidTypeSubSorted);
                                }
                            }
                        } else {
                            let new_sorted_map = SortedMap::new();
                            new_sorted_map.set(sub_key, value);

                            self.map_kv.upsert_sync(
                                main_key.clone(),
                                CacheEntry::SubsetSorted(Arc::new(new_sorted_map)),
                            );
                        }
                    }
                    // Record LRU access for committed sorted subset
                    self.lru.record_access(&main_key);
                }
                CacheEntry::None => {
                    self.map_kv.upsert_sync(main_key, CacheEntry::None);
                }
            }

            current = entry.next_sync();
        }

        self.map_pending_kv.clear_sync();
        self.metrics.record_commit();
        Ok(())
    }

    /// Rolls back to a previous block state and discards pending changes.
    ///
    /// Called when a block needs to be rolled back.
    /// This method:
    /// 1. Rolls back the database to the specified block number
    /// 2. Clears the pending cache
    /// 3. Updates the memory cache with the rolled-back state
    #[instrument(skip(self), level = "info")]
    pub fn tx_rollback(&self, target_block_num: u64) -> Result<(), CacheError> {
        info!(target_block_num, "Rolling back to block");
        let map_program_kv = {
            let mut db_lock = self
                .cache_db
                .lock()
                .map_err(|e| CacheError::MutexPoisoned(e.to_string()))?;
            db_lock.tx_rollback(target_block_num)?
        };
        self.map_pending_kv.clear_sync();

        let mut current = map_program_kv.begin_sync();
        while let Some(entry) = current {
            let key = entry.key().clone();
            let value = entry.get().clone();
            self.map_kv.upsert_sync(key.clone(), value.clone());
            // Record LRU access for restored value
            if !matches!(value, CacheEntry::None) {
                self.lru.record_access(&key);
            }
            current = entry.next_sync();
        }

        self.metrics.record_rollback();
        Ok(())
    }

    /// Merges two sorted key-value lists, giving priority to pending values on conflicts.
    ///
    /// This method merges database results with pending changes, ensuring that pending values take precedence when keys conflict.
    /// The result is sorted according to `is_asc`.
    pub fn merge_kv_sorted(
        &self,
        kv_list_db: Vec<(Vec<u8>, Vec<u8>)>,
        kv_list_pending: Vec<(Vec<u8>, Vec<u8>)>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut db_index = 0usize;
        let mut pending_index = 0usize;
        let mut merged_result = Vec::with_capacity(kv_list_db.len() + kv_list_pending.len());

        while db_index < kv_list_db.len() || pending_index < kv_list_pending.len() {
            if let Some(limit_value) = limit {
                if merged_result.len() >= limit_value {
                    break;
                }
            }

            match (
                db_index < kv_list_db.len(),
                pending_index < kv_list_pending.len(),
            ) {
                (true, true) => {
                    let (db_key, db_value) = (&kv_list_db[db_index].0, &kv_list_db[db_index].1);
                    let (pending_key, pending_value) = (
                        &kv_list_pending[pending_index].0,
                        &kv_list_pending[pending_index].1,
                    );

                    let key_order = if is_asc {
                        db_key.cmp(pending_key)
                    } else {
                        pending_key.cmp(db_key) // 내림차순이면 반대로
                    };

                    match key_order {
                        std::cmp::Ordering::Less => {
                            // DB key comes first: no conflict, add DB value
                            merged_result.push((db_key.clone(), db_value.clone()));
                            db_index += 1;
                        }
                        std::cmp::Ordering::Greater => {
                            // Pending key comes first: add pending value
                            merged_result.push((pending_key.clone(), pending_value.clone()));
                            pending_index += 1;
                        }
                        std::cmp::Ordering::Equal => {
                            // Conflict: pending takes priority
                            merged_result.push((pending_key.clone(), pending_value.clone()));
                            db_index += 1;
                            pending_index += 1;
                        }
                    }
                }
                (true, false) => {
                    merged_result.push(kv_list_db[db_index].clone());
                    db_index += 1;
                }
                (false, true) => {
                    merged_result.push(kv_list_pending[pending_index].clone());
                    pending_index += 1;
                }
                (false, false) => break,
            }
        }

        // Final limit check in case we couldn't break early
        if let Some(limit_value) = limit {
            if merged_result.len() > limit_value {
                merged_result.truncate(limit_value);
            }
        }

        merged_result
    }
}
