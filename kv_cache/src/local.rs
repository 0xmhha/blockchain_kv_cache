use std::sync::Arc;

use scc::HashMap as SccHashMap;
use sorted_map::SortedMap;

use crate::global::*;
use crate::metrics::CacheMetrics;
use crate::types::*;

/// Local cache for blockchain state machines (VM, Wasm, etc.)
///
/// `CacheLocal` provides a temporary local cache that is used during individual transaction
/// execution. Each transaction maintains its own local cache instance to read and write values
/// during execution. This isolation is essential because if a transaction fails, its local cache
/// must be discarded without affecting other transactions or the global state.
///
/// The `include_pending_key` flag allows reading values modified by other transactions within the
/// same block, enabling transactions to see pending changes from previous transactions in the block.
///
/// For range queries, caching is difficult due to variable start points, pagination, and other
/// factors. Therefore, range operations always read from the global cache first, then merge with
/// local changes before returning results.
pub struct CacheLocal<T: DataBase> {
    map_kv: SccHashMap<Vec<u8>, CacheEntry>,
    cache_global: Arc<CacheGlobal<T>>,
    /// Metrics for local cache operations
    metrics: CacheMetrics,
}

impl<T: DataBase> CacheLocal<T> {
    pub fn new(cache_global: Arc<CacheGlobal<T>>) -> Self {
        Self {
            map_kv: SccHashMap::new(),
            cache_global,
            metrics: CacheMetrics::new(),
        }
    }

    /// Returns a reference to the local cache metrics.
    ///
    /// These metrics track operations on the local cache layer only.
    /// For global cache metrics, use `cache_global.metrics()`.
    pub fn metrics(&self) -> &CacheMetrics {
        &self.metrics
    }

    /// Deletes a scalar value from the local cache.
    ///
    /// Marks the key as deleted (CacheEntry::None) so that subsequent reads return None
    /// and the deletion is propagated to the global cache on write.
    pub fn delete(&self, main_key: &[u8]) -> Result<(), CacheError> {
        self.check_type(main_key, EntryKind::Scalar)?;
        self.map_kv
            .upsert_sync(main_key.to_vec(), CacheEntry::None);
        self.metrics.record_delete();
        Ok(())
    }

    /// Deletes a value from a sorted subset within the local cache.
    pub fn delete_sub_sorted(&self, main_key: &[u8], sub_key: &[u8]) -> Result<(), CacheError> {
        self.check_type(main_key, EntryKind::Sorted)?;

        if let Some(entry) = self.map_kv.get_sync(main_key) {
            if let CacheEntry::SubsetSorted(sorted_map) = entry.get() {
                sorted_map.delete(sub_key);
            }
        }
        self.metrics.record_delete();
        Ok(())
    }

    /// Deletes a value from an unsorted subset within the local cache.
    pub fn delete_sub_unsorted(&self, main_key: &[u8], sub_key: &[u8]) -> Result<(), CacheError> {
        self.check_type(main_key, EntryKind::Unsorted)?;

        if let Some(entry) = self.map_kv.get_sync(main_key) {
            if let CacheEntry::SubsetUnsorted(hashmap) = entry.get() {
                hashmap.remove_sync(sub_key);
            }
        }
        self.metrics.record_delete();
        Ok(())
    }

    /// Sets a scalar value in the local cache.
    ///
    /// Validates the entry kind locally (no DB lookup required).
    /// Since different entry types (Scalar, SubSorted, SubUnsorted) are encoded with different tags in the actual database.
    /// There is no risk of key space collision for the same `main_key` across different types.
    pub fn set(&self, main_key: &[u8], value: &[u8]) -> Result<(), CacheError> {
        self.check_type(main_key, EntryKind::Scalar)?;

        self.map_kv
            .upsert_sync(main_key.to_vec(), CacheEntry::Scalar(value.to_vec()));
        self.metrics.record_set();
        Ok(())
    }

    /// Sets a value in a sorted subset within the local cache.
    pub fn set_sub_sorted(
        &self,
        main_key: &[u8],
        sub_key: &[u8],
        value: &[u8],
    ) -> Result<(), CacheError> {
        self.check_type(main_key, EntryKind::Sorted)?;

        let entry_opt = self.map_kv.get_sync(main_key);
        let sorted_map: Arc<SortedMap<Vec<u8>, Vec<u8>>> = if let Some(entry) = entry_opt {
            match entry.get() {
                CacheEntry::SubsetSorted(sorted_map) => sorted_map.clone(),
                _ => return Err(CacheError::LocalSetSubSortedInvalidType),
            }
        } else {
            Arc::new(SortedMap::new())
        };

        sorted_map.set(sub_key.to_vec(), value.to_vec());
        self.map_kv
            .upsert_sync(main_key.to_vec(), CacheEntry::SubsetSorted(sorted_map));
        self.metrics.record_set();

        Ok(())
    }

    /// Sets a value in an unsorted subset within the local cache.
    pub fn set_sub_unsorted(
        &self,
        main_key: &[u8],
        sub_key: &[u8],
        value: &[u8],
    ) -> Result<(), CacheError> {
        self.check_type(main_key, EntryKind::Unsorted)?;

        let entry_opt = self.map_kv.get_sync(main_key);
        let hashmap: Arc<SccHashMap<Vec<u8>, Vec<u8>>> = if let Some(entry) = entry_opt {
            match entry.get() {
                CacheEntry::SubsetUnsorted(hashmap) => hashmap.clone(),
                _ => return Err(CacheError::LocalSetSubUnsortedInvalidType),
            }
        } else {
            Arc::new(SccHashMap::new())
        };

        hashmap.upsert_sync(sub_key.to_vec(), value.to_vec());
        self.map_kv
            .upsert_sync(main_key.to_vec(), CacheEntry::SubsetUnsorted(hashmap));
        self.metrics.record_set();

        Ok(())
    }

    /// Gets a scalar value from the cache.
    ///
    /// Both `get` and `get_sub` follow the same pattern:
    /// - If `include_pending_key` is `false`, reads directly from the global cache.
    /// - If `include_pending_key` is `true`, first checks the local cache for pending changes,
    ///   then falls back to the global cache if not found locally.
    pub fn get(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
    ) -> Result<Option<Vec<u8>>, CacheError> {
        self.metrics.record_get();

        if !include_pending_key {
            return self.cache_global.get(include_pending_key, main_key);
        }

        // Check local cache first, then fall back to global cache
        let entry_opt = self.map_kv.get_sync(main_key);
        if let Some(entry) = entry_opt {
            self.metrics.record_hit();
            match entry.get() {
                CacheEntry::Scalar(val) => return Ok(Some(val.clone())),
                CacheEntry::None => return Ok(None),
                _ => return Err(CacheError::LocalGetInvalidType),
            }
        }

        // Local cache miss - delegate to global
        self.metrics.record_miss();
        let value = self.cache_global.get(include_pending_key, main_key)?;
        Ok(value)
    }

    /// Gets a value from a subset (sorted or unsorted) within the cache.
    pub fn get_sub(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        sub_key: &[u8],
        use_range: bool,
    ) -> Result<Option<Vec<u8>>, CacheError> {
        self.metrics.record_get();

        if !include_pending_key {
            return self
                .cache_global
                .get_sub(include_pending_key, main_key, sub_key, use_range);
        }

        // Check local cache first, then fall back to global cache
        let entry_opt = self.map_kv.get_sync(main_key);
        if let Some(entry) = entry_opt {
            self.metrics.record_hit();
            match entry.get() {
                CacheEntry::SubsetSorted(map) => {
                    let op_entry = map.get(sub_key);
                    let value = op_entry.map(|v| v.value().clone());
                    return Ok(value);
                }
                CacheEntry::SubsetUnsorted(map) => {
                    let op_entry = map.get_sync(sub_key);
                    let value = op_entry.map(|v| v.get().clone());
                    return Ok(value);
                }
                CacheEntry::None => return Ok(None),
                _ => return Err(CacheError::LocalGetSubInvalidType),
            }
        }

        // Local cache miss - delegate to global
        self.metrics.record_miss();
        let value = self
            .cache_global
            .get_sub(include_pending_key, main_key, sub_key, use_range)?;

        Ok(value)
    }

    /// Performs a range query starting from a given key.
    ///
    /// All range query methods follow the same pattern: they always read from the global cache
    /// first, then merge with local pending changes. This approach is necessary because range
    /// queries involve pagination, variable start points, and other factors that make
    /// local-only caching impractical.
    pub fn range_begin_with(
        &self,
        include_pending_key: bool,
        main_key: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<KeyValuePairs, CacheError> {
        let kv_list_global = self.cache_global.range_begin_with(
            include_pending_key,
            main_key,
            start_key,
            next_key,
            is_asc,
            limit,
        )?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_begin_with(main_key, start_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeBeginWithInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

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
        let kv_list_global = self.cache_global.range_between(
            include_pending_key,
            main_key,
            start_key,
            end_key,
            next_key,
            is_asc,
            limit,
        )?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_between(main_key, start_key, end_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeBetweenInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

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
        let kv_list_global =
            self.cache_global
                .range_eq(include_pending_key, main_key, key, is_asc, limit)?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_eq(main_key, key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeEqInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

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
        let kv_list_global = self.cache_global.range_ne(
            include_pending_key,
            main_key,
            comp_target,
            next_key,
            is_asc,
            limit,
        )?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_ne(main_key, comp_target, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeNeInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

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
        let kv_list_global = self.cache_global.range_le(
            include_pending_key,
            main_key,
            end_key,
            next_key,
            is_asc,
            limit,
        )?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_le(main_key, end_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeLeInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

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
        let kv_list_global = self.cache_global.range_lt(
            include_pending_key,
            main_key,
            end_key,
            next_key,
            is_asc,
            limit,
        )?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_lt(main_key, end_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeLtInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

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
        let kv_list_global = self.cache_global.range_ge(
            include_pending_key,
            main_key,
            start_key,
            next_key,
            is_asc,
            limit,
        )?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_ge(main_key, start_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeGeInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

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
        let kv_list_global = self.cache_global.range_gt(
            include_pending_key,
            main_key,
            start_key,
            next_key,
            is_asc,
            limit,
        )?;

        if !include_pending_key {
            return Ok(kv_list_global);
        }

        let entry_opt = self.map_kv.get_sync(main_key);
        if entry_opt.is_none() {
            return Ok(kv_list_global);
        }

        let kv_list_pending = match entry_opt.unwrap().get() {
            CacheEntry::SubsetSorted(sorted_map) => {
                sorted_map.range_gt(main_key, start_key, next_key, is_asc, limit)
            }
            CacheEntry::None => return Ok(kv_list_global),
            _ => return Err(CacheError::LocalRangeGtInvalidType),
        };

        let kv_list_merged =
            self.cache_global
                .merge_kv_sorted(kv_list_global, kv_list_pending, is_asc, limit);

        Ok(kv_list_merged)
    }

    /// Writes all local cache changes to the global cache.
    ///
    /// This method commits all pending changes from the local cache to the global cache, then clears the local cache.
    /// If a transaction fails, this method should not be called, allowing the local cache to be discarded without affecting the global state.
    pub fn write(&self) -> Result<(), CacheError> {
        let mut current = self.map_kv.begin_sync();
        while let Some(entry) = current {
            let main_key = entry.key().clone();

            match entry.get() {
                CacheEntry::Scalar(value) => {
                    self.cache_global.write_scalar(&main_key, value);
                }
                CacheEntry::SubsetUnsorted(hashmap) => {
                    let mut current = hashmap.begin_sync();
                    while let Some(entry) = current {
                        let sub_key = entry.key().clone();
                        let value = entry.get().clone();

                        self.cache_global
                            .write_subset(&main_key, &sub_key, &value, false)?;

                        current = entry.next_sync();
                    }
                }
                CacheEntry::SubsetSorted(sorted_map) => {
                    for entry in sorted_map.iter() {
                        let sub_key = entry.key().clone();
                        let value = entry.value().clone();

                        self.cache_global
                            .write_subset(&main_key, &sub_key, &value, true)?;
                    }
                }
                // Value None이면 커밋 x
                CacheEntry::None => {}
            }

            current = entry.next_sync();
        }

        self.map_kv.clear_sync();
        Ok(())
    }

    fn check_type(&self, main_key: &[u8], kind: EntryKind) -> Result<(), CacheError> {
        if let Some(entry) = self.map_kv.get_sync(main_key) {
            if entry.get().kind() != kind {
                return Err(CacheError::LocalCheckTypeInvalidType);
            }
        }

        Ok(())
    }
}
