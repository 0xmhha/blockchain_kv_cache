mod test;

use std::borrow::Borrow;

use crossbeam_skiplist::map::{Entry, Iter};
use crossbeam_skiplist::SkipMap;

#[derive(Debug)]
pub struct SortedMap<K: Ord + Send + 'static, V: Send + 'static> {
    map: SkipMap<K, V>,
}

impl<K: Ord + Send + 'static, V: Send + 'static> Default for SortedMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Ord + Send + 'static, V: Send + 'static> SortedMap<K, V> {
    pub fn new() -> Self {
        SortedMap {
            map: SkipMap::new(),
        }
    }

    pub fn set(&self, key: K, val: V) {
        self.map.insert(key, val);
    }

    pub fn get<Q>(&self, key: &Q) -> Option<Entry<'_, K, V>>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.map.get(key)
    }

    pub fn delete<Q>(&self, key: &Q) -> Option<Entry<'_, K, V>>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.map.remove(key)
    }

    pub fn clear(&self) {
        self.map.clear();
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn iter(&self) -> Iter<'_, K, V> {
        self.map.iter()
    }
}

impl<V: Send + Clone + 'static> SortedMap<Vec<u8>, V> {
    pub fn range_begin_with(
        &self,
        prefix: &[u8],
        opt_key_start: Option<&[u8]>,
        opt_key_next: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        // If next key is provided, use it, otherwise use start key
        let actual_start = opt_key_next.or(opt_key_start);

        self.range_internal(
            prefix,
            actual_start,
            None,
            opt_key_next,
            true,
            true,
            is_asc,
            opt_limit,
        )
    }

    pub fn range_between(
        &self,
        prefix: &[u8],
        opt_key_start: Option<&[u8]>,
        opt_key_end: Option<&[u8]>,
        opt_key_next: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        self.range_internal(
            prefix,
            opt_key_start,
            opt_key_end,
            opt_key_next,
            true,
            true,
            is_asc,
            opt_limit,
        )
    }

    pub fn range_eq(
        &self,
        prefix: &[u8],
        opt_key: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        self.range_internal(prefix, opt_key, None, None, true, true, is_asc, opt_limit)
    }

    pub fn range_ne(
        &self,
        prefix: &[u8],
        comp_target: &[u8],
        opt_key_next: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        let mut results = Vec::new();

        if is_asc {
            // If ascending, first look for smaller values (LT), then larger values (GT)
            if opt_key_next.is_none() || opt_key_next.map_or(false, |next| next < comp_target) {
                let lt_result =
                    self.range_lt(prefix, Some(comp_target), opt_key_next, is_asc, opt_limit);
                if !lt_result.is_empty() {
                    results.extend(lt_result);
                    return results;
                }
            }

            // If the LT range has no results, look for the GT range
            let gt_result =
                self.range_gt(prefix, Some(comp_target), opt_key_next, is_asc, opt_limit);
            results.extend(gt_result);
        } else {
            // If descending, first look for larger values (GT), then smaller values (LT)
            if opt_key_next.is_none() || opt_key_next.map_or(false, |next| next > comp_target) {
                let gt_result =
                    self.range_gt(prefix, Some(comp_target), opt_key_next, is_asc, opt_limit);
                if !gt_result.is_empty() {
                    results.extend(gt_result);
                    return results;
                }
            }

            // If the GT range has no results, look for the LT range
            let lt_result =
                self.range_lt(prefix, Some(comp_target), opt_key_next, is_asc, opt_limit);
            results.extend(lt_result);
        }

        results
    }

    pub fn range_le(
        &self,
        prefix: &[u8],
        opt_end: Option<&[u8]>,
        opt_next: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        self.range_internal(
            prefix, None, opt_end, opt_next, true, true, is_asc, opt_limit,
        )
    }

    pub fn range_lt(
        &self,
        prefix: &[u8],
        opt_end: Option<&[u8]>,
        opt_next: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        self.range_internal(
            prefix, None, opt_end, opt_next, true, false, is_asc, opt_limit,
        )
    }

    pub fn range_ge(
        &self,
        prefix: &[u8],
        opt_start: Option<&[u8]>,
        opt_next: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        self.range_internal(
            prefix, opt_start, None, opt_next, true, true, is_asc, opt_limit,
        )
    }

    pub fn range_gt(
        &self,
        prefix: &[u8],
        opt_start: Option<&[u8]>,
        opt_next: Option<&[u8]>,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        self.range_internal(
            prefix, opt_start, None, opt_next, false, true, is_asc, opt_limit,
        )
    }

    // Internal range query implementation
    ///
    /// # Internal logic
    /// 1. **Descending processing**: When DESC, swap start/end and include flags to reuse the ascending logic.
    /// 2. **Start key calculation**: Apply priority order in the order of next > start > prefix.
    /// 3. **Ascending query**: Use `range()` to sequentially query.
    /// 4. **Descending query**: After finding the start key, use `prev()` to repeatedly call to query in reverse order.
    fn range_internal<'a>(
        &self,
        prefix: &[u8],
        mut opt_start: Option<&'a [u8]>,
        mut opt_end: Option<&'a [u8]>,
        opt_next: Option<&[u8]>,
        mut is_include_same_start: bool,
        mut is_include_same_end: bool,
        is_asc: bool,
        opt_limit: Option<usize>,
    ) -> Vec<(Vec<u8>, V)> {
        let mut items = Vec::new();
        let remaining = opt_limit;

        // For descending query, swap start/end and include flags to reuse the ascending logic.
        if !is_asc {
            let tmp = opt_start;
            opt_start = opt_end;
            opt_end = tmp;
            let tmp_flag = is_include_same_start;
            is_include_same_start = is_include_same_end;
            is_include_same_end = tmp_flag;
        }

        // Start key calculation: next > start > prefix.
        let start_key = if let Some(next) = opt_next {
            [prefix, next].concat()
        } else if let Some(start) = opt_start {
            [prefix, start].concat()
        } else {
            prefix.to_vec()
        };

        // End key calculation: Combine prefix and end suffix.
        let end_key = opt_end.map(|e| [prefix, e].concat());

        if is_asc {
            // Ascending query: Use SkipMap's range() to sequentially query from the start key.
            for entry in self.map.range(start_key.clone()..) {
                let k = entry.key();

                // If the key is not prefixed with the prefix, stop the query.
                if !k.starts_with(prefix) {
                    break;
                }

                // Skip the start key (used for GT query, etc.).
                // If the key is the same as the start key, skip it and set the flag.
                if !is_include_same_start && k.as_slice() == start_key.as_slice() {
                    is_include_same_start = true; // Skip only once.
                    continue;
                }

                // End key check: Check if the key is greater than the end key.
                if let Some(ref ek) = end_key {
                    let suffix = &k[prefix.len()..];
                    let ek_suffix = &ek[prefix.len()..];
                    // Exclude the end key: If the suffix is the same as the end key, exclude it.
                    // Exceed the end key: If the suffix is greater than the end key, it is out of range.
                    if (!is_include_same_end && suffix == ek_suffix) || suffix > ek_suffix {
                        break;
                    }
                }

                items.push((k.clone(), entry.value().clone()));

                // Limit check: Check if the number of items is greater than the limit.
                if let Some(limit) = opt_limit {
                    if items.len() >= limit {
                        break;
                    }
                }
            }
        } else {
            // For descending query, use prev() to query in reverse order.

            // Start key determination: If the prefix is the same as the start key, find the last key in the prefix area and use it.
            let desc_start_key = if start_key == prefix {
                self.get_range_last_in_prefix(prefix)
            } else {
                start_key.clone()
            };

            // Find the entry at the start key position.
            // If the exact key is not found, use the last key in the prefix area as a fallback.
            let opt_entry = self.map.get(&desc_start_key).or_else(|| {
                let last = self.get_range_last_in_prefix(prefix);
                self.map.get(&last)
            });
            if opt_entry.is_none() {
                return items;
            }

            let mut entry = opt_entry.unwrap();

            // Skip the start key: If include_same_start is false, skip the start key by calling prev() first.
            if !is_include_same_start && entry.key().as_slice() == desc_start_key.as_slice() {
                let opt_entry_prev = entry.prev();
                if opt_entry_prev.is_none() {
                    return items;
                }
                entry = opt_entry_prev.unwrap();
            }

            // Collect items in reverse order by repeatedly calling prev().
            loop {
                let k = entry.key();
                let v = entry.value();

                // If the key is not prefixed with the prefix, stop the query.
                if !k.starts_with(prefix) {
                    break;
                }

                // End key check: Check if the key is less than the end key.
                if let Some(ref ek) = end_key {
                    let suffix = &k[prefix.len()..];
                    let ek_suffix = &ek[prefix.len()..];
                    // Exclude the end key: If the suffix is the same as the end key, exclude it.
                    // Less than the end key: If the suffix is less than the end key, it is out of range.
                    if (!is_include_same_end && suffix == ek_suffix) || suffix < ek_suffix {
                        break;
                    }
                }

                items.push((k.clone(), v.clone()));

                // Limit check: Check if the number of items is greater than the limit.
                if let Some(limit) = remaining {
                    if items.len() >= limit {
                        break;
                    }
                }

                // Move to the previous entry.
                match entry.prev() {
                    Some(prev) => entry = prev,
                    None => break, // If there are no more previous entries, stop the query.
                }
            }
        }

        items
    }

    /// Find the last key in the keys starting with the given prefix.
    ///
    /// This method is used to determine the start key for descending queries.
    /// If the prefix itself is the start key, find the actual last key in the prefix area to enable correct reverse query.
    ///
    /// Optimization: Instead of iterating through all keys with the prefix (O(n)),
    /// we create a "ceiling key" by appending 0xFF bytes to the prefix, then find
    /// the entry just before it. This is O(log n) for the lookup.
    fn get_range_last_in_prefix(&self, prefix: &[u8]) -> Vec<u8> {
        // Create a ceiling key: prefix + [0xFF, 0xFF, ...] (8 bytes of 0xFF)
        // This should be greater than any realistic key with this prefix
        let mut ceiling_key = prefix.to_vec();
        ceiling_key.extend_from_slice(&[0xFF; 8]);

        // Use range to find the first entry >= ceiling_key, then go back
        // If the ceiling key itself exists or is within range, we get the entry at or after it
        if let Some(entry) = self.map.lower_bound(std::ops::Bound::Included(&ceiling_key)) {
            // Check if the entry before this one has our prefix
            if let Some(prev) = entry.prev() {
                if prev.key().starts_with(prefix) {
                    return prev.key().clone();
                }
            }
            // The current entry might have the prefix if it's exactly the ceiling
            if entry.key().starts_with(prefix) {
                return entry.key().clone();
            }
        }

        // Fallback: find the entry just before the ceiling
        // Use upper_bound which returns the first entry > key
        if let Some(entry) = self.map.upper_bound(std::ops::Bound::Excluded(&ceiling_key)) {
            if let Some(prev) = entry.prev() {
                if prev.key().starts_with(prefix) {
                    return prev.key().clone();
                }
            }
        }

        // Last resort: check if there's any entry with this prefix by iterating
        // This is still O(n) worst case but handles edge cases
        let mut last = prefix.to_vec();
        for entry in self.map.range(prefix.to_vec()..) {
            let k = entry.key();
            if !k.starts_with(prefix) {
                break;
            }
            last = k.clone();
        }

        last
    }
}
