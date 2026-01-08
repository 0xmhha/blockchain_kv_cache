use std::sync::Arc;

use scc::HashMap as SccHashMap;
use sorted_map::SortedMap;

/// Tag for scalar values in database encoding
pub const DEF_KEY_TAG_SCALAR: u8 = 0;
/// Tag for unsorted subset maps in database encoding
pub const DEF_KEY_TAG_SUBSET_UNSORTED: u8 = 1;
/// Tag for sorted subset maps in database encoding
pub const DEF_KEY_TAG_SUBSET_SORTED: u8 = 2;

/// Cache entry representing different types of stored values.
///
/// This enum distinguishes between single scalar values and lists of key-value pairs associated with a main key.
///
/// The distinction is necessary because:
/// 1. **Scalar vs. Subset**: Applications may need to store either a single value or a collection of key-value pairs under the same main key.
///
/// 2. **Sorted vs. Unsorted**: Range queries require sorted data structures, but maintaining sorted order consumes significant computational resources.
///    By separating sorted and unsorted variants, the system can efficiently use sorted maps only when range queries are needed, avoiding the overhead of sorting for keys that only require point lookups.
///
/// Each variant uses different encoding tags in the database, ensuring no key space collision between different entry types.
#[derive(Debug, Clone)]
pub enum CacheEntry {
    /// A single scalar value
    Scalar(Vec<u8>),
    /// An unsorted collection of key-value pairs (sub-keys mapped to values)
    SubsetUnsorted(Arc<SccHashMap<Vec<u8>, Vec<u8>>>),
    /// A sorted collection of key-value pairs (sub-keys mapped to values)
    SubsetSorted(Arc<SortedMap<Vec<u8>, Vec<u8>>>),
    /// Represents a deleted or non-existent key (negative cache)
    None,
}

/// Kind of cache entry, used for type checking and validation.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum EntryKind {
    Scalar,
    Unsorted,
    Sorted,
    None,
}

impl CacheEntry {
    pub fn kind(&self) -> EntryKind {
        match self {
            CacheEntry::Scalar(_) => EntryKind::Scalar,
            CacheEntry::SubsetUnsorted(_) => EntryKind::Unsorted,
            CacheEntry::SubsetSorted(_) => EntryKind::Sorted,
            CacheEntry::None => EntryKind::None,
        }
    }
}
