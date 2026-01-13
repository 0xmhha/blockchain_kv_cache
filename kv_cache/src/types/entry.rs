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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cache_entry_kind_scalar() {
        let entry = CacheEntry::Scalar(vec![1, 2, 3]);
        assert_eq!(entry.kind(), EntryKind::Scalar);
    }

    #[test]
    fn test_cache_entry_kind_unsorted() {
        let map = Arc::new(SccHashMap::new());
        let entry = CacheEntry::SubsetUnsorted(map);
        assert_eq!(entry.kind(), EntryKind::Unsorted);
    }

    #[test]
    fn test_cache_entry_kind_sorted() {
        let map = Arc::new(SortedMap::new());
        let entry = CacheEntry::SubsetSorted(map);
        assert_eq!(entry.kind(), EntryKind::Sorted);
    }

    #[test]
    fn test_cache_entry_kind_none() {
        let entry = CacheEntry::None;
        assert_eq!(entry.kind(), EntryKind::None);
    }

    #[test]
    fn test_entry_kind_equality() {
        assert_eq!(EntryKind::Scalar, EntryKind::Scalar);
        assert_ne!(EntryKind::Scalar, EntryKind::Unsorted);
        assert_ne!(EntryKind::Sorted, EntryKind::Unsorted);
        assert_ne!(EntryKind::None, EntryKind::Scalar);
    }

    #[test]
    fn test_cache_entry_clone() {
        let entry = CacheEntry::Scalar(vec![1, 2, 3]);
        let cloned = entry.clone();

        match cloned {
            CacheEntry::Scalar(data) => assert_eq!(data, vec![1, 2, 3]),
            _ => panic!("Expected Scalar variant"),
        }
    }

    #[test]
    fn test_key_tag_constants() {
        // Ensure tags are distinct
        assert_ne!(DEF_KEY_TAG_SCALAR, DEF_KEY_TAG_SUBSET_UNSORTED);
        assert_ne!(DEF_KEY_TAG_SCALAR, DEF_KEY_TAG_SUBSET_SORTED);
        assert_ne!(DEF_KEY_TAG_SUBSET_UNSORTED, DEF_KEY_TAG_SUBSET_SORTED);
    }
}
