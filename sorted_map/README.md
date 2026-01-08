# Sorted-Map - Thread-Safe Sorted Map with Range Queries

A thread-safe sorted map implementation based on SkipMap, designed for efficient range queries and prefix-based lookups.

## Main Features

- **Prefix-based queries**: Efficiently query keys starting with a specific prefix
- **Range queries**: Support for begin_with, between, eq, ne, le, lt, ge, gt
- **Bidirectional sorting**: Support for ascending (ASC) and descending (DESC) queries
- **Pagination**: Support for pagination through limit and next keys
- **Thread-safe**: Lock-free concurrency support based on crossbeam-skiplist

## Example

```rust
use sortedmap::SortedMap;

let map = SortedMap::<Vec<u8>, Vec<u8>>::new();

// Store entries
let prefix = b"user:";
map.set([prefix, b"alice"].concat(), b"data1".to_vec());
map.set([prefix, b"bob"].concat(), b"data2".to_vec());
map.set([prefix, b"charlie"].concat(), b"data3".to_vec());

// Query all keys starting with the prefix (with pagination)
let results = map.range_begin_with(prefix, None, None, true, Some(10));
// Returns: [(b"user:alice", b"data1"), (b"user:bob", b"data2"), ...]
```

## Use Cases

This module is particularly useful for:
- **State caches**: Storing and querying indexed data with prefix-based keys
- **Database indexes**: Implementing efficient range queries without full scans
- **In-memory stores**: Fast lookups and iterations over sorted key-value pairs

Note: This module is used in `kv-cache` as the underlying data structure for sorted entry types that require efficient range queries.
