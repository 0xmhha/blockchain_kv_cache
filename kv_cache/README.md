# KV-Cache - Blockchain State Cache Management

A multi-layered key-value cache system designed for blockchain state machines (VM, Wasm, etc.) with efficient transaction isolation, block-level rollback, and database separation.

## Main Features

- **Three-layer cache architecture**: Local cache (transaction-level) → Global cache (block-level) → Database (persistent)
- **Transaction isolation**: Each transaction maintains its own local cache that can be discarded on failure
- **Block-level rollback**: Efficient rollback using old-value snapshots instead of full state snapshots
- **Database separation**: Program address-based database separation to reduce file and I/O costs
- **Transaction safety**: `tx_active` flag mechanism to detect and recover from incomplete commits
- **Range query support**: Efficient range queries with sorted/unsorted entry type separation
- **Thread-safe**: Lock-free concurrent access using `scc::HashMap` and `SortedMap`

## Architecture

```
┌─────────────────┐
│  CacheLocal     │  Transaction-level temporary cache
│  (per tx)       │  - Isolated per transaction
└────────┬────────┘  - Discarded on failure
         │ write()
         ▼
┌─────────────────┐
│  CacheGlobal    │  Block-level unified cache
│  (shared)       │  - Pending cache (uncommitted)
└────────┬────────┘  - Memory cache (committed)
         │          - Database fallback
         │
         ▼
┌─────────────────┐
│  CacheDB        │  Database manager with rollback
│  (persistent)   │  - Global DB + Program DBs
└─────────────────┘  - Rollback snapshots
                      - Transaction safety
```

## Entry Types

- **Scalar**: Single value storage
- **SubsetUnsorted**: Unsorted key-value collection (efficient for point lookups)
- **SubsetSorted**: Sorted key-value collection (required for range queries)

The separation between sorted and unsorted types avoids unnecessary sorting overhead when range queries are not needed.

## Rollback Mechanism

Instead of storing full state snapshots (which would be too large), the system stores only the old values of keys that were modified in each block. This enables efficient block-level rollback while minimizing storage requirements.
