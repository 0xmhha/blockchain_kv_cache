# Blockchain State Cache System

A high-performance, multi-layered key-value cache system designed for blockchain state machines (VM, Wasm, etc.) with efficient transaction isolation, block-level rollback, and database separation.

## Project Structure

This repository contains two main components:

### 1. [kv-cache](./kv_cache/) - Main Cache System
A production-ready blockchain state cache with:
- **Three-layer architecture**: Local (transaction-level) → Global (block-level) → Database (persistent)
- **Transaction isolation**: Per-transaction local caches that can be discarded on failure
- **Block-level rollback**: Efficient rollback using old-value snapshots
- **Database separation**: Program address-based separation for scalability
- **Transaction safety**: `tx_active` flag mechanism for crash recovery

### 2. [sorted-map](./sorted_map/) - Range Query Engine
A thread-safe sorted map implementation for efficient range queries:
- Prefix-based queries
- Bidirectional sorting (ASC/DESC)
- Pagination support
- Lock-free concurrency

## Key Features

- ✅ **Transaction Isolation**: Each transaction maintains isolated state
- ✅ **Efficient Rollback**: Only stores changed keys, not full snapshots
- ✅ **Range Queries**: Fast prefix-based and range queries via SortedMap
- ✅ **Thread-Safe**: Lock-free concurrent access
- ✅ **Crash Recovery**: Automatic recovery from incomplete commits
- ✅ **Scalable**: Program-based database separation

## Use Cases

This system is designed for:
- Blockchain node state management
- VM (Virtual Machine) state caching
- Wasm runtime state caching
- High-performance key-value stores requiring transaction isolation
- Systems requiring efficient block-level rollback
