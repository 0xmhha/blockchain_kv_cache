//! # Blockchain KV Cache
//!
//! A high-performance, multi-layer key-value caching system designed for blockchain applications.
//!
//! ## Architecture
//!
//! The cache system consists of three layers:
//!
//! - **[`CacheLocal`]**: Transaction-isolated local cache for pending changes
//! - **[`CacheGlobal`]**: Shared memory cache with LRU eviction
//! - **Database**: Persistent storage backend (user-provided via [`types::DataBase`] trait)
//!
//! ## Features
//!
//! - **Multi-layer caching**: Fast reads from memory with database persistence
//! - **Transaction isolation**: Local caches prevent interference between concurrent operations
//! - **LRU eviction**: Automatic memory management via [`LruTracker`]
//! - **Metrics tracking**: Performance monitoring via [`CacheMetrics`]
//! - **Block-level rollback**: State restoration for blockchain reorganization
//! - **Sorted and unsorted subsets**: Support for both map types
//!
//! ## Usage Example
//!
//! ```ignore
//! use kv_cache::{CacheDB, CacheGlobal, CacheLocal};
//!
//! // Initialize with your database implementation
//! let cache_db = CacheDB::<YourDB>::new(&config)?;
//! let cache_global = CacheGlobal::new(cache_db);
//! let cache_local = CacheLocal::new(cache_global.clone());
//!
//! // Use local cache for transaction-isolated operations
//! cache_local.set(&key, &value)?;
//! let value = cache_local.get(&key)?;
//! ```

pub mod db;
pub mod global;
pub mod local;
pub mod lru;
pub mod metrics;
pub mod rollback;
pub mod types;

pub use db::CacheDB;
pub use global::CacheGlobal;
pub use local::CacheLocal;
pub use lru::LruTracker;
pub use metrics::{CacheMetrics, MetricsSnapshot};
pub use types::{
    CacheEntry, CacheError, DataBase, KeyValuePairs,
    // Size constants
    BLOCK_NUM_SIZE, DB_KEY_HEADER_SIZE, DB_KEY_LEN_SIZE, DB_KEY_TAG_SIZE, PROGRAM_ADDR_SIZE,
};
