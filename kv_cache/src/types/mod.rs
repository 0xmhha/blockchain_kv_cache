mod db_trait;
mod entry;
mod error;

pub use db_trait::*;
pub use entry::*;
pub use error::*;

// ============================================================================
// Size Constants
// ============================================================================

/// Size of program address in bytes (10 bytes)
pub const PROGRAM_ADDR_SIZE: usize = 10;
/// Size of block number in bytes (u64 = 8 bytes)
pub const BLOCK_NUM_SIZE: usize = 8;
/// Size of key type tag in bytes
pub const DB_KEY_TAG_SIZE: usize = 1;
/// Size of key length field in bytes (u32 = 4 bytes)
pub const DB_KEY_LEN_SIZE: usize = 4;
/// Size of database key header (tag + length = 5 bytes)
pub const DB_KEY_HEADER_SIZE: usize = DB_KEY_TAG_SIZE + DB_KEY_LEN_SIZE;

// ============================================================================
// Type Aliases
// ============================================================================

/// Type alias for key-value pairs used in range queries and subset operations.
/// Each pair consists of (sub_key, value) where both are byte vectors.
pub type KeyValuePairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Type alias for decoded database key components.
/// Contains (key_type, main_key, optional_sub_key).
pub type DecodedKey = (u8, Vec<u8>, Option<Vec<u8>>);

/// Type alias for program map used in transaction commit.
/// Maps program ID to its key-value pairs.
pub type ProgramMap = std::collections::HashMap<[u8; PROGRAM_ADDR_SIZE], KeyValuePairs>;