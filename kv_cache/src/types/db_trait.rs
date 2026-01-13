#![allow(clippy::type_complexity)]

/// Database abstraction trait for persistent key-value storage.
///
/// Implement this trait to provide a custom database backend for the cache system.
/// The cache supports any database that can provide transactions with read/write actions.
///
/// # Example Implementation
///
/// ```ignore
/// impl DataBase for MyDatabase {
///     type Action<'a> = MyWriteAction<'a>;
///     type Transaction<'a> = MyTransaction<'a>;
///
///     fn open(config: &[u8]) -> Result<Self, String> {
///         // Initialize your database
///     }
///
///     fn tx_begin<'a>(&'a self) -> Result<Self::Transaction<'a>, String> {
///         // Begin a new transaction
///     }
/// }
/// ```
pub trait DataBase: Sized {
    type Action<'a>: WriteAction + 'a
    where
        Self: 'a;
    type Transaction<'a>: Transaction + 'a
    where
        Self: 'a;

    fn open(open_config: &[u8]) -> Result<Self, String>;
    fn tx_begin<'a>(&'a self) -> Result<Self::Transaction<'a>, String>;
}

/// Trait for read operations on the database.
///
/// Provides methods for point lookups and range queries.
/// All range query methods return key-value pairs matching the specified criteria.
pub trait ReadAction {
    /// Gets a value by key. Returns `None` if the key doesn't exist.
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, String>;

    fn range_begin_with(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_between(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_eq(
        &mut self,
        prefix: &[u8],
        key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_ne(
        &mut self,
        prefix: &[u8],
        comp_target: &[u8],
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_le(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_lt(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_ge(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_gt(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;
}

/// Trait for write operations on the database.
///
/// Extends `ReadAction` with methods for modifying data.
pub trait WriteAction: ReadAction {
    /// Stores a key-value pair in the database.
    fn put(&mut self, key: &[u8], val: &[u8]) -> Result<(), String>;
    /// Deletes a key from the database.
    fn delete(&mut self, key: &[u8]) -> Result<(), String>;
}

/// Trait for database transactions.
///
/// Extends `WriteAction` with commit/rollback semantics for atomic operations.
/// Transactions must either be committed or rolled back explicitly.
pub trait Transaction: WriteAction {
    /// Commits all changes made within the transaction.
    fn commit(self) -> Result<(), String>;
    /// Discards all changes made within the transaction.
    fn rollback(self) -> Result<(), String>;
}
