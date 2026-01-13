use std::{collections::HashMap, fmt::Debug, sync::Arc};

use borsh::{BorshDeserialize, BorshSerialize};
use scc::HashMap as SccHashMap;
use sorted_map::SortedMap;
use tracing::{debug, info, instrument, warn};

use crate::{rollback::Rollback, types::*};

// ============================================================================
// System Keys
// ============================================================================

/// System keys for rollback and transaction management
pub const DEF_KEY_BLOCK_NUM: &[u8] = b"system:block_num";
/// Transaction active flag stored in global DB to detect incomplete commits
pub const DEF_KEY_TX_ACTIVE: &[u8] = b"system:tx_active";
pub const DEF_KEY_PROGRAM_LIST: &[u8] = b"system:program_list";
pub const DEF_KEY_MAP_PROGRAM_META: &[u8] = b"system:program_meta";
/// Global database address (all zeros)
pub const DEF_ADDR_GLOBAL: &[u8; PROGRAM_ADDR_SIZE] = &[0; PROGRAM_ADDR_SIZE];

/// Base database structure that combines a database instance with rollback management.
///
/// Each database (global or program-specific) has its own rollback instance to manage block-level state restoration.
#[derive(Debug)]
pub struct DbBase<T: DataBase> {
    pub db: Arc<T>,
    pub rollback: Rollback,
}

impl<T: DataBase> DbBase<T> {
    pub fn new(db: Arc<T>) -> Self {
        Self {
            db,
            rollback: Rollback::new(),
        }
    }
}

#[derive(Debug)]
pub struct ProgramKey {
    pub addr_program: [u8; PROGRAM_ADDR_SIZE],
    pub key: Vec<u8>,
}

/// Database manager that coordinates multiple databases and rollback functionality.
///
/// `CacheDB` serves a critical role beyond simply connecting to the global cache:
/// it manages rollback structures for each database to enable block-level rollback operations.
/// This is essential for maintaining data consistency in blockchain systems.
///
/// **Database Separation:**
/// The system separates databases by program address to prevent a single database from growing too large.
/// This separation reduces file and I/O costs for underlying storage engines like RocksDB, as each program's data is stored in separate files.
///
/// **Transaction Safety with `tx_active` Flag:**
/// When multiple databases are involved, even if each database supports transactions, there's a risk that a common transaction spanning multiple databases might not be fully committed if the program terminates unexpectedly during commit.
///
/// To mitigate this risk, the `tx_active` flag is stored in the global database's rollback key space.
/// The commit process:
/// 1. Sets `tx_active` to 1 before starting commits
/// 2. Commits changes to all affected databases (global and program-specific)
/// 3. Sets `tx_active` to 0 after all commits complete
///
/// On initialization, if `tx_active` is still 1, it indicates an incomplete commit, and the system automatically rolls back all databases to the previous block state.
pub struct CacheDB<T: DataBase> {
    /// Global database with rollback management
    db_global: DbBase<T>,
    /// Program-specific databases, keyed by program address
    db_programs: HashMap<[u8; PROGRAM_ADDR_SIZE], DbBase<T>>,
    /// Maximum number of rollback snapshots to retain
    max_snapshots: u64,

    /// Current block number
    block_num_now: u64,
    /// In-memory flag indicating if a transaction is currently active
    is_tx_active: bool,
    /// Temporary cache for transaction changes before commit
    map_tx_kv: SccHashMap<Vec<u8>, CacheEntry>,
}

impl<T: DataBase> CacheDB<T> {
    pub fn new(db_global: Arc<T>, max_snapshots: u64) -> Self {
        let db_base_global = DbBase::new(db_global);

        Self {
            db_global: db_base_global,
            db_programs: HashMap::new(),
            max_snapshots,
            block_num_now: 0,
            is_tx_active: false,
            map_tx_kv: SccHashMap::new(),
        }
    }

    /// Initializes the database system by loading state and checking for incomplete transactions.
    ///
    /// This method:
    /// 1. Loads the current block number
    /// 2. Initializes rollback structures for global and program databases
    /// 3. Checks the `tx_active` flag and rolls back if an incomplete commit is detected
    #[instrument(skip(self), level = "info")]
    pub fn init(&mut self) -> Result<u64, CacheError> {
        info!("Initializing CacheDB");
        let db_global = self.db_global.db.clone();

        let mut transaction = db_global
            .tx_begin()
            .map_err(CacheError::DBInitTxBeginFail)?;

        self.init_sub(&mut transaction)?;

        transaction
            .commit()
            .map_err(CacheError::DBInitTxCommitFail)?;

        Ok(self.block_num_now)
    }

    fn init_sub(&mut self, transaction: &mut dyn Transaction) -> Result<(), CacheError> {
        let program_meta_key = TDBKey::program_meta_encode();

        // Get block number from database
        let block_num_bytes = transaction
            .get(DEF_KEY_BLOCK_NUM)
            .map_err(CacheError::DBInitGetBlockNumFail)?;

        if block_num_bytes.is_none() {
            return Ok(());
        }

        // Save block number to memory
        let block_bytes = block_num_bytes.unwrap();
        let block_arr: [u8; BLOCK_NUM_SIZE] = block_bytes
            .try_into()
            .map_err(|_| CacheError::InvalidBlockNumber("Invalid block number byte length".into()))?;
        self.block_num_now = u64::from_be_bytes(block_arr);
        if self.block_num_now == 0 {
            return Ok(());
        }

        // Initialize rollback structure for global database
        self.db_global
            .rollback
            .init(transaction, self.max_snapshots)
            .map_err(CacheError::DBInitRollbackInitFail)?;

        // Load program metadata
        let program_meta_bytes = transaction
            .get(&program_meta_key)
            .map_err(CacheError::DBInitGetProgramMetaFail)?;

        // Open program databases and initialize their rollback structures
        if let Some(bytes) = program_meta_bytes {
            let program_meta = TProgramMeta::decode(&bytes)?;

            for (addr_program, config) in program_meta.map.iter() {
                let db_program = T::open(config).map_err(CacheError::DBInitOpenFail)?;
                let db = Arc::new(db_program);
                let mut db_base = DbBase::new(db);

                let mut tx = db_base
                    .db
                    .tx_begin()
                    .map_err(CacheError::DBInitTxBeginFail)?;

                db_base
                    .rollback
                    .init(&mut tx, self.max_snapshots)
                    .map_err(CacheError::DBInitRollbackInitFail)?;

                tx.commit().map_err(CacheError::DBInitTxCommitFail)?;

                self.db_programs.insert(*addr_program, db_base);
            }
        }

        // Check transaction active flag: if set, indicates incomplete commit
        let tx_active_bytes = transaction
            .get(DEF_KEY_TX_ACTIVE)
            .map_err(CacheError::DBInitGetTxActiveFail)?;
        if tx_active_bytes.is_none() || tx_active_bytes.unwrap() == [0] {
            return Ok(());
        }

        // Rollback all databases to previous block due to incomplete commit
        let prev_block_num = self
            .block_num_now
            .checked_sub(1)
            .ok_or_else(|| CacheError::InvalidBlockNumber("Block number underflow".into()))?;
        self.tx_rollback_sub(prev_block_num)?;

        Ok(())
    }

    pub fn db_read<'a>(
        &'a mut self,
        program_addr: &[u8; PROGRAM_ADDR_SIZE],
    ) -> Result<Option<Box<dyn ReadAction + 'a>>, CacheError> {
        let db_base_opt = self.find_db(program_addr)?;
        if db_base_opt.is_none() {
            return Ok(None);
        }

        let db_base = db_base_opt.unwrap();
        db_base
            .db
            .tx_begin()
            .map(|tx| Some(Box::new(tx) as Box<dyn ReadAction + 'a>))
            .map_err(CacheError::DBReadTxBeginFail)
    }

    /// Begins a new transaction for the next block.
    ///
    /// Increments the block number and prepares the transaction cache.
    /// The `tx_active` flag in the database is set during commit, not here.
    #[instrument(skip(self), level = "debug")]
    pub fn tx_begin(&mut self) -> Result<(), CacheError> {
        if self.is_tx_active {
            warn!("Transaction already active");
            return Err(CacheError::DBTxBeginTxAlreadyActive);
        }

        self.block_num_now = self
            .block_num_now
            .checked_add(1)
            .ok_or_else(|| CacheError::InvalidBlockNumber("Block number overflow".into()))?;
        self.map_tx_kv.clear_sync();

        self.is_tx_active = true;
        debug!(block_num = self.block_num_now, "Transaction started");

        Ok(())
    }

    pub fn tx_set_scalar(&mut self, key: Vec<u8>, val: Vec<u8>) -> Result<(), CacheError> {
        // If the main key already exists and the type is not Scalar, return an error
        if let Some(entry) = self.map_tx_kv.get_sync(&key) {
            if !matches!(entry.get(), CacheEntry::Scalar(_)) {
                return Err(CacheError::DBTxSetScalarInvalidType);
            }
        }

        // Save to cache
        self.map_tx_kv.upsert_sync(key, CacheEntry::Scalar(val));
        Ok(())
    }

    pub fn tx_set_sub(
        &mut self,
        main_key: Vec<u8>,
        sub_key: Vec<u8>,
        value: Vec<u8>,
        is_sorted: bool,
    ) -> Result<(), CacheError> {
        if self.map_tx_kv.get_sync(&main_key).is_none() {
            // Check if the program exists (do not read value)
            let program_key = TDBKey::program_decode(&main_key)?;
            // Check if the program exists: find_db is enough. (Avoid read transaction overhead)
            if self.find_db(&program_key.addr_program)?.is_none() {
                return Err(CacheError::DBTxSetSubNotFoundDB(format!(
                    "addr_program: {:?}",
                    program_key.addr_program
                )));
            }

            // Initialize empty map based on request type
            if is_sorted {
                self.map_tx_kv.upsert_sync(
                    main_key.clone(),
                    CacheEntry::SubsetSorted(Arc::new(SortedMap::new())),
                );
            } else {
                self.map_tx_kv.upsert_sync(
                    main_key.clone(),
                    CacheEntry::SubsetUnsorted(Arc::new(SccHashMap::new())),
                );
            }
        }

        // Save to cache
        let entry = self
            .map_tx_kv
            .get_sync(&main_key)
            .ok_or(CacheError::DBTxSetSubInvalidType)?;

        match entry.get() {
            CacheEntry::SubsetSorted(sm) if is_sorted => {
                sm.set(sub_key, value);
                Ok(())
            }
            CacheEntry::SubsetUnsorted(hm) if !is_sorted => {
                hm.upsert_sync(sub_key, value);
                Ok(())
            }
            _ => Err(CacheError::DBTxSetSubInvalidType),
        }
    }

    /// Commits transaction changes to all databases with transaction safety.
    ///
    /// This method implements a two-phase commit pattern:
    /// 1. Sets `tx_active` flag to 1 in global DB
    /// 2. Commits changes to all affected databases (global and program-specific)
    /// 3. Sets `tx_active` flag to 0 after successful completion
    ///
    /// If the program terminates between steps 1 and 3, the `tx_active` flag will remain 1, and the next initialization will detect and roll back all databases to the previous block state.
    #[instrument(skip(self), level = "info")]
    pub fn tx_commit(&mut self) -> Result<ProgramMap, CacheError> {
        if !self.is_tx_active {
            warn!("No active transaction to commit");
            return Err(CacheError::DBTxCommitTxNotActive);
        }
        info!(block_num = self.block_num_now, "Committing transaction");

        let mut program_map: ProgramMap = HashMap::new();
        let block_num = self.block_num_now;
        let program_list_key = TDBKey::program_list_encode(block_num);

        // Group key-value changes by program address
        {
            let mut current = self.map_tx_kv.begin_sync();
            while let Some(entry) = current {
                let key = entry.key().clone();
                let cache_entry = entry.get().clone();
                let program_key = TDBKey::program_decode(&key)?;

                let kv_list = program_map.entry(program_key.addr_program).or_default();
                match cache_entry {
                    CacheEntry::Scalar(value) => {
                        let db_key = TDBKey::db_encode(DEF_KEY_TAG_SCALAR, &program_key.key, None);
                        kv_list.push((db_key, value));
                    }
                    CacheEntry::SubsetUnsorted(hashmap) => {
                        let mut current_inner = hashmap.begin_sync();
                        while let Some(entry) = current_inner {
                            let sub_key = entry.key();
                            let value = entry.get();

                            let db_key = TDBKey::db_encode(
                                DEF_KEY_TAG_SUBSET_UNSORTED,
                                &program_key.key,
                                Some(sub_key),
                            );

                            kv_list.push((db_key, value.to_vec()));
                            current_inner = entry.next_sync();
                        }
                    }
                    CacheEntry::SubsetSorted(skipmap) => {
                        for entry in skipmap.iter() {
                            let sub_key = entry.key();
                            let value = entry.value();

                            let db_key = TDBKey::db_encode(
                                DEF_KEY_TAG_SUBSET_SORTED,
                                &program_key.key,
                                Some(sub_key),
                            );

                            kv_list.push((db_key, value.to_vec()));
                        }
                    }
                    CacheEntry::None => {}
                }

                current = entry.next_sync();
            }
        }

        // Phase 1: Set transaction active flag and update global metadata
        let program_addr_list: Vec<[u8; PROGRAM_ADDR_SIZE]> = program_map.keys().copied().collect();
        let program_addr_list_bytes: Vec<u8> = borsh::to_vec(&program_addr_list)
            .map_err(|e| CacheError::SerializationFailed(e.to_string()))?;

        let mut tx = self
            .db_global
            .db
            .tx_begin()
            .map_err(CacheError::DBCommitTxBeginFail)?;

        // Set transaction active flag
        tx.put(DEF_KEY_TX_ACTIVE, &[1])
            .map_err(CacheError::DBCommitTxActiveSetActiveFail)?;

        // Update block number
        tx.put(DEF_KEY_BLOCK_NUM, &self.block_num_now.to_be_bytes())
            .map_err(CacheError::DBCommitBlockNumSetFail)?;

        // Store list of program addresses modified in this block
        tx.put(&program_list_key, &program_addr_list_bytes)
            .map_err(CacheError::DBCommitKVSetFail)?;

        tx.commit()
            .map_err(CacheError::DBCommitTxCommitFail)?;

        // Phase 2: Commit changes to each program database with rollback tracking
        for (addr_program, kv_list) in program_map.iter_mut() {
            let db_base = self.find_db(addr_program)?.unwrap();

            let mut tx = db_base
                .db
                .tx_begin()
                .map_err(CacheError::DBCommitTxBeginFail)?;

            // Begin rollback snapshot for this block
            db_base.rollback.begin(block_num);
            for (key, value) in kv_list {
                // Save old value for rollback before updating
                let old_value = tx.get(key).map_err(CacheError::DBCommitKVGetFail)?;

                db_base
                    .rollback
                    .save(key.clone(), old_value)
                    .map_err(CacheError::DBCommitRollbackSaveFail)?;

                tx.put(key, value)
                    .map_err(CacheError::DBCommitKVSetFail)?;
            }

            // Commit rollback snapshot
            db_base
                .rollback
                .commit(&mut tx)
                .map_err(CacheError::DBCommitRollbackCommitFail)?;

            tx.commit()
                .map_err(CacheError::DBCommitTxCommitFail)?;
        }

        // Phase 3: Clear transaction active flag after all commits succeed
        let mut tx = self
            .db_global
            .db
            .tx_begin()
            .map_err(CacheError::DBCommitTxBeginFail)?;

        // Clear transaction active flag (indicates successful completion)
        tx.put(DEF_KEY_TX_ACTIVE, &[0])
            .map_err(CacheError::DBCommitTxActiveSetInactiveFail)?;

        tx.commit()
            .map_err(CacheError::DBCommitTxCommitFail)?;

        self.is_tx_active = false;
        self.map_tx_kv.clear_sync();
        Ok(program_map)
    }

    /// Rolls back to a target block number across all databases.
    ///
    /// Processes blocks in reverse order, restoring old values from rollback snapshots for each affected database (global and program-specific).
    pub fn tx_rollback(
        &mut self,
        target_block_num: u64,
    ) -> Result<SccHashMap<Vec<u8>, CacheEntry>, CacheError> {
        if target_block_num > self.block_num_now {
            return Err(CacheError::DBTxRollbackTargetBlockNumGreaterThanNow);
        }

        let cache_rollback_map: SccHashMap<Vec<u8>, CacheEntry> = SccHashMap::new();

        // Process blocks in reverse order (newest first)
        for block_num in (target_block_num..=self.block_num_now).rev() {
            let program_kv_map = self.tx_rollback_sub(block_num)?;

            // If there are duplicate keys, overwrite with the oldest value
            let mut current_entry = program_kv_map.begin_sync();
            while let Some(entry) = current_entry {
                let main_key = entry.key();
                let value = entry.get();

                if self.map_tx_kv.get_sync(main_key).is_none() {
                    self.map_tx_kv.upsert_sync(main_key.clone(), value.clone());
                } else {
                    let entry = self.map_tx_kv.get_sync(main_key).unwrap();
                    let cache_entry = entry.get();
                    match cache_entry {
                        CacheEntry::Scalar(val) => {
                            self.map_tx_kv
                                .upsert_sync(main_key.clone(), CacheEntry::Scalar(val.clone()));

                            cache_rollback_map
                                .upsert_sync(main_key.clone(), CacheEntry::Scalar(val.clone()));
                        }
                        CacheEntry::SubsetUnsorted(hashmap) => {
                            let mut current_inner = hashmap.begin_sync();
                            while let Some(entry_inner) = current_inner {
                                let sub_key = entry_inner.key();
                                let val = entry_inner.get();
                                hashmap.upsert_sync(sub_key.clone(), val.clone());

                                current_inner = entry_inner.next_sync();
                            }

                            cache_rollback_map.upsert_sync(
                                main_key.clone(),
                                CacheEntry::SubsetUnsorted(hashmap.clone()),
                            );
                        }
                        CacheEntry::SubsetSorted(skipmap) => {
                            for entry in skipmap.iter() {
                                let sub_key = entry.key();
                                let val = entry.value();
                                skipmap.set(sub_key.clone(), val.clone());
                            }

                            cache_rollback_map.upsert_sync(
                                main_key.clone(),
                                CacheEntry::SubsetSorted(skipmap.clone()),
                            );
                        }
                        CacheEntry::None => {
                            self.map_tx_kv
                                .upsert_sync(main_key.clone(), CacheEntry::None);
                            cache_rollback_map.upsert_sync(main_key.clone(), CacheEntry::None);
                        }
                    }
                }

                current_entry = entry.next_sync();
            }
        }

        Ok(cache_rollback_map)
    }

    fn tx_rollback_sub(
        &mut self,
        target_block_num: u64,
    ) -> Result<SccHashMap<Vec<u8>, CacheEntry>, CacheError> {
        self.block_num_now = target_block_num;

        let cache_rollback_map: SccHashMap<Vec<u8>, CacheEntry> = SccHashMap::new();

        let program_addr_list = self.get_program_list(target_block_num)?;
        for addr_program in program_addr_list {
            let db_base = self.find_db(&addr_program)?.unwrap();

            let mut tx = db_base
                .db
                .tx_begin()
                .map_err(CacheError::DBTxRollbackTxBeginFail)?;

            let snapshot_opt = db_base
                .rollback
                .rollback(&mut tx, target_block_num)
                .map_err(CacheError::DBTxRollbackRestoreRollbackFail)?;

            if let Some(snapshot) = snapshot_opt {
                for (db_key, db_val_opt) in snapshot.map_kv.iter() {
                    // Convert DB Key to CacheKey (exclude tag, then Program address + Key)
                    let (tag, key, sub_key_opt) = TDBKey::db_decode(db_key)?;

                    // Create main key ( Program address + Key )
                    let main_key = TDBKey::program_encode(&addr_program, &key);

                    // Process by tag
                    match tag {
                        DEF_KEY_TAG_SCALAR => {
                            if db_val_opt.is_none() {
                                cache_rollback_map.upsert_sync(main_key, CacheEntry::None);
                            } else {
                                let db_val = db_val_opt.clone().unwrap();
                                cache_rollback_map
                                    .upsert_sync(main_key, CacheEntry::Scalar(db_val));
                            }
                        }
                        DEF_KEY_TAG_SUBSET_SORTED => {
                            let sub_key = sub_key_opt
                                .ok_or(CacheError::DBTxRollbackMissingSubKey)?;
                            let val = db_val_opt
                                .clone()
                                .ok_or(CacheError::DBTxRollbackMissingValue)?;

                            if cache_rollback_map.get_sync(&main_key).is_none() {
                                let sorted_map = SortedMap::new();
                                sorted_map.set(sub_key, val);

                                cache_rollback_map.upsert_sync(
                                    main_key,
                                    CacheEntry::SubsetSorted(Arc::new(sorted_map)),
                                );
                            } else {
                                let entry = cache_rollback_map.get_sync(&main_key).unwrap();
                                let cache_entry = entry.get();
                                match cache_entry {
                                    CacheEntry::SubsetSorted(sorted_map) => {
                                        sorted_map.set(sub_key, val);
                                    }
                                    _ => return Err(
                                        CacheError::DBTxRollbackRestoreRollbackNotMatchEntryKind,
                                    )?,
                                }
                            }
                        }
                        DEF_KEY_TAG_SUBSET_UNSORTED => {
                            let sub_key = sub_key_opt
                                .ok_or(CacheError::DBTxRollbackMissingSubKey)?;
                            let val = db_val_opt
                                .clone()
                                .ok_or(CacheError::DBTxRollbackMissingValue)?;

                            if cache_rollback_map.get_sync(&main_key).is_none() {
                                let hashmap = SccHashMap::new();
                                hashmap.upsert_sync(sub_key, val);

                                cache_rollback_map.upsert_sync(
                                    main_key,
                                    CacheEntry::SubsetUnsorted(Arc::new(hashmap)),
                                );
                            } else {
                                let entry = cache_rollback_map.get_sync(&main_key).unwrap();
                                let cache_entry = entry.get();

                                match cache_entry {
                                    CacheEntry::SubsetUnsorted(hashmap) => {
                                        hashmap.upsert_sync(sub_key, val);
                                    }
                                    _ => return Err(
                                        CacheError::DBTxRollbackRestoreRollbackNotMatchEntryKind,
                                    )?,
                                }
                            }
                        }
                        _ => return Err(CacheError::DBTxRollbackRestoreRollbackNotMatchEntryKind)?,
                    }
                }
            }

            tx.commit()
                .map_err(CacheError::DBTxRollbackTxCommitFail)?;
        }

        // Update global metadata after rollback
        let mut tx = self
            .db_global
            .db
            .tx_begin()
            .map_err(CacheError::DBTxRollbackTxBeginFail)?;

        // Update block number to target
        tx.put(DEF_KEY_BLOCK_NUM, &target_block_num.to_be_bytes())
            .map_err(CacheError::DBTxRollbackBlockNumSetFail)?;

        // Clear transaction active flag
        tx.put(DEF_KEY_TX_ACTIVE, &[0])
            .map_err(CacheError::DBTxRollbackTxActiveSetInactiveFail)?;

        // Delete program list for rolled-back blocks
        let program_list_key = TDBKey::program_list_encode(target_block_num);
        tx.delete(&program_list_key)
            .map_err(CacheError::DBTxRollbackKVDeleteFail)?;

        tx.commit()
            .map_err(CacheError::DBTxRollbackTxCommitFail)?;

        // Reset transaction state
        self.is_tx_active = false;
        self.map_tx_kv.clear_sync();

        Ok(cache_rollback_map)
    }

    fn find_db(&mut self, addr_program: &[u8; PROGRAM_ADDR_SIZE]) -> Result<Option<&mut DbBase<T>>, CacheError> {
        if addr_program == DEF_ADDR_GLOBAL {
            return Ok(Some(&mut self.db_global));
        }

        if !self.is_db_opened(addr_program)? {
            return Ok(None);
        }

        Ok(self.db_programs.get_mut(addr_program))
    }

    fn is_db_opened(&mut self, addr_program: &[u8; PROGRAM_ADDR_SIZE]) -> Result<bool, CacheError> {
        if self.db_programs.contains_key(addr_program) {
            return Ok(true);
        }

        let db_config_opt: Option<Vec<u8>> = {
            let mut action = self
                .db_global
                .db
                .tx_begin()
                .map_err(CacheError::DBFindDBTxBeginFail)?;

            Self::find_db_sub(&mut action, addr_program)?
        };

        let Some(db_config) = db_config_opt else {
            return Ok(false);
        };

        let db = T::open(&db_config).map_err(CacheError::DBFindDBOpenFail)?;
        let db_base = DbBase::new(Arc::new(db));
        self.db_programs.insert(*addr_program, db_base);

        Ok(true)
    }

    fn find_db_sub<Action: Transaction>(
        action: &mut Action,
        addr_program: &[u8; PROGRAM_ADDR_SIZE],
    ) -> Result<Option<Vec<u8>>, CacheError> {
        let program_meta_key = TDBKey::program_meta_encode();

        let program_meta_opt = action
            .get(&program_meta_key)
            .map_err(CacheError::DBFindDBKVGetFail)?;

        let Some(meta_bytes) = program_meta_opt else {
            return Ok(None);
        };

        let program_meta = TProgramMeta::decode(&meta_bytes)?;

        Ok(program_meta.get(addr_program)) // Option<Vec<u8>>
    }

    fn get_program_list(&mut self, target_block_num: u64) -> Result<Vec<[u8; PROGRAM_ADDR_SIZE]>, CacheError> {
        // Get list of programs to rollback
        let program_list_key = TDBKey::program_list_encode(target_block_num);
        let program_list_opt = {
            let mut tx = self
                .db_global
                .db
                .tx_begin()
                .map_err(CacheError::DBTxRollbackTxBeginFail)?;

            tx.get(&program_list_key)
                .map_err(CacheError::DBTxRollbackKVGetFail)?
        };

        if program_list_opt.is_none() {
            return Ok(Vec::new());
        }

        let program_addr_list: Vec<[u8; PROGRAM_ADDR_SIZE]> = borsh::from_slice(&program_list_opt.unwrap())
            .map_err(|e| CacheError::DeserializationFailed(e.to_string()))?;

        Ok(program_addr_list)
    }
}

/// Database key encoding/decoding utilities.
///
/// Handles conversion between program-level keys and database-level keys including encoding of entry type tags and program addresses.
pub struct TDBKey;
impl TDBKey {
    /// Encodes a key for database storage.
    ///
    /// Format: [tag][main_len:4 bytes][main_key][sub_key?]
    pub fn db_encode(tag: u8, main_key: &[u8], sub_key_opt: Option<&[u8]>) -> Vec<u8> {
        let mut key =
            Vec::with_capacity(1 + 4 + main_key.len() + sub_key_opt.map_or(0, |s| s.len()));
        key.push(tag);

        // main_key length (4 bytes big-endian)
        let main_len = (main_key.len() as u32).to_be_bytes();
        key.extend_from_slice(&main_len);

        // main_key body
        key.extend_from_slice(main_key);

        // if sub_key exists, append directly
        if let Some(sub_key) = sub_key_opt {
            key.extend_from_slice(sub_key);
        }

        key
    }

    /// Decodes a database key.
    ///
    /// Returns: (tag, main_key, sub_key?)
    pub fn db_decode(key: &[u8]) -> Result<DecodedKey, CacheError> {
        if key.len() < DB_KEY_HEADER_SIZE {
            return Err(CacheError::DBKeyDecodeInvalidLength);
        }

        let tag = key[0];
        let mut len_bytes = [0u8; DB_KEY_LEN_SIZE];
        len_bytes.copy_from_slice(&key[DB_KEY_TAG_SIZE..DB_KEY_HEADER_SIZE]);
        let main_len = u32::from_be_bytes(len_bytes) as usize;

        if key.len() < DB_KEY_HEADER_SIZE + main_len {
            return Err(CacheError::DBKeyDecodeInvalidLength);
        }

        let main_key = key[DB_KEY_HEADER_SIZE..DB_KEY_HEADER_SIZE + main_len].to_vec();
        let sub_key = if key.len() > DB_KEY_HEADER_SIZE + main_len {
            Some(key[DB_KEY_HEADER_SIZE + main_len..].to_vec())
        } else {
            None
        };

        Ok((tag, main_key, sub_key))
    }

    pub fn program_encode(program_addr: &[u8; PROGRAM_ADDR_SIZE], key: &[u8]) -> Vec<u8> {
        let mut encoded_key = Vec::new();
        encoded_key.extend_from_slice(program_addr);
        encoded_key.extend_from_slice(key);
        encoded_key
    }

    pub fn program_decode(program_addr_key: &[u8]) -> Result<ProgramKey, CacheError> {
        if program_addr_key.len() < PROGRAM_ADDR_SIZE {
            return Err(CacheError::InvalidKeyLength {
                expected: PROGRAM_ADDR_SIZE,
                actual: program_addr_key.len(),
            });
        }
        let addr_program: [u8; PROGRAM_ADDR_SIZE] = program_addr_key[0..PROGRAM_ADDR_SIZE]
            .try_into()
            .map_err(|_| CacheError::InvalidKeyLength {
                expected: PROGRAM_ADDR_SIZE,
                actual: program_addr_key.len(),
            })?;
        let key = program_addr_key[PROGRAM_ADDR_SIZE..].to_vec();
        Ok(ProgramKey { addr_program, key })
    }

    pub fn program_list_encode(block_num: u64) -> Vec<u8> {
        let mut key = Vec::new();
        key.push(DEF_KEY_TAG_SCALAR);
        key.extend_from_slice(DEF_KEY_PROGRAM_LIST);
        key.extend_from_slice(&block_num.to_be_bytes());
        key
    }

    pub fn program_meta_encode() -> Vec<u8> {
        DEF_KEY_MAP_PROGRAM_META.to_vec()
    }
}

/// Metadata structure storing program address to database configuration mappings.
///
/// Used to track which program addresses have associated databases and their configuration data for opening program-specific databases.
#[derive(BorshSerialize, BorshDeserialize)]
pub struct TProgramMeta {
    /// Map from program address (10 bytes) to database configuration
    pub map: HashMap<[u8; PROGRAM_ADDR_SIZE], Vec<u8>>,
}

impl Default for TProgramMeta {
    fn default() -> Self {
        Self::new()
    }
}

impl TProgramMeta {
    pub fn new() -> Self {
        Self {
            map: HashMap::new(),
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, CacheError> {
        borsh::to_vec(&self).map_err(|e| CacheError::SerializationFailed(e.to_string()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CacheError> {
        borsh::from_slice(bytes).map_err(|e| CacheError::ProgramMetaDecodeFail(e.to_string()))
    }

    pub fn add(&mut self, program_addr: [u8; PROGRAM_ADDR_SIZE], config: Vec<u8>) -> bool {
        // Check for duplicates
        if self.map.contains_key(&program_addr) {
            return false;
        }

        self.map.insert(program_addr, config);
        true
    }

    pub fn get(&self, program_addr: &[u8; PROGRAM_ADDR_SIZE]) -> Option<Vec<u8>> {
        self.map.get(program_addr).cloned()
    }
}
