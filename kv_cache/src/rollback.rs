use std::collections::{HashMap, VecDeque};
use std::fmt;

use borsh::{BorshDeserialize, BorshSerialize};

use crate::types::*;

pub const DEF_KEY_SNAPSHOT_INDEX: &[u8] = b"rollback_snapshot_index";
pub const DEF_PREFIX_SNAPSHOT: &[u8] = b"rollback_snapshot_";

#[derive(Debug)]
pub enum RollbackError {
    SnapshotIndexDecodeFail(String),
    SnapshotDecodeFail(String),
    SerializationFailed(String),

    InitGetSnapshotIndexFail(String),
    InitGetSnapshotFail(String),
    InitDeleteSnapshotFail(String),
    InitSetSnapshotIndexFail(String),

    SaveSnapshotDataEmpty,
    CommitSnapshotDataEmpty,
    CommitSetSnapshotFail(String),
    CommitGetSnapshotIndexFail(String),
    CommitDeleteSnapshotFail(String),
    CommitSetSnapshotIndexFail(String),

    RollbackSetKVFail(String),
    RollbackDeleteKVFail(String),
    RollbackGetSnapshotIndexFail(String),
    RollbackSetSnapshotIndexFail(String),
    RollbackDeleteSnapshotFail(String),
}

impl fmt::Display for RollbackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RollbackError::SerializationFailed(msg) => write!(f, "Serialization failed: {}", msg),
            _ => write!(f, "{:?}", self),
        }
    }
}

impl std::error::Error for RollbackError {}

#[derive(Debug, BorshSerialize, BorshDeserialize)]
pub struct SnapshotIndex {
    /// Sequence array that preserves the commit order of snapshots
    pub seq_list: Vec<u64>,
}

impl SnapshotIndex {
    pub fn new(seq_list: Vec<u64>) -> Self {
        SnapshotIndex { seq_list }
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, RollbackError> {
        let snapshot_index = borsh::from_slice(bytes)
            .map_err(|e| RollbackError::SnapshotIndexDecodeFail(e.to_string()))?;
        Ok(snapshot_index)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, RollbackError> {
        borsh::to_vec(self).map_err(|e| RollbackError::SerializationFailed(e.to_string()))
    }
}

/// Snapshot of key-value changes for a specific block.
///
/// Stores only the old values of keys that were modified in the block, rather than a full snapshot of all key-value pairs.
/// This approach is space-efficient since only changed keys are tracked.
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize)]
pub struct Snapshot {
    /// Block sequence number
    pub seq: u64,
    /// Map of changed keys to their old values (None if the key was newly created)
    pub map_kv: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

impl Snapshot {
    pub fn new(seq: u64, map_kv: HashMap<Vec<u8>, Option<Vec<u8>>>) -> Self {
        Snapshot { seq, map_kv }
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, RollbackError> {
        let snapshot = borsh::from_slice(bytes)
            .map_err(|e| RollbackError::SnapshotDecodeFail(e.to_string()))?;
        Ok(snapshot)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, RollbackError> {
        borsh::to_vec(self).map_err(|e| RollbackError::SerializationFailed(e.to_string()))
    }
}

/// Manages rollback snapshots for efficient block-level state restoration.
///
/// `Rollback` stores the old values of keys that were modified in each block, up to a configurable maximum number of snapshots.
/// This approach is more space-efficient than storing full key-value snapshots, which would be too large for practical use.
///
/// When rolling back to a target block number, snapshots are applied in reverse order (newest first), restoring each changed key to its old value in both the database and memory cache.
///
/// The rollback process:
/// 1. During block processing: `begin()` creates a snapshot, `save()` records old values for changed keys
/// 2. On commit: `commit()` persists the snapshot to the database
/// 3. On rollback: `rollback()` applies snapshots in reverse order to restore old values, then removes the rolled-back snapshots
#[derive(Debug)]
pub struct Rollback {
    /// In-memory snapshot queue that maintains commit order
    snapshot_list: VecDeque<Snapshot>,
    /// Maximum number of snapshots to retain (based on array length)
    max_snapshots: u64,
}

impl Default for Rollback {
    fn default() -> Self {
        Self::new()
    }
}

impl Rollback {
    pub fn new() -> Self {
        Rollback {
            snapshot_list: VecDeque::new(),
            max_snapshots: 0,
        }
    }

    /// Initializes the rollback system by loading snapshots from the database.
    ///
    /// Loads existing snapshots from the database, validates them, and enforces the maximum snapshot limit.
    /// Removes any missing snapshots from the index and deletes excess snapshots if the limit is exceeded.
    pub fn init(
        &mut self,
        write_action: &mut dyn WriteAction,
        max_snapshots: u64,
    ) -> Result<(), RollbackError> {
        self.max_snapshots = max_snapshots;
        self.snapshot_list.clear();

        // Load snapshot index from DB
        let index_bytes = write_action
            .get(DEF_KEY_SNAPSHOT_INDEX)
            .map_err(RollbackError::InitGetSnapshotIndexFail)?;

        let mut snapshot_index = if let Some(bytes) = index_bytes {
            SnapshotIndex::from_bytes(&bytes)?
        } else {
            SnapshotIndex::new(vec![])
        };

        // Change flag for DB write optimization
        let mut is_changed = false;

        // Load snapshots in index order
        let mut loaded_snapshots: VecDeque<Snapshot> = VecDeque::new();
        let mut valid_sequences: Vec<u64> = Vec::with_capacity(snapshot_index.seq_list.len());

        for &seq in snapshot_index.seq_list.iter() {
            let snapshot_key = self.encode_snapshot_key(seq);

            match write_action
                .get(&snapshot_key)
                .map_err(RollbackError::InitGetSnapshotFail)?
            {
                Some(snapshot_bytes) => {
                    loaded_snapshots.push_back(Snapshot::from_bytes(&snapshot_bytes)?);
                    valid_sequences.push(seq);
                }
                None => {
                    // Snapshot file missing → needs to be removed from index
                    is_changed = true;
                }
            }
        }

        // Remove excess snapshots from the front to meet capacity limit
        let mut excess_count = 0usize;
        if self.max_snapshots == 0 {
            // If 0, remove all (don't keep any)
            if !valid_sequences.is_empty() {
                is_changed = true;
            }
            excess_count = valid_sequences.len();
        } else if valid_sequences.len() as u64 > self.max_snapshots {
            is_changed = true;
            excess_count = valid_sequences.len() - self.max_snapshots as usize;
        }

        if excess_count > 0 {
            for _ in 0..excess_count {
                if let Some(removed_snapshot) = loaded_snapshots.pop_front() {
                    let key_to_delete = self.encode_snapshot_key(removed_snapshot.seq);
                    write_action
                        .delete(&key_to_delete)
                        .map_err(RollbackError::InitDeleteSnapshotFail)?;
                }
            }
            valid_sequences.drain(0..excess_count);
        }

        // Update memory
        self.snapshot_list = loaded_snapshots;

        // Update index if changed
        if snapshot_index.seq_list != valid_sequences {
            is_changed = true;
            snapshot_index.seq_list = valid_sequences;
        }

        // Save to DB only if changed
        if is_changed {
            write_action
                .put(DEF_KEY_SNAPSHOT_INDEX, &snapshot_index.to_bytes()?)
                .map_err(RollbackError::InitSetSnapshotIndexFail)?;
        }

        Ok(())
    }

    /// Begins tracking changes for a new block.
    ///
    /// Creates a new empty snapshot for the given block sequence number.
    /// Call `save()` to record old values for keys that are modified.
    pub fn begin(&mut self, seq: u64) {
        self.snapshot_list
            .push_back(Snapshot::new(seq, HashMap::new()));
    }

    /// Saves the old value of a key that is about to be modified.
    ///
    /// Records the previous value (or None if the key didn't exist) for a key that is being changed.
    /// This old value will be used during rollback to restore the key to its previous state.
    pub fn save(&mut self, key: Vec<u8>, old_value: Option<Vec<u8>>) -> Result<(), RollbackError> {
        let snapshot = self
            .snapshot_list
            .back_mut()
            .ok_or(RollbackError::SaveSnapshotDataEmpty)?;
        snapshot.map_kv.entry(key).or_insert(old_value);
        Ok(())
    }

    /// Commits the current snapshot to the database.
    ///
    /// Persists the snapshot (created by `begin()` and populated by `save()`) to the database and updates the snapshot index.
    /// Also removes any duplicate snapshots with the same sequence number and enforces the maximum snapshot limit by removing the oldest snapshots if necessary.
    pub fn commit(&mut self, write_action: &mut dyn WriteAction) -> Result<(), RollbackError> {
        let snapshot = self
            .snapshot_list
            .back()
            .ok_or(RollbackError::CommitSnapshotDataEmpty)?;

        // Persist snapshot data
        write_action
            .put(
                &self.encode_snapshot_key(snapshot.seq),
                &snapshot.to_bytes()?,
            )
            .map_err(RollbackError::CommitSetSnapshotFail)?;

        // Load snapshot index
        let index_bytes = write_action
            .get(DEF_KEY_SNAPSHOT_INDEX)
            .map_err(RollbackError::CommitGetSnapshotIndexFail)?;

        let mut snapshot_index = if let Some(bytes) = index_bytes {
            SnapshotIndex::from_bytes(&bytes)?
        } else {
            SnapshotIndex::new(vec![])
        };

        // Remove existing entry with same sequence and append to end (make it latest)
        snapshot_index.seq_list.retain(|&s| s != snapshot.seq);
        snapshot_index.seq_list.push(snapshot.seq);

        // Remove duplicate snapshots from memory if present
        if self.snapshot_list.len() > 1 {
            let last_sequence = snapshot.seq;
            let last_index = self.snapshot_list.len() - 1;

            // Remove duplicates from the front
            let mut index = 0usize;
            while index < last_index && index < self.snapshot_list.len() {
                if self.snapshot_list[index].seq == last_sequence {
                    self.snapshot_list.remove(index);
                    // After remove(), the next element moves to current index, so don't increment
                } else {
                    index += 1;
                }
            }
        }

        // Enforce capacity limit: remove oldest snapshots if exceeded
        while (snapshot_index.seq_list.len() as u64) > self.max_snapshots {
            if let Some(oldest_sequence) = snapshot_index.seq_list.first().cloned() {
                // Delete snapshot file from DB
                let snapshot_key = self.encode_snapshot_key(oldest_sequence);
                write_action
                    .delete(&snapshot_key)
                    .map_err(RollbackError::CommitDeleteSnapshotFail)?;

                // Remove from index
                snapshot_index.seq_list.remove(0);

                // Remove from memory
                if let Some(index) = self
                    .snapshot_list
                    .iter()
                    .position(|snap| snap.seq == oldest_sequence)
                {
                    self.snapshot_list.remove(index);
                }
            } else {
                break;
            }
        }

        // Save updated index
        write_action
            .put(DEF_KEY_SNAPSHOT_INDEX, &snapshot_index.to_bytes()?)
            .map_err(RollbackError::CommitSetSnapshotIndexFail)?;

        Ok(())
    }

    /// Rolls back to a target block number by restoring old values.
    ///
    /// This method processes snapshots in reverse order (newest first), applying the old values from each snapshot to restore the database and memory cache to the state at the target block number.
    ///
    /// For each snapshot with a sequence greater than `target_seq`:
    /// 1. Restores each changed key to its old value (or deletes it if it was new)
    /// 2. Removes the snapshot file from the database
    /// 3. Removes the snapshot from the index and memory
    ///
    /// Returns the latest remaining snapshot (if any) after rollback.
    pub fn rollback(
        &mut self,
        write_action: &mut dyn WriteAction,
        target_seq: u64,
    ) -> Result<Option<Snapshot>, RollbackError> {
        // Load snapshot index
        let index_bytes = write_action
            .get(DEF_KEY_SNAPSHOT_INDEX)
            .map_err(RollbackError::RollbackGetSnapshotIndexFail)?;

        let mut snapshot_index = if let Some(bytes) = index_bytes {
            SnapshotIndex::from_bytes(&bytes)?
        } else {
            SnapshotIndex::new(vec![])
        };

        let mut is_changed = false;

        // Process snapshots newer than target: restore old values and remove snapshots
        while let Some(latest_snapshot) = self.snapshot_list.back() {
            if latest_snapshot.seq > target_seq {
                let removed_snapshot = self.snapshot_list.pop_back().unwrap();

                // Restore old values for changed keys
                for (key, old_value) in removed_snapshot.map_kv.iter() {
                    if let Some(value) = old_value {
                        write_action
                            .put(key, value)
                            .map_err(RollbackError::RollbackSetKVFail)?;
                    } else {
                        // Key was newly created, delete it
                        write_action
                            .delete(key)
                            .map_err(RollbackError::RollbackDeleteKVFail)?;
                    }
                }

                // Delete snapshot file from DB
                let snapshot_key = self.encode_snapshot_key(removed_snapshot.seq);
                write_action
                    .delete(&snapshot_key)
                    .map_err(RollbackError::RollbackDeleteSnapshotFail)?;

                // Remove from index
                let previous_length = snapshot_index.seq_list.len();
                snapshot_index
                    .seq_list
                    .retain(|&seq| seq != removed_snapshot.seq);
                if snapshot_index.seq_list.len() != previous_length {
                    is_changed = true;
                }
            } else {
                break;
            }
        }

        // Save updated index if changed
        if is_changed {
            write_action
                .put(DEF_KEY_SNAPSHOT_INDEX, &snapshot_index.to_bytes()?)
                .map_err(RollbackError::RollbackSetSnapshotIndexFail)?;
        }

        // Return the latest remaining snapshot (if any)
        Ok(self.snapshot_list.back().cloned())
    }

    fn encode_snapshot_key(&self, seq: u64) -> Vec<u8> {
        let mut prefix = DEF_PREFIX_SNAPSHOT.to_vec();
        prefix.extend_from_slice(&seq.to_be_bytes());
        prefix
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ReadAction, WriteAction};
    use std::collections::HashMap as StdHashMap;

    /// Mock WriteAction for testing
    struct MockWriteAction {
        storage: StdHashMap<Vec<u8>, Vec<u8>>,
    }

    impl MockWriteAction {
        fn new() -> Self {
            Self {
                storage: StdHashMap::new(),
            }
        }

        fn get_value(&self, key: &[u8]) -> Option<Vec<u8>> {
            self.storage.get(key).cloned()
        }
    }

    impl ReadAction for MockWriteAction {
        fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
            Ok(self.storage.get(key).cloned())
        }

        fn range_begin_with(
            &mut self,
            _prefix: &[u8],
            _start_key: Option<&[u8]>,
            _next_key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }

        fn range_between(
            &mut self,
            _prefix: &[u8],
            _start_key: Option<&[u8]>,
            _end_key: Option<&[u8]>,
            _next_key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }

        fn range_eq(
            &mut self,
            _prefix: &[u8],
            _key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }

        fn range_ne(
            &mut self,
            _prefix: &[u8],
            _comp_target: &[u8],
            _next_key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }

        fn range_le(
            &mut self,
            _prefix: &[u8],
            _end_key: Option<&[u8]>,
            _next_key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }

        fn range_lt(
            &mut self,
            _prefix: &[u8],
            _end_key: Option<&[u8]>,
            _next_key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }

        fn range_ge(
            &mut self,
            _prefix: &[u8],
            _start_key: Option<&[u8]>,
            _next_key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }

        fn range_gt(
            &mut self,
            _prefix: &[u8],
            _start_key: Option<&[u8]>,
            _next_key: Option<&[u8]>,
            _is_asc: bool,
            _limit: Option<usize>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(vec![])
        }
    }

    impl WriteAction for MockWriteAction {
        fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), String> {
            self.storage.insert(key.to_vec(), value.to_vec());
            Ok(())
        }

        fn delete(&mut self, key: &[u8]) -> Result<(), String> {
            self.storage.remove(key);
            Ok(())
        }
    }

    #[test]
    fn test_snapshot_index_serialization() {
        let index = SnapshotIndex::new(vec![1, 2, 3, 4, 5]);
        let bytes = index.to_bytes().unwrap();
        let decoded = SnapshotIndex::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.seq_list, vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn test_snapshot_serialization() {
        let mut map_kv = HashMap::new();
        map_kv.insert(b"key1".to_vec(), Some(b"value1".to_vec()));
        map_kv.insert(b"key2".to_vec(), None);

        let snapshot = Snapshot::new(42, map_kv);
        let bytes = snapshot.to_bytes().unwrap();
        let decoded = Snapshot::from_bytes(&bytes).unwrap();

        assert_eq!(decoded.seq, 42);
        assert_eq!(decoded.map_kv.get(&b"key1".to_vec()), Some(&Some(b"value1".to_vec())));
        assert_eq!(decoded.map_kv.get(&b"key2".to_vec()), Some(&None));
    }

    #[test]
    fn test_rollback_default() {
        let rollback = Rollback::default();
        assert!(rollback.snapshot_list.is_empty());
        assert_eq!(rollback.max_snapshots, 0);
    }

    #[test]
    fn test_rollback_begin() {
        let mut rollback = Rollback::new();
        rollback.begin(1);
        assert_eq!(rollback.snapshot_list.len(), 1);
        assert_eq!(rollback.snapshot_list.back().unwrap().seq, 1);
    }

    #[test]
    fn test_rollback_save() {
        let mut rollback = Rollback::new();
        rollback.begin(1);

        rollback.save(b"key1".to_vec(), Some(b"old_value".to_vec())).unwrap();
        rollback.save(b"key2".to_vec(), None).unwrap();

        let snapshot = rollback.snapshot_list.back().unwrap();
        assert_eq!(snapshot.map_kv.len(), 2);
        assert_eq!(snapshot.map_kv.get(&b"key1".to_vec()), Some(&Some(b"old_value".to_vec())));
        assert_eq!(snapshot.map_kv.get(&b"key2".to_vec()), Some(&None));
    }

    #[test]
    fn test_rollback_save_no_snapshot_error() {
        let mut rollback = Rollback::new();
        let result = rollback.save(b"key1".to_vec(), Some(b"value".to_vec()));
        assert!(matches!(result, Err(RollbackError::SaveSnapshotDataEmpty)));
    }

    #[test]
    fn test_rollback_init_empty() {
        let mut rollback = Rollback::new();
        let mut mock = MockWriteAction::new();

        rollback.init(&mut mock, 10).unwrap();

        assert!(rollback.snapshot_list.is_empty());
        assert_eq!(rollback.max_snapshots, 10);
    }

    #[test]
    fn test_rollback_commit() {
        let mut rollback = Rollback::new();
        let mut mock = MockWriteAction::new();

        rollback.max_snapshots = 10;
        rollback.begin(1);
        rollback.save(b"key1".to_vec(), Some(b"old_value".to_vec())).unwrap();

        rollback.commit(&mut mock).unwrap();

        // Verify snapshot was saved to storage
        let snapshot_key = rollback.encode_snapshot_key(1);
        assert!(mock.storage.contains_key(&snapshot_key));

        // Verify index was updated
        assert!(mock.storage.contains_key(DEF_KEY_SNAPSHOT_INDEX));
    }

    #[test]
    fn test_rollback_full_cycle() {
        let mut rollback = Rollback::new();
        let mut mock = MockWriteAction::new();

        // Set initial data
        mock.put(b"key1", b"initial_value").unwrap();

        // Initialize rollback with max 5 snapshots
        rollback.init(&mut mock, 5).unwrap();

        // Block 1: modify key1
        rollback.begin(1);
        rollback.save(b"key1".to_vec(), Some(b"initial_value".to_vec())).unwrap();
        mock.put(b"key1", b"block1_value").unwrap();
        rollback.commit(&mut mock).unwrap();

        // Block 2: modify key1 again
        rollback.begin(2);
        rollback.save(b"key1".to_vec(), Some(b"block1_value".to_vec())).unwrap();
        mock.put(b"key1", b"block2_value").unwrap();
        rollback.commit(&mut mock).unwrap();

        assert_eq!(rollback.snapshot_list.len(), 2);

        // Rollback to block 1
        rollback.rollback(&mut mock, 1).unwrap();

        // Verify key1 was restored to block1_value
        assert_eq!(mock.get_value(b"key1"), Some(b"block1_value".to_vec()));
        assert_eq!(rollback.snapshot_list.len(), 1);
    }

    #[test]
    fn test_rollback_max_snapshots_enforcement() {
        let mut rollback = Rollback::new();
        let mut mock = MockWriteAction::new();

        rollback.init(&mut mock, 2).unwrap();

        // Create 3 snapshots
        for i in 1..=3 {
            rollback.begin(i);
            rollback.save(format!("key{}", i).into_bytes(), Some(format!("value{}", i).into_bytes())).unwrap();
            rollback.commit(&mut mock).unwrap();
        }

        // Should only have 2 snapshots (oldest removed)
        assert_eq!(rollback.snapshot_list.len(), 2);
        assert_eq!(rollback.snapshot_list.front().unwrap().seq, 2);
        assert_eq!(rollback.snapshot_list.back().unwrap().seq, 3);
    }

    #[test]
    fn test_rollback_error_display() {
        let err = RollbackError::SerializationFailed("test error".to_string());
        assert!(err.to_string().contains("Serialization failed"));
        assert!(err.to_string().contains("test error"));
    }

    #[test]
    fn test_encode_snapshot_key() {
        let rollback = Rollback::new();
        let key = rollback.encode_snapshot_key(42);

        assert!(key.starts_with(DEF_PREFIX_SNAPSHOT));
        assert_eq!(key.len(), DEF_PREFIX_SNAPSHOT.len() + 8); // 8 bytes for u64
    }
}
