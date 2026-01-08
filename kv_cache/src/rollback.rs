use std::collections::{HashMap, VecDeque};

use borsh::{BorshDeserialize, BorshSerialize};

use crate::types::*;

pub const DEF_KEY_SNAPSHOT_INDEX: &[u8] = b"rollback_snapshot_index";
pub const DEF_PREFIX_SNAPSHOT: &[u8] = b"rollback_snapshot_";

#[derive(Debug)]
pub enum RollbackError {
    SnapshotIndexDecodeFail(String),
    SnapshotDecodeFail(String),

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

    pub fn to_bytes(&self) -> Vec<u8> {
        borsh::to_vec(self).unwrap()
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

    pub fn to_bytes(&self) -> Vec<u8> {
        borsh::to_vec(self).unwrap()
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
            .map_err(|e| RollbackError::InitGetSnapshotIndexFail(e))?;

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
                .map_err(|e| RollbackError::InitGetSnapshotFail(e))?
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
                        .map_err(|e| RollbackError::InitDeleteSnapshotFail(e))?;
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
                .put(DEF_KEY_SNAPSHOT_INDEX, &snapshot_index.to_bytes())
                .map_err(|e| RollbackError::InitSetSnapshotIndexFail(e))?;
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
                &snapshot.to_bytes(),
            )
            .map_err(|e| RollbackError::CommitSetSnapshotFail(e))?;

        // Load snapshot index
        let index_bytes = write_action
            .get(DEF_KEY_SNAPSHOT_INDEX)
            .map_err(|e| RollbackError::CommitGetSnapshotIndexFail(e))?;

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
                    .map_err(|e| RollbackError::CommitDeleteSnapshotFail(e))?;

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
            .put(DEF_KEY_SNAPSHOT_INDEX, &snapshot_index.to_bytes())
            .map_err(|e| RollbackError::CommitSetSnapshotIndexFail(e))?;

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
            .map_err(|e| RollbackError::RollbackGetSnapshotIndexFail(e))?;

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
                            .put(&key, &value)
                            .map_err(|e| RollbackError::RollbackSetKVFail(e))?;
                    } else {
                        // Key was newly created, delete it
                        write_action
                            .delete(&key)
                            .map_err(|e| RollbackError::RollbackDeleteKVFail(e))?;
                    }
                }

                // Delete snapshot file from DB
                let snapshot_key = self.encode_snapshot_key(removed_snapshot.seq);
                write_action
                    .delete(&snapshot_key)
                    .map_err(|e| RollbackError::RollbackDeleteSnapshotFail(e))?;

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
                .put(DEF_KEY_SNAPSHOT_INDEX, &snapshot_index.to_bytes())
                .map_err(|e| RollbackError::RollbackSetSnapshotIndexFail(e))?;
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
