use std::fmt;

use crate::rollback::RollbackError;

/// Error type for all cache operations.
///
/// Provides detailed error variants for different failure scenarios,
/// categorized by operation type and component.
///
/// # Error Categories
///
/// - **Input validation**: `InvalidKeyLength`, `InvalidBlockNumber`
/// - **Serialization**: `DeserializationFailed`, `SerializationFailed`
/// - **Local cache**: `Local*` variants for transaction-level operations
/// - **Global cache**: `Global*` variants for shared cache operations
/// - **Database**: `DB*` variants for persistence operations
/// - **Concurrency**: `MutexPoisoned` for lock failures
#[derive(Debug)]
pub enum CacheError {
    // Input validation errors
    InvalidKeyLength { expected: usize, actual: usize },
    InvalidBlockNumber(String),
    DeserializationFailed(String),
    SerializationFailed(String),
    LocalSetSubSortedInvalidType,
    LocalSetSubUnsortedInvalidType,
    LocalGetInvalidType,
    LocalGetSubInvalidType,
    LocalRangeBeginWithInvalidType,
    LocalRangeBetweenInvalidType,
    LocalRangeEqInvalidType,
    LocalRangeNeInvalidType,
    LocalRangeLeInvalidType,
    LocalRangeLtInvalidType,
    LocalRangeGeInvalidType,
    LocalRangeGtInvalidType,
    LocalCheckTypeInvalidType,

    GlobalTxCommitInvalidTypeSubUnsorted,
    GlobalTxCommitInvalidTypeSubSorted,
    GlobalGetInvalidType,
    GlobalGetSubInvalidType,
    GlobalGetFail(String),
    GlobalRangeBeginWithFail(String),
    GlobalRangeBetweenFail(String),
    GlobalRangeEqFail(String),
    GlobalRangeLeFail(String),
    GlobalRangeGeFail(String),
    GlobalRangeLtFail(String),
    GlobalRangeGtFail(String),
    GlobalRangeNeFail(String),

    DBTxSetScalarInvalidType,
    DBTxSetSubNotFoundDB(String),
    DBTxSetSubInvalidType,
    DBKeyDecodeInvalidLength,

    DBInitOpenFail(String),
    DBInitTxBeginFail(String),
    DBInitTxCommitFail(String),
    DBInitGetBlockNumFail(String),
    DBInitGetTxActiveFail(String),
    DBInitGetProgramMetaFail(String),
    DBInitRollbackInitFail(RollbackError),
    DBReadTxBeginFail(String),
    DBFindDBTxBeginFail(String),
    DBFindDBKVGetFail(String),
    DBFindDBOpenFail(String),
    DBTxBeginTxAlreadyActive,
    DBCommitTxBeginFail(String),
    DBCommitKVSetFail(String),
    DBCommitTxCommitFail(String),
    DBTxCommitTxNotActive,
    DBCommitKVGetFail(String),
    DBCommitRollbackSaveFail(RollbackError),
    DBCommitTxActiveSetActiveFail(String),
    DBCommitTxActiveSetInactiveFail(String),
    DBCommitBlockNumSetFail(String),
    DBCommitRollbackCommitFail(RollbackError),
    DBTxRollbackTxBeginFail(String),
    DBTxRollbackKVGetFail(String),
    DBTxRollbackTxCommitFail(String),
    DBTxRollbackBlockNumSetFail(String),
    DBTxRollbackTxActiveSetInactiveFail(String),
    DBTxRollbackKVDeleteFail(String),
    DBTxRollbackTargetBlockNumGreaterThanNow,
    DBTxRollbackRestoreRollbackFail(RollbackError),
    DBTxRollbackRestoreRollbackNotMatchEntryKind,
    DBTxRollbackMissingSubKey,
    DBTxRollbackMissingValue,

    ProgramMetaDecodeFail(String),

    // Mutex errors
    MutexPoisoned(String),

    // Global cache errors
    GlobalWriteSubsetTypeMismatch,
}

impl fmt::Display for CacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CacheError::InvalidKeyLength { expected, actual } => {
                write!(f, "Invalid key length: expected {}, got {}", expected, actual)
            }
            CacheError::InvalidBlockNumber(msg) => write!(f, "Invalid block number: {}", msg),
            CacheError::DeserializationFailed(msg) => write!(f, "Deserialization failed: {}", msg),
            CacheError::SerializationFailed(msg) => write!(f, "Serialization failed: {}", msg),
            CacheError::MutexPoisoned(msg) => write!(f, "Mutex poisoned: {}", msg),
            CacheError::GlobalWriteSubsetTypeMismatch => {
                write!(f, "Global write subset type mismatch")
            }
            _ => write!(f, "{:?}", self),
        }
    }
}

impl std::error::Error for CacheError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_invalid_key_length_display() {
        let err = CacheError::InvalidKeyLength {
            expected: 32,
            actual: 16,
        };
        let msg = err.to_string();
        assert!(msg.contains("Invalid key length"));
        assert!(msg.contains("32"));
        assert!(msg.contains("16"));
    }

    #[test]
    fn test_invalid_block_number_display() {
        let err = CacheError::InvalidBlockNumber("overflow".to_string());
        let msg = err.to_string();
        assert!(msg.contains("Invalid block number"));
        assert!(msg.contains("overflow"));
    }

    #[test]
    fn test_deserialization_failed_display() {
        let err = CacheError::DeserializationFailed("invalid bytes".to_string());
        let msg = err.to_string();
        assert!(msg.contains("Deserialization failed"));
        assert!(msg.contains("invalid bytes"));
    }

    #[test]
    fn test_serialization_failed_display() {
        let err = CacheError::SerializationFailed("encoding error".to_string());
        let msg = err.to_string();
        assert!(msg.contains("Serialization failed"));
        assert!(msg.contains("encoding error"));
    }

    #[test]
    fn test_mutex_poisoned_display() {
        let err = CacheError::MutexPoisoned("lock failed".to_string());
        let msg = err.to_string();
        assert!(msg.contains("Mutex poisoned"));
        assert!(msg.contains("lock failed"));
    }

    #[test]
    fn test_global_write_subset_type_mismatch_display() {
        let err = CacheError::GlobalWriteSubsetTypeMismatch;
        let msg = err.to_string();
        assert!(msg.contains("Global write subset type mismatch"));
    }

    #[test]
    fn test_cache_error_is_error_trait() {
        let err: Box<dyn std::error::Error> =
            Box::new(CacheError::InvalidKeyLength { expected: 10, actual: 5 });
        assert!(err.to_string().contains("Invalid key length"));
    }

    #[test]
    fn test_debug_format() {
        let err = CacheError::LocalSetSubSortedInvalidType;
        let debug_str = format!("{:?}", err);
        assert!(debug_str.contains("LocalSetSubSortedInvalidType"));
    }
}
