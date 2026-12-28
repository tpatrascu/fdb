//! Which failures of a subscription pass by themselves, and when to try again.

use std::time::{Duration, Instant};

use crate::error::{Error, MemoryLimitScope, RecoveryCause};

const FIRST_DELAY: Duration = Duration::from_millis(10);
const LAST_DELAY: Duration = Duration::from_secs(5);

/// A failure that is tried again.
#[derive(Debug, Clone, Copy)]
pub(super) struct Retry {
    /// Not before this.
    pub(super) at: Instant,
    /// The source commit that failed, if it was about one.
    pub(super) commit_ts: Option<u64>,
    delay: Duration,
}

impl Retry {
    /// The attempt after a failure now. `last` is the previous one if nothing succeeded since.
    pub(super) fn after(last: Option<Self>, commit_ts: Option<u64>) -> Self {
        let delay = last.map_or(FIRST_DELAY, |last| (last.delay * 2).min(LAST_DELAY));
        Self {
            at: Instant::now() + delay,
            commit_ts,
            delay,
        }
    }
}

/// Whether the same step can succeed later although nobody changes anything about the
/// subscription. `of_source` tells that the source reported the error.
///
/// There is no wildcard, so that every new error gets a decision. When in doubt, the answer is no:
/// a subscription that halts is noticed, one that repeats a hopeless step may not be.
pub(super) fn is_temporary(error: &Error, of_source: bool) -> bool {
    match error {
        // The connection to the source, or its disk. After a failure of the local disk, the log
        // may be in doubt.
        Error::Io(_) => of_source,
        // The source repairs its log, at the latest when it is opened again.
        Error::CdcRepairRequired { .. }
        | Error::RecoveryRequired(
            RecoveryCause::SyncFailed { .. } | RecoveryCause::PriorSyncFailure,
        ) => of_source,
        // Global/view-pool contention is transient even if the failing request exceeded the limit;
        // a per-statement/view/user-pool request larger than its own limit never fits.
        Error::MemoryLimitExceeded {
            requested,
            limit,
            scope,
        } => {
            matches!(
                scope,
                MemoryLimitScope::Global | MemoryLimitScope::GlobalViewPool
            ) || requested <= limit
        }
        Error::SpillLimitExceeded {
            requested, limit, ..
        } => requested <= limit,
        Error::BufferPoolFull | Error::PagePinned(_) => true,
        // The host makes room without touching the subscription.
        Error::DatabaseFull { .. } => true,
        // Other transactions, or a new index, are in the way. A long query keeps old versions of a row, which fill
        // its page.
        Error::WriteConflict { .. }
        | Error::CdcConsumerRaced { .. }
        | Error::TransactionsActive(_)
        | Error::IndexBeingBuilt { .. }
        | Error::PageVersionChainFull { .. } => true,

        Error::Arrow(_)
        | Error::InvalidConfig(_)
        | Error::CorruptPage { .. }
        | Error::UnsupportedFileFormat { .. }
        | Error::UnsupportedFormatVersion { .. }
        | Error::CorruptWal { .. }
        | Error::ViewMemoryExceeded { .. }
        | Error::ViewTooSlow { .. }
        | Error::ViewEvicted { .. }
        | Error::ViewWithoutContents(_)
        | Error::ViewBlocked { .. }
        | Error::Panicked(_)
        | Error::SpillCorrupt { .. }
        | Error::CdcCorrupt { .. }
        | Error::ViewCheckpointCorrupt { .. }
        | Error::CdcSlotExpired { .. }
        | Error::CdcSlotNotFound(_)
        | Error::CdcSlotAlreadyExists(_)
        | Error::CdcInvalidSubscription(_)
        | Error::CdcBootstrapPending(_)
        | Error::CdcStaleGeneration(_)
        | Error::CdcInvalidAck { .. }
        | Error::InvalidSchema(_)
        | Error::TypeMismatch { .. }
        | Error::NotNullViolation { .. }
        | Error::TableNotFound(_)
        | Error::TableIdNotFound(_)
        | Error::TableAlreadyExists(_)
        | Error::IndexNotFound(_)
        | Error::IndexIdNotFound(_)
        | Error::IndexAlreadyExists(_)
        | Error::UniqueViolation { .. }
        | Error::IndexKeyTooLarge { .. }
        | Error::TxnNotActive(_)
        | Error::TxnNeedsAbort(_)
        | Error::PageFull { .. }
        | Error::ScanCursorFailed
        | Error::RecoveryRequired(RecoveryCause::Table(_))
        | Error::Unsupported(_)
        | Error::SqlParse(_)
        | Error::SqlPlan(_)
        // Also a view that depends on a table to be dropped or renamed.
        | Error::SqlExec(_)
        | Error::UdfFailed { .. }
        | Error::InvalidFunction { .. }
        | Error::UdfUnavailable { .. }
        | Error::StatementInvalidated(_)
        | Error::DuplicateRecursiveKey { .. }
        | Error::RecursionLimitExceeded { .. }
        | Error::TopKNeedsRows | Error::ViewNotIncremental(_)
        | Error::Cancelled
        | Error::CommitOutcomeUnknown { .. }
        | Error::CommittedWithDegradedCdc { .. }
        | Error::LateEvent { .. }
        | Error::IngestConflict { .. }
        | Error::IngestRejected { .. }
        | Error::IngestTargetInvalid(_)
        | Error::IngestSequence { .. }
        | Error::IngestStreamFenced(_)
        | Error::IngestFrameCorrupt(_)
        | Error::ReplicatedTableReadOnly { .. }
        | Error::SubscriptionNotReady(_)
        | Error::SubscriptionNotFound(_)
        | Error::UserNotFound(_)
        | Error::AccessDenied { .. }
        | Error::StatementNotAllowed(_)
        | Error::RightsChanged(_)
        | Error::Withheld
        | Error::SubscriptionAlreadyExists(_)
        | Error::SubscriptionInvalid(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_delay_doubles_up_to_a_limit() {
        let mut retry = Retry::after(None, None);
        let mut delays = vec![retry.delay.as_millis()];
        for _ in 0..10 {
            retry = Retry::after(Some(retry), Some(3));
            delays.push(retry.delay.as_millis());
        }
        let expected = [10, 20, 40, 80, 160, 320, 640, 1280, 2560, 5000, 5000];
        assert_eq!(delays, expected);
    }

    #[test]
    fn only_failures_that_can_pass_are_temporary() {
        let io = || Error::Io(std::io::Error::other("x"));
        assert!(is_temporary(&io(), true));
        assert!(!is_temporary(&io(), false));
        let memory = |requested, scope| Error::MemoryLimitExceeded {
            requested,
            limit: 10,
            scope,
        };
        assert!(is_temporary(
            &memory(10, MemoryLimitScope::Statement),
            false
        ));
        assert!(!is_temporary(
            &memory(11, MemoryLimitScope::Statement),
            false
        ));
        assert!(is_temporary(&memory(11, MemoryLimitScope::Global), false));
        assert!(is_temporary(
            &memory(11, MemoryLimitScope::GlobalViewPool),
            false
        ));
        assert!(is_temporary(
            &Error::TransactionsActive(String::new()),
            false
        ));
        assert!(!is_temporary(&Error::SqlExec(String::new()), true));
    }
}
