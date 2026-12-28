//! What a session with a user says about an error (UP-11).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::{Action, Caller};
use crate::db::Database;
use crate::error::{Error, EvictionReason, MemoryLimitScope, Result};
use crate::types::{TableId, TxnId, UserId};

/// What failed. It decides which texts can only name what the user knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Call {
    /// The statement could not be bound. Nothing has run yet.
    Binding,
    Statement,
    /// The statement was bound and contains the definition of an ordinary view. That names hidden
    /// relations, and its expressions see hidden rows, so an error may quote a value from one.
    StatementWithViews,
    /// A reader of a view that contains only what the user may read, see
    /// [`SqlSession::open_view_cdc_reader_with_snapshot`](crate::sql::SqlSession::open_view_cdc_reader_with_snapshot).
    ViewReader,
    /// `src/ingest/` words the errors about a delta for what the user sees of the target. Anything
    /// else can come from a view or from the table below it.
    Zset,
}

impl Call {
    pub(crate) fn statement(reads_views: bool) -> Self {
        if reads_views {
            Self::StatementWithViews
        } else {
            Self::Statement
        }
    }
}

/// The table that a statement writes for a user, and what the user knows about it.
#[derive(Debug, PartialEq)]
pub(crate) struct Written {
    /// The relation that the statement names. It can be a view over the table.
    pub(crate) relation: String,
    pub(crate) table: TableId,
    pub(crate) table_name: String,
    /// The name of each column, and under which name the user knows it, if at all.
    pub(crate) columns: Vec<(String, Option<String>)>,
    /// The columns that the user reads.
    pub(crate) readable: Vec<bool>,
}

/// What decides how much of an error a user may see.
struct ErrorScope<'a> {
    db: &'a Database,
    caller: Caller<'a>,
    call: Call,
    written: Option<&'a Written>,
}

impl ErrorScope<'_> {
    /// `error` without anything that the user cannot read.
    ///
    /// There is no wildcard, so that every new error gets a decision. When in doubt, the answer is
    /// [`Error::Withheld`]: the host still finds the original in
    /// [`SqlSession::last_original_error`](crate::sql::SqlSession::last_original_error).
    fn for_user(&self, error: &Error) -> Error {
        let plain = matches!(self.call, Call::Statement | Call::Binding);
        let zset = self.call == Call::Zset;
        let reader = self.call == Call::ViewReader;
        match error {
            // These name only what the statement itself names, or limits that the host chose.
            Error::SqlParse(message) => Error::SqlParse(message.clone()),
            Error::UserNotFound(name) => Error::UserNotFound(name.clone()),
            Error::RightsChanged(what) => Error::RightsChanged(what.clone()),
            Error::AccessDenied { action, relation } => Error::AccessDenied {
                action: action.clone(),
                relation: relation.clone(),
            },
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope,
            } => match scope {
                // Global limits reflect database-wide memory use across all users: keep the scope
                // so the host can distinguish transient contention, but withhold exact numbers.
                MemoryLimitScope::Global | MemoryLimitScope::GlobalViewPool => {
                    Error::MemoryLimitExceeded {
                        requested: 0,
                        limit: 0,
                        scope: *scope,
                    }
                }
                MemoryLimitScope::Statement
                | MemoryLimitScope::View
                | MemoryLimitScope::UserViewPool => Error::MemoryLimitExceeded {
                    requested: *requested,
                    limit: *limit,
                    scope: *scope,
                },
            },
            Error::SpillLimitExceeded {
                requested,
                active,
                limit,
            } => Error::SpillLimitExceeded {
                requested: *requested,
                active: *active,
                limit: *limit,
            },
            Error::IndexKeyTooLarge { len, max } => Error::IndexKeyTooLarge {
                len: *len,
                max: *max,
            },
            // Only `CREATE MATERIALIZED VIEW` fails like this. The reason is about the kinds of
            // operators, and contains no name or value that is not in the statement.
            Error::ViewNotIncremental(reason) => Error::ViewNotIncremental(reason.clone()),
            // The view that the statement creates, and what the user itself reads.
            Error::ViewMemoryExceeded {
                view,
                requested,
                limit,
            } => Error::ViewMemoryExceeded {
                view: view.clone(),
                requested: *requested,
                limit: *limit,
            },
            Error::ViewTooSlow { view, limit } => Error::ViewTooSlow {
                view: view.clone(),
                limit: *limit,
            },
            Error::Cancelled => Error::Cancelled,
            Error::StatementNotAllowed(kind) => Error::StatementNotAllowed(*kind),
            Error::Withheld => Error::Withheld,

            // Outside of views, these are about names in the statement and rows of the user.
            Error::TableNotFound(name) if plain || reader => Error::TableNotFound(name.clone()),
            Error::ViewWithoutContents(name) if plain || reader => {
                Error::ViewWithoutContents(name.clone())
            }
            Error::TableAlreadyExists(name) if plain => Error::TableAlreadyExists(name.clone()),
            Error::IndexNotFound(name) if plain => Error::IndexNotFound(name.clone()),
            Error::IndexAlreadyExists(name) if plain => Error::IndexAlreadyExists(name.clone()),
            Error::SqlPlan(message) if plain => Error::SqlPlan(message.clone()),
            Error::SqlExec(message) if plain => Error::SqlExec(message.clone()),
            Error::Arrow(error) if plain => Error::SqlExec(error.to_string()),
            Error::DuplicateRecursiveKey { cte, round } if plain => Error::DuplicateRecursiveKey {
                cte: cte.clone(),
                round: *round,
            },
            Error::RecursionLimitExceeded {
                cte,
                kind,
                count,
                limit,
            } if plain => Error::RecursionLimitExceeded {
                cte: cte.clone(),
                kind: *kind,
                count: *count,
                limit: *limit,
            },
            Error::UdfUnavailable { reason } if plain => Error::UdfUnavailable { reason: *reason },
            Error::TableNotFound(_)
            | Error::ViewWithoutContents(_)
            | Error::TableAlreadyExists(_)
            | Error::IndexNotFound(_)
            | Error::IndexAlreadyExists(_)
            | Error::SqlPlan(_)
            | Error::SqlExec(_)
            | Error::UdfFailed { .. }
            | Error::InvalidFunction { .. }
            | Error::UdfUnavailable { .. }
            | Error::Arrow(_)
            | Error::DuplicateRecursiveKey { .. }
            | Error::RecursionLimitExceeded { .. } => Error::Withheld,

            // Without the names and IDs. A row ID shows how many hidden rows there are.
            Error::StatementInvalidated(_) => {
                Error::StatementInvalidated("something that it depends on was changed".into())
            }
            Error::WriteConflict { .. } => Error::WriteConflict {
                row_id: 0,
                holder: TxnId::NONE,
            },
            Error::TxnNotActive(_) => Error::TxnNotActive(TxnId::NONE),
            Error::TxnNeedsAbort(_) => Error::TxnNeedsAbort(TxnId::NONE),
            Error::CdcConsumerRaced { .. } => Error::CdcConsumerRaced { txn: TxnId::NONE },
            Error::CommitOutcomeUnknown {
                commit_error,
                abort_error,
                ..
            } => Error::CommitOutcomeUnknown {
                txn_id: TxnId::NONE,
                commit_error: Box::new(self.for_user(commit_error)),
                abort_error: Box::new(self.for_user(abort_error)),
            },
            // The caller has to know that the transaction is committed.
            Error::CommittedWithDegradedCdc { source, .. } => Error::CommittedWithDegradedCdc {
                txn_id: TxnId::NONE,
                commit_ts: 0,
                source: Box::new(self.for_user(source)),
            },
            Error::UniqueViolation { index, table } => self.unique_violation(index, table),

            // While a statement is bound, only the target can cause this, and the binder already
            // uses the names that the user knows.
            Error::NotNullViolation { column } if zset || self.call == Call::Binding => {
                Error::NotNullViolation {
                    column: column.clone(),
                }
            }
            Error::NotNullViolation { column } => match self.known_column(column) {
                Some(Ok(column)) => Error::NotNullViolation { column },
                Some(Err(denied)) => denied,
                None => Error::Withheld,
            },
            Error::TypeMismatch {
                column,
                expected,
                actual,
            } => match self.known_column(column) {
                Some(Ok(column)) => Error::TypeMismatch {
                    column,
                    expected,
                    actual,
                },
                Some(Err(denied)) => denied,
                None => Error::Withheld,
            },
            Error::IngestRejected { relation, reason } if zset => Error::IngestRejected {
                relation: relation.clone(),
                reason: reason.clone(),
            },
            // The timestamp counts the commits of everybody.
            Error::IngestConflict { total, rows, .. } if zset => Error::IngestConflict {
                read_ts: 0,
                total: *total,
                rows: rows.clone(),
            },
            // The reason can name the table below a view.
            Error::IngestTargetInvalid(_) => Error::IngestTargetInvalid(
                "deltas cannot be applied to the relation with these rights, or something that it \
                 depends on was changed since the target was resolved"
                    .into(),
            ),

            // The view that the user follows. It computes only with rows that the user reads, but a
            // view below it can have failed at others. The timestamps count the commits of everybody.
            Error::ViewEvicted {
                view,
                cause,
                reason,
                ..
            } if reader => Error::ViewEvicted {
                view: view.clone(),
                at_commit_ts: 0,
                cause: view.clone(),
                reason: match cause == view {
                    true => match reason {
                        EvictionReason::Panicked(_) => EvictionReason::Panicked(String::new()),
                        reason => reason.clone(),
                    },
                    false => EvictionReason::Failed("a view that it reads from was evicted".into()),
                },
            },
            Error::CdcSlotExpired { slot, .. } if reader => Error::CdcSlotExpired {
                slot: slot.clone(),
                requested_ts: 0,
                min_available_ts: 0,
            },

            // What was refused is in the statement of the user.
            // The numbers would tell how much others store.
            Error::DatabaseFull { .. } => Error::DatabaseFull { used: 0, limit: 0 },
            // The text can contain a value from a hidden row.
            Error::Panicked(_) => Error::Panicked(String::new()),
            Error::TransactionsActive(_) => Error::TransactionsActive("run this statement".into()),
            // Whoever is told about an index by its name knows only this name.
            Error::IndexBeingBuilt { .. } => Error::IndexBeingBuilt {
                index: String::new(),
                action: "run this statement".into(),
            },
            // Can name anything, or show how much hidden data there is. Subscriptions are created
            // by the host, also those of a user.
            Error::ViewEvicted { .. }
            | Error::ViewBlocked { .. }
            | Error::LateEvent { .. }
            | Error::ReplicatedTableReadOnly { .. }
            | Error::IngestConflict { .. }
            | Error::IngestRejected { .. }
            | Error::IngestSequence { .. }
            | Error::IngestStreamFenced(_)
            | Error::IngestFrameCorrupt(_)
            | Error::SubscriptionNotReady(_)
            | Error::SubscriptionNotFound(_)
            | Error::SubscriptionAlreadyExists(_)
            | Error::SubscriptionInvalid(_)
            | Error::TableIdNotFound(_)
            | Error::IndexIdNotFound(_) => Error::Withheld,

            // Storage, corruption and internal errors.
            Error::Io(_)
            | Error::InvalidConfig(_)
            | Error::InvalidSchema(_)
            | Error::Unsupported(_)
            | Error::CorruptPage { .. }
            | Error::UnsupportedFileFormat { .. }
            | Error::UnsupportedFormatVersion { .. }
            | Error::CorruptWal { .. }
            | Error::SpillCorrupt { .. }
            | Error::CdcCorrupt { .. }
            | Error::ViewCheckpointCorrupt { .. }
            | Error::CdcSlotExpired { .. }
            | Error::CdcSlotNotFound(_)
            | Error::CdcSlotAlreadyExists(_)
            | Error::CdcInvalidSubscription(_)
            | Error::CdcBootstrapPending(_)
            | Error::CdcStaleGeneration(_)
            | Error::CdcRepairRequired { .. }
            | Error::CdcInvalidAck { .. }
            | Error::PageFull { .. }
            | Error::PageVersionChainFull { .. }
            | Error::BufferPoolFull
            | Error::ScanCursorFailed
            | Error::PagePinned(_)
            | Error::TopKNeedsRows
            | Error::RecoveryRequired(_) => Error::Withheld,
        }
    }

    /// The name under which the user knows a column of the written table. `Err` if it does not know
    /// the column, `None` if the error cannot be about that table.
    fn known_column(&self, column: &str) -> Option<std::result::Result<String, Error>> {
        let written = self.written?;
        let (_, known) = written.columns.iter().find(|(name, _)| name == column)?;
        Some(known.clone().ok_or_else(|| Error::AccessDenied {
            action: Action::Insert.name().into(),
            relation: Some(written.relation.clone()),
        }))
    }

    /// Names the relation of the statement, and the index only if the user reads all its columns.
    /// Another table is only named if the user reads it.
    fn unique_violation(&self, index: &str, table: &str) -> Error {
        if let Some(written) = self.written.filter(|written| written.table_name == table) {
            let readable = |&c: &usize| written.readable.get(c).copied().unwrap_or(false);
            let shown = (self.db.all_indexes().iter()).any(|def| {
                def.name == index
                    && def.table_id == written.table
                    && def.column_indices.iter().all(readable)
            });
            return Error::UniqueViolation {
                index: if shown { index.into() } else { String::new() },
                table: written.relation.clone(),
            };
        }
        if self.call == Call::StatementWithViews {
            return Error::Withheld;
        }
        if !self.caller.can_read(self.db, table) {
            return Error::Withheld;
        }
        let shown = (self.db.all_indexes().iter())
            .any(|def| def.name == index && self.caller.can_read_index(self.db, table, def));
        Error::UniqueViolation {
            index: if shown { index.into() } else { String::new() },
            table: table.into(),
        }
    }
}

/// Original unredacted error from the immediately preceding user-scoped operation on a
/// [`SqlSession`](crate::sql::SqlSession) or one of its streams.
///
/// Uses a fast-path atomic flag so clearing between succeeding calls takes zero locks.
#[derive(Default)]
pub(crate) struct LastOriginalError {
    has_error: AtomicBool,
    error: Mutex<Option<Arc<Error>>>,
}

impl LastOriginalError {
    pub(crate) fn get(&self) -> Option<Arc<Error>> {
        if !self.has_error.load(Ordering::Acquire) {
            return None;
        }
        self.error.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn set(&self, error: Arc<Error>) {
        let mut slot = self.error.lock().unwrap_or_else(|e| e.into_inner());
        *slot = Some(error);
        self.has_error.store(true, Ordering::Release);
    }

    pub(crate) fn clear(&self) {
        if !self.has_error.load(Ordering::Acquire) {
            return;
        }
        let mut slot = self.error.lock().unwrap_or_else(|e| e.into_inner());
        *slot = None;
        self.has_error.store(false, Ordering::Release);
    }
}

/// The user of a session and the last error that it caused.
#[derive(Clone)]
pub(crate) struct UserErrors {
    pub(crate) user: UserId,
    /// Shared by the session and its streams.
    pub(crate) last: Arc<LastOriginalError>,
    pub(crate) call: Call,
    /// Set while a statement writes to a table without a trigger.
    pub(crate) written: Option<Arc<Written>>,
}

impl UserErrors {
    pub(crate) fn clear(&self) {
        self.last.clear();
    }

    /// Keep the original error for the host, and return what the user may see of it.
    pub(crate) fn convert<T>(&self, db: &Database, result: Result<T>) -> Result<T> {
        result.map_err(|error| {
            let rights = db.rights().current();
            let caller = Caller {
                user: self.user,
                rights: &rights,
            };
            let scope = ErrorScope {
                db,
                caller,
                call: self.call,
                written: self.written.as_deref(),
            };
            let shown = scope.for_user(&error);
            self.last.set(Arc::new(error));
            shown
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{RecoveryCause, RecursionLimitKind};
    use crate::ingest::{ConflictKind, RowConflict};
    use crate::types::{IndexId, PageId, TableId};

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Treatment {
        /// The user sees it as it is.
        Kept,
        /// Like `Kept`, but withheld if the statement contains the definition of a view.
        KeptOutsideViews,
        /// The user sees it if a delta caused it, except for a timestamp. Otherwise withheld.
        KeptForZsets,
        /// A reader of the view sees it, without what it does not know. Otherwise withheld.
        CleanedForReaders,
        /// The same error without names, numbers and texts.
        Cleaned,
        Withheld,
    }
    use Treatment::*;

    /// One example of every error. The patterns also make up a `match` without a wildcard, so a new
    /// error does not compile until it has an entry here.
    macro_rules! examples {
        ($($pattern:pat => $treatment:expr, $example:expr;)*) => {
            #[allow(dead_code)]
            fn all_are_listed(error: &Error) {
                #[deny(unreachable_patterns)]
                match error { $($pattern => {})* }
            }

            fn examples() -> Vec<(&'static str, Treatment, Error)> {
                vec![$({
                    let example = $example;
                    assert!(matches!(&example, $pattern), "{}", stringify!($pattern));
                    (stringify!($pattern), $treatment, example)
                }),*]
            }
        };
    }

    const NUMBER: u64 = 4711;

    fn secret() -> String {
        "secret".into()
    }

    fn inner() -> Box<Error> {
        Box::new(Error::InvalidSchema(secret()))
    }

    examples! {
        Error::Io(_) => Withheld, Error::Io(std::io::Error::other("secret"));
        Error::Arrow(_) => Cleaned,
            Error::Arrow(arrow_schema::ArrowError::DivideByZero);
        Error::InvalidConfig(_) => Withheld, Error::InvalidConfig(secret());
        Error::CorruptPage { .. } => Withheld,
            Error::CorruptPage { page_id: PageId(NUMBER as _), reason: secret() };
        Error::UnsupportedFileFormat { .. } => Withheld,
            Error::UnsupportedFileFormat { found: [1; 8], expected: &[2; 8] };
        Error::UnsupportedFormatVersion { .. } => Withheld,
            Error::UnsupportedFormatVersion { found: 1, expected: 2 };
        Error::CorruptWal { .. } => Withheld,
            Error::CorruptWal { offset: NUMBER, reason: secret() };
        Error::MemoryLimitExceeded {
            scope: MemoryLimitScope::Global | MemoryLimitScope::GlobalViewPool,
            ..
        } => Cleaned,
            Error::MemoryLimitExceeded {
                requested: NUMBER as usize,
                limit: NUMBER as usize,
                scope: MemoryLimitScope::Global,
            };
        Error::MemoryLimitExceeded {
            scope:
                MemoryLimitScope::Statement
                | MemoryLimitScope::View
                | MemoryLimitScope::UserViewPool,
            ..
        } => Kept,
            Error::MemoryLimitExceeded {
                requested: 1,
                limit: 2,
                scope: MemoryLimitScope::Statement,
            };
        Error::ViewMemoryExceeded { .. } => Kept,
            Error::ViewMemoryExceeded { view: "new".into(), requested: 1, limit: 2 };
        Error::ViewTooSlow { .. } => Kept,
            Error::ViewTooSlow { view: "new".into(), limit: std::time::Duration::from_millis(1) };
        // `a_reader_learns_why_its_view_was_evicted` covers a reason that is about the view itself.
        Error::ViewEvicted { .. } => CleanedForReaders,
            Error::ViewEvicted {
                view: "the view".into(),
                at_commit_ts: NUMBER,
                cause: secret(),
                reason: EvictionReason::Failed(secret()),
            };
        Error::Panicked(_) => Cleaned, Error::Panicked(secret());
        Error::SpillLimitExceeded { .. } => Kept,
            Error::SpillLimitExceeded { requested: 1, active: 2, limit: 3 };
        Error::DatabaseFull { .. } => Cleaned,
            Error::DatabaseFull { used: NUMBER, limit: NUMBER };
        Error::SpillCorrupt { .. } => Withheld,
            Error::SpillCorrupt { path: "secret".into(), reason: secret() };
        Error::CdcCorrupt { .. } => Withheld,
            Error::CdcCorrupt { path: "secret".into(), offset: NUMBER, reason: secret() };
        Error::ViewCheckpointCorrupt { .. } => Withheld,
            Error::ViewCheckpointCorrupt {
                view: secret(),
                path: "secret".into(),
                reason: secret(),
            };
        Error::CdcSlotExpired { .. } => CleanedForReaders,
            Error::CdcSlotExpired {
                slot: "view:the view".into(),
                requested_ts: NUMBER,
                min_available_ts: NUMBER,
            };
        Error::CdcSlotNotFound(_) => Withheld, Error::CdcSlotNotFound(secret());
        Error::CdcSlotAlreadyExists(_) => Withheld, Error::CdcSlotAlreadyExists(secret());
        Error::CdcInvalidSubscription(_) => Withheld, Error::CdcInvalidSubscription(secret());
        Error::CdcBootstrapPending(_) => Withheld, Error::CdcBootstrapPending(secret());
        Error::CdcStaleGeneration(_) => Withheld, Error::CdcStaleGeneration(secret());
        Error::CdcRepairRequired { .. } => Withheld,
            Error::CdcRepairRequired { at_commit_ts: NUMBER, reason: secret() };
        Error::CdcInvalidAck { .. } => Withheld,
            Error::CdcInvalidAck { slot: secret(), requested: 1, delivered: NUMBER };
        Error::InvalidSchema(_) => Withheld, Error::InvalidSchema(secret());
        Error::TypeMismatch { .. } => Withheld,
            Error::TypeMismatch { column: secret(), expected: "a", actual: "b" };
        Error::NotNullViolation { .. } => KeptForZsets, Error::NotNullViolation { column: secret() };
        Error::TableNotFound(_) => KeptOutsideViews, Error::TableNotFound(secret());
        Error::ViewWithoutContents(_) => KeptOutsideViews, Error::ViewWithoutContents(secret());
        Error::TableIdNotFound(_) => Withheld, Error::TableIdNotFound(TableId(NUMBER as _));
        Error::TableAlreadyExists(_) => KeptOutsideViews, Error::TableAlreadyExists(secret());
        Error::IndexNotFound(_) => KeptOutsideViews, Error::IndexNotFound(secret());
        Error::IndexIdNotFound(_) => Withheld, Error::IndexIdNotFound(IndexId(NUMBER as _));
        Error::IndexAlreadyExists(_) => KeptOutsideViews, Error::IndexAlreadyExists(secret());
        // `a_unique_violation_names_only_a_readable_index` covers a readable table.
        Error::UniqueViolation { .. } => Withheld,
            Error::UniqueViolation { index: secret(), table: secret() };
        Error::IndexKeyTooLarge { .. } => Kept, Error::IndexKeyTooLarge { len: 1, max: 2 };
        Error::WriteConflict { .. } => Cleaned,
            Error::WriteConflict { row_id: NUMBER, holder: TxnId(NUMBER) };
        Error::TxnNotActive(_) => Cleaned, Error::TxnNotActive(TxnId(NUMBER));
        Error::TxnNeedsAbort(_) => Cleaned, Error::TxnNeedsAbort(TxnId(NUMBER));
        Error::PageFull { .. } => Withheld, Error::PageFull { page_id: PageId(NUMBER as _) };
        Error::PageVersionChainFull { .. } => Withheld,
            Error::PageVersionChainFull { page_id: PageId(NUMBER as _), row_id: NUMBER };
        Error::BufferPoolFull => Withheld, Error::BufferPoolFull;
        Error::ScanCursorFailed => Withheld, Error::ScanCursorFailed;
        Error::PagePinned(_) => Withheld, Error::PagePinned(PageId(NUMBER as _));
        Error::RecoveryRequired(RecoveryCause::Table(_)) => Withheld,
            Error::RecoveryRequired(RecoveryCause::Table(TableId(NUMBER as _)));
        Error::RecoveryRequired(
            RecoveryCause::SyncFailed { .. } | RecoveryCause::PriorSyncFailure,
        ) => Withheld,
            Error::RecoveryRequired(RecoveryCause::SyncFailed {
                file: secret(),
                message: secret(),
            });
        Error::Unsupported(_) => Withheld, Error::Unsupported(secret());
        Error::SqlParse(_) => Kept, Error::SqlParse("text of the user".into());
        Error::SqlPlan(_) => KeptOutsideViews, Error::SqlPlan(secret());
        Error::SqlExec(_) => KeptOutsideViews, Error::SqlExec(secret());
        Error::StatementInvalidated(_) => Cleaned, Error::StatementInvalidated(secret());
        Error::TransactionsActive(_) => Cleaned, Error::TransactionsActive(secret());
        Error::IndexBeingBuilt { .. } => Cleaned,
            Error::IndexBeingBuilt { index: secret(), action: secret() };
        Error::DuplicateRecursiveKey { .. } => KeptOutsideViews,
            Error::DuplicateRecursiveKey { cte: secret(), round: 1 };
        Error::RecursionLimitExceeded { .. } => KeptOutsideViews,
            Error::RecursionLimitExceeded {
                cte: secret(),
                kind: RecursionLimitKind::Rows,
                count: NUMBER,
                limit: 1,
            };
        Error::TopKNeedsRows => Withheld, Error::TopKNeedsRows;
        Error::ViewNotIncremental(_) => Kept, Error::ViewNotIncremental("a kind".into());
        Error::ViewBlocked { .. } => Withheld,
            Error::ViewBlocked { view: secret(), reason: secret() };
        Error::UdfFailed { .. } => Withheld,
            Error::UdfFailed { function: secret(), reason: crate::error::UdfFailure::Row(1) };
        Error::InvalidFunction { .. } => Withheld,
            Error::InvalidFunction { function: secret(), reason: crate::error::InvalidFunctionReason::InvalidFile };
        Error::UdfUnavailable { .. } => KeptOutsideViews,
            Error::UdfUnavailable { reason: crate::error::UdfUnavailableReason::Launch };
        Error::Cancelled => Kept, Error::Cancelled;
        Error::CommitOutcomeUnknown { .. } => Cleaned,
            Error::CommitOutcomeUnknown {
                txn_id: TxnId(NUMBER),
                commit_error: inner(),
                abort_error: inner(),
            };
        Error::CommittedWithDegradedCdc { .. } => Cleaned,
            Error::CommittedWithDegradedCdc {
                txn_id: TxnId(NUMBER),
                commit_ts: NUMBER,
                source: inner(),
            };
        Error::CdcConsumerRaced { .. } => Cleaned, Error::CdcConsumerRaced { txn: TxnId(NUMBER) };
        Error::LateEvent { .. } => Withheld,
            Error::LateEvent { table: TableId(NUMBER as _), column: 1, event: 2, floor: 3 };
        Error::IngestConflict { .. } => KeptForZsets,
            Error::IngestConflict {
                read_ts: NUMBER,
                total: 1,
                rows: vec![RowConflict {
                    relation: secret(),
                    kind: ConflictKind::RowMissing,
                    expected: None,
                    current: None,
                }],
            };
        Error::IngestRejected { .. } => KeptForZsets,
            Error::IngestRejected { relation: secret(), reason: secret() };
        Error::IngestTargetInvalid(_) => Cleaned, Error::IngestTargetInvalid(secret());
        Error::IngestSequence { .. } => Withheld,
            Error::IngestSequence { expected: NUMBER, got: NUMBER };
        Error::IngestStreamFenced(_) => Withheld, Error::IngestStreamFenced(secret());
        Error::IngestFrameCorrupt(_) => Withheld, Error::IngestFrameCorrupt(secret());
        Error::ReplicatedTableReadOnly { .. } => Withheld,
            Error::ReplicatedTableReadOnly { table: secret(), subscription: secret() };
        Error::SubscriptionNotReady(_) => Withheld, Error::SubscriptionNotReady(secret());
        Error::SubscriptionNotFound(_) => Withheld, Error::SubscriptionNotFound(secret());
        Error::UserNotFound(_) => Kept, Error::UserNotFound("the user".into());
        Error::AccessDenied { .. } => Kept,
            Error::AccessDenied { action: "SELECT".into(), relation: Some("t".into()) };
        Error::StatementNotAllowed(_) => Kept,
            Error::StatementNotAllowed(crate::StatementKind::Transaction);
        Error::RightsChanged(_) => Kept, Error::RightsChanged("the stream".into());
        Error::Withheld => Withheld, Error::Withheld;
        Error::SubscriptionAlreadyExists(_) => Withheld,
            Error::SubscriptionAlreadyExists(secret());
        Error::SubscriptionInvalid(_) => Withheld, Error::SubscriptionInvalid(secret());
    }

    fn database(name: &str) -> (std::path::PathBuf, Arc<Database>) {
        let dir = std::env::temp_dir().join(format!("fdb_errors_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::DbConfig {
            page_size: 8192,
            ..Default::default()
        };
        (dir.clone(), Arc::new(Database::open(&dir, config).unwrap()))
    }

    /// What the user `u` sees of `error`.
    fn shown(db: &Database, error: &Error, call: Call) -> Error {
        shown_for(db, error, call, None)
    }

    /// The same if the statement writes to `written`.
    fn shown_for(db: &Database, error: &Error, call: Call, written: Option<&Written>) -> Error {
        let rights = db.rights().current();
        let caller = Caller {
            user: rights.user("u").unwrap(),
            rights: &rights,
        };
        let scope = ErrorScope {
            db,
            caller,
            call,
            written,
        };
        scope.for_user(error)
    }

    #[test]
    fn every_error_has_its_treatment() {
        let (dir, db) = database("treatments");
        db.change_rights(&["CREATE USER u"]).unwrap();
        for (name, treatment, error) in examples() {
            let original = error.to_string();
            for call in [
                Call::Statement,
                Call::StatementWithViews,
                Call::Zset,
                Call::ViewReader,
            ] {
                let shown = shown(&db, &error, call);
                let text = shown.to_string();
                let same = std::mem::discriminant(&shown) == std::mem::discriminant(&error);
                let withheld = matches!(shown, Error::Withheld);
                match treatment {
                    Kept => assert!(same && text == original, "{name}: {text}"),
                    KeptOutsideViews if call == Call::Statement => {
                        assert!(same && text == original, "{name}: {text}");
                    }
                    // The view that the user itself has named.
                    KeptOutsideViews
                        if call == Call::ViewReader
                            && matches!(
                                error,
                                Error::TableNotFound(_) | Error::ViewWithoutContents(_)
                            ) =>
                    {
                        assert!(same && text == original, "{name}: {text}");
                        continue;
                    }
                    CleanedForReaders if call == Call::ViewReader => {
                        assert!(same && text.contains("the view"), "{name}: {text}");
                    }
                    KeptForZsets if call == Call::Zset => {
                        assert!(same && !text.contains("4711"), "{name}: {text}");
                        continue;
                    }
                    Cleaned => {
                        assert!(
                            !withheld || (call != Call::Statement && name.contains("Arrow")),
                            "{name}"
                        );
                    }
                    KeptOutsideViews | KeptForZsets | CleanedForReaders | Withheld => {
                        assert!(withheld, "{name}: {text}")
                    }
                }
                if treatment != KeptOutsideViews || call != Call::Statement {
                    let details = format!("{text} {shown:?}");
                    assert!(!details.contains("secret"), "{name}: {details}");
                    assert!(!details.contains("4711"), "{name}: {details}");
                }
            }
        }
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_reader_learns_why_its_view_was_evicted() {
        let (dir, db) = database("evicted");
        db.change_rights(&["CREATE USER u"]).unwrap();
        let text = |cause: &str| {
            let error = Error::ViewEvicted {
                view: "mine".into(),
                at_commit_ts: NUMBER,
                cause: cause.into(),
                reason: EvictionReason::Failed("division by zero".into()),
            };
            shown(&db, &error, Call::ViewReader).to_string()
        };
        assert_eq!(
            text("mine"),
            "in-memory view 'mine' was evicted because view 'mine' failed (division by zero); drop \
             it and create it again"
        );
        assert_eq!(
            text("below"),
            "in-memory view 'mine' was evicted because view 'mine' failed (a view that it reads \
             from was evicted); drop it and create it again"
        );
        let panicked = Error::ViewEvicted {
            view: "mine".into(),
            at_commit_ts: NUMBER,
            cause: "mine".into(),
            reason: EvictionReason::Panicked(secret()),
        };
        assert_eq!(
            shown(&db, &panicked, Call::ViewReader).to_string(),
            "in-memory view 'mine' was evicted because view 'mine' failed (internal error); drop \
             it and create it again"
        );
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_unique_violation_names_only_a_readable_index() {
        let (dir, db) = database("unique");
        let mut session = crate::SqlSession::new(Arc::clone(&db));
        session
            .execute_batch(
                "CREATE TABLE t (a BIGINT, b BIGINT); CREATE UNIQUE INDEX by_a ON t (a);
                 CREATE UNIQUE INDEX by_ab ON t (a, b); CREATE USER u",
            )
            .unwrap();
        let text = |index: &str| {
            let (index, table) = (index.into(), "t".into());
            shown(
                &db,
                &Error::UniqueViolation { index, table },
                Call::Statement,
            )
            .to_string()
        };
        assert_eq!(text("by_a"), Error::Withheld.to_string());
        db.change_rights(&["GRANT INSERT ON t TO u"]).unwrap();
        assert_eq!(text("by_a"), Error::Withheld.to_string());
        db.change_rights(&["GRANT SELECT (a) ON t TO u"]).unwrap();
        assert!(text("by_a").contains("by_a"));
        assert!(!text("by_ab").contains("by_ab") && text("by_ab").contains("'t'"));

        // Through a view, the statement names the view, and its columns have other names.
        let written = Written {
            relation: "v".into(),
            table: db.table_id("t").unwrap(),
            table_name: "t".into(),
            columns: vec![("a".into(), Some("x".into())), ("b".into(), None)],
            readable: vec![true, false],
        };
        let text = |error: Error| {
            let shown = shown_for(&db, &error, Call::StatementWithViews, Some(&written));
            shown.to_string()
        };
        let unique = |index: &str, table: &str| {
            let (index, table) = (index.into(), table.into());
            text(Error::UniqueViolation { index, table })
        };
        assert!(unique("by_a", "t").contains("by_a") && unique("by_a", "t").contains("'v'"));
        assert!(!unique("by_ab", "t").contains("by_ab") && unique("by_ab", "t").contains("'v'"));
        assert_eq!(unique("by_a", "other"), Error::Withheld.to_string());
        let null = |column: &str| {
            let column = column.into();
            text(Error::NotNullViolation { column })
        };
        assert!(null("a").contains("'x'"), "{}", null("a"));
        assert!(null("b").contains("access denied") && !null("b").contains("'b'"));
        assert_eq!(null("other"), Error::Withheld.to_string());
        drop(session);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn global_memory_scopes_are_sanitized_while_local_scopes_are_kept() {
        let (dir, db) = database("mem_scopes");
        db.change_rights(&["CREATE USER u"]).unwrap();
        for scope in [MemoryLimitScope::Global, MemoryLimitScope::GlobalViewPool] {
            let err = Error::MemoryLimitExceeded {
                requested: 9999,
                limit: 4711,
                scope,
            };
            let out = shown(&db, &err, Call::Statement);
            assert!(
                matches!(
                    out,
                    Error::MemoryLimitExceeded {
                        requested: 0,
                        limit: 0,
                        scope: s,
                    } if s == scope
                ),
                "{scope:?}: {out:?}"
            );
            assert!(!out.to_string().contains("4711"));
        }
        for scope in [
            MemoryLimitScope::Statement,
            MemoryLimitScope::View,
            MemoryLimitScope::UserViewPool,
        ] {
            let err = Error::MemoryLimitExceeded {
                requested: 9999,
                limit: 4711,
                scope,
            };
            let out = shown(&db, &err, Call::Statement);
            assert!(
                matches!(
                    out,
                    Error::MemoryLimitExceeded {
                        requested: 9999,
                        limit: 4711,
                        scope: s,
                    } if s == scope
                ),
                "{scope:?}: {out:?}"
            );
        }
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
