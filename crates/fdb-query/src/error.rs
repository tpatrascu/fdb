use std::fmt;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use crate::types::{IndexId, PageId, RowTuple, StatementKind, TableId, TxnId};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecursionLimitKind {
    Rounds,
    Rows,
}

/// Which memory budget refused an allocation in [`Error::MemoryLimitExceeded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryLimitScope {
    /// Database-wide execution memory limit (`exec.memory_limit_bytes`).
    Global,
    /// Per-statement execution memory limit (`statement_memory_limit_bytes`).
    Statement,
    /// Per-view memory limit (`limit_bytes` on an in-memory materialized view).
    View,
    /// Shared in-memory view pool for one user (`exec.in_memory_view_user_budget_bytes`).
    UserViewPool,
    /// Database-wide in-memory view budget (`exec.in_memory_view_budget_bytes`).
    GlobalViewPool,
}

/// Why an open database requires reopening for recovery, see [`Error::RecoveryRequired`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryCause {
    /// A structural change or drop on this table failed mid-flight.
    Table(TableId),
    /// Syncing `file` failed on this call; the page cache may no longer match disk.
    SyncFailed { file: String, message: String },
    /// An earlier file sync failed in this database session.
    PriorSyncFailure,
}

impl RecoveryCause {
    /// Whether this cause is a failed file sync (either the initial failure or a subsequent
    /// refusal in the same session).
    #[inline]
    pub fn is_sync_failure(&self) -> bool {
        matches!(self, Self::SyncFailed { .. } | Self::PriorSyncFailure)
    }

    /// The affected table, if this cause is a table structural or drop failure.
    #[inline]
    pub fn table_id(&self) -> Option<TableId> {
        match self {
            Self::Table(id) => Some(*id),
            Self::SyncFailed { .. } | Self::PriorSyncFailure => None,
        }
    }
}

/// Why an in-memory view gave up its contents, see [`Error::ViewEvicted`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvictionReason {
    OutOfMemory {
        requested: usize,
        limit: usize,
    },
    /// The text of the error that its query failed with, for example a division by zero. Cut off
    /// after 1,000 bytes, because it can quote a value.
    Failed(String),
    /// Computing it panicked, which is a bug in fdb or a library. With the text of the panic. It is
    /// empty for a user, because it can contain a value that only the host may see.
    Panicked(String),
    /// Its work in one commit needed at least this much computing time.
    TooSlow {
        limit: Duration,
    },
    /// All in-memory views of the user that created it needed at least this much computing time
    /// together in one commit, before this one was done. See
    /// [`ExecutionConfig::in_memory_view_user_limit_step_ms`](crate::exec::ExecutionConfig::in_memory_view_user_limit_step_ms).
    UserTooSlow {
        limit: Duration,
    },
}

impl EvictionReason {
    #[doc(hidden)]
    pub fn of(err: &Error) -> Self {
        match err {
            Error::MemoryLimitExceeded {
                requested, limit, ..
            } => Self::OutOfMemory {
                requested: *requested,
                limit: *limit,
            },
            Error::Panicked(text) => Self::Panicked(text.clone()),
            err => Self::Failed(shorten(err.to_string())),
        }
    }
}

/// Cut off a text after 1,000 bytes.
pub(crate) fn shorten(mut text: String) -> String {
    const MAX_TEXT: usize = 1000;
    if text.len() > MAX_TEXT {
        text.truncate(text.floor_char_boundary(MAX_TEXT));
        text.push('…');
        text.shrink_to_fit();
    }
    text
}

/// For the text of a panic, which is empty for a user.
fn fmt_panic(f: &mut fmt::Formatter<'_>, text: &str) -> fmt::Result {
    match text {
        "" => write!(f, "internal error"),
        text => write!(f, "internal error: {text}"),
    }
}

impl fmt::Display for EvictionReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfMemory { requested, limit } => write!(
                f,
                "ran out of memory (requested {requested} bytes, limit {limit} bytes)"
            ),
            Self::Failed(text) => write!(f, "failed ({text})"),
            Self::Panicked(text) => {
                write!(f, "failed (")?;
                fmt_panic(f, text)?;
                write!(f, ")")
            }
            Self::TooSlow { limit } => write!(
                f,
                "was too slow (limit_step_ms {})",
                limit.as_secs_f64() * 1000.0
            ),
            Self::UserTooSlow { limit } => write!(
                f,
                "had no time left, because the views of its creator are too slow together (limit {} ms)",
                limit.as_secs_f64() * 1000.0
            ),
        }
    }
}

/// Only the host constructs these reasons, after checking any returned row
/// against the part length and mapping it to the original input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UdfFailure {
    Row(usize),
    Crash,
    Timeout,
    InvalidOutput,
    InputTooLarge,
}

impl fmt::Display for UdfFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Row(row) => write!(f, "failed at row {row}"),
            Self::Crash => f.write_str("worker crashed"),
            Self::Timeout => f.write_str("part timed out"),
            Self::InvalidOutput => f.write_str("invalid result"),
            Self::InputTooLarge => f.write_str("row exceeds input capacity"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvalidFunctionReason {
    InvalidSignature,
    InvalidFile,
    MissingExport,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UdfUnavailableReason {
    Disabled,
    UnsupportedPlatform,
    Launch,
    Confinement,
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Arrow(arrow_schema::ArrowError),
    InvalidConfig(String),
    CorruptPage {
        page_id: PageId,
        reason: String,
    },
    /// The file was written by a build using a different on-disk format identity (file magic).
    /// `format_version` numbers were reused across incompatible layouts; identity fails closed.
    UnsupportedFileFormat {
        found: [u8; 8],
        expected: &'static [u8; 8],
    },
    /// The database file was written by a build using a different on-disk format version.
    /// `fdb` has no in-place migration: both directions are rejected deliberately.
    UnsupportedFormatVersion {
        found: u32,
        expected: u32,
    },
    CorruptWal {
        offset: u64,
        reason: String,
    },
    MemoryLimitExceeded {
        requested: usize,
        limit: usize,
        scope: MemoryLimitScope,
    },
    /// A new in-memory view does not fit its memory limit. Nothing was created.
    ViewMemoryExceeded {
        view: String,
        requested: usize,
        limit: usize,
    },
    /// A new in-memory view could not catch up with the commits during its creation, because it needs
    /// more computing time than its limit. Nothing was created.
    ViewTooSlow {
        view: String,
        limit: Duration,
    },
    /// An in-memory view could not follow the commit at `at_commit_ts` and gave up its contents, or
    /// did so because a view it reads from could not. It has to be dropped and created again.
    ///
    /// A reader of a user, from `SqlSession::open_view_cdc_reader_with_snapshot`, gets 0 as
    /// `at_commit_ts`, and `view` as `cause` in either case.
    ViewEvicted {
        view: String,
        at_commit_ts: u64,
        /// The view where it started: this one, or one that it reads from.
        cause: String,
        /// What happened to `cause`.
        reason: EvictionReason,
    },
    /// The named view was created with `contents = none`, so it can only be followed. Its rows have
    /// to come from an ordinary query.
    ViewWithoutContents(String),
    /// A stored materialized view is blocked because its native functions are disabled or failed
    /// during recovery. Reads of the view and its dependents and writes to its affected base
    /// tables fail with this error until the host drops the view or reopens with native functions
    /// enabled.
    ViewBlocked {
        view: String,
        reason: String,
    },
    SpillLimitExceeded {
        requested: u64,
        active: u64,
        limit: u64,
    },
    /// The files of the database may not grow any further, see
    /// `DbConfig::max_database_bytes`. A transaction with
    /// changes has to be rolled back. Deleting rows, `VACUUM` and `CHECKPOINT` make room.
    ///
    /// Both numbers are 0 in a session with a user.
    DatabaseFull {
        /// Bytes in the files, and bytes set aside for running transactions and a checkpoint.
        used: u64,
        limit: u64,
    },
    SpillCorrupt {
        path: PathBuf,
        reason: String,
    },
    CdcCorrupt {
        path: PathBuf,
        offset: u64,
        reason: String,
    },
    /// Saved state of a materialized view is damaged or belongs to something else. The files are
    /// left as they were found.
    ViewCheckpointCorrupt {
        view: String,
        path: PathBuf,
        reason: String,
    },
    CdcSlotExpired {
        slot: String,
        requested_ts: u64,
        min_available_ts: u64,
    },
    CdcSlotNotFound(String),
    CdcSlotAlreadyExists(String),
    CdcInvalidSubscription(String),
    CdcBootstrapPending(String),
    CdcStaleGeneration(String),
    /// Committed changes are missing from the log but still in `wal.log`. Nothing is lost:
    /// reopening the database projects them again.
    CdcRepairRequired {
        at_commit_ts: u64,
        reason: String,
    },
    CdcInvalidAck {
        slot: String,
        requested: u64,
        delivered: u64,
    },
    InvalidSchema(String),
    TypeMismatch {
        column: String,
        expected: &'static str,
        actual: &'static str,
    },
    NotNullViolation {
        column: String,
    },
    TableNotFound(String),
    TableIdNotFound(TableId),
    TableAlreadyExists(String),
    IndexNotFound(String),
    IndexIdNotFound(IndexId),
    IndexAlreadyExists(String),
    UniqueViolation {
        index: String,
        table: String,
    },
    IndexKeyTooLarge {
        len: usize,
        max: usize,
    },
    WriteConflict {
        row_id: u64,
        holder: TxnId,
    },
    TxnNotActive(TxnId),
    TxnNeedsAbort(TxnId),
    PageFull {
        page_id: PageId,
    },
    PageVersionChainFull {
        page_id: PageId,
        row_id: u64,
    },
    BufferPoolFull,
    ScanCursorFailed,
    PagePinned(PageId),
    /// The open database can no longer accept writes and must be reopened for recovery, either
    /// because a file sync failed (so nobody knows what is on disk) or because a structural change
    /// or drop on a table failed mid-flight.
    RecoveryRequired(RecoveryCause),
    Unsupported(String),
    SqlParse(String),
    SqlPlan(String),
    SqlExec(String),
    UdfFailed {
        function: String,
        reason: UdfFailure,
    },
    InvalidFunction {
        function: String,
        reason: InvalidFunctionReason,
    },
    UdfUnavailable {
        reason: UdfUnavailableReason,
    },
    /// A relation, index or trigger that a prepared statement or an open stream uses was changed or
    /// dropped. Prepare the statement again.
    StatementInvalidated(String),
    /// A schema change needs a moment without active transactions. Holds what was refused, for
    /// example `drop table 't'`. Nothing was changed.
    TransactionsActive(String),
    /// A schema change has to wait until `CREATE INDEX` has finished `index`. `action` is what was
    /// refused, for example `drop table 't'`. Nothing was changed.
    IndexBeingBuilt {
        index: String,
        action: String,
    },
    DuplicateRecursiveKey {
        cte: String,
        round: usize,
    },
    RecursionLimitExceeded {
        cte: String,
        kind: crate::error::RecursionLimitKind,
        count: u64,
        limit: u64,
    },
    ViewNotIncremental(String),
    /// A replay exhausted the saved prefix and must restart from a table snapshot.
    TopKNeedsRows,
    Cancelled,
    /// WAL could not confirm either transaction outcome. Reopen to resolve from the log.
    CommitOutcomeUnknown {
        txn_id: TxnId,
        commit_error: Box<Error>,
        abort_error: Box<Error>,
    },
    /// The transaction committed durably, but Stage 3 could not append its logical CDC frame.
    /// Only the CDC stream is affected; the transaction must **not** be retried.
    CommittedWithDegradedCdc {
        txn_id: TxnId,
        commit_ts: u64,
        source: Box<Error>,
    },
    /// A CDC consumer (a durable slot or a materialized view) was registered *after* this
    /// transaction had already discarded its logical deltas, so it can no longer emit a correct
    /// CDC frame for its own writes.
    ///
    /// The transaction is rejected rather than committed: committing it would publish a
    /// `commit_ts` that is absent from both the new consumer's snapshot and its tail, which is
    /// exactly the lost-commit hole that `Database::create_cdc_slot_with_snapshot` closes. The
    /// transaction is **not** committed and nothing is durable; the caller must abort and retry,
    /// and the retry records its deltas because the arming latch is now set.
    CdcConsumerRaced {
        txn: TxnId,
    },
    LateEvent {
        table: crate::types::TableId,
        column: u32,
        event: i64,
        floor: i64,
    },
    /// Rows changed since the caller of `apply_zset` read them. Nothing was written.
    IngestConflict {
        /// The snapshot the delta was compared with. 0 in a session with a user.
        read_ts: u64,
        total: usize,
        /// The first `fdb::ingest::MAX_REPORTED_CONFLICTS` conflicts.
        rows: Vec<RowConflict>,
    },
    /// The delta can never apply, whatever the table contains. Nothing was written.
    IngestRejected {
        relation: String,
        reason: String,
    },
    /// The relation cannot be an ingest target, or it changed since the target was resolved.
    IngestTargetInvalid(String),
    /// A push skipped a number, so a batch is missing. Nothing was written.
    IngestSequence {
        expected: u64,
        got: u64,
    },
    /// The ingest stream was opened again or dropped, so this handle no longer owns it.
    IngestStreamFenced(String),
    /// A serialized frame is damaged, incomplete or out of order.
    IngestFrameCorrupt(String),
    /// Only the subscription may change this copy of a table. Write at the source instead.
    ReplicatedTableReadOnly {
        table: String,
        subscription: String,
    },
    /// The initial copy of the named subscription is not complete, or was not yet complete in the
    /// snapshot of this transaction.
    SubscriptionNotReady(String),
    SubscriptionNotFound(String),
    /// There is no database user with this name, or not anymore.
    UserNotFound(String),
    /// The user has some right to the relation, but not this one. Or, without a relation, users
    /// cannot run such a statement at all.
    AccessDenied {
        action: String,
        relation: Option<String>,
    },
    /// The host allows this session only other kinds of statements, see
    /// `SqlSession::set_allowed`.
    StatementNotAllowed(StatementKind),
    /// The named thing, such as a prepared statement, was made with other rights than those that
    /// apply now, or by somebody else. Make it again, which may then be refused.
    RightsChanged(String),
    /// Only the host may see why a call of a session with a user failed, with
    /// `SqlSession::last_original_error`.
    Withheld,
    /// Computing a view panicked, which is a bug in fdb or a library. Nothing was changed. With the
    /// text of the panic, which is empty for a user.
    Panicked(String),
    SubscriptionAlreadyExists(String),
    /// The subscription cannot be created or continued like this.
    SubscriptionInvalid(String),
}

/// A transaction, or none if its ID is withheld from a user.
struct Txn(TxnId);

impl fmt::Display for Txn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_none() {
            write!(f, "the transaction")
        } else {
            write!(f, "transaction {}", self.0.0)
        }
    }
}

/// Render an 8-byte file magic as `0x..` hex so a non-ASCII magic is still diagnosable.
struct HexBytes<'a>(&'a [u8; 8]);

impl fmt::Display for HexBytes<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x")?;
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl Error {
    /// Preserve typed cancellation, resource and native function failures.
    /// Callers must be able to decide whether to retry or block a view.
    #[doc(hidden)]
    pub fn explained(self, explain: impl FnOnce(Self) -> Self) -> Self {
        match self {
            Self::Cancelled
            | Self::MemoryLimitExceeded { .. }
            | Self::UdfFailed { .. }
            | Self::InvalidFunction { .. }
            | Self::UdfUnavailable { .. } => self,
            error => explain(error),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Arrow(e) => write!(f, "Arrow error: {e}"),
            Error::InvalidConfig(msg) => write!(f, "invalid configuration: {msg}"),
            Error::CorruptPage { page_id, reason } => {
                write!(f, "corrupt page {}: {reason}", page_id.0)
            }
            Error::CorruptWal { offset, reason } => {
                write!(f, "corrupt WAL at offset {offset}: {reason}")
            }
            Error::MemoryLimitExceeded {
                requested: 0,
                limit: 0,
                scope,
            } => match scope {
                MemoryLimitScope::GlobalViewPool => write!(f, "in-memory view budget exceeded"),
                _ => write!(f, "execution memory limit exceeded"),
            },
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope: _,
            } => write!(
                f,
                "execution memory limit exceeded (requested {requested} bytes, limit {limit} bytes)"
            ),
            Error::ViewMemoryExceeded {
                view,
                requested,
                limit,
            } => write!(
                f,
                "in-memory view '{view}' does not fit into its memory (requested {requested} bytes, limit {limit} bytes)"
            ),
            Error::ViewTooSlow { view, limit } => write!(
                f,
                "in-memory view '{view}' is too slow to be created: it could not catch up with the commits within its time limit ({} ms)",
                limit.as_secs_f64() * 1000.0
            ),
            Error::ViewEvicted {
                view,
                at_commit_ts,
                cause,
                reason,
            } => {
                write!(f, "in-memory view '{view}' was evicted ")?;
                // A user does not learn it.
                if *at_commit_ts != 0 {
                    write!(f, "at commit_ts {at_commit_ts} ")?;
                }
                write!(
                    f,
                    "because view '{cause}' {reason}; drop it and create it again"
                )
            }
            Error::ViewWithoutContents(view) => write!(
                f,
                "materialized view '{view}' was created with contents = none: it delivers changes, but its rows cannot be read"
            ),
            Error::SpillLimitExceeded {
                requested,
                active,
                limit,
            } => write!(
                f,
                "spill limit exceeded: requested {requested} bytes with {active} active (limit {limit})"
            ),
            Error::DatabaseFull { limit: 0, .. } => write!(f, "the database is full"),
            Error::DatabaseFull { used, limit } => write!(
                f,
                "the database is full: {used} of {limit} bytes are in use or set aside; delete rows, then run VACUUM and CHECKPOINT"
            ),
            Error::SpillCorrupt { path, reason } => {
                write!(f, "corrupt spill file '{}': {reason}", path.display())
            }
            Error::CdcCorrupt {
                path,
                offset,
                reason,
            } => write!(
                f,
                "corrupt CDC file '{}' at offset {offset}: {reason}",
                path.display()
            ),
            Error::ViewCheckpointCorrupt { view, path, reason } => write!(
                f,
                "corrupt checkpoint of materialized view '{view}' in '{}': {reason}",
                path.display()
            ),
            Error::CdcSlotExpired {
                slot,
                requested_ts: 0,
                min_available_ts: 0,
            } => write!(
                f,
                "the changes for '{slot}' were given up before they were read"
            ),
            Error::CdcSlotExpired {
                slot,
                requested_ts,
                min_available_ts,
            } => write!(
                f,
                "CDC slot '{slot}' requested commit_ts {requested_ts}, which was evicted (min available: {min_available_ts})"
            ),
            Error::CdcSlotNotFound(name) => write!(f, "CDC slot '{name}' not found"),
            Error::CdcInvalidSubscription(reason) => {
                write!(f, "invalid CDC subscription: {reason}")
            }
            Error::CdcBootstrapPending(name) => {
                write!(f, "CDC slot '{name}' bootstrap is incomplete")
            }
            Error::CdcStaleGeneration(name) => write!(f, "stale CDC slot generation for '{name}'"),
            Error::CdcRepairRequired {
                at_commit_ts,
                reason,
            } => write!(
                f,
                "CDC log is incomplete from commit_ts {at_commit_ts}, reopen the database to repair it from the WAL: {reason}"
            ),
            Error::CdcInvalidAck {
                slot,
                requested,
                delivered,
            } => write!(
                f,
                "invalid CDC acknowledgement {requested} for '{slot}' (delivered through {delivered})"
            ),
            Error::CdcSlotAlreadyExists(name) => write!(f, "CDC slot '{name}' already exists"),
            Error::UnsupportedFileFormat { found, expected } => write!(
                f,
                "file magic \"{}\" (hex {}) was written by an incompatible fdb on-disk format \
                 (expected \"{}\", hex {}); fdb has no in-place migration or downgrade -- export \
                 the data with a build that reads that format and reload it here",
                String::from_utf8_lossy(found),
                HexBytes(found),
                String::from_utf8_lossy(*expected),
                HexBytes(expected)
            ),
            Error::UnsupportedFormatVersion { found, expected } => write!(
                f,
                "on-disk format version {found} is not supported by this build (expected \
                 {expected}); fdb has no in-place migration or downgrade, and a checkpoint \
                 cannot convert between versions -- export the data with a build that reads \
                 version {found} and reload it here"
            ),
            Error::InvalidSchema(msg) => write!(f, "invalid schema: {msg}"),
            Error::TypeMismatch {
                column,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "type mismatch for column '{column}': expected {expected}, got {actual}"
                )
            }
            Error::NotNullViolation { column } => {
                write!(f, "NOT NULL constraint violated for column '{column}'")
            }
            Error::TableNotFound(name) => write!(f, "table '{name}' not found"),
            Error::TableIdNotFound(id) => write!(f, "table id {} not found", id.0),
            Error::TableAlreadyExists(name) => write!(f, "table '{name}' already exists"),
            Error::IndexNotFound(name) => write!(f, "index '{name}' not found"),
            Error::IndexIdNotFound(id) => write!(f, "index id {} not found", id.0),
            Error::IndexAlreadyExists(name) => write!(f, "index '{name}' already exists"),
            Error::UniqueViolation { index, table } if index.is_empty() => {
                write!(
                    f,
                    "duplicate key value violates a unique constraint on table '{table}'"
                )
            }
            Error::UniqueViolation { index, table } => {
                write!(
                    f,
                    "duplicate key value violates unique constraint '{index}' on table '{table}'"
                )
            }
            Error::IndexKeyTooLarge { len, max } => {
                write!(
                    f,
                    "index key length {len} bytes exceeds maximum {max} bytes"
                )
            }
            Error::WriteConflict { holder, .. } if holder.is_none() => {
                write!(f, "MVCC write-write conflict")
            }
            Error::WriteConflict { row_id, holder } => {
                write!(
                    f,
                    "MVCC write-write conflict on row {row_id} (conflicting txn {})",
                    holder.0
                )
            }
            Error::TxnNotActive(txn) => write!(f, "{} is not active", Txn(*txn)),
            Error::TxnNeedsAbort(txn) => {
                write!(f, "{} must abort after a failed write", Txn(*txn))
            }
            Error::PageFull { page_id } => write!(f, "page {} is full", page_id.0),
            Error::PageVersionChainFull { page_id, row_id } => {
                write!(
                    f,
                    "page {} cannot split single row {} MVCC version chain",
                    page_id.0, row_id
                )
            }
            Error::BufferPoolFull => write!(f, "buffer pool has no unpinned frames to evict"),
            Error::ScanCursorFailed => write!(f, "scan cursor cannot resume after a failed read"),
            Error::PagePinned(page_id) => write!(f, "cannot free pinned page {}", page_id.0),
            Error::RecoveryRequired(RecoveryCause::SyncFailed { file, message }) => write!(
                f,
                "cannot sync {file}, reopen the database for recovery: {message}"
            ),
            Error::RecoveryRequired(RecoveryCause::PriorSyncFailure) => write!(
                f,
                "a sync has failed, so writing requires reopening the database for recovery"
            ),
            Error::RecoveryRequired(RecoveryCause::Table(table)) => write!(
                f,
                "table {} requires reopening the database for recovery",
                table.0
            ),
            Error::Unsupported(msg) => write!(f, "unsupported: {msg}"),
            Error::SqlParse(msg) => write!(f, "SQL parse error: {msg}"),
            Error::SqlPlan(msg) => write!(f, "SQL plan error: {msg}"),
            Error::SqlExec(msg) => write!(f, "SQL execution error: {msg}"),
            Error::StatementInvalidated(reason) => {
                write!(f, "prepared statement invalidated: {reason}")
            }
            Error::TransactionsActive(action) => write!(
                f,
                "SQL execution error: cannot {action} while transactions are active"
            ),
            Error::IndexBeingBuilt { index, action } => write!(
                f,
                "SQL execution error: cannot {action} while index '{index}' is being built"
            ),
            Error::DuplicateRecursiveKey { cte, round } => write!(
                f,
                "recursive CTE '{cte}' produced duplicate keys in round {round}; group by the key"
            ),
            Error::RecursionLimitExceeded {
                cte,
                kind,
                count,
                limit,
            } => write!(
                f,
                "recursive CTE '{cte}' exceeded {} limit of {limit} (reached {count})",
                match kind {
                    RecursionLimitKind::Rounds => "max_recursion_rounds",
                    RecursionLimitKind::Rows => "max_recursion_rows",
                }
            ),
            Error::TopKNeedsRows => write!(f, "LIMIT view requires a fresh snapshot"),
            Error::ViewNotIncremental(msg) => {
                write!(f, "materialized view query is not incrementalizable: {msg}")
            }
            Error::ViewBlocked { view, reason } => {
                write!(f, "materialized view '{view}' is blocked: {reason}")
            }
            Error::UdfFailed { function, reason } => write!(f, "function '{function}' {reason}"),
            Error::InvalidFunction { function, reason } => {
                let why = match reason {
                    InvalidFunctionReason::InvalidSignature => "unsupported signature",
                    InvalidFunctionReason::InvalidFile => "invalid file",
                    InvalidFunctionReason::MissingExport => "missing export",
                };
                write!(f, "invalid function '{function}': {why}")
            }
            Error::UdfUnavailable { reason } => {
                let why = match reason {
                    UdfUnavailableReason::Disabled => "native functions are disabled",
                    UdfUnavailableReason::UnsupportedPlatform => "unsupported platform",
                    UdfUnavailableReason::Launch => "launch failed",
                    UdfUnavailableReason::Confinement => "confinement failed",
                };
                write!(f, "function worker unavailable: {why}")
            }
            Error::Cancelled => write!(f, "query cancelled"),
            Error::CommitOutcomeUnknown {
                txn_id,
                commit_error,
                abort_error,
            } => write!(
                f,
                "{} outcome is unknown; reopen for recovery (commit: {commit_error}, abort: {abort_error})",
                Txn(*txn_id)
            ),
            Error::CommittedWithDegradedCdc { commit_ts: 0, .. } => write!(
                f,
                "the transaction IS COMMITTED and durable -- do NOT retry it; only the logical CDC \
                 stream is affected"
            ),
            Error::CommittedWithDegradedCdc {
                txn_id,
                commit_ts,
                source,
            } => {
                // A DDL event commits under `TxnId::NONE`, so name it as such rather than
                // reporting a nonexistent "transaction 0".
                if txn_id.is_none() {
                    write!(f, "the schema change")?;
                } else {
                    write!(f, "transaction {}", txn_id.0)?;
                }
                write!(
                    f,
                    " IS COMMITTED and durable at commit_ts {commit_ts} -- do NOT retry it; only \
                     the logical CDC stream is affected: appending its change frame failed \
                     ({source}), so the CDC log is marked degraded and refuses later frames \
                     rather than leaving a silent mid-stream gap. Reopening the database \
                     re-projects this frame from wal.log and heals the stream"
                )
            }
            Error::LateEvent {
                table,
                column,
                event,
                floor,
            } => write!(
                f,
                "event time {event} precedes floor {floor} on table {} column {column}",
                table.0
            ),
            Error::IngestConflict {
                read_ts,
                total,
                rows,
            } => {
                write!(f, "{total} row(s) of the delta conflict with the snapshot")?;
                // Withheld from a user.
                if *read_ts != 0 {
                    write!(f, " at commit_ts {read_ts}")?;
                }
                match rows.first() {
                    Some(row) => write!(f, ", first in '{}': {}", row.relation, row.kind),
                    None => Ok(()),
                }
            }
            Error::IngestRejected { relation, reason } => {
                write!(f, "delta for '{relation}' rejected: {reason}")
            }
            Error::IngestTargetInvalid(reason) => write!(f, "invalid ingest target: {reason}"),
            Error::IngestSequence { expected, got } => write!(
                f,
                "batch {got} pushed to an ingest stream that expects batch {expected}"
            ),
            Error::IngestStreamFenced(name) => write!(
                f,
                "ingest stream '{name}' was opened again or dropped, this handle is no longer valid"
            ),
            Error::IngestFrameCorrupt(reason) => write!(f, "corrupt frame: {reason}"),
            Error::ReplicatedTableReadOnly {
                table,
                subscription,
            } => write!(
                f,
                "table '{table}' is a copy that only subscription '{subscription}' may change, \
                 write at the source instead"
            ),
            Error::SubscriptionNotReady(name) => write!(
                f,
                "the initial copy of subscription '{name}' is not complete in this snapshot"
            ),
            Error::UserNotFound(name) => write!(f, "user '{name}' not found"),
            Error::AccessDenied {
                action,
                relation: Some(relation),
            } => write!(f, "access denied: no {action} right to '{relation}'"),
            Error::AccessDenied {
                action,
                relation: None,
            } => write!(f, "access denied: a user cannot run {action}"),
            Error::StatementNotAllowed(kind) => {
                write!(f, "this session does not allow {} statements", kind.name())
            }
            Error::RightsChanged(what) => write!(
                f,
                "{what} was made with other rights than those that apply now, make it again"
            ),
            Error::Withheld => write!(f, "the statement failed, only the host can see why"),
            Error::Panicked(text) => fmt_panic(f, text),
            Error::SubscriptionNotFound(name) => write!(f, "subscription '{name}' not found"),
            Error::SubscriptionAlreadyExists(name) => {
                write!(f, "subscription '{name}' already exists")
            }
            Error::SubscriptionInvalid(reason) => write!(f, "invalid subscription: {reason}"),
            Error::CdcConsumerRaced { txn } => write!(
                f,
                "{} is NOT committed: a CDC consumer (durable slot or materialized \
                 view) was registered after the transaction had already discarded its logical \
                 deltas, so it cannot emit a correct change frame -- abort and retry it; the \
                 retry records its deltas",
                Txn(*txn)
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Arrow(e) => Some(e),
            Error::CommitOutcomeUnknown { abort_error, .. } => Some(abort_error),
            Error::CommittedWithDegradedCdc { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Why a row of a delta does not fit the current contents of its target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictKind {
    /// The key of a retracted row exists with other values.
    RowChanged,
    /// The retracted row does not exist, or the filter of the view excludes it now.
    RowMissing,
    /// Fewer equal rows exist than the delta retracts.
    TooFewCopies,
    /// The primary key of an inserted row is taken.
    KeyExists,
    /// The named unique index already contains the key of an inserted row. The name is empty if a
    /// user must not know it.
    UniqueTaken(String),
}

impl fmt::Display for ConflictKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RowChanged => write!(f, "a retracted row has other values now"),
            Self::RowMissing => write!(f, "a retracted row does not exist"),
            Self::TooFewCopies => write!(f, "fewer copies of a row exist than were retracted"),
            Self::KeyExists => write!(f, "the primary key of an inserted row is taken"),
            Self::UniqueTaken(index) if index.is_empty() => {
                write!(f, "a unique index contains the key of an inserted row")
            }
            Self::UniqueTaken(index) => {
                write!(
                    f,
                    "unique index '{index}' contains the key of an inserted row"
                )
            }
        }
    }
}

/// One conflict of an [`Error::IngestConflict`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowConflict {
    pub relation: String,
    pub kind: ConflictKind,
    /// The retracted row. `None` if an inserted row caused the conflict.
    pub expected: Option<RowTuple>,
    /// The row that exists instead, or that holds the key of the inserted row. Contains only what
    /// the relation shows, and is `None` if a view does not show the row at all.
    pub current: Option<RowTuple>,
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<arrow_schema::ArrowError> for Error {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Error::Arrow(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reason_of_an_eviction_does_not_quote_a_long_value() {
        let text = |err: Error| match EvictionReason::of(&err) {
            EvictionReason::Failed(text) => text,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            text(Error::SqlExec("division by zero".into())),
            "SQL execution error: division by zero"
        );
        // Neither cut inside of a character nor longer than the limit.
        for shift in 0..4 {
            let long = format!("{}{}", "x".repeat(shift), "é€".repeat(100_000));
            let text = text(Error::SqlExec(long));
            assert!(text.ends_with('…') && (990..=1003).contains(&text.len()));
        }
    }
}
