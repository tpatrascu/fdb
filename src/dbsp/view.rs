//! Unified spine-backed DBSP [`MaterializedView`], topological [`ViewRegistry`],
//! background `AsyncViewWorker`, and bounded in-memory [`ViewCdcHub`] / [`ViewCdcSubscription`].
//!
//! # Lock Hierarchy (Strictly Acyclic)
//! `ViewRegistry::inner` -> `MaterializedView::reservations` -> `MaterializedView::circuit`
//! -> `MaterializedView::output_snapshot` -> `MaterializedView::progress` -> `ViewCdcHub::inner`.
//!
//! Lock-free query readers acquire ONLY `output_snapshot.read()` briefly to clone an immutable
//! [`SpineSnapshot`] handle in constant time and stream all batches without holding any view lock.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use arrow_array::Int64Array;
use arrow_schema::SchemaRef;

use crate::cdc::log::CdcLog;
use crate::cdc::reader::{AdmittedCdcBatch, AdmittedReadOutcome};
use crate::cdc::{CdcBatch, CdcEntry, CdcReader};
use crate::dbsp::checkpoint::{ViewCapture, ViewStore};
use crate::dbsp::circuit::{
    CircuitCommitMode, DbspCircuit, LinearCircuitEval, LinearEvalOutcome, PreparedCircuitStep,
    RetiredCircuitResources, ScanKey, ViewSpineStats,
};
use crate::dbsp::ops::extract_row_values;
use crate::dbsp::readers::TableReaders;
use crate::dbsp::retire::RetireSlots;
use crate::dbsp::step::{CommitSteps, StepControl, StepLimit, StepTimer};
use crate::dbsp::usage::{UsageClock, ViewUsage};
use crate::error::{Error, EvictionReason, MemoryLimitScope, Result};
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::spill::spine::runs_key_weight_bound;
use crate::exec::spill::{
    ColumnarSpine, CommitMergeBudget, MemSpineRun, MemoryManager, MemoryReservation,
    ReservationKind, RetiredSpineResources, SpillManager, SpineRun, SpineRunList, SpineRuns,
    SpineSnapshot, ViewMemoryBudget, ViewPoolStats, exec_batch_memory_bytes,
};
use crate::exec::udf::{FunctionId, UdfCall};
use crate::exec::{AtomicExecutionStats, stop};
use crate::page::meta::{ViewRefreshMode, ViewStorage, ViewTableBinding};
use crate::panics::contained;
use crate::rights::rights_changed;
use crate::sql::ir::PlanGraph;
use crate::sql::types::ColumnMeta;
use crate::storage::usage::Reserve;
use crate::types::{TableId, TxnId, UserId, Value, ViewId};

// Globally unique per-registration identifier so prepared statements detect drop/recreate.
static NEXT_VIEW_REGISTRATION_ID: AtomicU64 = AtomicU64::new(1);

/// Default maximum pending commits queued per `open_view_cdc_reader` subscriber before eviction.
pub const DEFAULT_VIEW_CDC_MAX_BATCHES: usize = 4096;
/// Default maximum retained delta bytes (RAM + spill estimate) queued per view CDC subscriber.
pub const DEFAULT_VIEW_CDC_MAX_BYTES: usize = 64 * 1024 * 1024;

// ============================================================================
// Async Worker Terminal Error
// ============================================================================

/// Cloneable record of the error that terminated an async view worker.
///
/// [`Error`] is not `Clone` (it wraps `io::Error` and `ArrowError`), yet every barrier and view
/// CDC tail must observe the failure. Each one rebuilds a fresh [`Error`] of the original variant
/// where the variant carries only plain data, so a consumer can still match on, e.g.,
/// [`Error::CdcSlotExpired`] instead of parsing an [`Error::SqlExec`] string.
#[derive(Clone, Debug)]
pub(crate) struct ViewTerminalError {
    kind: ViewTerminalErrorKind,
    /// `Display` of the original error, served by [`MaterializedView::last_error`].
    message: String,
}

#[derive(Clone, Debug)]
enum ViewTerminalErrorKind {
    CdcSlotExpired {
        slot: String,
        requested_ts: u64,
        min_available_ts: u64,
    },
    CdcCorrupt {
        path: std::path::PathBuf,
        offset: u64,
        reason: String,
    },
    SpillLimitExceeded {
        requested: u64,
        active: u64,
        limit: u64,
    },
    SpillCorrupt {
        path: std::path::PathBuf,
        reason: String,
    },
    MemoryLimitExceeded {
        requested: usize,
        limit: usize,
        scope: MemoryLimitScope,
    },
    RecursionLimitExceeded {
        cte: String,
        kind: crate::error::RecursionLimitKind,
        count: u64,
        limit: u64,
    },
    UdfFailed(String, crate::error::UdfFailure),
    InvalidFunction(String, crate::error::InvalidFunctionReason),
    UdfUnavailable(crate::error::UdfUnavailableReason),
    Cancelled,
    Io(std::io::ErrorKind),
    /// The text of the panic.
    Panicked(String),
    /// An in-memory view that gave up its contents.
    Evicted(Arc<EvictionInfo>),
    /// Any other variant: surfaced as [`Error::SqlExec`] naming the view, as before.
    Other,
}

#[derive(Debug)]
struct EvictionInfo {
    /// Set when the eviction is published. The commit gets its number after this is built.
    at_commit_ts: AtomicU64,
    /// The view where it started.
    cause: String,
    reason: EvictionReason,
}

impl EvictionInfo {
    fn new(cause: &str, reason: EvictionReason) -> Self {
        Self {
            at_commit_ts: AtomicU64::new(0),
            cause: cause.to_string(),
            reason,
        }
    }

    fn to_error(&self, view_name: &str) -> Error {
        Error::ViewEvicted {
            view: view_name.to_string(),
            at_commit_ts: self.at_commit_ts.load(Ordering::Acquire),
            cause: self.cause.clone(),
            reason: self.reason.clone(),
        }
    }
}

/// Whether an in-memory view that fails with `err` is given up, instead of the commit.
///
/// The query of a view must not be able to stop writes, so everything that evaluating it can
/// report evicts. The commit fails if storage does or if the step was cancelled. Errors that a
/// step cannot return do not evict either: they mean that something else is wrong.
///
/// There is no wildcard, so that every new error gets a decision.
fn evicts(err: &Error) -> bool {
    match err {
        // Reading the changes of a durable view.
        Error::Arrow(arrow_schema::ArrowError::IoError(..)) => false,

        Error::Arrow(_)
        | Error::MemoryLimitExceeded { .. }
        | Error::InvalidConfig(_)
        | Error::InvalidSchema(_)
        | Error::TypeMismatch { .. }
        | Error::NotNullViolation { .. }
        | Error::IndexKeyTooLarge { .. }
        | Error::Unsupported(_)
        | Error::SqlParse(_)
        | Error::SqlPlan(_)
        | Error::SqlExec(_)
        | Error::UdfFailed { .. }
        | Error::InvalidFunction { .. }
        | Error::UdfUnavailable { .. }
        | Error::DuplicateRecursiveKey { .. }
        | Error::RecursionLimitExceeded { .. }
        | Error::ViewNotIncremental(_) => true,

        // A bug, but only this query is known to trigger it.
        Error::Panicked(_) => true,

        // Storage, and a full disk, database or spill limit.
        Error::Io(_)
        | Error::CorruptPage { .. }
        | Error::CorruptWal { .. }
        | Error::CdcCorrupt { .. }
        | Error::ViewCheckpointCorrupt { .. }
        | Error::SpillCorrupt { .. }
        | Error::SpillLimitExceeded { .. }
        | Error::DatabaseFull { .. }
        | Error::UnsupportedFileFormat { .. }
        | Error::UnsupportedFormatVersion { .. }
        | Error::RecoveryRequired(_)
        | Error::BufferPoolFull
        | Error::ScanCursorFailed
        | Error::PagePinned(_)
        | Error::PageFull { .. }
        | Error::PageVersionChainFull { .. }
        | Error::Cancelled => false,

        // Not from a step.
        Error::ViewMemoryExceeded { .. }
        | Error::ViewTooSlow { .. }
        | Error::ViewEvicted { .. }
        | Error::ViewWithoutContents(_)
        | Error::ViewBlocked { .. }
        | Error::CdcSlotExpired { .. }
        | Error::CdcSlotNotFound(_)
        | Error::CdcSlotAlreadyExists(_)
        | Error::CdcInvalidSubscription(_)
        | Error::CdcBootstrapPending(_)
        | Error::CdcStaleGeneration(_)
        | Error::CdcRepairRequired { .. }
        | Error::CdcInvalidAck { .. }
        | Error::TableNotFound(_)
        | Error::TableIdNotFound(_)
        | Error::TableAlreadyExists(_)
        | Error::IndexNotFound(_)
        | Error::IndexIdNotFound(_)
        | Error::IndexAlreadyExists(_)
        | Error::UniqueViolation { .. }
        | Error::WriteConflict { .. }
        | Error::TxnNotActive(_)
        | Error::TxnNeedsAbort(_)
        | Error::StatementInvalidated(_)
        | Error::TransactionsActive(_)
        | Error::IndexBeingBuilt { .. }
        | Error::CommitOutcomeUnknown { .. }
        | Error::CommittedWithDegradedCdc { .. }
        | Error::CdcConsumerRaced { .. }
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
        | Error::SubscriptionAlreadyExists(_)
        | Error::SubscriptionInvalid(_)
        | Error::UserNotFound(_)
        | Error::AccessDenied { .. }
        | Error::StatementNotAllowed(_)
        | Error::RightsChanged(_)
        | Error::TopKNeedsRows
        | Error::Withheld => false,
    }
}

/// [`Error::Panicked`] with the name of the view, for the host.
fn panicked_in(view_name: &str, text: &str) -> Error {
    Error::Panicked(format!("materialized view '{view_name}': {text}"))
}

impl ViewTerminalError {
    fn evicted(info: Arc<EvictionInfo>) -> Self {
        Self {
            kind: ViewTerminalErrorKind::Evicted(info),
            message: String::new(),
        }
    }

    fn message(&self, view_name: &str) -> String {
        match &self.kind {
            ViewTerminalErrorKind::Evicted(info) => info.to_error(view_name).to_string(),
            _ => self.message.clone(),
        }
    }

    pub(crate) fn from_error(err: &Error) -> Self {
        let kind = match err {
            Error::CdcSlotExpired {
                slot,
                requested_ts,
                min_available_ts,
            } => ViewTerminalErrorKind::CdcSlotExpired {
                slot: slot.clone(),
                requested_ts: *requested_ts,
                min_available_ts: *min_available_ts,
            },
            Error::CdcCorrupt {
                path,
                offset,
                reason,
            } => ViewTerminalErrorKind::CdcCorrupt {
                path: path.clone(),
                offset: *offset,
                reason: reason.clone(),
            },
            Error::SpillLimitExceeded {
                requested,
                active,
                limit,
            } => ViewTerminalErrorKind::SpillLimitExceeded {
                requested: *requested,
                active: *active,
                limit: *limit,
            },
            Error::SpillCorrupt { path, reason } => ViewTerminalErrorKind::SpillCorrupt {
                path: path.clone(),
                reason: reason.clone(),
            },
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope,
            } => ViewTerminalErrorKind::MemoryLimitExceeded {
                requested: *requested,
                limit: *limit,
                scope: *scope,
            },
            Error::RecursionLimitExceeded {
                cte,
                kind,
                count,
                limit,
            } => ViewTerminalErrorKind::RecursionLimitExceeded {
                cte: cte.clone(),
                kind: *kind,
                count: *count,
                limit: *limit,
            },
            Error::UdfFailed { function, reason } => {
                ViewTerminalErrorKind::UdfFailed(function.clone(), *reason)
            }
            Error::InvalidFunction { function, reason } => {
                ViewTerminalErrorKind::InvalidFunction(function.clone(), *reason)
            }
            Error::UdfUnavailable { reason } => ViewTerminalErrorKind::UdfUnavailable(*reason),
            Error::Cancelled => ViewTerminalErrorKind::Cancelled,
            Error::Io(e) => ViewTerminalErrorKind::Io(e.kind()),
            Error::Panicked(text) => ViewTerminalErrorKind::Panicked(text.clone()),
            _ => ViewTerminalErrorKind::Other,
        };
        Self {
            kind,
            message: err.to_string(),
        }
    }

    /// Rebuild a fresh typed [`Error`] for one consumer of the failed view `view_name`.
    pub(crate) fn to_error(&self, view_name: &str) -> Error {
        match &self.kind {
            ViewTerminalErrorKind::CdcSlotExpired {
                slot,
                requested_ts,
                min_available_ts,
            } => Error::CdcSlotExpired {
                slot: slot.clone(),
                requested_ts: *requested_ts,
                min_available_ts: *min_available_ts,
            },
            ViewTerminalErrorKind::CdcCorrupt {
                path,
                offset,
                reason,
            } => Error::CdcCorrupt {
                path: path.clone(),
                offset: *offset,
                reason: reason.clone(),
            },
            ViewTerminalErrorKind::SpillLimitExceeded {
                requested,
                active,
                limit,
            } => Error::SpillLimitExceeded {
                requested: *requested,
                active: *active,
                limit: *limit,
            },
            ViewTerminalErrorKind::SpillCorrupt { path, reason } => Error::SpillCorrupt {
                path: path.clone(),
                reason: reason.clone(),
            },
            ViewTerminalErrorKind::MemoryLimitExceeded {
                requested,
                limit,
                scope,
            } => Error::MemoryLimitExceeded {
                requested: *requested,
                limit: *limit,
                scope: *scope,
            },
            ViewTerminalErrorKind::RecursionLimitExceeded {
                cte,
                kind,
                count,
                limit,
            } => Error::RecursionLimitExceeded {
                cte: cte.clone(),
                kind: *kind,
                count: *count,
                limit: *limit,
            },
            ViewTerminalErrorKind::UdfFailed(function, reason) => Error::UdfFailed {
                function: function.clone(),
                reason: *reason,
            },
            ViewTerminalErrorKind::InvalidFunction(function, reason) => Error::InvalidFunction {
                function: function.clone(),
                reason: *reason,
            },
            ViewTerminalErrorKind::UdfUnavailable(reason) => {
                Error::UdfUnavailable { reason: *reason }
            }
            ViewTerminalErrorKind::Cancelled => Error::Cancelled,
            ViewTerminalErrorKind::Evicted(info) => info.to_error(view_name),
            ViewTerminalErrorKind::Io(kind) => Error::Io(std::io::Error::new(
                *kind,
                format!(
                    "async materialized view '{view_name}' failed: {}",
                    self.message
                ),
            )),
            ViewTerminalErrorKind::Panicked(text) => panicked_in(view_name, text),
            ViewTerminalErrorKind::Other => Error::SqlExec(format!(
                "async materialized view '{view_name}' failed: {}",
                self.message
            )),
        }
    }
}

// ============================================================================
// Bounded View CDC Hub & Subscription (`open_view_cdc_reader`)
// ============================================================================

struct QueuedViewCdcItem {
    commit_ts: u64,
    txn_id: TxnId,
    delta: SpineSnapshot,
    est_bytes: usize,
}

struct ViewCdcSubscriberState {
    queue: VecDeque<QueuedViewCdcItem>,
    /// The queue a Stage-3 eviction detached, paired with its `MemoryReservation` and parked here
    /// (by moving the `VecDeque` and `MemoryReservation`, which allocates nothing) so the
    /// subscriber's own thread drops the storage before releasing the reservation outside every
    /// publication lock.
    evicted: Option<(VecDeque<QueuedViewCdcItem>, MemoryReservation)>,
    /// Admitted `MemoryManager` charge (`ReservationKind::ViewCdc`) for this subscriber's
    /// preallocated ring buffer. Moved into `evicted` on eviction or dropped on unsubscribe.
    ring_res: Option<MemoryReservation>,
    max_batches: usize,
    max_bytes: usize,
    queued_bytes: usize,
    last_delivered_ts: u64,
    expired: bool,
    expired_requested_ts: u64,
    expired_min_avail_ts: u64,
    /// Whose rights the reader needs, `None` for one of the host.
    user: Option<UserId>,
    /// The user lost a right that the reader needs. Like [`ViewCdcHubInner::revoked`], but only for
    /// this subscriber.
    revoked: bool,
}

/// What a subscriber has not read, with the memory reserved for it. The queue is dropped first.
type UnreadChanges = (VecDeque<QueuedViewCdcItem>, Option<MemoryReservation>);

impl ViewCdcSubscriberState {
    fn take_unread(&mut self) -> UnreadChanges {
        self.queued_bytes = 0;
        (std::mem::take(&mut self.queue), self.ring_res.take())
    }
}

/// Pre-admitted subscriber ring buffer allocated outside all view/hub locks.
struct PreparedViewCdcRing {
    queue: VecDeque<QueuedViewCdcItem>,
    ring_res: MemoryReservation,
    max_batches: usize,
    max_bytes: usize,
}

struct ViewCdcHubInner {
    next_sub_id: u64,
    closed: bool,
    subscribers: HashMap<u64, ViewCdcSubscriberState>,
    /// Set while the async worker applies a multi-commit coalesced step. Enrollment waits for it
    /// to clear so a new subscriber never receives one event spanning several source commits.
    coalescing: bool,
    epoch: Option<Arc<crate::cdc::view_log::Epoch>>,
    /// Enrollments that have announced themselves but not yet subscribed. A pending enrollment
    /// prevents the async worker from starting a new coalesced step.
    pending_enrollments: usize,
    /// Set once the async worker terminates with an error. Every subscriber drains its queue,
    /// then receives this error instead of blocking for events that will never arrive.
    terminal: Option<Arc<ViewTerminalError>>,
    /// Set by [`MaterializedView::revoke`]. Unlike `terminal`, it comes before what is queued.
    revoked: bool,
}

/// Fan-out publication hub for live [`CdcEntry::ViewZSetDelta`] subscribers attached to one
/// [`MaterializedView`].
pub(crate) struct ViewCdcHub {
    view_id: ViewId,
    view_name: String,
    memory: Arc<MemoryManager>,
    max_batches: AtomicUsize,
    max_bytes: AtomicUsize,
    subscriber_count: AtomicUsize,
    #[cfg(test)]
    waiting: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    inner: Mutex<ViewCdcHubInner>,
    cv: Condvar,
}

impl ViewCdcHub {
    pub(crate) fn new(view_id: ViewId, view_name: String, memory: Arc<MemoryManager>) -> Self {
        let item_bytes = size_of::<QueuedViewCdcItem>().max(1);
        // The ring is allocated at once. Many views with a reader each share the pool of a user.
        let ring_bytes = match memory.user_pool() {
            Some(pool) => (memory.limit_bytes() / 8).min(pool.limit_bytes() / 512),
            None => memory.limit_bytes() / 8,
        };
        let default_batches = DEFAULT_VIEW_CDC_MAX_BATCHES.min((ring_bytes / item_bytes).max(16));
        let max_bytes = if view_id.is_in_memory() {
            // Queued deltas are charged to the view. Give up a slow subscriber before it costs
            // the view its room.
            DEFAULT_VIEW_CDC_MAX_BYTES.min(memory.limit_bytes() / 4)
        } else {
            DEFAULT_VIEW_CDC_MAX_BYTES
        };
        Self::with_limits(view_id, view_name, memory, default_batches, max_bytes)
    }

    pub(crate) fn with_limits(
        view_id: ViewId,
        view_name: String,
        memory: Arc<MemoryManager>,
        max_batches: usize,
        max_bytes: usize,
    ) -> Self {
        Self {
            view_id,
            view_name,
            memory,
            max_batches: AtomicUsize::new(max_batches.max(1)),
            max_bytes: AtomicUsize::new(max_bytes.max(1)),
            subscriber_count: AtomicUsize::new(0),
            #[cfg(test)]
            waiting: Mutex::new(None),
            inner: Mutex::new(ViewCdcHubInner {
                next_sub_id: 1,
                closed: false,
                subscribers: HashMap::new(),
                coalescing: false,
                epoch: None,
                pending_enrollments: 0,
                terminal: None,
                revoked: false,
            }),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn set_limits(&self, max_batches: usize, max_bytes: usize) {
        self.max_batches
            .store(max_batches.max(1), Ordering::Release);
        self.max_bytes.store(max_bytes.max(1), Ordering::Release);
    }

    /// Admit and preallocate one subscriber's bounded ring buffer outside all view/hub locks so
    /// Stage-3 `publish` never allocates and tight memory caps are enforced cleanly.
    fn prepare_subscriber_ring(&self) -> Result<PreparedViewCdcRing> {
        let max_batches = self.max_batches.load(Ordering::Acquire);
        let max_bytes = self.max_bytes.load(Ordering::Acquire);
        // `VecDeque::with_capacity(n)` allocates at least `n + 1` rounded up to a power of two
        // (or `n` slots depending on std layout); pre-admit the conservative power-of-two bound
        // and shrink to the exact allocated capacity after construction.
        let est_slots = max_batches
            .saturating_add(1)
            .checked_next_power_of_two()
            .unwrap_or(max_batches.saturating_add(1));
        let est_ring_bytes = est_slots.saturating_mul(size_of::<QueuedViewCdcItem>());
        let mut ring_res = self.memory.reserve_with_kind(
            "view_cdc_subscriber_ring",
            ReservationKind::ViewCdc,
            None,
        );
        ring_res.try_grow(est_ring_bytes)?;
        let queue = VecDeque::with_capacity(max_batches);
        let actual_ring_bytes = queue
            .capacity()
            .max(max_batches)
            .saturating_mul(size_of::<QueuedViewCdcItem>());
        ring_res.resize(actual_ring_bytes)?;
        Ok(PreparedViewCdcRing {
            queue,
            ring_res,
            max_batches,
            max_bytes,
        })
    }

    /// Install a subscriber. The caller's [`EnrollmentGuard`] withdraws its pending enrollment
    /// in the same critical section.
    fn subscribe_prepared(
        self: &Arc<Self>,
        start_position: u64,
        ring: PreparedViewCdcRing,
        user: Option<UserId>,
    ) -> ViewCdcSubscription {
        let mut guard = self.inner.lock().unwrap();
        guard.pending_enrollments = guard.pending_enrollments.saturating_sub(1);
        let sub_id = guard.next_sub_id;
        guard.next_sub_id = guard.next_sub_id.wrapping_add(1).max(1);
        guard.subscribers.insert(
            sub_id,
            ViewCdcSubscriberState {
                queue: ring.queue,
                evicted: None,
                ring_res: Some(ring.ring_res),
                max_batches: ring.max_batches,
                max_bytes: ring.max_bytes,
                queued_bytes: 0,
                last_delivered_ts: start_position,
                expired: false,
                expired_requested_ts: 0,
                expired_min_avail_ts: 0,
                user,
                revoked: false,
            },
        );
        self.subscriber_count.fetch_add(1, Ordering::Release);
        ViewCdcSubscription {
            hub: Arc::clone(self),
            sub_id,
            view_id: self.view_id,
            view_name: self.view_name.clone(),
            position: start_position,
            stale: None,
        }
    }

    /// Announce an enrollment and wait until no coalesced async step is in flight.
    ///
    /// Must be called before taking any view lock: the coalesced step publishes under
    /// `output_snapshot.write()`, which an enrolling reader would otherwise block. The returned
    /// guard withdraws the announcement when it drops unless [`EnrollmentGuard::subscribe`]
    /// consumed it, so an early return or a panic never leaves coalescing disabled.
    pub(crate) fn begin_enrollment(self: &Arc<Self>) -> EnrollmentGuard<'_> {
        let mut guard = self.inner.lock().unwrap();
        guard.pending_enrollments += 1;
        #[cfg(test)]
        self.cv.notify_all();
        while guard.coalescing && !guard.closed {
            guard = self.cv.wait(guard).unwrap();
        }
        EnrollmentGuard {
            hub: self,
            active: true,
        }
    }

    #[cfg(test)]
    fn pending_enrollments(&self) -> usize {
        self.inner.lock().unwrap().pending_enrollments
    }

    /// Start a coalesced async step if no subscriber exists or is enrolling. While the returned
    /// guard lives, enrollment waits, so subscribers only ever observe per-commit events.
    fn try_begin_coalesce(self: &Arc<Self>) -> Option<CoalesceGuard> {
        let mut guard = self.inner.lock().unwrap();
        if guard.closed
            || !guard.subscribers.is_empty()
            || guard.pending_enrollments > 0
            || guard.epoch.as_ref().is_some_and(|e| !e.stopped())
        {
            return None;
        }
        guard.coalescing = true;
        Some(CoalesceGuard {
            hub: Arc::clone(self),
        })
    }

    /// Infallibly publish a non-empty delta handle to all active subscribers at Stage 3.
    ///
    /// Performs no allocation: each queue was sized to `max_batches` at subscribe time, and a
    /// slow subscriber is evicted by moving its whole queue into its `evicted` slot (dropped later
    /// by the subscriber, outside publication locks) instead of draining into a fresh buffer.
    pub(crate) fn publish(&self, commit_ts: u64, txn_id: TxnId, delta: &SpineSnapshot) {
        if self.subscriber_count.load(Ordering::Acquire) == 0 || delta.is_physically_empty() {
            return;
        }
        let delta_bytes = delta.total_bytes_estimate();
        // Slow subscribers of several views must not fill a shared user or global view pool
        // together. All views of a commit are prepared before the first one gets here, and need
        // room for that.
        let room = if self.memory.user_pool().is_some() {
            self.memory.available_bytes() / 8
        } else if let Some(global) = self.memory.shared_pool() {
            global.available_bytes() / 4
        } else {
            usize::MAX
        };
        let mut guard = self.inner.lock().unwrap();
        if let Some(epoch) = &guard.epoch {
            epoch.enqueue(commit_ts, txn_id, delta);
        }
        if guard.closed || guard.revoked || guard.subscribers.is_empty() {
            return;
        }
        for sub in guard.subscribers.values_mut() {
            // A subscriber whose start position already covers this commit holds it in its
            // starting snapshot.
            if sub.expired || sub.revoked || commit_ts <= sub.last_delivered_ts {
                continue;
            }
            if sub.queue.len() >= sub.max_batches
                || sub.queued_bytes.saturating_add(delta_bytes) > sub.max_bytes.min(room)
            {
                sub.expired = true;
                sub.expired_requested_ts = sub.last_delivered_ts.saturating_add(1);
                sub.expired_min_avail_ts = commit_ts;
                sub.queued_bytes = 0;
                // An expired subscriber is never enqueued again, so park both its allocated ring
                // storage and its reservation together (zero allocation) to be dropped in order
                // outside the lock even when `queue.len() == 0` (first-event eviction).
                debug_assert!(sub.evicted.is_none());
                let evicted_queue = std::mem::take(&mut sub.queue);
                if let Some(evicted_res) = sub.ring_res.take() {
                    sub.evicted = Some((evicted_queue, evicted_res));
                }
            } else {
                debug_assert!(sub.queue.len() < sub.queue.capacity());
                sub.queue.push_back(QueuedViewCdcItem {
                    commit_ts,
                    txn_id,
                    delta: delta.clone(),
                    est_bytes: delta_bytes,
                });
                sub.queued_bytes = sub.queued_bytes.saturating_add(delta_bytes);
            }
        }
        self.cv.notify_all();
    }

    /// Tell the writer of a durable epoch that an `Async` view has got further, or has failed.
    fn note_progress(&self) {
        if self.subscriber_count.load(Ordering::Acquire) > 0
            && let Some(epoch) = &self.inner.lock().unwrap().epoch
        {
            epoch.note_published();
        }
    }

    pub(crate) fn close(&self) {
        let mut guard = self.inner.lock().unwrap();
        guard.closed = true;
        self.cv.notify_all();
    }

    /// Fail all subscribers from now on, without what they have not read yet. Returns that, to be
    /// dropped outside of all locks. A durable epoch goes on until its slots are dropped.
    fn revoke(&self) -> Vec<UnreadChanges> {
        let mut guard = self.inner.lock().unwrap();
        guard.revoked = true;
        let subscribers = guard.subscribers.values_mut();
        let queued = subscribers.map(ViewCdcSubscriberState::take_unread);
        let queued = queued.collect();
        self.cv.notify_all();
        queued
    }

    /// The users that have a reader which can still deliver something, each once.
    ///
    /// Always takes the lock: a subscriber that this misses is installed later, so that it finds the
    /// rights which were put into effect before this call.
    pub(crate) fn reading_users(&self) -> Vec<UserId> {
        let guard = self.inner.lock().unwrap();
        let subscribers = guard.subscribers.values().filter(|sub| !sub.revoked);
        let mut users: Vec<_> = subscribers.filter_map(|sub| sub.user).collect();
        drop(guard);
        users.sort_unstable();
        users.dedup();
        users
    }

    /// [`Self::revoke`] for the subscribers of one user. The others go on.
    pub(crate) fn revoke_user(&self, user: UserId) {
        let mut guard = self.inner.lock().unwrap();
        let subscribers = guard.subscribers.values_mut();
        let theirs = subscribers.filter(|sub| sub.user == Some(user));
        let queued: Vec<_> = theirs
            .map(|sub| {
                sub.revoked = true;
                sub.take_unread()
            })
            .collect();
        self.cv.notify_all();
        drop(guard);
        drop(queued);
    }

    /// Total `ViewCdc` reservation bytes held by active subscriber rings on this view.
    fn total_ring_bytes(&self) -> usize {
        let guard = self.inner.lock().unwrap();
        guard
            .subscribers
            .values()
            .map(|s| {
                s.ring_res.as_ref().map_or(0, MemoryReservation::reserved)
                    + s.evicted.as_ref().map_or(0, |(_, r)| r.reserved())
            })
            .sum()
    }

    /// Whether any subscriber on this view currently pins unpolled delta snapshots.
    fn has_queued_deltas(&self) -> bool {
        let guard = self.inner.lock().unwrap();
        guard
            .subscribers
            .values()
            .any(|s| !s.queue.is_empty() || s.evicted.as_ref().is_some_and(|(q, _)| !q.is_empty()))
    }

    /// Record that the async worker terminated with `err` and wake every blocked tail. The first
    /// terminal error wins. Allocates nothing for a view without a durable epoch, so an
    /// eviction can call it at Stage 3.
    fn fail(&self, err: &Arc<ViewTerminalError>) {
        let mut guard = self.inner.lock().unwrap();
        if let Some(epoch) = &guard.epoch {
            epoch.terminal(ViewTerminalError::clone(err));
        }
        if guard.terminal.is_none() {
            guard.terminal = Some(Arc::clone(err));
        }
        self.cv.notify_all();
    }
}

/// One announced enrollment. Dropping it without [`Self::subscribe`] withdraws the
/// announcement and wakes the async worker, so a failed or panicking enrollment cannot block
/// coalescing for the life of the view.
pub(crate) struct EnrollmentGuard<'a> {
    hub: &'a Arc<ViewCdcHub>,
    active: bool,
}

impl EnrollmentGuard<'_> {
    /// Subscribe at `start_position`, consuming the announcement.
    fn subscribe(
        mut self,
        start_position: u64,
        ring: PreparedViewCdcRing,
        user: Option<UserId>,
    ) -> ViewCdcSubscription {
        self.active = false;
        self.hub.subscribe_prepared(start_position, ring, user)
    }
}

impl Drop for EnrollmentGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut guard = match self.hub.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.pending_enrollments = guard.pending_enrollments.saturating_sub(1);
        drop(guard);
        self.hub.cv.notify_all();
    }
}

/// Ends an in-flight coalesced async step and wakes waiting enrollments.
struct CoalesceGuard {
    hub: Arc<ViewCdcHub>,
}

impl Drop for CoalesceGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.hub.inner.lock() {
            guard.coalescing = false;
        }
        self.hub.cv.notify_all();
    }
}

/// Live subscriber handle backing `CdcReader` for [`crate::Database::open_view_cdc_reader`].
pub(crate) struct ViewCdcSubscription {
    hub: Arc<ViewCdcHub>,
    sub_id: u64,
    view_id: ViewId,
    view_name: String,
    position: u64,
    /// Queue and reservation detached by an eviction, moved out of the hub as a pair so storage
    /// drops before its reservation is released, completely outside the hub lock.
    stale: Option<(VecDeque<QueuedViewCdcItem>, MemoryReservation)>,
}

impl ViewCdcSubscription {
    #[inline]
    pub(crate) fn position(&self) -> u64 {
        self.position
    }

    /// A Sync publisher enqueues before advancing the database publication
    /// frontier. The caller samples that frontier before looking at any queue.
    pub(crate) fn seed_head(&self, through: u64) -> Result<Option<(u64, SpineSnapshot)>> {
        let hub = self.hub.inner.lock().unwrap();
        let sub = hub
            .subscribers
            .get(&self.sub_id)
            .ok_or_else(|| Error::SqlPlan("stale upstream materialized view".into()))?;
        if hub.revoked {
            return Err(rights_changed(&self.view_name));
        }
        if sub.expired {
            return Err(Error::CdcSlotExpired {
                slot: format!("view:{}", self.view_name),
                requested_ts: sub.expired_requested_ts,
                min_available_ts: sub.expired_min_avail_ts,
            });
        }
        // The changes from the terminal error on are missing. They may be before `through`.
        if sub.queue.is_empty()
            && let Some(err) = &hub.terminal
        {
            return Err(err.to_error(&self.view_name));
        }
        Ok(sub
            .queue
            .front()
            .filter(|item| item.commit_ts <= through)
            .map(|item| (item.commit_ts, item.delta.clone())))
    }

    /// Pop the next queued event, or report expiration or the worker's terminal error once the
    /// queue is drained. `None` means nothing is available yet.
    fn poll_locked(&mut self, inner: &mut ViewCdcHubInner) -> Option<Result<Option<CdcBatch>>> {
        let Some(sub) = inner.subscribers.get_mut(&self.sub_id) else {
            return Some(Ok(None));
        };
        if inner.revoked || sub.revoked {
            return Some(Err(rights_changed(&self.view_name)));
        }
        if let Some(item) = sub.queue.pop_front() {
            sub.queued_bytes = sub.queued_bytes.saturating_sub(item.est_bytes);
            sub.last_delivered_ts = item.commit_ts;
            self.position = item.commit_ts;
            return Some(Ok(Some(CdcBatch {
                commit_ts: item.commit_ts,
                txn_id: item.txn_id,
                entries: vec![CdcEntry::ViewZSetDelta {
                    view_id: self.view_id,
                    view_name: self.view_name.clone(),
                    delta: item.delta,
                }],
            })));
        }
        if sub.expired {
            if let Some(evicted) = sub.evicted.take() {
                self.stale = Some(evicted);
            }
            return Some(Err(Error::CdcSlotExpired {
                slot: format!("view:{}", self.view_name),
                requested_ts: sub.expired_requested_ts,
                min_available_ts: sub.expired_min_avail_ts,
            }));
        }
        if let Some(ref err) = inner.terminal {
            return Some(Err(err.to_error(&self.view_name)));
        }
        None
    }

    pub(crate) fn next_batch(&mut self) -> Result<Option<CdcBatch>> {
        let hub = Arc::clone(&self.hub);
        let res = {
            let mut guard = hub.inner.lock().unwrap();
            self.poll_locked(&mut guard).unwrap_or(Ok(None))
        };
        // Release evicted ring storage (field `.0`) BEFORE its `MemoryReservation` (field `.1`),
        // completely outside the hub lock.
        self.stale = None;
        res
    }

    pub(crate) fn next_batch_blocking(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<CdcBatch>> {
        let res = self.next_batch_blocking_locked(timeout);
        self.stale = None;
        res
    }

    fn next_batch_blocking_locked(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<CdcBatch>> {
        let deadline = timeout.map(|d| Instant::now() + d);
        let hub = Arc::clone(&self.hub);
        let mut guard = hub.inner.lock().unwrap();
        loop {
            if let Some(res) = self.poll_locked(&mut guard) {
                return res;
            }
            if guard.closed {
                return Ok(None);
            }
            match deadline {
                None => {
                    #[cfg(test)]
                    if let Some(tx) = hub.waiting.lock().unwrap().take() {
                        tx.send(()).unwrap();
                    }
                    guard = hub.cv.wait(guard).unwrap();
                }
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Ok(None);
                    }
                    let (new_guard, res) = hub.cv.wait_timeout(guard, dl - now).unwrap();
                    guard = new_guard;
                    if res.timed_out() {
                        // One last check before returning Ok(None).
                        return self.poll_locked(&mut guard).unwrap_or(Ok(None));
                    }
                }
            }
        }
    }
}

impl Drop for ViewCdcSubscription {
    fn drop(&mut self) {
        let mut removed = None;
        if let Ok(mut guard) = self.hub.inner.lock() {
            removed = guard.subscribers.remove(&self.sub_id);
            if removed.is_some() {
                self.hub.subscriber_count.fetch_sub(1, Ordering::AcqRel);
            }
        }
        // Queued and evicted deltas are dropped here, after the hub lock is released.
        drop(removed);
    }
}

// ============================================================================
// Retired Stage-3 Resources (Drop strictly outside publication locks!)
// ============================================================================

/// Retired spine runs and snapshots returned from Stage-3 view publication so callers drop (and
/// unlink ephemeral `.spine` files) AFTER releasing `commit_publish_state`.
///
/// Storage is sized before WAL submission ([`Self::with_capacity`], one slot per view the commit
/// will publish), and each slot is a fixed-size record in a [`RetireSlots`], so Stage 3 never
/// allocates here, in release builds included.
#[derive(Default)]
pub(crate) struct RetiredViewResources {
    views: RetireSlots<RetiredViewPublication>,
    /// Eviction records for views evicted immediately to relieve `GlobalViewPool` pressure;
    /// dropped here outside publication locks.
    evictions: Vec<Arc<EvictionInfo>>,
}

/// Everything one view's publication retires. Fixed size: no per-publication allocation.
#[derive(Default)]
struct RetiredViewPublication {
    /// All state of a view that gave it up.
    _released: Option<DbspCircuit>,
    _circuit: Option<RetiredCircuitResources>,
    _spine: Option<RetiredSpineResources>,
    _old_output: Option<SpineSnapshot>,
    _old_last_delta: Option<SpineSnapshot>,
}

impl RetiredViewResources {
    fn with_capacity(views: usize) -> Self {
        Self {
            views: RetireSlots::with_capacity(views),
            evictions: Vec::new(),
        }
    }

    fn push(&mut self, r: RetiredViewPublication) {
        self.views.push(r);
    }
}

// ============================================================================
// Unified Spine-Backed MaterializedView
// ============================================================================

#[derive(Default)]
struct ViewReservationState {
    /// Set (under this mutex) while an admitted Tier-2 exact step for this view is prepared,
    /// held across WAL sync, and until it is published or aborted. Replaces holding the mutex
    /// itself across sync (F-023): optimistic writers see the marker, fall back to the exact
    /// path and serialize on this view's `fallback_lock`, so ordering is unchanged while this
    /// mutex is never held across I/O.
    exact_in_progress: bool,
    /// Set while `flush_all_spines_to_disk` rewrites this view's spines. Exact steps wait for
    /// it and optimistic writers fall back, so no step prepared against the pre-flush runs can
    /// install over the flushed ones (F-025).
    flush_in_progress: bool,
    /// Exclusive admissions share a FIFO. Publication never waits for a ticket.
    next_ticket: u64,
    serving: u64,
    /// Optimistic reservations admitted, and how many were ever admitted between one
    /// exclusive ticket being taken and served.
    #[cfg(test)]
    optimistic_admitted: u64,
    #[cfg(test)]
    max_overtaken: u64,
    in_flight: usize,
    pending_l0_slots: usize,
    pending_mem_bytes: usize,
    pending_abs_weight: u128,
}

struct CircuitState {
    /// `None` once an in-memory view has given up its contents.
    circuit: Option<DbspCircuit>,
    last_delta: Option<SpineSnapshot>,
    steps: u64,
    /// Conservative upper bound on the absolute logical weight of any key in `output_spine`
    /// for Tier-1 optimistic headroom validation: the sum of per-run key weight bounds
    /// ([`ColumnarSpine::key_weight_bound`]), recomputed after every publication.
    max_abs_weight_upper_bound: u128,
}

impl CircuitState {
    /// The circuit of a view that has a prepared step or another reservation, which keeps it
    /// from being evicted.
    fn reserved(&self) -> &DbspCircuit {
        self.circuit
            .as_ref()
            .expect("a view with a reservation is live")
    }

    fn reserved_mut(&mut self) -> &mut DbspCircuit {
        self.circuit
            .as_mut()
            .expect("a view with a reservation is live")
    }

    /// The current value for `max_abs_weight_upper_bound`. Without contents, no weights add up.
    fn output_weight_bound(&self) -> u128 {
        self.reserved()
            .output_spine()
            .map_or(0, ColumnarSpine::key_weight_bound)
    }
}

/// What readers of a view get.
enum OutputState {
    Live(SpineSnapshot),
    /// The view was created with `contents = none`. It has no rows to give, which must never look
    /// like having zero rows.
    NotKept,
    /// An in-memory view that gave up its contents.
    Gone(Arc<ViewTerminalError>),
}

impl OutputState {
    /// The rows of the view.
    fn live(&self, view_name: &str) -> Result<&SpineSnapshot> {
        match self {
            OutputState::Live(snap) => Ok(snap),
            OutputState::NotKept => Err(Error::ViewWithoutContents(view_name.to_string())),
            OutputState::Gone(err) => Err(err.to_error(view_name)),
        }
    }

    /// Fail if the view has ended, so that it does not even deliver changes.
    fn check_maintained(&self, view_name: &str) -> Result<()> {
        match self {
            OutputState::Live(_) | OutputState::NotKept => Ok(()),
            OutputState::Gone(err) => Err(err.to_error(view_name)),
        }
    }

    fn into_live(self) -> Option<SpineSnapshot> {
        match self {
            OutputState::Live(snap) => Some(snap),
            OutputState::NotKept | OutputState::Gone(_) => None,
        }
    }
}

/// What an in-memory view may use.
pub(crate) struct InMemoryPool {
    pub(crate) pool: Arc<MemoryManager>,
    pub(crate) budget: Arc<ViewMemoryBudget>,
    pub(crate) step_limit: Option<StepLimit>,
}

/// Memory of one in-memory view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewMemoryStats {
    /// The most that the view may use. What it gets can be less if it shares a pool.
    pub limit_bytes: usize,
    /// The pool that it shares with the other views of its creator, if
    /// `exec.in_memory_view_user_budget_bytes` is set.
    pub user_pool: Option<ViewPoolStats>,
    /// Everything charged to the view. What exceeds `state_bytes` is work in progress and old
    /// contents that readers still hold.
    pub used_bytes: usize,
    pub peak_bytes: usize,
    /// Current contents of the view and its operators.
    pub state_bytes: usize,
    pub runs: usize,
    /// The commit at which the view was evicted.
    pub evicted_at: Option<u64>,
    /// Computing time of the view in the last commit that changed what it reads, and the most in
    /// any commit. Only measured for a view with a time limit, and `None` before its first commit.
    pub last_step: Option<Duration>,
    pub slowest_step: Option<Duration>,
}

struct ViewProgress {
    applied_commit_ts: u64,
    last_error: Option<Arc<ViewTerminalError>>,
    dropped: bool,
}

#[cfg(test)]
pub(crate) type AsyncStepHook = Box<dyn FnOnce(usize) + Send>;
#[cfg(test)]
type PressurePause = (&'static str, std::sync::mpsc::Sender<()>);

/// Unified out-of-core spine-backed DBSP materialized view supporting both `REFRESH SYNC` and
/// `REFRESH ASYNC`, composable SQL queries, lock-free snapshot reads, and view CDC streaming.
pub struct MaterializedView {
    view_id: ViewId,
    registration_id: u64,
    name: String,
    sql_definition: String,
    refresh_mode: ViewRefreshMode,
    output_columns: Vec<ColumnMeta>,
    output_schema: SchemaRef,
    source_table_ids: Vec<TableId>,
    /// [`DbspCircuit::scan_keys`] of each of these tables.
    scan_keys: Vec<Option<Vec<Vec<ScanKey>>>>,
    source_view_ids: Vec<ViewId>,
    table_bindings: Vec<ViewTableBinding>,
    function_ids: Vec<FunctionId>,
    live_functions: Vec<UdfCall>,
    udf_site_count: usize,
    optimized_graph: Arc<PlanGraph>,
    commit_mode: CircuitCommitMode,
    linear_eval: Option<Arc<LinearCircuitEval>>,
    /// Whether the view keeps its rows. Without them it only hands its changes to subscribers.
    contents: bool,
    /// Charged for the state, the steps and the subscribers of this view. An in-memory view has
    /// its own.
    memory: Arc<MemoryManager>,
    /// Charged for reading this view.
    reader_memory: Arc<MemoryManager>,
    /// Set for an in-memory view.
    memory_budget: Option<Arc<ViewMemoryBudget>>,
    target_batch_size: usize,
    /// Owns the circuit's cancellation token (see [`DbspCircuit::cancellation`]), which is also the
    /// async worker's stop flag. Set by DROP and database shutdown, and during a step that takes
    /// too long; every operator, spine scan, compaction and window replay of this view then returns
    /// [`Error::Cancelled`].
    control: StepControl,
    /// Set for a `Sync` in-memory view that may use only so much computing time in a commit, alone
    /// or together with the others of its creator.
    step_limit: Option<StepLimit>,
    /// Irreversible intent for this registration alone, set under the registry lock.
    dropping: AtomicBool,
    usage: Arc<ViewUsage>,

    // Lock order: `reservations` -> `circuit` -> `output_snapshot` -> `progress` -> `cdc_hub`.
    /// Serializes Tier-2 exact commits of this view across their WAL sync. Commits take the
    /// locks of every view they may step in ascending `ViewId` order, so commits on disjoint
    /// views prepare and sync in parallel and no two commits can deadlock.
    fallback_lock: Mutex<()>,
    reservations: Mutex<ViewReservationState>,
    reservations_cv: Condvar,
    circuit: Mutex<CircuitState>,
    // Only durable requests may be applied. Changes run through the same
    // exclusive admission as flushes, never through commit publication.
    event_request: Mutex<Option<(i64, u64)>>,
    reclaimed: Mutex<Option<i64>>,
    output_snapshot: RwLock<OutputState>,
    /// Mirrors [`OutputState::Gone`]. It never becomes live again.
    gone: AtomicBool,
    /// The creator lost a right that the view was built with. Nobody may read it anymore, and it
    /// is about to be dropped. Set under `output_snapshot.write()`, and never reset. Commits
    /// maintain the view until it is dropped.
    revoked: AtomicBool,
    progress: Mutex<ViewProgress>,
    progress_cv: Condvar,
    pub(crate) cdc_hub: Arc<ViewCdcHub>,
    async_worker: Mutex<Option<JoinHandle<()>>>,
    /// Serializes creating and removing durable slots. Taken before any database lock.
    enrollment: Mutex<()>,
    /// Durable state of this view. Unset for a view that only lives in memory, as in tests.
    store: OnceLock<Arc<ViewStore>>,
    /// Runs once inside the next publication boundary, after the snapshot swap and before the
    /// progress update and CDC enqueue.
    #[cfg(test)]
    test_publication_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs once in the async worker before it applies a step, with the step's commit count.
    #[cfg(test)]
    test_async_step_hook: Mutex<Option<AsyncStepHook>>,
    /// Runs once in the async worker thread before its first CDC read.
    #[cfg(test)]
    test_async_start_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs once in the async worker before reading a lookahead frame during burst coalescing.
    #[cfg(test)]
    test_async_before_lookahead_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs once in the async worker right after lookahead finishes for a burst.
    #[cfg(test)]
    test_async_after_lookahead_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs once in the async worker right before reserving concat workspace for a >1-frame burst.
    #[cfg(test)]
    test_async_before_concat_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    test_pressure: Mutex<Option<std::sync::mpsc::Sender<PressurePause>>>,
    /// Runs once inside the next CDC enrollment, between announcement and subscription.
    #[cfg(test)]
    test_enrollment_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Number of multi-commit coalesced steps applied by this view's async worker.
    async_coalesced_steps: AtomicUsize,
}

impl MaterializedView {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        view_id: ViewId,
        name: String,
        sql_definition: String,
        refresh_mode: ViewRefreshMode,
        source_view_ids: Vec<ViewId>,
        table_bindings: Vec<ViewTableBinding>,
        function_ids: Vec<FunctionId>,
        optimized_graph: Arc<PlanGraph>,
        circuit: DbspCircuit,
        shared_memory: Arc<MemoryManager>,
        in_memory: Option<InMemoryPool>,
        target_batch_size: usize,
        usage: Arc<ViewUsage>,
    ) -> Self {
        let (memory, memory_budget, step_limit) = match in_memory {
            Some(InMemoryPool {
                pool,
                budget,
                step_limit,
            }) => (pool, Some(budget), step_limit),
            None => (Arc::clone(&shared_memory), None, None),
        };
        let registration_id = NEXT_VIEW_REGISTRATION_ID.fetch_add(1, Ordering::Relaxed);
        let output_columns = circuit.output_columns().to_vec();
        let output_schema = Arc::clone(circuit.output_schema());
        let source_table_ids = circuit.source_table_ids().to_vec();
        let scan_keys = (source_table_ids.iter())
            .map(|table| circuit.scan_keys(*table).map(<[_]>::to_vec))
            .collect();
        let commit_mode = circuit.commit_mode();
        let linear_eval = circuit.linear_eval().cloned();
        let contents = circuit.output_spine().is_some();
        let (output, init_weight_bound) = match circuit.output_spine() {
            Some(spine) => {
                let snap = spine.snapshot().with_memory(&shared_memory);
                // Per-run weight bounds, not row counts: one consolidated row (e.g. a shared
                // constant `UNION ALL` subgraph) can already carry a near-`i64::MAX` multiplicity
                // (F-016).
                let bound = runs_key_weight_bound(snap.runs());
                (OutputState::Live(snap), bound)
            }
            None => (OutputState::NotKept, 0),
        };
        let (live_functions, udf_site_count) =
            crate::sql::opt::stats::graph_live_udfs(&optimized_graph);
        let cdc_hub = Arc::new(ViewCdcHub::new(view_id, name.clone(), Arc::clone(&memory)));
        let control = StepControl::new(Arc::clone(circuit.cancellation()));

        Self {
            view_id,
            registration_id,
            name,
            sql_definition,
            refresh_mode,
            output_columns,
            output_schema,
            source_table_ids,
            scan_keys,
            source_view_ids,
            table_bindings,
            function_ids,
            live_functions,
            udf_site_count,
            optimized_graph,
            commit_mode,
            linear_eval,
            contents,
            memory,
            reader_memory: shared_memory,
            memory_budget,
            target_batch_size,
            control,
            step_limit,
            dropping: AtomicBool::new(false),
            usage,
            fallback_lock: Mutex::new(()),
            reservations: Mutex::new(ViewReservationState::default()),
            reservations_cv: Condvar::new(),
            event_request: Mutex::new(None),
            reclaimed: Mutex::new(None),
            circuit: Mutex::new(CircuitState {
                circuit: Some(circuit),
                last_delta: None,
                steps: 0,
                max_abs_weight_upper_bound: init_weight_bound,
            }),
            output_snapshot: RwLock::new(output),
            gone: AtomicBool::new(false),
            revoked: AtomicBool::new(false),
            progress: Mutex::new(ViewProgress {
                applied_commit_ts: 0,
                last_error: None,
                dropped: false,
            }),
            progress_cv: Condvar::new(),
            cdc_hub,
            async_worker: Mutex::new(None),
            enrollment: Mutex::new(()),
            store: OnceLock::new(),
            #[cfg(test)]
            test_publication_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_step_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_start_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_before_lookahead_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_after_lookahead_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_before_concat_hook: Mutex::new(None),
            #[cfg(test)]
            test_pressure: Mutex::new(None),
            #[cfg(test)]
            test_enrollment_hook: Mutex::new(None),
            async_coalesced_steps: AtomicUsize::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn observe_pressure(&self) -> std::sync::mpsc::Receiver<PressurePause> {
        let (tx, rx) = std::sync::mpsc::channel();
        *self.test_pressure.lock().unwrap() = Some(tx);
        rx
    }

    #[cfg(test)]
    fn notify_pressure(&self, phase: &'static str) {
        if let Some(tx) = self.test_pressure.lock().unwrap().take() {
            let (resume, rx) = std::sync::mpsc::channel();
            if tx.send((phase, resume)).is_ok() {
                let _ = rx.recv_timeout(Duration::from_secs(10));
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_async_step_hook(&self, hook: AsyncStepHook) {
        *self.test_async_step_hook.lock().unwrap() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_test_async_start_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_async_start_hook.lock().unwrap() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_test_async_before_lookahead_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_async_before_lookahead_hook.lock().unwrap() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_test_async_after_lookahead_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_async_after_lookahead_hook.lock().unwrap() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_test_async_before_concat_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_async_before_concat_hook.lock().unwrap() = Some(hook);
    }

    /// Number of multi-commit coalesced steps applied by this view's async worker.
    pub fn async_coalesced_steps(&self) -> usize {
        self.async_coalesced_steps.load(Ordering::Relaxed)
    }

    /// Install a one-shot hook at the start of the next window partition replay of this view's
    /// circuit. Panics if the circuit has no `Window` operator.
    #[cfg(test)]
    pub(crate) fn set_test_window_replay_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        let st = self.circuit.lock().unwrap();
        assert!(st.reserved().set_test_window_replay_hook(hook));
    }

    #[cfg(test)]
    pub(crate) fn notify_on_cdc_wait(&self, tx: std::sync::mpsc::Sender<()>) {
        *self.cdc_hub.waiting.lock().unwrap() = Some(tx);
    }

    #[cfg(test)]
    pub(crate) fn set_test_publication_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_publication_hook.lock().unwrap() = Some(hook);
    }

    #[inline]
    fn run_test_publication_hook(&self) {
        #[cfg(test)]
        {
            let hook = self.test_publication_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
    }

    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[inline]
    pub fn view_id(&self) -> ViewId {
        self.view_id
    }

    #[inline]
    pub fn registration_id(&self) -> u64 {
        self.registration_id
    }

    #[inline]
    pub fn refresh_mode(&self) -> ViewRefreshMode {
        self.refresh_mode
    }

    #[inline]
    pub fn sql_definition(&self) -> &str {
        &self.sql_definition
    }

    #[inline]
    pub fn output_columns(&self) -> &[ColumnMeta] {
        &self.output_columns
    }

    #[inline]
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    #[inline]
    pub fn source_table_ids(&self) -> &[TableId] {
        &self.source_table_ids
    }

    #[inline]
    pub fn source_view_ids(&self) -> &[ViewId] {
        &self.source_view_ids
    }

    /// The tables the definition names directly, as they were when the view was created.
    pub(crate) fn table_bindings(&self) -> &[ViewTableBinding] {
        &self.table_bindings
    }

    /// The native scalar functions the definition names directly, ascending and unique.
    pub(crate) fn function_ids(&self) -> &[FunctionId] {
        &self.function_ids
    }

    /// Best-effort pre-wake of idle workers for every live native function this view may invoke
    /// (NU-5, N8a). Non-blocking; does nothing when this view calls no native functions.
    pub(crate) fn pre_wake_functions(&self) {
        for func in &self.live_functions {
            func.0.implementation.pre_wake();
        }
    }

    fn shares_live_function(&self, other: &Self) -> bool {
        self.live_functions.iter().any(|a| {
            other
                .live_functions
                .iter()
                .any(|b| a.0.id == b.0.id || Arc::ptr_eq(&a.0.implementation, &b.0.implementation))
        })
    }

    fn single_call_hint(
        &self,
        deltas: &HashMap<TableId, ExecBatch>,
        last_user_in_commit: bool,
    ) -> bool {
        last_user_in_commit
            && self.udf_site_count == 1
            && self.live_functions.len() == 1
            && self.commit_mode == CircuitCommitMode::OptimisticLinear
            && self.source_table_ids.len() == 1
            && deltas
                .get(&self.source_table_ids[0])
                .is_some_and(|b| b.num_rows() <= self.target_batch_size)
    }

    #[inline]
    pub(crate) fn optimized_graph(&self) -> &Arc<PlanGraph> {
        &self.optimized_graph
    }

    #[inline]
    pub fn commit_mode(&self) -> CircuitCommitMode {
        self.commit_mode
    }

    #[inline]
    pub fn applied_commit_ts(&self) -> u64 {
        self.progress.lock().unwrap().applied_commit_ts
    }

    #[inline]
    pub fn steps(&self) -> u64 {
        self.circuit.lock().unwrap().steps
    }

    /// Cancel every in-flight and future step of this view (DROP or shutdown). Preparation
    /// observes the token at the next batch, prefix or block boundary and publishes nothing.
    pub(crate) fn cancel(&self) {
        self.control.stop_for_good();
        self.memory.notify_waiters();
    }

    /// Whether [`Self::cancel`] was called.
    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.control.is_stopped_for_good()
    }

    /// Whether this view has been dropped or its database closed.
    #[inline]
    pub fn is_dropped(&self) -> bool {
        self.progress.lock().unwrap().dropped
    }

    #[inline]
    pub fn last_error(&self) -> Option<String> {
        self.progress
            .lock()
            .unwrap()
            .last_error
            .as_ref()
            .map(|e| e.message(&self.name))
    }

    /// Constant-time lock-free snapshot clone of the materialized view's current output spine.
    ///
    /// Counts as use of the view (see [`crate::Database::set_view_ttl`]).
    pub fn snapshot_output(&self) -> Result<SpineSnapshot> {
        self.counted(|view| view.snapshot_uncounted())
    }

    /// [`Self::snapshot_output`] for the engine itself, and for SQL scans, whose statement
    /// already holds a use. Reading a view for a user through this alone would let the view
    /// expire while it is in use.
    pub(crate) fn snapshot_uncounted(&self) -> Result<SpineSnapshot> {
        // Checked and read under one lock: a separate check could be followed by an eviction,
        // and the view would seem to be empty.
        let out = self.output_snapshot.read().unwrap();
        self.live(&out).cloned()
    }

    /// What readers get of `out`, the locked output of this view.
    fn live<'a>(&self, out: &'a OutputState) -> Result<&'a SpineSnapshot> {
        self.check_not_revoked()?;
        out.live(&self.name)
    }

    pub(crate) fn check_not_revoked(&self) -> Result<()> {
        if self.revoked.load(Ordering::Acquire) {
            return Err(rights_changed(&self.name));
        }
        Ok(())
    }

    /// Make the view unreadable, because its creator lost a right that it was built with. When this
    /// returns, nobody gets a row anymore, not even one that is queued for a subscriber.
    pub(crate) fn revoke(&self) {
        // Publications and readers that take a snapshot finish first.
        let out = self.output_snapshot.write().unwrap();
        self.revoked.store(true, Ordering::Release);
        let queued = self.cdc_hub.revoke();
        {
            let _progress = self.progress.lock().unwrap();
            self.progress_cv.notify_all();
        }
        drop(out);
        drop(queued);
    }

    /// Where the view keeps its state.
    pub fn storage(&self) -> ViewStorage {
        match self.memory_budget {
            Some(_) => ViewStorage::InMemory {
                limit_bytes: self.memory.limit_bytes(),
                limit_step: self.step_limit.as_ref().and_then(|limit| limit.own),
                contents: self.contents,
            },
            None => ViewStorage::Durable,
        }
    }

    /// Whether the view keeps its rows. If not, everything that reads them fails with
    /// [`Error::ViewWithoutContents`], and `last_delta` is always `None`.
    #[inline]
    pub fn has_contents(&self) -> bool {
        self.contents
    }

    #[inline]
    pub(crate) fn is_in_memory(&self) -> bool {
        self.memory_budget.is_some()
    }

    /// Whether this in-memory view gave up its contents.
    #[inline]
    pub(crate) fn is_gone(&self) -> bool {
        self.gone.load(Ordering::Acquire)
    }

    /// The error that readers get if [`Self::is_gone`] or after [`Self::revoke`].
    pub(crate) fn check_live(&self) -> Result<()> {
        self.check_not_revoked()?;
        if !self.is_gone() {
            return Ok(());
        }
        let out = self.output_snapshot.read().unwrap();
        out.check_maintained(&self.name)
    }

    /// [`Self::check_live`] for somebody who needs the rows of the view.
    pub(crate) fn check_readable(&self) -> Result<()> {
        self.check_live()?;
        if !self.contents {
            return Err(Error::ViewWithoutContents(self.name.clone()));
        }
        Ok(())
    }

    pub(crate) fn memory_stats(&self) -> Option<ViewMemoryStats> {
        if !self.is_in_memory() {
            return None;
        }
        let spines = self.spine_stats();
        let evicted_at = match &*self.output_snapshot.read().unwrap() {
            OutputState::Gone(err) => match &err.kind {
                ViewTerminalErrorKind::Evicted(info) => {
                    Some(info.at_commit_ts.load(Ordering::Acquire))
                }
                _ => None,
            },
            OutputState::Live(_) | OutputState::NotKept => None,
        };
        let (last_step, slowest_step) = self.control.times();
        Some(ViewMemoryStats {
            limit_bytes: self.memory.limit_bytes(),
            user_pool: self.memory.user_pool().map(|pool| pool.pool_stats()),
            used_bytes: self.memory.used_bytes(),
            peak_bytes: self.memory.peak_bytes(),
            state_bytes: spines.total_mem_bytes,
            runs: spines.mem_runs,
            evicted_at,
            last_step,
            slowest_step,
        })
    }

    #[cfg(test)]
    pub(crate) fn memory_for_test(&self) -> &Arc<MemoryManager> {
        &self.memory
    }

    #[cfg(test)]
    pub(crate) fn files_refused(&self) -> u64 {
        self.circuit.lock().unwrap().reserved().files_refused()
    }

    /// Run a user operation on this handle. It works on a dropped view as well, whose usage
    /// nobody looks at any more.
    fn counted<T>(&self, f: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        let one = self.usage.begin();
        let result = f(self);
        match one {
            Some(one) => one.finish(result),
            None => result,
        }
    }

    #[inline]
    pub(crate) fn usage(&self) -> &Arc<ViewUsage> {
        &self.usage
    }

    /// Materialize all positive-weight rows of the current published snapshot (expanding
    /// multiplicities) into plain SQL rows.
    pub fn materialize_rows(&self) -> Result<Vec<Vec<Value>>> {
        self.counted(Self::materialize_rows_uncounted)
    }

    fn materialize_rows_uncounted(&self) -> Result<Vec<Vec<Value>>> {
        let snap = self.snapshot_uncounted()?;
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled)?;
        let mut rows = Vec::new();
        while let Some(eb) = iter.next_payload_batch()? {
            let ws = eb.weights_slice();
            for r in 0..eb.num_rows() {
                let w = ws.map_or(1i64, |s| s[r]);
                if w <= 0 {
                    continue;
                }
                let vals = extract_row_values(&eb.batch, r)?;
                for _ in 0..w {
                    rows.push(vals.clone());
                }
            }
        }
        Ok(rows)
    }

    /// Replayable snapshot of the last non-initial delta emitted by this view, if any. A view
    /// without contents does not keep it.
    pub fn last_delta(&self) -> Option<SpineSnapshot> {
        self.circuit.lock().unwrap().last_delta.clone()
    }

    /// Format the DBSP circuit plan for `EXPLAIN DBSP`.
    pub fn explain_dbsp(&self) -> String {
        match &self.circuit.lock().unwrap().circuit {
            Some(circuit) => {
                circuit.explain_dbsp(self.refresh_mode) + &storage_line(self.storage())
            }
            None => self.last_error().unwrap_or_default(),
        }
    }

    /// Aggregated memory, disk, run, and compaction telemetry across all spines of this view.
    pub fn spine_stats(&self) -> ViewSpineStats {
        let st = self.circuit.lock().unwrap();
        st.circuit
            .as_ref()
            .map(DbspCircuit::spine_stats)
            .unwrap_or_default()
    }

    pub(crate) fn event_sources(&self, floor: i64) -> Result<Vec<(TableId, u32)>> {
        self.check_live()?;
        self.circuit.lock().unwrap().reserved().event_sources(floor)
    }

    pub(crate) fn request_reclaim(&self, floor: i64, cut: u64) {
        let mut req = self.event_request.lock().unwrap();
        if req.is_none_or(|old| old < (floor, cut)) {
            *req = Some((floor, cut));
        }
    }

    pub(crate) fn has_reclaim_request(&self) -> bool {
        self.event_request.lock().unwrap().is_some()
    }

    pub(crate) fn try_reclaim(&self) -> Result<()> {
        let Some((floor, cut)) = *self.event_request.lock().unwrap() else {
            return Ok(());
        };
        if self.refresh_mode == ViewRefreshMode::Async && self.applied_commit_ts() < cut {
            return Ok(());
        }
        let _flush = self.begin_flush();
        let retired = {
            let mut state = self.circuit.lock().unwrap();
            if self.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if *self.event_request.lock().unwrap() != Some((floor, cut)) {
                return Ok(());
            }
            let Some(circuit) = &mut state.circuit else {
                return Ok(());
            };
            let retired = contained(|| circuit.reclaim(floor))?;
            *self.reclaimed.lock().unwrap() = Some(floor);
            let mut req = self.event_request.lock().unwrap();
            if *req == Some((floor, cut)) {
                *req = None;
            }
            retired
        };
        drop(retired);
        Ok(())
    }

    pub(crate) fn event_stats(&self) -> (Option<i64>, Vec<u64>, usize, u64) {
        let st = self.circuit.lock().unwrap();
        let (rows, ram, disk) = st
            .circuit
            .as_ref()
            .map(DbspCircuit::temporal_stats)
            .unwrap_or_default();
        (*self.reclaimed.lock().unwrap(), rows, ram, disk)
    }

    /// Flush all internal and output spines to disk, to free memory. An in-memory view merges
    /// the runs of each spine in RAM instead, as far as there is room.
    ///
    /// Coordinated with commits (F-025): waits until no optimistic reservation is in flight
    /// and no exact step sits between preparation and publication, and keeps new steps out
    /// until done. It then republishes the output snapshot, so readers stop pinning the
    /// pre-flush in-memory runs and their reservations are released here, and recomputes the
    /// optimistic weight bound from the flushed runs.
    pub fn flush_all_spines_to_disk(&self, sync_data: bool) -> Result<()> {
        self.flush_all_spines(sync_data, &mut StepTimer::off())
    }

    /// [`Self::flush_all_spines_to_disk`] as a part of the step that `timer` limits.
    fn flush_all_spines(&self, sync_data: bool, timer: &mut StepTimer) -> Result<()> {
        if !self.contents {
            // Its circuit is stateless too.
            return Ok(());
        }
        let _flush = self.begin_flush();
        let (result, _old) = {
            let mut st = self.circuit.lock().unwrap();
            // Keeps runs in memory that the merges replace.
            let old_delta = if self.is_in_memory() {
                st.last_delta.take()
            } else {
                None
            };
            let Some(circuit) = &mut st.circuit else {
                return Ok(());
            };
            // Runs that only the published snapshot shares go once they are merged.
            let result = timer.run(self.control.exact(), || {
                contained(|| circuit.flush_all_spines_to_disk(sync_data))
            });
            // Republish even after a partial failure: the spines may already reference new runs.
            let new_snap = self.readable(circuit.snapshot_output());
            let bound = runs_key_weight_bound(new_snap.runs());
            st.max_abs_weight_upper_bound = bound;
            let old = std::mem::replace(
                &mut *self.output_snapshot.write().unwrap(),
                OutputState::Live(new_snap),
            );
            (result, (old, old_delta))
        };
        result
    }

    /// Queue behind earlier flushes and exact writers before waiting for
    /// optimistic work. No fallible work occurs until the marker owns the slot.
    fn admit_exclusive(&self) -> MutexGuard<'_, ViewReservationState> {
        let mut res = self.reservations.lock().unwrap();
        let ticket = res.next_ticket;
        res.next_ticket = ticket.wrapping_add(1);
        #[cfg(test)]
        let admitted = res.optimistic_admitted;
        #[cfg(test)]
        self.reservations_cv.notify_all();
        while ticket != res.serving
            || res.in_flight > 0
            || res.exact_in_progress
            || res.flush_in_progress
        {
            res = self.reservations_cv.wait(res).unwrap();
        }
        res.serving = ticket.wrapping_add(1);
        #[cfg(test)]
        {
            res.max_overtaken = res.max_overtaken.max(res.optimistic_admitted - admitted);
        }
        res
    }

    /// `(optimistic reservations, exclusive tickets, most reservations that overtook a ticket)`.
    #[cfg(test)]
    pub(crate) fn admission_counts(&self) -> (u64, u64, u64) {
        let res = self.reservations.lock().unwrap();
        (res.optimistic_admitted, res.serving, res.max_overtaken)
    }

    fn begin_flush(&self) -> FlushInProgress<'_> {
        self.admit_exclusive().flush_in_progress = true;
        FlushInProgress { view: self }
    }

    #[cfg(test)]
    pub(crate) fn wait_for_exclusive_queue(&self, n: u64) {
        let res = self.reservations.lock().unwrap();
        let (res, _) = self
            .reservations_cv
            .wait_timeout_while(res, Duration::from_secs(10), |r| {
                r.next_ticket.wrapping_sub(r.serving) < n
            })
            .unwrap();
        assert!(res.next_ticket.wrapping_sub(res.serving) >= n);
    }

    /// Wait until this view has applied `target_commit_ts`, returning `Ok(true)` if reached,
    /// `Ok(false)` if timed out or dropped, or `Err` if the async worker recorded a runtime error.
    pub fn wait_for_commit_ts(
        &self,
        target_commit_ts: u64,
        timeout: Option<Duration>,
    ) -> Result<bool> {
        let deadline = timeout.map(|d| Instant::now() + d);
        let mut guard = self.progress.lock().unwrap();
        loop {
            self.check_not_revoked()?;
            if let Some(ref err) = guard.last_error {
                return Err(err.to_error(&self.name));
            }
            if guard.applied_commit_ts >= target_commit_ts {
                return Ok(true);
            }
            if guard.dropped {
                return Ok(false);
            }
            match deadline {
                None => {
                    guard = self.progress_cv.wait(guard).unwrap();
                }
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Ok(false);
                    }
                    let (new_guard, res) = self.progress_cv.wait_timeout(guard, dl - now).unwrap();
                    guard = new_guard;
                    if res.timed_out() {
                        if let Some(ref err) = guard.last_error {
                            return Err(err.to_error(&self.name));
                        }
                        return Ok(guard.applied_commit_ts >= target_commit_ts);
                    }
                }
            }
        }
    }

    /// The changes of every commit after the position of the subscription. With a `user`, see
    /// [`Self::open_cdc_subscription_with_snapshot`].
    pub(crate) fn open_cdc_subscription(
        &self,
        user: Option<UserId>,
    ) -> Result<ViewCdcSubscription> {
        self.check_live()?;
        let ring = self.cdc_hub.prepare_subscriber_ring()?;
        let enrollment = self.cdc_hub.begin_enrollment();
        #[cfg(test)]
        self.run_test_enrollment_hook();
        // `progress` and `cdc_hub` are independent leaf locks (never nested), both acquired under
        // `output_snapshot`. Publishers hold `output_snapshot.write()` across swap, CDC enqueue,
        // and progress advance, so the position read here and subscription share one boundary.
        let out = self.output_snapshot.read().unwrap();
        self.check_not_revoked()?;
        out.check_maintained(&self.name)?;
        // Of a commit that transactions already see: it is applied here after that.
        let pos = self.progress.lock().unwrap().applied_commit_ts;
        Ok(enrollment.subscribe(pos, ring, user))
    }

    /// With a `user`, [`ViewCdcHub::revoke_user`] ends the subscription. The caller has to check the
    /// rights of the user, also after this returns.
    pub(crate) fn open_cdc_subscription_with_snapshot(
        &self,
        user: Option<UserId>,
    ) -> Result<(ViewCdcSubscription, SpineSnapshot)> {
        self.check_readable()?;
        let ring = self.cdc_hub.prepare_subscriber_ring()?;
        let enrollment = self.cdc_hub.begin_enrollment();
        #[cfg(test)]
        self.run_test_enrollment_hook();
        // Publishers hold `output_snapshot.write()` across the swap, the progress update and the
        // CDC enqueue, so holding `output_snapshot.read()` here observes all three at one commit
        // boundary: zero gap and zero duplicate between `snap` and `sub`.
        let snap_guard = self.output_snapshot.read().unwrap();
        let snap = self.live(&snap_guard)?.clone();
        let pos = self.progress.lock().unwrap().applied_commit_ts;
        let sub = enrollment.subscribe(pos, ring, user);
        Ok((sub, snap))
    }

    #[cfg(test)]
    fn run_test_enrollment_hook(&self) {
        let hook = self.test_enrollment_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Install a one-shot hook that runs during the next CDC enrollment, after the enrollment is
    /// announced and before the subscriber is installed.
    #[cfg(test)]
    pub(crate) fn set_test_enrollment_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_enrollment_hook.lock().unwrap() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn wait_for_pending_enrollment(&self) {
        let hub = &self.cdc_hub;
        drop(
            hub.cv
                .wait_while(hub.inner.lock().unwrap(), |g| g.pending_enrollments == 0)
                .unwrap(),
        );
    }

    #[cfg(test)]
    pub(crate) fn test_pending_enrollments(&self) -> usize {
        self.cdc_hub.pending_enrollments()
    }

    #[cfg(test)]
    pub(crate) fn in_flight_reservations(&self) -> usize {
        self.reservations.lock().unwrap().in_flight
    }

    /// Configure the per-subscriber bounded queue limits for future `open_view_cdc_reader`
    /// subscriptions on this view (`max_batches` and `max_bytes`, both clamped to `>= 1`).
    pub fn set_cdc_buffer_limits(&self, max_batches: usize, max_bytes: usize) {
        self.cdc_hub.set_limits(max_batches, max_bytes);
    }

    pub(crate) fn epoch(&self) -> Option<Arc<crate::cdc::view_log::Epoch>> {
        self.cdc_hub
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .epoch
            .clone()
    }
    pub(crate) fn lock_enrollment(&self) -> MutexGuard<'_, ()> {
        self.enrollment.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub(crate) fn set_epoch(&self, epoch: Option<Arc<crate::cdc::view_log::Epoch>>) {
        let mut guard = self.cdc_hub.inner.lock().unwrap_or_else(|e| e.into_inner());
        match (guard.epoch.is_some(), epoch.is_some()) {
            (true, false) => {
                self.cdc_hub.subscriber_count.fetch_sub(1, Ordering::AcqRel);
            }
            (false, true) => {
                self.cdc_hub
                    .subscriber_count
                    .fetch_add(1, Ordering::Release);
            }
            _ => {}
        }
        let old = std::mem::replace(&mut guard.epoch, epoch);
        drop(guard);
        drop(old);
    }
    /// Serialize with a publication, including empty async progress.
    pub(crate) fn at_output<T>(&self, f: impl FnOnce(u64, SpineSnapshot) -> T) -> Result<T> {
        let out = self.output_snapshot.read().unwrap();
        let snap = self.live(&out)?;
        let progress = self.progress.lock().unwrap();
        Ok(f(progress.applied_commit_ts, snap.clone()))
    }
    pub(crate) fn attach_store(&self, store: Arc<ViewStore>) {
        let _ = self.store.set(store);
    }

    pub(crate) fn store(&self) -> Option<&Arc<ViewStore>> {
        self.store.get()
    }

    /// Seed, restore or replay into the circuit of a view that nothing else can step yet.
    /// [`Self::finish_seeding`] publishes the result.
    pub(crate) fn with_private_circuit<T>(
        &self,
        f: impl FnOnce(&mut DbspCircuit) -> Result<T>,
    ) -> Result<T> {
        let mut st = self.circuit.lock().unwrap();
        contained(|| f(st.reserved_mut()))
    }

    /// Only the snapshot cut and replacement need to serialize with exact steps.
    pub(crate) fn refill_after_commit(&self, db: &crate::Database) -> Result<bool> {
        let lock = || self.fallback_lock.lock().unwrap_or_else(|e| e.into_inner());
        let (mut read, pin) = {
            let _guard = lock();
            let mut st = self.circuit.lock().unwrap();
            let Some(circuit) = st.circuit.as_mut() else {
                return Ok(false);
            };
            if self.is_gone() {
                return Ok(false);
            }
            let Some(read) = circuit.start_prefix_read(self.control.dropped().clone()) else {
                return Ok(false);
            };
            (read, crate::db::PrefixSnapshot::new(db))
        };
        let rows = crate::db::ViewRows {
            pin: Default::default(),
            db,
            graph: self.optimized_graph(),
            snapshot: Some(&pin.snap),
            recovering: false,
        };
        // Even a failed or cancelled read must disarm recording.
        let _ = contained(|| {
            #[cfg(test)]
            db.test_refill();
            stop::check_statement()?;
            read.run(&rows)
        });
        drop(rows);
        drop(pin);
        let _guard = lock();
        let mut st = self.circuit.lock().unwrap();
        let Some(circuit) = st.circuit.as_mut() else {
            return Ok(false);
        };
        contained(|| circuit.finish_prefix_read(read))
    }

    /// Copy the view's state together with the cut it reflects. A `Sync` view is copied at
    /// `sync_cut`, the latest commit, which the caller holds still with `commit_ddl_gate`. An
    /// `Async` view is copied at whatever its worker has applied.
    pub(crate) fn capture(&self, sync_cut: u64) -> Result<ViewCapture> {
        self.capture_output(sync_cut).map(|p| p.0)
    }
    pub(crate) fn capture_output(&self, sync_cut: u64) -> Result<(ViewCapture, SpineSnapshot)> {
        // Publication changes the circuit and the progress under this lock. The worker's empty
        // advances change only the progress, and mean the circuit is already current there.
        let st = self.circuit.lock().unwrap();
        let checkpoint_ts = {
            let progress = self.progress.lock().unwrap();
            if progress.dropped || self.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if let Some(err) = &progress.last_error {
                return Err(err.to_error(&self.name));
            }
            match self.refresh_mode {
                ViewRefreshMode::Sync => sync_cut,
                ViewRefreshMode::Async => progress.applied_commit_ts,
            }
        };
        // An evicted view has a `last_error`.
        let circuit = st.reserved();
        // Written while commits go on. One that is cancelled must not end that.
        let mut slots = circuit.capture_slots()?;
        for (_, slot) in &mut slots {
            slot.set_cancellation(Arc::clone(self.control.dropped()));
        }
        Ok((
            ViewCapture {
                checkpoint_ts,
                slots,
            },
            circuit.snapshot_output(),
        ))
    }

    pub(crate) fn has_failed(&self) -> bool {
        self.progress.lock().unwrap().last_error.is_some()
    }

    /// Finalize seeding: reset `steps = 0` and `last_delta = None`, and record `seed_ts`.
    pub(crate) fn finish_seeding(&self, seed_ts: u64) {
        {
            let mut st = self.circuit.lock().unwrap();
            st.steps = 0;
            st.last_delta = None;
            if self.contents {
                let snap = self.readable(st.reserved().snapshot_output());
                st.max_abs_weight_upper_bound = runs_key_weight_bound(snap.runs());
                *self.output_snapshot.write().unwrap() = OutputState::Live(snap);
            }
        }
        let mut prog = self.progress.lock().unwrap();
        prog.applied_commit_ts = seed_ts;
        self.progress_cv.notify_all();
    }

    /// Advance `applied_commit_ts` when the async worker catches up across filtered-out commits.
    pub(crate) fn advance_applied_commit_ts(&self, commit_ts: u64) {
        let mut prog = self.progress.lock().unwrap();
        if commit_ts > prog.applied_commit_ts {
            prog.applied_commit_ts = commit_ts;
            self.progress_cv.notify_all();
        }
        drop(prog);
        self.cdc_hub.note_progress();
        let _ = self.try_reclaim();
    }

    /// Record the error that terminated the async worker: barriers return it (typed, see
    /// [`ViewTerminalError`]) and every view CDC tail receives it once its queue is drained.
    ///
    /// The view's CDC watermark deliberately stays where the worker left it until DROP: it only
    /// pins history the view has not applied, `max_retention_bytes` still bounds it, and
    /// releasing it would let GC reclaim frames a retry of this registration would need.
    ///
    /// An in-memory view has no such retry. It gives up its contents, and the worker thread its
    /// history. If its query is to blame, that is an eviction, as for a `Sync` view.
    pub(crate) fn record_async_error(&self, err: &Error) {
        if self.is_in_memory() {
            let terminal = if evicts(err) {
                let mut info = EvictionInfo::new(&self.name, EvictionReason::of(err));
                *info.at_commit_ts.get_mut() = self.applied_commit_ts();
                ViewTerminalError::evicted(Arc::new(info))
            } else {
                ViewTerminalError::from_error(err)
            };
            let _flush = self.begin_flush();
            let released = {
                let mut st = self.circuit.lock().unwrap();
                self.release_locked(&mut st, &Arc::new(terminal))
            };
            drop(released);
            return;
        }
        let terminal = Arc::new(ViewTerminalError::from_error(err));
        // Fail the CDC hub before waking `wait_for_commit_ts` so callers observing the barrier
        // error immediately see the terminal status on non-blocking CDC reads as well.
        self.cdc_hub.fail(&terminal);
        let mut prog = self.progress.lock().unwrap();
        if prog.last_error.is_none() {
            prog.last_error = Some(terminal);
        }
        self.progress_cv.notify_all();
        drop(prog);
        self.cdc_hub.note_progress();
    }

    /// Give up all contents of an in-memory view and tell everybody who uses it. Allocates
    /// nothing. The caller drops what this returns outside of all locks.
    fn release_locked(
        &self,
        st: &mut CircuitState,
        err: &Arc<ViewTerminalError>,
    ) -> RetiredViewPublication {
        debug_assert!(self.is_in_memory());
        let released = st.circuit.take();
        let old_last = st.last_delta.take();
        let mut out = self.output_snapshot.write().unwrap();
        let old = std::mem::replace(&mut *out, OutputState::Gone(Arc::clone(err)));
        self.gone.store(true, Ordering::Release);
        self.cdc_hub.fail(err);
        {
            let mut prog = self.progress.lock().unwrap();
            if prog.last_error.is_none() {
                prog.last_error = Some(Arc::clone(err));
            }
            self.progress_cv.notify_all();
        }
        drop(out);
        if let (Some(budget), ViewTerminalErrorKind::Evicted(info)) =
            (&self.memory_budget, &err.kind)
        {
            budget.note_eviction(&info.reason);
        }
        RetiredViewPublication {
            _released: released,
            _old_output: old.into_live(),
            _old_last_delta: old_last,
            ..RetiredViewPublication::default()
        }
    }

    /// Reading an in-memory view is not charged to the view.
    fn readable(&self, snap: SpineSnapshot) -> SpineSnapshot {
        snap.with_memory(&self.reader_memory)
    }

    pub(crate) fn mark_dropped_and_close_cdc(&self) {
        self.cdc_hub.close();
        let mut prog = self.progress.lock().unwrap();
        prog.dropped = true;
        self.progress_cv.notify_all();
    }

    pub(crate) fn attach_async_worker(&self, thread: JoinHandle<()>) {
        *self.async_worker.lock().unwrap() = Some(thread);
    }

    /// Signal the background `AsyncViewWorker` to stop, wake `CdcLog` and `MemoryManager`
    /// waiters immediately, and join it.
    /// Must be called OUTSIDE `ViewRegistry::inner` and `commit_ddl_gate`.
    pub(crate) fn stop_and_join_async_worker(&self, cdc: &CdcLog) {
        let thread = self.async_worker.lock().unwrap().take();
        if let Some(thread) = thread {
            self.control.stop_for_good();
            cdc.notify_waiters();
            self.memory.notify_waiters();
            let _ = thread.join();
        }
    }

    /// Best-effort release of avoidable in-memory spine runs owned by this async view, returning
    /// the remaining spine reservation bytes still held by this view after flushing (including
    /// on-disk run metadata and run-list charges).
    fn release_avoidable_async_workspace(&self) -> usize {
        let _ = self.flush_all_spines_to_disk(false);
        let st = self.circuit.lock().unwrap();
        let circuit_res = st
            .circuit
            .as_ref()
            .map_or(0, |c| c.spine_stats().total_reserved_bytes);
        let last_delta_res = st
            .last_delta
            .as_ref()
            .map_or(0, SpineSnapshot::total_reserved_bytes);
        circuit_res.saturating_add(last_delta_res)
    }

    /// Step an `Async` view from its background worker thread (not on the OLTP commit path).
    ///
    /// `stop` is the worker's stop flag: preparation polls it cooperatively, and a step that
    /// observes it returns [`Error::Cancelled`] without publishing anything.
    pub(crate) fn step_async_batch(
        &self,
        table_deltas: HashMap<TableId, ExecBatch>,
        burst_res: MemoryReservation,
        commit_ts: u64,
        txn_id: TxnId,
        stop: &AtomicBool,
        last_use: bool,
    ) -> Result<()> {
        self.pre_wake_functions();
        // Sized before publication, like the sync path's pre-WAL retirement storage.
        let mut retired = RetiredViewResources::with_capacity(1);
        {
            let empty_views = HashMap::new();
            let mut st = self.circuit.lock().unwrap();
            if st.circuit.is_none() {
                // Evicted externally (e.g., GlobalViewPool fair-share eviction).
                return Err(Error::Cancelled);
            }
            // `stop` is this view's cancellation token, which the circuit polls throughout.
            let _udf_ctx = crate::udf::with_view_call_context(
                crate::udf::CallOptions {
                    last_use,
                    deadline: None,
                    retry_on_worker_fault: true,
                },
                None,
            );
            let step = contained(|| st.reserved().prepare_step(&table_deltas, &empty_views))?;
            drop(_udf_ctx);
            // Release input burst batches and their `ViewCdc` reservation before publishing so
            // waiters waking from `wait_for_view_commit_ts` observe the charge already freed.
            drop(table_deltas);
            drop(burst_res);
            if stop.load(Ordering::Acquire) {
                // DROP raced the tail of preparation: discard the step unpublished.
                return Err(Error::Cancelled);
            }
            self.apply_prepared_step_locked(&mut st, step, commit_ts, txn_id, &mut retired);
        }
        drop(retired);
        let _ = self.try_reclaim();
        Ok(())
    }

    /// Install a prepared exact circuit step and publish it. Shared by Tier-2 sync commits and
    /// the async worker; performs no allocation given `retired` has a free slot.
    fn apply_prepared_step_locked(
        &self,
        st: &mut CircuitState,
        step: PreparedCircuitStep,
        commit_ts: u64,
        txn_id: TxnId,
        retired: &mut RetiredViewResources,
    ) {
        let (out_delta, retired_circuit) = st.reserved_mut().apply_prepared(step);
        // Recompute from the installed runs rather than accumulating a delta bound, so one
        // spilled exact step does not pin the view on the fallback path forever (F-016).
        st.max_abs_weight_upper_bound = st.output_weight_bound();
        let mut rec = self.publish_locked(st, out_delta, commit_ts, txn_id);
        rec._circuit = Some(retired_circuit);
        retired.push(rec);
    }

    /// One publication boundary: snapshot swap, progress and CDC enqueue under
    /// `output_snapshot.write()`. Allocation-free; returns what it retires.
    ///
    /// Without contents there is nothing to swap. The lock is needed all the same, so that a
    /// subscriber gets every change after its position.
    fn publish_locked(
        &self,
        st: &mut CircuitState,
        out_delta: SpineSnapshot,
        commit_ts: u64,
        txn_id: TxnId,
    ) -> RetiredViewPublication {
        st.steps += 1;
        let new_snap = (self.contents)
            .then(|| OutputState::Live(self.readable(st.reserved().snapshot_output())));
        let out_delta = self.readable(out_delta);
        let mut old_last = None;
        if self.contents {
            old_last = st.last_delta.replace(out_delta.clone());
        }
        let mut out_guard = self.output_snapshot.write().unwrap();
        let old_snap = new_snap.map(|new| std::mem::replace(&mut *out_guard, new));
        self.run_test_publication_hook();
        // Enqueue the delta into subscriber queues before advancing `applied_commit_ts` and waking
        // `wait_for_commit_ts`, so callers returning from the barrier observe the delta via
        // non-blocking `next_batch()` without racing `cdc_hub.publish()`.
        self.cdc_hub.publish(commit_ts, txn_id, &out_delta);
        {
            let mut prog = self.progress.lock().unwrap();
            if commit_ts > prog.applied_commit_ts {
                prog.applied_commit_ts = commit_ts;
            }
            self.progress_cv.notify_all();
        }
        if self.refresh_mode == ViewRefreshMode::Async {
            // For a `Sync` view, the commit does this once it is published.
            self.cdc_hub.note_progress();
        }
        drop(out_guard);
        if !self.contents {
            // Only subscribers keep the change. Without any, this is what frees it.
            old_last = Some(out_delta);
        }
        RetiredViewPublication {
            _old_output: old_snap.and_then(OutputState::into_live),
            _old_last_delta: old_last,
            ..RetiredViewPublication::default()
        }
    }

    // --- Tier-1 Optimistic Group Commit (for non-cascading `OptimisticLinear` views) ---

    fn try_reserve_optimistic(
        self: &Arc<Self>,
        table_deltas: &HashMap<TableId, ExecBatch>,
        timer: &mut StepTimer,
        last_use: bool,
        allow_retry: bool,
        retried: Arc<AtomicBool>,
    ) -> Result<OptimisticReserveOutcome> {
        let Some(ref eval) = self.linear_eval else {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        };
        // Lock-free evaluation & standalone MemSpineRun construction outside all view locks!
        let step = self.control.begin_fast();
        let cancelled = step.flag().polled();
        let build = || {
            let out_eb = match eval.eval_table_deltas(table_deltas, &self.memory, cancelled)? {
                LinearEvalOutcome::Output(eb) => eb,
                LinearEvalOutcome::Empty => return Ok(Err(OptimisticReserveOutcome::Empty)),
                LinearEvalOutcome::NeedsExactFallback => {
                    return Ok(Err(OptimisticReserveOutcome::NeedsExactFallback));
                }
            };
            match ColumnarSpine::build_standalone_fullrow_mem_run(
                &self.output_schema,
                &self.memory,
                &out_eb,
            ) {
                Ok(Some(run)) => Ok(Ok(run)),
                Ok(None) => Ok(Err(OptimisticReserveOutcome::Empty)),
                Err(Error::MemoryLimitExceeded { .. }) => {
                    Ok(Err(OptimisticReserveOutcome::NeedsExactFallback))
                }
                Err(err) => Err(err),
            }
        };
        let _udf_ctx = crate::udf::with_view_call_context(
            crate::udf::CallOptions {
                last_use,
                deadline: None,
                retry_on_worker_fault: allow_retry,
            },
            Some(retried),
        );
        let built = timer.run(step.flag(), || contained(build));
        drop(_udf_ctx);
        drop(step);
        stop::check_statement()?;
        // Only the exact path gives up a view.
        if timer.exceeded().is_some() {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }
        let mem_run = match built? {
            Ok(run) => run,
            Err(outcome) => return Ok(outcome),
        };
        let run_max_abs = mem_run.key_weight_bound();
        let run_mem_bytes = mem_run.mem_bytes();

        // Check admission under `reservations` -> `circuit`.
        let mut res = self.reservations.lock().unwrap();
        if res.next_ticket != res.serving || res.exact_in_progress || res.flush_in_progress {
            // An exact step for this view is between preparation and publication, or a flush
            // is rewriting its spines; fall back so this writer serializes behind it on the
            // view's fallback lock.
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }
        // Evicted since the caller looked. The exact path will skip it.
        if self.circuit.lock().unwrap().circuit.is_none() {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }
        let mut contents = None;
        if self.contents {
            contents = self.stage_contents(&res, &mem_run);
            if contents.is_none() {
                return Ok(OptimisticReserveOutcome::NeedsExactFallback);
            }
        }
        // The published delta is exactly this run: build its snapshot now, not at Stage 3.
        let delta_snap = SpineSnapshot::from_runs(
            Arc::clone(&self.output_schema),
            vec![SpineRun::InMemory(Arc::clone(&mem_run))],
            Arc::clone(&self.memory),
            self.target_batch_size,
        );

        res.in_flight += 1;
        #[cfg(test)]
        {
            res.optimistic_admitted += 1;
        }
        res.pending_l0_slots += 1;
        res.pending_mem_bytes = res.pending_mem_bytes.saturating_add(run_mem_bytes);
        res.pending_abs_weight = res.pending_abs_weight.saturating_add(run_max_abs);

        Ok(OptimisticReserveOutcome::Reserved(ReservedLinearDelta {
            view: Arc::clone(self),
            delta_snap: Some(delta_snap),
            contents,
            run_mem_bytes,
            run_max_abs,
            released: false,
        }))
    }

    /// Prepare to add `run` to the contents. `None` if only the exact path can do it.
    fn stage_contents(
        &self,
        res: &ViewReservationState,
        run: &Arc<MemSpineRun>,
    ) -> Option<StagedContents> {
        let st = self.circuit.lock().unwrap();
        let spine = st.circuit.as_ref()?.output_spine()?;
        if !spine.can_accept_optimistic_l0(
            res.pending_l0_slots,
            res.pending_mem_bytes,
            run.mem_bytes(),
        ) {
            return None;
        }
        let worst_weight = st
            .max_abs_weight_upper_bound
            .saturating_add(res.pending_abs_weight)
            .saturating_add(run.key_weight_bound());
        if worst_weight > i64::MAX as u128 {
            return None;
        }

        // Pre-allocate and charge the Stage-3 published-run buffer so Stage 3 never allocates.
        // The bound holds for every order in which concurrent reservations publish (see
        // `ColumnarSpine::optimistic_published_run_bound`).
        let future_run_cap = spine.optimistic_published_run_bound();
        drop(st);
        let mut next_runs_res =
            self.memory
                .reserve_with_kind("spine_opt_published_runs", ReservationKind::Spine, None);
        next_runs_res
            .try_grow(
                future_run_cap
                    .saturating_mul(size_of::<SpineRun>())
                    .saturating_add(size_of::<Vec<SpineRun>>()),
            )
            .ok()?;
        Some(StagedContents {
            run: Arc::clone(run),
            next_runs: Arc::new(SpineRuns::from(Vec::with_capacity(future_run_cap))),
            next_runs_res,
        })
    }

    // --- Tier-2 Exact Preparation (for all stateful, cascading, or fallback views) ---

    #[allow(clippy::too_many_arguments)]
    fn prepare_exact<'a>(
        &'a self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
        timer: &mut StepTimer,
        last_use: bool,
        allow_retry: bool,
        retried: Option<Arc<AtomicBool>>,
        rows: &(crate::db::ViewRows, crate::dbsp::circuit::FirstRowsCache),
    ) -> Result<PreparedExactViewDelta<'a>> {
        // Drain any in-flight Tier-1 optimistic commits (and any other exact step) before
        // inspecting exact state, then admit this step by setting `exact_in_progress` and
        // RELEASE the mutex: it must not be held across the WAL sync (F-023). The marker keeps
        // new optimistic reservations out until Stage-3 install or abort, so `circuit` cannot
        // change underneath the prepared step.
        self.admit_exclusive().exact_in_progress = true;
        // Cleared on every exit from here: preparation error, WAL abort or after publication.
        let marker = ExactInProgress { view: self };
        let step = {
            let st = self.circuit.lock().unwrap();
            let _udf_ctx = crate::udf::with_view_call_context(
                crate::udf::CallOptions {
                    last_use,
                    deadline: None,
                    retry_on_worker_fault: allow_retry,
                },
                retried,
            );
            timer.run(self.control.exact(), || {
                contained(|| {
                    st.reserved()
                        .prepare_with_rows(table_deltas, view_deltas, &rows.0, &rows.1)
                })
            })?
        };
        Ok(PreparedExactViewDelta {
            view: self,
            marker,
            step,
        })
    }

    /// [`Self::prepare_exact`] for an in-memory view. If the step does not fit even after the
    /// state was merged, if the query fails, or if the time of the view is used up, prepare to give
    /// the view up rather than fail the commit.
    ///
    /// When [`MemoryLimitScope::GlobalViewPool`] is still exhausted after merging this view's own
    /// spines, returns [`InMemoryPrepare::GlobalPoolFull`] so the registry can first try fair-share
    /// eviction of a larger consumer's view before evicting this view.
    fn prepare_in_memory_attempt<'a>(
        &'a self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
        timer: &mut StepTimer,
        last_use: bool,
        allow_retry: &mut bool,
        rows: &(crate::db::ViewRows, crate::dbsp::circuit::FirstRowsCache),
    ) -> Result<InMemoryPrepare<'a>> {
        let run_exact = |timer: &mut StepTimer, allow_retry: &mut bool| {
            let retried = Arc::new(AtomicBool::new(false));
            let res = self.prepare_exact(
                table_deltas,
                view_deltas,
                timer,
                last_use,
                *allow_retry,
                Some(Arc::clone(&retried)),
                rows,
            );
            if retried.load(Ordering::Acquire) {
                *allow_retry = false;
            }
            res
        };
        // The fast path may have used up the time.
        let mut attempt = match timer.exceeded() {
            Some(_) => Err(Error::Cancelled),
            None => run_exact(timer, allow_retry),
        };
        if matches!(attempt, Err(Error::MemoryLimitExceeded { .. })) && timer.exceeded().is_none() {
            // The step is gone, and with it the marker that merging waits for. Merging changes
            // no contents, so it does not matter whether this commit succeeds. If it does not
            // help, the next attempt says why.
            _ = self.flush_all_spines(false, timer);
            attempt = match timer.exceeded() {
                Some(_) => Err(Error::Cancelled),
                None => run_exact(timer, allow_retry),
            };
        }
        // Whatever it failed with, or how long it took: the commit fails, and nothing happens to
        // the view.
        stop::check_statement()?;
        let reason = match (&attempt, timer.exceeded()) {
            // The commit skips it.
            (Err(Error::Cancelled), _) if self.is_cancelled() => return Err(Error::Cancelled),
            // Also if the step is ready or a deadline-capped UDF wait expired the budget.
            (
                Ok(_)
                | Err(Error::Cancelled)
                | Err(Error::UdfFailed {
                    reason: crate::error::UdfFailure::Timeout,
                    ..
                }),
                Some(too_slow),
            ) => too_slow,
            (
                Err(Error::MemoryLimitExceeded {
                    requested,
                    limit,
                    scope: MemoryLimitScope::GlobalViewPool,
                }),
                _,
            ) => {
                return Ok(InMemoryPrepare::GlobalPoolFull {
                    requested: *requested,
                    limit: *limit,
                });
            }
            (Err(err), _) if evicts(err) => EvictionReason::of(err),
            _ => {
                return attempt.map(PreparedView::Step).map(InMemoryPrepare::Ready);
            }
        };
        // Preparing the eviction waits until no step is prepared.
        drop(attempt);
        let info = EvictionInfo::new(&self.name, reason);
        Ok(InMemoryPrepare::Ready(PreparedView::Eviction(
            self.prepare_eviction(Arc::new(info)),
        )))
    }

    /// Prepare to give up this in-memory view when the commit is published. Until then no step
    /// can run, and if the commit fails the view stays as it is.
    fn prepare_eviction(&self, info: Arc<EvictionInfo>) -> PreparedEviction<'_> {
        self.admit_exclusive().exact_in_progress = true;
        PreparedEviction {
            view: self,
            marker: ExactInProgress { view: self },
            err: Arc::new(ViewTerminalError::evicted(Arc::clone(&info))),
            info,
        }
    }

    #[cfg(test)]
    pub(crate) fn exact_in_progress(&self) -> bool {
        self.reservations.lock().unwrap().exact_in_progress
    }

    #[cfg(test)]
    pub(crate) fn try_lock_reservations_for_test(&self) -> bool {
        self.reservations.try_lock().is_ok()
    }
}

/// Admission marker for one flush; dropping it clears `flush_in_progress` and wakes waiters.
struct FlushInProgress<'a> {
    view: &'a MaterializedView,
}

impl Drop for FlushInProgress<'_> {
    fn drop(&mut self) {
        let mut res = match self.view.reservations.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        res.flush_in_progress = false;
        drop(res);
        self.view.reservations_cv.notify_all();
    }
}

/// Admission marker for one exact step; dropping it clears `exact_in_progress` and wakes waiters.
struct ExactInProgress<'a> {
    view: &'a MaterializedView,
}

impl Drop for ExactInProgress<'_> {
    fn drop(&mut self) {
        // Clear even through poisoning: a stuck marker would force every later writer of this
        // view onto the fallback path forever.
        let mut res = match self.view.reservations.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        res.exact_in_progress = false;
        drop(res);
        self.view.reservations_cv.notify_all();
    }
}

enum OptimisticReserveOutcome {
    Empty,
    Reserved(ReservedLinearDelta),
    NeedsExactFallback,
}

struct ReservedLinearDelta {
    view: Arc<MaterializedView>,
    /// Pre-built single-run delta snapshot published at Stage 3.
    delta_snap: Option<SpineSnapshot>,
    /// `None` for a view without contents.
    contents: Option<StagedContents>,
    run_mem_bytes: usize,
    run_max_abs: u128,
    released: bool,
}

/// What a [`ReservedLinearDelta`] adds to the contents of its view.
struct StagedContents {
    run: Arc<MemSpineRun>,
    /// Uniquely owned published-run buffer, sized and charged pre-WAL.
    next_runs: SpineRunList,
    next_runs_res: MemoryReservation,
}

impl ReservedLinearDelta {
    fn release_locked(
        res: &mut ViewReservationState,
        mem_bytes: usize,
        abs_weight: u128,
        cv: &Condvar,
    ) {
        res.in_flight = res.in_flight.saturating_sub(1);
        res.pending_l0_slots = res.pending_l0_slots.saturating_sub(1);
        res.pending_mem_bytes = res.pending_mem_bytes.saturating_sub(mem_bytes);
        res.pending_abs_weight = res.pending_abs_weight.saturating_sub(abs_weight);
        if res.in_flight == 0 {
            cv.notify_all();
        }
    }

    fn apply(mut self, commit_ts: u64, txn_id: TxnId, retired: &mut RetiredViewResources) {
        let delta_snap = self
            .delta_snap
            .take()
            .expect("ReservedLinearDelta delta_snap present");
        let contents = self.contents.take();

        let mut res = self.view.reservations.lock().unwrap();
        {
            let mut st = self.view.circuit.lock().unwrap();
            let mut ret_spine = None;
            if let Some(staged) = contents
                && let Some(spine) = st.reserved_mut().output_spine_mut()
            {
                ret_spine = Some(spine.apply_optimistic_l0_run(
                    staged.run,
                    staged.next_runs,
                    staged.next_runs_res,
                ));
                st.max_abs_weight_upper_bound = st.output_weight_bound();
            }
            let mut rec = self
                .view
                .publish_locked(&mut st, delta_snap, commit_ts, txn_id);
            rec._spine = ret_spine;
            retired.push(rec);
        }
        Self::release_locked(
            &mut res,
            self.run_mem_bytes,
            self.run_max_abs,
            &self.view.reservations_cv,
        );
        self.released = true;
    }
}

impl Drop for ReservedLinearDelta {
    fn drop(&mut self) {
        if !self.released
            && let Ok(mut res) = self.view.reservations.lock()
        {
            Self::release_locked(
                &mut res,
                self.run_mem_bytes,
                self.run_max_abs,
                &self.view.reservations_cv,
            );
            self.released = true;
        }
    }
}

struct PreparedExactViewDelta<'a> {
    view: &'a MaterializedView,
    marker: ExactInProgress<'a>,
    step: PreparedCircuitStep,
}

impl PreparedExactViewDelta<'_> {
    #[inline]
    fn out_delta(&self) -> &SpineSnapshot {
        self.step.out_delta()
    }

    fn apply(self, commit_ts: u64, txn_id: TxnId, retired: &mut RetiredViewResources) {
        let Self { view, marker, step } = self;
        {
            let mut st = view.circuit.lock().unwrap();
            view.apply_prepared_step_locked(&mut st, step, commit_ts, txn_id, retired);
        }
        // Published: re-admit optimistic writers (after `circuit` is released; lock order).
        drop(marker);
    }
}

/// The end of an in-memory view, published in commit order like a step.
struct PreparedEviction<'a> {
    view: &'a MaterializedView,
    marker: ExactInProgress<'a>,
    err: Arc<ViewTerminalError>,
    info: Arc<EvictionInfo>,
}

impl PreparedEviction<'_> {
    fn apply(self, commit_ts: u64, retired: &mut RetiredViewResources) {
        self.info.at_commit_ts.store(commit_ts, Ordering::Release);
        {
            let mut st = self.view.circuit.lock().unwrap();
            retired.push(self.view.release_locked(&mut st, &self.err));
        }
        drop(self.marker);
    }
}

/// What one commit does to one view.
enum PreparedView<'a> {
    Step(PreparedExactViewDelta<'a>),
    Eviction(PreparedEviction<'a>),
}

impl PreparedView<'_> {
    fn view_id(&self) -> ViewId {
        match self {
            PreparedView::Step(s) => s.view.view_id(),
            PreparedView::Eviction(e) => e.view.view_id(),
        }
    }
}

/// Outcome of attempting to prepare an in-memory view on the exact commit path.
enum InMemoryPrepare<'a> {
    Ready(PreparedView<'a>),
    /// `GlobalViewPool` remained exhausted even after merging this view's own spines.
    GlobalPoolFull {
        requested: usize,
        limit: usize,
    },
}

pub(crate) fn storage_line(storage: ViewStorage) -> String {
    match storage {
        ViewStorage::Durable => String::new(),
        ViewStorage::InMemory {
            limit_bytes,
            limit_step,
            contents,
        } => {
            let time = limit_step
                .map(|limit| format!(", limit_step_ms={}", limit.as_millis()))
                .unwrap_or_default();
            let contents = if contents { "" } else { ", contents=none" };
            format!("  Storage: InMemory(limit_bytes={limit_bytes}{time}{contents})\n")
        }
    }
}

// ============================================================================
// Background AsyncViewWorker
// ============================================================================

const ASYNC_COALESCE_MAX_BATCHES: usize = 64;
const ASYNC_COALESCE_MAX_ROWS: usize = 16_384;

/// Spawn a background worker thread `fdb-view-<name>` tailing `reader` and incrementally
/// maintaining `view` asynchronously.
/// How long a commit refused memory waits for async workers to finish their current steps.
const ASYNC_PAUSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Lets a commit that was refused memory borrow what async workers hold. A worker can replay
/// its frames later, while a refused commit fails its transaction.
///
/// Workers never take a lock that a preparing commit holds, so a commit may wait for them. The
/// wait is bounded anyway, because one step over a large burst can be long.
#[derive(Default)]
pub(crate) struct AsyncStepGate {
    state: Mutex<AsyncGateState>,
    cv: Condvar,
}

#[derive(Default)]
struct AsyncGateState {
    /// Workers that may hold frames or step workspace.
    running: usize,
    /// Commits keeping workers out.
    pauses: usize,
}

/// Held by a worker from reading a frame until it holds no frame or step workspace.
struct AsyncStep<'a>(&'a AsyncStepGate);

/// Held by a commit while it retries. Workers stay idle until it drops.
pub(crate) struct AsyncPause<'a>(&'a AsyncStepGate);

impl AsyncStepGate {
    fn lock(&self) -> MutexGuard<'_, AsyncGateState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn is_paused(&self) -> bool {
        self.lock().pauses > 0
    }

    /// Wait until no commit keeps workers out. `None` when `stop` was set first.
    fn enter(&self, stop: &AtomicBool) -> Option<AsyncStep<'_>> {
        let mut state = self.lock();
        while state.pauses > 0 {
            if stop.load(Ordering::Acquire) {
                return None;
            }
            // `stop` does not signal `cv`.
            state = self
                .cv
                .wait_timeout(state, Duration::from_millis(20))
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
        state.running += 1;
        Some(AsyncStep(self))
    }

    /// Keep workers out, then wait for running steps to end or for `timeout`.
    fn pause(&self, timeout: Duration) -> AsyncPause<'_> {
        let mut state = self.lock();
        state.pauses += 1;
        let pause = AsyncPause(self);
        drop(
            self.cv
                .wait_timeout_while(state, timeout, |s| s.running > 0)
                .unwrap_or_else(|p| p.into_inner()),
        );
        pause
    }
}

impl Drop for AsyncStep<'_> {
    fn drop(&mut self) {
        self.0.lock().running -= 1;
        self.0.cv.notify_all();
    }
}

impl Drop for AsyncPause<'_> {
    fn drop(&mut self) {
        self.0.lock().pauses -= 1;
        self.0.cv.notify_all();
    }
}

/// A worker thread that exists but has not started. Dropping this without
/// [`Self::start`] makes the thread exit, with nothing read and nothing to join.
pub(crate) struct ParkedAsyncWorker {
    view: Arc<MaterializedView>,
    thread: JoinHandle<()>,
    start: std::sync::mpsc::SyncSender<()>,
}

impl ParkedAsyncWorker {
    /// Let the worker run. From here on the view must be stopped with
    /// [`MaterializedView::stop_and_join_async_worker`].
    pub(crate) fn start(self) {
        self.view.attach_async_worker(self.thread);
        let _ = self.start.send(());
    }
}

/// Create the worker thread of `view`, parked. Thread creation is the part that can fail, so
/// it happens before the view is published.
pub(crate) fn park_async_view_worker(
    view: Arc<MaterializedView>,
    cdc: Arc<CdcLog>,
    reader: CdcReader,
    gate: Arc<AsyncStepGate>,
    spill: Arc<SpillManager>,
    commit_ddl_gate: Arc<RwLock<()>>,
) -> Result<ParkedAsyncWorker> {
    // The worker's stop flag is the view's cancellation token, so stopping the worker also
    // cancels any step it is preparing.
    let stop_worker = Arc::clone(view.control.exact().polled());
    let (start, started) = std::sync::mpsc::sync_channel(1);
    let view_worker = Arc::clone(&view);
    let thread_name = format!("fdb-view-{}", view.name());
    let handle = std::thread::Builder::new()
        .name(thread_name)
        .spawn(move || {
            if started.recv().is_ok() {
                let _reserve = Reserve::Views.enter();
                let view = Arc::clone(&view_worker);
                // Each step reports its own panic. Without this, a panic elsewhere would end the
                // thread, and whoever waits for the view would wait for ever.
                let worked = contained(|| {
                    async_view_worker_loop(
                        view_worker,
                        Arc::clone(&cdc),
                        reader,
                        stop_worker,
                        &gate,
                        &spill,
                    );
                    Ok(())
                });
                if let Err(err) = worked {
                    view.record_async_error(&err);
                }
                if view.is_gone() {
                    // No commit may decide to record for this view and then find its pin gone.
                    let _order = commit_ddl_gate.write().unwrap_or_else(|e| e.into_inner());
                    let _ = cdc.release_view(view.view_id());
                }
            }
        })?;
    Ok(ParkedAsyncWorker {
        view,
        thread: handle,
        start,
    })
}

fn async_view_worker_loop(
    view: Arc<MaterializedView>,
    cdc: Arc<CdcLog>,
    mut reader: CdcReader,
    stop: Arc<AtomicBool>,
    gate: &AsyncStepGate,
    spill: &SpillManager,
) {
    // Declared before everything that holds frames, so it is released after them on every exit.
    let mut step: Option<AsyncStep<'_>> = None;
    // Pending admitted frames retain their exact `MemoryReservation`s alongside commit boundaries.
    // On pressure, unapplied frames are dropped and `reader` rewinds to the first unapplied
    // `commit_ts` (protected from GC by this view's position in the log).
    let mut pending_frames: VecDeque<AdmittedCdcBatch> = VecDeque::new();
    let mut force_single_frame_next = false;
    let mut retried_single_after_flush = false;

    #[cfg(test)]
    {
        let hook = view.test_async_start_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    let is_only_own_memory = |own_spine_bytes: usize| -> bool {
        let own_ring_bytes = view.cdc_hub.total_ring_bytes();
        view.memory.olap_used_bytes() == 0
            && view.memory.view_cdc_used_bytes() <= own_ring_bytes
            && !view.cdc_hub.has_queued_deltas()
            && view.memory.retained_view_output_bytes() == 0
            && view.memory.spine_used_bytes() <= own_spine_bytes
    };

    while !stop.load(Ordering::Acquire) && !view.is_gone() {
        // A commit short of memory waits for this worker: give back unapplied frames first.
        if gate.is_paused() {
            if let Some(next) = pending_frames.front() {
                reader.rewind_to(next.batch.commit_ts);
                pending_frames.clear();
            }
            step = None;
        }
        if step.is_none() {
            step = gate.enter(&stop);
            if step.is_none() {
                break;
            }
        }

        // 1. Obtain the first admitted frame (from `pending_frames` or bounded CDC read).
        let first = if let Some(admitted) = pending_frames.pop_front() {
            admitted
        } else {
            // Sample the observed frontier BEFORE reading so if `next_batch_admitted` returns
            // `Empty`, we know every commit `<= frontier.head` has been processed, filtered out,
            // committed with empty deltas -- or lost its frame. `pending_frames` is empty here,
            // so `reader.position()` has no unapplied frames ahead of published progress.
            let frontier = cdc.observed_frontier();
            match reader.next_batch_admitted(&view.memory) {
                Ok(AdmittedReadOutcome::Batch(admitted)) => admitted,
                Ok(AdmittedReadOutcome::Empty) => {
                    let (caught_up_ts, gap) = frontier.resolve(reader.position());
                    if caught_up_ts > view.applied_commit_ts() {
                        view.advance_applied_commit_ts(caught_up_ts);
                        cdc.update_view_watermark(
                            view.view_id(),
                            caught_up_ts,
                            view.source_table_ids(),
                        );
                    }
                    reader.advance_past_empty(caught_up_ts);
                    if let Some((lo, hi)) = gap {
                        let at = if lo == hi {
                            format!("commit_ts {lo}")
                        } else {
                            format!("a commit_ts in {lo}..={hi}")
                        };
                        let cause = cdc
                            .degradation()
                            .map(|d| format!(": {}", d.reason))
                            .unwrap_or_default();
                        view.record_async_error(&Error::CdcCorrupt {
                            path: cdc.cdc_dir().clone(),
                            offset: 0,
                            reason: format!(
                                "CDC log gap: the frame for {at} was lost, so the view cannot \
                                 advance past commit_ts {caught_up_ts}{cause}"
                            ),
                        });
                        break;
                    }
                    if cdc.is_closed() || stop.load(Ordering::Acquire) {
                        break;
                    }
                    step = None;
                    let target = caught_up_ts.max(view.applied_commit_ts()).saturating_add(1);
                    // Whoever sets `stop` wakes the waiters of the log.
                    let _ = cdc.wait_for_observed_commit_ts_or_stop(target, None, &stop);
                    continue;
                }
                Ok(AdmittedReadOutcome::PermanentlyOversized { needed, limit }) => {
                    view.record_async_error(&Error::MemoryLimitExceeded {
                        requested: needed,
                        limit,
                        scope: view.memory.scope(),
                    });
                    break;
                }
                Ok(AdmittedReadOutcome::TemporaryPressure {
                    needed,
                    observed_used,
                }) => {
                    // Release avoidable workspace outside `CoalesceGuard`, then check whether
                    // anything else holds memory before waiting or reporting permanent oversize.
                    let own_spine = view.release_avoidable_async_workspace();
                    if needed <= view.memory.available_bytes() {
                        continue;
                    }
                    #[cfg(test)]
                    view.notify_pressure("first");
                    if is_only_own_memory(own_spine) {
                        // A competitor may have released its reservation after the
                        // availability check. Recheck the total before declaring
                        // a permanent failure, using the same sample for the error.
                        //
                        // Other views may fill a shared pool. Like in a commit, the view that
                        // needs more is evicted.
                        let Some((requested, limit, scope)) = view.memory.shortfall(needed) else {
                            continue;
                        };
                        view.record_async_error(&Error::MemoryLimitExceeded {
                            requested,
                            limit,
                            scope,
                        });
                        break;
                    }
                    step = None;
                    let wait_from = observed_used.min(view.memory.used_bytes()).max(1);
                    view.memory
                        .wait_for_view_memory(wait_from, Duration::from_millis(20), &stop);
                    continue;
                }
                Err(err) => {
                    view.record_async_error(&err);
                    break;
                }
            }
        };

        // Handle DDL-only / empty-delta commits immediately without entering coalescing/concat.
        if !cdc_batch_has_zset_deltas(&first.batch) {
            let commit_ts = first.batch.commit_ts;
            drop(first);
            view.advance_applied_commit_ts(commit_ts);
            cdc.update_view_watermark(view.view_id(), commit_ts, view.source_table_ids());
            continue;
        }

        // 2. Acquire coalescing guard (rechecked fresh on every iteration & retry so subscriber
        //    enrollment is never blocked during pressure waits and gets per-commit granularity).
        let coalesce_guard = if force_single_frame_next {
            None
        } else {
            view.cdc_hub.try_begin_coalesce()
        };
        let can_coalesce = coalesce_guard.is_some();

        let burst_byte_cap = cdc_burst_byte_cap(&view.memory);

        let mut burst: Vec<AdmittedCdcBatch> = Vec::new();
        let mut schema_versions: HashMap<TableId, u32> = HashMap::new();
        record_schema_versions(&first.batch, &mut schema_versions);
        let mut total_rows = count_cdc_batch_rows(&first.batch);
        let mut burst_bytes = first.reservation.reserved();
        burst.push(first);

        // 3. Lookahead coalescing: keep individual `AdmittedCdcBatch` frames intact so commit
        //    boundaries remain available until publication, and reserve concat workspace headroom
        //    before accepting additional frames.
        if can_coalesce && burst_bytes < burst_byte_cap {
            #[cfg(test)]
            {
                let hook = view.test_async_before_lookahead_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }

            while burst.len() < ASYNC_COALESCE_MAX_BATCHES
                && total_rows < ASYNC_COALESCE_MAX_ROWS
                && burst_bytes < burst_byte_cap
                && !view.memory.should_spill()
                && !stop.load(Ordering::Acquire)
            {
                // Ensure sufficient headroom remains for both reading and concatenating.
                if view.memory.available_bytes() < burst_bytes {
                    break;
                }

                let next_admitted = if let Some(p) = pending_frames.pop_front() {
                    Some(p)
                } else {
                    match reader.next_batch_admitted(&view.memory) {
                        Ok(AdmittedReadOutcome::Batch(b)) => Some(b),
                        Ok(AdmittedReadOutcome::Empty) => None,
                        Ok(
                            AdmittedReadOutcome::TemporaryPressure { .. }
                            | AdmittedReadOutcome::PermanentlyOversized { .. },
                        ) => {
                            // Reader did not advance past the lookahead frame; apply the current
                            // admitted burst first and handle this frame on the next iteration.
                            None
                        }
                        Err(_) => {
                            // Reader did not advance past the failing frame; apply already-admitted
                            // valid frames first so no valid commit is dropped before reporting.
                            None
                        }
                    }
                };

                let Some(next_admitted) = next_admitted else {
                    break;
                };

                let next_rows = count_cdc_batch_rows(&next_admitted.batch);
                let next_bytes = next_admitted.reservation.reserved();
                let next_concat_need = estimate_burst_concat_bytes_with(&burst, &next_admitted);
                let compatible = can_merge_schema_versions(&next_admitted.batch, &schema_versions)
                    && total_rows.saturating_add(next_rows) <= ASYNC_COALESCE_MAX_ROWS
                    && burst_bytes.saturating_add(next_bytes) <= burst_byte_cap
                    && !view.memory.should_spill()
                    && next_concat_need <= view.memory.available_bytes();

                if !compatible {
                    if !view.memory.should_spill() && pending_frames.is_empty() {
                        // Keep the already-admitted frame paired with its reservation.
                        pending_frames.push_back(next_admitted);
                    } else {
                        // Release memory immediately and rewind the reader to replay this frame
                        // (protected from GC by the unpublished view watermark).
                        let replay_ts = next_admitted.batch.commit_ts;
                        drop(next_admitted);
                        pending_frames.clear();
                        reader.rewind_to(replay_ts);
                    }
                    break;
                }

                record_schema_versions(&next_admitted.batch, &mut schema_versions);
                total_rows = total_rows.saturating_add(next_rows);
                burst_bytes = burst_bytes.saturating_add(next_bytes);
                burst.push(next_admitted);
            }

            #[cfg(test)]
            {
                let hook = view.test_async_after_lookahead_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
        }

        // 4. Prepare table deltas by moving entries out of `burst`. If optional concatenation
        //    hits temporary memory pressure, drop & rewind the unapplied tail to free workspace
        //    and apply smaller admitted sub-bursts in strict commit order (down to 1 frame = 0
        //    concat workspace).
        let burst_first_ts = burst[0].batch.commit_ts;
        let mut concat_res_opt: Option<MemoryReservation> = None;

        if burst.len() > 1 {
            #[cfg(test)]
            {
                let hook = view.test_async_before_concat_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }

            while burst.len() > 1 {
                let concat_est = estimate_burst_concat_bytes(&burst);
                if concat_est == 0 {
                    // Disjoint tables across frames: no concatenation needed!
                    break;
                }
                let mut res = view.memory.reserve_with_kind(
                    "async_view_concat",
                    ReservationKind::ViewCdc,
                    None,
                );
                match res.try_grow(concat_est) {
                    Ok(_) => {
                        concat_res_opt = Some(res);
                        break;
                    }
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        drop(res);
                        // Shrink burst to its first half, dropping and rewinding the tail +
                        // pending frames so their reservations immediately become free headroom.
                        let keep = (burst.len() / 2).max(1);
                        let tail_first_ts = burst[keep].batch.commit_ts;
                        burst.truncate(keep);
                        pending_frames.clear();
                        reader.rewind_to(tail_first_ts);
                        #[cfg(test)]
                        view.notify_pressure("concat");
                    }
                    Err(err) => {
                        drop(res);
                        drop(burst);
                        drop(pending_frames);
                        drop(coalesce_guard);
                        view.record_async_error(&err);
                        return;
                    }
                }
            }
        }

        let batch_count = burst.len();
        let last_commit_ts = burst.last().unwrap().batch.commit_ts;
        let last_txn_id = burst.last().unwrap().batch.txn_id;

        let (table_deltas, burst_res) =
            match build_burst_table_deltas(burst, concat_res_opt, &view.memory) {
                Ok(pair) => pair,
                Err(Error::MemoryLimitExceeded {
                    requested,
                    limit,
                    scope,
                }) => {
                    // Only reachable if actual concatenated Arrow size exceeded the conservative
                    // pre-admitted estimate; rewind to `burst_first_ts` and retry single-frame.
                    pending_frames.clear();
                    reader.rewind_to(burst_first_ts);
                    drop(coalesce_guard);
                    if batch_count > 1 {
                        force_single_frame_next = true;
                        continue;
                    }
                    let own_spine = view.release_avoidable_async_workspace();
                    if is_only_own_memory(own_spine) {
                        view.record_async_error(&Error::MemoryLimitExceeded {
                            requested,
                            limit,
                            scope,
                        });
                        break;
                    }
                    step = None;
                    view.memory.wait_for_view_memory(
                        view.memory.used_bytes().max(1),
                        Duration::from_millis(20),
                        &stop,
                    );
                    continue;
                }
                Err(err) => {
                    pending_frames.clear();
                    drop(coalesce_guard);
                    view.record_async_error(&err);
                    break;
                }
            };

        if table_deltas.is_empty() {
            drop(burst_res);
            drop(coalesce_guard);
            view.advance_applied_commit_ts(last_commit_ts);
            cdc.update_view_watermark(view.view_id(), last_commit_ts, view.source_table_ids());
            continue;
        }

        #[cfg(test)]
        {
            let hook = view.test_async_step_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(batch_count);
            }
        }

        let last_use = view.udf_site_count == 1
            && view.live_functions.len() == 1
            && view.commit_mode == CircuitCommitMode::OptimisticLinear
            && table_deltas.len() == 1
            && pending_frames.is_empty();
        let stepped = view.step_async_batch(
            table_deltas,
            burst_res,
            last_commit_ts,
            last_txn_id,
            &stop,
            last_use,
        );
        drop(coalesce_guard);

        match stepped {
            Ok(()) => {
                force_single_frame_next = false;
                retried_single_after_flush = false;
                if batch_count > 1 {
                    view.async_coalesced_steps.fetch_add(1, Ordering::Relaxed);
                }
                cdc.update_view_watermark(view.view_id(), last_commit_ts, view.source_table_ids());
            }
            Err(Error::Cancelled) if stop.load(Ordering::Acquire) => {
                break;
            }
            Err(Error::MemoryLimitExceeded {
                requested,
                limit,
                scope,
            }) => {
                // Rewind to `burst_first_ts` without advancing `applied_commit_ts` or watermark.
                pending_frames.clear();
                reader.rewind_to(burst_first_ts);
                if batch_count > 1 {
                    force_single_frame_next = true;
                    retried_single_after_flush = false;
                    continue;
                }
                let observed_used = view.memory.used_bytes();
                let own_spine = view.release_avoidable_async_workspace();
                if is_only_own_memory(own_spine) {
                    if retried_single_after_flush {
                        view.record_async_error(&Error::MemoryLimitExceeded {
                            requested,
                            limit,
                            scope,
                        });
                        break;
                    }
                    retried_single_after_flush = true;
                    continue;
                }
                retried_single_after_flush = false;
                step = None;
                view.memory.wait_for_view_memory(
                    observed_used.min(view.memory.used_bytes()).max(1),
                    Duration::from_millis(20),
                    &stop,
                );
            }
            Err(
                err @ Error::SpillLimitExceeded {
                    requested, limit, ..
                },
            ) => {
                // `exec.max_spill_bytes` is shared with every session's temp tables and with
                // spilling queries. A prepared step publishes nothing, so rewind and retry it
                // once another holder releases spill, as for memory pressure.
                pending_frames.clear();
                reader.rewind_to(burst_first_ts);
                if batch_count > 1 {
                    force_single_frame_next = true;
                    continue;
                }
                // The failed step's own runs are gone, so what remains beyond this view's
                // spines belongs to someone else. Waiting cannot help when nobody else holds
                // spill, or when the step cannot fit beside this view's runs at all.
                let active = spill.active_spill_bytes();
                let own = view.spine_stats().total_disk_bytes;
                if active <= own || requested.saturating_add(own) > limit {
                    view.record_async_error(&err);
                    break;
                }
                #[cfg(test)]
                view.notify_pressure("spill");
                step = None;
                wait_for_spill_release(spill, active, &stop);
            }
            Err(Error::DatabaseFull { .. }) => {
                // The same, but there is no telling who makes room, or when.
                pending_frames.clear();
                reader.rewind_to(burst_first_ts);
                #[cfg(test)]
                view.notify_pressure("database");
                step = None;
                let started = Instant::now();
                while !stop.load(Ordering::Acquire) && started.elapsed() < FULL_PAUSE {
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
            Err(err) => {
                view.record_async_error(&err);
                break;
            }
        }
    }
}

/// How long the worker of a view waits before it tries again in a full database.
const FULL_PAUSE: Duration = Duration::from_millis(200);

/// Wait until spill drops below `active` bytes, or until `stop` is set.
fn wait_for_spill_release(spill: &SpillManager, active: u64, stop: &AtomicBool) {
    while !stop.load(Ordering::Acquire) && spill.active_spill_bytes() >= active {
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn cdc_batch_has_zset_deltas(batch: &CdcBatch) -> bool {
    batch.entries.iter().any(|e| {
        matches!(
            e,
            CdcEntry::ZSetDelta { delta, .. } if !delta.is_empty()
        )
    })
}

pub(crate) fn cdc_burst_byte_cap(memory: &MemoryManager) -> usize {
    (memory.limit_bytes() / 8)
        .clamp(32 * 1024, 4 * 1024 * 1024)
        .min((memory.limit_bytes() / 4).max(1))
}

pub(crate) fn count_cdc_batch_rows(batch: &CdcBatch) -> usize {
    batch
        .entries
        .iter()
        .map(|e| match e {
            CdcEntry::ZSetDelta { delta, .. } => delta.num_rows(),
            CdcEntry::Ddl(_) | CdcEntry::ViewZSetDelta { .. } => 0,
        })
        .sum()
}

fn record_schema_versions(batch: &CdcBatch, versions: &mut HashMap<TableId, u32>) {
    for e in &batch.entries {
        if let CdcEntry::ZSetDelta {
            table_id,
            schema_version,
            delta,
        } = e
            && !delta.is_empty()
        {
            versions.entry(*table_id).or_insert(*schema_version);
        }
    }
}

fn can_merge_schema_versions(batch: &CdcBatch, existing: &HashMap<TableId, u32>) -> bool {
    for e in &batch.entries {
        if let CdcEntry::ZSetDelta {
            table_id,
            schema_version,
            delta,
        } = e
            && !delta.is_empty()
            && let Some(prev_ver) = existing.get(table_id)
            && prev_ver != schema_version
        {
            return false;
        }
    }
    true
}

/// Conservative upper bound on the peak temporary workspace needed to concatenate per-table deltas
/// across `burst` (plus an optional candidate lookahead frame `extra`).
fn estimate_burst_concat_bytes_inner(
    burst: &[AdmittedCdcBatch],
    extra: Option<&AdmittedCdcBatch>,
) -> usize {
    let mut per_table: HashMap<TableId, (usize, usize, usize, usize)> = HashMap::new();
    let iter = burst.iter().chain(extra);
    for frame in iter {
        for e in &frame.batch.entries {
            if let CdcEntry::ZSetDelta {
                table_id, delta, ..
            } = e
                && !delta.is_empty()
            {
                let entry = per_table.entry(*table_id).or_insert((0, 0, 0, 0));
                entry.0 += 1;
                entry.1 = entry.1.saturating_add(exec_batch_memory_bytes(delta));
                entry.2 = entry.2.saturating_add(delta.num_rows());
                entry.3 = entry.3.max(delta.num_columns());
            }
        }
    }
    let mut peak = 0usize;
    for (_, (count, in_bytes, total_rows, num_cols)) in per_table {
        if count > 1 {
            // `concat_batches` + `compact_owned_byte_view_record_batch` + `Vec<i64>` weights +
            // Arrow alignment/struct padding.
            let table_peak = in_bytes
                .saturating_add(total_rows.saturating_mul(size_of::<i64>()))
                .saturating_add(num_cols.saturating_mul(512))
                .max(64);
            peak = peak.max(table_peak);
        }
    }
    peak
}

pub(crate) fn estimate_burst_concat_bytes(burst: &[AdmittedCdcBatch]) -> usize {
    estimate_burst_concat_bytes_inner(burst, None)
}

fn estimate_burst_concat_bytes_with(burst: &[AdmittedCdcBatch], extra: &AdmittedCdcBatch) -> usize {
    estimate_burst_concat_bytes_inner(burst, Some(extra))
}

/// Move all `ZSetDelta` entries out of `burst` (zero cloning) and assemble per-table `ExecBatch`es
/// covered by one unified `MemoryReservation`, using the pre-admitted `concat_res` whenever a
/// table spans multiple frames.
pub(crate) fn build_burst_table_deltas(
    burst: Vec<AdmittedCdcBatch>,
    concat_res: Option<MemoryReservation>,
    memory: &Arc<MemoryManager>,
) -> Result<(HashMap<TableId, ExecBatch>, MemoryReservation)> {
    let mut burst_res =
        memory.reserve_with_kind("async_view_burst", ReservationKind::ViewCdc, None);
    let mut per_table: HashMap<TableId, Vec<ExecBatch>> = HashMap::new();
    for mut frame in burst {
        burst_res.absorb(&mut frame.reservation);
        for entry in frame.batch.entries {
            if let CdcEntry::ZSetDelta {
                table_id, delta, ..
            } = entry
                && !delta.is_empty()
            {
                per_table.entry(table_id).or_default().push(delta);
            }
        }
    }

    let mut concat_res = concat_res.unwrap_or_else(|| {
        memory.reserve_with_kind("async_view_concat", ReservationKind::ViewCdc, None)
    });

    let mut out = HashMap::with_capacity(per_table.len());
    for (tid, mut batches) in per_table {
        if batches.is_empty() {
            continue;
        }
        if batches.len() == 1 {
            out.insert(tid, batches.pop().unwrap());
            continue;
        }
        let schema = batches[0].schema();
        let in_bytes: usize = batches.iter().map(exec_batch_memory_bytes).sum();
        let total_rows: usize = batches.iter().map(ExecBatch::num_rows).sum();
        let needed = in_bytes
            .saturating_add(total_rows.saturating_mul(size_of::<i64>()))
            .saturating_add(batches[0].num_columns().saturating_mul(512))
            .max(64);
        if concat_res.reserved() < needed {
            concat_res.try_grow(needed - concat_res.reserved())?;
        }
        let mut rbs = Vec::with_capacity(batches.len());
        let mut weights = Vec::with_capacity(total_rows);
        for b in batches {
            let n = b.num_rows();
            if let Some(ws) = b.weights_slice() {
                weights.extend_from_slice(ws);
            } else {
                weights.resize(weights.len() + n, 1);
            }
            rbs.push(b.batch);
        }
        let rb = if schema.fields().is_empty() {
            zero_col_record_batch(schema, weights.len())?
        } else {
            let c = arrow_select::concat::concat_batches(&schema, &rbs)?;
            compact_owned_byte_view_record_batch(c)?
        };
        drop(rbs);
        let combined = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
        let combined_bytes = exec_batch_memory_bytes(&combined);
        // Move `in_bytes` from `burst_res` into `concat_res`, then move `combined_bytes` back into
        // `burst_res` (zero global counter churn, preserving reusable headroom in `concat_res` for
        // any remaining tables in this burst).
        burst_res.transfer_to(&mut concat_res, in_bytes);
        if concat_res.reserved() < combined_bytes {
            concat_res.try_grow(combined_bytes - concat_res.reserved())?;
        }
        concat_res.transfer_to(&mut burst_res, combined_bytes);
        out.insert(tid, combined);
    }
    drop(concat_res);
    // Ensure `burst_res` reflects the exact retained bytes of `out`.
    let retained_bytes: usize = out.values().map(exec_batch_memory_bytes).sum();
    if burst_res.reserved() > retained_bytes {
        burst_res.shrink(burst_res.reserved() - retained_bytes);
    }
    Ok((out, burst_res))
}

// ============================================================================
// Topological ViewRegistry & Group Commit Coordinator
// ============================================================================

/// Pre-reserved Tier-1 optimistic view updates held across WAL group-commit `fdatasync` and
/// installed infallibly at Stage 3.
pub(crate) struct PreparedGroupCommitViews {
    reserved: Vec<ReservedLinearDelta>,
    /// One retirement slot per reservation, allocated pre-WAL.
    retired: RetiredViewResources,
}

impl PreparedGroupCommitViews {
    fn new(reserved: Vec<ReservedLinearDelta>) -> Self {
        let retired = RetiredViewResources::with_capacity(reserved.len());
        Self { reserved, retired }
    }

    pub(crate) fn apply(self, commit_ts: u64, txn_id: TxnId) -> RetiredViewResources {
        let Self {
            reserved,
            mut retired,
        } = self;
        for r in reserved {
            r.apply(commit_ts, txn_id, &mut retired);
        }
        retired
    }
}

#[derive(Default)]
struct ViewRegistryInner {
    views: HashMap<String, Arc<MaterializedView>>,
    views_by_id: HashMap<ViewId, Arc<MaterializedView>>,
    /// Topological ordering of all registered views (upstream views before downstream views).
    topo_order: Vec<ViewId>,
    /// The place of each view in `topo_order`.
    positions: HashMap<ViewId, usize>,
    /// The `Sync` views that read a view directly.
    sync_readers: HashMap<ViewId, Vec<ViewId>>,
    /// The `Sync` views that read a table directly. In an `Arc`, so that a commit can go through
    /// its rows without the lock.
    table_readers: HashMap<TableId, Arc<TableReaders>>,
}

impl ViewRegistryInner {
    fn check_no_dependents(&self, name: &str, target_id: ViewId) -> Result<()> {
        let mut dependents: Vec<String> = self
            .views_by_id
            .values()
            .filter(|v| v.view_id() != target_id && v.source_view_ids().contains(&target_id))
            .map(|v| v.name().to_string())
            .collect();
        if !dependents.is_empty() {
            dependents.sort_unstable();
            return Err(Error::SqlExec(format!(
                "cannot drop materialized view '{name}': referenced by dependent view(s): {}",
                dependents.join(", ")
            )));
        }
        Ok(())
    }

    fn insert(&mut self, view: Arc<MaterializedView>) {
        if view.refresh_mode() == ViewRefreshMode::Sync {
            for (table, keys) in view.source_table_ids.iter().zip(&view.scan_keys) {
                let readers = self.table_readers.entry(*table).or_default();
                Arc::make_mut(readers).add(view.view_id(), keys.as_deref());
            }
            for upstream in view.source_view_ids() {
                let readers = self.sync_readers.entry(*upstream).or_default();
                readers.push(view.view_id());
            }
        }
        self.views
            .insert(view.name().to_string(), Arc::clone(&view));
        self.views_by_id.insert(view.view_id(), view);
        self.rebuild_topo_order();
    }

    fn remove(&mut self, name: &str) -> Option<Arc<MaterializedView>> {
        let view = self.views.remove(name)?;
        let id = view.view_id();
        self.views_by_id.remove(&id);
        for table in view.source_table_ids() {
            if let Some(readers) = self.table_readers.get_mut(table) {
                Arc::make_mut(readers).remove(id);
                if readers.is_empty() {
                    self.table_readers.remove(table);
                }
            }
        }
        for upstream in view.source_view_ids() {
            if let Some(readers) = self.sync_readers.get_mut(upstream) {
                readers.retain(|v| *v != id);
                if readers.is_empty() {
                    self.sync_readers.remove(upstream);
                }
            }
        }
        self.rebuild_topo_order();
        Some(view)
    }

    /// The view if it is `Sync`, was not evicted and is not being dropped.
    fn maintained(&self, id: ViewId) -> Option<&Arc<MaterializedView>> {
        self.views_by_id.get(&id).filter(|v| {
            v.refresh_mode() == ViewRefreshMode::Sync
                && !v.dropping.load(Ordering::Acquire)
                && !v.is_gone()
        })
    }

    fn rebuild_topo_order(&mut self) {
        let mut in_deg: HashMap<ViewId, usize> = HashMap::with_capacity(self.views_by_id.len());
        let mut dependents: HashMap<ViewId, Vec<ViewId>> = HashMap::new();
        for (&vid, v) in &self.views_by_id {
            in_deg.entry(vid).or_insert(0);
            for &dep in v.source_view_ids() {
                if self.views_by_id.contains_key(&dep) {
                    *in_deg.entry(vid).or_insert(0) += 1;
                    dependents.entry(dep).or_default().push(vid);
                }
            }
        }
        let mut ready: Vec<ViewId> = in_deg
            .iter()
            .filter_map(|(&vid, &deg)| (deg == 0).then_some(vid))
            .collect();
        ready.sort_unstable();
        let mut queue = VecDeque::from(ready);
        let mut order = Vec::with_capacity(self.views_by_id.len());
        while let Some(u) = queue.pop_front() {
            order.push(u);
            if let Some(mut nexts) = dependents.remove(&u) {
                nexts.sort_unstable();
                for v in nexts {
                    let deg = in_deg.get_mut(&v).unwrap();
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push_back(v);
                    }
                }
            }
        }
        self.positions = order.iter().enumerate().map(|(i, &id)| (id, i)).collect();
        self.topo_order = order;
    }

    fn has_sync_dependents(&self, view_id: ViewId) -> bool {
        self.sync_readers.get(&view_id).is_some_and(|readers| {
            (readers.iter()).any(|id| self.views_by_id.get(id).is_some_and(|v| !v.is_gone()))
        })
    }

    fn has_sync_reader(&self, table: TableId) -> bool {
        self.table_readers.get(&table).is_some_and(|readers| {
            (readers.all().iter()).any(|id| self.views_by_id.get(id).is_some_and(|v| !v.is_gone()))
        })
    }
}

/// Thread-safe registry of live spine-backed materialized views maintained by a [`crate::Database`].
#[derive(Default)]
pub struct ViewRegistry {
    inner: RwLock<ViewRegistryInner>,
    /// The registrations that [`MaterializedView::revoke`] ended, for statements that were
    /// prepared before. They are never used again, so this only grows, by a few bytes each.
    revoked: RwLock<HashSet<u64>>,
    async_gate: Arc<AsyncStepGate>,
    usage_clock: Arc<UsageClock>,
    #[cfg(test)]
    test_after_fallback_locks_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The views that the last commit read changes of tables for.
    #[cfg(test)]
    test_reading: Mutex<Vec<ViewId>>,
}

impl ViewRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn async_gate(&self) -> &Arc<AsyncStepGate> {
        &self.async_gate
    }

    pub(crate) fn usage_clock(&self) -> &Arc<UsageClock> {
        &self.usage_clock
    }

    fn has_async_views(&self) -> bool {
        let guard = self.inner.read().unwrap();
        guard
            .views_by_id
            .values()
            .any(|v| v.refresh_mode() == ViewRefreshMode::Async)
    }

    /// Register `view`. Rejects a duplicate name or a duplicate [`ViewId`] before mutating
    /// either map, so a failed registration leaves the registry unchanged (F-034). Also rejects
    /// a view over an upstream view that [`Self::begin_drop`] has committed to dropping.
    pub fn register(&self, view: Arc<MaterializedView>) -> Result<()> {
        self.register_with(view, || Ok(()))
    }

    /// [`Self::register`], with `publish` run once every check has passed and before the view
    /// becomes visible. Registration cannot fail after `publish` returns `Ok`, so a catalog
    /// record it queues and the live registration always agree.
    pub(crate) fn register_with<T>(
        &self,
        view: Arc<MaterializedView>,
        publish: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let mut guard = self.inner.write().unwrap();
        if view.dropping.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        for upstream in view.source_view_ids() {
            if let Some(u) = guard.views_by_id.get(upstream)
                && u.dropping.load(Ordering::Acquire)
            {
                return Err(Error::SqlPlan(format!(
                    "stale upstream materialized view: '{}' is being dropped",
                    u.name()
                )));
            }
        }
        for upstream in view.source_view_ids() {
            if let Some(u) = guard.views_by_id.get(upstream) {
                u.check_readable()?;
            }
        }
        if guard.views.contains_key(view.name()) {
            return Err(Error::InvalidSchema(format!(
                "materialized view '{}' already exists",
                view.name()
            )));
        }
        if let Some(existing) = guard.views_by_id.get(&view.view_id()) {
            return Err(Error::InvalidSchema(format!(
                "materialized view id {} is already registered to '{}'",
                view.view_id().0,
                existing.name()
            )));
        }
        let published = publish()?;
        view.usage.touch();
        guard.insert(view);
        Ok(published)
    }

    pub fn get_view(&self, name: &str) -> Option<Arc<MaterializedView>> {
        self.inner.read().unwrap().views.get(name).cloned()
    }

    /// Commit to dropping view `name` before the caller takes `commit_ddl_gate`: refuse if a
    /// view depends on it, otherwise cancel it. From here on [`Self::register`] refuses
    /// dependents, so the drop cannot fail any more, and commits skip the cancelled view
    /// instead of waiting for, or failing on, its in-flight step. `Ok(None)` if no such view.
    ///
    /// `publish` queues the catalog record of the drop. It runs before the cancellation, which
    /// cannot be undone: if it fails, the view stays maintained.
    #[expect(
        clippy::readonly_write_lock,
        reason = "only one caller at a time may find the view not dropping and log its drop"
    )]
    pub(crate) fn begin_drop<T>(
        &self,
        name: &str,
        publish: impl FnOnce(&Arc<MaterializedView>) -> Result<T>,
    ) -> Result<Option<(Arc<MaterializedView>, T)>> {
        let guard = self.inner.write().unwrap();
        let Some(target) = guard.views.get(name) else {
            return Ok(None);
        };
        if target.dropping.load(Ordering::Acquire) {
            return Ok(None);
        }
        guard.check_no_dependents(name, target.view_id())?;
        let published = publish(target)?;
        target.dropping.store(true, Ordering::Release);
        target.cancel();
        Ok(Some((Arc::clone(target), published)))
    }

    /// [`Self::begin_drop`] for `view`, if no user uses it and it is past its TTL. `Ok(None)`
    /// if it stays. The decision and the start of the drop are one step under the registry
    /// write lock, so an operation either started before and keeps the view, or finds it gone.
    pub(crate) fn begin_expiry<T>(
        &self,
        view: &Arc<MaterializedView>,
        unreferenced: impl FnOnce() -> bool,
        publish: impl FnOnce(&Arc<MaterializedView>) -> Result<T>,
    ) -> Result<Option<(Arc<MaterializedView>, T)>> {
        // Changes nothing here, but keeps out users who look the view up again.
        #[allow(clippy::readonly_write_lock)]
        let guard = self.inner.write().unwrap();
        if guard
            .views
            .get(view.name())
            .is_none_or(|v| !Arc::ptr_eq(v, view))
            || view.dropping.load(Ordering::Acquire)
            || guard
                .check_no_dependents(view.name(), view.view_id())
                .is_err()
            || !unreferenced()
            || !view.usage.close_if_expired()
        {
            return Ok(None);
        }
        match publish(view) {
            Ok(published) => {
                view.dropping.store(true, Ordering::Release);
                view.cancel();
                Ok(Some((Arc::clone(view), published)))
            }
            Err(err) => {
                view.usage.reopen();
                Err(err)
            }
        }
    }

    /// Whether `view` is dropped or about to be. Waits for a drop that is being decided.
    pub(crate) fn is_being_dropped(&self, view: &MaterializedView) -> bool {
        let _guard = self.inner.read().unwrap();
        view.dropping.load(Ordering::Acquire)
    }

    pub fn get_view_by_id(&self, id: ViewId) -> Option<Arc<MaterializedView>> {
        self.inner.read().unwrap().views_by_id.get(&id).cloned()
    }

    /// Make `view` unreadable, see [`MaterializedView::revoke`].
    pub(crate) fn revoke(&self, view: &MaterializedView) {
        self.revoked.write().unwrap().insert(view.registration_id());
        view.revoke();
    }

    /// Whether this registration ended or ends because a right was revoked.
    pub(crate) fn was_revoked(&self, registration_id: u64) -> bool {
        self.revoked.read().unwrap().contains(&registration_id)
    }

    /// Whether `view` itself, not a later view of the same name, is registered and not being
    /// dropped.
    pub(crate) fn is_registered(&self, view: &Arc<MaterializedView>) -> bool {
        self.get_view_by_id(view.view_id())
            .is_some_and(|v| Arc::ptr_eq(&v, view))
            && !view.dropping.load(Ordering::Acquire)
    }

    /// In-memory `Sync` views that gave up their contents.
    pub(crate) fn gone_sync_views(&self) -> Vec<ViewId> {
        let guard = self.inner.read().unwrap();
        guard
            .views_by_id
            .values()
            .filter(|v| v.is_gone() && v.refresh_mode() == ViewRefreshMode::Sync)
            .map(|v| v.view_id())
            .collect()
    }

    /// Applying commit `ts` panicked, so any of the `Sync` views may not have handed off its
    /// output. Called before the commit counts as published.
    pub(crate) fn mark_output_gap(&self, ts: u64) {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        for view in guard.views_by_id.values() {
            if view.refresh_mode() == ViewRefreshMode::Sync
                && let Some(epoch) = view.epoch()
            {
                epoch.mark_missing(ts);
            }
        }
    }

    /// Durable `Sync` views that read `id` directly and are not being dropped.
    pub(crate) fn sync_children(&self, id: ViewId) -> Vec<Arc<MaterializedView>> {
        let guard = self.inner.read().unwrap();
        guard
            .views_by_id
            .values()
            .filter(|v| {
                v.refresh_mode() == ViewRefreshMode::Sync
                    && v.source_view_ids().contains(&id)
                    && !v.is_in_memory()
                    && !v.dropping.load(Ordering::Acquire)
            })
            .cloned()
            .collect()
    }

    /// The durable `Sync` views among `wanted` and all durable `Sync` views downstream of them,
    /// in order. In-memory views have nothing to save, and an evicted one cannot be captured.
    pub(crate) fn sync_closure(&self, wanted: &HashSet<ViewId>) -> Vec<Arc<MaterializedView>> {
        let mut reached = wanted.clone();
        self.views_in_order()
            .into_iter()
            .filter(|v| {
                let hit = v.refresh_mode() == ViewRefreshMode::Sync
                    && !v.is_in_memory()
                    && (reached.contains(&v.view_id())
                        || v.source_view_ids().iter().any(|u| reached.contains(u)));
                if hit {
                    reached.insert(v.view_id());
                }
                hit
            })
            .collect()
    }

    /// Every registered view, upstream before downstream.
    pub(crate) fn views_in_order(&self) -> Vec<Arc<MaterializedView>> {
        let guard = self.inner.read().unwrap();
        guard
            .topo_order
            .iter()
            .map(|id| Arc::clone(&guard.views_by_id[id]))
            .collect()
    }

    pub fn list_views(&self) -> Vec<String> {
        let mut names: Vec<String> = self.inner.read().unwrap().views.keys().cloned().collect();
        names.sort_unstable();
        names
    }

    /// Remove a view by name if no other view depends on it.
    ///
    /// Returns `Ok(None)` if not found, `Err(Error::SqlExec)` if dependent views exist, or
    /// `Ok(Some(view))` so the caller can stop any async worker & clean up CDC outside locks.
    pub fn drop_view(&self, name: &str) -> Result<Option<Arc<MaterializedView>>> {
        self.remove_registration(name, None)
    }

    pub(crate) fn finish_drop(
        &self,
        expected: &Arc<MaterializedView>,
    ) -> Result<Option<Arc<MaterializedView>>> {
        self.remove_registration(expected.name(), Some(expected))
    }

    fn remove_registration(
        &self,
        name: &str,
        expected: Option<&Arc<MaterializedView>>,
    ) -> Result<Option<Arc<MaterializedView>>> {
        let mut guard = self.inner.write().unwrap();
        let Some(target) = guard.views.get(name) else {
            return Ok(None);
        };
        if expected.is_some_and(|view| !Arc::ptr_eq(view, target)) {
            return Ok(None);
        }
        let target_id = target.view_id();
        guard.check_no_dependents(name, target_id)?;
        Ok(guard.remove(name))
    }

    pub fn has_views_for_table(&self, table_id: TableId) -> bool {
        self.inner
            .read()
            .unwrap()
            .views_by_id
            .values()
            .any(|v| v.source_table_ids().contains(&table_id))
    }

    pub fn has_views_for_any<'a>(&self, table_ids: impl IntoIterator<Item = &'a TableId>) -> bool {
        let tables: Vec<TableId> = table_ids.into_iter().copied().collect();
        if tables.is_empty() {
            return false;
        }
        self.inner
            .read()
            .unwrap()
            .views_by_id
            .values()
            .any(|v| v.source_table_ids().iter().any(|t| tables.contains(t)))
    }

    pub fn has_sync_views_for(&self, table_id: TableId) -> bool {
        self.inner.read().unwrap().has_sync_reader(table_id)
    }

    pub fn has_sync_views_for_any<'a>(
        &self,
        table_ids: impl IntoIterator<Item = &'a TableId>,
    ) -> bool {
        let guard = self.inner.read().unwrap();
        table_ids.into_iter().any(|t| guard.has_sync_reader(*t))
    }

    /// Compute the sorted, deduplicated transitive base `TableId` set for a registered view.
    pub fn transitive_source_table_ids(&self, view_id: ViewId) -> Vec<TableId> {
        let guard = self.inner.read().unwrap();
        let mut tables = Vec::new();
        let mut visited = HashSet::new();
        let mut stack = vec![view_id];
        while let Some(vid) = stack.pop() {
            if !visited.insert(vid) {
                continue;
            }
            if let Some(v) = guard.views_by_id.get(&vid) {
                tables.extend_from_slice(v.source_table_ids());
                stack.extend_from_slice(v.source_view_ids());
            }
        }
        tables.sort_unstable();
        tables.dedup();
        tables
    }

    /// Compute the sorted, deduplicated transitive base `TableId` set for a view specification
    /// before it is registered in the registry.
    pub fn transitive_source_table_ids_for_spec(
        &self,
        direct_tables: &[TableId],
        direct_views: &[ViewId],
    ) -> Vec<TableId> {
        let guard = self.inner.read().unwrap();
        let mut tables = direct_tables.to_vec();
        let mut visited = HashSet::new();
        let mut stack = direct_views.to_vec();
        while let Some(vid) = stack.pop() {
            if !visited.insert(vid) {
                continue;
            }
            if let Some(v) = guard.views_by_id.get(&vid) {
                tables.extend_from_slice(v.source_table_ids());
                stack.extend_from_slice(v.source_view_ids());
            }
        }
        tables.sort_unstable();
        tables.dedup();
        tables
    }

    pub fn has_any_views(&self) -> bool {
        !self.inner.read().unwrap().views.is_empty()
    }

    /// Stop and join all background `AsyncViewWorker` threads and close all view CDC hubs
    /// (called from `Database::drop`).
    pub(crate) fn stop_all_async_workers(&self, cdc: &CdcLog) {
        let all_views: Vec<Arc<MaterializedView>> = self
            .inner
            .read()
            .unwrap()
            .views_by_id
            .values()
            .cloned()
            .collect();
        for v in &all_views {
            v.mark_dropped_and_close_cdc();
            v.cancel();
        }
        for v in &all_views {
            v.stop_and_join_async_worker(cdc);
        }
    }

    /// Best-effort pre-wake of idle UDF workers for synchronous views subscribed to `tables`,
    /// invoked early in commit preparation so worker wakeup overlaps delta consolidation and WAL
    /// encoding (NU-5, N8a.2).
    pub(crate) fn pre_wake_sync_views(&self, tables: impl IntoIterator<Item = TableId>) {
        let mut table_buf = [TableId(0); 8];
        let mut table_len = 0usize;
        let mut table_vec = Vec::new();
        for tid in tables {
            if table_len < table_buf.len() {
                table_buf[table_len] = tid;
                table_len += 1;
            } else {
                if table_vec.is_empty() {
                    table_vec.extend_from_slice(&table_buf);
                }
                table_vec.push(tid);
            }
        }
        let table_slice: &[TableId] = if table_vec.is_empty() {
            &table_buf[..table_len]
        } else {
            &table_vec
        };
        if table_slice.is_empty() {
            return;
        }
        let views: Vec<Arc<MaterializedView>> = {
            let guard = self.inner.read().unwrap();
            if !table_slice
                .iter()
                .any(|tid| guard.table_readers.contains_key(tid))
            {
                return;
            }
            guard
                .views_by_id
                .values()
                .filter(|v| {
                    v.refresh_mode() == ViewRefreshMode::Sync
                        && !v.live_functions.is_empty()
                        && !v.is_gone()
                        && !v.is_cancelled()
                        && v.source_table_ids
                            .iter()
                            .any(|tid| table_slice.contains(tid))
                })
                .cloned()
                .collect()
        };
        for view in &views {
            view.pre_wake_functions();
        }
    }

    /// Attempt Tier-1 lock-free optimistic group-commit preparation for all affected `Sync` views.
    ///
    /// Returns `Ok(Some(prepared))` when every affected `Sync` view is a non-cascading
    /// `OptimisticLinear` view with admitted L0 headroom, or `Ok(None)` to fall back cleanly to
    /// Tier-2 [`Self::commit_deltas_with_publish`].
    pub(crate) fn prepare_for_group_commit(
        &self,
        deltas: &HashMap<TableId, ExecBatch>,
        steps: &mut CommitSteps,
    ) -> Result<Option<PreparedGroupCommitViews>> {
        if deltas.is_empty() {
            return Ok(Some(PreparedGroupCommitViews::new(Vec::new())));
        }
        let reached = self.reading_rows_of(deltas)?;
        let affected: Vec<Arc<MaterializedView>> = {
            let guard = self.inner.read().unwrap();
            let mut list = Vec::new();
            for &vid in &reached {
                let Some(view) = guard.maintained(vid) else {
                    continue;
                };
                if view.is_cancelled() {
                    if view.dropping.load(Ordering::Acquire) {
                        continue;
                    }
                    return Err(Error::Cancelled);
                }
                if view.commit_mode() != CircuitCommitMode::OptimisticLinear
                    || guard.has_sync_dependents(vid)
                {
                    return Ok(None);
                }
                list.push(Arc::clone(view));
            }
            list
        };
        if affected.is_empty() {
            return Ok(Some(PreparedGroupCommitViews::new(Vec::new())));
        }
        // Canonical `ViewId` order avoids any lock-order cycle across concurrent group commits.
        let mut sorted = affected;
        sorted.sort_unstable_by_key(|v| v.view_id());

        // `sorted[0]` was already pre-woken before delta consolidation; wake remaining views.
        for view in sorted.iter().skip(1) {
            view.pre_wake_functions();
        }

        let mut reserved = Vec::with_capacity(sorted.len());
        for (idx, view) in sorted.iter().enumerate() {
            let last_user_in_commit = !sorted[idx + 1..]
                .iter()
                .any(|other| view.shares_live_function(other));
            let last_use = view.single_call_hint(deltas, last_user_in_commit);
            let mut timer = steps.timer(view.view_id(), view.step_limit.as_ref());
            let allow_retry = !steps.has_udf_retried(view.view_id());
            let retried = Arc::new(AtomicBool::new(false));
            let outcome = view.try_reserve_optimistic(
                deltas,
                &mut timer,
                last_use,
                allow_retry,
                Arc::clone(&retried),
            );
            if retried.load(Ordering::Acquire) {
                steps.mark_udf_retried(view.view_id());
            }
            steps.keep(view.view_id(), &timer);
            match outcome {
                Ok(OptimisticReserveOutcome::Empty) => {}
                Ok(OptimisticReserveOutcome::Reserved(r)) => reserved.push(r),
                Ok(OptimisticReserveOutcome::NeedsExactFallback) => {
                    // Drop all partial reservations cleanly before returning `Ok(None)`.
                    drop(reserved);
                    return Ok(None);
                }
                // Only the exact path gives up a view. Preserve non-OOM failures so the exact
                // fallback evicts directly without re-running the failing UDF call.
                Err(err) if view.is_in_memory() && evicts(&err) => {
                    if !matches!(err, Error::MemoryLimitExceeded { .. }) {
                        steps.record_optimistic_eviction(view.view_id(), err);
                    }
                    drop(reserved);
                    return Ok(None);
                }
                // `begin_drop` stopped it. The drop can no longer fail, so this commit skips it.
                Err(Error::Cancelled) if view.dropping.load(Ordering::Acquire) => {}
                Err(Error::Panicked(text)) => return Err(panicked_in(view.name(), &text)),
                Err(err) => return Err(err),
            }
        }
        for view in &sorted {
            steps
                .timer(view.view_id(), view.step_limit.as_ref())
                .note_in(&view.control);
        }
        Ok(Some(PreparedGroupCommitViews::new(reserved)))
    }

    /// Tier-2 exact topological preparation & Stage-3 infallible publication across all affected
    /// `Sync` views (including cascading `Sync -> Sync` views).
    ///
    /// The registry lock is held only to collect the topological closure of views the deltas can
    /// reach. The commit then holds those views' fallback locks, taken in ascending `ViewId`
    /// order, across preparation, WAL sync and publication. Commits on disjoint views proceed in
    /// parallel and DDL never waits on the registry behind a WAL sync. Registration and DROP
    /// cannot change the set meanwhile: both take `commit_ddl_gate.write()`, which waits for
    /// this commit.
    pub(crate) fn commit_deltas_with_publish<T>(
        &self,
        db: &crate::Database,
        deltas: &HashMap<TableId, ExecBatch>,
        steps: &mut CommitSteps,
        stats: Option<&AtomicExecutionStats>,
        commit: impl FnOnce(Box<dyn FnOnce(u64, TxnId) -> RetiredViewResources + '_>) -> Result<T>,
    ) -> Result<T> {
        if deltas.is_empty() {
            return commit(Box::new(|_, _| RetiredViewResources::default()));
        }
        steps.begin_exact();
        let ordered_sync_views = self.affected_sync_views(deltas)?;
        for view in &ordered_sync_views {
            if !view.is_gone() {
                view.pre_wake_functions();
            }
        }
        let mut lock_order: Vec<&Arc<MaterializedView>> = ordered_sync_views.iter().collect();
        lock_order.sort_unstable_by_key(|v| v.view_id());
        let _fallback_guards: Vec<MutexGuard<'_, ()>> = lock_order
            .iter()
            .map(|v| {
                v.fallback_lock
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            })
            .collect();
        #[cfg(test)]
        {
            let hook = self.test_after_fallback_locks_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }

        let mut propagated_view_deltas: HashMap<ViewId, SpineSnapshot> = HashMap::new();
        let mut touched_view_ids: HashSet<ViewId> = HashSet::new();
        let mut prepared: Vec<PreparedView<'_>> = Vec::new();
        let mut evicted: HashMap<ViewId, Arc<EvictionInfo>> = HashMap::new();
        let mut immediate_evictions: Vec<Arc<EvictionInfo>> = Vec::new();
        let held_view_ids: HashSet<ViewId> =
            ordered_sync_views.iter().map(|v| v.view_id()).collect();
        let mut pause = None;
        let merge_budget = CommitMergeBudget::start();
        const MAX_FAIR_EVICTIONS_PER_VIEW: usize = 8;

        for (idx, view) in ordered_sync_views.iter().enumerate() {
            // Another commit (or fair-share eviction earlier in this commit) may have evicted it.
            if view.is_gone() {
                continue;
            }
            // This view would miss the changes of an upstream view that is given up. Only
            // in-memory views can read one.
            if let Some(cause) = view.source_view_ids().iter().find_map(|v| evicted.get(v)) {
                let info = Arc::new(EvictionInfo::new(&cause.cause, cause.reason.clone()));
                evicted.insert(view.view_id(), Arc::clone(&info));
                prepared.push(PreparedView::Eviction(view.prepare_eviction(info)));
                continue;
            }
            let hit_table = view
                .source_table_ids()
                .iter()
                .any(|tid| deltas.contains_key(tid));
            let hit_view = view
                .source_view_ids()
                .iter()
                .any(|vid| touched_view_ids.contains(vid));
            if !hit_table && !hit_view {
                continue;
            }
            if view.is_cancelled() {
                if view.dropping.load(Ordering::Acquire) {
                    continue;
                }
                return Err(Error::Cancelled);
            }
            let last_user_in_commit = !ordered_sync_views[idx + 1..]
                .iter()
                .any(|other| !other.is_gone() && view.shares_live_function(other));
            let last_use = view.single_call_hint(deltas, last_user_in_commit);
            // An in-memory view uses its own memory, which async workers do not have.
            let rows = (
                crate::db::ViewRows {
                    pin: Default::default(),
                    db,
                    graph: view.optimized_graph(),
                    snapshot: None,
                    recovering: false,
                },
                Default::default(),
            );
            let mut attempt = if view.is_in_memory() {
                if let Some(err) = steps.take_optimistic_eviction(view.view_id()) {
                    let info = Arc::new(EvictionInfo::new(view.name(), EvictionReason::of(&err)));
                    Ok(PreparedView::Eviction(view.prepare_eviction(info)))
                } else {
                    let mut fair_evictions = 0usize;
                    loop {
                        let mut timer = steps.timer(view.view_id(), view.step_limit.as_ref());
                        let mut allow_retry = !steps.has_udf_retried(view.view_id());
                        let res = view.prepare_in_memory_attempt(
                            deltas,
                            &propagated_view_deltas,
                            &mut timer,
                            last_use,
                            &mut allow_retry,
                            &rows,
                        );
                        if !allow_retry {
                            steps.mark_udf_retried(view.view_id());
                        }
                        timer.note_in(&view.control);
                        steps.keep(view.view_id(), &timer);
                        match res {
                            Ok(InMemoryPrepare::Ready(prep)) => break Ok(prep),
                            Ok(InMemoryPrepare::GlobalPoolFull { requested, limit }) => {
                                let evicted_other = fair_evictions < MAX_FAIR_EVICTIONS_PER_VIEW
                                    && self.evict_largest_other_user_view(
                                        view,
                                        requested,
                                        limit,
                                        &held_view_ids,
                                        &mut prepared,
                                        &mut touched_view_ids,
                                        &mut propagated_view_deltas,
                                        &mut evicted,
                                        &mut immediate_evictions,
                                    );
                                if evicted_other {
                                    fair_evictions += 1;
                                    continue;
                                }
                                let info = Arc::new(EvictionInfo::new(
                                    view.name(),
                                    EvictionReason::OutOfMemory { requested, limit },
                                ));
                                break Ok(PreparedView::Eviction(view.prepare_eviction(info)));
                            }
                            Err(err) => break Err(err),
                        }
                    }
                }
            } else {
                let allow_retry = !steps.has_udf_retried(view.view_id());
                let retried = Arc::new(AtomicBool::new(false));
                let res = view
                    .prepare_exact(
                        deltas,
                        &propagated_view_deltas,
                        &mut StepTimer::off(),
                        last_use,
                        allow_retry,
                        Some(Arc::clone(&retried)),
                        &rows,
                    )
                    .map(PreparedView::Step);
                if retried.load(Ordering::Acquire) {
                    steps.mark_udf_retried(view.view_id());
                }
                res
            };
            if matches!(attempt, Err(Error::MemoryLimitExceeded { .. }))
                && !view.is_in_memory()
                && pause.is_none()
                && self.has_async_views()
            {
                // Preparation is private and published nothing, so it can run again. Workers
                // stay out until every view of this commit is prepared.
                pause = Some(self.async_gate.pause(ASYNC_PAUSE_TIMEOUT));
                let allow_retry = !steps.has_udf_retried(view.view_id());
                let retried = Arc::new(AtomicBool::new(false));
                attempt = view
                    .prepare_exact(
                        deltas,
                        &propagated_view_deltas,
                        &mut StepTimer::off(),
                        last_use,
                        allow_retry,
                        Some(Arc::clone(&retried)),
                        &rows,
                    )
                    .map(PreparedView::Step);
                if retried.load(Ordering::Acquire) {
                    steps.mark_udf_retried(view.view_id());
                }
            }
            let prep = match attempt {
                Ok(prep) => prep,
                // `begin_drop` cancelled the view mid-step. The drop can no longer fail and no
                // view depends on it, so this commit simply skips it.
                Err(Error::Cancelled) if view.dropping.load(Ordering::Acquire) => continue,
                Err(Error::Panicked(text)) => return Err(panicked_in(view.name(), &text)),
                Err(err) => return Err(err),
            };
            match &prep {
                PreparedView::Step(step) => {
                    if step.step.refill_early() {
                        steps.refills.push(view.clone());
                    }
                    if !step.out_delta().is_physically_empty() {
                        touched_view_ids.insert(view.view_id());
                        propagated_view_deltas.insert(view.view_id(), step.out_delta().clone());
                    }
                }
                PreparedView::Eviction(e) => {
                    evicted.insert(view.view_id(), Arc::clone(&e.info));
                }
            }
            prepared.push(prep);
        }
        drop(merge_budget);
        drop(pause);

        let compactions: u64 = prepared
            .iter()
            .map(|p| match p {
                PreparedView::Step(p) => p.step.added_compactions(),
                PreparedView::Eviction(_) => 0,
            })
            .fold(0u64, u64::saturating_add);
        // Retirement storage for every prepared view is allocated here, before WAL.
        let mut retired = RetiredViewResources::with_capacity(prepared.len());
        retired.evictions = immediate_evictions;
        commit(Box::new(move |commit_ts, txn_id| {
            for info in &retired.evictions {
                info.at_commit_ts.store(commit_ts, Ordering::Release);
            }
            for p in prepared {
                match p {
                    PreparedView::Step(p) => p.apply(commit_ts, txn_id, &mut retired),
                    PreparedView::Eviction(p) => p.apply(commit_ts, &mut retired),
                }
            }
            if let Some(st) = stats {
                st.add_spine_compactions(compactions);
            }
            retired
        }))
    }

    /// Fair-share eviction on `GlobalViewPool` exhaustion (FI-35): if another user's view pool
    /// currently consumes strictly more memory than `failing`'s user pool, evict the largest live
    /// in-memory view from the largest user pool immediately so its spines return to
    /// `GlobalViewPool` before `failing` retries.
    ///
    /// Lock-order safe: views outside `held_view_ids` are acquired exclusively via non-blocking
    /// `try_lock()` on `fallback_lock` after dropping `ViewRegistry::inner`, so concurrent commits
    /// can never cycle.
    #[allow(clippy::too_many_arguments)]
    fn evict_largest_other_user_view(
        &self,
        failing: &Arc<MaterializedView>,
        requested: usize,
        limit: usize,
        held_view_ids: &HashSet<ViewId>,
        prepared: &mut Vec<PreparedView<'_>>,
        touched_view_ids: &mut HashSet<ViewId>,
        propagated_view_deltas: &mut HashMap<ViewId, SpineSnapshot>,
        evicted: &mut HashMap<ViewId, Arc<EvictionInfo>>,
        immediate_evictions: &mut Vec<Arc<EvictionInfo>>,
    ) -> bool {
        let Some(failing_pool) = failing.memory.user_pool() else {
            return false;
        };
        let failing_pool_ptr = Arc::as_ptr(failing_pool);
        let failing_pool_used = failing_pool.used_bytes();

        // Snapshot candidate victims and their transitive live `Sync` dependents under a brief
        // registry read lock, ordered by largest user pool then largest view.
        let candidates: Vec<(Arc<MaterializedView>, Vec<Arc<MaterializedView>>)> = {
            let guard = self.inner.read().unwrap();
            let mut scored: Vec<(usize, usize, Arc<MaterializedView>)> = guard
                .views_by_id
                .values()
                .filter(|v| {
                    v.is_in_memory()
                        && !v.is_gone()
                        && !v.dropping.load(Ordering::Acquire)
                        && v.view_id() != failing.view_id()
                })
                .filter_map(|v| {
                    let pool = v.memory.user_pool()?;
                    if Arc::as_ptr(pool) == failing_pool_ptr {
                        return None;
                    }
                    let pool_used = pool.used_bytes();
                    let view_used = v.memory.used_bytes();
                    (pool_used > failing_pool_used && view_used > 0)
                        .then(|| (pool_used, view_used, Arc::clone(v)))
                })
                .collect();
            scored.sort_unstable_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| a.2.view_id().cmp(&b.2.view_id()))
            });
            scored
                .into_iter()
                .map(|(_, _, victim)| {
                    let mut deps = Vec::new();
                    let mut seen = HashSet::from([victim.view_id()]);
                    let mut stack: Vec<ViewId> = guard
                        .sync_readers
                        .get(&victim.view_id())
                        .into_iter()
                        .flatten()
                        .copied()
                        .collect();
                    while let Some(id) = stack.pop() {
                        if seen.insert(id)
                            && let Some(dep) = guard.views_by_id.get(&id)
                            && dep.is_in_memory()
                            && !dep.is_gone()
                            && !dep.dropping.load(Ordering::Acquire)
                        {
                            deps.push(Arc::clone(dep));
                            stack.extend(guard.sync_readers.get(&id).into_iter().flatten());
                        }
                    }
                    (victim, deps)
                })
                .collect()
        };

        for (victim, deps) in candidates {
            if victim.is_gone() || victim.dropping.load(Ordering::Acquire) {
                continue;
            }
            if victim
                .memory
                .user_pool()
                .is_none_or(|p| p.used_bytes() <= failing_pool.used_bytes())
            {
                continue;
            }
            if deps.iter().any(|d| d.view_id() == failing.view_id()) {
                continue;
            }
            let mut to_evict = Vec::with_capacity(1 + deps.len());
            to_evict.push(victim);
            to_evict.extend(deps);

            // Non-blocking try_lock on any view not already locked by this commit, in canonical
            // ViewId order.
            let mut to_lock: Vec<&Arc<MaterializedView>> = to_evict
                .iter()
                .filter(|v| !held_view_ids.contains(&v.view_id()))
                .collect();
            to_lock.sort_unstable_by_key(|v| v.view_id());
            let mut extra_guards = Vec::with_capacity(to_lock.len());
            let mut locked_all = true;
            for v in to_lock {
                match v.fallback_lock.try_lock() {
                    Ok(g) => extra_guards.push(g),
                    Err(std::sync::TryLockError::Poisoned(p)) => extra_guards.push(p.into_inner()),
                    Err(std::sync::TryLockError::WouldBlock) => {
                        locked_all = false;
                        break;
                    }
                }
            }
            if !locked_all {
                drop(extra_guards);
                continue;
            }

            let evict_ids: HashSet<ViewId> = to_evict.iter().map(|v| v.view_id()).collect();
            // Drop any steps already prepared in this commit for `victim` or its dependents so
            // their `ExactInProgress` markers and step workspaces are released before eviction.
            prepared.retain(|p| !evict_ids.contains(&p.view_id()));
            for &id in &evict_ids {
                touched_view_ids.remove(&id);
                propagated_view_deltas.remove(&id);
            }

            let mut info = EvictionInfo::new(
                to_evict[0].name(),
                EvictionReason::OutOfMemory { requested, limit },
            );
            *info.at_commit_ts.get_mut() = to_evict[0].applied_commit_ts();
            let info = Arc::new(info);
            let terminal = Arc::new(ViewTerminalError::evicted(Arc::clone(&info)));
            immediate_evictions.push(Arc::clone(&info));

            let mut freed_any = false;
            for v in &to_evict {
                evicted.insert(v.view_id(), Arc::clone(&info));
                if v.refresh_mode() == ViewRefreshMode::Async {
                    v.cancel();
                }
                let _flush = v.begin_flush();
                let released = {
                    let mut st = v.circuit.lock().unwrap();
                    if st.circuit.is_some() {
                        freed_any = true;
                        Some(v.release_locked(&mut st, &terminal))
                    } else {
                        None
                    }
                };
                drop(_flush);
                drop(released);
            }
            drop(extra_guards);
            if freed_any {
                return true;
            }
        }
        false
    }

    /// `Sync` views that `deltas` can reach directly or through other `Sync` views, in
    /// topological order, collected under a brief registry read lock.
    fn affected_sync_views(
        &self,
        deltas: &HashMap<TableId, ExecBatch>,
    ) -> Result<Vec<Arc<MaterializedView>>> {
        let mut next = self.reading_rows_of(deltas)?;
        let guard = self.inner.read().unwrap();
        let mut reached: HashSet<ViewId> = HashSet::new();
        let mut out = Vec::new();
        while let Some(id) = next.pop() {
            if let Some(view) = guard.maintained(id)
                && reached.insert(id)
            {
                out.push(Arc::clone(view));
                next.extend(guard.sync_readers.get(&id).into_iter().flatten());
            }
        }
        out.sort_unstable_by_key(|v| guard.positions[&v.view_id()]);
        Ok(out)
    }

    /// `Sync` views that read a table in `deltas`, in topological order. Leaves out those that
    /// discard every row there because of a condition `column = constant`.
    ///
    /// The rows are examined without the lock of the registry. The views cannot change meanwhile,
    /// see [`Self::commit_deltas_with_publish`].
    fn reading_rows_of(&self, deltas: &HashMap<TableId, ExecBatch>) -> Result<Vec<ViewId>> {
        let readers: Vec<(Arc<TableReaders>, &ExecBatch)> = {
            let guard = self.inner.read().unwrap();
            (deltas.iter())
                .filter_map(|(table, delta)| {
                    Some((Arc::clone(guard.table_readers.get(table)?), delta))
                })
                .collect()
        };
        let mut reached = HashSet::new();
        for (readers, delta) in &readers {
            readers.reached_by(&delta.batch, &mut reached)?;
        }
        let mut reached: Vec<ViewId> = reached.into_iter().collect();
        if reached.len() > 1 {
            let guard = self.inner.read().unwrap();
            reached.sort_unstable_by_key(|id| guard.positions.get(id).copied());
        }
        #[cfg(test)]
        self.test_reading.lock().unwrap().clone_from(&reached);
        Ok(reached)
    }

    #[cfg(test)]
    pub(crate) fn has_table_readers(&self) -> bool {
        let guard = self.inner.read().unwrap();
        !guard.table_readers.is_empty() || !guard.sync_readers.is_empty()
    }

    /// The names of the `Sync` views that had to read the changes of tables since the last call.
    #[cfg(test)]
    pub(crate) fn take_test_reading(&self) -> Vec<String> {
        let ids = std::mem::take(&mut *self.test_reading.lock().unwrap());
        let guard = self.inner.read().unwrap();
        let mut names: Vec<String> = ids
            .iter()
            .filter_map(|id| Some(guard.views_by_id.get(id)?.name().to_string()))
            .collect();
        names.sort_unstable();
        names
    }

    /// Install a one-shot hook that runs inside the next Tier-2 commit once it holds its views'
    /// fallback locks and before it prepares anything.
    #[cfg(test)]
    pub(crate) fn set_test_after_fallback_locks_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_after_fallback_locks_hook.lock().unwrap() = Some(hook);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_failures_survive_context_and_async_view_delivery() {
        use crate::error::{InvalidFunctionReason, UdfFailure, UdfUnavailableReason};
        for err in [
            Error::UdfFailed {
                function: "f".into(),
                reason: UdfFailure::Row(3),
            },
            Error::UdfFailed {
                function: "f".into(),
                reason: UdfFailure::Timeout,
            },
            Error::InvalidFunction {
                function: "f".into(),
                reason: InvalidFunctionReason::MissingExport,
            },
            Error::UdfUnavailable {
                reason: UdfUnavailableReason::Launch,
            },
            Error::Cancelled,
        ] {
            let expected = format!("{err:?}");
            let err = err.explained(|_| panic!("lost typed error"));
            assert_eq!(evicts(&err), !matches!(err, Error::Cancelled));
            let delivered = ViewTerminalError::from_error(&err).to_error("v");
            assert_eq!(format!("{delivered:?}"), expected);
        }
    }

    #[test]
    fn errors_of_queries_evict_and_errors_of_storage_do_not() {
        let text = || "x".to_string();
        let io = || std::io::Error::other("x");
        for err in [
            Error::SqlExec(text()),
            Error::Unsupported(text()),
            Error::Arrow(arrow_schema::ArrowError::ComputeError(text())),
            Error::DuplicateRecursiveKey {
                cte: text(),
                round: 1,
            },
            Error::MemoryLimitExceeded {
                requested: 2,
                limit: 1,
                scope: MemoryLimitScope::View,
            },
        ] {
            assert!(evicts(&err), "{err:?}");
        }
        for err in [
            Error::Io(io()),
            Error::Arrow(arrow_schema::ArrowError::IoError(text(), io())),
            Error::SpillCorrupt {
                path: "x".into(),
                reason: text(),
            },
            Error::SpillLimitExceeded {
                requested: 1,
                active: 1,
                limit: 1,
            },
            Error::Cancelled,
        ] {
            assert!(!evicts(&err), "{err:?}");
        }
    }
}
