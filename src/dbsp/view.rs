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
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use arrow_array::Int64Array;
use arrow_schema::SchemaRef;

use crate::cdc::log::CdcLog;
use crate::cdc::{CdcBatch, CdcEntry, CdcReader};
use crate::dbsp::circuit::{
    CircuitCommitMode, DbspCircuit, LinearCircuitEval, PreparedCircuitStep,
    RetiredCircuitResources, ViewSpineStats,
};
use crate::dbsp::ops::extract_row_values;
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::spill::spine::runs_key_weight_bound;
use crate::exec::spill::{
    ColumnarSpine, MemSpineRun, MemoryManager, MemoryPressure, MemoryReservation, ReservationKind,
    RetiredSpineResources, SpineRun, SpineRunList, SpineRuns, SpineSnapshot,
    exec_batch_memory_bytes,
};
use crate::page::meta::ViewRefreshMode;
use crate::sql::ir::PlanGraph;
use crate::sql::types::ColumnMeta;
use crate::types::{TableId, TxnId, Value, ViewId};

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
    SpillCorrupt {
        path: std::path::PathBuf,
        reason: String,
    },
    MemoryLimitExceeded {
        requested: usize,
        limit: usize,
    },
    Io(std::io::ErrorKind),
    /// Any other variant: surfaced as [`Error::SqlExec`] naming the view, as before.
    Other,
}

impl ViewTerminalError {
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
            Error::SpillCorrupt { path, reason } => ViewTerminalErrorKind::SpillCorrupt {
                path: path.clone(),
                reason: reason.clone(),
            },
            Error::MemoryLimitExceeded { requested, limit } => {
                ViewTerminalErrorKind::MemoryLimitExceeded {
                    requested: *requested,
                    limit: *limit,
                }
            }
            Error::Io(e) => ViewTerminalErrorKind::Io(e.kind()),
            _ => ViewTerminalErrorKind::Other,
        };
        Self {
            kind,
            message: err.to_string(),
        }
    }

    /// Rebuild a fresh typed [`Error`] for one consumer of the failed view `view_name`.
    fn to_error(&self, view_name: &str) -> Error {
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
            ViewTerminalErrorKind::SpillCorrupt { path, reason } => Error::SpillCorrupt {
                path: path.clone(),
                reason: reason.clone(),
            },
            ViewTerminalErrorKind::MemoryLimitExceeded { requested, limit } => {
                Error::MemoryLimitExceeded {
                    requested: *requested,
                    limit: *limit,
                }
            }
            ViewTerminalErrorKind::Io(kind) => Error::Io(std::io::Error::new(
                *kind,
                format!(
                    "async materialized view '{view_name}' failed: {}",
                    self.message
                ),
            )),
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
    /// The queue a Stage-3 eviction detached, parked here (by moving the whole `VecDeque`, which
    /// allocates nothing) so the subscriber's own thread drops it outside every publication lock.
    evicted: VecDeque<QueuedViewCdcItem>,
    /// Admitted `MemoryManager` charge (`ReservationKind::ViewCdc`) for this subscriber's
    /// preallocated ring buffer. Released when the evicted ring is drained or on unsubscribe.
    ring_res: MemoryReservation,
    max_batches: usize,
    max_bytes: usize,
    queued_bytes: usize,
    last_delivered_ts: u64,
    expired: bool,
    expired_requested_ts: u64,
    expired_min_avail_ts: u64,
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
    /// Enrollments that have announced themselves but not yet subscribed. A pending enrollment
    /// prevents the async worker from starting a new coalesced step.
    pending_enrollments: usize,
    /// Set once the async worker terminates with an error. Every subscriber drains its queue,
    /// then receives this error instead of blocking for events that will never arrive.
    terminal: Option<ViewTerminalError>,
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
    inner: Mutex<ViewCdcHubInner>,
    cv: Condvar,
}

impl ViewCdcHub {
    pub(crate) fn new(view_id: ViewId, view_name: String, memory: Arc<MemoryManager>) -> Self {
        let item_bytes = size_of::<QueuedViewCdcItem>().max(1);
        let default_batches =
            DEFAULT_VIEW_CDC_MAX_BATCHES.min((memory.limit_bytes() / 8 / item_bytes).max(16));
        Self::with_limits(
            view_id,
            view_name,
            memory,
            default_batches,
            DEFAULT_VIEW_CDC_MAX_BYTES,
        )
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
            inner: Mutex::new(ViewCdcHubInner {
                next_sub_id: 1,
                closed: false,
                subscribers: HashMap::new(),
                coalescing: false,
                pending_enrollments: 0,
                terminal: None,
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
        let ring_bytes = max_batches.saturating_mul(size_of::<QueuedViewCdcItem>());
        let mut ring_res = self.memory.reserve_with_kind(
            "view_cdc_subscriber_ring",
            ReservationKind::ViewCdc,
            None,
        );
        ring_res.try_grow(ring_bytes)?;
        let queue = VecDeque::with_capacity(max_batches);
        Ok(PreparedViewCdcRing {
            queue,
            ring_res,
            max_batches,
            max_bytes,
        })
    }

    fn subscribe_prepared(
        self: &Arc<Self>,
        start_position: u64,
        ring: PreparedViewCdcRing,
    ) -> ViewCdcSubscription {
        let mut guard = self.inner.lock().unwrap();
        guard.pending_enrollments = guard.pending_enrollments.saturating_sub(1);
        let sub_id = guard.next_sub_id;
        guard.next_sub_id = guard.next_sub_id.wrapping_add(1).max(1);
        guard.subscribers.insert(
            sub_id,
            ViewCdcSubscriberState {
                queue: ring.queue,
                evicted: VecDeque::new(),
                ring_res: ring.ring_res,
                max_batches: ring.max_batches,
                max_bytes: ring.max_bytes,
                queued_bytes: 0,
                last_delivered_ts: start_position,
                expired: false,
                expired_requested_ts: 0,
                expired_min_avail_ts: 0,
            },
        );
        self.subscriber_count.fetch_add(1, Ordering::Release);
        ViewCdcSubscription {
            hub: Arc::clone(self),
            sub_id,
            view_id: self.view_id,
            view_name: self.view_name.clone(),
            position: start_position,
            stale: VecDeque::new(),
        }
    }

    /// Announce an enrollment and wait until no coalesced async step is in flight.
    ///
    /// Must be called before taking any view lock: the coalesced step publishes under
    /// `output_snapshot.write()`, which an enrolling reader would otherwise block. Every call must
    /// be followed by exactly one [`Self::subscribe`].
    pub(crate) fn begin_enrollment(&self) {
        let mut guard = self.inner.lock().unwrap();
        guard.pending_enrollments += 1;
        while guard.coalescing && !guard.closed {
            guard = self.cv.wait(guard).unwrap();
        }
    }

    /// Start a coalesced async step if no subscriber exists or is enrolling. While the returned
    /// guard lives, enrollment waits, so subscribers only ever observe per-commit events.
    fn try_begin_coalesce(self: &Arc<Self>) -> Option<CoalesceGuard> {
        let mut guard = self.inner.lock().unwrap();
        if guard.closed || !guard.subscribers.is_empty() || guard.pending_enrollments > 0 {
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
        let mut guard = self.inner.lock().unwrap();
        if guard.closed || guard.subscribers.is_empty() {
            return;
        }
        for sub in guard.subscribers.values_mut() {
            // A subscriber whose start position already covers this commit holds it in its
            // starting snapshot.
            if sub.expired || commit_ts <= sub.last_delivered_ts {
                continue;
            }
            if sub.queue.len() >= sub.max_batches
                || sub.queued_bytes.saturating_add(delta_bytes) > sub.max_bytes
            {
                sub.expired = true;
                sub.expired_requested_ts = sub.last_delivered_ts.saturating_add(1);
                sub.expired_min_avail_ts = commit_ts;
                sub.queued_bytes = 0;
                // An expired subscriber is never enqueued again, so it needs no queue capacity.
                debug_assert!(sub.evicted.is_empty());
                sub.evicted = std::mem::take(&mut sub.queue);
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

    pub(crate) fn close(&self) {
        let mut guard = self.inner.lock().unwrap();
        guard.closed = true;
        self.cv.notify_all();
    }

    /// Record that the async worker terminated with `err` and wake every blocked tail. The first
    /// terminal error wins.
    fn fail(&self, err: &ViewTerminalError) {
        let mut guard = self.inner.lock().unwrap();
        if guard.terminal.is_none() {
            guard.terminal = Some(err.clone());
        }
        self.cv.notify_all();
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
    /// Queue detached by an eviction, moved out of the hub so it is dropped without the hub lock.
    stale: VecDeque<QueuedViewCdcItem>,
}

impl ViewCdcSubscription {
    #[inline]
    pub(crate) fn position(&self) -> u64 {
        self.position
    }

    /// Pop the next queued event, or report expiration or the worker's terminal error once the
    /// queue is drained. `None` means nothing is available yet.
    fn poll_locked(&mut self, inner: &mut ViewCdcHubInner) -> Option<Result<Option<CdcBatch>>> {
        let Some(sub) = inner.subscribers.get_mut(&self.sub_id) else {
            return Some(Ok(None));
        };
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
            if !sub.evicted.is_empty() {
                self.stale = std::mem::take(&mut sub.evicted);
                sub.ring_res.release_all();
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
        // Release evicted deltas (and any spill files they pin) without the hub lock.
        self.stale = VecDeque::new();
        res
    }

    pub(crate) fn next_batch_blocking(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<CdcBatch>> {
        let res = self.next_batch_blocking_locked(timeout);
        self.stale = VecDeque::new();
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
/// will publish), and each slot is a fixed-size record, so Stage 3 never allocates here.
#[derive(Default)]
pub(crate) struct RetiredViewResources {
    views: Vec<RetiredViewPublication>,
}

/// Everything one view's publication retires. Fixed size: no per-publication allocation.
#[derive(Default)]
struct RetiredViewPublication {
    _circuit: Option<RetiredCircuitResources>,
    _spine: Option<RetiredSpineResources>,
    _old_output: Option<SpineSnapshot>,
    _old_last_delta: Option<SpineSnapshot>,
}

impl RetiredViewResources {
    fn with_capacity(views: usize) -> Self {
        Self {
            views: Vec::with_capacity(views),
        }
    }

    fn push(&mut self, r: RetiredViewPublication) {
        debug_assert!(
            self.views.len() < self.views.capacity(),
            "retired view storage must be pre-sized before WAL"
        );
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
    /// path and serialize on `Database::view_fallback_lock`, so ordering is unchanged while
    /// this per-view lock is never held across I/O.
    exact_in_progress: bool,
    in_flight: usize,
    pending_l0_slots: usize,
    pending_mem_bytes: usize,
    pending_abs_weight: u128,
}

struct CircuitState {
    circuit: DbspCircuit,
    last_delta: Option<SpineSnapshot>,
    steps: u64,
    /// Conservative upper bound on the absolute logical weight of any key in `output_spine`
    /// for Tier-1 optimistic headroom validation: the sum of per-run key weight bounds
    /// ([`ColumnarSpine::key_weight_bound`]), recomputed after every publication.
    max_abs_weight_upper_bound: u128,
}

struct ViewProgress {
    applied_commit_ts: u64,
    last_error: Option<ViewTerminalError>,
    dropped: bool,
}

#[cfg(test)]
pub(crate) type AsyncStepHook = Box<dyn FnOnce(usize) + Send>;

struct AsyncWorkerHandle {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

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
    source_view_ids: Vec<ViewId>,
    optimized_graph: Arc<PlanGraph>,
    commit_mode: CircuitCommitMode,
    linear_eval: Option<Arc<LinearCircuitEval>>,
    memory: Arc<MemoryManager>,
    target_batch_size: usize,

    // Lock order: `reservations` -> `circuit` -> `output_snapshot` -> `progress` -> `cdc_hub`.
    reservations: Mutex<ViewReservationState>,
    reservations_cv: Condvar,
    circuit: Mutex<CircuitState>,
    output_snapshot: RwLock<SpineSnapshot>,
    progress: Mutex<ViewProgress>,
    progress_cv: Condvar,
    cdc_hub: Arc<ViewCdcHub>,
    async_worker: Mutex<Option<AsyncWorkerHandle>>,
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
}

impl MaterializedView {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        view_id: ViewId,
        name: String,
        sql_definition: String,
        refresh_mode: ViewRefreshMode,
        source_view_ids: Vec<ViewId>,
        optimized_graph: Arc<PlanGraph>,
        circuit: DbspCircuit,
        memory: Arc<MemoryManager>,
        target_batch_size: usize,
    ) -> Self {
        let registration_id = NEXT_VIEW_REGISTRATION_ID.fetch_add(1, Ordering::Relaxed);
        let output_columns = circuit.output_columns().to_vec();
        let output_schema = Arc::clone(circuit.output_schema());
        let source_table_ids = circuit.source_table_ids().to_vec();
        let commit_mode = circuit.commit_mode();
        let linear_eval = circuit.linear_eval().cloned();
        let init_snap = circuit.snapshot_output();
        // Per-run weight bounds, not row counts: one consolidated row (e.g. a shared constant
        // `UNION ALL` subgraph) can already carry a near-`i64::MAX` multiplicity (F-016).
        let init_weight_bound = runs_key_weight_bound(init_snap.runs());
        let cdc_hub = Arc::new(ViewCdcHub::new(view_id, name.clone(), Arc::clone(&memory)));

        Self {
            view_id,
            registration_id,
            name,
            sql_definition,
            refresh_mode,
            output_columns,
            output_schema,
            source_table_ids,
            source_view_ids,
            optimized_graph,
            commit_mode,
            linear_eval,
            memory,
            target_batch_size,
            reservations: Mutex::new(ViewReservationState::default()),
            reservations_cv: Condvar::new(),
            circuit: Mutex::new(CircuitState {
                circuit,
                last_delta: None,
                steps: 0,
                max_abs_weight_upper_bound: init_weight_bound,
            }),
            output_snapshot: RwLock::new(init_snap),
            progress: Mutex::new(ViewProgress {
                applied_commit_ts: 0,
                last_error: None,
                dropped: false,
            }),
            progress_cv: Condvar::new(),
            cdc_hub,
            async_worker: Mutex::new(None),
            #[cfg(test)]
            test_publication_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_step_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_start_hook: Mutex::new(None),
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

    /// Install a one-shot hook at the start of the next window partition replay of this view's
    /// circuit. Panics if the circuit has no `Window` operator.
    #[cfg(test)]
    pub(crate) fn set_test_window_replay_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        let st = self.circuit.lock().unwrap();
        assert!(st.circuit.set_test_window_replay_hook(hook));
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
            .map(|e| e.message.clone())
    }

    /// Constant-time lock-free snapshot clone of the materialized view's current output spine.
    #[inline]
    pub fn snapshot_output(&self) -> SpineSnapshot {
        self.output_snapshot.read().unwrap().clone()
    }

    /// Materialize all positive-weight rows of the current published snapshot (expanding
    /// multiplicities) into plain SQL rows.
    pub fn materialize_rows(&self) -> Result<Vec<Vec<Value>>> {
        let snap = self.snapshot_output();
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled)?;
        let mut rows = Vec::new();
        while let Some((eb, _)) = iter.next_batch()? {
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

    /// Replayable snapshot of the last non-initial delta emitted by this view, if any.
    pub fn last_delta(&self) -> Option<SpineSnapshot> {
        self.circuit.lock().unwrap().last_delta.clone()
    }

    /// Format the DBSP circuit plan for `EXPLAIN DBSP`.
    pub fn explain_dbsp(&self) -> String {
        self.circuit
            .lock()
            .unwrap()
            .circuit
            .explain_dbsp(self.refresh_mode)
    }

    /// Aggregated memory, disk, run, and compaction telemetry across all spines of this view.
    pub fn spine_stats(&self) -> ViewSpineStats {
        self.circuit.lock().unwrap().circuit.spine_stats()
    }

    /// Flush all internal and output spines to disk (Phase 6 checkpoint hook).
    pub fn flush_all_spines_to_disk(&self, sync_data: bool) -> Result<()> {
        self.circuit
            .lock()
            .unwrap()
            .circuit
            .flush_all_spines_to_disk(sync_data)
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

    pub(crate) fn open_cdc_subscription(&self) -> Result<ViewCdcSubscription> {
        let ring = self.cdc_hub.prepare_subscriber_ring()?;
        self.cdc_hub.begin_enrollment();
        // `progress` and `cdc_hub` are independent leaf locks (never nested), both acquired under
        // `output_snapshot`. Publishers hold `output_snapshot.write()` across swap, CDC enqueue,
        // and progress advance, so the position read here and subscription share one boundary.
        let _snap_guard = self.output_snapshot.read().unwrap();
        let pos = self.progress.lock().unwrap().applied_commit_ts;
        Ok(self.cdc_hub.subscribe_prepared(pos, ring))
    }

    pub(crate) fn open_cdc_subscription_with_snapshot(
        &self,
    ) -> Result<(ViewCdcSubscription, SpineSnapshot)> {
        let ring = self.cdc_hub.prepare_subscriber_ring()?;
        self.cdc_hub.begin_enrollment();
        // Publishers hold `output_snapshot.write()` across the swap, the progress update and the
        // CDC enqueue, so holding `output_snapshot.read()` here observes all three at one commit
        // boundary: zero gap and zero duplicate between `snap` and `sub`.
        let snap_guard = self.output_snapshot.read().unwrap();
        let snap = snap_guard.clone();
        let pos = self.progress.lock().unwrap().applied_commit_ts;
        let sub = self.cdc_hub.subscribe_prepared(pos, ring);
        Ok((sub, snap))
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

    /// Feed one bounded seeding chunk during `CREATE MATERIALIZED VIEW` before registration.
    pub(crate) fn seed_batch(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
    ) -> Result<()> {
        let mut st = self.circuit.lock().unwrap();
        let step = st.circuit.prepare_step(table_deltas, view_deltas)?;
        let (_out_delta, retired) = st.circuit.apply_prepared(step);
        st.max_abs_weight_upper_bound = st.circuit.output_spine().key_weight_bound();
        let snap = st.circuit.snapshot_output();
        drop(st);
        let old_snap = std::mem::replace(&mut *self.output_snapshot.write().unwrap(), snap);
        drop(old_snap);
        drop(retired);
        Ok(())
    }

    /// Finalize seeding: reset `steps = 0` and `last_delta = None`, and record `seed_ts`.
    pub(crate) fn finish_seeding(&self, seed_ts: u64) {
        {
            let mut st = self.circuit.lock().unwrap();
            st.steps = 0;
            st.last_delta = None;
            let snap = st.circuit.snapshot_output();
            *self.output_snapshot.write().unwrap() = snap;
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
    }

    /// Record the error that terminated the async worker: barriers return it (typed, see
    /// [`ViewTerminalError`]) and every view CDC tail receives it once its queue is drained.
    ///
    /// The view's CDC watermark deliberately stays where the worker left it until DROP: it only
    /// pins history the view has not applied, `max_retention_bytes` still bounds it, and
    /// releasing it would let GC reclaim frames a retry of this registration would need.
    pub(crate) fn record_async_error(&self, err: &Error) {
        let terminal = ViewTerminalError::from_error(err);
        // Fail the CDC hub before waking `wait_for_commit_ts` so callers observing the barrier
        // error immediately see the terminal status on non-blocking CDC reads as well.
        self.cdc_hub.fail(&terminal);
        let mut prog = self.progress.lock().unwrap();
        if prog.last_error.is_none() {
            prog.last_error = Some(terminal);
        }
        self.progress_cv.notify_all();
    }

    pub(crate) fn mark_dropped_and_close_cdc(&self) {
        self.cdc_hub.close();
        let mut prog = self.progress.lock().unwrap();
        prog.dropped = true;
        self.progress_cv.notify_all();
    }

    pub(crate) fn attach_async_worker(&self, stop: Arc<AtomicBool>, thread: JoinHandle<()>) {
        *self.async_worker.lock().unwrap() = Some(AsyncWorkerHandle {
            stop,
            thread: Some(thread),
        });
    }

    /// Signal the background `AsyncViewWorker` to stop, wake `CdcLog` immediately, and join it.
    /// Must be called OUTSIDE `ViewRegistry::inner` and `commit_ddl_gate`.
    pub(crate) fn stop_and_join_async_worker(&self, cdc: &CdcLog) {
        let handle = self.async_worker.lock().unwrap().take();
        if let Some(mut h) = handle {
            h.stop.store(true, Ordering::Release);
            cdc.notify_waiters();
            if let Some(t) = h.thread.take() {
                let _ = t.join();
            }
        }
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
    ) -> Result<()> {
        // Sized before publication, like the sync path's pre-WAL retirement storage.
        let mut retired = RetiredViewResources::with_capacity(1);
        {
            let empty_views = HashMap::new();
            let mut st = self.circuit.lock().unwrap();
            let step = st
                .circuit
                .prepare_step_cancellable(&table_deltas, &empty_views, stop)?;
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
        let (out_delta, retired_circuit) = st.circuit.apply_prepared(step);
        // Recompute from the installed runs rather than accumulating a delta bound, so one
        // spilled exact step does not pin the view on the fallback path forever (F-016).
        st.max_abs_weight_upper_bound = st.circuit.output_spine().key_weight_bound();
        let mut rec = self.publish_locked(st, out_delta, commit_ts, txn_id);
        rec._circuit = Some(retired_circuit);
        retired.push(rec);
    }

    /// One publication boundary: snapshot swap, progress and CDC enqueue under
    /// `output_snapshot.write()`. Allocation-free; returns what it retires.
    fn publish_locked(
        &self,
        st: &mut CircuitState,
        out_delta: SpineSnapshot,
        commit_ts: u64,
        txn_id: TxnId,
    ) -> RetiredViewPublication {
        st.steps += 1;
        let new_snap = st.circuit.snapshot_output();
        let old_last = st.last_delta.replace(out_delta.clone());
        let mut out_guard = self.output_snapshot.write().unwrap();
        let old_snap = std::mem::replace(&mut *out_guard, new_snap);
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
        drop(out_guard);
        RetiredViewPublication {
            _circuit: None,
            _spine: None,
            _old_output: Some(old_snap),
            _old_last_delta: old_last,
        }
    }

    // --- Tier-1 Optimistic Group Commit (for non-cascading `OptimisticLinear` views) ---

    fn try_reserve_optimistic(
        self: &Arc<Self>,
        table_deltas: &HashMap<TableId, ExecBatch>,
    ) -> Result<OptimisticReserveOutcome> {
        let Some(ref eval) = self.linear_eval else {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        };
        // Lock-free evaluation & standalone MemSpineRun construction outside all view locks!
        let out_eb = match eval.eval_table_deltas(table_deltas, &self.memory) {
            Ok(Some(eb)) => eb,
            Ok(None) => return Ok(OptimisticReserveOutcome::Empty),
            Err(Error::MemoryLimitExceeded { .. }) => {
                return Ok(OptimisticReserveOutcome::NeedsExactFallback);
            }
            Err(e) => return Err(e),
        };
        let mem_run = match ColumnarSpine::build_standalone_fullrow_mem_run(
            &self.output_schema,
            &self.memory,
            &out_eb,
        ) {
            Ok(Some(r)) => r,
            Ok(None) => return Ok(OptimisticReserveOutcome::Empty),
            Err(Error::MemoryLimitExceeded { .. }) => {
                return Ok(OptimisticReserveOutcome::NeedsExactFallback);
            }
            Err(e) => return Err(e),
        };
        let run_max_abs = mem_run.key_weight_bound();
        let run_mem_bytes = mem_run.mem_bytes();

        // Check admission under `reservations` -> `circuit`.
        let mut res = self.reservations.lock().unwrap();
        if res.exact_in_progress {
            // An exact step for this view is between preparation and publication; fall back so
            // this writer serializes behind it on `view_fallback_lock`.
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }
        let st = self.circuit.lock().unwrap();
        let spine = st.circuit.output_spine();
        if !spine.can_accept_optimistic_l0(
            res.pending_l0_slots,
            res.pending_mem_bytes,
            run_mem_bytes,
        ) {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }
        let worst_weight = st
            .max_abs_weight_upper_bound
            .saturating_add(res.pending_abs_weight)
            .saturating_add(run_max_abs);
        if worst_weight > i64::MAX as u128 {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }

        // Pre-allocate and charge the Stage-3 published-run buffer so Stage 3 never allocates.
        // The bound holds for every order in which concurrent reservations publish (see
        // `ColumnarSpine::optimistic_published_run_bound`).
        let future_run_cap = spine.optimistic_published_run_bound();
        drop(st);
        let mut next_runs_res =
            self.memory
                .reserve_with_kind("spine_opt_published_runs", ReservationKind::Spine, None);
        if next_runs_res
            .try_grow(
                future_run_cap
                    .saturating_mul(size_of::<SpineRun>())
                    .saturating_add(size_of::<Vec<SpineRun>>()),
            )
            .is_err()
        {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }
        let next_runs: SpineRunList = Arc::new(SpineRuns::from(Vec::with_capacity(future_run_cap)));
        // The published delta is exactly this run: build its snapshot now, not at Stage 3.
        let delta_snap = SpineSnapshot::from_runs(
            Arc::clone(&self.output_schema),
            vec![SpineRun::InMemory(Arc::clone(&mem_run))],
            Arc::clone(&self.memory),
            self.target_batch_size,
        );

        res.in_flight += 1;
        res.pending_l0_slots += 1;
        res.pending_mem_bytes = res.pending_mem_bytes.saturating_add(run_mem_bytes);
        res.pending_abs_weight = res.pending_abs_weight.saturating_add(run_max_abs);

        Ok(OptimisticReserveOutcome::Reserved(ReservedLinearDelta {
            view: Arc::clone(self),
            run: Some(mem_run),
            delta_snap: Some(delta_snap),
            run_mem_bytes,
            run_max_abs,
            next_runs: Some(next_runs),
            next_runs_res: Some(next_runs_res),
            released: false,
        }))
    }

    // --- Tier-2 Exact Preparation (for all stateful, cascading, or fallback views) ---

    fn prepare_exact<'a>(
        &'a self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
    ) -> Result<PreparedExactViewDelta<'a>> {
        // Drain any in-flight Tier-1 optimistic commits (and any other exact step) before
        // inspecting exact state, then admit this step by setting `exact_in_progress` and
        // RELEASE the mutex: it must not be held across the WAL sync (F-023). The marker keeps
        // new optimistic reservations out until Stage-3 install or abort, so `circuit` cannot
        // change underneath the prepared step.
        let mut res = self.reservations.lock().unwrap();
        while res.in_flight > 0 || res.exact_in_progress {
            res = self.reservations_cv.wait(res).unwrap();
        }
        res.exact_in_progress = true;
        drop(res);
        // Cleared on every exit from here: preparation error, WAL abort or after publication.
        let marker = ExactInProgress { view: self };
        let step = {
            let st = self.circuit.lock().unwrap();
            st.circuit.prepare_step(table_deltas, view_deltas)?
        };
        Ok(PreparedExactViewDelta {
            view: self,
            marker,
            step,
        })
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
    run: Option<Arc<MemSpineRun>>,
    /// Pre-built single-run delta snapshot published at Stage 3.
    delta_snap: Option<SpineSnapshot>,
    run_mem_bytes: usize,
    run_max_abs: u128,
    /// Uniquely owned published-run buffer, sized and charged pre-WAL.
    next_runs: Option<SpineRunList>,
    next_runs_res: Option<MemoryReservation>,
    released: bool,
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
        let run = self.run.take().expect("ReservedLinearDelta run present");
        let delta_snap = self
            .delta_snap
            .take()
            .expect("ReservedLinearDelta delta_snap present");
        let next_runs = self
            .next_runs
            .take()
            .expect("ReservedLinearDelta next_runs present");
        let next_runs_res = self
            .next_runs_res
            .take()
            .expect("ReservedLinearDelta next_runs_res present");

        let mut res = self.view.reservations.lock().unwrap();
        {
            let mut st = self.view.circuit.lock().unwrap();
            let ret_spine = st.circuit.output_spine_mut().apply_optimistic_l0_run(
                run,
                next_runs,
                next_runs_res,
            );
            st.max_abs_weight_upper_bound = st.circuit.output_spine().key_weight_bound();
            let mut rec = self
                .view
                .publish_locked(&mut st, delta_snap, commit_ts, txn_id);
            rec._spine = Some(ret_spine);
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

// ============================================================================
// Background AsyncViewWorker
// ============================================================================

const ASYNC_COALESCE_MAX_BATCHES: usize = 64;
const ASYNC_COALESCE_MAX_ROWS: usize = 16_384;

/// Spawn a background worker thread `fdb-view-<name>` tailing `reader` and incrementally
/// maintaining `view` asynchronously.
pub(crate) fn spawn_async_view_worker(
    view: Arc<MaterializedView>,
    cdc: Arc<CdcLog>,
    reader: CdcReader,
) -> Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_worker = Arc::clone(&stop);
    let view_worker = Arc::clone(&view);
    let thread_name = format!("fdb-view-{}", view.name());
    let handle = std::thread::Builder::new()
        .name(thread_name)
        .spawn(move || {
            async_view_worker_loop(view_worker, cdc, reader, stop_worker);
        })?;
    view.attach_async_worker(stop, handle);
    Ok(())
}

fn async_view_worker_loop(
    view: Arc<MaterializedView>,
    cdc: Arc<CdcLog>,
    mut reader: CdcReader,
    stop: Arc<AtomicBool>,
) {
    let mut pending_batch: Option<CdcBatch> = None;

    #[cfg(test)]
    {
        let hook = view.test_async_start_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    while !stop.load(Ordering::Acquire) {
        let first = if let Some(b) = pending_batch.take() {
            b
        } else {
            // Sample the observed frontier BEFORE reading so if `next_batch` returns `Ok(None)`,
            // we know every commit `<= frontier.head` has been processed, filtered out,
            // committed with empty deltas -- or lost its frame. Stage 3 runs in `commit_ts`
            // order and records a lost frame under the same lock that raises the head, so the
            // sampled lost-frame range covers every lost commit `<= frontier.head`.
            let frontier = cdc.observed_frontier();
            match reader.next_batch() {
                Ok(Some(b)) => b,
                Ok(None) => {
                    // Never advance across a lost frame: the observed head only proves Stage 3
                    // completed, not that the commit was frameless (F-002).
                    let (caught_up_ts, gap) = frontier.resolve(reader.position());
                    if caught_up_ts > view.applied_commit_ts() {
                        view.advance_applied_commit_ts(caught_up_ts);
                        cdc.update_view_watermark(view.view_id(), caught_up_ts);
                    }
                    reader.advance_past_empty(caught_up_ts);
                    if let Some((lo, hi)) = gap {
                        // This session can never deliver the missing frame (live appends past
                        // it are refused until a reopen re-projects the wal.log tail), so fail
                        // every barrier at or past it instead of letting it hang or succeed.
                        let at = if lo == hi {
                            format!("commit_ts {lo}")
                        } else {
                            format!("a commit_ts in {lo}..={hi}")
                        };
                        let cause = cdc
                            .degradation()
                            .map(|d| format!(": {}", d.reason))
                            .unwrap_or_default();
                        // Typed as `CdcCorrupt` on the CDC directory, the same variant a live append
                        // past the gap reports (`CdcLog::append_frame_locking`).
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
                    // Block until a newer commit (data or empty) completes Stage 3, timeout
                    // expires, or stop is signaled.
                    let target = caught_up_ts.max(view.applied_commit_ts()).saturating_add(1);
                    let _ = cdc.wait_for_observed_commit_ts_or_stop(
                        target,
                        Some(Duration::from_millis(50)),
                        &stop,
                    );
                    continue;
                }
                Err(err) => {
                    view.record_async_error(&err);
                    break;
                }
            }
        };

        // Coalesce bursts up to 64 batches / 16K rows when no view CDC subscriber needs per-commit
        // granularity, while never mixing different `schema_version`s for the same table.
        // `try_begin_coalesce` atomically checks for subscribers and pending enrollments; while
        // the guard lives, enrollment waits until this step has published.
        let coalesce_guard = view.cdc_hub.try_begin_coalesce();
        let can_coalesce = coalesce_guard.is_some();
        let mut last_commit_ts = first.commit_ts;
        let mut last_txn_id = first.txn_id;
        let mut batch_count = 1usize;
        let mut total_rows = count_cdc_batch_rows(&first);
        let mut burst_bytes = count_cdc_batch_bytes(&first);
        let burst_byte_cap = (view.memory.limit_bytes() / 8)
            .clamp(32 * 1024, 4 * 1024 * 1024)
            .min((view.memory.limit_bytes() / 4).max(1));
        let mut burst_res =
            view.memory
                .reserve_with_kind("async_view_burst", ReservationKind::ViewCdc, None);
        let first_admitted = burst_res.try_grow(burst_bytes).is_ok();
        let mut per_table: HashMap<TableId, (u32, Vec<ExecBatch>)> = HashMap::new();
        absorb_cdc_batch(&first, &mut per_table);

        if can_coalesce && first_admitted && burst_bytes < burst_byte_cap {
            while batch_count < ASYNC_COALESCE_MAX_BATCHES
                && total_rows < ASYNC_COALESCE_MAX_ROWS
                && burst_bytes < burst_byte_cap
                && !view.memory.should_spill()
                && !stop.load(Ordering::Acquire)
            {
                match reader.next_batch() {
                    Ok(Some(next_b)) => {
                        let next_rows = count_cdc_batch_rows(&next_b);
                        let next_bytes = count_cdc_batch_bytes(&next_b);
                        if !can_merge_schema_versions(&next_b, &per_table)
                            || total_rows.saturating_add(next_rows) > ASYNC_COALESCE_MAX_ROWS
                            || burst_bytes.saturating_add(next_bytes) > burst_byte_cap
                        {
                            pending_batch = Some(next_b);
                            break;
                        }
                        match burst_res.try_grow(next_bytes) {
                            Ok(MemoryPressure::Ok) => {}
                            Ok(MemoryPressure::ShouldSpill) => {
                                burst_res.shrink(next_bytes);
                                pending_batch = Some(next_b);
                                break;
                            }
                            Err(Error::MemoryLimitExceeded { .. }) => {
                                pending_batch = Some(next_b);
                                break;
                            }
                            Err(err) => {
                                view.record_async_error(&err);
                                return;
                            }
                        }
                        last_commit_ts = next_b.commit_ts;
                        last_txn_id = next_b.txn_id;
                        batch_count += 1;
                        total_rows = total_rows.saturating_add(next_rows);
                        burst_bytes = burst_bytes.saturating_add(next_bytes);
                        absorb_cdc_batch(&next_b, &mut per_table);
                    }
                    Ok(None) => break,
                    Err(err) => {
                        view.record_async_error(&err);
                        return;
                    }
                }
            }
        }

        if per_table.is_empty() {
            drop(burst_res);
            // Only DDL events in this commit(s); advance watermark cleanly.
            view.advance_applied_commit_ts(last_commit_ts);
            cdc.update_view_watermark(view.view_id(), last_commit_ts);
            continue;
        }

        let table_deltas = match concat_per_table_deltas(per_table, &mut burst_res, &view.memory) {
            Ok(td) => td,
            Err(err) => {
                drop(burst_res);
                view.record_async_error(&err);
                break;
            }
        };

        #[cfg(test)]
        {
            let hook = view.test_async_step_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(batch_count);
            }
        }
        let stepped =
            view.step_async_batch(table_deltas, burst_res, last_commit_ts, last_txn_id, &stop);
        drop(coalesce_guard);
        if let Err(err) = stepped {
            // A step cancelled by DROP / close is not a view failure: exit quietly.
            if !(matches!(err, Error::Cancelled) && stop.load(Ordering::Acquire)) {
                view.record_async_error(&err);
            }
            break;
        }
        cdc.update_view_watermark(view.view_id(), last_commit_ts);
    }
}

fn count_cdc_batch_rows(batch: &CdcBatch) -> usize {
    batch
        .entries
        .iter()
        .map(|e| match e {
            CdcEntry::ZSetDelta { delta, .. } => delta.num_rows(),
            CdcEntry::Ddl(_) | CdcEntry::ViewZSetDelta { .. } => 0,
        })
        .sum()
}

fn count_cdc_batch_bytes(batch: &CdcBatch) -> usize {
    batch
        .entries
        .iter()
        .map(|e| match e {
            CdcEntry::ZSetDelta { delta, .. } => exec_batch_memory_bytes(delta),
            CdcEntry::Ddl(_) | CdcEntry::ViewZSetDelta { .. } => 0,
        })
        .sum()
}

fn can_merge_schema_versions(
    batch: &CdcBatch,
    existing: &HashMap<TableId, (u32, Vec<ExecBatch>)>,
) -> bool {
    for e in &batch.entries {
        if let CdcEntry::ZSetDelta {
            table_id,
            schema_version,
            ..
        } = e
            && let Some((prev_ver, _)) = existing.get(table_id)
            && prev_ver != schema_version
        {
            return false;
        }
    }
    true
}

fn absorb_cdc_batch(batch: &CdcBatch, dst: &mut HashMap<TableId, (u32, Vec<ExecBatch>)>) {
    for e in &batch.entries {
        if let CdcEntry::ZSetDelta {
            table_id,
            schema_version,
            delta,
        } = e
            && !delta.is_empty()
        {
            dst.entry(*table_id)
                .or_insert_with(|| (*schema_version, Vec::new()))
                .1
                .push(delta.clone());
        }
    }
}

fn concat_per_table_deltas(
    per_table: HashMap<TableId, (u32, Vec<ExecBatch>)>,
    burst_res: &mut MemoryReservation,
    memory: &Arc<MemoryManager>,
) -> Result<HashMap<TableId, ExecBatch>> {
    let mut out = HashMap::with_capacity(per_table.len());
    for (tid, (_, mut batches)) in per_table {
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
        let mut concat_res =
            memory.reserve_with_kind("async_view_concat", ReservationKind::ViewCdc, None);
        concat_res.try_grow(
            in_bytes
                .saturating_add(total_rows.saturating_mul(size_of::<i64>()))
                .max(64),
        )?;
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
        burst_res.shrink(in_bytes);
        let combined = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
        concat_res.resize(exec_batch_memory_bytes(&combined))?;
        burst_res.absorb(&mut concat_res);
        out.insert(tid, combined);
    }
    Ok(out)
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
}

impl ViewRegistryInner {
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
        self.topo_order = order;
    }

    fn has_sync_dependents(&self, view_id: ViewId) -> bool {
        self.views_by_id.values().any(|v| {
            v.refresh_mode() == ViewRefreshMode::Sync && v.source_view_ids().contains(&view_id)
        })
    }
}

/// Thread-safe registry of live spine-backed materialized views maintained by a [`crate::Database`].
#[derive(Default)]
pub struct ViewRegistry {
    inner: RwLock<ViewRegistryInner>,
}

impl ViewRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, view: Arc<MaterializedView>) -> Result<()> {
        let mut guard = self.inner.write().unwrap();
        if guard.views.contains_key(view.name()) {
            return Err(Error::InvalidSchema(format!(
                "materialized view '{}' already exists",
                view.name()
            )));
        }
        guard
            .views
            .insert(view.name().to_string(), Arc::clone(&view));
        guard.views_by_id.insert(view.view_id(), view);
        guard.rebuild_topo_order();
        Ok(())
    }

    pub fn get_view(&self, name: &str) -> Option<Arc<MaterializedView>> {
        self.inner.read().unwrap().views.get(name).cloned()
    }

    pub fn get_view_by_id(&self, id: ViewId) -> Option<Arc<MaterializedView>> {
        self.inner.read().unwrap().views_by_id.get(&id).cloned()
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
        let mut guard = self.inner.write().unwrap();
        let Some(target) = guard.views.get(name) else {
            return Ok(None);
        };
        let target_id = target.view_id();
        let mut dependents: Vec<String> = guard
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
        let removed = guard.views.remove(name).unwrap();
        guard.views_by_id.remove(&target_id);
        guard.rebuild_topo_order();
        Ok(Some(removed))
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

    pub fn has_sync_views_for_any<'a>(
        &self,
        table_ids: impl IntoIterator<Item = &'a TableId>,
    ) -> bool {
        let tables: Vec<TableId> = table_ids.into_iter().copied().collect();
        if tables.is_empty() {
            return false;
        }
        self.inner.read().unwrap().views_by_id.values().any(|v| {
            v.refresh_mode() == ViewRefreshMode::Sync
                && v.source_table_ids().iter().any(|t| tables.contains(t))
        })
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
        }
        for v in &all_views {
            v.stop_and_join_async_worker(cdc);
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
    ) -> Result<Option<PreparedGroupCommitViews>> {
        if deltas.is_empty() {
            return Ok(Some(PreparedGroupCommitViews::new(Vec::new())));
        }
        let affected: Vec<Arc<MaterializedView>> = {
            let guard = self.inner.read().unwrap();
            let mut list = Vec::new();
            for &vid in &guard.topo_order {
                let view = &guard.views_by_id[&vid];
                if view.refresh_mode() != ViewRefreshMode::Sync {
                    continue;
                }
                let direct_hit = view
                    .source_table_ids()
                    .iter()
                    .any(|tid| deltas.contains_key(tid));
                if !direct_hit {
                    continue;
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

        let mut reserved = Vec::with_capacity(sorted.len());
        for view in sorted {
            match view.try_reserve_optimistic(deltas)? {
                OptimisticReserveOutcome::Empty => {}
                OptimisticReserveOutcome::Reserved(r) => reserved.push(r),
                OptimisticReserveOutcome::NeedsExactFallback => {
                    // Drop all partial reservations cleanly before returning `Ok(None)`.
                    drop(reserved);
                    return Ok(None);
                }
            }
        }
        Ok(Some(PreparedGroupCommitViews::new(reserved)))
    }

    /// Tier-2 exact topological preparation & Stage-3 infallible publication across all affected
    /// `Sync` views (including cascading `Sync -> Sync` views).
    pub(crate) fn commit_deltas_with_publish<T>(
        &self,
        deltas: &HashMap<TableId, ExecBatch>,
        stats: Option<&AtomicExecutionStats>,
        commit: impl FnOnce(Box<dyn FnOnce(u64, TxnId) -> RetiredViewResources + '_>) -> Result<T>,
    ) -> Result<T> {
        if deltas.is_empty() {
            return commit(Box::new(|_, _| RetiredViewResources::default()));
        }
        let guard = self.inner.read().unwrap();
        // Collect views in strict topological order (all views stay alive via `guard`).
        let ordered_sync_views: Vec<&MaterializedView> = guard
            .topo_order
            .iter()
            .filter_map(|vid| {
                let v = guard.views_by_id.get(vid)?;
                (v.refresh_mode() == ViewRefreshMode::Sync).then_some(v.as_ref())
            })
            .collect();

        let mut propagated_view_deltas: HashMap<ViewId, SpineSnapshot> = HashMap::new();
        let mut touched_view_ids: HashSet<ViewId> = HashSet::new();
        let mut prepared: Vec<PreparedExactViewDelta<'_>> = Vec::new();

        for view in ordered_sync_views {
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
            let prep = view.prepare_exact(deltas, &propagated_view_deltas)?;
            if !prep.out_delta().is_physically_empty() {
                touched_view_ids.insert(view.view_id());
                propagated_view_deltas.insert(view.view_id(), prep.out_delta().clone());
            }
            prepared.push(prep);
        }

        let compactions: u64 = prepared
            .iter()
            .map(|p| p.step.added_compactions())
            .fold(0u64, u64::saturating_add);
        // Retirement storage for every prepared view is allocated here, before WAL.
        let mut retired = RetiredViewResources::with_capacity(prepared.len());
        commit(Box::new(move |commit_ts, txn_id| {
            for p in prepared {
                p.apply(commit_ts, txn_id, &mut retired);
            }
            if let Some(st) = stats {
                st.add_spine_compactions(compactions);
            }
            retired
        }))
    }
}
