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
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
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
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::spill::{
    ColumnarSpine, MemSpineRun, MemoryManager, MemoryReservation, RetiredSpineResources, SpineRun,
    SpineSnapshot,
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
    max_batches: usize,
    max_bytes: usize,
    queued_bytes: usize,
    last_delivered_ts: u64,
    expired: bool,
    expired_requested_ts: u64,
    expired_min_avail_ts: u64,
}

struct ViewCdcHubInner {
    next_sub_id: u64,
    closed: bool,
    subscribers: HashMap<u64, ViewCdcSubscriberState>,
}

/// Fan-out publication hub for live [`CdcEntry::ViewZSetDelta`] subscribers attached to one
/// [`MaterializedView`].
pub(crate) struct ViewCdcHub {
    view_id: ViewId,
    view_name: String,
    max_batches: AtomicUsize,
    max_bytes: AtomicUsize,
    subscriber_count: AtomicUsize,
    inner: Mutex<ViewCdcHubInner>,
    cv: Condvar,
}

impl ViewCdcHub {
    pub(crate) fn new(view_id: ViewId, view_name: String) -> Self {
        Self::with_limits(
            view_id,
            view_name,
            DEFAULT_VIEW_CDC_MAX_BATCHES,
            DEFAULT_VIEW_CDC_MAX_BYTES,
        )
    }

    pub(crate) fn with_limits(
        view_id: ViewId,
        view_name: String,
        max_batches: usize,
        max_bytes: usize,
    ) -> Self {
        Self {
            view_id,
            view_name,
            max_batches: AtomicUsize::new(max_batches.max(1)),
            max_bytes: AtomicUsize::new(max_bytes.max(1)),
            subscriber_count: AtomicUsize::new(0),
            inner: Mutex::new(ViewCdcHubInner {
                next_sub_id: 1,
                closed: false,
                subscribers: HashMap::new(),
            }),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn set_limits(&self, max_batches: usize, max_bytes: usize) {
        self.max_batches
            .store(max_batches.max(1), Ordering::Release);
        self.max_bytes.store(max_bytes.max(1), Ordering::Release);
    }

    #[inline]
    pub(crate) fn subscriber_count(&self) -> usize {
        self.subscriber_count.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe(self: &Arc<Self>, start_position: u64) -> ViewCdcSubscription {
        // Pre-allocate full bounded ring capacity OUTSIDE the lock so Stage-3 `publish` never
        // performs fallible queue reallocations.
        let max_batches = self.max_batches.load(Ordering::Acquire);
        let max_bytes = self.max_bytes.load(Ordering::Acquire);
        let prealloc = VecDeque::with_capacity(max_batches);
        let mut guard = self.inner.lock().unwrap();
        let sub_id = guard.next_sub_id;
        guard.next_sub_id = guard.next_sub_id.wrapping_add(1).max(1);
        guard.subscribers.insert(
            sub_id,
            ViewCdcSubscriberState {
                queue: prealloc,
                max_batches,
                max_bytes,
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
        }
    }

    /// Infallibly publish a non-empty delta handle to all active subscribers at Stage 3.
    ///
    /// Returns any evicted handles from slow subscribers so callers drop them outside publication
    /// locks.
    pub(crate) fn publish(
        &self,
        commit_ts: u64,
        txn_id: TxnId,
        delta: &SpineSnapshot,
    ) -> Vec<SpineSnapshot> {
        if self.subscriber_count.load(Ordering::Acquire) == 0 || delta.is_physically_empty() {
            return Vec::new();
        }
        let delta_bytes = delta.total_bytes_estimate();
        let mut evicted = Vec::new();
        let mut guard = self.inner.lock().unwrap();
        if guard.closed || guard.subscribers.is_empty() {
            return evicted;
        }
        for sub in guard.subscribers.values_mut() {
            if sub.expired {
                continue;
            }
            if sub.queue.len() >= sub.max_batches
                || sub.queued_bytes.saturating_add(delta_bytes) > sub.max_bytes
            {
                sub.expired = true;
                sub.expired_requested_ts = sub.last_delivered_ts.saturating_add(1);
                sub.expired_min_avail_ts = commit_ts;
                sub.queued_bytes = 0;
                for item in sub.queue.drain(..) {
                    evicted.push(item.delta);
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
        evicted
    }

    pub(crate) fn close(&self) {
        let mut guard = self.inner.lock().unwrap();
        guard.closed = true;
        self.cv.notify_all();
    }
}

/// Live subscriber handle backing `CdcReader` for [`crate::Database::open_view_cdc_reader`].
pub(crate) struct ViewCdcSubscription {
    hub: Arc<ViewCdcHub>,
    sub_id: u64,
    view_id: ViewId,
    view_name: String,
    position: u64,
}

impl ViewCdcSubscription {
    #[inline]
    pub(crate) fn position(&self) -> u64 {
        self.position
    }

    pub(crate) fn next_batch(&mut self) -> Result<Option<CdcBatch>> {
        let mut guard = self.hub.inner.lock().unwrap();
        let Some(sub) = guard.subscribers.get_mut(&self.sub_id) else {
            return Ok(None);
        };
        if let Some(item) = sub.queue.pop_front() {
            sub.queued_bytes = sub.queued_bytes.saturating_sub(item.est_bytes);
            sub.last_delivered_ts = item.commit_ts;
            self.position = item.commit_ts;
            return Ok(Some(CdcBatch {
                commit_ts: item.commit_ts,
                txn_id: item.txn_id,
                entries: vec![CdcEntry::ViewZSetDelta {
                    view_id: self.view_id,
                    view_name: self.view_name.clone(),
                    delta: item.delta,
                }],
            }));
        }
        if sub.expired {
            return Err(Error::CdcSlotExpired {
                slot: format!("view:{}", self.view_name),
                requested_ts: sub.expired_requested_ts,
                min_available_ts: sub.expired_min_avail_ts,
            });
        }
        Ok(None)
    }

    pub(crate) fn next_batch_blocking(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<CdcBatch>> {
        let deadline = timeout.map(|d| Instant::now() + d);
        let mut guard = self.hub.inner.lock().unwrap();
        loop {
            let Some(sub) = guard.subscribers.get_mut(&self.sub_id) else {
                return Ok(None);
            };
            if let Some(item) = sub.queue.pop_front() {
                sub.queued_bytes = sub.queued_bytes.saturating_sub(item.est_bytes);
                sub.last_delivered_ts = item.commit_ts;
                self.position = item.commit_ts;
                return Ok(Some(CdcBatch {
                    commit_ts: item.commit_ts,
                    txn_id: item.txn_id,
                    entries: vec![CdcEntry::ViewZSetDelta {
                        view_id: self.view_id,
                        view_name: self.view_name.clone(),
                        delta: item.delta,
                    }],
                }));
            }
            if sub.expired {
                return Err(Error::CdcSlotExpired {
                    slot: format!("view:{}", self.view_name),
                    requested_ts: sub.expired_requested_ts,
                    min_available_ts: sub.expired_min_avail_ts,
                });
            }
            if guard.closed {
                return Ok(None);
            }
            match deadline {
                None => {
                    guard = self.hub.cv.wait(guard).unwrap();
                }
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Ok(None);
                    }
                    let (new_guard, res) = self.hub.cv.wait_timeout(guard, dl - now).unwrap();
                    guard = new_guard;
                    if res.timed_out() {
                        // One last check before returning Ok(None).
                        if let Some(sub) = guard.subscribers.get_mut(&self.sub_id) {
                            if let Some(item) = sub.queue.pop_front() {
                                sub.queued_bytes = sub.queued_bytes.saturating_sub(item.est_bytes);
                                sub.last_delivered_ts = item.commit_ts;
                                self.position = item.commit_ts;
                                return Ok(Some(CdcBatch {
                                    commit_ts: item.commit_ts,
                                    txn_id: item.txn_id,
                                    entries: vec![CdcEntry::ViewZSetDelta {
                                        view_id: self.view_id,
                                        view_name: self.view_name.clone(),
                                        delta: item.delta,
                                    }],
                                }));
                            }
                            if sub.expired {
                                return Err(Error::CdcSlotExpired {
                                    slot: format!("view:{}", self.view_name),
                                    requested_ts: sub.expired_requested_ts,
                                    min_available_ts: sub.expired_min_avail_ts,
                                });
                            }
                        }
                        return Ok(None);
                    }
                }
            }
        }
    }
}

impl Drop for ViewCdcSubscription {
    fn drop(&mut self) {
        let mut leftover = Vec::new();
        if let Ok(mut guard) = self.hub.inner.lock()
            && let Some(mut removed) = guard.subscribers.remove(&self.sub_id)
        {
            self.hub.subscriber_count.fetch_sub(1, Ordering::AcqRel);
            for item in removed.queue.drain(..) {
                leftover.push(item.delta);
            }
        }
        drop(leftover);
    }
}

// ============================================================================
// Retired Stage-3 Resources (Drop strictly outside publication locks!)
// ============================================================================

/// Retired spine runs, snapshots, and evicted CDC handles returned from Stage-3 view publication
/// so callers drop (and unlink ephemeral `.spine` files) AFTER releasing `commit_publish_state`.
#[derive(Default)]
pub(crate) struct RetiredViewResources {
    _circuits: Vec<RetiredCircuitResources>,
    _spines: Vec<RetiredSpineResources>,
    _snapshots: Vec<SpineSnapshot>,
}

impl RetiredViewResources {
    fn push_circuit(&mut self, r: RetiredCircuitResources) {
        self._circuits.push(r);
    }

    fn push_spine(&mut self, r: RetiredSpineResources) {
        self._spines.push(r);
    }

    fn push_snapshot(&mut self, s: SpineSnapshot) {
        self._snapshots.push(s);
    }

    fn extend_snapshots(&mut self, ss: Vec<SpineSnapshot>) {
        self._snapshots.extend(ss);
    }

    fn merge(&mut self, other: RetiredViewResources) {
        self._circuits.extend(other._circuits);
        self._spines.extend(other._spines);
        self._snapshots.extend(other._snapshots);
    }
}

// ============================================================================
// Unified Spine-Backed MaterializedView
// ============================================================================

#[derive(Default)]
struct ViewReservationState {
    in_flight: usize,
    pending_l0_slots: usize,
    pending_mem_bytes: usize,
    pending_abs_weight: u128,
}

struct CircuitState {
    circuit: DbspCircuit,
    last_delta: Option<SpineSnapshot>,
    steps: u64,
    /// Conservative upper bound on the maximum absolute weight in `output_spine` for Tier-1
    /// optimistic headroom validation.
    max_abs_weight_upper_bound: u128,
}

struct ViewProgress {
    applied_commit_ts: u64,
    last_error: Option<String>,
    dropped: bool,
}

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
        let init_weight_bound = init_snap.runs().iter().fold(0u128, |acc, r| {
            acc.saturating_add(u128::from(r.row_count()))
        });
        let cdc_hub = Arc::new(ViewCdcHub::new(view_id, name.clone()));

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

    #[inline]
    pub fn last_error(&self) -> Option<String> {
        self.progress.lock().unwrap().last_error.clone()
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
                return Err(Error::SqlExec(format!(
                    "async materialized view '{}' failed: {err}",
                    self.name
                )));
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
                            return Err(Error::SqlExec(format!(
                                "async materialized view '{}' failed: {err}",
                                self.name
                            )));
                        }
                        return Ok(guard.applied_commit_ts >= target_commit_ts);
                    }
                }
            }
        }
    }

    pub(crate) fn open_cdc_subscription(&self) -> ViewCdcSubscription {
        // Follow strict acyclic lock order: `output_snapshot` -> `progress` -> `cdc_hub`.
        let _snap_guard = self.output_snapshot.read().unwrap();
        let pos = self.progress.lock().unwrap().applied_commit_ts;
        self.cdc_hub.subscribe(pos)
    }

    pub(crate) fn open_cdc_subscription_with_snapshot(
        &self,
    ) -> (ViewCdcSubscription, SpineSnapshot) {
        // Holding `output_snapshot.read()` blocks any concurrent Stage-3 publisher from swapping
        // `output_snapshot`, guaranteeing zero gap and zero duplicate between `snap` and `sub`.
        let snap_guard = self.output_snapshot.read().unwrap();
        let snap = snap_guard.clone();
        let pos = self.progress.lock().unwrap().applied_commit_ts;
        let sub = self.cdc_hub.subscribe(pos);
        (sub, snap)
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
        let (out_delta, retired) = st.circuit.apply_prepared(step);
        let added_bound = snapshot_abs_weight_bound(&out_delta);
        st.max_abs_weight_upper_bound = st.max_abs_weight_upper_bound.saturating_add(added_bound);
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

    pub(crate) fn record_async_error(&self, err: String) {
        let mut prog = self.progress.lock().unwrap();
        if prog.last_error.is_none() {
            prog.last_error = Some(err);
        }
        self.progress_cv.notify_all();
    }

    pub(crate) fn mark_dropped_and_close_cdc(&self) {
        {
            let mut prog = self.progress.lock().unwrap();
            prog.dropped = true;
            self.progress_cv.notify_all();
        }
        self.cdc_hub.close();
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
    pub(crate) fn step_async_batch(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        commit_ts: u64,
        txn_id: TxnId,
    ) -> Result<()> {
        let retired = {
            let empty_views = HashMap::new();
            let mut st = self.circuit.lock().unwrap();
            let step = st.circuit.prepare_step(table_deltas, &empty_views)?;
            let (out_delta, retired_circuit) = st.circuit.apply_prepared(step);
            let added_bound = snapshot_abs_weight_bound(&out_delta);
            st.max_abs_weight_upper_bound =
                st.max_abs_weight_upper_bound.saturating_add(added_bound);
            st.steps += 1;
            let new_snap = st.circuit.snapshot_output();
            let old_last = st.last_delta.replace(out_delta.clone());
            let old_snap = std::mem::replace(&mut *self.output_snapshot.write().unwrap(), new_snap);
            {
                let mut prog = self.progress.lock().unwrap();
                if commit_ts > prog.applied_commit_ts {
                    prog.applied_commit_ts = commit_ts;
                }
                self.progress_cv.notify_all();
            }
            let evicted = self.cdc_hub.publish(commit_ts, txn_id, &out_delta);
            let mut ret = RetiredViewResources::default();
            ret.push_circuit(retired_circuit);
            ret.push_snapshot(old_snap);
            if let Some(prev) = old_last {
                ret.push_snapshot(prev);
            }
            ret.extend_snapshots(evicted);
            ret
        };
        drop(retired);
        Ok(())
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
        let Some(out_eb) = eval.eval_table_deltas(table_deltas)? else {
            return Ok(OptimisticReserveOutcome::Empty);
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
        let run_max_abs = mem_run.max_abs_weight();
        let run_mem_bytes = mem_run.mem_bytes();

        // Check admission under `reservations` -> `circuit`.
        let mut res = self.reservations.lock().unwrap();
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

        // Pre-allocate and charge the Stage-3 snapshot run buffer so Stage 3 never allocates.
        let future_run_cap = spine
            .snapshot()
            .run_count()
            .saturating_add(res.pending_l0_slots)
            .saturating_add(2);
        let mut next_runs_res = self.memory.reserve("spine_opt_published_runs", None);
        if next_runs_res
            .try_grow(future_run_cap.saturating_mul(size_of::<SpineRun>()))
            .is_err()
        {
            return Ok(OptimisticReserveOutcome::NeedsExactFallback);
        }
        let next_runs_buf = Vec::with_capacity(future_run_cap);
        drop(st);

        res.in_flight += 1;
        res.pending_l0_slots += 1;
        res.pending_mem_bytes = res.pending_mem_bytes.saturating_add(run_mem_bytes);
        res.pending_abs_weight = res.pending_abs_weight.saturating_add(run_max_abs);

        Ok(OptimisticReserveOutcome::Reserved(ReservedLinearDelta {
            view: Arc::clone(self),
            run: Some(mem_run),
            run_mem_bytes,
            run_max_abs,
            next_runs_buf: Some(next_runs_buf),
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
        // Drain any in-flight Tier-1 optimistic commits before inspecting exact state, and hold
        // `reservations` guard until Stage-3 install (or WAL abort) so no competing writer mutates
        // `circuit` in between.
        let mut res = self.reservations.lock().unwrap();
        while res.in_flight > 0 {
            res = self.reservations_cv.wait(res).unwrap();
        }
        let step = {
            let st = self.circuit.lock().unwrap();
            st.circuit.prepare_step(table_deltas, view_deltas)?
        };
        Ok(PreparedExactViewDelta {
            view: self,
            _reservations: res,
            step,
        })
    }
}

fn snapshot_abs_weight_bound(snap: &SpineSnapshot) -> u128 {
    snap.runs().iter().fold(0u128, |acc, r| match r {
        SpineRun::InMemory(m) => acc.saturating_add(m.max_abs_weight()),
        SpineRun::OnDisk(d) => {
            acc.saturating_add(u128::from(d.row_count()).saturating_mul(i64::MAX as u128))
        }
    })
}

enum OptimisticReserveOutcome {
    Empty,
    Reserved(ReservedLinearDelta),
    NeedsExactFallback,
}

struct ReservedLinearDelta {
    view: Arc<MaterializedView>,
    run: Option<Arc<MemSpineRun>>,
    run_mem_bytes: usize,
    run_max_abs: u128,
    next_runs_buf: Option<Vec<SpineRun>>,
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

    fn apply(mut self, commit_ts: u64, txn_id: TxnId) -> RetiredViewResources {
        let mut retired = RetiredViewResources::default();
        let run = self.run.take().expect("ReservedLinearDelta run present");
        let next_runs_buf = self
            .next_runs_buf
            .take()
            .expect("ReservedLinearDelta next_runs_buf present");
        let next_runs_res = self
            .next_runs_res
            .take()
            .expect("ReservedLinearDelta next_runs_res present");

        let delta_snap = SpineSnapshot::from_runs(
            Arc::clone(&self.view.output_schema),
            Arc::from([SpineRun::InMemory(Arc::clone(&run))]),
            Arc::clone(&self.view.memory),
            self.view.target_batch_size,
        );

        let mut res = self.view.reservations.lock().unwrap();
        {
            let mut st = self.view.circuit.lock().unwrap();
            let ret_spine = st.circuit.output_spine_mut().apply_optimistic_l0_run(
                run,
                next_runs_buf,
                next_runs_res,
            );
            retired.push_spine(ret_spine);
            st.max_abs_weight_upper_bound = st
                .max_abs_weight_upper_bound
                .saturating_add(self.run_max_abs);
            st.steps += 1;
            let new_snap = st.circuit.snapshot_output();
            if let Some(prev) = st.last_delta.replace(delta_snap.clone()) {
                retired.push_snapshot(prev);
            }
            let old_snap =
                std::mem::replace(&mut *self.view.output_snapshot.write().unwrap(), new_snap);
            retired.push_snapshot(old_snap);
            {
                let mut prog = self.view.progress.lock().unwrap();
                if commit_ts > prog.applied_commit_ts {
                    prog.applied_commit_ts = commit_ts;
                }
                self.view.progress_cv.notify_all();
            }
            let evicted = self.view.cdc_hub.publish(commit_ts, txn_id, &delta_snap);
            retired.extend_snapshots(evicted);
        }
        Self::release_locked(
            &mut res,
            self.run_mem_bytes,
            self.run_max_abs,
            &self.view.reservations_cv,
        );
        self.released = true;
        retired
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
    _reservations: MutexGuard<'a, ViewReservationState>,
    step: PreparedCircuitStep,
}

impl PreparedExactViewDelta<'_> {
    #[inline]
    fn out_delta(&self) -> &SpineSnapshot {
        self.step.out_delta()
    }

    fn apply(self, commit_ts: u64, txn_id: TxnId) -> RetiredViewResources {
        let mut retired = RetiredViewResources::default();
        let mut st = self.view.circuit.lock().unwrap();
        let (out_delta, retired_circuit) = st.circuit.apply_prepared(self.step);
        retired.push_circuit(retired_circuit);
        let added_bound = snapshot_abs_weight_bound(&out_delta);
        st.max_abs_weight_upper_bound = st.max_abs_weight_upper_bound.saturating_add(added_bound);
        st.steps += 1;
        let new_snap = st.circuit.snapshot_output();
        if let Some(prev) = st.last_delta.replace(out_delta.clone()) {
            retired.push_snapshot(prev);
        }
        let old_snap =
            std::mem::replace(&mut *self.view.output_snapshot.write().unwrap(), new_snap);
        retired.push_snapshot(old_snap);
        {
            let mut prog = self.view.progress.lock().unwrap();
            if commit_ts > prog.applied_commit_ts {
                prog.applied_commit_ts = commit_ts;
            }
            self.view.progress_cv.notify_all();
        }
        let evicted = self.view.cdc_hub.publish(commit_ts, txn_id, &out_delta);
        retired.extend_snapshots(evicted);
        retired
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

    while !stop.load(Ordering::Acquire) {
        let first = if let Some(b) = pending_batch.take() {
            b
        } else {
            // Sample `cdc.observed_commit_ts()` BEFORE reading so if `next_batch` returns
            // `Ok(None)`, we know every commit `<= head_before` has been processed, filtered out,
            // or committed with empty deltas.
            let head_before = cdc.observed_commit_ts();
            match reader.next_batch() {
                Ok(Some(b)) => b,
                Ok(None) => {
                    let caught_up_ts = reader.position().max(head_before);
                    if caught_up_ts > view.applied_commit_ts() {
                        view.advance_applied_commit_ts(caught_up_ts);
                        cdc.update_view_watermark(view.view_id(), caught_up_ts);
                    }
                    reader.advance_past_empty(caught_up_ts);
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
                    view.record_async_error(err.to_string());
                    break;
                }
            }
        };

        // Coalesce bursts up to 64 batches / 16K rows when no view CDC subscriber needs per-commit
        // granularity, while never mixing different `schema_version`s for the same table.
        let can_coalesce = view.cdc_hub.subscriber_count() == 0;
        let mut last_commit_ts = first.commit_ts;
        let mut last_txn_id = first.txn_id;
        let mut batch_count = 1usize;
        let mut total_rows = count_cdc_batch_rows(&first);
        let mut per_table: HashMap<TableId, (u32, Vec<ExecBatch>)> = HashMap::new();
        absorb_cdc_batch(&first, &mut per_table);

        if can_coalesce {
            while batch_count < ASYNC_COALESCE_MAX_BATCHES
                && total_rows < ASYNC_COALESCE_MAX_ROWS
                && !stop.load(Ordering::Acquire)
            {
                match reader.next_batch() {
                    Ok(Some(next_b)) => {
                        if !can_merge_schema_versions(&next_b, &per_table) {
                            pending_batch = Some(next_b);
                            break;
                        }
                        last_commit_ts = next_b.commit_ts;
                        last_txn_id = next_b.txn_id;
                        batch_count += 1;
                        total_rows += count_cdc_batch_rows(&next_b);
                        absorb_cdc_batch(&next_b, &mut per_table);
                    }
                    Ok(None) => break,
                    Err(err) => {
                        view.record_async_error(err.to_string());
                        return;
                    }
                }
            }
        }

        if per_table.is_empty() {
            // Only DDL events in this commit(s); advance watermark cleanly.
            view.advance_applied_commit_ts(last_commit_ts);
            cdc.update_view_watermark(view.view_id(), last_commit_ts);
            continue;
        }

        let table_deltas = match concat_per_table_deltas(per_table) {
            Ok(td) => td,
            Err(err) => {
                view.record_async_error(err.to_string());
                break;
            }
        };

        if let Err(err) = view.step_async_batch(&table_deltas, last_commit_ts, last_txn_id) {
            view.record_async_error(err.to_string());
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
        let mut rbs = Vec::with_capacity(batches.len());
        let mut weights = Vec::new();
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
        out.insert(tid, ExecBatch::with_weights(rb, Int64Array::from(weights))?);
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
}

impl PreparedGroupCommitViews {
    pub(crate) fn apply(self, commit_ts: u64, txn_id: TxnId) -> RetiredViewResources {
        let mut retired = RetiredViewResources::default();
        for r in self.reserved {
            retired.merge(r.apply(commit_ts, txn_id));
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
            return Ok(Some(PreparedGroupCommitViews {
                reserved: Vec::new(),
            }));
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
            return Ok(Some(PreparedGroupCommitViews {
                reserved: Vec::new(),
            }));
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
        Ok(Some(PreparedGroupCommitViews { reserved }))
    }

    /// Tier-2 exact topological preparation & Stage-3 infallible publication across all affected
    /// `Sync` views (including cascading `Sync -> Sync` views).
    pub(crate) fn commit_deltas_with_publish<T>(
        &self,
        deltas: &HashMap<TableId, ExecBatch>,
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

        commit(Box::new(move |commit_ts, txn_id| {
            let mut retired = RetiredViewResources::default();
            for p in prepared {
                retired.merge(p.apply(commit_ts, txn_id));
            }
            retired
        }))
    }
}
