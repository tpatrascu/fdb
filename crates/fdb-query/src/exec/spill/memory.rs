//! Lock-free execution memory manager (`MemoryManager`), per-query telemetry tracker
//! (`QueryMemoryAccount`), RAII reservations (`MemoryReservation`), and Arrow batch sizing.

use std::collections::HashMap;
use std::mem::size_of;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::ByteViewType;
use arrow_array::{Array, GenericByteViewArray, RecordBatch};
use arrow_schema::DataType as ArrowDataType;

use crate::error::{Error, EvictionReason, MemoryLimitScope, Result};
use crate::exec::ExecutionConfig;
use crate::exec::batch::ExecBatch;
use crate::exec::block::EncodedKeys;
use crate::exec::spill::workspace::{
    AdmissionOutcome, AdmissionTrace, RefusalCause, borrow_from_active_loans,
};
use crate::types::UserId;

/// Subsystem classification for a [`MemoryReservation`] under the shared [`MemoryManager`] cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReservationKind {
    /// Query pipeline operators, spill buffers, and temporary execution scratch.
    #[default]
    Olap,
    /// Persistent in-memory `ColumnarSpine` runs, run lists, and DBSP operator state.
    Spine,
    /// Live materialized-view CDC subscriber queues and async delta coalescing buffers.
    ViewCdc,
    /// Durable view output rings and manifest metadata, held for the life of an epoch.
    ViewOutput,
}

/// Outcome of growing a [`MemoryReservation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressure {
    /// Global tracked usage is at or below `spill_trigger_bytes`.
    Ok,
    /// Global tracked usage exceeded `spill_trigger_bytes` (still `<= limit_bytes`).
    ShouldSpill,
}

/// Per-query memory usage and peak watermark tracker embedded inside `AtomicExecutionStats`.
///
/// Shared across all [`MemoryReservation`]s belonging to one query (including upstream breaker
/// pipelines and lazy `SqlBatchStream` stages) so `ExecutionStats::peak_memory_bytes` reflects
/// this query's exact peak tracked memory rather than another concurrent query's global peak.
#[derive(Debug, Default)]
pub struct QueryMemoryAccount {
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
    /// High-water mark since the last [`Self::begin_window`] (`EXPLAIN ANALYZE` per stage).
    window_peak_bytes: AtomicUsize,
}

impl QueryMemoryAccount {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    /// Restart the windowed high-water mark at the current usage. Stages run one at a
    /// time, so a window around one stage measures that stage's peak.
    pub fn begin_window(&self) {
        self.window_peak_bytes
            .store(self.used_bytes(), Ordering::Relaxed);
    }

    /// High-water mark since the last [`Self::begin_window`].
    pub fn window_peak_bytes(&self) -> usize {
        self.window_peak_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    fn add(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        let prev = self.used_bytes.fetch_add(delta, Ordering::AcqRel);
        let new_used = prev.saturating_add(delta);
        self.peak_bytes.fetch_max(new_used, Ordering::Relaxed);
        self.window_peak_bytes
            .fetch_max(new_used, Ordering::Relaxed);
    }

    #[inline]
    fn sub(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(delta);
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

/// Bounds the live memory of all in-memory views of a database: host views and per-user pools all
/// charge actual reservations against one shared `GlobalViewPool` [`MemoryManager`], so idle or
/// small views consume only the bytes they actually hold rather than reserving full user budgets
/// upfront.
#[derive(Debug)]
#[doc(hidden)]
pub struct ViewMemoryBudget {
    total: usize,
    global: Arc<MemoryManager>,
    /// Size of the pool that the views of one user share. Zero if each view is capped directly by
    /// the global view budget.
    user_pool_bytes: usize,
    /// A leaf lock. Dropping the last handle of a pool takes it, so no handle may be dropped while
    /// holding it.
    user_pools: Mutex<HashMap<UserId, UserPool>>,
    next_user_pool: AtomicU64,
    /// Views evicted since the database was opened, by [`EvictionReason`]. A view that was given up
    /// because of another one counts under the reason of that one.
    evicted_out_of_memory: AtomicU64,
    evicted_failed: AtomicU64,
    evicted_too_slow: AtomicU64,
}

/// The pool of a user, which its views keep alive.
#[derive(Debug)]
struct UserPool {
    /// Tells the pool from an earlier one of the same user.
    number: u64,
    memory: Weak<MemoryManager>,
}

/// Memory that the in-memory views of one user share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewPoolStats {
    /// `exec.in_memory_view_user_budget_bytes`.
    pub limit_bytes: usize,
    pub used_bytes: usize,
    pub peak_bytes: usize,
}

impl ViewMemoryBudget {
    #[doc(hidden)]
    pub fn new(total: usize, user_pool_bytes: usize) -> Self {
        let global = Arc::new(MemoryManager::new_with_scope(
            total.max(1),
            1.0,
            MemoryLimitScope::GlobalViewPool,
        ));
        Self {
            total,
            global,
            user_pool_bytes,
            user_pools: Mutex::new(HashMap::new()),
            next_user_pool: AtomicU64::new(0),
            evicted_out_of_memory: AtomicU64::new(0),
            evicted_failed: AtomicU64::new(0),
            evicted_too_slow: AtomicU64::new(0),
        }
    }

    #[doc(hidden)]
    pub fn note_eviction(&self, reason: &EvictionReason) {
        match reason {
            EvictionReason::OutOfMemory { .. } => &self.evicted_out_of_memory,
            EvictionReason::Failed(_) | EvictionReason::Panicked(_) => &self.evicted_failed,
            EvictionReason::TooSlow { .. } | EvictionReason::UserTooSlow { .. } => {
                &self.evicted_too_slow
            }
        }
        .fetch_add(1, Ordering::AcqRel);
    }

    #[doc(hidden)]
    pub fn evicted_out_of_memory(&self) -> u64 {
        self.evicted_out_of_memory.load(Ordering::Acquire)
    }

    #[doc(hidden)]
    pub fn evicted_failed(&self) -> u64 {
        self.evicted_failed.load(Ordering::Acquire)
    }

    #[doc(hidden)]
    pub fn evicted_too_slow(&self) -> u64 {
        self.evicted_too_slow.load(Ordering::Acquire)
    }

    /// All evictions. Never decreases.
    #[doc(hidden)]
    pub fn evictions(&self) -> u64 {
        self.evicted_out_of_memory() + self.evicted_failed() + self.evicted_too_slow()
    }

    #[doc(hidden)]
    pub fn total(&self) -> usize {
        self.total
    }

    /// Live memory currently reserved across all in-memory views and their active readers.
    #[doc(hidden)]
    pub fn used_bytes(&self) -> usize {
        self.global.used_bytes()
    }

    #[doc(hidden)]
    pub fn user_pool_bytes(&self) -> usize {
        self.user_pool_bytes
    }

    /// The pools of all users that have views.
    #[doc(hidden)]
    pub fn user_pools(&self) -> Vec<ViewPoolStats> {
        // Dropped after the lock.
        let pools: Vec<_> = {
            let pools = self.user_pools.lock().unwrap();
            pools.values().filter_map(|p| p.memory.upgrade()).collect()
        };
        pools.iter().map(|pool| pool.pool_stats()).collect()
    }

    /// Memory for a new view of `user`, or of the host if there is none, that may use up to
    /// `limit_bytes`. Actual allocations charge lazily up through the user pool (if configured)
    /// and the database-wide view budget.
    #[doc(hidden)]
    pub fn memory_for_view(
        self: &Arc<Self>,
        user: Option<UserId>,
        limit_bytes: usize,
    ) -> Result<MemoryManager> {
        if self.total == 0 {
            return Err(Error::InvalidConfig(
                "in-memory views are turned off: exec.in_memory_view_budget_bytes is 0".into(),
            ));
        }
        match user {
            Some(user) if self.user_pool_bytes > 0 => {
                let pool = self.user_pool(user);
                Ok(MemoryManager::child_with_scope(
                    pool,
                    limit_bytes,
                    1.0,
                    MemoryLimitScope::View,
                ))
            }
            _ => Ok(MemoryManager::child_with_scope(
                Arc::clone(&self.global),
                limit_bytes,
                1.0,
                MemoryLimitScope::View,
            )),
        }
    }

    /// The pool of `user`. Created lazily on the user's first view and removed when the last view
    /// or reservation referencing it drops.
    fn user_pool(self: &Arc<Self>, user: UserId) -> Arc<MemoryManager> {
        let mut pools = self.user_pools.lock().unwrap();
        if let Some(entry) = pools.get(&user)
            && let Some(memory) = entry.memory.upgrade()
        {
            return memory;
        }
        let number = self.next_user_pool.fetch_add(1, Ordering::Relaxed);
        let mut mgr = MemoryManager::child_with_scope(
            Arc::clone(&self.global),
            self.user_pool_bytes,
            1.0,
            MemoryLimitScope::UserViewPool,
        );
        mgr._user_pool_guard = Some(UserPoolGuard {
            budget: Arc::clone(self),
            user,
            number,
        });
        let memory = Arc::new(mgr);
        let entry = UserPool {
            number,
            memory: Arc::downgrade(&memory),
        };
        pools.insert(user, entry);
        memory
    }
}

/// Removes a user's weak entry from [`ViewMemoryBudget::user_pools`] when its pool drops.
#[derive(Debug)]
pub(crate) struct UserPoolGuard {
    budget: Arc<ViewMemoryBudget>,
    user: UserId,
    number: u64,
}

impl Drop for UserPoolGuard {
    fn drop(&mut self) {
        let mut pools = match self.budget.user_pools.lock() {
            Ok(pools) => pools,
            Err(poisoned) => poisoned.into_inner(),
        };
        if pools
            .get(&self.user)
            .is_some_and(|pool| pool.number == self.number)
        {
            pools.remove(&self.user);
        }
    }
}

/// Lock-free database-wide execution memory budget tracker.
///
/// Enforces a hard `limit_bytes` cap across all concurrent OLAP operators (and Phase 5 DBSP
/// `ColumnarSpine` in-memory levels) and signals spill pressure once usage crosses
/// `spill_trigger_bytes`.
#[derive(Debug)]
pub struct MemoryManager {
    parent: Option<Arc<MemoryManager>>,
    scope: MemoryLimitScope,
    limit_bytes: usize,
    spill_trigger_bytes: usize,
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
    spine_used_bytes: AtomicUsize,
    view_cdc_used_bytes: AtomicUsize,
    view_output_used_bytes: AtomicUsize,
    /// Already charged to spines. Limits how much output queue references can keep alive.
    retained_view_output_bytes: AtomicUsize,
    /// Number of threads currently waiting in [`Self::wait_for_view_memory`].
    /// When 0 (the common case), [`Self::free`] takes zero locks.
    release_waiters: AtomicUsize,
    release_lock: Mutex<()>,
    release_cv: Condvar,
    /// Bounded record of refusals, loans and fallbacks (A1.2 diagnostics).
    trace: AdmissionTrace,
    /// Cleans up a user's entry in [`ViewMemoryBudget::user_pools`] once the last view or
    /// reservation referencing this user pool drops.
    _user_pool_guard: Option<UserPoolGuard>,
    #[cfg(test)]
    res_ops: AtomicUsize,
}

impl MemoryManager {
    /// Construct a `MemoryManager` with hard cap `limit_bytes` and spill threshold ratio in `(0, 1]`.
    pub fn new(limit_bytes: usize, spill_trigger_ratio: f64) -> Self {
        Self::new_with_scope(limit_bytes, spill_trigger_ratio, MemoryLimitScope::Global)
    }

    /// Construct a root `MemoryManager` tagged with `scope`.
    #[doc(hidden)]
    pub fn new_with_scope(
        limit_bytes: usize,
        spill_trigger_ratio: f64,
        scope: MemoryLimitScope,
    ) -> Self {
        Self::new_with_parent(None, limit_bytes, spill_trigger_ratio, scope)
    }

    /// Construct a statement-scoped child `MemoryManager` with a tighter cap that forwards every
    /// admission and release to `parent`, enforcing both limits atomically.
    pub fn child(parent: Arc<MemoryManager>, limit_bytes: usize, spill_trigger_ratio: f64) -> Self {
        Self::child_with_scope(
            parent,
            limit_bytes,
            spill_trigger_ratio,
            MemoryLimitScope::Statement,
        )
    }

    /// Construct a child `MemoryManager` tagged with `scope` that forwards admissions and releases
    /// to `parent`.
    #[doc(hidden)]
    pub fn child_with_scope(
        parent: Arc<MemoryManager>,
        limit_bytes: usize,
        spill_trigger_ratio: f64,
        scope: MemoryLimitScope,
    ) -> Self {
        let capped = limit_bytes.max(1).min(parent.limit_bytes());
        Self::new_with_parent(Some(parent), capped, spill_trigger_ratio, scope)
    }

    fn new_with_parent(
        parent: Option<Arc<MemoryManager>>,
        limit_bytes: usize,
        spill_trigger_ratio: f64,
        scope: MemoryLimitScope,
    ) -> Self {
        let limit_bytes = limit_bytes.max(1);
        let ratio = if spill_trigger_ratio.is_finite() {
            spill_trigger_ratio.clamp(0.0, 1.0)
        } else {
            0.75
        };
        let spill_trigger_bytes = ((limit_bytes as f64) * ratio)
            .floor()
            .clamp(1.0, limit_bytes as f64) as usize;
        Self {
            parent,
            scope,
            limit_bytes,
            spill_trigger_bytes,
            used_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            spine_used_bytes: AtomicUsize::new(0),
            view_cdc_used_bytes: AtomicUsize::new(0),
            view_output_used_bytes: AtomicUsize::new(0),
            retained_view_output_bytes: AtomicUsize::new(0),
            release_waiters: AtomicUsize::new(0),
            release_lock: Mutex::new(()),
            release_cv: Condvar::new(),
            trace: AdmissionTrace::new(),
            _user_pool_guard: None,
            #[cfg(test)]
            res_ops: AtomicUsize::new(0),
        }
    }

    /// Scope reported in [`Error::MemoryLimitExceeded`] when this manager refuses an admission.
    #[inline]
    pub fn scope(&self) -> MemoryLimitScope {
        self.scope
    }

    /// The bounded admission trace shared by every reservation of this manager.
    #[inline]
    pub(crate) fn trace(&self) -> &AdmissionTrace {
        &self.trace
    }

    /// Copy of the retained admission events (refusals, workspace loans, fallbacks and terminal
    /// errors), oldest first. The trace holds at most
    /// [`ADMISSION_TRACE_CAPACITY`](crate::exec::spill::workspace::ADMISSION_TRACE_CAPACITY)
    /// events.
    pub fn admission_trace(&self) -> Vec<crate::exec::spill::workspace::AdmissionEvent> {
        self.trace.snapshot()
    }

    /// Number of admission events ever recorded with `outcome`.
    pub fn admission_outcome_count(&self, outcome: AdmissionOutcome) -> u64 {
        self.trace.count(outcome)
    }

    /// Forget every recorded admission event.
    pub fn clear_admission_trace(&self) {
        self.trace.clear();
    }

    /// Construct a `MemoryManager` from an [`ExecutionConfig`].
    pub fn from_config(cfg: &ExecutionConfig) -> Self {
        Self::new(cfg.memory_limit_bytes, cfg.spill_trigger_ratio)
    }

    #[inline]
    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    #[inline]
    pub fn spill_trigger_bytes(&self) -> usize {
        self.spill_trigger_bytes
    }

    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn spine_used_bytes(&self) -> usize {
        self.spine_used_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn view_cdc_used_bytes(&self) -> usize {
        self.view_cdc_used_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn olap_used_bytes(&self) -> usize {
        self.used_bytes()
            .saturating_sub(self.spine_used_bytes())
            .saturating_sub(self.view_cdc_used_bytes())
            .saturating_sub(self.view_output_used_bytes.load(Ordering::Acquire))
    }

    #[doc(hidden)]
    pub fn retained_view_output_bytes(&self) -> usize {
        self.retained_view_output_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn available_bytes(&self) -> usize {
        let local = self.limit_bytes.saturating_sub(self.used_bytes());
        match &self.parent {
            Some(parent) => local.min(parent.available_bytes()),
            None => local,
        }
    }

    /// Whether `delta` more bytes do not fit, and if so, the usage that they would lead to, the
    /// limit that this exceeds, and the scope of that limit: this manager or an ancestor.
    #[doc(hidden)]
    pub fn shortfall(&self, delta: usize) -> Option<(usize, usize, MemoryLimitScope)> {
        let requested = self.used_bytes().saturating_add(delta);
        if requested > self.limit_bytes {
            return Some((requested, self.limit_bytes, self.scope));
        }
        self.parent.as_ref()?.shortfall(delta)
    }

    /// The error for `needed` more bytes that were refused, with the limit that is closest: the one
    /// of this manager or of one that it belongs to. Some operators give up before it is reached.
    pub(crate) fn refusal(&self, needed: usize) -> Error {
        let room = |m: &Self| m.limit_bytes.saturating_sub(m.used_bytes());
        let mut closest = self;
        let mut next = self.parent.as_deref();
        while let Some(manager) = next {
            if room(manager) < room(closest) {
                closest = manager;
            }
            next = manager.parent.as_deref();
        }
        Error::MemoryLimitExceeded {
            requested: closest.used_bytes().saturating_add(needed),
            limit: closest.limit_bytes,
            scope: closest.scope,
        }
    }

    /// Whether an admission that `limit` refused can have been one of this manager.
    #[doc(hidden)]
    pub fn has_limit(&self, limit: usize) -> bool {
        self.limit_bytes == limit || self.parent.as_ref().is_some_and(|p| p.has_limit(limit))
    }

    /// What decides how much a spine of an in-memory view may waste before it should merge. That is
    /// the limit of the view, or what is left of the pool if it shares one: many views that each waste
    /// little would fill it otherwise.
    #[doc(hidden)]
    pub fn room_for_waste(&self) -> usize {
        match &self.parent {
            Some(_) => self.available_bytes(),
            None => self.limit_bytes,
        }
    }

    /// The per-user view pool that this manager belongs to, if any.
    #[doc(hidden)]
    pub fn user_pool(&self) -> Option<&Arc<MemoryManager>> {
        let mut next = self.parent.as_ref();
        while let Some(manager) = next {
            if manager.scope == MemoryLimitScope::UserViewPool {
                return Some(manager);
            }
            next = manager.parent.as_ref();
        }
        None
    }

    /// The parent pool that this manager shares with others.
    #[doc(hidden)]
    pub fn shared_pool(&self) -> Option<&Arc<MemoryManager>> {
        self.parent.as_ref()
    }

    #[doc(hidden)]
    pub fn pool_stats(&self) -> ViewPoolStats {
        ViewPoolStats {
            limit_bytes: self.limit_bytes,
            used_bytes: self.used_bytes(),
            peak_bytes: self.peak_bytes(),
        }
    }

    #[inline]
    pub fn should_spill(&self) -> bool {
        self.used_bytes() > self.spill_trigger_bytes
            || self.parent.as_ref().is_some_and(|p| p.should_spill())
    }

    /// Create an empty RAII [`MemoryReservation`] attached to this manager and optional query account.
    pub fn reserve(
        self: &Arc<Self>,
        label: &'static str,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> MemoryReservation {
        self.reserve_with_kind(label, ReservationKind::Olap, query_account)
    }

    /// Create an empty RAII [`MemoryReservation`] tagged with its [`ReservationKind`].
    pub fn reserve_with_kind(
        self: &Arc<Self>,
        label: &'static str,
        kind: ReservationKind,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> MemoryReservation {
        MemoryReservation {
            mgr: Arc::clone(self),
            query_account,
            reserved: 0,
            label,
            kind,
            ceiling: usize::MAX,
            lender: None,
            debt: 0,
        }
    }

    #[inline]
    fn kind_counter(&self, kind: ReservationKind) -> Option<&AtomicUsize> {
        match kind {
            ReservationKind::Olap => None,
            ReservationKind::Spine => Some(&self.spine_used_bytes),
            ReservationKind::ViewCdc => Some(&self.view_cdc_used_bytes),
            ReservationKind::ViewOutput => Some(&self.view_output_used_bytes),
        }
    }

    /// Move `bytes` of existing charge between kinds and query accounts without touching the
    /// global total.
    fn rebook(
        &self,
        bytes: usize,
        from: (ReservationKind, Option<&Arc<QueryMemoryAccount>>),
        to: (ReservationKind, Option<&Arc<QueryMemoryAccount>>),
    ) {
        if bytes == 0 {
            return;
        }
        if from.0 != to.0 {
            self.sub_kind(from.0, bytes);
            self.add_kind(to.0, bytes);
        }
        match (from.1, to.1) {
            (Some(a), Some(b)) if Arc::ptr_eq(a, b) => {}
            (src, dst) => {
                if let Some(s) = src {
                    s.sub(bytes);
                }
                if let Some(d) = dst {
                    d.add(bytes);
                }
            }
        }
    }

    #[inline]
    fn add_kind(&self, kind: ReservationKind, delta: usize) {
        if delta == 0 {
            return;
        }
        if let Some(counter) = self.kind_counter(kind) {
            counter.fetch_add(delta, Ordering::AcqRel);
        }
        if let Some(parent) = &self.parent {
            parent.add_kind(kind, delta);
        }
    }

    #[inline]
    fn sub_kind(&self, kind: ReservationKind, delta: usize) {
        if delta == 0 {
            return;
        }
        if let Some(counter) = self.kind_counter(kind) {
            let mut cur = counter.load(Ordering::Acquire);
            loop {
                let next = cur.saturating_sub(delta);
                match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
        if let Some(parent) = &self.parent {
            parent.sub_kind(kind, delta);
        }
    }

    /// Admit `delta` bytes if total usage stays within both the hard limit and `ceiling`.
    ///
    /// A refusal is recorded in the admission trace and always reports the database-wide hard
    /// limit: a soft ceiling is a scheduling policy, never presented as the memory limit.
    fn try_alloc(
        &self,
        delta: usize,
        ceiling: usize,
        label: &'static str,
        kind: ReservationKind,
    ) -> Result<MemoryPressure> {
        #[cfg(test)]
        self.res_ops.fetch_add(1, Ordering::Relaxed);
        crate::panics::point();
        if delta == 0 {
            return Ok(if self.should_spill() {
                MemoryPressure::ShouldSpill
            } else {
                MemoryPressure::Ok
            });
        }
        let limit = self.limit_bytes.min(ceiling);
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        #[cfg(any(test, feature = "test-hooks"))]
        if injected_refusal(label) {
            self.trace.record(
                label,
                kind,
                delta,
                cur,
                limit,
                self.limit_bytes,
                AdmissionOutcome::Refused,
                RefusalCause::HardLimit,
            );
            return Err(Error::MemoryLimitExceeded {
                requested: cur.saturating_add(delta),
                limit: self.limit_bytes,
                scope: self.scope,
            });
        }
        loop {
            let next = match cur.checked_add(delta) {
                Some(n) if n <= limit => n,
                total => {
                    let cause = match total {
                        None => RefusalCause::Overflow,
                        Some(n) if n > self.limit_bytes => RefusalCause::HardLimit,
                        Some(_) => RefusalCause::Ceiling,
                    };
                    self.trace.record(
                        label,
                        kind,
                        delta,
                        cur,
                        limit,
                        self.limit_bytes,
                        AdmissionOutcome::Refused,
                        cause,
                    );
                    return Err(Error::MemoryLimitExceeded {
                        requested: cur.saturating_add(delta),
                        limit: self.limit_bytes,
                        scope: self.scope,
                    });
                }
            };
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if let Some(parent) = &self.parent {
                        // Unwind-safe rollback: if `parent.try_alloc` fails or panics (e.g. via
                        // `panics::point()`), release the local charge before propagating.
                        struct LocalRollback<'a> {
                            mgr: &'a MemoryManager,
                            delta: usize,
                            armed: bool,
                        }
                        impl Drop for LocalRollback<'_> {
                            fn drop(&mut self) {
                                if self.armed {
                                    self.mgr.free_local(self.delta);
                                }
                            }
                        }
                        let mut rollback = LocalRollback {
                            mgr: self,
                            delta,
                            armed: true,
                        };
                        let parent_pressure = parent.try_alloc(delta, usize::MAX, label, kind)?;
                        rollback.armed = false;
                        self.peak_bytes.fetch_max(next, Ordering::Relaxed);
                        return Ok(
                            if next > self.spill_trigger_bytes
                                || parent_pressure == MemoryPressure::ShouldSpill
                            {
                                MemoryPressure::ShouldSpill
                            } else {
                                MemoryPressure::Ok
                            },
                        );
                    }
                    self.peak_bytes.fetch_max(next, Ordering::Relaxed);
                    #[cfg(any(test, feature = "test-hooks"))]
                    crate::exec::profile::observe(|p| {
                        p.reservations += 1;
                        p.peak = p.peak.max(next);
                    });
                    return Ok(if next > self.spill_trigger_bytes {
                        MemoryPressure::ShouldSpill
                    } else {
                        MemoryPressure::Ok
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn free_local(&self, delta: usize) {
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(delta);
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        if self.release_waiters.load(Ordering::Acquire) > 0 {
            let _guard = self.release_lock.lock().unwrap();
            self.release_cv.notify_all();
        }
    }

    fn free(&self, delta: usize) {
        #[cfg(test)]
        self.res_ops.fetch_add(1, Ordering::Relaxed);
        if delta == 0 {
            return;
        }
        self.free_local(delta);
        if let Some(parent) = &self.parent {
            parent.free(delta);
        }
    }

    /// Wake any threads parked in [`Self::wait_for_view_memory`] (e.g., on cancellation/DROP).
    #[doc(hidden)]
    pub fn notify_waiters(&self) {
        let _guard = self.release_lock.lock().unwrap();
        self.release_cv.notify_all();
    }

    /// Async view catch-up can wait for capacity held by a different query (A3).
    /// Block until tracked usage drops below `observed_used`, `stop` becomes true, or `timeout`
    /// expires. Returns `true` if usage dropped below `observed_used`.
    #[doc(hidden)]
    pub fn wait_for_view_memory(
        &self,
        observed_used: usize,
        timeout: Duration,
        stop: &AtomicBool,
    ) -> bool {
        struct WaiterGuard<'a>(&'a AtomicUsize);
        impl Drop for WaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Release);
            }
        }
        let deadline = Instant::now() + timeout;
        self.release_waiters.fetch_add(1, Ordering::AcqRel);
        let _waiter_guard = WaiterGuard(&self.release_waiters);
        let mut guard = self.release_lock.lock().unwrap();
        loop {
            if self.used_bytes() < observed_used {
                return true;
            }
            if stop.load(Ordering::Acquire) {
                return false;
            }
            let now = Instant::now();
            if now >= deadline {
                return self.used_bytes() < observed_used;
            }
            let (new_guard, wait_res) =
                self.release_cv.wait_timeout(guard, deadline - now).unwrap();
            guard = new_guard;
            if wait_res.timed_out() {
                return self.used_bytes() < observed_used;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn reservation_ops(&self) -> usize {
        self.res_ops.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn reset_reservation_ops(&self) {
        self.res_ops.store(0, Ordering::Relaxed);
    }
}

/// A share of the database-wide budget for queued and replayed view output. Runs already
/// have reservations, so this bounds their retention without charging the hard cap twice.
#[doc(hidden)]
pub struct ViewOutputBytes {
    memory: Arc<MemoryManager>,
    bytes: usize,
}

impl ViewOutputBytes {
    #[doc(hidden)]
    pub fn new(memory: &Arc<MemoryManager>) -> Self {
        Self {
            memory: memory.clone(),
            bytes: 0,
        }
    }

    #[doc(hidden)]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Stage 3 never waits for space. On refusal the writer will replay the missing output.
    #[doc(hidden)]
    pub fn try_grow(&mut self, n: usize) -> bool {
        let limit = (self.memory.limit_bytes() / 8).clamp(64 * 1024, 64 * 1024 * 1024);
        let admitted = self.memory.retained_view_output_bytes.try_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |used| used.checked_add(n).filter(|&next| next <= limit),
        );
        if admitted.is_err() {
            return false;
        }
        self.bytes += n;
        true
    }

    /// Keep a detached group counted until its snapshots have been dropped off-lock.
    #[doc(hidden)]
    pub fn split_off(&mut self, bytes: usize) -> Self {
        self.bytes -= bytes;
        Self {
            memory: self.memory.clone(),
            bytes,
        }
    }

    #[doc(hidden)]
    pub fn clear(&mut self) {
        if self.bytes != 0 {
            self.memory
                .retained_view_output_bytes
                .fetch_sub(self.bytes, Ordering::AcqRel);
            self.bytes = 0;
        }
    }
}

impl Drop for ViewOutputBytes {
    fn drop(&mut self) {
        self.clear();
    }
}

/// RAII guard holding tracked bytes against a [`MemoryManager`] (and optional [`QueryMemoryAccount`]).
///
/// Automatically releases all reserved bytes on drop, including on early `LIMIT` stop,
/// query cancellation, runtime errors, or panic unwinds.
#[derive(Debug)]
pub struct MemoryReservation {
    mgr: Arc<MemoryManager>,
    query_account: Option<Arc<QueryMemoryAccount>>,
    reserved: usize,
    label: &'static str,
    kind: ReservationKind,
    /// Total manager usage this reservation may grow into; `usize::MAX` means the hard limit.
    /// Inherited by siblings, so every admission derived from a staging template respects it.
    ceiling: usize,
    /// Protected drain workspace that funded `debt` of `reserved`. Those bytes return to the
    /// pool, not to the manager, when this reservation shrinks or drops.
    lender: Option<Arc<LoanPool>>,
    debt: usize,
}

impl MemoryReservation {
    /// Create an empty reservation for an independently owned allocation in this query. It
    /// inherits this reservation's admission ceiling.
    #[doc(hidden)]
    pub fn sibling(&self, label: &'static str) -> Self {
        let mut sibling = self
            .mgr
            .reserve_with_kind(label, self.kind, self.query_account.clone());
        sibling.ceiling = self.ceiling;
        sibling
    }

    /// Refuse growth that would take total manager usage above `ceiling`, checked atomically
    /// with the admission. Staging templates use the spill trigger, so concurrent workers can
    /// never stage into the headroom their spill writers need.
    pub(crate) fn with_admission_ceiling(mut self, ceiling: usize) -> Self {
        self.ceiling = ceiling;
        self
    }

    #[inline]
    pub fn label(&self) -> &'static str {
        self.label
    }

    #[inline]
    pub fn kind(&self) -> ReservationKind {
        self.kind
    }

    #[inline]
    pub fn reserved(&self) -> usize {
        self.reserved
    }

    #[inline]
    pub fn manager(&self) -> &Arc<MemoryManager> {
        &self.mgr
    }

    #[inline]
    pub fn should_spill(&self) -> bool {
        self.mgr.should_spill()
    }

    #[inline]
    pub fn limit_bytes(&self) -> usize {
        self.mgr.limit_bytes()
    }

    #[inline]
    pub fn spill_trigger_bytes(&self) -> usize {
        self.mgr.spill_trigger_bytes()
    }

    #[inline]
    pub fn available_bytes(&self) -> usize {
        self.mgr.available_bytes()
    }

    /// Attempt to reserve `delta` additional bytes.
    ///
    /// Returns [`Error::MemoryLimitExceeded`] without modifying the reservation if adding `delta`
    /// would exceed `mgr.limit_bytes()`.
    pub fn try_grow(&mut self, delta: usize) -> Result<MemoryPressure> {
        match self
            .mgr
            .try_alloc(delta, self.ceiling, self.label, self.kind)
        {
            Ok(pressure) => {
                self.reserved = self.reserved.saturating_add(delta);
                self.mgr.add_kind(self.kind, delta);
                if let Some(acct) = &self.query_account {
                    acct.add(delta);
                }
                Ok(pressure)
            }
            Err(err) => match self.borrow_drain_loan(delta) {
                Some(pressure) => Ok(pressure),
                None => Err(err),
            },
        }
    }

    /// Consume already-funded headroom before asking the manager for additional capacity.
    /// Merge heads use this when the pass has admitted their full simultaneous footprint.
    pub(crate) fn try_grow_protected(&mut self, bytes: usize) -> Result<MemoryPressure> {
        if let Some(pressure) = self.borrow_drain_loan(bytes) {
            Ok(pressure)
        } else {
            self.try_grow(bytes)
        }
    }

    /// Attempt optional growth (larger chunks, speculative capacity, Bloom filters). Unlike
    /// [`Self::try_grow`], a refusal never borrows from an active drain workspace, so optional
    /// work cannot consume capacity protected for a mandatory drain step.
    pub(crate) fn try_grow_optional(&mut self, delta: usize) -> Result<MemoryPressure> {
        match self
            .mgr
            .try_alloc(delta, self.ceiling, self.label, self.kind)
        {
            Ok(pressure) => {
                self.reserved = self.reserved.saturating_add(delta);
                self.mgr.add_kind(self.kind, delta);
                if let Some(acct) = &self.query_account {
                    acct.add(delta);
                }
                Ok(pressure)
            }
            Err(err) => {
                self.mgr.trace.record(
                    self.label,
                    self.kind,
                    delta,
                    self.mgr.used_bytes(),
                    self.mgr.limit_bytes.min(self.ceiling),
                    self.mgr.limit_bytes,
                    AdmissionOutcome::OptionalRefused,
                    RefusalCause::None,
                );
                Err(err)
            }
        }
    }

    /// Cover a refused request from the protected workspace of a drain running on this thread.
    /// Staging reservations (those with an admission ceiling) never borrow.
    fn borrow_drain_loan(&mut self, delta: usize) -> Option<MemoryPressure> {
        if delta == 0 || self.ceiling != usize::MAX {
            return None;
        }
        if self
            .lender
            .as_ref()
            .is_some_and(|lender| self.debt > 0 && !lender.covers_manager(&self.mgr))
        {
            return None;
        }
        let pool = borrow_from_active_loans(&self.mgr, delta, self.label)?;
        if let Some(existing) = &self.lender
            && self.debt > 0
            && !Arc::ptr_eq(existing, &pool)
        {
            // Debt to two pools cannot be tracked; return the loan untouched.
            pool.give_back(delta);
            return None;
        }
        self.mgr.rebook(
            delta,
            (pool.kind, pool.query_account.as_ref()),
            (self.kind, self.query_account.as_ref()),
        );
        self.reserved = self.reserved.saturating_add(delta);
        self.debt += delta;
        self.lender = Some(pool);
        self.mgr.trace.record(
            self.label,
            self.kind,
            delta,
            self.mgr.used_bytes(),
            self.mgr.limit_bytes,
            self.mgr.limit_bytes,
            AdmissionOutcome::Loaned,
            RefusalCause::None,
        );
        Some(if self.mgr.should_spill() {
            MemoryPressure::ShouldSpill
        } else {
            MemoryPressure::Ok
        })
    }

    /// Non-error soft admission check for spill-capable operators.
    ///
    /// Returns `Some(pressure)` if `delta` was admitted, or `None` without modifying the
    /// reservation if adding `delta` would exceed `mgr.limit_bytes()`.
    #[inline]
    pub(crate) fn try_admit(&mut self, delta: usize) -> Option<MemoryPressure> {
        self.try_grow(delta).ok()
    }

    /// Release `delta` bytes (clamped to `self.reserved`).
    pub fn shrink(&mut self, delta: usize) {
        let mut actual = delta.min(self.reserved);
        if actual == 0 {
            return;
        }
        if self.debt > 0 {
            // Borrowed drain scratch goes back to its workspace before anything is freed.
            let repay = actual.min(self.debt);
            let lender = self.lender.as_ref().unwrap();
            self.mgr.rebook(
                repay,
                (self.kind, self.query_account.as_ref()),
                (lender.kind, lender.query_account.as_ref()),
            );
            self.reserved -= repay;
            self.debt -= repay;
            lender.give_back(repay);
            if self.debt == 0 {
                self.lender = None;
            }
            actual -= repay;
            if actual == 0 {
                return;
            }
        }
        self.reserved -= actual;
        // Retire query and kind charges before another reservation can reuse this capacity.
        if let Some(acct) = &self.query_account {
            acct.sub(actual);
        }
        self.mgr.sub_kind(self.kind, actual);
        self.mgr.free(actual);
    }

    /// Adjust this reservation to exactly `new_bytes` (growing or shrinking as needed).
    pub fn resize(&mut self, new_bytes: usize) -> Result<MemoryPressure> {
        if new_bytes > self.reserved {
            self.try_grow(new_bytes - self.reserved)
        } else {
            self.shrink(self.reserved - new_bytes);
            Ok(if self.mgr.should_spill() {
                MemoryPressure::ShouldSpill
            } else {
                MemoryPressure::Ok
            })
        }
    }

    /// Move already-admitted bytes to an independent allocation in the same query.
    #[doc(hidden)]
    pub fn split_off(&mut self, bytes: usize) -> Self {
        assert!(bytes <= self.reserved);
        let mut part = self.sibling(self.label);
        self.move_bytes_to_sibling(&mut part, bytes);
        part
    }

    /// Move up to `bytes` already-admitted bytes into a new relabeled sibling reservation
    /// with zero global counter churn (clamped to `self.reserved`, never panics).
    pub(crate) fn try_split_off(&mut self, bytes: usize, label: &'static str) -> Self {
        let actual = bytes.min(self.reserved);
        let mut part = self.sibling(label);
        self.move_bytes_to_sibling(&mut part, actual);
        part
    }

    /// Move `bytes` (at most `self.reserved`) to an empty sibling with the same kind and account.
    /// Owned bytes move first; any remainder carries its workspace debt along.
    fn move_bytes_to_sibling(&mut self, part: &mut MemoryReservation, bytes: usize) {
        let owned = self.reserved - self.debt;
        let moved_debt = bytes.saturating_sub(owned);
        self.reserved -= bytes;
        part.reserved = bytes;
        if moved_debt > 0 {
            self.debt -= moved_debt;
            part.debt = moved_debt;
            part.lender = if self.debt == 0 {
                self.lender.take()
            } else {
                self.lender.clone()
            };
        }
    }

    /// Atomically move up to `bytes` from `self` into `dst` with zero global counter churn.
    ///
    /// # Panics
    ///
    /// Panics if `self` and `dst` belong to different [`MemoryManager`]s and `actual > 0`.
    #[doc(hidden)]
    pub fn transfer_to(&mut self, dst: &mut MemoryReservation, bytes: usize) {
        let actual = bytes.min(self.reserved);
        if actual == 0 {
            return;
        }
        assert!(
            Arc::ptr_eq(&self.mgr, &dst.mgr),
            "cannot transfer a reservation to a different memory manager"
        );
        let owned = self.reserved - self.debt;
        let moved_debt = actual.saturating_sub(owned);
        self.reserved -= actual;
        dst.reserved = dst.reserved.saturating_add(actual);
        self.mgr.rebook(
            actual,
            (self.kind, self.query_account.as_ref()),
            (dst.kind, dst.query_account.as_ref()),
        );
        if moved_debt > 0 {
            self.debt -= moved_debt;
            let lender = if self.debt == 0 {
                self.lender.take()
            } else {
                self.lender.clone()
            };
            match (&dst.lender, lender) {
                (_, None) => {}
                (Some(existing), Some(lender))
                    if dst.debt > 0 && !Arc::ptr_eq(existing, &lender) =>
                {
                    // Debt to a second workspace is forgiven: the bytes stay charged to `dst`
                    // and return to the manager when it drops; that workspace restores itself.
                    lender.forgive(moved_debt);
                }
                (_, Some(lender)) => {
                    dst.debt += moved_debt;
                    dst.lender = Some(lender);
                }
            }
        }
    }

    /// Release all bytes currently held by this reservation.
    #[inline]
    pub fn release_all(&mut self) {
        let all = self.reserved;
        self.shrink(all);
    }

    /// Transfer all reserved bytes out of `other` into `self` with zero global churn.
    ///
    /// # Panics
    ///
    /// Panics if `other` has reserved bytes against a different manager.
    pub fn absorb(&mut self, other: &mut MemoryReservation) {
        let all = other.reserved;
        other.transfer_to(self, all);
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.release_all();
    }
}

/// Admitted bytes protected for one stage's drains (see [`crate::exec::spill::workspace`]).
///
/// The balance is charged to the manager like a reservation of `kind` and `query_account`.
/// Bytes lent to a reservation keep their global charge and come back on repayment; only
/// [`Self::release_all`], surplus above the target and `Drop` return bytes to the manager.
#[derive(Debug)]
pub(crate) struct LoanPool {
    mgr: Arc<MemoryManager>,
    query_account: Option<Arc<QueryMemoryAccount>>,
    kind: ReservationKind,
    label: &'static str,
    balance: AtomicUsize,
    target: AtomicUsize,
}

impl LoanPool {
    pub(crate) fn new(template: &MemoryReservation, label: &'static str) -> Arc<Self> {
        Arc::new(Self {
            mgr: Arc::clone(&template.mgr),
            query_account: template.query_account.clone(),
            kind: template.kind,
            label,
            balance: AtomicUsize::new(0),
            target: AtomicUsize::new(0),
        })
    }

    #[inline]
    pub(crate) fn manager(&self) -> &Arc<MemoryManager> {
        &self.mgr
    }

    #[inline]
    fn covers_manager(&self, mgr: &Arc<MemoryManager>) -> bool {
        Arc::ptr_eq(&self.mgr, mgr)
    }

    #[inline]
    pub(crate) fn balance(&self) -> usize {
        self.balance.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn target(&self) -> usize {
        self.target.load(Ordering::Acquire)
    }

    pub(crate) fn raise_target(&self, required: usize) {
        self.target.fetch_max(required, Ordering::AcqRel);
    }

    /// Take exactly `bytes` from the balance, or nothing.
    pub(crate) fn try_take(&self, bytes: usize) -> bool {
        let mut cur = self.balance.load(Ordering::Acquire);
        loop {
            if cur < bytes {
                return false;
            }
            match self.balance.compare_exchange_weak(
                cur,
                cur - bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Return lent bytes (already rebooked to this pool's kind and account). Anything above the
    /// target is surplus and goes back to the manager.
    pub(crate) fn give_back(&self, bytes: usize) {
        let after = self.balance.fetch_add(bytes, Ordering::AcqRel) + bytes;
        let target = self.target();
        if after > target {
            self.release(after - target);
        }
    }

    /// Drop the record of `bytes` lent: their charge now belongs to the borrower outright.
    pub(crate) fn forgive(&self, _bytes: usize) {}

    /// Move up to `bytes` that `source` owns outright (not borrowed workspace debt) into the
    /// balance with no global churn: the charge never returns to the manager in between, so no
    /// competitor can take it. Returns the bytes moved.
    pub(crate) fn deposit_from(&self, source: &mut MemoryReservation, bytes: usize) -> usize {
        let moved = bytes.min(source.reserved - source.debt);
        if moved == 0 {
            return 0;
        }
        assert!(
            self.covers_manager(&source.mgr),
            "cannot deposit a reservation of a different memory manager"
        );
        source.reserved -= moved;
        self.mgr.rebook(
            moved,
            (source.kind, source.query_account.as_ref()),
            (self.kind, self.query_account.as_ref()),
        );
        self.balance.fetch_add(moved, Ordering::AcqRel);
        moved
    }

    /// Move `bytes` of the balance, and of the target, into a new pool charged alike.
    pub(crate) fn split_off(&self, bytes: usize, label: &'static str) -> Option<Arc<Self>> {
        if !self.try_take(bytes) {
            return None;
        }
        // Outstanding loans still return here, up to what remains of the target.
        let _ = self
            .target
            .try_update(Ordering::AcqRel, Ordering::Acquire, |target| {
                Some(target.saturating_sub(bytes))
            });
        Some(Arc::new(Self {
            mgr: Arc::clone(&self.mgr),
            query_account: self.query_account.clone(),
            kind: self.kind,
            label,
            balance: AtomicUsize::new(bytes),
            target: AtomicUsize::new(bytes),
        }))
    }

    /// Admit `bytes` from the manager into the balance (no ceiling).
    pub(crate) fn fund(&self, bytes: usize) -> Result<()> {
        self.mgr
            .try_alloc(bytes, usize::MAX, self.label, self.kind)?;
        self.mgr.add_kind(self.kind, bytes);
        if let Some(acct) = &self.query_account {
            acct.add(bytes);
        }
        self.balance.fetch_add(bytes, Ordering::AcqRel);
        Ok(())
    }

    /// Free up to `bytes` of the balance back to the manager.
    fn release(&self, bytes: usize) {
        let mut cur = self.balance.load(Ordering::Acquire);
        let taken = loop {
            let take = bytes.min(cur);
            match self.balance.compare_exchange_weak(
                cur,
                cur - take,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break take,
                Err(actual) => cur = actual,
            }
        };
        if taken == 0 {
            return;
        }
        if let Some(acct) = &self.query_account {
            acct.sub(taken);
        }
        self.mgr.sub_kind(self.kind, taken);
        self.mgr.free(taken);
    }

    /// Release the whole balance and the target. Outstanding loans return to the manager when
    /// their borrowers drop.
    pub(crate) fn release_all(&self) {
        self.target.store(0, Ordering::Release);
        self.release(usize::MAX);
    }
}

impl Drop for LoanPool {
    fn drop(&mut self) {
        self.release_all();
    }
}

/// Packed [`EncodedKeys`] paired with an optional RAII [`MemoryReservation`] keeping its bytes
/// charged independently of any associated [`ExecBatch`].
///
/// Dereferences transparently to [`EncodedKeys`], so callers inspecting keys (`len`, `key_at`,
/// `&*keys`) work unchanged while dropping the paired batch no longer drops the key charge (and
/// dropping the keys immediately frees their charge).
#[derive(Debug, Clone)]
pub struct OwnedEncodedKeys {
    keys: Arc<EncodedKeys>,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl OwnedEncodedKeys {
    /// Wrap uncharged [`EncodedKeys`].
    #[inline]
    pub fn new(keys: EncodedKeys) -> Self {
        Self {
            keys: Arc::new(keys),
            _reservation: None,
        }
    }

    /// Wrap [`EncodedKeys`] together with an exclusively owned reservation covering its bytes.
    #[inline]
    pub(crate) fn with_reservation(keys: EncodedKeys, reservation: MemoryReservation) -> Self {
        let _reservation = (reservation.reserved() > 0).then(|| Arc::new(reservation));
        Self {
            keys: Arc::new(keys),
            _reservation,
        }
    }

    /// Wrap shared `Arc<EncodedKeys>` with an optional shared reservation (e.g., `MemSpineRun`).
    #[inline]
    pub(crate) fn from_arc(
        keys: Arc<EncodedKeys>,
        reservation: Option<Arc<MemoryReservation>>,
    ) -> Self {
        Self {
            keys,
            _reservation: reservation,
        }
    }

    #[inline]
    pub fn as_encoded_keys(&self) -> &EncodedKeys {
        &self.keys
    }

    /// Extract the underlying [`EncodedKeys`] (zero-copy when unshared), dropping any attached
    /// reservation.
    pub fn into_encoded_keys(self) -> EncodedKeys {
        match Arc::try_unwrap(self.keys) {
            Ok(keys) => keys,
            Err(shared) => (*shared).clone(),
        }
    }

    /// Extract the underlying [`EncodedKeys`] together with its exclusively owned reservation
    /// (if unshared). Any still-shared reservation is dropped while cloning `EncodedKeys`.
    pub(crate) fn into_parts(self) -> (EncodedKeys, Option<MemoryReservation>) {
        let keys = match Arc::try_unwrap(self.keys) {
            Ok(keys) => keys,
            Err(shared) => (*shared).clone(),
        };
        let res = self._reservation.and_then(|arc| Arc::try_unwrap(arc).ok());
        (keys, res)
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn reserved_bytes(&self) -> usize {
        self._reservation.as_ref().map_or(0, |r| r.reserved())
    }
}

impl Deref for OwnedEncodedKeys {
    type Target = EncodedKeys;

    #[inline]
    fn deref(&self) -> &EncodedKeys {
        &self.keys
    }
}

impl AsRef<EncodedKeys> for OwnedEncodedKeys {
    #[inline]
    fn as_ref(&self) -> &EncodedKeys {
        &self.keys
    }
}

impl PartialEq<EncodedKeys> for OwnedEncodedKeys {
    fn eq(&self, other: &EncodedKeys) -> bool {
        self.keys.as_ref() == other
    }
}

impl PartialEq<OwnedEncodedKeys> for EncodedKeys {
    fn eq(&self, other: &OwnedEncodedKeys) -> bool {
        self == other.keys.as_ref()
    }
}

impl PartialEq for OwnedEncodedKeys {
    fn eq(&self, other: &Self) -> bool {
        self.keys == other.keys
    }
}

impl Eq for OwnedEncodedKeys {}

impl From<EncodedKeys> for OwnedEncodedKeys {
    fn from(keys: EncodedKeys) -> Self {
        Self::new(keys)
    }
}

#[inline]
pub(crate) fn buffer_backing_allocation(
    buf: &arrow_buffer::Buffer,
) -> Option<(usize, usize, usize)> {
    let cap = buf.capacity();
    let retained = cap.max(buf.ptr_offset().saturating_add(buf.len()));
    if retained == 0 {
        return None;
    }
    let base = (buf.as_ptr() as usize).saturating_sub(buf.ptr_offset());
    Some((base, cap, retained))
}

fn visit_array_memory_dedup(array: &dyn Array, seen_bases: &mut Vec<usize>, bytes: &mut usize) {
    let data = array.to_data();
    let mut visit = |buf: &arrow_buffer::Buffer| {
        if let Some((base, cap, retained)) = buffer_backing_allocation(buf) {
            if seen_bases.contains(&base) {
                *bytes = bytes.saturating_sub(cap);
            } else {
                seen_bases.push(base);
                if cap == 0 {
                    // Externally owned custom allocation (e.g. `MemSpineRun`) reports
                    // `capacity() == 0`; add its actual retained extent once.
                    *bytes = bytes.saturating_add(retained);
                }
            }
        }
    };
    for buf in data.buffers() {
        visit(buf);
    }
    if let Some(nulls) = data.nulls() {
        visit(nulls.buffer());
    }
    for child in data.child_data() {
        visit_array_memory_dedup(
            arrow_array::make_array(child.clone()).as_ref(),
            seen_bases,
            bytes,
        );
    }
}

fn add_array_memory_dedup(array: &dyn Array, seen_bases: &mut Vec<usize>) -> usize {
    let mut bytes = array.get_array_memory_size();
    visit_array_memory_dedup(array, seen_bases, &mut bytes);
    bytes
}

/// Estimate heap memory occupied by a [`RecordBatch`], including variadic byte-view buffers,
/// deduplicating backing allocations shared across columns.
///
/// Returns at least a small fixed floor per non-empty zero-column batch so zero-column rows are
/// still accounted for under tight memory caps.
pub fn record_batch_memory_bytes(batch: &RecordBatch) -> usize {
    let mut seen_bases = Vec::with_capacity(batch.num_columns().saturating_mul(2));
    record_batch_memory_bytes_dedup(batch, &mut seen_bases)
}

/// The memory that `batch` needs besides `others`, with which it may share buffers.
pub(crate) fn added_batch_memory_bytes<'a>(
    batch: &RecordBatch,
    others: impl Iterator<Item = &'a RecordBatch>,
) -> usize {
    let mut seen_bases = Vec::new();
    for other in others {
        record_batch_memory_bytes_dedup(other, &mut seen_bases);
    }
    record_batch_memory_bytes_dedup(batch, &mut seen_bases)
}

fn record_batch_memory_bytes_dedup(batch: &RecordBatch, seen_bases: &mut Vec<usize>) -> usize {
    let mut total = 0usize;
    for col in batch.columns() {
        total = total.saturating_add(add_array_memory_dedup(col.as_ref(), seen_bases));
    }
    if total == 0 && batch.num_rows() > 0 {
        total = batch.num_rows().saturating_mul(8).max(64);
    }
    total
}

/// Estimate heap memory occupied by an [`ExecBatch`] (payload columns plus optional weights),
/// deduplicating shared Arrow backing buffers across columns and weights.
pub fn exec_batch_memory_bytes(batch: &ExecBatch) -> usize {
    let mut seen_bases = Vec::with_capacity(batch.num_columns().saturating_mul(2) + 2);
    let mut total = record_batch_memory_bytes_dedup(&batch.batch, &mut seen_bases);
    if let Some(w) = &batch.weights {
        total = total.saturating_add(add_array_memory_dedup(w, &mut seen_bases));
    }
    total
}

#[cfg(any(test, feature = "test-hooks"))]
#[derive(Default)]
struct AdmissionInjection {
    /// Nonzero admissions on this thread still to pass before the injected refusal.
    remaining: Option<usize>,
    /// Count only admissions with this label towards `remaining`.
    only: Option<&'static str>,
    /// The label of the refused admission, once it fired.
    fired: Option<&'static str>,
    /// Every nonzero admission on this thread, when recording.
    sites: Option<Vec<AdmissionSite>>,
    /// Refuse every admission from the first one with this label onwards.
    deny_from: Option<&'static str>,
    /// The thread's allocation count when the denial started.
    denied_at: Option<u64>,
    /// Admissions refused by the denial.
    denied: usize,
    /// Run an action, such as a cancellation, just before this zero-based nonzero admission.
    act_at: Option<(usize, Box<dyn FnOnce()>)>,
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static ADMISSION_INJECTION: std::cell::RefCell<AdmissionInjection> =
        std::cell::RefCell::new(AdmissionInjection::default());
}

#[cfg(any(test, feature = "test-hooks"))]
fn injected_refusal(label: &'static str) -> bool {
    let action = ADMISSION_INJECTION.with(|slot| {
        let mut state = slot.borrow_mut();
        match state.act_at.as_mut() {
            Some((0, _)) => state.act_at.take().map(|(_, action)| (label, action)),
            Some((remaining, _)) => {
                *remaining -= 1;
                None
            }
            None => None,
        }
    });
    if let Some((label, action)) = action {
        ADMISSION_INJECTION.with(|slot| slot.borrow_mut().fired = Some(label));
        action();
    }
    ADMISSION_INJECTION.with(|slot| {
        let mut state = slot.borrow_mut();
        if let Some(sites) = state.sites.as_mut() {
            let (operator, phase) = crate::exec::spill::workspace::current_scope();
            sites.push(AdmissionSite {
                label,
                operator,
                phase,
            });
        }
        if state.denied_at.is_none() && state.deny_from == Some(label) {
            state.denied_at = Some(crate::test_alloc::thread_alloc_count());
            state.fired = Some(label);
        }
        if state.denied_at.is_some() {
            state.denied += 1;
            return true;
        }
        if state.only.is_some_and(|only| only != label) {
            return false;
        }
        match state.remaining {
            Some(0) => {
                state.remaining = None;
                state.fired = Some(label);
                true
            }
            Some(remaining) => {
                state.remaining = Some(remaining - 1);
                false
            }
            None => false,
        }
    })
}

#[cfg(any(test, feature = "test-hooks"))]
fn with_admission_injection<T>(
    injection: AdmissionInjection,
    run: impl FnOnce() -> T,
) -> (T, AdmissionInjection) {
    struct Restore(Option<AdmissionInjection>);

    impl Drop for Restore {
        fn drop(&mut self) {
            if let Some(previous) = self.0.take() {
                ADMISSION_INJECTION.with(|slot| *slot.borrow_mut() = previous);
            }
        }
    }

    let mut restore = Restore(Some(
        ADMISSION_INJECTION.with(|slot| slot.replace(injection)),
    ));
    let value = run();
    let previous = restore.0.take().unwrap();
    let state = ADMISSION_INJECTION.with(|slot| slot.replace(previous));
    (value, state)
}

/// Run `run` with the `nth` (zero-based) nonzero admission on this thread refused, as if
/// another reservation held every free byte at that instant. Returns the label it refused,
/// or `None` when `run` made fewer admissions. Workspace loans still apply to the refusal.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn refuse_nth_admission<T>(nth: usize, run: impl FnOnce() -> T) -> (T, Option<&'static str>) {
    let injection = AdmissionInjection {
        remaining: Some(nth),
        ..AdmissionInjection::default()
    };
    let (value, state) = with_admission_injection(injection, run);
    (value, state.fired)
}

/// Like [`refuse_nth_admission`], counting only admissions labelled `label`. Returns whether
/// the refusal fired. Partition seeds can move other admissions between runs of one query.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn refuse_nth_labelled<T>(
    label: &'static str,
    nth: usize,
    run: impl FnOnce() -> T,
) -> (T, bool) {
    let injection = AdmissionInjection {
        remaining: Some(nth),
        only: Some(label),
        ..AdmissionInjection::default()
    };
    let (value, state) = with_admission_injection(injection, run);
    (value, state.fired.is_some())
}

/// Outcome of [`deny_from_label`].
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HardDenial {
    /// Admissions refused from the first labelled one onwards.
    pub(crate) refusals: usize,
    /// Heap allocations this thread made between the first refusal and the end of `run`.
    pub(crate) allocations_after: u64,
}

/// Run `run` as if every byte became unavailable at its first nonzero admission labelled
/// `label`: that admission and all later ones on this thread are refused. Returns `None`
/// when no such admission happened. Workspace loans still apply to the refusals.
#[cfg(test)]
pub(crate) fn deny_from_label<T>(
    label: &'static str,
    run: impl FnOnce() -> T,
) -> (T, Option<HardDenial>) {
    let injection = AdmissionInjection {
        deny_from: Some(label),
        ..AdmissionInjection::default()
    };
    let allocations = crate::test_alloc::AllocScope::start();
    let (value, state) = with_admission_injection(injection, run);
    let end = crate::test_alloc::thread_alloc_count();
    drop(allocations);
    let denial = state.denied_at.map(|start| HardDenial {
        refusals: state.denied,
        allocations_after: end - start,
    });
    (value, denial)
}

/// Run `run`, calling `action` just before its `nth` (zero-based) nonzero admission on this
/// thread. The admission itself proceeds. Returns the label of that admission, or `None`
/// when `run` made fewer admissions.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn act_at_nth_admission<T>(
    nth: usize,
    action: impl FnOnce() + 'static,
    run: impl FnOnce() -> T,
) -> (T, Option<&'static str>) {
    let injection = AdmissionInjection {
        act_at: Some((nth, Box::new(action))),
        ..AdmissionInjection::default()
    };
    let (value, state) = with_admission_injection(injection, run);
    (value, state.fired)
}

/// One recorded admission: its reservation label and the scope it ran in.
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AdmissionSite {
    pub(crate) label: &'static str,
    pub(crate) operator: &'static str,
    pub(crate) phase: &'static str,
}

/// Run `run` and return its nonzero admissions on this thread, in order.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn record_admission_sites<T>(run: impl FnOnce() -> T) -> (T, Vec<AdmissionSite>) {
    let injection = AdmissionInjection {
        sites: Some(Vec::new()),
        ..AdmissionInjection::default()
    };
    let (value, state) = with_admission_injection(injection, run);
    (value, state.sites.unwrap_or_default())
}

/// Run `run` and return the labels of its nonzero admissions on this thread, in order.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn record_admission_labels<T>(run: impl FnOnce() -> T) -> (T, Vec<&'static str>) {
    let (value, sites) = record_admission_sites(run);
    (value, sites.into_iter().map(|site| site.label).collect())
}

/// Independent live backing-allocation report constructed directly from Arrow `Buffer` and
/// `EncodedKeys` backing pointers without consulting `MemoryManager` or `MemoryReservation`.
#[cfg(test)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LiveAllocReport {
    pub(crate) distinct_allocations: usize,
    pub(crate) total_backing_bytes: usize,
    pub(crate) total_logical_bytes: usize,
}

#[cfg(test)]
pub(crate) fn inspect_live_allocations(
    batches: &[&ExecBatch],
    keys: &[&EncodedKeys],
) -> LiveAllocReport {
    use std::collections::HashMap;
    let mut allocs: HashMap<usize, usize> = HashMap::new();
    let mut logical = 0usize;

    fn record_array(arr: &dyn Array, allocs: &mut HashMap<usize, usize>) {
        let data = arr.to_data();
        for buf in data.buffers() {
            if let Some((base, _, retained)) = buffer_backing_allocation(buf) {
                allocs
                    .entry(base)
                    .and_modify(|prev| *prev = (*prev).max(retained))
                    .or_insert(retained);
            }
        }
        if let Some(nulls) = data.nulls()
            && let Some((base, _, retained)) = buffer_backing_allocation(nulls.buffer())
        {
            allocs
                .entry(base)
                .and_modify(|prev| *prev = (*prev).max(retained))
                .or_insert(retained);
        }
        for child in data.child_data() {
            record_array(arrow_array::make_array(child.clone()).as_ref(), allocs);
        }
    }

    for eb in batches {
        logical = logical.saturating_add(logical_exec_batch_bytes(eb));
        for col in eb.batch.columns() {
            record_array(col.as_ref(), &mut allocs);
        }
        if let Some(w) = &eb.weights {
            record_array(w, &mut allocs);
        }
    }
    for k in keys {
        let off_cap = k.offsets.capacity().saturating_mul(4);
        if off_cap > 0 {
            let base = k.offsets.as_ptr() as usize;
            allocs
                .entry(base)
                .and_modify(|prev| *prev = (*prev).max(off_cap))
                .or_insert(off_cap);
        }
        let byte_cap = k.bytes.capacity();
        if byte_cap > 0 {
            let base = k.bytes.as_ptr() as usize;
            allocs
                .entry(base)
                .and_modify(|prev| *prev = (*prev).max(byte_cap))
                .or_insert(byte_cap);
        }
        logical = logical.saturating_add(k.offsets.len().saturating_mul(4) + k.bytes.len());
    }

    LiveAllocReport {
        distinct_allocations: allocs.len(),
        total_backing_bytes: allocs.values().copied().sum(),
        total_logical_bytes: logical,
    }
}

/// Logical heap bytes occupied by `array`'s visible rows, ignoring parent capacity retained by
/// zero-copy Arrow slices or sparse variadic `ByteView` buffers.
pub(crate) fn logical_array_bytes(array: &dyn Array) -> usize {
    fn view_bytes<T: ByteViewType>(array: &GenericByteViewArray<T>) -> usize {
        let null_bytes = if array.nulls().is_some() {
            array.len().div_ceil(8)
        } else {
            0
        };
        array
            .len()
            .saturating_mul(size_of::<u128>())
            .saturating_add(array.total_buffer_bytes_used())
            .saturating_add(null_bytes)
    }
    match array.data_type() {
        ArrowDataType::Utf8View => view_bytes(array.as_string_view()),
        ArrowDataType::BinaryView => view_bytes(array.as_binary_view()),
        ArrowDataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<arrow_array::ListArray>()
                .unwrap();
            let offset_bytes = list
                .len()
                .saturating_add(1)
                .saturating_mul(size_of::<i32>());
            let null_bytes = if list.nulls().is_some() {
                list.len().div_ceil(8)
            } else {
                0
            };
            let child_bytes = if list.is_empty() {
                0
            } else {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                if end > start {
                    logical_array_bytes(list.values().slice(start, end - start).as_ref())
                } else {
                    0
                }
            };
            offset_bytes
                .saturating_add(null_bytes)
                .saturating_add(child_bytes)
        }
        _ => array
            .to_data()
            .get_slice_memory_size()
            .unwrap_or_else(|_| array.get_array_memory_size()),
    }
}

/// Logical heap bytes occupied by `batch`'s rows, ignoring parent capacity retained by slices.
pub(crate) fn logical_record_batch_bytes(batch: &RecordBatch) -> usize {
    let mut total = 0usize;
    for col in batch.columns() {
        total = total.saturating_add(logical_array_bytes(col.as_ref()));
    }
    if total == 0 && batch.num_rows() > 0 {
        total = batch.num_rows().saturating_mul(8).max(64);
    }
    total
}

/// Logical heap bytes occupied by `batch` (payload columns plus optional weights), ignoring
/// oversized parent allocations retained by slices.
pub(crate) fn logical_exec_batch_bytes(batch: &ExecBatch) -> usize {
    let mut total = logical_record_batch_bytes(&batch.batch);
    if let Some(w) = &batch.weights {
        total = total.saturating_add(logical_array_bytes(w));
    }
    total
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
    use arrow_array::{Int64Array, RecordBatch, RecordBatchOptions};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;

    #[test]
    fn spill_pressure_starts_above_the_configured_trigger() {
        let mgr = Arc::new(MemoryManager::new(1_000_000, 0.001));
        assert_eq!(mgr.spill_trigger_bytes(), 1000);
        let mut res = mgr.reserve("trigger boundary", None);

        assert_eq!(res.try_grow(999).unwrap(), MemoryPressure::Ok);
        assert_eq!(res.try_grow(1).unwrap(), MemoryPressure::Ok);
        assert_eq!(res.try_grow(0).unwrap(), MemoryPressure::Ok);
        assert!(!mgr.should_spill());
        assert_eq!(res.try_grow(1).unwrap(), MemoryPressure::ShouldSpill);
        assert!(mgr.should_spill());
        assert_eq!(res.resize(1000).unwrap(), MemoryPressure::Ok);
    }

    #[test]
    fn the_views_of_a_user_share_a_pool_and_charge_global_budget_lazily() {
        let budget = Arc::new(ViewMemoryBudget::new(250, 100));
        let of = |user: u32, limit| budget.memory_for_view(Some(UserId(user)), limit);
        let first = Arc::new(of(1, 60).unwrap());
        let second = Arc::new(of(1, 1000).unwrap());
        assert_eq!((first.limit_bytes(), second.limit_bytes()), (60, 100));
        assert_eq!(first.scope(), MemoryLimitScope::View);
        assert_eq!(
            first.user_pool().unwrap().scope(),
            MemoryLimitScope::UserViewPool
        );
        // Lazy accounting: creating views reserves 0 bytes until they actually allocate.
        assert_eq!(budget.used_bytes(), 0);
        let mut a = first.reserve("a", None);
        let mut b = second.reserve("b", None);
        a.try_grow(50).unwrap();
        b.try_grow(40).unwrap();
        assert_eq!(budget.used_bytes(), 90);
        assert_eq!(first.shortfall(10), None);
        assert_eq!(first.shortfall(11), Some((61, 60, MemoryLimitScope::View)));
        assert_eq!(
            second.shortfall(11),
            Some((101, 100, MemoryLimitScope::UserViewPool))
        );
        assert!(second.has_limit(100) && first.has_limit(60) && !first.has_limit(70));
        // The error carries the exact limit and scope that refused. Nothing in the pool spills.
        let refused = |res: &mut MemoryReservation, n| match res.try_grow(n) {
            Err(Error::MemoryLimitExceeded {
                requested,
                limit,
                scope,
            }) => (requested, limit, scope),
            other => panic!("{other:?}"),
        };
        assert_eq!(refused(&mut a, 11), (61, 60, MemoryLimitScope::View));
        assert_eq!(
            refused(&mut b, 11),
            (101, 100, MemoryLimitScope::UserViewPool)
        );
        // Also if there would be room.
        for (memory, expected) in [
            (&first, (51, 60, MemoryLimitScope::View)),
            (&second, (91, 100, MemoryLimitScope::UserViewPool)),
        ] {
            let error = memory.refusal(1);
            assert!(
                matches!(
                    error,
                    Error::MemoryLimitExceeded {
                        requested,
                        limit,
                        scope,
                    } if (requested, limit, scope) == expected
                ),
                "{error:?}"
            );
        }
        assert_eq!(b.try_grow(10).unwrap(), MemoryPressure::Ok);
        assert_eq!(budget.used_bytes(), 100);
        let full = ViewPoolStats {
            limit_bytes: 100,
            used_bytes: 100,
            peak_bytes: 100,
        };
        assert_eq!(budget.user_pools(), [full]);

        // Many users and host views can exist concurrently within the global budget as long as
        // actual live reservations fit; exceeding the global budget reports `GlobalViewPool`.
        let u2 = Arc::new(of(2, 100).unwrap());
        let u3 = Arc::new(of(3, 100).unwrap());
        let host = Arc::new(budget.memory_for_view(None, 100).unwrap());
        assert!(host.user_pool().is_none());
        let mut r2 = u2.reserve("u2", None);
        let mut r3 = u3.reserve("u3", None);
        let mut rh = host.reserve("host", None);
        r2.try_grow(80).unwrap();
        rh.try_grow(50).unwrap();
        assert_eq!(budget.used_bytes(), 230);
        // u3 fits in its own 100-byte view and 100-byte user pool, so GlobalViewPool refuses.
        assert_eq!(
            refused(&mut r3, 21),
            (251, 250, MemoryLimitScope::GlobalViewPool)
        );
        assert_eq!(
            u3.shortfall(21),
            Some((251, 250, MemoryLimitScope::GlobalViewPool))
        );
        assert!(matches!(
            u3.refusal(1),
            Error::MemoryLimitExceeded {
                requested: 231,
                limit: 250,
                scope: MemoryLimitScope::GlobalViewPool,
            }
        ));
        r3.try_grow(20).unwrap();
        assert_eq!(budget.used_bytes(), 250);

        drop((r2, r3, rh, u2, u3, host, first, second, a));
        assert_eq!(budget.used_bytes(), 50, "a reservation is left");
        drop(b);
        assert_eq!(budget.used_bytes(), 0);
        assert!(budget.user_pools().is_empty());
    }

    /// Between the last use of a pool and the drop of its cleanup guard, a new view may ask for
    /// one concurrently.
    #[test]
    fn a_pool_that_is_given_back_can_be_claimed_at_the_same_time() {
        let budget = Arc::new(ViewMemoryBudget::new(100, 100));
        let start = Barrier::new(4);
        thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..20_000 {
                        let view = budget.memory_for_view(Some(UserId(1)), 100).unwrap();
                        assert!(view.user_pool().is_some());
                        budget.user_pools();
                        drop(view);
                    }
                });
            }
        });
        assert_eq!(budget.used_bytes(), 0);
        assert!(budget.user_pools().is_empty());
    }

    #[test]
    fn memory_manager_enforces_limit_trigger_and_drop_cleanup() {
        let mgr = Arc::new(MemoryManager::new(1000, 0.75));
        assert_eq!(mgr.limit_bytes(), 1000);
        assert_eq!(mgr.spill_trigger_bytes(), 750);
        assert_eq!(mgr.used_bytes(), 0);

        let acct = Arc::new(QueryMemoryAccount::new());
        {
            let mut r1 = mgr.reserve("r1", Some(Arc::clone(&acct)));
            assert_eq!(r1.try_grow(500).unwrap(), MemoryPressure::Ok);
            assert_eq!(mgr.used_bytes(), 500);
            assert_eq!(acct.used_bytes(), 500);

            assert_eq!(r1.try_grow(300).unwrap(), MemoryPressure::ShouldSpill);
            assert_eq!(mgr.used_bytes(), 800);
            assert_eq!(mgr.peak_bytes(), 800);
            assert_eq!(acct.peak_bytes(), 800);

            let err = r1.try_grow(201).unwrap_err();
            assert!(matches!(
                err,
                Error::MemoryLimitExceeded {
                    requested: 1001,
                    limit: 1000,
                    scope: MemoryLimitScope::Global,
                }
            ));
            // Failed try_grow must not corrupt tracked usage.
            assert_eq!(r1.reserved(), 800);
            assert_eq!(mgr.used_bytes(), 800);

            r1.shrink(300);
            assert_eq!(mgr.used_bytes(), 500);
            assert_eq!(acct.used_bytes(), 500);
        }
        // Drop releases all remaining bytes cleanly.
        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!(acct.used_bytes(), 0);
        assert_eq!(mgr.peak_bytes(), 800);
        assert_eq!(acct.peak_bytes(), 800);
    }

    #[test]
    fn concurrent_queries_have_isolated_query_peaks_under_shared_limit() {
        let mgr = Arc::new(MemoryManager::new(1000, 0.8));
        let queries = [
            Arc::new(QueryMemoryAccount::new()),
            Arc::new(QueryMemoryAccount::new()),
        ];
        let attempt = Barrier::new(2);
        let shrink = Barrier::new(2);
        let outcomes = thread::scope(|scope| {
            let workers = queries.each_ref().map(|query| {
                let mut reservation = mgr.reserve("query", Some(Arc::clone(query)));
                let attempt = &attempt;
                let shrink = &shrink;
                scope.spawn(move || {
                    let initial = reservation.try_grow(400);
                    attempt.wait();
                    let extra = reservation.try_grow(200);
                    let admitted = reservation.reserved();
                    shrink.wait();
                    reservation.shrink(100);
                    (initial, extra, admitted, reservation.reserved())
                })
            });
            workers.map(|worker| worker.join().unwrap())
        });

        let mut peaks = Vec::new();
        for (query, (initial, extra, admitted, remaining)) in queries.iter().zip(outcomes) {
            assert_eq!(initial.unwrap(), MemoryPressure::Ok);
            match extra {
                Ok(MemoryPressure::ShouldSpill) => assert_eq!(admitted, 600),
                Err(Error::MemoryLimitExceeded {
                    requested: 1200,
                    limit: 1000,
                    scope: MemoryLimitScope::Global,
                }) => {
                    assert_eq!(admitted, 400);
                }
                other => panic!("unexpected outcome under contention: {other:?}"),
            }
            assert_eq!(remaining, admitted - 100);
            assert_eq!(query.used_bytes(), 0);
            assert_eq!(query.peak_bytes(), admitted);
            peaks.push(admitted);
        }
        peaks.sort_unstable();
        assert_eq!(peaks, [400, 600]);
        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!(mgr.peak_bytes(), 1000);
    }

    #[test]
    fn concurrent_same_query_handoffs_keep_peak_within_budget() {
        let mgr = Arc::new(MemoryManager::new(1, 1.0));
        let acct = Arc::new(QueryMemoryAccount::new());
        let handoff = Barrier::new(2);
        let mut releasing = mgr.reserve("releasing", Some(Arc::clone(&acct)));
        let mut acquiring = mgr.reserve("acquiring", Some(Arc::clone(&acct)));

        thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..1024 {
                    releasing.try_grow(1).unwrap();
                    handoff.wait();
                    releasing.release_all();
                    handoff.wait();
                }
            });
            for _ in 0..1024 {
                handoff.wait();
                while acquiring.try_grow(1).is_err() {
                    std::hint::spin_loop();
                }
                acquiring.release_all();
                handoff.wait();
            }
        });

        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!(acct.used_bytes(), 0);
        assert_eq!(mgr.peak_bytes(), 1);
        assert_eq!(acct.peak_bytes(), 1);
    }

    #[test]
    fn split_reservation_preserves_global_and_query_charges() {
        let memory = Arc::new(MemoryManager::new(100, 1.0));
        let query = Arc::new(QueryMemoryAccount::new());
        let mut original = memory.reserve("test_split", Some(Arc::clone(&query)));
        original.try_grow(100).unwrap();
        let part = original.split_off(60);
        assert_eq!(original.reserved(), 40);
        assert_eq!(part.reserved(), 60);
        assert_eq!(memory.used_bytes(), 100);
        assert_eq!(query.used_bytes(), 100);
        drop(original);
        assert_eq!(memory.used_bytes(), 60);
        assert_eq!(query.used_bytes(), 60);
        drop(part);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(query.used_bytes(), 0);
    }

    #[test]
    fn absorb_rejects_cross_manager_transfer_without_changing_charges() {
        let dst_mgr = Arc::new(MemoryManager::new(100, 1.0));
        let src_mgr = Arc::new(MemoryManager::new(100, 1.0));
        let dst_acct = Arc::new(QueryMemoryAccount::new());
        let src_acct = Arc::new(QueryMemoryAccount::new());
        let mut dst = dst_mgr.reserve("dst", Some(Arc::clone(&dst_acct)));
        let mut src = src_mgr.reserve("src", Some(Arc::clone(&src_acct)));
        dst.try_grow(11).unwrap();
        src.try_grow(13).unwrap();

        assert!(catch_unwind(AssertUnwindSafe(|| dst.absorb(&mut src))).is_err());
        assert_eq!(dst.reserved(), 11);
        assert_eq!(src.reserved(), 13);
        assert_eq!(dst_mgr.used_bytes(), 11);
        assert_eq!(src_mgr.used_bytes(), 13);
        assert_eq!(dst_acct.used_bytes(), 11);
        assert_eq!(src_acct.used_bytes(), 13);
        drop((dst, src));
        assert_eq!(dst_mgr.used_bytes(), 0);
        assert_eq!(src_mgr.used_bytes(), 0);
        assert_eq!(dst_acct.used_bytes(), 0);
        assert_eq!(src_acct.used_bytes(), 0);
    }

    #[test]
    fn exec_batch_memory_bytes_counts_long_string_views_and_weights() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("s", ArrowDataType::Utf8View, true),
        ]));
        let ids = Arc::new(Int64Array::from((0..100).collect::<Vec<i64>>()));
        let mut sb = StringViewBuilder::new();
        let long_str = "x".repeat(512);
        for _ in 0..100 {
            sb.append_value(&long_str);
        }
        let rb = RecordBatch::try_new(schema, vec![ids, Arc::new(sb.finish())]).unwrap();
        let unweighted = ExecBatch::new(rb.clone());
        let mem_u = exec_batch_memory_bytes(&unweighted);
        assert!(
            mem_u >= 51_200,
            "expected StringView out-of-line data buffers to be counted, got {mem_u}"
        );
        let weighted = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 100])).unwrap();
        let mem_w = exec_batch_memory_bytes(&weighted);
        assert!(mem_w >= mem_u + 800);
    }

    /// Long texts are not copied when batches are put together, so they count once.
    #[test]
    fn a_batch_of_shared_texts_adds_little_memory() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "s",
            arrow_schema::DataType::Utf8View,
            false,
        )]));
        let texts =
            arrow_array::StringViewArray::from_iter_values((0..100).map(|_| "x".repeat(10_000)));
        let all = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(texts)]).unwrap();
        let parts = [all.slice(0, 2), all.slice(50, 2)];
        let both = arrow_select::concat::concat_batches(&schema, &parts).unwrap();
        assert!(record_batch_memory_bytes(&both) > 1_000_000);
        let added = added_batch_memory_bytes(&both, parts.iter());
        assert!(added < 10_000, "{added}");
        assert!(added_batch_memory_bytes(&both, std::iter::empty()) > 1_000_000);
    }

    #[test]
    fn exec_batch_memory_bytes_counts_binary_views_and_zero_column_rows() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "b",
            ArrowDataType::BinaryView,
            true,
        )]));
        let mut builder = BinaryViewBuilder::new();
        for _ in 0..10 {
            builder.append_value([0xff; 512]);
        }
        builder.append_null();
        let values = builder.finish();
        assert!(values.get_array_memory_size() >= 512 * 10);
        let rb = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
        assert_eq!(
            record_batch_memory_bytes(&rb),
            rb.column(0).get_array_memory_size()
        );

        let schema = Arc::new(Schema::empty());
        for (rows, expected) in [(0, 0), (1, 64), (100, 800)] {
            let options = RecordBatchOptions::new().with_row_count(Some(rows));
            let rb =
                RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options).unwrap();
            assert_eq!(record_batch_memory_bytes(&rb), expected);
            let weights = Int64Array::from(vec![1; rows]);
            let weight_bytes = weights.get_array_memory_size();
            let batch = ExecBatch::with_weights(rb, weights).unwrap();
            assert_eq!(exec_batch_memory_bytes(&batch), expected + weight_bytes);
        }
    }

    #[test]
    fn admission_ceiling_is_inherited_atomic_and_leaves_headroom_to_others() {
        const CEILING: usize = 64 * 1024;
        let mgr = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
        let template = mgr.reserve("staging", None).with_admission_ceiling(CEILING);

        // Eight workers race 1 KiB admissions from siblings until refused: together they
        // reach the ceiling exactly and never pass it, even transiently.
        let held: Vec<MemoryReservation> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        let mut res = template.sibling("worker");
                        while res.try_grow(1024).is_ok() {}
                        res
                    })
                })
                .collect();
            workers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        assert_eq!(
            held.iter().map(MemoryReservation::reserved).sum::<usize>(),
            CEILING
        );
        assert_eq!(mgr.used_bytes(), CEILING);
        assert_eq!(mgr.peak_bytes(), CEILING);

        // A refusal reports the hard limit (never the soft ceiling), is traced as a ceiling
        // refusal, and changes nothing; split-off parts keep the ceiling.
        let mut late = held[0].sibling("late");
        assert!(matches!(
            late.try_grow(1),
            Err(Error::MemoryLimitExceeded {
                limit: 1_048_576,
                ..
            })
        ));
        let refusal = *mgr.admission_trace().last().unwrap();
        assert_eq!(refusal.cause, RefusalCause::Ceiling);
        assert_eq!((refusal.ceiling, refusal.hard_limit), (CEILING, 1_048_576));
        assert_eq!(late.reserved(), 0);
        assert_eq!(mgr.used_bytes(), CEILING);

        // Reservations without a ceiling, such as spill writers, still use the headroom.
        let mut writer = mgr.reserve("spill_writer", None);
        writer.try_grow(512 * 1024).unwrap();
        drop(held);
        drop(writer);
        assert_eq!(mgr.used_bytes(), 0);
    }
}
