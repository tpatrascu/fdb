//! Spill progress primitives (A1.2): protected drain workspaces, combined admission plans and a
//! bounded admission trace.
//!
//! # Contract
//!
//! A stage that retains spillable state must first protect enough memory to release an
//! independently owned unit of that state, even if another user of the same [`MemoryManager`]
//! claims every remaining byte immediately afterwards. A [`SpillWorkspace`] holds that protected
//! capacity in a [`LoanPool`]. While a drain runs inside [`SpillWorkspace::drain`], every
//! reservation on the draining thread whose global admission is refused borrows the shortfall
//! from the pool instead of failing. Borrowed bytes stay charged to the manager throughout and
//! return to the pool (not to the manager) when the borrowing reservation shrinks or drops, so
//! the next drain of the same stage finds the workspace intact. Larger optional requests that the
//! pool cannot cover still fail and callers fall back to smaller units: only the minimum path is
//! guaranteed, and its sizing is checked by tests through [`AdmissionOutcome::InvariantViolation`]
//! trace events.
//!
//! Nothing here grants bytes from a snapshot of `available_bytes()`; every protected byte is an
//! admitted charge.

use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{Error, Result};
use crate::exec::spill::memory::{LoanPool, MemoryManager, MemoryReservation, ReservationKind};

// =========================================================================
// Admission trace
// =========================================================================

/// Number of events retained per [`MemoryManager`]. The ring is preallocated at construction so
/// recording never allocates, including on the refusal path.
pub const ADMISSION_TRACE_CAPACITY: usize = 256;

/// Classified result of one traced admission decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionOutcome {
    /// The manager refused a growth request. Whether the caller recovers is recorded separately.
    Refused,
    /// A refused request was covered by a protected drain workspace instead.
    Loaned,
    /// An optional optimization (larger chunk, Bloom filter, speculative capacity) was refused
    /// and the caller continued without it.
    OptionalRefused,
    /// The caller recovered from a refusal through its fallback (spill, split, retry).
    FallbackSucceeded,
    /// The refusal was returned to the user as an error.
    Terminal,
    /// A minimum drain path found its protected workspace short. Workspace sizing is wrong.
    InvariantViolation,
}

/// Why an admission was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalCause {
    /// Not refused.
    None,
    /// A local byte cap of the stage (not the manager) declined the request.
    LocalPolicy,
    /// The reservation's admission ceiling declined it below the hard limit.
    Ceiling,
    /// The database-wide hard limit declined it.
    HardLimit,
    /// All participating query workers answered the relief request.
    NoRelief,
    /// The request overflowed `usize` arithmetic.
    Overflow,
    /// A protected workspace held fewer bytes than the loan requested.
    ShortLoan,
}

/// One admission decision. All fields are plain values so recording never allocates.
#[derive(Debug, Clone, Copy)]
pub struct AdmissionEvent {
    /// Monotonic sequence number within the manager.
    pub seq: u64,
    pub operator: &'static str,
    pub phase: &'static str,
    /// Reservation label.
    pub label: &'static str,
    pub kind: ReservationKind,
    /// Pipeline worker index (`u32::MAX` outside a pipeline worker).
    pub worker: u32,
    pub partition_seed: u64,
    pub partition_depth: u32,
    /// Additional bytes requested.
    pub requested: usize,
    /// Manager usage observed when the decision was made.
    pub observed_used: usize,
    /// Effective admission bound (the ceiling when one applies, else the hard limit).
    pub ceiling: usize,
    pub hard_limit: usize,
    /// Protected workspace bytes available to the thread at the time (0 outside a drain).
    pub protected: usize,
    /// Workers that acknowledged this relief generation.
    pub relief_acknowledged: u32,
    pub outcome: AdmissionOutcome,
    pub cause: RefusalCause,
}

impl AdmissionEvent {
    const EMPTY: Self = Self {
        seq: 0,
        operator: "",
        phase: "",
        label: "",
        kind: ReservationKind::Olap,
        worker: u32::MAX,
        partition_seed: 0,
        partition_depth: 0,
        requested: 0,
        observed_used: 0,
        ceiling: 0,
        hard_limit: 0,
        protected: 0,
        relief_acknowledged: 0,
        outcome: AdmissionOutcome::Refused,
        cause: RefusalCause::None,
    };
}

struct TraceRing {
    slots: Box<[AdmissionEvent]>,
    next: usize,
    len: usize,
}

/// Bounded, preallocated ring of [`AdmissionEvent`]s shared by every worker of every query that
/// uses one [`MemoryManager`]. Events carry the worker and operator so concurrent queries remain
/// distinguishable.
pub(crate) struct AdmissionTrace {
    ring: Mutex<TraceRing>,
    seq: AtomicU64,
    counts: [AtomicU64; 6],
}

impl std::fmt::Debug for AdmissionTrace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionTrace")
            .field("recorded", &self.seq.load(Ordering::Relaxed))
            .finish()
    }
}

fn outcome_slot(outcome: AdmissionOutcome) -> usize {
    match outcome {
        AdmissionOutcome::Refused => 0,
        AdmissionOutcome::Loaned => 1,
        AdmissionOutcome::OptionalRefused => 2,
        AdmissionOutcome::FallbackSucceeded => 3,
        AdmissionOutcome::Terminal => 4,
        AdmissionOutcome::InvariantViolation => 5,
    }
}

impl AdmissionTrace {
    pub(crate) fn new() -> Self {
        Self {
            ring: Mutex::new(TraceRing {
                slots: vec![AdmissionEvent::EMPTY; ADMISSION_TRACE_CAPACITY].into_boxed_slice(),
                next: 0,
                len: 0,
            }),
            seq: AtomicU64::new(0),
            counts: Default::default(),
        }
    }

    /// Record an event, filling context fields from the calling thread's [`admission_scope`].
    /// Never allocates.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record(
        &self,
        label: &'static str,
        kind: ReservationKind,
        requested: usize,
        observed_used: usize,
        ceiling: usize,
        hard_limit: usize,
        outcome: AdmissionOutcome,
        cause: RefusalCause,
    ) {
        let ctx = CONTEXT.with(Cell::get);
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        self.counts[outcome_slot(outcome)].fetch_add(1, Ordering::Relaxed);
        let event = AdmissionEvent {
            seq,
            operator: ctx.operator,
            phase: ctx.phase,
            label,
            kind,
            worker: ctx.worker,
            partition_seed: ctx.partition_seed,
            partition_depth: ctx.partition_depth,
            requested,
            observed_used,
            ceiling,
            hard_limit,
            protected: active_loan_balance(),
            relief_acknowledged: ctx.relief_acknowledged,
            outcome,
            cause,
        };
        let Ok(mut ring) = self.ring.lock() else {
            return;
        };
        let cap = ring.slots.len();
        let slot = ring.next;
        ring.slots[slot] = event;
        ring.next = (slot + 1) % cap;
        ring.len = (ring.len + 1).min(cap);
    }

    /// Copy of the retained events, oldest first.
    pub(crate) fn snapshot(&self) -> Vec<AdmissionEvent> {
        let ring = self.ring.lock().unwrap();
        let cap = ring.slots.len();
        let start = (ring.next + cap - ring.len) % cap;
        (0..ring.len)
            .map(|i| ring.slots[(start + i) % cap])
            .collect()
    }

    /// Total events ever recorded with `outcome` (including those evicted from the ring).
    pub(crate) fn count(&self, outcome: AdmissionOutcome) -> u64 {
        self.counts[outcome_slot(outcome)].load(Ordering::Relaxed)
    }

    pub(crate) fn clear(&self) {
        let mut ring = self.ring.lock().unwrap();
        ring.next = 0;
        ring.len = 0;
        for count in &self.counts {
            count.store(0, Ordering::Relaxed);
        }
    }
}

// =========================================================================
// Thread-local trace context
// =========================================================================

#[derive(Clone, Copy)]
struct TraceContext {
    operator: &'static str,
    phase: &'static str,
    worker: u32,
    partition_seed: u64,
    partition_depth: u32,
    relief_acknowledged: u32,
}

thread_local! {
    static CONTEXT: Cell<TraceContext> = const {
        Cell::new(TraceContext {
            operator: "",
            phase: "",
            worker: u32::MAX,
            partition_seed: 0,
            partition_depth: 0,
            relief_acknowledged: 0,
        })
    };
}

/// Restores the previous thread trace context on drop.
#[must_use = "the scope ends when the guard drops"]
pub(crate) struct TraceScope {
    prev: TraceContext,
}

impl Drop for TraceScope {
    fn drop(&mut self) {
        CONTEXT.with(|c| c.set(self.prev));
    }
}

/// Attribute admission events on this thread to `operator` / `phase` until the guard drops.
pub(crate) fn admission_scope(operator: &'static str, phase: &'static str) -> TraceScope {
    CONTEXT.with(|c| {
        let prev = c.get();
        c.set(TraceContext {
            operator,
            phase,
            ..prev
        });
        TraceScope { prev }
    })
}

/// The operator and phase admissions on this thread are currently attributed to.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn current_scope() -> (&'static str, &'static str) {
    CONTEXT.with(|c| {
        let context = c.get();
        (context.operator, context.phase)
    })
}

/// Attribute admission events on this thread to `phase` of the current operator.
pub(crate) fn phase_scope(phase: &'static str) -> TraceScope {
    CONTEXT.with(|c| {
        let prev = c.get();
        c.set(TraceContext { phase, ..prev });
        TraceScope { prev }
    })
}

/// Attribute admission events on this thread to a radix partition seed and depth.
pub(crate) fn partition_scope(seed: u64, depth: u32) -> TraceScope {
    CONTEXT.with(|c| {
        let prev = c.get();
        c.set(TraceContext {
            partition_seed: seed,
            partition_depth: depth,
            ..prev
        });
        TraceScope { prev }
    })
}

pub(crate) fn relief_scope(relief_acknowledged: u32) -> TraceScope {
    CONTEXT.with(|c| {
        let prev = c.get();
        c.set(TraceContext {
            relief_acknowledged,
            ..prev
        });
        TraceScope { prev }
    })
}

/// Tag this thread as pipeline worker `worker` for admission tracing.
pub(crate) fn set_trace_worker(worker: u32) {
    CONTEXT.with(|c| {
        let mut ctx = c.get();
        ctx.worker = worker;
        c.set(ctx);
    });
}

// =========================================================================
// Active drain loans
// =========================================================================

const MAX_NESTED_LOANS: usize = 4;

/// Reservation labels a drain lends to; `None` lends to every reservation on the thread.
pub(crate) type LoanLabels = Option<&'static [&'static str]>;

type LoanSlot = Option<(Arc<LoanPool>, LoanLabels)>;

thread_local! {
    /// Protected pools lent to refused admissions on this thread, innermost last. A nested drain
    /// (aggregate -> radix -> run writer) keeps the outer loan reachable.
    static ACTIVE_LOANS: RefCell<[LoanSlot; MAX_NESTED_LOANS]> =
        const { RefCell::new([None, None, None, None]) };
    static ACTIVE_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Ends a drain loan on drop, restoring the outer loan stack.
#[must_use = "the loan ends when the guard drops"]
pub(crate) struct LoanGuard {
    depth: usize,
    _not_send: std::marker::PhantomData<*const ()>,
}

impl Drop for LoanGuard {
    fn drop(&mut self) {
        ACTIVE_LOANS.with(|loans| {
            if self.depth < MAX_NESTED_LOANS {
                loans.borrow_mut()[self.depth] = None;
            }
        });
        ACTIVE_DEPTH.with(|d| d.set(self.depth));
    }
}

fn push_loan(pool: &Arc<LoanPool>, labels: LoanLabels) -> LoanGuard {
    let depth = ACTIVE_DEPTH.with(Cell::get);
    if depth < MAX_NESTED_LOANS {
        ACTIVE_LOANS.with(|loans| loans.borrow_mut()[depth] = Some((Arc::clone(pool), labels)));
    }
    ACTIVE_DEPTH.with(|d| d.set(depth + 1));
    LoanGuard {
        depth,
        _not_send: std::marker::PhantomData,
    }
}

/// Borrow `bytes` for a reservation of `mgr` from the innermost active pool that can cover the
/// whole request. Returns the lending pool. Never allocates.
pub(crate) fn borrow_from_active_loans(
    mgr: &Arc<MemoryManager>,
    bytes: usize,
    label: &'static str,
) -> Option<Arc<LoanPool>> {
    let depth = ACTIVE_DEPTH.with(Cell::get).min(MAX_NESTED_LOANS);
    if depth == 0 {
        return None;
    }
    ACTIVE_LOANS.with(|loans| {
        let loans = loans.borrow();
        for slot in loans[..depth].iter().rev() {
            if let Some((pool, labels)) = slot
                && labels.is_none_or(|labels| labels.contains(&label))
                && Arc::ptr_eq(pool.manager(), mgr)
                && pool.try_take(bytes)
            {
                return Some(Arc::clone(pool));
            }
        }
        None
    })
}

/// Protected bytes currently lendable on this thread.
pub(crate) fn active_loan_balance() -> usize {
    let depth = ACTIVE_DEPTH.with(Cell::get).min(MAX_NESTED_LOANS);
    if depth == 0 {
        return 0;
    }
    ACTIVE_LOANS.with(|loans| {
        loans.borrow()[..depth]
            .iter()
            .flatten()
            .map(|(pool, _)| pool.balance())
            .sum()
    })
}

/// Fill the workspaces lent on this thread up to what they protect, out of memory that `source` no
/// longer needs. What was written to disk keeps a part of them, such as the index of a run. The
/// charge never returns to the manager in between, so nobody else can take it.
pub(crate) fn refill_active_loans(source: &mut MemoryReservation) {
    let depth = ACTIVE_DEPTH.with(Cell::get).min(MAX_NESTED_LOANS);
    ACTIVE_LOANS.with(|loans| {
        for (pool, _) in loans.borrow()[..depth].iter().flatten() {
            if Arc::ptr_eq(pool.manager(), source.manager()) {
                pool.deposit_from(source, pool.target().saturating_sub(pool.balance()));
            }
        }
    });
}

// =========================================================================
// The spill workspace
// =========================================================================

/// Protected, reusable drain capacity shared by the serial drains of one stage.
///
/// The protected bytes are admitted charges held in a [`LoanPool`]. They are spent only through
/// [`Self::drain`], which lends them to refused admissions on the draining thread and gets them
/// back when the borrowing reservations shrink or drop.
#[derive(Debug)]
pub(crate) struct SpillWorkspace {
    pool: Arc<LoanPool>,
}

impl SpillWorkspace {
    /// An empty workspace charged like `template` (same manager, kind and query account).
    pub(crate) fn new(template: &MemoryReservation, label: &'static str) -> Self {
        Self {
            pool: LoanPool::new(template, label),
        }
    }

    /// Bytes currently held and lendable.
    #[inline]
    pub(crate) fn protected_bytes(&self) -> usize {
        self.pool.balance()
    }

    /// Bytes this workspace keeps protected between drains.
    #[inline]
    pub(crate) fn required_bytes(&self) -> usize {
        self.pool.target()
    }

    /// Bytes still missing to reach `required`.
    #[inline]
    pub(crate) fn shortfall(&self, required: usize) -> usize {
        required.saturating_sub(self.protected_bytes())
    }

    /// Raise the protected target to at least `required`, admitting the shortfall globally in one
    /// atomic step. Refusal changes nothing and returns `Ok(false)`.
    pub(crate) fn ensure(&mut self, required: usize) -> Result<bool> {
        let missing = self.shortfall(required);
        if missing > 0 {
            match self.pool.fund(missing) {
                Ok(()) => {}
                Err(Error::MemoryLimitExceeded { .. }) => return Ok(false),
                Err(err) => return Err(err),
            }
        }
        self.pool.raise_target(required);
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::observe(|p| p.protected = p.protected.max(self.protected_bytes()));
        Ok(true)
    }

    /// Raise the protected target to `required`, first moving bytes `source` already holds
    /// (for example a table about to be dropped) and then admitting the remainder from free
    /// memory. When the whole remainder is refused, the free part of it is taken, and the
    /// result is `Ok(false)`. Everything moved or taken stays protected.
    pub(crate) fn fund_from(
        &mut self,
        source: &mut MemoryReservation,
        required: usize,
    ) -> Result<bool> {
        self.pool.deposit_from(source, self.shortfall(required));
        self.pool.raise_target(required);
        if self.ensure(required)? {
            return Ok(true);
        }
        let free = self.pool.manager().available_bytes();
        match self.pool.fund(free.min(self.shortfall(required))) {
            // A competitor may have taken the free bytes since.
            Ok(()) | Err(Error::MemoryLimitExceeded { .. }) => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// Move `bytes` of the unlent balance into a workspace of its own, for one consumer to keep.
    /// The charge never returns to the manager in between. `None` when the balance is short.
    pub(crate) fn split_off(&self, bytes: usize, label: &'static str) -> Option<SpillWorkspace> {
        let pool = self.pool.split_off(bytes, label)?;
        Some(SpillWorkspace { pool })
    }

    /// Run `drain` with this workspace lent to every refused admission on the current thread.
    pub(crate) fn drain<T>(&self, drain: impl FnOnce() -> T) -> T {
        let _loan = push_loan(&self.pool, None);
        drain()
    }

    /// Run `drain` lending this workspace only to reservations labelled with one of `labels`,
    /// so a protected step (such as the next merge refill) survives optional work beside it.
    pub(crate) fn drain_for<T>(
        &self,
        labels: &'static [&'static str],
        drain: impl FnOnce() -> T,
    ) -> T {
        let _loan = push_loan(&self.pool, Some(labels));
        drain()
    }

    /// Return the unlent balance to the manager now and stop protecting anything. Bytes still
    /// lent go back to the manager when their borrowers drop, which may outlive this workspace.
    pub(crate) fn release(self) {
        self.pool.release_all();
    }

    /// Restore the protected target after a drain, admitting any shortfall from free memory.
    /// Returns whether the workspace is fully funded again.
    pub(crate) fn restore(&mut self) -> Result<bool> {
        self.ensure(self.required_bytes())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use super::*;
    use crate::exec::spill::memory::QueryMemoryAccount;

    fn assert_no_invariant_violations(mgr: &MemoryManager) {
        assert_eq!(
            mgr.trace().count(AdmissionOutcome::InvariantViolation),
            0,
            "{:?}",
            mgr.trace().snapshot()
        );
    }

    /// Splitting moves charge without freeing it, and loans made before it still come home.
    #[test]
    fn a_split_share_is_never_free_and_leaves_earlier_loans_intact() {
        let mgr = Arc::new(MemoryManager::new(1000, 1.0));
        let account = Arc::new(QueryMemoryAccount::new());
        let template = mgr.reserve("stage", Some(Arc::clone(&account)));
        let mut ws = SpillWorkspace::new(&template, "ws");
        assert!(ws.ensure(600).unwrap());
        let mut competitor = mgr.reserve("competitor", None);
        competitor.try_grow(400).unwrap();
        let mut borrower = mgr.reserve("borrower", None);
        ws.drain(|| borrower.try_grow(100)).unwrap();
        assert!(ws.split_off(501, "share").is_none());
        let share = ws.split_off(450, "share").unwrap();
        assert_eq!((ws.protected_bytes(), share.protected_bytes()), (50, 450));
        assert!(competitor.try_grow(1).is_err(), "the split freed memory");
        assert_eq!(mgr.used_bytes(), 1000);
        drop(borrower);
        assert_eq!((ws.protected_bytes(), ws.required_bytes()), (150, 150));
        assert_eq!(mgr.used_bytes(), 1000);
        drop(share);
        assert_eq!(mgr.used_bytes(), 550);
        drop((ws, competitor));
        assert_eq!((mgr.used_bytes(), account.used_bytes()), (0, 0));
        assert_no_invariant_violations(&mgr);
    }

    #[test]
    fn exact_and_one_byte_short_workspace_admissions() {
        let mgr = Arc::new(MemoryManager::new(1000, 0.75));
        let mut competitor = mgr.reserve("competitor", None);
        competitor.try_grow(900).unwrap();
        let template = mgr.reserve("stage", None);
        let mut ws = SpillWorkspace::new(&template, "ws");
        assert!(!ws.ensure(101).unwrap());
        assert_eq!((ws.protected_bytes(), ws.required_bytes()), (0, 0));
        assert_eq!(mgr.used_bytes(), 900);
        assert!(ws.ensure(100).unwrap());
        assert_eq!((ws.protected_bytes(), ws.required_bytes()), (100, 100));
        assert_eq!(mgr.used_bytes(), 1000);
        let refusals = mgr.trace().snapshot();
        let last = refusals.last().unwrap();
        assert_eq!(last.outcome, AdmissionOutcome::Refused);
        assert_eq!(last.cause, RefusalCause::HardLimit);
        assert_eq!(last.requested, 101);
        drop((ws, competitor));
        assert_eq!(mgr.used_bytes(), 0);
    }

    #[test]
    fn drain_lends_protected_bytes_after_competitor_claims_everything_and_gets_them_back() {
        let mgr = Arc::new(MemoryManager::new(10_000, 0.75));
        let acct = Arc::new(QueryMemoryAccount::new());
        let template = mgr.reserve("stage", Some(Arc::clone(&acct)));
        let mut ws = SpillWorkspace::new(&template, "ws");
        assert!(ws.ensure(1_000).unwrap());
        // A separate reservation claims every remaining byte; one more byte is refused.
        let mut competitor = mgr.reserve("competitor", None);
        competitor.try_grow(mgr.available_bytes()).unwrap();
        assert!(competitor.try_grow(1).is_err());
        assert_eq!(mgr.used_bytes(), 10_000);

        for round in 0..2 {
            ws.drain(|| {
                let mut a = template.sibling("drain_scratch_a");
                a.try_grow(600).unwrap();
                let mut b = template.sibling("drain_scratch_b");
                b.try_grow(400).unwrap();
                // The workspace is exhausted: an optional larger request is refused.
                let mut c = template.sibling("drain_optional");
                assert!(c.try_grow(1).is_err());
                assert_eq!(ws.protected_bytes(), 0);
                drop(a);
                assert_eq!(ws.protected_bytes(), 600, "round {round}");
                drop(b);
            });
            // Every borrowed byte went back to the workspace, not to the competitor.
            assert_eq!(ws.protected_bytes(), 1_000);
            assert_eq!(mgr.used_bytes(), 10_000);
            assert!(competitor.try_grow(1).is_err());
        }
        assert!(mgr.trace().count(AdmissionOutcome::Loaned) >= 4);
        assert_no_invariant_violations(&mgr);
        drop((ws, competitor, template));
        assert_eq!((mgr.used_bytes(), acct.used_bytes()), (0, 0));
    }

    #[test]
    fn loans_preserve_kind_and_query_totals_across_transfers() {
        let mgr = Arc::new(MemoryManager::new(10_000, 0.75));
        let stage_acct = Arc::new(QueryMemoryAccount::new());
        let other_acct = Arc::new(QueryMemoryAccount::new());
        let template =
            mgr.reserve_with_kind("stage", ReservationKind::Olap, Some(stage_acct.clone()));
        let mut ws = SpillWorkspace::new(&template, "ws");
        assert!(ws.ensure(500).unwrap());
        let mut fill = mgr.reserve("fill", None);
        fill.try_grow(mgr.available_bytes()).unwrap();
        let mut persistent = mgr.reserve_with_kind(
            "reader_meta",
            ReservationKind::Spine,
            Some(other_acct.clone()),
        );
        ws.drain(|| {
            let mut scratch = template.sibling("scratch");
            scratch.try_grow(300).unwrap();
            assert_eq!(mgr.spine_used_bytes(), 0);
            // Persistent metadata leaves the drain carrying its debt.
            persistent.absorb(&mut scratch);
            assert_eq!(mgr.spine_used_bytes(), 300);
            assert_eq!(other_acct.used_bytes(), 300);
        });
        assert_eq!(ws.protected_bytes(), 200);
        assert_eq!(stage_acct.used_bytes(), 200);
        // Dropping the debtor repays the pool, not the manager.
        drop(persistent);
        assert_eq!(ws.protected_bytes(), 500);
        assert_eq!(stage_acct.used_bytes(), 500);
        assert_eq!(mgr.spine_used_bytes(), 0);
        assert_eq!(other_acct.used_bytes(), 0);
        assert_eq!(mgr.used_bytes(), 10_000);
        drop((ws, fill, template));
        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!((stage_acct.used_bytes(), other_acct.used_bytes()), (0, 0));
    }

    #[test]
    fn nested_drains_reach_the_outer_loan_and_foreign_managers_never_borrow() {
        let mgr = Arc::new(MemoryManager::new(10_000, 0.75));
        let foreign = Arc::new(MemoryManager::new(10, 0.75));
        let template = mgr.reserve("stage", None);
        let mut outer = SpillWorkspace::new(&template, "outer");
        let mut inner = SpillWorkspace::new(&template, "inner");
        assert!(outer.ensure(700).unwrap());
        assert!(inner.ensure(100).unwrap());
        let mut fill = mgr.reserve("fill", None);
        fill.try_grow(mgr.available_bytes()).unwrap();
        outer.drain(|| {
            inner.drain(|| {
                let mut small = template.sibling("small");
                small.try_grow(100).unwrap();
                assert_eq!(inner.protected_bytes(), 0);
                // The inner pool is empty: the carried outer loan covers the next use.
                let mut big = template.sibling("big");
                big.try_grow(500).unwrap();
                assert_eq!(outer.protected_bytes(), 200);
                let mut other = foreign.reserve("foreign", None);
                assert!(other.try_grow(11).is_err());
            });
        });
        assert_eq!(
            (outer.protected_bytes(), inner.protected_bytes()),
            (700, 100)
        );
        assert_eq!(active_loan_balance(), 0);
        drop((outer, inner, fill, template));
        assert_eq!(mgr.used_bytes(), 0);
    }

    #[test]
    fn label_filtered_loans_and_optional_growth_never_touch_protected_bytes() {
        let mgr = Arc::new(MemoryManager::new(10_000, 0.75));
        let template = mgr.reserve("stage", None);
        let mut ws = SpillWorkspace::new(&template, "ws");
        assert!(ws.ensure(1_000).unwrap());
        let mut fill = mgr.reserve("fill", None);
        fill.try_grow(mgr.available_bytes()).unwrap();
        ws.drain_for(&["merge_disk_block"], || {
            let mut output = template.sibling("merge_spine_output");
            assert!(output.try_grow(10).is_err());
            let mut refill = template.sibling("merge_disk_block");
            refill.try_grow(1_000).unwrap();
            drop(refill);
        });
        ws.drain(|| {
            let mut optional = template.sibling("optional");
            assert!(optional.try_grow_optional(10).is_err());
            assert_eq!(ws.protected_bytes(), 1_000);
        });
        assert_eq!(mgr.trace().count(AdmissionOutcome::OptionalRefused), 1);
        assert_eq!(ws.protected_bytes(), 1_000);
        drop((ws, fill, template));
        assert_eq!(mgr.used_bytes(), 0);
    }

    #[test]
    fn sibling_admissions_race_without_exceeding_the_cap() {
        let mgr = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let template = mgr.reserve("stage", None);
        let barrier = Barrier::new(8);
        let admitted: Vec<(usize, Vec<MemoryReservation>, SpillWorkspace)> =
            std::thread::scope(|scope| {
                let workers: Vec<_> = (0..8)
                    .map(|_| {
                        let template = &template;
                        let barrier = &barrier;
                        scope.spawn(move || {
                            let mut ws = SpillWorkspace::new(template, "ws");
                            barrier.wait();
                            let mut held = Vec::new();
                            // Fund the drain scratch before retaining anything, then retain in
                            // whole units until refused.
                            if ws.ensure(512).unwrap() {
                                loop {
                                    let mut res = template.sibling("retained");
                                    if res.try_grow(1024).is_err() {
                                        break;
                                    }
                                    held.push(res);
                                }
                            }
                            let total = held.iter().map(MemoryReservation::reserved).sum::<usize>()
                                + ws.protected_bytes();
                            (total, held, ws)
                        })
                    })
                    .collect();
                workers.into_iter().map(|w| w.join().unwrap()).collect()
            });
        assert!(mgr.peak_bytes() <= 64 * 1024);
        let total: usize = admitted.iter().map(|(bytes, _, _)| *bytes).sum();
        assert_eq!(total, mgr.used_bytes());
        // Retained bytes come in whole 1 KiB units, and each worker that retained anything
        // funded its full drain scratch first.
        for (bytes, held, ws) in &admitted {
            assert!(held.iter().all(|res| res.reserved() == 1024));
            assert!(held.is_empty() || ws.protected_bytes() == 512, "{bytes}");
        }
        drop(admitted);
        drop(template);
        assert_eq!(mgr.used_bytes(), 0);
    }

    #[test]
    fn trace_ring_is_bounded_and_counts_every_outcome() {
        let mgr = Arc::new(MemoryManager::new(10, 0.75));
        let mut res = mgr.reserve("probe", None);
        {
            let _scope = admission_scope("unit", "refuse");
            let _part = partition_scope(7, 2);
            for _ in 0..ADMISSION_TRACE_CAPACITY + 5 {
                assert!(res.try_grow(11).is_err());
            }
        }
        let events = mgr.trace().snapshot();
        assert_eq!(events.len(), ADMISSION_TRACE_CAPACITY);
        assert_eq!(
            mgr.trace().count(AdmissionOutcome::Refused),
            (ADMISSION_TRACE_CAPACITY + 5) as u64
        );
        let last = events.last().unwrap();
        assert_eq!(
            (last.operator, last.phase, last.label),
            ("unit", "refuse", "probe")
        );
        assert_eq!((last.partition_seed, last.partition_depth), (7, 2));
        assert_eq!((last.requested, last.hard_limit), (11, 10));
        assert!(events.windows(2).all(|w| w[0].seq < w[1].seq));
    }
}
