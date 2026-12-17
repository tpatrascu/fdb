//! Query-local cooperation between a refused admission and workers with spillable state.

use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};

use crate::error::{Error, Result};
use crate::exec::MAX_WORKER_THREADS;
use crate::exec::pipeline::ExecContext;
use crate::exec::spill::MemoryReservation;
use crate::exec::spill::workspace::{AdmissionOutcome, RefusalCause, relief_scope};

const WORKER_WORDS: usize = MAX_WORKER_THREADS.div_ceil(u64::BITS as usize);

#[derive(Clone, Copy, Default)]
struct Workers([u64; WORKER_WORDS]);

impl Workers {
    fn insert(&mut self, worker: usize) {
        self.0[worker / 64] |= 1 << (worker % 64);
    }

    fn remove(&mut self, worker: usize) -> bool {
        let word = &mut self.0[worker / 64];
        let bit = 1 << (worker % 64);
        let present = *word & bit != 0;
        *word &= !bit;
        present
    }

    fn contains(&self, worker: usize) -> bool {
        self.0[worker / 64] & (1 << (worker % 64)) != 0
    }

    fn is_empty(&self) -> bool {
        self.0.iter().all(|word| *word == 0)
    }
}

#[derive(Default)]
struct Request {
    generation: u64,
    bytes: usize,
    pending: Workers,
    acknowledged: u32,
    released: usize,
}

struct RegistryState {
    active: Workers,
    waiting: Workers,
    next_generation: u64,
    requests: Box<[Request]>,
}

/// The query owns the registry. A worker only invokes its own sink hook, with the registry
/// unlocked. One slot per worker is allocated before the scheduler starts dispatching batches.
pub(crate) struct ReliefRegistry {
    state: Mutex<RegistryState>,
    changed: Condvar,
    requests: AtomicUsize,
    estimates: Box<[AtomicUsize]>,
}

impl ReliefRegistry {
    pub(crate) fn new(workers: usize) -> Self {
        Self {
            state: Mutex::new(RegistryState {
                active: Workers::default(),
                waiting: Workers::default(),
                next_generation: 0,
                requests: (0..workers).map(|_| Request::default()).collect(),
            }),
            changed: Condvar::new(),
            requests: AtomicUsize::new(0),
            estimates: (0..workers).map(|_| AtomicUsize::new(0)).collect(),
        }
    }

    pub(crate) fn wake(&self) {
        let _state = self.state.lock().unwrap();
        self.changed.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn wait_for_waiting_worker(&self, worker: usize) {
        let state = self.state.lock().unwrap();
        drop(
            self.changed
                .wait_while(state, |state| !state.waiting.contains(worker))
                .unwrap(),
        );
    }

    fn wait_for_independent_release(
        &self,
        index: Option<usize>,
        mut waiting: impl FnMut() -> bool,
    ) {
        let mut state = self.state.lock().unwrap();
        let mark = index.filter(|&index| !state.waiting.contains(index));
        if let Some(index) = mark {
            state.waiting.insert(index);
            Self::acknowledge(&mut state, index, u64::MAX, 0);
            self.changed.notify_all();
        }
        let mut state = self.changed.wait_while(state, |_| waiting()).unwrap();
        if let Some(index) = mark {
            state.waiting.remove(index);
        }
    }

    #[cfg(test)]
    pub(crate) fn wait_for_posted_request(&self) {
        let state = self.state.lock().unwrap();
        drop(
            self.changed
                .wait_while(state, |_| self.requests.load(Ordering::Acquire) == 0)
                .unwrap(),
        );
    }

    pub(crate) fn register(&self, index: usize) -> Worker<'_> {
        let mut state = self.state.lock().unwrap();
        assert!(!state.active.contains(index));
        state.active.insert(index);
        Worker {
            registry: self,
            index,
        }
    }

    fn acknowledge(state: &mut RegistryState, worker: usize, through: u64, released: usize) {
        for request in &mut state.requests {
            if request.generation <= through && request.pending.remove(worker) {
                request.acknowledged += 1;
                request.released = request.released.saturating_add(released);
            }
        }
    }
}

pub(crate) struct Worker<'a> {
    registry: &'a ReliefRegistry,
    index: usize,
}

impl Worker<'_> {
    pub(crate) fn publish(&self, bytes: usize) {
        self.registry.estimates[self.index].store(bytes, Ordering::Release);
    }

    pub(crate) fn acknowledge(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let registry = self.registry;
        if registry.requests.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        let (generation, bytes) = {
            let state = registry.state.lock().unwrap();
            let bytes = state
                .requests
                .iter()
                .filter(|request| request.pending.contains(self.index))
                .map(|request| request.bytes)
                .max()
                .unwrap_or(0);
            (state.next_generation, bytes)
        };
        if bytes == 0 {
            return Ok(());
        }
        let released = relieve_local_pressure()?;
        if released > 0 {
            let _scope = relief_scope(0);
            record(
                ctx,
                "worker_relief",
                released,
                AdmissionOutcome::FallbackSucceeded,
                RefusalCause::HardLimit,
            );
        }
        let mut state = registry.state.lock().unwrap();
        ReliefRegistry::acknowledge(&mut state, self.index, generation, released);
        registry.changed.notify_all();
        Ok(())
    }

    fn request<T>(
        &self,
        ctx: &ExecContext<'_>,
        bytes: usize,
        label: &'static str,
        mut admit: impl FnMut() -> Result<T>,
    ) -> Result<T> {
        let registry = self.registry;
        let mut state = registry.state.lock().unwrap();
        // Requesters have already attempted their own relief. They answer every outstanding
        // request with zero before sleeping, including when two requests start together.
        state.waiting.insert(self.index);
        ReliefRegistry::acknowledge(&mut state, self.index, u64::MAX, 0);
        state.next_generation += 1;
        let mut request = Request {
            generation: state.next_generation,
            bytes,
            ..Request::default()
        };
        for (index, estimate) in registry.estimates.iter().enumerate() {
            if index != self.index && state.active.contains(index) {
                if state.waiting.contains(index) || estimate.load(Ordering::Acquire) == 0 {
                    request.acknowledged += 1;
                } else {
                    request.pending.insert(index);
                }
            }
        }
        state.requests[self.index] = request;
        registry.requests.fetch_add(1, Ordering::Release);
        registry.changed.notify_all();
        let mut seen_release = 0;
        let (result, acknowledged) = loop {
            state = registry
                .changed
                .wait_while(state, |state| {
                    let request = &state.requests[self.index];
                    !ctx.is_cancelled()
                        && !request.pending.is_empty()
                        && request.released == seen_release
                })
                .unwrap();
            let request = &state.requests[self.index];
            if ctx.is_cancelled() {
                break (Err(Error::Cancelled), request.acknowledged);
            }
            seen_release = request.released;
            drop(state);
            let result = admit();
            state = registry.state.lock().unwrap();
            let request = &state.requests[self.index];
            if !matches!(result, Err(Error::MemoryLimitExceeded { .. }))
                || (request.pending.is_empty() && request.released == seen_release)
            {
                break (result, request.acknowledged);
            }
        };
        state.requests[self.index] = Request::default();
        state.waiting.remove(self.index);
        registry.requests.fetch_sub(1, Ordering::Release);
        drop(state);
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let _scope = relief_scope(acknowledged);
        match &result {
            Ok(_) if seen_release > 0 => {
                record(
                    ctx,
                    label,
                    bytes,
                    AdmissionOutcome::FallbackSucceeded,
                    RefusalCause::HardLimit,
                );
            }
            Err(Error::MemoryLimitExceeded { .. }) => {
                let manager = ctx.memory_manager();
                let foreign = manager
                    .used_bytes()
                    .saturating_sub(ctx.stats.query_memory_account().used_bytes());
                let cause =
                    if acknowledged == 0 || foreign.saturating_add(bytes) > manager.limit_bytes() {
                        RefusalCause::HardLimit
                    } else {
                        RefusalCause::NoRelief
                    };
                record(ctx, label, bytes, AdmissionOutcome::Terminal, cause);
            }
            _ => {}
        }
        result
    }
}

impl Drop for Worker<'_> {
    fn drop(&mut self) {
        let mut state = self.registry.state.lock().unwrap();
        self.publish(0);
        state.active.remove(self.index);
        if state.waiting.remove(self.index) {
            state.requests[self.index] = Request::default();
            self.registry.requests.fetch_sub(1, Ordering::Release);
        }
        ReliefRegistry::acknowledge(&mut state, self.index, u64::MAX, 0);
        self.registry.changed.notify_all();
    }
}

fn record(
    ctx: &ExecContext<'_>,
    label: &'static str,
    bytes: usize,
    outcome: AdmissionOutcome,
    cause: RefusalCause,
) {
    let manager = ctx.memory_manager();
    manager.trace().record(
        label,
        crate::exec::spill::memory::ReservationKind::Olap,
        bytes,
        manager.used_bytes(),
        manager.limit_bytes(),
        manager.limit_bytes(),
        outcome,
        cause,
    );
}

/// Retry a refused mandatory reservation through the worker's own sink, then the query registry.
pub(crate) fn request_relief(
    res: &mut MemoryReservation,
    bytes: usize,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    admit_with_relief(ctx, res.label(), bytes, || res.try_grow(bytes).map(|_| ()))
}

pub(crate) fn admit_with_relief<T>(
    ctx: &ExecContext<'_>,
    label: &'static str,
    bytes: usize,
    mut admit: impl FnMut() -> Result<T>,
) -> Result<T> {
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let mut last = match admit() {
        Err(err @ Error::MemoryLimitExceeded { .. }) => err,
        result => return result,
    };
    if relieve_local_pressure()? > 0 {
        match admit() {
            Ok(value) => {
                record(
                    ctx,
                    label,
                    bytes,
                    AdmissionOutcome::FallbackSucceeded,
                    RefusalCause::HardLimit,
                );
                return Ok(value);
            }
            Err(err @ Error::MemoryLimitExceeded { .. }) => last = err,
            Err(err) => return Err(err),
        }
    }
    if let Some(worker) = current_worker(ctx) {
        return worker.request(ctx, bytes, label, admit);
    }
    record(
        ctx,
        label,
        bytes,
        AdmissionOutcome::Terminal,
        RefusalCause::HardLimit,
    );
    Err(last)
}

fn current_worker<'a>(ctx: &'a ExecContext<'_>) -> Option<std::mem::ManuallyDrop<Worker<'a>>> {
    let (ptr, index) = WORKER.with(Cell::get)?;
    let registry = ctx.active_relief_registry()?;
    // The scheduler's registration owns this slot for the entire hook scope.
    std::ptr::eq(ptr, registry).then(|| std::mem::ManuallyDrop::new(Worker { registry, index }))
}

/// Read a spilled block for a pipeline source, asking this worker's sink and then its sibling
/// workers for relief when the read's admission is refused. A refused read retains nothing, so
/// it is retried as is. The request estimate is the block's encoded length.
pub(crate) fn read_block_with_relief(
    reader: &crate::exec::spill::RunFileReader,
    block_idx: usize,
    label: &'static str,
    ctx: &ExecContext<'_>,
) -> Result<crate::exec::batch::ExecBatch> {
    let _scope = crate::exec::spill::workspace::admission_scope("source", "block_read");
    let bytes = reader
        .block_location(block_idx)
        .map_or(1, |(_, len, _)| (len as usize).max(1));
    admit_with_relief(ctx, label, bytes, || {
        reader.read_batch_retained(block_idx, ctx.reserve_memory(label))
    })
}

/// Park while an identified, already admitted drain is in progress. This worker has
/// relinquished the gate and answers other relief requests with zero until it can continue.
pub(crate) fn wait_for_independent_release(
    ctx: &ExecContext<'_>,
    waiting: impl Fn() -> bool,
) -> Result<()> {
    let index = current_worker(ctx).map(|worker| worker.index);
    ctx.relief_registry()
        .wait_for_independent_release(index, || !ctx.is_cancelled() && waiting());
    if ctx.is_cancelled() {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}

pub(crate) fn acknowledge_current(ctx: &ExecContext<'_>) -> Result<()> {
    if let Some(worker) = current_worker(ctx) {
        worker.acknowledge(ctx)?;
    }
    Ok(())
}

type Hook<'a> = dyn Fn() -> Result<usize> + 'a;

thread_local! {
    /// The innermost installed hook. The pointer is valid only while the `with_relief` frame
    /// that installed it is live; it is cleared while the hook runs, so a re-entrant call
    /// finds no hook instead of aliasing the sink's local state.
    static WORKER: Cell<Option<(*const ReliefRegistry, usize)>> = const { Cell::new(None) };
    static RELIEF: Cell<Option<*const Hook<'static>>> = const { Cell::new(None) };
}

struct Restore(Option<*const Hook<'static>>);

struct RestoreWorker(Option<(*const ReliefRegistry, usize)>);

impl Drop for RestoreWorker {
    fn drop(&mut self) {
        WORKER.with(|slot| slot.set(self.0));
    }
}

pub(crate) fn with_worker<R>(worker: Option<&Worker<'_>>, body: impl FnOnce() -> R) -> R {
    let _restore = RestoreWorker(WORKER.with(|slot| {
        slot.replace(worker.map(|worker| (worker.registry as *const _, worker.index)))
    }));
    body()
}

impl Drop for Restore {
    fn drop(&mut self) {
        RELIEF.with(|slot| slot.set(self.0));
    }
}

/// Run `body` with `hook` installed as this thread's pressure relief.
pub(crate) fn with_relief<R>(hook: &Hook<'_>, body: impl FnOnce() -> R) -> R {
    // SAFETY: only the lifetime is erased. The pointer is stored in the slot for exactly the
    // duration of this call: `Restore` puts the previous value back when `body` returns or
    // unwinds, before `hook` can be dropped, and `relieve_local_pressure` only dereferences it
    // while the slot still holds it.
    let erased: *const Hook<'static> =
        unsafe { std::mem::transmute::<*const Hook<'_>, *const Hook<'static>>(hook) };
    let _restore = Restore(RELIEF.with(|slot| slot.replace(Some(erased))));
    body()
}

/// Ask this worker's sink to release retained memory. Returns the bytes it released, or 0 when
/// no hook is installed (or a relief is already running on this thread).
pub(crate) fn relieve_local_pressure() -> Result<usize> {
    let Some(hook) = RELIEF.with(Cell::take) else {
        return Ok(0);
    };
    let _restore = Restore(Some(hook));
    // SAFETY: `hook` was installed by a live `with_relief` frame on this thread (the slot is
    // restored before that frame returns), so the referent is alive. Taking it out of the slot
    // first prevents re-entrant use while it runs.
    unsafe { (*hook)() }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    #[test]
    fn relief_is_scoped_non_reentrant_and_restored_after_unwind() {
        assert_eq!(relieve_local_pressure().unwrap(), 0);
        let released = RefCell::new(0usize);
        let hook = || {
            // Re-entrant relief finds no hook.
            assert_eq!(relieve_local_pressure().unwrap(), 0);
            *released.borrow_mut() += 10;
            Ok(10)
        };
        with_relief(&hook, || {
            assert_eq!(relieve_local_pressure().unwrap(), 10);
            let inner = || Ok(1);
            with_relief(&inner, || assert_eq!(relieve_local_pressure().unwrap(), 1));
            assert_eq!(relieve_local_pressure().unwrap(), 10);
        });
        assert_eq!(*released.borrow(), 20);
        assert_eq!(relieve_local_pressure().unwrap(), 0);
        let panicked = std::panic::catch_unwind(|| {
            let hook = || Ok(5);
            with_relief(&hook, || panic!("unwind"));
        });
        assert!(panicked.is_err());
        assert_eq!(relieve_local_pressure().unwrap(), 0);
    }

    fn wait_for_post(registry: &ReliefRegistry, requester: usize, responder: usize) {
        let state = registry.state.lock().unwrap();
        drop(
            registry
                .changed
                .wait_while(state, |state| {
                    !state.requests[requester].pending.contains(responder)
                })
                .unwrap(),
        );
    }

    fn with_context(test: impl FnOnce(&ExecContext<'_>)) {
        let config = crate::exec::ExecutionConfig {
            worker_threads: 4,
            memory_limit_bytes: 4096,
            ..Default::default()
        };
        let stats = crate::exec::AtomicExecutionStats::default();
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        test(&ctx);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn relief_generation_retries_after_a_sibling_releases() {
        with_context(|ctx| {
            std::thread::scope(|scope| {
                let registry = ctx.relief_registry();
                let requester = registry.register(0);
                let hoarder = registry.register(1);
                let _idle = (registry.register(2), registry.register(3));
                let mut held = ctx.reserve_memory("hoarded");
                held.try_grow(ctx.memory_manager().limit_bytes()).unwrap();
                hoarder.publish(held.reserved());
                let held = RefCell::new(held);
                scope.spawn(move || {
                    wait_for_post(registry, 0, 1);
                    let drain = || {
                        let mut held = held.borrow_mut();
                        let bytes = held.reserved();
                        held.release_all();
                        hoarder.publish(0);
                        Ok(bytes)
                    };
                    with_worker(Some(&hoarder), || {
                        with_relief(&drain, || hoarder.acknowledge(ctx).unwrap())
                    });
                });
                let mut output = ctx.reserve_memory("projection");
                with_worker(Some(&requester), || request_relief(&mut output, 1, ctx)).unwrap();
                assert_eq!(output.reserved(), 1);
                assert!(ctx.memory_manager().admission_trace().iter().any(|e| {
                    e.label == "projection"
                        && e.outcome == AdmissionOutcome::FallbackSucceeded
                        && e.relief_acknowledged == 3
                }));
            })
        });
    }

    #[test]
    fn relief_requests_acknowledge_waiting_workers_and_report_no_relief() {
        with_context(|ctx| {
            std::thread::scope(|scope| {
                let registry = ctx.relief_registry();
                let primary = registry.register(0);
                let secondary = registry.register(1);
                let _idle = (registry.register(2), registry.register(3));
                let mut held = ctx.reserve_memory("unreleasable_input");
                held.try_grow(ctx.memory_manager().limit_bytes()).unwrap();
                primary.publish(1);
                secondary.publish(1);
                let secondary = scope.spawn(move || {
                    wait_for_post(registry, 0, 1);
                    let mut output = ctx.reserve_memory("secondary");
                    assert!(matches!(
                        with_worker(Some(&secondary), || request_relief(&mut output, 1, ctx)),
                        Err(Error::MemoryLimitExceeded { .. })
                    ));
                });
                let mut output = ctx.reserve_memory("primary");
                assert!(matches!(
                    with_worker(Some(&primary), || request_relief(&mut output, 1, ctx)),
                    Err(Error::MemoryLimitExceeded { .. })
                ));
                secondary.join().unwrap();
                assert!(ctx.memory_manager().admission_trace().iter().any(|e| {
                    e.label == "primary"
                        && e.cause == RefusalCause::NoRelief
                        && e.relief_acknowledged == 3
                }));
            })
        });
    }

    #[test]
    fn relief_waits_for_a_missing_acknowledgement_until_exit_or_cancellation() {
        for cancel in [false, true] {
            with_context(|ctx| {
                std::thread::scope(|scope| {
                    let registry = ctx.relief_registry();
                    let requester = registry.register(0);
                    let responder = registry.register(1);
                    responder.publish(1);
                    let mut held = ctx.reserve_memory("unreleasable_input");
                    held.try_grow(ctx.memory_manager().limit_bytes()).unwrap();
                    let handle = scope.spawn(move || {
                        let mut output = ctx.reserve_memory("projection");
                        with_worker(Some(&requester), || request_relief(&mut output, 1, ctx))
                    });
                    wait_for_post(registry, 0, 1);
                    // The worker has deliberately skipped its boundary. The generation remains
                    // pending until the worker exits or cancellation wakes the waiter.
                    assert!(!handle.is_finished());
                    if cancel {
                        ctx.cancel();
                        assert!(matches!(handle.join().unwrap(), Err(Error::Cancelled)));
                        drop(responder);
                    } else {
                        drop(responder);
                        assert!(matches!(
                            handle.join().unwrap(),
                            Err(Error::MemoryLimitExceeded { .. })
                        ));
                    }
                })
            });
        }
    }

    #[test]
    fn competing_query_is_a_hard_limit_refusal() {
        with_context(|ctx| {
            let registry = ctx.relief_registry();
            let requester = registry.register(0);
            let _idle = registry.register(1);
            let mut held = ctx.memory_manager().reserve("foreign_query", None);
            held.try_grow(ctx.memory_manager().limit_bytes()).unwrap();
            let mut output = ctx.reserve_memory("projection");
            assert!(matches!(
                with_worker(Some(&requester), || request_relief(&mut output, 1, ctx)),
                Err(Error::MemoryLimitExceeded { .. })
            ));
            let events = ctx.memory_manager().admission_trace();
            let terminal = events.last().unwrap();
            assert_eq!(terminal.cause, RefusalCause::HardLimit);
            assert_eq!(terminal.relief_acknowledged, 1);
        });
    }
}
