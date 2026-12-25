//! Database-owned worker threads for parallel pipeline stages.
//!
//! A parallel stage needs all of its workers running at once: every worker funds its sink before
//! any of them reads input, and a worker refused memory waits for its siblings to answer. A
//! helper that merely sat in a queue would stall both protocols, and two queries queued behind
//! each other would deadlock. The pool therefore never queues a helper behind another one.
//! [`ExecThreadPool::scope`] claims threads that are parked or can be spawned right now and runs
//! the stage with however many it got. The calling thread is always one of the workers, so a
//! stage progresses even when it claims none.

use std::any::Any;
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

type Job = Box<dyn FnOnce() + Send + 'static>;
/// Called on each helper before its job. The result is dropped there after it.
pub type EnterHelper = Arc<dyn Fn() -> Box<dyn Any> + Send + Sync>;
pub(crate) type JobResult<R> = std::result::Result<R, Box<dyn Any + Send>>;

#[derive(Default)]
struct PoolState {
    /// Claimed jobs. Every entry already owns a parked or starting thread.
    jobs: VecDeque<Job>,
    /// Parked threads that no queued job has claimed.
    idle: usize,
    threads: Vec<JoinHandle<()>>,
    shutdown: bool,
}

struct PoolShared {
    state: Mutex<PoolState>,
    work: Condvar,
}

impl PoolShared {
    fn lock(&self) -> MutexGuard<'_, PoolState> {
        // Jobs run unlocked and catch their own panics, so a poisoned lock holds valid state.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn run_thread(&self) {
        let mut state = self.lock();
        loop {
            if let Some(job) = state.jobs.pop_front() {
                drop(state);
                job();
                state = self.lock();
            } else if state.shutdown {
                return;
            } else {
                state = self
                    .work
                    .wait(state)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        }
    }
}

/// Counts the helpers of one scope that have not finished. Heap-allocated and shared, so a
/// helper never touches the scope's stack frame after reporting.
struct Latch {
    running: Mutex<usize>,
    done: Condvar,
}

impl Latch {
    fn finish_one(&self) {
        let mut running = self.running.lock().unwrap_or_else(|p| p.into_inner());
        *running -= 1;
        if *running == 0 {
            self.done.notify_all();
        }
    }

    fn wait(&self) {
        let running = self.running.lock().unwrap_or_else(|p| p.into_inner());
        drop(
            self.done
                .wait_while(running, |running| *running != 0)
                .unwrap_or_else(|p| p.into_inner()),
        );
    }
}

/// Blocks until every helper of a scope has finished, also while the scope unwinds.
struct WaitOnDrop<'a>(&'a Latch);

impl Drop for WaitOnDrop<'_> {
    fn drop(&mut self) {
        self.0.wait();
    }
}

/// Reusable pipeline helper threads, spawned on first use and parked between stages.
///
/// One pool serves every query of a `fdb::Database`. Up to `worker_threads - 1`
/// helpers exist at once, because the thread that executes a stage is itself a worker.
pub struct ExecThreadPool {
    shared: Arc<PoolShared>,
    max_threads: usize,
    /// Called on the thread that starts a stage, for state of threads that this module does not
    /// know. The cancellation and the budget of the stack are always passed on.
    pass_on: Option<fn() -> EnterHelper>,
}

impl std::fmt::Debug for ExecThreadPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecThreadPool")
            .field("max_threads", &self.max_threads)
            .field("threads", &self.thread_count())
            .finish()
    }
}

impl ExecThreadPool {
    /// A pool for stages of up to `worker_threads` workers. Spawns nothing yet.
    pub fn new(worker_threads: usize) -> Self {
        Self {
            shared: Arc::new(PoolShared {
                state: Mutex::new(PoolState::default()),
                work: Condvar::new(),
            }),
            max_threads: worker_threads.saturating_sub(1),
            pass_on: None,
        }
    }

    /// Whatever `pass_on` finds on the thread that starts a stage also applies to its helpers.
    #[doc(hidden)]
    pub fn passing_on(mut self, pass_on: fn() -> EnterHelper) -> Self {
        self.pass_on = Some(pass_on);
        self
    }

    /// Helper threads spawned so far. They stay parked until the pool shuts down.
    pub fn thread_count(&self) -> usize {
        self.shared.lock().threads.len()
    }

    /// Run `inline` on this thread while helpers run the closures from `helpers`.
    ///
    /// Only helpers that get a thread immediately are built and run. The rest of the iterator
    /// is dropped before `inline` starts, so resources held by an item that never runs are
    /// released at once. Returns the inline result and one result per helper that ran, in
    /// iterator order. A panic in either is caught and returned as its payload.
    #[doc(hidden)]
    pub fn scope<'env, R, H>(
        &self,
        helpers: impl ExactSizeIterator<Item = H>,
        inline: impl FnOnce() -> R,
    ) -> (JobResult<R>, Vec<JobResult<R>>)
    where
        R: Send + 'env,
        H: FnOnce() -> R + Send + 'env,
    {
        // One slot per possible helper. `None` after the latch opens means it never ran.
        let slots: Vec<Mutex<Option<JobResult<R>>>> =
            (0..helpers.len()).map(|_| Mutex::new(None)).collect();
        let latch = Arc::new(Latch {
            running: Mutex::new(0),
            done: Condvar::new(),
        });
        let inline_result = {
            // Declared after `slots`, so it waits before they drop on every exit path.
            let _wait = WaitOnDrop(&latch);
            self.submit(helpers, &slots, &latch);
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(inline))
        };
        let results = slots
            .into_iter()
            .filter_map(|slot| slot.into_inner().unwrap_or_else(|p| p.into_inner()))
            .collect();
        (inline_result, results)
    }

    /// Claim a thread for as many helpers as possible and start them. The caller must wait for
    /// `latch` before `slots` or anything the helpers borrow goes away.
    fn submit<'env, R, H>(
        &self,
        helpers: impl Iterator<Item = H>,
        slots: &[Mutex<Option<JobResult<R>>>],
        latch: &Arc<Latch>,
    ) where
        R: Send + 'env,
        H: FnOnce() -> R + Send + 'env,
    {
        let account = crate::stack::account();
        let stop = crate::exec::stop::current();
        let enter = self.pass_on.map(|pass_on| pass_on());
        for (helper, slot) in helpers.zip(slots) {
            // Held until the job is queued, so a concurrent shutdown cannot retire the claimed
            // thread in between.
            let mut state = self.shared.lock();
            if !self.claim_thread(&mut state) {
                break;
            }
            let done = Arc::clone(latch);
            let shared = Arc::clone(&self.shared);
            let (account, stop, enter) = (account.clone(), stop.clone(), enter.clone());
            let job: Box<dyn FnOnce() + Send + '_> = Box::new(move || {
                // `helper` is consumed here: its captures drop before the latch is released.
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _entered = enter.map(|enter| enter());
                    crate::exec::stop::helping(stop, || crate::stack::charging(account, helper))
                }));
                *slot.lock().unwrap_or_else(|p| p.into_inner()) = Some(result);
                // Available again before the scope can return, so its next stage reuses it.
                shared.lock().idle += 1;
                done.finish_one();
            });
            // SAFETY: only the lifetime is erased. `job` borrows `slots` and whatever `helper`
            // captured, all of which outlive `scope`'s `WaitOnDrop` guard. The latch is
            // incremented before the job is queued and released only after the job has run, so
            // the guard cannot return before this job has finished with its borrows. The guard
            // does return: `claim_thread` gave the job a thread, and threads drain the queue
            // before they exit. After `finish_one` the closure only drops
            // `shared` and `done`, which it owns.
            let job: Job =
                unsafe { std::mem::transmute::<Box<dyn FnOnce() + Send + '_>, Job>(job) };
            *latch.running.lock().unwrap_or_else(|p| p.into_inner()) += 1;
            state.jobs.push_back(job);
            drop(state);
            self.shared.work.notify_one();
        }
    }

    /// Take a parked thread or spawn one. Returns `false` when the pool is at its limit, is
    /// shutting down, or the OS refuses a thread.
    fn claim_thread(&self, state: &mut PoolState) -> bool {
        if state.shutdown {
            return false;
        }
        if state.idle > 0 {
            state.idle -= 1;
            return true;
        }
        if state.threads.len() >= self.max_threads {
            return false;
        }
        let shared = Arc::clone(&self.shared);
        match std::thread::Builder::new()
            .name(format!("fdb-pipe-{}", state.threads.len() + 1))
            .spawn(move || shared.run_thread())
        {
            Ok(handle) => {
                state.threads.push(handle);
                true
            }
            Err(_) => false,
        }
    }

    /// Stop accepting helpers, finish the claimed ones and join every thread. Idempotent.
    pub fn shutdown(&self) {
        let threads = {
            let mut state = self.shared.lock();
            state.shutdown = true;
            std::mem::take(&mut state.threads)
        };
        self.shared.work.notify_all();
        let current = std::thread::current().id();
        for thread in threads {
            // A helper that drops the last owner of the pool cannot join itself. It exits as
            // soon as its job returns.
            if thread.thread().id() != current {
                let _ = thread.join();
            }
        }
    }
}

impl Drop for ExecThreadPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn stages_reuse_parked_threads_and_shutdown_joins_them() {
        let pool = ExecThreadPool::new(4);
        assert_eq!(pool.thread_count(), 0, "threads are spawned lazily");
        let alive = Arc::downgrade(&pool.shared);
        let mut ids = std::collections::HashSet::new();
        for round in 0..50usize {
            // All four workers must be live together or the barrier never opens.
            let barrier = Barrier::new(4);
            let work = |idx: usize| {
                barrier.wait();
                (idx + round, std::thread::current().id())
            };
            let (inline, helpers) = pool.scope((1..4).map(|idx| move || work(idx)), || work(0));
            assert_eq!(inline.unwrap().0, round);
            let helpers: Vec<_> = helpers.into_iter().map(|r| r.unwrap()).collect();
            assert_eq!(
                helpers.iter().map(|(v, _)| *v).collect::<Vec<_>>(),
                [round + 1, round + 2, round + 3]
            );
            ids.extend(helpers.iter().map(|(_, id)| *id));
        }
        assert_eq!(ids.len(), 3, "every round must reuse the same threads");
        assert_eq!(pool.thread_count(), 3);
        drop(pool);
        assert!(
            alive.upgrade().is_none(),
            "a joined thread kept the pool alive"
        );
    }

    #[test]
    fn helpers_without_a_thread_are_dropped_before_the_inline_worker_runs() {
        struct Ticket<'a>(&'a AtomicUsize);
        impl Drop for Ticket<'_> {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let pool = ExecThreadPool::new(3);
        let dropped = AtomicUsize::new(0);
        let release = Barrier::new(3);
        let helpers = (0..5)
            .map(|_| Ticket(&dropped))
            .collect::<Vec<_>>()
            .into_iter()
            .map(|ticket| {
                let release = &release;
                move || {
                    release.wait();
                    drop(ticket);
                }
            });
        let (inline, ran) = pool.scope(helpers, || {
            assert_eq!(dropped.load(Ordering::SeqCst), 3);
            release.wait();
        });
        inline.unwrap();
        assert_eq!(ran.len(), 2);
        assert_eq!(dropped.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn concurrent_scopes_share_the_limit_without_waiting_for_each_other() {
        let pool = ExecThreadPool::new(3);
        // The outer scope holds both helpers until the nested one has finished.
        let nested_done = Barrier::new(3);
        let (outer, helpers) = pool.scope(
            (0..2).map(|_| {
                || {
                    nested_done.wait();
                    0
                }
            }),
            || {
                let (inline, ran) = pool.scope((0..2).map(|_| || 1), || 7);
                assert!(ran.is_empty(), "no thread was free");
                nested_done.wait();
                inline.unwrap()
            },
        );
        assert_eq!(outer.unwrap(), 7);
        assert_eq!(helpers.len(), 2);
        assert_eq!(pool.thread_count(), 2);
    }

    #[test]
    fn panics_are_returned_and_leave_the_threads_usable() {
        let pool = ExecThreadPool::new(2);
        let borrowed = [1u64, 2, 3];
        for _ in 0..3 {
            let (inline, helpers) = pool
                .scope(std::iter::once(|| -> u64 { panic!("helper boom") }), || {
                    borrowed.iter().sum::<u64>()
                });
            assert_eq!(inline.unwrap(), 6);
            let payload = helpers.into_iter().next().unwrap().unwrap_err();
            assert_eq!(payload.downcast_ref::<&str>(), Some(&"helper boom"));

            let finished = AtomicUsize::new(0);
            let (inline, helpers) = pool.scope(
                std::iter::once(|| {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    finished.fetch_add(1, Ordering::SeqCst);
                }),
                || panic!("inline boom"),
            );
            assert!(inline.is_err());
            assert!(helpers.into_iter().all(|r| r.is_ok()));
            assert_eq!(
                finished.load(Ordering::SeqCst),
                1,
                "scope left a helper behind"
            );
        }
        assert_eq!(pool.thread_count(), 1);
        pool.shutdown();
        let (inline, helpers) = pool.scope(std::iter::once(|| 1), || 2);
        assert_eq!((inline.unwrap(), helpers.len()), (2, 0));
    }
}
