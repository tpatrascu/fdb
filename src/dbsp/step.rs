//! Stopping the work of a view in a commit: because the view is dropped, because the work needs more
//! computing time than the view may use, or because the statement that commits is cancelled.
//!
//! Everything that a step does polls one flag. Only this module changes it, so a step that was
//! stopped for its time or its statement leaves nothing behind, and a dropped view stays stopped.
//!
//! # Threads
//! The step charges the committing thread’s CPU time. A refill can also use query workers. A
//! view that waits, or a computer that is busy or was suspended, uses none. A thread cannot look at
//! its own clock everywhere, so a [`StepWatcher`] does.
//!
//! Lock order: `WatchShared::state`, `StepControl::fast` or the links of a statement, then
//! `StepFlag::state`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::error::{Error, EvictionReason, Result};
use crate::exec::stop;
use crate::types::{UserId, ViewId};

/// The shortest sleep between two looks at the same clock.
const MIN_SLEEP: Duration = Duration::from_micros(200);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing here can panic halfway through a change.
    mutex.lock().unwrap_or_else(|p| p.into_inner())
}

// ============================================================================
// CPU time of a thread
// ============================================================================

/// The clock that counts the CPU time of one thread, readable from every other thread.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[derive(Clone, Copy)]
struct ThreadClock(libc::clockid_t);

#[cfg(any(target_os = "linux", target_os = "android"))]
impl ThreadClock {
    const SUPPORTED: bool = true;

    fn current() -> Option<Self> {
        thread_local! {
            static CLOCK: Option<ThreadClock> = {
                let mut id: libc::clockid_t = 0;
                // SAFETY: `pthread_self` is the calling thread, which exists, and `id` is valid
                // for a write of its type.
                let failed = unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut id) };
                (failed == 0).then_some(ThreadClock(id))
            };
        }
        CLOCK.with(|clock| *clock)
    }

    /// `None` if the thread has ended.
    fn read(self) -> Option<Duration> {
        let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
        // SAFETY: `time` is valid for a write of its type. An ID of a thread that has ended is an
        // error and not undefined behavior.
        let failed = unsafe { libc::clock_gettime(self.0, time.as_mut_ptr()) };
        if failed != 0 {
            return None;
        }
        // SAFETY: `clock_gettime` succeeded, so it has written `time`.
        let time = unsafe { time.assume_init() };
        Some(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
    }
}

/// Without a way to read the clock of another thread there are no time limits.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
#[derive(Clone, Copy)]
struct ThreadClock;

#[cfg(not(any(target_os = "linux", target_os = "android")))]
impl ThreadClock {
    const SUPPORTED: bool = false;

    fn current() -> Option<Self> {
        None
    }

    fn read(self) -> Option<Duration> {
        None
    }
}

/// Fails if this system cannot limit the time of a step.
pub(crate) fn check_time_limits_supported() -> Result<()> {
    if ThreadClock::SUPPORTED {
        return Ok(());
    }
    Err(Error::Unsupported(
        "a time limit for views (limit_step_ms) needs Linux or Android".into(),
    ))
}

// ============================================================================
// Flags
// ============================================================================

/// A flag that work polls, and why it is set.
pub(crate) struct StepFlag {
    polled: Arc<AtomicBool>,
    state: Mutex<FlagState>,
}

#[derive(Default)]
struct FlagState {
    /// The view is dropped or the database closed. Stays.
    dropped: bool,
}

impl StepFlag {
    pub(crate) fn new(polled: Arc<AtomicBool>) -> Arc<Self> {
        Arc::new(Self {
            polled,
            state: Mutex::default(),
        })
    }

    pub(crate) fn polled(&self) -> &Arc<AtomicBool> {
        &self.polled
    }

    /// Stop the current step. [`Self::end_step`] takes it back.
    fn stop_step(&self) {
        let _state = lock(&self.state);
        self.polled.store(true, Ordering::Release);
    }

    fn stop_for_good(&self) {
        let mut state = lock(&self.state);
        state.dropped = true;
        self.polled.store(true, Ordering::Release);
    }

    /// The step has ended, and nobody will call [`Self::stop_step`] for it any more.
    fn end_step(&self) {
        // Under the lock, so that a drop is never undone.
        let state = lock(&self.state);
        if !state.dropped {
            self.polled.store(false, Ordering::Release);
        }
    }
}

/// Stops the work of one view.
pub(crate) struct StepControl {
    dropped: Arc<AtomicBool>,
    /// Wraps the token of the circuit, which all its operators and spines share. Only one exact
    /// step runs at a time.
    exact: Arc<StepFlag>,
    /// One flag for each running step of the fast path. Several commits run them at once, and one
    /// that takes too long must not stop the others.
    fast: Mutex<Vec<Arc<StepFlag>>>,
    /// In nanoseconds. Zero as long as no step was measured.
    last: AtomicU64,
    slowest: AtomicU64,
}

impl StepControl {
    /// `token` is the cancellation token of the circuit.
    pub(crate) fn new(token: Arc<AtomicBool>) -> Self {
        Self {
            dropped: Arc::default(),
            exact: StepFlag::new(token),
            fast: Mutex::default(),
            last: AtomicU64::new(0),
            slowest: AtomicU64::new(0),
        }
    }

    /// Stop everything that runs now or later. Cannot be undone.
    pub(crate) fn stop_for_good(&self) {
        let fast = lock(&self.fast);
        self.dropped.store(true, Ordering::Release);
        for flag in &*fast {
            flag.stop_for_good();
        }
        self.exact.stop_for_good();
    }

    /// Whether [`Self::stop_for_good`] was called. A step that takes too long does not count.
    #[inline]
    pub(crate) fn is_stopped_for_good(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }

    /// The flag behind [`Self::is_stopped_for_good`], for work that goes on next to the steps, such
    /// as a checkpoint. A step that is stopped must not end it.
    pub(crate) fn dropped(&self) -> &Arc<AtomicBool> {
        &self.dropped
    }

    pub(crate) fn exact(&self) -> &Arc<StepFlag> {
        &self.exact
    }

    /// Start a step of the fast path.
    pub(crate) fn begin_fast(&self) -> FastStep<'_> {
        let flag = StepFlag::new(Arc::default());
        let mut fast = lock(&self.fast);
        if self.is_stopped_for_good() {
            flag.stop_for_good();
        }
        fast.push(Arc::clone(&flag));
        FastStep {
            control: self,
            flag,
        }
    }

    /// The time of the last and of the slowest step, if one was measured.
    pub(crate) fn times(&self) -> (Option<Duration>, Option<Duration>) {
        let get = |time: &AtomicU64| match time.load(Ordering::Relaxed) {
            0 => None,
            nanos => Some(Duration::from_nanos(nanos)),
        };
        (get(&self.last), get(&self.slowest))
    }

    fn note_time(&self, time: Duration) {
        let nanos = u64::try_from(time.as_nanos()).unwrap_or(u64::MAX).max(1);
        self.last.store(nanos, Ordering::Relaxed);
        self.slowest.fetch_max(nanos, Ordering::Relaxed);
    }
}

/// A running step of the fast path.
pub(crate) struct FastStep<'a> {
    control: &'a StepControl,
    flag: Arc<StepFlag>,
}

impl FastStep<'_> {
    pub(crate) fn flag(&self) -> &Arc<StepFlag> {
        &self.flag
    }
}

impl Drop for FastStep<'_> {
    fn drop(&mut self) {
        lock(&self.control.fast).retain(|flag| !Arc::ptr_eq(flag, &self.flag));
    }
}

// ============================================================================
// Watching steps
// ============================================================================

/// The time limits of a view, and who enforces them.
#[derive(Clone)]
pub(crate) struct StepLimit {
    /// What the view may use in a commit.
    pub(crate) own: Option<Duration>,
    /// Its creator, and what all views of this user together may use in a commit.
    pub(crate) user: Option<(UserId, Duration)>,
    pub(crate) watcher: Arc<WatchShared>,
}

/// Stops steps that have used up their time. Its thread starts with the first view that has a
/// limit. It sleeps without a time limit while no step runs.
#[derive(Default)]
pub(crate) struct StepWatcher {
    shared: Arc<WatchShared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Default)]
pub(crate) struct WatchShared {
    state: Mutex<WatchState>,
    cv: Condvar,
}

#[derive(Default)]
struct WatchState {
    closed: bool,
    next_id: u64,
    steps: Vec<WatchedStep>,
    /// When the thread looks again. `None` while it waits for a step.
    wakes_at: Option<Instant>,
}

struct WatchedStep {
    id: u64,
    /// The clock of a thread that lives, because the step is taken out before it returns.
    clock: ThreadClock,
    /// Where `clock + wait_credit` is when the time is used up.
    stop_at: Duration,
    /// Non-CPU waiting time already credited from completed UDF waits in this step.
    wait_credit: Duration,
    /// Active blocking UDF wait `(wall_start, cpu_start)` so the watcher can expire a step while
    /// blocked without double-counting CPU time spent polling (NU-26).
    active_wait: Option<(Instant, Duration)>,
    /// Earliest moment the budget could be exhausted. `None` once the step was stopped.
    look_at: Option<Instant>,
    flag: Arc<StepFlag>,
}

impl StepWatcher {
    pub(crate) fn start(&self) -> Result<Arc<WatchShared>> {
        let mut thread = lock(&self.thread);
        if thread.is_none() {
            let shared = Arc::clone(&self.shared);
            *thread = Some(
                std::thread::Builder::new()
                    .name("fdb-view-steps".into())
                    .spawn(move || shared.run())?,
            );
        }
        Ok(Arc::clone(&self.shared))
    }
}

impl Drop for StepWatcher {
    fn drop(&mut self) {
        lock(&self.shared.state).closed = true;
        self.shared.cv.notify_all();
        if let Some(thread) = lock(&self.thread).take() {
            _ = thread.join();
        }
    }
}

impl WatchShared {
    fn run(&self) {
        let mut state = lock(&self.state);
        while !state.closed {
            let now = Instant::now();
            for step in &mut state.steps {
                if step.look_at.is_none_or(|at| at > now) {
                    continue;
                }
                // It ends when the thread does, which is after the step.
                let cpu_now = step.clock.read().unwrap_or(Duration::MAX);
                let active_extra = match step.active_wait {
                    Some((wall_start, cpu_start)) => {
                        let dw = now.saturating_duration_since(wall_start);
                        let dc = cpu_now.saturating_sub(cpu_start);
                        dw.saturating_sub(dc)
                    }
                    None => Duration::ZERO,
                };
                let effective = cpu_now
                    .saturating_add(step.wait_credit)
                    .saturating_add(active_extra);
                step.look_at = match step.stop_at.checked_sub(effective) {
                    Some(left) if !left.is_zero() => Some(now + left.max(MIN_SLEEP)),
                    _ => {
                        step.flag.stop_step();
                        None
                    }
                };
            }
            let next = state.steps.iter().filter_map(|step| step.look_at).min();
            state.wakes_at = next;
            state = match next {
                None => self.cv.wait(state).unwrap_or_else(|p| p.into_inner()),
                Some(at) => {
                    let sleep = at.saturating_duration_since(Instant::now());
                    self.cv
                        .wait_timeout(state, sleep)
                        .unwrap_or_else(|p| p.into_inner())
                        .0
                }
            };
        }
    }

    /// Stop `flag` once this thread has used `left`, unless [`Self::remove`] comes first.
    fn add(&self, clock: ThreadClock, now: Duration, left: Duration, flag: &Arc<StepFlag>) -> u64 {
        let look_at = Instant::now() + left;
        let mut state = lock(&self.state);
        let id = state.next_id;
        state.next_id += 1;
        state.steps.push(WatchedStep {
            id,
            clock,
            stop_at: now + left,
            wait_credit: Duration::ZERO,
            active_wait: None,
            look_at: Some(look_at),
            flag: Arc::clone(flag),
        });
        // Most steps end long before their limit. The thread then wakes up once per limit at most,
        // and not for each of them.
        if state.wakes_at.is_none_or(|at| look_at < at) {
            state.wakes_at = Some(look_at);
            self.cv.notify_all();
        }
        id
    }

    fn begin_udf_wait(&self, id: u64, wall_start: Instant, cpu_start: Duration) {
        let mut state = lock(&self.state);
        let Some(step) = state.steps.iter_mut().find(|s| s.id == id) else {
            return;
        };
        if step.look_at.is_none() {
            return;
        }
        step.active_wait = Some((wall_start, cpu_start));
        let effective = cpu_start.saturating_add(step.wait_credit);
        let left = step.stop_at.saturating_sub(effective);
        let wake = wall_start + left;
        step.look_at = Some(wake);
        if state.wakes_at.is_none_or(|at| wake < at) {
            state.wakes_at = Some(wake);
            self.cv.notify_all();
        }
    }

    fn end_udf_wait(&self, id: u64, extra_wait: Duration) {
        let mut state = lock(&self.state);
        let Some(step) = state.steps.iter_mut().find(|s| s.id == id) else {
            return;
        };
        step.active_wait = None;
        step.wait_credit = step.wait_credit.saturating_add(extra_wait);
        if step.look_at.is_none() {
            return;
        }
        let cpu_now = step.clock.read().unwrap_or(Duration::MAX);
        let effective = cpu_now.saturating_add(step.wait_credit);
        match step.stop_at.checked_sub(effective) {
            Some(left) if !left.is_zero() => {
                let wake = Instant::now() + left.max(MIN_SLEEP);
                step.look_at = Some(wake);
                if state.wakes_at.is_none_or(|at| wake < at) {
                    state.wakes_at = Some(wake);
                    self.cv.notify_all();
                }
            }
            _ => {
                step.flag.stop_step();
                step.look_at = None;
            }
        }
    }

    fn remove(&self, id: u64) {
        let mut state = lock(&self.state);
        if let Some(at) = state.steps.iter().position(|step| step.id == id) {
            state.steps.swap_remove(at);
        }
    }
}

// ============================================================================
// Time of one commit
// ============================================================================

/// Per-transaction override for in-memory view step time limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StepLimitOverride {
    /// Replaces each view's own `limit_step_ms` (`None` disables the per-view cap).
    pub(crate) per_view: Option<Duration>,
    /// Replaces each user's aggregate `in_memory_view_user_limit_step_ms`
    /// (`None` disables the per-user cap).
    pub(crate) per_user: Option<Duration>,
}

/// The time that the views of one commit have used. The fast path, the exact path and a second
/// attempt share the limit of a view, or a step could take three times as long.
///
/// The limit for all views of a user begins again with the exact path. If the fast path has used it
/// up, there would be no time left for any of them, and all would be evicted instead of those that do
/// not fit. So a commit can need twice this limit, but only once for the same views.
#[derive(Default)]
pub(crate) struct CommitSteps {
    pub(crate) refills: Vec<Arc<super::view::MaterializedView>>,
    /// `Some` if the transaction replaces the limits of its views.
    override_limits: Option<StepLimitOverride>,
    used: Vec<(ViewId, Duration)>,
    /// The sums for the users whose views share a limit, on the current path.
    used_by_user: Vec<(UserId, Duration)>,
    /// Views that already consumed their single NU-25 batch-boundary retry in this commit.
    udf_retried: Vec<ViewId>,
    /// In-memory views that already failed definitively on the fast path (e.g. after exhausting
    /// their single UDF retry) so the exact fallback evicts directly without re-running them.
    optimistic_evictions: Vec<(ViewId, Error)>,
}

fn used_by<K: Copy + PartialEq>(used: &[(K, Duration)], key: K) -> Duration {
    let entry = used.iter().find(|(k, _)| *k == key);
    entry.map_or(Duration::ZERO, |(_, used)| *used)
}

fn set_used<K: Copy + PartialEq>(used: &mut Vec<(K, Duration)>, key: K, time: Duration) {
    match used.iter_mut().find(|(k, _)| *k == key) {
        Some((_, used)) => *used = time,
        None => used.push((key, time)),
    }
}

impl CommitSteps {
    pub(crate) fn new(override_limits: Option<StepLimitOverride>) -> Self {
        Self {
            override_limits,
            ..Self::default()
        }
    }

    /// The time of `view`, which has the limits `limits`. A view without one is not measured either,
    /// so it costs nothing.
    pub(crate) fn timer(&self, view: ViewId, limits: Option<&StepLimit>) -> StepTimer {
        let used = used_by(&self.used, view);
        StepTimer {
            watch: limits.map(|limits| StepWatch {
                limit: limits.own.and_then(|own| match self.override_limits {
                    Some(ov) => ov.per_view,
                    None => Some(own),
                }),
                user: limits.user.and_then(|(user, default_limit)| {
                    let limit = match self.override_limits {
                        Some(ov) => ov.per_user?,
                        None => default_limit,
                    };
                    Some(UserWatch {
                        user,
                        limit,
                        before: used_by(&self.used_by_user, user),
                        view_before: used,
                    })
                }),
                watcher: Arc::clone(&limits.watcher),
            }),
            used,
        }
    }

    /// Keep the time for another attempt of this commit, and for the other views of the same user.
    pub(crate) fn keep(&mut self, view: ViewId, timer: &StepTimer) {
        let Some(watch) = &timer.watch else {
            return;
        };
        set_used(&mut self.used, view, timer.used);
        if let Some(of) = &watch.user {
            set_used(&mut self.used_by_user, of.user, of.used(timer.used));
        }
    }

    /// The exact path begins.
    pub(crate) fn begin_exact(&mut self) {
        self.used_by_user.clear();
    }

    pub(crate) fn mark_udf_retried(&mut self, view: ViewId) {
        if !self.udf_retried.contains(&view) {
            self.udf_retried.push(view);
        }
    }

    pub(crate) fn has_udf_retried(&self, view: ViewId) -> bool {
        self.udf_retried.contains(&view)
    }

    pub(crate) fn record_optimistic_eviction(&mut self, view: ViewId, err: Error) {
        if !self.optimistic_evictions.iter().any(|(v, _)| *v == view) {
            self.optimistic_evictions.push((view, err));
        }
    }

    pub(crate) fn take_optimistic_eviction(&mut self, view: ViewId) -> Option<Error> {
        let pos = self
            .optimistic_evictions
            .iter()
            .position(|(v, _)| *v == view)?;
        Some(self.optimistic_evictions.swap_remove(pos).1)
    }
}

struct StepWatch {
    limit: Option<Duration>,
    user: Option<UserWatch>,
    watcher: Arc<WatchShared>,
}

impl StepWatch {
    /// How long the view may still work after it has used `used`. `None` without a limit.
    fn left(&self, used: Duration) -> Option<Duration> {
        let own = self.limit.map(|limit| limit.saturating_sub(used));
        let of_user = (self.user.as_ref()).map(|of| of.limit.saturating_sub(of.used(used)));
        own.into_iter().chain(of_user).min()
    }
}

/// The limit that a view shares with the other views of its creator.
struct UserWatch {
    user: UserId,
    limit: Duration,
    /// What all of them had used on this path when the timer started, and the view on both.
    before: Duration,
    view_before: Duration,
}

impl UserWatch {
    /// What all views of the user have used on this path, if this one has used `view` on both.
    fn used(&self, view: Duration) -> Duration {
        self.before + view.saturating_sub(self.view_before)
    }
}

/// Measures and limits the work of one view in one commit.
pub(crate) struct StepTimer {
    watch: Option<StepWatch>,
    used: Duration,
}

impl StepTimer {
    /// Neither measures nor limits anything.
    pub(crate) fn off() -> Self {
        Self {
            watch: None,
            used: Duration::ZERO,
        }
    }

    /// The limit that is used up, if there is one.
    pub(crate) fn exceeded(&self) -> Option<EvictionReason> {
        let watch = self.watch.as_ref()?;
        if let Some(limit) = watch.limit.filter(|limit| self.used >= *limit) {
            return Some(EvictionReason::TooSlow { limit });
        }
        let of = watch.user.as_ref()?;
        (of.used(self.used) >= of.limit).then_some(EvictionReason::UserTooSlow { limit: of.limit })
    }

    /// Run a part of the step that polls `flag`. The caller makes sure that nothing else polls the
    /// flag meanwhile. If the time is used up, the part stops early or its result is not used, see
    /// [`Self::exceeded`]. It also stops if the [statement](stop::link) of this thread is cancelled,
    /// which [`stop::check_statement`] tells apart.
    pub(crate) fn run<T>(&mut self, flag: &Arc<StepFlag>, part: impl FnOnce() -> T) -> T {
        // The statement that commits stops the step when it is cancelled.
        let link = stop::link({
            let flag = Arc::clone(flag);
            move || flag.stop_step()
        });
        let clock = (self.watch.as_ref())
            .and_then(|_| ThreadClock::current())
            .and_then(|clock| Some((clock, clock.read()?)));
        let left = self.watch.as_ref().and_then(|watch| watch.left(self.used));
        let watched =
            self.watch
                .as_ref()
                .zip(clock)
                .zip(left)
                .map(|((watch, (clock, start)), left)| {
                    let id = watch.watcher.add(clock, start, left, flag);
                    (Arc::clone(&watch.watcher), id)
                });
        let wait_credit_ns = Arc::new(AtomicU64::new(0));
        let tracker_guard = clock.map(|(clk, start)| {
            let tracker: Arc<dyn crate::udf::UdfWaitTracker> = Arc::new(StepWaitTracker {
                clock: clk,
                start_cpu: start,
                budget: left,
                wait_credit_ns: Arc::clone(&wait_credit_ns),
                watched: watched.clone(),
            });
            crate::udf::with_udf_wait_tracker(tracker)
        });
        let stoppable = link.is_some() || watched.is_some();
        // Dropped on a panic as well.
        let _running = Running {
            clock,
            watched,
            wait_credit_ns,
            _tracker_guard: tracker_guard,
            link,
            flag,
            used: &mut self.used,
        };
        if stoppable {
            stop::polling(&flag.polled, part)
        } else {
            part()
        }
    }

    pub(crate) fn note_in(&self, control: &StepControl) {
        if self.watch.is_some() && !self.used.is_zero() {
            control.note_time(self.used);
        }
    }
}

struct StepWaitTracker {
    clock: ThreadClock,
    start_cpu: Duration,
    budget: Option<Duration>,
    wait_credit_ns: Arc<AtomicU64>,
    watched: Option<(Arc<WatchShared>, u64)>,
}

impl crate::udf::UdfWaitTracker for StepWaitTracker {
    fn remaining_deadline(&self) -> Option<Instant> {
        let budget = self.budget?;
        let cpu_now = self.clock.read().unwrap_or(self.start_cpu);
        let cpu_elapsed = cpu_now.saturating_sub(self.start_cpu);
        let wait_credit = Duration::from_nanos(self.wait_credit_ns.load(Ordering::Acquire));
        let used = cpu_elapsed.saturating_add(wait_credit);
        let left = budget.saturating_sub(used);
        Some(Instant::now() + left)
    }

    fn enter_wait(&self) -> crate::udf::UdfWaitGuard {
        let wall_start = Instant::now();
        let cpu_start = self.clock.read().unwrap_or(self.start_cpu);
        let deadline = self.budget.map(|budget| {
            let cpu_elapsed = cpu_start.saturating_sub(self.start_cpu);
            let wait_credit = Duration::from_nanos(self.wait_credit_ns.load(Ordering::Acquire));
            let used = cpu_elapsed.saturating_add(wait_credit);
            wall_start + budget.saturating_sub(used)
        });
        if let Some((watcher, id)) = &self.watched {
            watcher.begin_udf_wait(*id, wall_start, cpu_start);
        }
        let clock = self.clock;
        let credit = Arc::clone(&self.wait_credit_ns);
        let watched = self.watched.clone();
        crate::udf::UdfWaitGuard::new(deadline, move || {
            let wall_elapsed = wall_start.elapsed();
            let cpu_end = clock.read().unwrap_or(cpu_start);
            let cpu_elapsed = cpu_end.saturating_sub(cpu_start);
            // Only charge waiting time not already accounted for by the thread CPU clock,
            // so host polling spins are never double-counted (NU-26).
            let extra = wall_elapsed.saturating_sub(cpu_elapsed);
            let extra_ns = u64::try_from(extra.as_nanos()).unwrap_or(u64::MAX);
            if extra_ns > 0 {
                credit.fetch_add(extra_ns, Ordering::AcqRel);
            }
            if let Some((watcher, id)) = watched {
                watcher.end_udf_wait(id, extra);
            }
        })
    }
}

struct Running<'a> {
    /// And where it was at the start. `None` if the step is not measured.
    clock: Option<(ThreadClock, Duration)>,
    watched: Option<(Arc<WatchShared>, u64)>,
    wait_credit_ns: Arc<AtomicU64>,
    _tracker_guard: Option<crate::udf::CallContextGuard>,
    link: Option<stop::Link>,
    flag: &'a StepFlag,
    used: &'a mut Duration,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        // Restore thread-local wait tracker first.
        drop(self._tracker_guard.take());
        let stoppable = self.link.is_some() || self.watched.is_some();
        // After these two, nobody stops the step any more.
        if let Some((watcher, id)) = self.watched.take() {
            watcher.remove(id);
        }
        drop(self.link.take());
        if stoppable {
            self.flag.end_step();
        }
        let wait_credit = Duration::from_nanos(self.wait_credit_ns.load(Ordering::Acquire));
        if let Some((clock, start)) = self.clock
            && let Some(end) = clock.read()
        {
            *self.used += end.saturating_sub(start).saturating_add(wait_credit);
        } else if !wait_credit.is_zero() {
            *self.used += wait_credit;
        }
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
mod tests {
    use super::*;

    fn is_set(flag: &Arc<StepFlag>) -> bool {
        flag.polled().load(Ordering::Acquire)
    }

    /// Use CPU time until `done`, or fail after 20 s.
    fn work(mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(20));
            std::hint::spin_loop();
        }
    }

    fn limited(watcher: &StepWatcher, millis: u64) -> StepLimit {
        StepLimit {
            own: Some(Duration::from_millis(millis)),
            user: None,
            watcher: watcher.start().unwrap(),
        }
    }

    fn too_slow(limits: &StepLimit) -> Option<EvictionReason> {
        limits.own.map(|limit| EvictionReason::TooSlow { limit })
    }

    #[test]
    fn the_end_of_a_step_never_takes_back_a_drop() {
        let control = StepControl::new(Arc::default());
        control.exact().stop_step();
        assert!(is_set(control.exact()) && !control.is_stopped_for_good());
        control.exact().end_step();
        assert!(!is_set(control.exact()));

        let running = control.begin_fast();
        control.exact().stop_step();
        control.stop_for_good();
        control.exact().end_step();
        running.flag().end_step();
        let late = control.begin_fast();
        for flag in [control.exact(), running.flag(), late.flag()] {
            assert!(is_set(flag));
        }
        assert!(control.is_stopped_for_good());
        drop((running, late));
        assert!(lock(&control.fast).is_empty());
    }

    #[test]
    fn a_step_only_stops_itself_and_leaves_nothing_behind() {
        let watcher = StepWatcher::default();
        let control = StepControl::new(Arc::default());
        let own = limited(&watcher, 20);
        let (slow, quick) = (control.begin_fast(), control.begin_fast());
        let mut timer = CommitSteps::default().timer(ViewId(1), Some(&own));
        timer.run(slow.flag(), || {
            work(|| is_set(slow.flag()));
            // Loops that know no flag notice it as well.
            assert!(matches!(stop::check(), Err(Error::Cancelled)));
        });
        assert_eq!(timer.exceeded(), too_slow(&own));
        assert!(!is_set(quick.flag()) && !is_set(slow.flag()) && !control.is_stopped_for_good());
        assert!(stop::check().is_ok());
        let state = lock(&watcher.shared.state);
        assert!(state.steps.is_empty());
    }

    #[test]
    fn a_step_that_panics_is_no_longer_watched() {
        let watcher = StepWatcher::default();
        let control = StepControl::new(Arc::default());
        let own = limited(&watcher, 5);
        let mut timer = CommitSteps::default().timer(ViewId(1), Some(&own));
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            timer.run(control.exact(), || {
                work(|| is_set(control.exact()));
                std::panic::resume_unwind(Box::new(()))
            })
        }));
        assert!(unwound.is_err());
        assert!(lock(&watcher.shared.state).steps.is_empty());
        assert!(!is_set(control.exact()));
    }

    #[test]
    fn waiting_uses_no_time_and_attempts_share_the_limit() {
        let watcher = StepWatcher::default();
        let control = StepControl::new(Arc::default());
        let own = limited(&watcher, 60);
        let mut steps = CommitSteps::default();
        let flag = control.exact();

        let mut first = steps.timer(ViewId(1), Some(&own));
        first.run(flag, || std::thread::sleep(Duration::from_millis(200)));
        assert_eq!(first.exceeded(), None);
        assert!(first.used < Duration::from_millis(30), "{:?}", first.used);
        first.run(flag, || {
            let clock = ThreadClock::current().unwrap();
            let start = clock.read().unwrap();
            work(|| clock.read().unwrap() - start > Duration::from_millis(30));
        });
        assert_eq!(first.exceeded(), None);
        steps.keep(ViewId(1), &first);

        let mut second = steps.timer(ViewId(1), Some(&own));
        assert_eq!(second.used, first.used);
        let before = second.used;
        second.run(flag, || work(|| is_set(flag)));
        assert_eq!(second.exceeded(), too_slow(&own));
        assert!(
            second.used - before < Duration::from_millis(50),
            "{:?}",
            second.used
        );
        assert_eq!(steps.timer(ViewId(2), Some(&own)).used, Duration::ZERO);
    }

    #[test]
    fn a_transaction_replaces_the_limits_of_views_that_have_one() {
        let watcher = StepWatcher::default();
        let own = limited(&watcher, 20);
        let user_only = StepLimit {
            own: None,
            user: Some((UserId(1), Duration::from_millis(50))),
            watcher: watcher.start().unwrap(),
        };
        let both = StepLimit {
            own: Some(Duration::from_millis(20)),
            user: Some((UserId(1), Duration::from_millis(50))),
            watcher: watcher.start().unwrap(),
        };
        let effective = |ov: Option<StepLimitOverride>, limits: Option<&StepLimit>| {
            let timer = CommitSteps::new(ov).timer(ViewId(1), limits);
            timer
                .watch
                .map(|watch| (watch.limit, watch.user.map(|u| u.limit)))
        };
        let pv = Duration::from_secs(9);
        let pu = Duration::from_secs(12);
        // No override keeps defaults.
        assert_eq!(effective(None, Some(&own)), Some((own.own, None)));
        assert_eq!(
            effective(None, Some(&both)),
            Some((
                Some(Duration::from_millis(20)),
                Some(Duration::from_millis(50))
            ))
        );
        // Override both per-view and per-user.
        assert_eq!(
            effective(
                Some(StepLimitOverride {
                    per_view: Some(pv),
                    per_user: Some(pu),
                }),
                Some(&both)
            ),
            Some((Some(pv), Some(pu)))
        );
        // Override per-view only, disable per-user.
        assert_eq!(
            effective(
                Some(StepLimitOverride {
                    per_view: Some(pv),
                    per_user: None,
                }),
                Some(&both)
            ),
            Some((Some(pv), None))
        );
        // Disable per-view only, keep overridden per-user.
        assert_eq!(
            effective(
                Some(StepLimitOverride {
                    per_view: None,
                    per_user: Some(pu),
                }),
                Some(&both)
            ),
            Some((None, Some(pu)))
        );
        // Disable both.
        assert_eq!(
            effective(
                Some(StepLimitOverride {
                    per_view: None,
                    per_user: None,
                }),
                Some(&both)
            ),
            Some((None, None))
        );
        // A view without a configured per-view limit does not get one, while its per-user limit
        // still follows the override.
        assert_eq!(
            effective(
                Some(StepLimitOverride {
                    per_view: Some(pv),
                    per_user: Some(pu),
                }),
                Some(&user_only)
            ),
            Some((None, Some(pu)))
        );
        // A view without a configured per-user limit does not get one.
        assert_eq!(
            effective(
                Some(StepLimitOverride {
                    per_view: Some(pv),
                    per_user: Some(pu),
                }),
                Some(&own)
            ),
            Some((Some(pv), None))
        );
        // A view without any limits stays unmeasured.
        assert_eq!(
            effective(
                Some(StepLimitOverride {
                    per_view: Some(pv),
                    per_user: Some(pu),
                }),
                None
            ),
            None
        );
    }

    #[test]
    fn the_views_of_a_user_share_a_limit_in_each_commit() {
        let watcher = StepWatcher::default();
        let ms = Duration::from_millis;
        let limits = |user| StepLimit {
            user: Some((UserId(user), ms(50))),
            ..limited(&watcher, 30)
        };
        let (first, second) = (limits(1), limits(2));
        let mut steps = CommitSteps::default();
        let mut use_time = |view, limits: &StepLimit, time| {
            let mut timer = steps.timer(ViewId(view), Some(limits));
            timer.used += time;
            steps.keep(ViewId(view), &timer);
            let left = timer.watch.as_ref().unwrap().left(timer.used).unwrap();
            (timer.exceeded(), left)
        };
        assert_eq!(use_time(1, &first, ms(20)), (None, ms(10)));
        assert_eq!(use_time(2, &first, ms(20)), (None, ms(10)));
        // Another attempt of the first view counts its time once.
        assert_eq!(use_time(1, &first, ms(5)), (None, ms(5)));
        // The view has not used up its own time, but there is none left for the user.
        let shared = Some(EvictionReason::UserTooSlow { limit: ms(50) });
        assert_eq!(use_time(3, &first, ms(5)), (shared.clone(), ms(0)));
        assert_eq!(use_time(4, &first, ms(0)), (shared, ms(0)));
        assert_eq!(use_time(5, &second, ms(20)), (None, ms(10)));

        // The exact path has time for them again, but each view keeps what it has used.
        steps.begin_exact();
        let mut timer = steps.timer(ViewId(1), Some(&first));
        assert_eq!(timer.watch.as_ref().unwrap().left(timer.used), Some(ms(5)));
        timer.used += ms(4);
        steps.keep(ViewId(1), &timer);
        let timer = steps.timer(ViewId(4), Some(&first));
        assert_eq!(timer.exceeded(), None);
        assert_eq!(timer.watch.unwrap().left(ms(20)), Some(ms(10)));
        assert_eq!(steps.used_by_user, [(UserId(1), ms(4))]);

        // The next commit starts again, and can override per-view and per-user limits independently.
        let left = |ov| {
            let timer = CommitSteps::new(ov).timer(ViewId(1), Some(&first));
            timer.watch.unwrap().left(Duration::ZERO)
        };
        assert_eq!(left(None), Some(ms(30)));
        assert_eq!(
            left(Some(StepLimitOverride {
                per_view: Some(ms(80)),
                per_user: None,
            })),
            Some(ms(80))
        );
        assert_eq!(
            left(Some(StepLimitOverride {
                per_view: Some(ms(80)),
                per_user: Some(ms(60)),
            })),
            Some(ms(60))
        );
        assert_eq!(
            left(Some(StepLimitOverride {
                per_view: None,
                per_user: Some(ms(60)),
            })),
            Some(ms(60))
        );
        assert_eq!(
            left(Some(StepLimitOverride {
                per_view: None,
                per_user: None,
            })),
            None
        );
    }

    #[test]
    fn a_step_ends_when_its_user_has_no_time_left() {
        let watcher = StepWatcher::default();
        let control = StepControl::new(Arc::default());
        let limits = StepLimit {
            own: None,
            user: Some((UserId(1), Duration::from_millis(20))),
            watcher: watcher.start().unwrap(),
        };
        let mut timer = CommitSteps::default().timer(ViewId(1), Some(&limits));
        timer.run(control.exact(), || work(|| is_set(control.exact())));
        assert!(matches!(
            timer.exceeded(),
            Some(EvictionReason::UserTooSlow { .. })
        ));
        assert!(!is_set(control.exact()));
    }

    #[test]
    fn udf_wait_expires_while_blocked_does_not_double_charge_polling_and_leaves_unrelated_sleep_uncharged()
     {
        let watcher = StepWatcher::default();
        let control = StepControl::new(Arc::default());

        // 1. Unrelated sleep outside `enter_udf_wait` must remain uncharged (NU-26).
        let limits = limited(&watcher, 50);
        let mut timer = CommitSteps::default().timer(ViewId(1), Some(&limits));
        timer.run(control.exact(), || {
            std::thread::sleep(Duration::from_millis(80));
            assert!(!is_set(control.exact()));
        });
        assert_eq!(timer.exceeded(), None);
        assert!(
            timer.used < Duration::from_millis(20),
            "used={:?}",
            timer.used
        );

        // 2. Blocking inside `enter_udf_wait` expires the step flag WHILE blocked.
        let limits = limited(&watcher, 25);
        let mut timer = CommitSteps::default().timer(ViewId(2), Some(&limits));
        let mut fired_while_blocked = false;
        timer.run(control.exact(), || {
            let wait = crate::udf::enter_udf_wait();
            assert!(wait.deadline().is_some());
            let start = Instant::now();
            while !is_set(control.exact()) && start.elapsed() < Duration::from_secs(2) {
                std::thread::sleep(Duration::from_millis(2));
            }
            fired_while_blocked = is_set(control.exact());
        });
        assert!(
            fired_while_blocked,
            "watcher must set flag while blocked in UDF wait"
        );
        assert_eq!(timer.exceeded(), too_slow(&limits));

        // 3. Spinning CPU polling inside `enter_udf_wait` must not be double-counted.
        let limits = limited(&watcher, 200);
        let mut timer = CommitSteps::default().timer(ViewId(3), Some(&limits));
        let wall_start = Instant::now();
        timer.run(control.exact(), || {
            let _wait = crate::udf::enter_udf_wait();
            let spin_start = Instant::now();
            while spin_start.elapsed() < Duration::from_millis(20) {
                std::hint::spin_loop();
            }
        });
        let wall = wall_start.elapsed();
        assert_eq!(timer.exceeded(), None);
        // If CPU + wall were double-counted, `used` would be ~2x wall (>= 40ms).
        assert!(
            timer.used <= wall + Duration::from_millis(10),
            "spinning inside UDF wait was double-counted: used={:?}, wall={:?}",
            timer.used,
            wall
        );
    }
}
