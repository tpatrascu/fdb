//! Lazy worker pool, concurrency permits, crash throttling, idle retirement,
//! memory accounting, and NU-28 zero-activity telemetry.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::error::{Error, InvalidFunctionReason, Result, UdfFailure, UdfUnavailableReason};
use crate::exec::spill::{MemoryManager, MemoryReservation, ReservationKind};
use crate::exec::stop;
use crate::exec::udf::{FunctionId, UdfBatch};
use crate::types::UserId;
use fdb_udf_worker::{
    Config as WorkerConfig, Error as WorkerError, Input, Kind, Launcher, MAPPING_BYTES,
    MAX_ENTRIES, MAX_FILE, Worker, WorkerHandles, WorkerLauncher, WorkerProcess, worker_path,
};

use super::convert::{
    LazyReservation, map_worker_error, output_to_arrow, pack_arguments, scalar_to_kind,
    try_pack_borrowed_inputs,
};
use super::{CallOptions, UdfConfig, UdfDefinition, UdfStats};

/// Default idle timeout after which an unused worker is terminated and reaped (NU-5).
pub(crate) const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Consecutive crashes after which worker starts are throttled (§8).
pub(crate) const CRASH_THROTTLE_THRESHOLD: u32 = 3;

/// Minimum spacing between throttled worker starts (§8).
pub(crate) const DEFAULT_CRASH_THROTTLE_INTERVAL: Duration = Duration::from_secs(1);

/// Poll interval while waiting on a `Condvar` when an unlinked `stop::polling` flag is active.
const WAIT_RECHECK: Duration = Duration::from_millis(1);

/// Maximum export name length accepted by the V1 worker protocol.
const MAX_EXPORT_LEN: usize = 255;

/// Effective or invoking security principal for worker partitioning (NU-1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Principal {
    Host,
    User(UserId),
}

/// Partition key isolating workers across database opens, functions, principals,
/// ordinary view callers, and rights generations (NU-1, N3, N6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkerKey {
    pub instance_id: u64,
    pub function_id: FunctionId,
    /// Principal whose `EXECUTE` right authorized the call (caller, or view creator).
    pub effective: Principal,
    /// Invoking principal (distinguishes callers sharing a creator-bound ordinary view).
    pub invoker: Principal,
    /// Rights generation when the worker was authorized.
    pub rights_generation: u64,
}

/// Instrumentation counters verifying zero UDF runtime activity when disabled or empty (NU-28).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct UdfRuntimeActivity {
    pub discovery_calls: u64,
    pub pool_creations: u64,
    pub threads_started: u64,
    pub timers_scheduled: u64,
    pub mappings_created: u64,
    pub memory_reservations: u64,
    pub launcher_calls: u64,
}

#[derive(Default)]
struct AtomicActivity {
    discovery_calls: AtomicU64,
    pool_creations: AtomicU64,
    threads_started: AtomicU64,
    timers_scheduled: AtomicU64,
    mappings_created: AtomicU64,
    memory_reservations: AtomicU64,
    launcher_calls: AtomicU64,
}

impl AtomicActivity {
    fn snapshot(&self) -> UdfRuntimeActivity {
        UdfRuntimeActivity {
            discovery_calls: self.discovery_calls.load(Ordering::Acquire),
            pool_creations: self.pool_creations.load(Ordering::Acquire),
            threads_started: self.threads_started.load(Ordering::Acquire),
            timers_scheduled: self.timers_scheduled.load(Ordering::Acquire),
            mappings_created: self.mappings_created.load(Ordering::Acquire),
            memory_reservations: self.memory_reservations.load(Ordering::Acquire),
            launcher_calls: self.launcher_calls.load(Ordering::Acquire),
        }
    }
}

#[derive(Default)]
struct AtomicUdfStats {
    calls: AtomicU64,
    rows: AtomicU64,
    starts: AtomicU64,
    crashes: AtomicU64,
    wait_nanos: AtomicU64,
}

impl AtomicUdfStats {
    fn snapshot(&self) -> UdfStats {
        UdfStats {
            calls: self.calls.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
            starts: self.starts.load(Ordering::Relaxed),
            crashes: self.crashes.load(Ordering::Relaxed),
            wait_time: Duration::from_nanos(self.wait_nanos.load(Ordering::Relaxed)),
        }
    }

    fn record_wait(&self, elapsed: Duration) {
        let ns = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        if ns > 0 {
            self.wait_nanos.fetch_add(ns, Ordering::Relaxed);
        }
    }
}

struct LaunchJob {
    handles: WorkerHandles,
    launcher: Arc<dyn WorkerLauncher>,
    reply: mpsc::SyncSender<fdb_udf_worker::Result<Box<dyn WorkerProcess>>>,
}

struct PoolThreads {
    launcher_tx: mpsc::SyncSender<LaunchJob>,
    launcher_handle: Option<JoinHandle<()>>,
    reaper_handle: Option<JoinHandle<()>>,
}

enum ThreadState {
    Stopped,
    Starting,
    Running(PoolThreads),
}

/// A moment to measure how long a worker is idle. The clock is up to a few milliseconds behind, but it
/// costs a fifth of an [`Instant`], which every call would read twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RoughTime(Duration);

impl RoughTime {
    #[cfg(target_os = "linux")]
    fn now() -> Self {
        let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
        // SAFETY: the kernel fills the live, aligned timespec, and then the result is 0.
        let time = unsafe {
            let failed = libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, time.as_mut_ptr());
            assert_eq!(failed, 0, "this clock exists since Linux 2.6.32");
            time.assume_init()
        };
        Self(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
    }

    #[cfg(not(target_os = "linux"))]
    fn now() -> Self {
        static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        Self(START.get_or_init(Instant::now).elapsed())
    }

    fn elapsed(self) -> Duration {
        Self::now().0.saturating_sub(self.0)
    }
}

/// A worker and its memory. In a box, because it changes its place twice in every call.
struct PooledWorker {
    worker: Worker,
    _reservation: MemoryReservation,
}

struct IdleWorker {
    key: WorkerKey,
    pooled: Box<PooledWorker>,
    idle_since: RoughTime,
}

#[derive(Default)]
struct CrashThrottle {
    consecutive_crashes: u32,
    last_throttled_at: Option<Instant>,
}

struct PoolInner {
    active_leases: usize,
    starting: usize,
    validators: usize,
    idle: VecDeque<IdleWorker>,
    waiters: VecDeque<u64>,
    next_waiter_id: u64,
    throttles: HashMap<WorkerKey, CrashThrottle>,
    retired_functions: HashSet<FunctionId>,
    min_rights_generation: u64,
    min_user_generation: HashMap<UserId, u64>,
    threads: ThreadState,
    reaper_stop: bool,
    reaper_sleeping_empty: bool,
    draining: bool,
    closed: bool,
    idle_timeout: Duration,
    throttle_interval: Duration,
}

impl PoolInner {
    fn new() -> Self {
        Self {
            active_leases: 0,
            starting: 0,
            validators: 0,
            idle: VecDeque::new(),
            waiters: VecDeque::new(),
            next_waiter_id: 1,
            throttles: HashMap::new(),
            retired_functions: HashSet::new(),
            min_rights_generation: 0,
            min_user_generation: HashMap::new(),
            threads: ThreadState::Stopped,
            reaper_stop: false,
            reaper_sleeping_empty: false,
            draining: false,
            closed: false,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            throttle_interval: DEFAULT_CRASH_THROTTLE_INTERVAL,
        }
    }

    #[inline]
    fn in_use(&self) -> usize {
        self.active_leases + self.starting + self.validators
    }

    #[inline]
    fn total_slots(&self) -> usize {
        self.in_use() + self.idle.len()
    }

    #[inline]
    fn is_user_obsolete(&self, principal: Principal, rights_generation: u64) -> bool {
        match principal {
            Principal::Host => false,
            Principal::User(uid) => self
                .min_user_generation
                .get(&uid)
                .is_some_and(|&min_gen| rights_generation < min_gen),
        }
    }

    #[inline]
    fn is_key_obsolete(&self, key: &WorkerKey) -> bool {
        let non_host = key.effective != Principal::Host || key.invoker != Principal::Host;
        self.closed
            || self.retired_functions.contains(&key.function_id)
            || (non_host && key.rights_generation < self.min_rights_generation)
            || self.is_user_obsolete(key.effective, key.rights_generation)
            || self.is_user_obsolete(key.invoker, key.rights_generation)
    }
}

/// Instrumented wrapper around either the host-supplied launcher or the default sibling launcher.
struct TrackedLauncher {
    custom: Option<Arc<dyn WorkerLauncher>>,
    activity: Arc<AtomicActivity>,
    stats: Arc<AtomicUdfStats>,
}

impl WorkerLauncher for TrackedLauncher {
    fn launch(&self, handles: WorkerHandles) -> fdb_udf_worker::Result<Box<dyn WorkerProcess>> {
        let res = match &self.custom {
            Some(launcher) => {
                self.activity.launcher_calls.fetch_add(1, Ordering::Relaxed);
                launcher.launch(handles)
            }
            None => {
                self.activity
                    .discovery_calls
                    .fetch_add(1, Ordering::Relaxed);
                let executable = worker_path().map_err(|_| WorkerError::UdfUnavailable)?;
                self.activity.launcher_calls.fetch_add(1, Ordering::Relaxed);
                Launcher {
                    executable: Some(executable),
                }
                .launch(handles)
            }
        };
        if res.is_ok() {
            self.stats.starts.fetch_add(1, Ordering::Relaxed);
        }
        res
    }
}

/// Relays `WorkerLauncher::launch` to the pool's persistent launcher thread so `PR_SET_PDEATHSIG`
/// binds every pooled worker to that long-lived thread.
struct ThreadRelayLauncher {
    tx: mpsc::SyncSender<LaunchJob>,
    inner: Arc<dyn WorkerLauncher>,
}

impl WorkerLauncher for ThreadRelayLauncher {
    fn launch(&self, handles: WorkerHandles) -> fdb_udf_worker::Result<Box<dyn WorkerProcess>> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.tx
            .send(LaunchJob {
                handles,
                launcher: Arc::clone(&self.inner),
                reply: reply_tx,
            })
            .map_err(|_| WorkerError::UdfUnavailable)?;
        reply_rx.recv().map_err(|_| WorkerError::UdfUnavailable)?
    }
}

/// Per-database lazy native UDF runtime.
///
/// When `config.enabled` is `false` or no live function definitions exist, this struct starts no
/// threads, allocates no mappings, reserves no memory, schedules no timers, and never probes for
/// `fdb-udf-worker` (NU-28).
pub struct UdfRuntime {
    config: UdfConfig,
    memory: Arc<MemoryManager>,
    stats: Arc<AtomicUdfStats>,
    activity: Arc<AtomicActivity>,
    inner: Arc<Mutex<PoolInner>>,
    cv: Arc<Condvar>,
    reaper_cv: Arc<Condvar>,
    has_invalidations: AtomicBool,
    has_throttles: AtomicBool,
    /// The [`RoughTime`] of the end of the last call, in nanoseconds.
    last_call: AtomicU64,
}

/// After a call, workers poll for a few microseconds and then sleep. Commits that follow each other
/// within this time have to wake them only once.
const REST: Duration = Duration::from_millis(1);

#[allow(clippy::large_enum_variant)]
enum SlotOutcome {
    Reused(IdleWorker),
    LaunchNew,
}

/// RAII guard for a `starting` permit until converted into a lease or dropped on error.
struct StartPermit<'a> {
    runtime: &'a UdfRuntime,
    active: bool,
}

impl<'a> StartPermit<'a> {
    fn promote_to_lease(mut self) {
        let mut inner = self.runtime.inner.lock().unwrap();
        inner.starting -= 1;
        inner.active_leases += 1;
        self.active = false;
    }
}

impl Drop for StartPermit<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut inner = self.runtime.inner.lock().unwrap();
            inner.starting -= 1;
            self.runtime.cv.notify_all();
        }
    }
}

/// RAII guard for a `validators` permit.
struct ValidatorPermit<'a> {
    runtime: &'a UdfRuntime,
}

impl Drop for ValidatorPermit<'_> {
    fn drop(&mut self) {
        let mut inner = self.runtime.inner.lock().unwrap();
        inner.validators -= 1;
        self.runtime.cv.notify_all();
    }
}

/// RAII guard for an active worker lease (`active_leases`).
struct WorkerLease<'a> {
    runtime: &'a UdfRuntime,
    key: WorkerKey,
    pooled: Option<Box<PooledWorker>>,
    reusable: bool,
    /// Whether it was in use a moment ago, so nobody looked if it is still alive.
    unchecked: bool,
}

impl Drop for WorkerLease<'_> {
    fn drop(&mut self) {
        let pooled = self.pooled.take();
        // `reusable` is only true after a successful reply (worker just responded) or after
        // an explicit `Worker::is_alive()` check on a clean row error.
        let alive = self.reusable;
        let mut to_drop: Option<Box<PooledWorker>> = None;
        let now = RoughTime::now();
        (self.runtime.last_call).store(now.0.as_nanos() as u64, Ordering::Relaxed);
        {
            let mut inner = self.runtime.inner.lock().unwrap();
            inner.active_leases -= 1;
            let mut pushed_idle = false;
            if let Some(pooled) = pooled {
                if alive && !inner.draining && !inner.is_key_obsolete(&self.key) {
                    inner.idle.push_back(IdleWorker {
                        key: self.key,
                        pooled,
                        idle_since: now,
                    });
                    pushed_idle = true;
                } else {
                    to_drop = Some(pooled);
                }
            }
            if !inner.waiters.is_empty() || inner.draining {
                self.runtime.cv.notify_all();
            }
            if pushed_idle && inner.reaper_sleeping_empty {
                inner.reaper_sleeping_empty = false;
                self.runtime.reaper_cv.notify_one();
            }
        }
        // Drop and reap outside `PoolInner`.
        drop(to_drop);
    }
}

impl UdfRuntime {
    pub(crate) fn new(config: UdfConfig, memory: Arc<MemoryManager>) -> Self {
        Self {
            config,
            memory,
            stats: Arc::new(AtomicUdfStats::default()),
            activity: Arc::new(AtomicActivity::default()),
            inner: Arc::new(Mutex::new(PoolInner::new())),
            cv: Arc::new(Condvar::new()),
            reaper_cv: Arc::new(Condvar::new()),
            has_invalidations: AtomicBool::new(false),
            has_throttles: AtomicBool::new(false),
            last_call: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    #[inline]
    pub fn config(&self) -> &UdfConfig {
        &self.config
    }

    pub fn stats(&self) -> UdfStats {
        self.stats.snapshot()
    }

    #[doc(hidden)]
    pub fn runtime_activity(&self) -> UdfRuntimeActivity {
        self.activity.snapshot()
    }

    /// Number of currently idle pooled workers (for tests and diagnostics).
    #[doc(hidden)]
    pub fn idle_worker_count(&self) -> usize {
        self.inner.lock().unwrap().idle.len()
    }

    /// Whether pool background threads are currently running.
    #[doc(hidden)]
    pub fn has_pool_threads(&self) -> bool {
        !matches!(self.inner.lock().unwrap().threads, ThreadState::Stopped)
    }

    /// Override idle worker retirement timeout (for fast deterministic tests).
    #[doc(hidden)]
    pub fn set_idle_timeout_for_test(&self, timeout: Duration) {
        let mut inner = self.inner.lock().unwrap();
        inner.idle_timeout = timeout;
        self.reaper_cv.notify_all();
    }

    /// Override crash-throttle spacing (for fast deterministic tests).
    #[doc(hidden)]
    pub fn set_crash_throttle_interval_for_test(&self, interval: Duration) {
        let mut inner = self.inner.lock().unwrap();
        inner.throttle_interval = interval;
        self.cv.notify_all();
    }

    fn effective_memory(&self, def: &UdfDefinition) -> usize {
        def.memory.unwrap_or(self.config.memory)
    }

    fn effective_timeout(&self, def: &UdfDefinition) -> Duration {
        def.timeout.unwrap_or(self.config.timeout)
    }

    fn worker_charge_bytes(&self, function_memory: usize, code_len: usize) -> usize {
        function_memory
            .saturating_add(MAPPING_BYTES)
            .saturating_add(code_len.next_multiple_of(4096))
    }

    fn check_code_and_export(function: &str, code: &[u8], export: &str) -> Result<()> {
        if code.is_empty() || code.len() > MAX_FILE {
            return Err(Error::InvalidFunction {
                function: function.to_string(),
                reason: InvalidFunctionReason::InvalidFile,
            });
        }
        if export.is_empty()
            || export.len() > MAX_EXPORT_LEN
            || export.contains('\0')
            || export == "fdb_udf_init"
        {
            return Err(Error::InvalidFunction {
                function: function.to_string(),
                reason: InvalidFunctionReason::MissingExport,
            });
        }
        Ok(())
    }

    fn tracked_launcher(&self) -> Arc<dyn WorkerLauncher> {
        Arc::new(TrackedLauncher {
            custom: self.config.launcher.clone(),
            activity: Arc::clone(&self.activity),
            stats: Arc::clone(&self.stats),
        })
    }

    /// Reserve `bytes` in `MemoryManager`, evicting oldest idle workers if global memory is tight.
    fn reserve_worker_memory(
        &self,
        label: &'static str,
        bytes: usize,
    ) -> Result<MemoryReservation> {
        let mut res = self
            .memory
            .reserve_with_kind(label, ReservationKind::Olap, None);
        loop {
            self.activity
                .memory_reservations
                .fetch_add(1, Ordering::Relaxed);
            match res.try_grow(bytes) {
                Ok(_) => return Ok(res),
                Err(err @ Error::MemoryLimitExceeded { .. }) => {
                    let evicted = {
                        let mut inner = self.inner.lock().unwrap();
                        inner.idle.pop_front()
                    };
                    if let Some(worker) = evicted {
                        // Drop outside `PoolInner` so its `MemoryReservation` frees immediately.
                        drop(worker);
                        self.cv.notify_all();
                        continue;
                    }
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Register a cancellation link that wakes `self.cv` if the current statement is cancelled.
    /// Must NEVER be called while holding `self.inner`.
    fn link_cancellation(&self) -> Option<stop::Link> {
        let inner = Arc::clone(&self.inner);
        let cv = Arc::clone(&self.cv);
        stop::link(move || {
            let _guard = inner.lock().unwrap_or_else(|p| p.into_inner());
            cv.notify_all();
        })
    }

    /// Run disposable validation on the creating thread (NU-3, NU-14).
    /// Counts against `config.workers` without constructing the execution pool or threads.
    #[allow(clippy::too_many_arguments)]
    pub fn validate(
        &self,
        function_name: &str,
        code: &[u8],
        export: &str,
        result_type: crate::types::ScalarType,
        memory_override: Option<usize>,
        timeout_override: Option<Duration>,
        deadline: Option<Instant>,
    ) -> Result<()> {
        if !self.config.enabled {
            return Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Disabled,
            });
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            let _ = (
                function_name,
                code,
                export,
                result_type,
                memory_override,
                timeout_override,
                deadline,
            );
            return Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::UnsupportedPlatform,
            });
        }
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            Self::check_code_and_export(function_name, code, export)?;
            stop::check()?;

            let _permit = self.acquire_validator_permit(function_name, deadline)?;
            let function_memory = memory_override.unwrap_or(self.config.memory);
            let charge = self.worker_charge_bytes(function_memory, code.len());
            let _mem = self.reserve_worker_memory("udf_validator", charge)?;

            self.activity
                .mappings_created
                .fetch_add(1, Ordering::Relaxed);
            let launcher = self.tracked_launcher();
            let wcfg = WorkerConfig {
                timeout: timeout_override.unwrap_or(self.config.timeout),
                poll: self.config.poll,
                memory: function_memory,
                output: scalar_to_kind(result_type),
                ..WorkerConfig::default()
            };
            let flag = stop::flag();
            let cancel = || flag.load(Ordering::Relaxed);
            Worker::validate_until(launcher.as_ref(), code, export, wcfg, deadline, &cancel)
                .map_err(|err| map_worker_error(function_name, err, None))
        }
    }

    fn acquire_validator_permit(
        &self,
        function_name: &str,
        deadline: Option<Instant>,
    ) -> Result<ValidatorPermit<'_>> {
        let _link = self.link_cancellation();
        struct WaitRecorder<'a> {
            runtime: &'a UdfRuntime,
            start: Instant,
            waited: bool,
        }
        impl Drop for WaitRecorder<'_> {
            fn drop(&mut self) {
                if self.waited {
                    self.runtime.record_wait(self.start.elapsed());
                }
            }
        }
        let mut wait_rec = WaitRecorder {
            runtime: self,
            start: Instant::now(),
            waited: false,
        };
        let mut my_id: Option<u64> = None;

        loop {
            let mut evicted: Option<IdleWorker> = None;
            let result: Result<bool> = {
                let mut inner = self.inner.lock().unwrap();
                if inner.closed {
                    if let Some(id) = my_id.take() {
                        remove_waiter(&mut inner.waiters, id);
                        self.cv.notify_all();
                    }
                    return Err(Error::UdfUnavailable {
                        reason: UdfUnavailableReason::Launch,
                    });
                }
                if stop::check().is_err() {
                    if let Some(id) = my_id.take() {
                        remove_waiter(&mut inner.waiters, id);
                        self.cv.notify_all();
                    }
                    return Err(Error::Cancelled);
                }
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    if let Some(id) = my_id.take() {
                        remove_waiter(&mut inner.waiters, id);
                        self.cv.notify_all();
                    }
                    return Err(Error::UdfFailed {
                        function: function_name.to_string(),
                        reason: UdfFailure::Timeout,
                    });
                }

                let turn = my_id.is_none_or(|id| inner.waiters.front() == Some(&id));
                if turn && !inner.draining && inner.in_use() < self.config.workers {
                    if inner.total_slots() >= self.config.workers {
                        evicted = inner.idle.pop_front();
                    }
                    if let Some(id) = my_id.take() {
                        remove_waiter(&mut inner.waiters, id);
                    }
                    inner.validators += 1;
                    self.cv.notify_all();
                    Ok(true)
                } else {
                    if my_id.is_none() {
                        let id = inner.next_waiter_id;
                        inner.next_waiter_id += 1;
                        inner.waiters.push_back(id);
                        my_id = Some(id);
                    }
                    wait_rec.waited = true;
                    let timeout = next_wait_slice(deadline);
                    let _ = self.cv.wait_timeout(inner, timeout).unwrap();
                    Ok(false)
                }
            };
            drop(evicted);
            if result? {
                return Ok(ValidatorPermit { runtime: self });
            }
        }
    }

    /// Whether no function was called for a while, so that the workers sleep deeply.
    pub(crate) fn is_resting(&self) -> bool {
        let last = Duration::from_nanos(self.last_call.load(Ordering::Relaxed));
        RoughTime(last).elapsed() >= REST
    }

    /// Best-effort pre-wake of an already-idle matching worker (NU-5, N5.6).
    /// Never blocks, never reserves across operators, and does nothing if disabled, `poll == 0`,
    /// or cold.
    pub fn pre_wake(&self, key: WorkerKey, def: &UdfDefinition) {
        if !self.config.enabled || self.config.poll.is_zero() || stop::check().is_err() {
            return;
        }
        let idle_worker = {
            let mut inner = self.inner.lock().unwrap();
            if inner.draining || inner.is_key_obsolete(&key) {
                return;
            }
            let pos = inner.idle.iter().rposition(|w| w.key == key);
            let Some(pos) = pos else {
                return;
            };
            let w = inner.idle.remove(pos).unwrap();
            inner.active_leases += 1;
            w
        };
        let IdleWorker {
            key,
            mut pooled,
            idle_since,
        } = idle_worker;
        let worker = &mut pooled.worker;
        let alive = (idle_since.elapsed() < Duration::from_millis(10) || worker.is_alive())
            && worker.pre_wake().is_ok();
        let mut to_drop = None;
        {
            let mut inner = self.inner.lock().unwrap();
            inner.active_leases -= 1;
            let mut pushed_idle = false;
            if alive && !inner.draining && !inner.is_key_obsolete(&key) {
                // It was not used, so its time goes on. The oldest one stays at the front.
                let at = (inner.idle).partition_point(|other| other.idle_since <= idle_since);
                inner.idle.insert(
                    at,
                    IdleWorker {
                        key,
                        pooled,
                        idle_since,
                    },
                );
                pushed_idle = true;
            } else {
                if !alive {
                    self.record_crash_locked(&mut inner, key);
                }
                to_drop = Some(pooled);
            }
            if !inner.waiters.is_empty() || inner.draining {
                self.cv.notify_all();
            }
            if pushed_idle && inner.reaper_sleeping_empty {
                inner.reaper_sleeping_empty = false;
                self.reaper_cv.notify_one();
            }
        }
        let _ = def;
        drop(to_drop);
    }

    /// Execute one logical batch against a pooled worker for `(key, def)`.
    pub fn call(
        &self,
        key: WorkerKey,
        def: &UdfDefinition,
        batch: UdfBatch<'_>,
        options: CallOptions,
    ) -> Result<arrow_array::ArrayRef> {
        if !self.config.enabled {
            return Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Disabled,
            });
        }
        if batch.function.id != def.id || key.function_id != def.id {
            return Err(Error::StatementInvalidated(format!(
                "function '{}' definition changed",
                def.name
            )));
        }
        stop::check()?;
        if self.has_invalidations.load(Ordering::Relaxed) {
            let inner = self.inner.lock().unwrap();
            if inner.is_key_obsolete(&key) {
                return Err(Error::StatementInvalidated(format!(
                    "function '{}' is no longer available in this security context",
                    def.name
                )));
            }
        }

        // Pack and filter active rows BEFORE acquiring a worker slot so empty/all-NULL batches
        // skip the worker completely (NU-7) and nested argument evaluation never holds a worker.
        let mut stage_res = LazyReservation::new(&self.memory, "udf_staging");
        let active =
            crate::exec::udf::resolve_active_rows(&batch, |bytes| stage_res.try_grow(bytes))?;
        if active.is_empty() {
            return Ok(arrow_array::new_null_array(
                &def.signature.result().to_data_type().to_arrow_type(),
                batch.rows,
            ));
        }

        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            let _ = options;
            return Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::UnsupportedPlatform,
            });
        }

        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            Self::check_code_and_export(&def.name, &def.code, &def.export)?;
            let mut input_buf = [Input {
                kind: Kind::Bool,
                values: &[],
                offsets: &[],
            }; MAX_ENTRIES];
            let staged;
            let inputs: &[Input<'_>] =
                if let Some(len) = try_pack_borrowed_inputs(&batch, &active, &mut input_buf) {
                    staged = None;
                    &input_buf[..len]
                } else {
                    let owned = pack_arguments(&batch, &active, &mut stage_res)?;
                    if stage_res.reserved() > 0 {
                        self.activity
                            .memory_reservations
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    staged = Some(owned);
                    staged.as_ref().unwrap().fill_inputs(&mut input_buf)
                };
            let dense_rows = active.len();

            // Immutable view maintenance retries Crash or per-part Timeout once in a fresh worker
            // before any results reach the operator, sharing remaining step deadline across
            // attempts (NU-25, NU-26).
            let max_attempts = if options.retry_on_worker_fault && def.immutable {
                2
            } else {
                1
            };

            let observe_wait = super::has_wait_observer();

            let mut attempt = 0;
            // The worker may have ended before the call, which we only learn from the crash.
            let mut may_replace = def.immutable;
            loop {
                stop::check()?;
                let effective_deadline =
                    merge_deadlines(options.deadline, super::remaining_udf_deadline());
                if effective_deadline.is_some_and(|d| Instant::now() >= d) {
                    return Err(Error::UdfFailed {
                        function: def.name.to_string(),
                        reason: UdfFailure::Timeout,
                    });
                }

                // Acquire a matching idle worker or launch a fresh one within global limits.
                // Never retry launch refusal, OOM, cancellation, or deadline exhaustion.
                let mut lease = match self.acquire_worker(key, def, effective_deadline) {
                    Ok(lease) => lease,
                    Err(err) => {
                        if matches!(
                            err,
                            Error::UdfFailed {
                                reason: UdfFailure::Timeout,
                                ..
                            }
                        ) && stop::check().is_err()
                        {
                            return Err(Error::Cancelled);
                        }
                        let step_deadline_hit =
                            merge_deadlines(options.deadline, super::remaining_udf_deadline())
                                .is_some_and(|d| Instant::now() >= d);
                        let retryable = matches!(
                            err,
                            Error::UdfFailed {
                                reason: UdfFailure::Crash | UdfFailure::Timeout,
                                ..
                            }
                        ) && !step_deadline_hit
                            && stop::check().is_ok();
                        if retryable && attempt + 1 < max_attempts {
                            super::note_udf_retry_used();
                            attempt += 1;
                            continue;
                        }
                        return Err(err);
                    }
                };

                self.stats.calls.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .rows
                    .fetch_add(dense_rows as u64, Ordering::Relaxed);

                let cancel = || stop::check().is_err();
                let call_start = observe_wait.then(Instant::now);
                let (result, call_deadline) = {
                    let wait = super::enter_udf_wait();
                    let call_deadline = merge_deadlines(options.deadline, wait.deadline());
                    let worker = &mut lease.pooled.as_mut().unwrap().worker;
                    let res = worker.call_until(
                        dense_rows,
                        inputs,
                        options.last_use,
                        call_deadline,
                        &cancel,
                    );
                    (res, call_deadline)
                };
                if let Some(start) = call_start {
                    super::note_wait_elapsed(start.elapsed());
                }

                match result {
                    Ok(output) => {
                        lease.reusable = true;
                        if self.has_throttles.load(Ordering::Relaxed) {
                            let mut inner = self.inner.lock().unwrap();
                            inner.throttles.remove(&key);
                            if inner.throttles.is_empty() {
                                self.has_throttles.store(false, Ordering::Relaxed);
                            }
                        }
                        // Release worker back to pool before converting output to Arrow!
                        drop(lease);
                        drop(staged);
                        drop(stage_res);
                        let column = output_to_arrow(
                            batch.rows,
                            def.signature.result(),
                            active.indices(),
                            output,
                            &self.memory,
                        )?;
                        stop::check()?;
                        return Ok(column);
                    }
                    Err(err) => {
                        let keep_alive = matches!(err, WorkerError::Failed(_))
                            && (lease.pooled.as_mut())
                                .is_some_and(|pooled| pooled.worker.is_alive());
                        lease.reusable = keep_alive;
                        if matches!(err, WorkerError::Crash) {
                            let mut inner = self.inner.lock().unwrap();
                            self.record_crash_locked(&mut inner, key);
                        }
                        let was_unchecked = lease.unchecked;
                        // Reap failed worker & discard all parts before any retry or return.
                        drop(lease);

                        if matches!(err, WorkerError::Timeout) && stop::check().is_err() {
                            return Err(Error::Cancelled);
                        }
                        let step_deadline_hit = call_deadline.is_some_and(|d| Instant::now() >= d);
                        let retryable = match err {
                            WorkerError::Crash => !step_deadline_hit && stop::check().is_ok(),
                            WorkerError::Timeout => !step_deadline_hit && stop::check().is_ok(),
                            _ => false,
                        };
                        if retryable
                            && matches!(err, WorkerError::Crash)
                            && was_unchecked
                            && std::mem::take(&mut may_replace)
                        {
                            continue;
                        }
                        if retryable && attempt + 1 < max_attempts {
                            super::note_udf_retry_used();
                            attempt += 1;
                            continue;
                        }
                        return Err(map_worker_error(&def.name, err, active.indices()));
                    }
                }
            }
        }
    }

    fn record_wait(&self, elapsed: Duration) {
        self.stats.record_wait(elapsed);
        super::note_wait_elapsed(elapsed);
    }

    fn record_crash_locked(&self, inner: &mut PoolInner, key: WorkerKey) {
        self.stats.crashes.fetch_add(1, Ordering::Relaxed);
        let entry = inner.throttles.entry(key).or_default();
        entry.consecutive_crashes = entry.consecutive_crashes.saturating_add(1);
        if entry.consecutive_crashes >= CRASH_THROTTLE_THRESHOLD {
            entry.last_throttled_at = Some(Instant::now());
        }
        self.has_throttles.store(true, Ordering::Relaxed);
    }

    /// Wait out crash-throttle backoff for `key` without holding a worker slot.
    fn wait_crash_throttle(
        &self,
        key: WorkerKey,
        function_name: &str,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let _link = self.link_cancellation();
        loop {
            let sleep_for = {
                let mut inner = self.inner.lock().unwrap();
                if inner.is_key_obsolete(&key) {
                    return Err(Error::StatementInvalidated(format!(
                        "function '{function_name}' is no longer available"
                    )));
                }
                let interval = inner.throttle_interval;
                match inner.throttles.get_mut(&key) {
                    Some(entry) if entry.consecutive_crashes >= CRASH_THROTTLE_THRESHOLD => {
                        let now = Instant::now();
                        match entry.last_throttled_at {
                            Some(last) => {
                                let target = last + interval;
                                if now < target {
                                    Some(target - now)
                                } else {
                                    entry.last_throttled_at = Some(now);
                                    None
                                }
                            }
                            None => {
                                entry.last_throttled_at = Some(now);
                                None
                            }
                        }
                    }
                    _ => None,
                }
            };
            let Some(remaining) = sleep_for else {
                return Ok(());
            };
            if stop::check().is_err() {
                return Err(Error::Cancelled);
            }
            let now = Instant::now();
            let check_deadline = merge_deadlines(deadline, super::remaining_udf_deadline());
            if check_deadline.is_some_and(|d| now >= d) {
                return Err(Error::UdfFailed {
                    function: function_name.to_string(),
                    reason: UdfFailure::Timeout,
                });
            }
            let wait_start = Instant::now();
            {
                let wait = super::enter_udf_wait();
                let eff = merge_deadlines(deadline, wait.deadline());
                let slice = remaining
                    .min(WAIT_RECHECK)
                    .min(eff.map_or(remaining, |d| d.saturating_duration_since(Instant::now())));
                let inner = self.inner.lock().unwrap();
                let _ = self.cv.wait_timeout(inner, slice).unwrap();
            }
            self.record_wait(wait_start.elapsed());
        }
    }

    fn acquire_worker(
        &self,
        key: WorkerKey,
        def: &UdfDefinition,
        deadline: Option<Instant>,
    ) -> Result<WorkerLease<'_>> {
        loop {
            match self.acquire_slot_or_idle(key, &def.name, deadline)? {
                SlotOutcome::Reused(mut idle) => {
                    // Skip the `waitpid(WNOHANG)` syscall on hot back-to-back calls; still
                    // verify liveness outside `PoolInner` after a real idle interval.
                    let unchecked = idle.idle_since.elapsed() < Duration::from_millis(10);
                    if unchecked || idle.pooled.worker.is_alive() {
                        return Ok(WorkerLease {
                            runtime: self,
                            key,
                            pooled: Some(idle.pooled),
                            reusable: false,
                            unchecked,
                        });
                    }
                    // Worker died unexpectedly while idle: retire it, count crash, and retry.
                    drop(idle);
                    {
                        let mut inner = self.inner.lock().unwrap();
                        inner.active_leases -= 1;
                        self.record_crash_locked(&mut inner, key);
                        self.cv.notify_all();
                    }
                }
                SlotOutcome::LaunchNew => {
                    match self.launch_worker_with_permit(key, def, deadline)? {
                        Some(lease) => return Ok(lease),
                        None => continue, // Pool was draining; retry after teardown completes.
                    }
                }
            }
        }
    }

    fn acquire_slot_or_idle(
        &self,
        key: WorkerKey,
        function_name: &str,
        deadline: Option<Instant>,
    ) -> Result<SlotOutcome> {
        // First fast check: if we already have a matching idle worker, grab it without throttle.
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.is_key_obsolete(&key) {
                return Err(Error::StatementInvalidated(format!(
                    "function '{function_name}' is no longer available"
                )));
            }
            if !inner.draining && inner.waiters.is_empty() {
                if let Some(idle) = inner.idle.pop_back_if(|w| w.key == key) {
                    inner.active_leases += 1;
                    return Ok(SlotOutcome::Reused(idle));
                }
                if let Some(pos) = inner.idle.iter().rposition(|w| w.key == key) {
                    let idle = inner.idle.remove(pos).unwrap();
                    inner.active_leases += 1;
                    return Ok(SlotOutcome::Reused(idle));
                }
            }
        }

        // Before claiming a launch slot, enforce crash throttling without holding a worker slot.
        self.wait_crash_throttle(key, function_name, deadline)?;

        let _link = self.link_cancellation();
        struct WaitRecorder<'a> {
            runtime: &'a UdfRuntime,
            start: Instant,
            waited: bool,
        }
        impl Drop for WaitRecorder<'_> {
            fn drop(&mut self) {
                if self.waited {
                    self.runtime.record_wait(self.start.elapsed());
                }
            }
        }
        let mut wait_rec = WaitRecorder {
            runtime: self,
            start: Instant::now(),
            waited: false,
        };
        let mut my_id: Option<u64> = None;

        loop {
            let mut evicted: Option<IdleWorker> = None;
            let outcome = {
                let mut inner = self.inner.lock().unwrap();
                if inner.is_key_obsolete(&key) {
                    if let Some(id) = my_id.take() {
                        remove_waiter(&mut inner.waiters, id);
                        self.cv.notify_all();
                    }
                    return Err(Error::StatementInvalidated(format!(
                        "function '{function_name}' is no longer available"
                    )));
                }
                if stop::check().is_err() {
                    if let Some(id) = my_id.take() {
                        remove_waiter(&mut inner.waiters, id);
                        self.cv.notify_all();
                    }
                    return Err(Error::Cancelled);
                }
                let check_deadline = merge_deadlines(deadline, super::remaining_udf_deadline());
                if check_deadline.is_some_and(|d| Instant::now() >= d) {
                    if let Some(id) = my_id.take() {
                        remove_waiter(&mut inner.waiters, id);
                        self.cv.notify_all();
                    }
                    return Err(Error::UdfFailed {
                        function: function_name.to_string(),
                        reason: UdfFailure::Timeout,
                    });
                }

                let turn = my_id.is_none_or(|id| inner.waiters.front() == Some(&id));
                if turn && !inner.draining {
                    if let Some(pos) = inner.idle.iter().rposition(|w| w.key == key) {
                        let idle = inner.idle.remove(pos).unwrap();
                        if let Some(id) = my_id.take() {
                            remove_waiter(&mut inner.waiters, id);
                        }
                        inner.active_leases += 1;
                        self.cv.notify_all();
                        Some(SlotOutcome::Reused(idle))
                    } else if inner.in_use() < self.config.workers {
                        if inner.total_slots() >= self.config.workers {
                            evicted = inner.idle.pop_front();
                        }
                        if let Some(id) = my_id.take() {
                            remove_waiter(&mut inner.waiters, id);
                        }
                        inner.starting += 1;
                        self.cv.notify_all();
                        Some(SlotOutcome::LaunchNew)
                    } else {
                        if my_id.is_none() {
                            let id = inner.next_waiter_id;
                            inner.next_waiter_id += 1;
                            inner.waiters.push_back(id);
                            my_id = Some(id);
                        }
                        wait_rec.waited = true;
                        let wait = super::enter_udf_wait();
                        let slice = next_wait_slice(merge_deadlines(deadline, wait.deadline()));
                        let _ = self.cv.wait_timeout(inner, slice).unwrap();
                        None
                    }
                } else {
                    wait_rec.waited = true;
                    let wait = super::enter_udf_wait();
                    let slice = next_wait_slice(merge_deadlines(deadline, wait.deadline()));
                    let _ = self.cv.wait_timeout(inner, slice).unwrap();
                    None
                }
            };
            drop(evicted);
            if let Some(found) = outcome {
                return Ok(found);
            }
        }
    }

    fn launch_worker_with_permit(
        &self,
        key: WorkerKey,
        def: &UdfDefinition,
        deadline: Option<Instant>,
    ) -> Result<Option<WorkerLease<'_>>> {
        // Caller already incremented `inner.starting`.
        let permit = StartPermit {
            runtime: self,
            active: true,
        };
        let function_memory = self.effective_memory(def);
        let charge = self.worker_charge_bytes(function_memory, def.code.len());
        let reservation = self.reserve_worker_memory("udf_worker", charge)?;

        let Some(launcher_tx) = self.ensure_pool_threads(key, &def.name)? else {
            return Ok(None);
        };
        let relay = ThreadRelayLauncher {
            tx: launcher_tx,
            inner: self.tracked_launcher(),
        };

        self.activity
            .mappings_created
            .fetch_add(1, Ordering::Relaxed);
        let wcfg = WorkerConfig {
            timeout: self.effective_timeout(def),
            poll: self.config.poll,
            memory: function_memory,
            output: scalar_to_kind(def.signature.result()),
            ..WorkerConfig::default()
        };
        let flag = stop::flag();
        let cancel = || flag.load(Ordering::Relaxed);
        let start_time = Instant::now();
        let started = {
            let wait = super::enter_udf_wait();
            let start_deadline = merge_deadlines(deadline, wait.deadline());
            Worker::start_until(
                &relay,
                &def.code,
                &def.export,
                wcfg,
                start_deadline,
                &cancel,
            )
        };
        super::note_wait_elapsed(start_time.elapsed());

        match started {
            Ok(worker) => {
                // Check if this key became obsolete or pool began draining while starting.
                let (obsolete, draining) = {
                    let inner = self.inner.lock().unwrap();
                    (inner.is_key_obsolete(&key), inner.draining)
                };
                if obsolete {
                    drop(worker);
                    drop(reservation);
                    drop(permit);
                    return Err(Error::StatementInvalidated(format!(
                        "function '{}' is no longer available",
                        def.name
                    )));
                }
                if draining {
                    drop(worker);
                    drop(reservation);
                    drop(permit);
                    return Ok(None);
                }
                permit.promote_to_lease();
                Ok(Some(WorkerLease {
                    runtime: self,
                    key,
                    pooled: Some(Box::new(PooledWorker {
                        worker,
                        _reservation: reservation,
                    })),
                    reusable: false,
                    unchecked: false,
                }))
            }
            Err(err) => {
                if matches!(err, WorkerError::Crash) {
                    let mut inner = self.inner.lock().unwrap();
                    self.record_crash_locked(&mut inner, key);
                }
                drop(reservation);
                drop(permit);
                Err(map_worker_error(&def.name, err, None))
            }
        }
    }

    /// Lazily start the launcher and idle-reaper threads (only when launching a pooled worker).
    /// Returns `Ok(None)` if a non-permanent pool teardown started concurrently.
    fn ensure_pool_threads(
        &self,
        key: WorkerKey,
        function_name: &str,
    ) -> Result<Option<mpsc::SyncSender<LaunchJob>>> {
        loop {
            let mut inner = self.inner.lock().unwrap();
            if inner.is_key_obsolete(&key) {
                return Err(Error::StatementInvalidated(format!(
                    "function '{function_name}' is no longer available"
                )));
            }
            if inner.draining {
                return Ok(None);
            }
            match &inner.threads {
                ThreadState::Running(t) => return Ok(Some(t.launcher_tx.clone())),
                ThreadState::Starting => {
                    drop(self.cv.wait(inner).unwrap());
                    continue;
                }
                ThreadState::Stopped => {
                    inner.threads = ThreadState::Starting;
                    inner.reaper_stop = false;
                }
            }
            drop(inner);

            // Spawn both background threads outside `PoolInner`.
            let (tx, rx) = mpsc::sync_channel::<LaunchJob>(self.config.workers.max(4));
            let launcher_res = std::thread::Builder::new()
                .name("fdb-udf-launcher".into())
                .spawn(move || {
                    for job in rx {
                        let out = job.launcher.launch(job.handles);
                        let _ = job.reply.send(out);
                    }
                });

            let inner_arc = Arc::clone(&self.inner);
            let cv_arc = Arc::clone(&self.cv);
            let reaper_cv_arc = Arc::clone(&self.reaper_cv);
            let activity_arc = Arc::clone(&self.activity);
            let reaper_res = std::thread::Builder::new()
                .name("fdb-udf-reaper".into())
                .spawn(move || reaper_loop(inner_arc, cv_arc, reaper_cv_arc, activity_arc));

            match (launcher_res, reaper_res) {
                (Ok(launcher_handle), Ok(reaper_handle)) => {
                    self.activity.pool_creations.fetch_add(1, Ordering::Relaxed);
                    self.activity
                        .threads_started
                        .fetch_add(2, Ordering::Relaxed);
                    let mut inner = self.inner.lock().unwrap();
                    inner.threads = ThreadState::Running(PoolThreads {
                        launcher_tx: tx.clone(),
                        launcher_handle: Some(launcher_handle),
                        reaper_handle: Some(reaper_handle),
                    });
                    self.cv.notify_all();
                    return Ok(Some(tx));
                }
                (launcher_res, reaper_res) => {
                    drop(tx);
                    {
                        let mut inner = self.inner.lock().unwrap();
                        inner.reaper_stop = true;
                        inner.threads = ThreadState::Stopped;
                        self.cv.notify_all();
                        self.reaper_cv.notify_all();
                    }
                    if let Ok(h) = launcher_res {
                        let _ = h.join();
                    }
                    if let Ok(h) = reaper_res {
                        let _ = h.join();
                    }
                    return Err(Error::UdfUnavailable {
                        reason: UdfUnavailableReason::Launch,
                    });
                }
            }
        }
    }

    /// Retire all idle workers for `function_id` and prevent in-flight ones from returning to idle.
    pub fn retire_function(&self, function_id: FunctionId) {
        let mut evicted = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap();
            inner.retired_functions.insert(function_id);
            self.has_invalidations.store(true, Ordering::Relaxed);
            inner.throttles.retain(|k, _| k.function_id != function_id);
            if inner.throttles.is_empty() {
                self.has_throttles.store(false, Ordering::Relaxed);
            }
            let mut kept = VecDeque::with_capacity(inner.idle.len());
            while let Some(w) = inner.idle.pop_front() {
                if w.key.function_id == function_id {
                    evicted.push(w);
                } else {
                    kept.push_back(w);
                }
            }
            inner.idle = kept;
            self.cv.notify_all();
        }
        drop(evicted);
    }

    /// Retire all idle non-host workers authorized before `new_generation` (N6 rights change).
    pub fn invalidate_rights_generation(&self, new_generation: u64) {
        let mut evicted = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap();
            if new_generation > inner.min_rights_generation {
                inner.min_rights_generation = new_generation;
                self.has_invalidations.store(true, Ordering::Relaxed);
            }
            let min_gen = inner.min_rights_generation;
            inner.throttles.retain(|k, _| {
                (k.effective == Principal::Host && k.invoker == Principal::Host)
                    || k.rights_generation >= min_gen
            });
            if inner.throttles.is_empty() {
                self.has_throttles.store(false, Ordering::Relaxed);
            }
            let mut kept = VecDeque::with_capacity(inner.idle.len());
            while let Some(w) = inner.idle.pop_front() {
                if inner.is_key_obsolete(&w.key) {
                    evicted.push(w);
                } else {
                    kept.push_back(w);
                }
            }
            inner.idle = kept;
            self.cv.notify_all();
        }
        drop(evicted);
    }

    /// Retire idle workers and prevent reuse for users whose rights changed or who were dropped
    /// (`min_generation = u64::MAX` permanently retires a dropped user ID) (N6.5).
    pub fn invalidate_user_rights(&self, changes: &[(UserId, u64)]) {
        if !self.config.enabled || changes.is_empty() {
            return;
        }
        let mut evicted = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap();
            self.has_invalidations.store(true, Ordering::Relaxed);
            for &(user, min_gen) in changes {
                inner
                    .min_user_generation
                    .entry(user)
                    .and_modify(|cur| *cur = (*cur).max(min_gen))
                    .or_insert(min_gen);
            }
            let min_rights = inner.min_rights_generation;
            let min_users = inner.min_user_generation.clone();
            inner.throttles.retain(|k, _| {
                let non_host = k.effective != Principal::Host || k.invoker != Principal::Host;
                let global_ok = !non_host || k.rights_generation >= min_rights;
                let eff_ok = match k.effective {
                    Principal::Host => true,
                    Principal::User(u) => {
                        min_users.get(&u).is_none_or(|&m| k.rights_generation >= m)
                    }
                };
                let inv_ok = match k.invoker {
                    Principal::Host => true,
                    Principal::User(u) => {
                        min_users.get(&u).is_none_or(|&m| k.rights_generation >= m)
                    }
                };
                global_ok && eff_ok && inv_ok
            });
            if inner.throttles.is_empty() {
                self.has_throttles.store(false, Ordering::Relaxed);
            }
            let mut kept = VecDeque::with_capacity(inner.idle.len());
            while let Some(w) = inner.idle.pop_front() {
                if inner.is_key_obsolete(&w.key) {
                    evicted.push(w);
                } else {
                    kept.push_back(w);
                }
            }
            inner.idle = kept;
            self.cv.notify_all();
        }
        drop(evicted);
    }

    /// Tear down all pooled workers and stop/join pool threads (e.g. on last function drop, NU-28).
    /// Safe under concurrent requests; subsequent calls lazily recreate pool threads.
    pub fn shutdown_pool(&self) {
        self.teardown(false);
    }

    /// Permanently close the runtime on `Database::drop`.
    pub fn close(&self) {
        self.teardown(true);
    }

    fn teardown(&self, permanent: bool) {
        {
            let mut inner = self.inner.lock().unwrap();
            if permanent {
                inner.closed = true;
                self.has_invalidations.store(true, Ordering::Relaxed);
            }
            // Wait if another teardown is already in progress.
            while inner.draining {
                inner = self.cv.wait(inner).unwrap();
            }
            if !permanent && inner.closed {
                return;
            }
            inner.draining = true;
            self.cv.notify_all();
            self.reaper_cv.notify_all();
        }

        let taken_threads = loop {
            let evicted: Vec<IdleWorker>;
            let taken: Option<PoolThreads>;
            {
                let mut inner = self.inner.lock().unwrap();
                evicted = inner.idle.drain(..).collect();
                if !evicted.is_empty() {
                    // Drop idle workers outside the lock before waiting on active leases.
                    drop(inner);
                    drop(evicted);
                    continue;
                }

                // Wait for every active lease, in-flight start, and thread startup to complete
                // before stopping the launcher thread so `PR_SET_PDEATHSIG` never races reaping.
                while inner.active_leases > 0
                    || inner.starting > 0
                    || matches!(inner.threads, ThreadState::Starting)
                {
                    inner = self.cv.wait(inner).unwrap();
                    if !inner.idle.is_empty() {
                        break;
                    }
                }
                if !inner.idle.is_empty() {
                    let more: Vec<IdleWorker> = inner.idle.drain(..).collect();
                    drop(inner);
                    drop(more);
                    continue;
                }

                inner.reaper_stop = true;
                taken = match std::mem::replace(&mut inner.threads, ThreadState::Stopped) {
                    ThreadState::Running(t) => Some(t),
                    ThreadState::Stopped => None,
                    ThreadState::Starting => unreachable!(),
                };
                self.cv.notify_all();
                self.reaper_cv.notify_all();
            }
            break taken;
        };

        // Join threads completely outside `PoolInner`.
        if let Some(mut threads) = taken_threads {
            drop(threads.launcher_tx);
            if let Some(h) = threads.launcher_handle.take() {
                let _ = h.join();
            }
            if let Some(h) = threads.reaper_handle.take() {
                let _ = h.join();
            }
        }

        let mut inner = self.inner.lock().unwrap();
        inner.draining = false;
        self.cv.notify_all();
    }
}

fn reaper_loop(
    inner: Arc<Mutex<PoolInner>>,
    cv: Arc<Condvar>,
    reaper_cv: Arc<Condvar>,
    activity: Arc<AtomicActivity>,
) {
    loop {
        let expired: Vec<IdleWorker>;
        {
            let mut guard = inner.lock().unwrap_or_else(|p| p.into_inner());
            if guard.reaper_stop {
                return;
            }
            let Some(oldest_since) = guard.idle.front().map(|w| w.idle_since) else {
                // No idle workers: sleep with zero timer activity until notified.
                guard.reaper_sleeping_empty = true;
                drop(reaper_cv.wait(guard).unwrap_or_else(|p| p.into_inner()));
                continue;
            };
            guard.reaper_sleeping_empty = false;
            let wait = guard.idle_timeout.saturating_sub(oldest_since.elapsed());
            if !wait.is_zero() {
                activity.timers_scheduled.fetch_add(1, Ordering::Relaxed);
                let _ = reaper_cv
                    .wait_timeout(guard, wait)
                    .unwrap_or_else(|p| p.into_inner());
                continue;
            }
            let mut reaped = Vec::new();
            let timeout = guard.idle_timeout;
            while let Some(front) = guard.idle.front() {
                if front.idle_since.elapsed() >= timeout {
                    reaped.push(guard.idle.pop_front().unwrap());
                } else {
                    break;
                }
            }
            expired = reaped;
            if !expired.is_empty() {
                cv.notify_all();
            }
        }
        // Terminate and reap expired workers completely outside `PoolInner`.
        drop(expired);
    }
}

fn remove_waiter(waiters: &mut VecDeque<u64>, id: u64) {
    if let Some(pos) = waiters.iter().position(|&w| w == id) {
        waiters.remove(pos);
    }
}

fn merge_deadlines(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn next_wait_slice(deadline: Option<Instant>) -> Duration {
    match deadline {
        Some(d) => d
            .saturating_duration_since(Instant::now())
            .min(WAIT_RECHECK),
        None => WAIT_RECHECK,
    }
}
