//! Native machine-code scalar user-defined functions (NU-1..NU-28).
//!
//! Host runtime, configuration, worker pool, memory accounting, and Arrow-to-worker
//! batch adaptation. All ELF loading and confinement stay inside the separate
//! `fdb-udf-worker` executable.

mod convert;
mod pool;
mod store;

use std::cell::RefCell;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::ArrayRef;

use crate::error::{Error, InvalidFunctionReason, Result};
use crate::exec::udf::{FunctionId, ResolvedUdf, Signature, Udf, UdfBatch};
use crate::types::DataType;

pub use fdb_udf_worker::{
    Launcher, MAX_BYTES as MAX_UDF_BYTES, MAX_ENTRIES as MAX_UDF_ENTRIES, MAX_FILE as MAX_UDF_FILE,
    MAX_ROWS as MAX_UDF_ROWS, WorkerHandles, WorkerLauncher, WorkerProcess, worker_path,
};
pub use pool::{Principal, UdfRuntime, UdfRuntimeActivity, WorkerKey};
pub use store::{
    FUNCTIONS_TABLE_NAME, FunctionCatalogSnapshot, MAX_FUNCTION_ID, describe_function_row,
};
pub(crate) use store::{FunctionStore, normalize_function_name};

/// Default per-function worker memory reservation (16 MiB, §8).
pub const DEFAULT_UDF_MEMORY_BYTES: usize = 16 << 20;

/// Default per-part worker execution timeout (100 ms, §8).
pub const DEFAULT_UDF_TIMEOUT: Duration = Duration::from_millis(100);

/// Default bounded polling duration before sleeping on shared futex (10 µs, NU-5).
pub const DEFAULT_UDF_POLL: Duration = Duration::from_micros(10);

/// Maximum allowed polling duration (10 µs, NU-5).
pub const MAX_UDF_POLL: Duration = Duration::from_micros(10);

/// Per-open native scalar function configuration embedded in [`crate::DbConfig`] (NU-28).
///
/// Native functions are disabled by default (`enabled = false`). This setting applies only for
/// the lifetime of one [`crate::Database::open`] handle and is never persisted on disk.
#[derive(Clone)]
pub struct UdfConfig {
    /// Master per-open switch (NU-28). Defaults to `false`.
    pub enabled: bool,
    /// Maximum concurrent native function workers (including validators). Defaults to half the
    /// available CPU cores, minimum 1 (NU-6).
    pub workers: usize,
    /// Bounded polling window before sleeping on `futex` (at most 10 µs; `Duration::ZERO` sleeps
    /// immediately) (NU-5).
    pub poll: Duration,
    /// Default memory reserved for each function's loaded image and scratch arena (default 16 MiB).
    pub memory: usize,
    /// Default per-part time limit (default 100 ms for up to 512 rows).
    pub timeout: Duration,
    /// Optional replacement worker launcher (NU-13, e.g. FRT broker or test harness).
    pub launcher: Option<Arc<dyn WorkerLauncher>>,
}

impl Default for UdfConfig {
    fn default() -> Self {
        let cores = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        Self {
            enabled: false,
            workers: (cores / 2).max(1),
            poll: DEFAULT_UDF_POLL,
            memory: DEFAULT_UDF_MEMORY_BYTES,
            timeout: DEFAULT_UDF_TIMEOUT,
            launcher: None,
        }
    }
}

impl fmt::Debug for UdfConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdfConfig")
            .field("enabled", &self.enabled)
            .field("workers", &self.workers)
            .field("poll", &self.poll)
            .field("memory", &self.memory)
            .field("timeout", &self.timeout)
            .field("launcher", &self.launcher.as_ref().map(|_| "<custom>"))
            .finish()
    }
}

impl UdfConfig {
    /// Validate configuration bounds without touching the filesystem or starting runtime resources.
    pub fn validate(&self) -> Result<()> {
        if self.workers == 0 {
            return Err(Error::InvalidConfig(
                "udf.workers must be at least 1".into(),
            ));
        }
        if self.poll > MAX_UDF_POLL {
            return Err(Error::InvalidConfig(format!(
                "udf.poll ({:?}) must not exceed {MAX_UDF_POLL:?}",
                self.poll
            )));
        }
        if self.memory == 0 || self.memory > isize::MAX as usize {
            return Err(Error::InvalidConfig(
                "udf.memory must be positive and within address space bounds".into(),
            ));
        }
        if self.timeout.is_zero() || Instant::now().checked_add(self.timeout).is_none() {
            return Err(Error::InvalidConfig(
                "udf.timeout must be positive and finite".into(),
            ));
        }
        Ok(())
    }
}

/// Specification passed to `Database::create_function` (NU-14, §6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionSpec {
    pub name: String,
    pub parameters: Vec<DataType>,
    pub return_type: DataType,
    /// Exported symbol name in the ELF shared object. Defaults to the normalized function name.
    pub export: Option<String>,
    /// Author promise that identical arguments always yield identical results (NU-24).
    pub immutable: bool,
    /// Optional per-function memory override (defaults to `UdfConfig::memory`).
    pub memory: Option<usize>,
    /// Optional per-part timeout override (defaults to `UdfConfig::timeout`).
    pub timeout: Option<Duration>,
}

impl FunctionSpec {
    pub fn new(name: impl Into<String>, parameters: Vec<DataType>, return_type: DataType) -> Self {
        Self {
            name: name.into(),
            parameters,
            return_type,
            export: None,
            immutable: false,
            memory: None,
            timeout: None,
        }
    }

    pub fn validate_signature(&self) -> Result<Signature> {
        Signature::new(&self.parameters, self.return_type).map_err(|reason| {
            Error::InvalidFunction {
                function: self.name.clone(),
                reason,
            }
        })
    }

    pub fn validate_limits(&self) -> Result<()> {
        if let Some(mem) = self.memory
            && (mem == 0 || mem > isize::MAX as usize)
        {
            return Err(Error::InvalidFunction {
                function: self.name.clone(),
                reason: InvalidFunctionReason::InvalidSignature,
            });
        }
        if let Some(timeout) = self.timeout
            && (timeout.is_zero() || Instant::now().checked_add(timeout).is_none())
        {
            return Err(Error::InvalidFunction {
                function: self.name.clone(),
                reason: InvalidFunctionReason::InvalidSignature,
            });
        }
        Ok(())
    }
}

/// Cumulative native function statistics reported in [`crate::DatabaseStats`] (§8).
///
/// - `calls`: logical UDF batch attempts submitted to a worker (regardless of how many 512-row
///   channel parts each batch splits into; retries count as distinct attempts; skipped empty or
///   all-NULL batches and calls refused before launch do not count).
/// - `rows`: active input rows across those logical batch attempts.
/// - `starts`: worker processes successfully launched (including replacement workers and
///   validation launches).
/// - `crashes`: worker process crashes observed (unexpected exit/signal during initialization,
///   execution, or idle liveness checks).
/// - `wait_time`: total time threads spent waiting for a free worker slot or crash-throttle
///   backoff.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct UdfStats {
    pub calls: u64,
    pub rows: u64,
    pub starts: u64,
    pub crashes: u64,
    pub wait_time: Duration,
}

/// Metadata-only description of a registered native scalar function.
/// Never carries the compiled ELF bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionInfo {
    pub id: FunctionId,
    pub name: String,
    pub parameters: Vec<DataType>,
    pub return_type: DataType,
    pub export: String,
    pub immutable: bool,
    pub memory: Option<usize>,
    pub timeout: Option<Duration>,
    pub code_bytes: usize,
}

/// Wrapper around opaque ELF bytes whose `Debug` impl omits file contents so bytes never appear
/// in diagnostics or `EXPLAIN` output.
#[derive(Clone, PartialEq, Eq)]
pub struct OpaqueBytes(pub Arc<[u8]>);

impl fmt::Debug for OpaqueBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} bytes>", self.0.len())
    }
}

/// Live immutable definition of one native scalar function.
#[derive(Clone)]
pub struct UdfDefinition {
    pub id: FunctionId,
    pub name: Arc<str>,
    pub export: Arc<str>,
    pub signature: Signature,
    pub immutable: bool,
    pub memory: Option<usize>,
    pub timeout: Option<Duration>,
    /// Opaque ELF bytes; only `fdb-udf-worker` ever parses them.
    pub code: Arc<[u8]>,
}

/// Per-call hints and bounds passed to [`UdfRuntime::call`].
#[derive(Debug, Clone, Copy, Default)]
pub struct CallOptions {
    /// Hint that no further batches will follow for this statement or view commit step (NU-5).
    pub last_use: bool,
    /// Optional overall deadline tighter than the per-part timeout (e.g. view step budget).
    pub deadline: Option<Instant>,
    /// Allow one batch-boundary retry in a fresh worker on Crash or per-part Timeout (NU-25).
    pub retry_on_worker_fault: bool,
}

/// RAII guard for one active UDF wait interval (acquisition, throttle, launch, or worker call).
#[must_use]
pub(crate) struct UdfWaitGuard {
    deadline: Option<Instant>,
    on_drop: Option<Box<dyn FnOnce()>>,
}

impl UdfWaitGuard {
    pub(crate) fn none() -> Self {
        Self {
            deadline: None,
            on_drop: None,
        }
    }

    pub(crate) fn new(deadline: Option<Instant>, on_drop: impl FnOnce() + 'static) -> Self {
        Self {
            deadline,
            on_drop: Some(Box::new(on_drop)),
        }
    }

    /// Wall-clock deadline anchored to the exact start of this wait interval, if a step budget
    /// is active.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
}

impl Drop for UdfWaitGuard {
    fn drop(&mut self) {
        if let Some(f) = self.on_drop.take() {
            f();
        }
    }
}

/// Tracks active UDF waiting time and step deadlines on behalf of `dbsp::step::StepTimer` (NU-26).
pub(crate) trait UdfWaitTracker: Send + Sync {
    /// Earliest wall-clock deadline remaining for the active step/user budget, if any.
    fn remaining_deadline(&self) -> Option<Instant>;
    /// Enter a blocking UDF wait interval. The guard credits non-CPU wall waiting time on drop.
    fn enter_wait(&self) -> UdfWaitGuard;
}

/// Thread-local execution context allowing query and view pipelines to supply hints, deadlines,
/// retry tracking, and wait-time accounting without coupling `fdb-query` to worker types.
#[derive(Clone, Default)]
struct ThreadCallContext {
    options: CallOptions,
    /// Optional callback notified of wall-clock waiting time spent inside UDF pool/worker waits.
    wait_observer: Option<Arc<dyn Fn(Duration) + Send + Sync>>,
    /// Active DBSP step wait tracker (NU-26). Preserved across nested `CallOptions` scopes.
    wait_tracker: Option<Arc<dyn UdfWaitTracker>>,
    /// Set to `true` if a batch-boundary retry was consumed during this view step.
    retry_used: Option<Arc<std::sync::atomic::AtomicBool>>,
}

thread_local! {
    static CALL_CTX: RefCell<Option<ThreadCallContext>> = const { RefCell::new(None) };
}

/// Restores the previous thread-local UDF call context on drop.
#[must_use]
#[doc(hidden)]
pub struct CallContextGuard {
    previous: Option<ThreadCallContext>,
    _not_send: PhantomData<*const ()>,
}

impl Drop for CallContextGuard {
    fn drop(&mut self) {
        CALL_CTX.set(self.previous.take());
    }
}

#[doc(hidden)]
pub fn with_call_context(
    options: CallOptions,
    wait_observer: Option<Arc<dyn Fn(Duration) + Send + Sync>>,
) -> CallContextGuard {
    let previous = CALL_CTX.with_borrow(|c| c.clone());
    let next = ThreadCallContext {
        options,
        wait_observer,
        wait_tracker: previous.as_ref().and_then(|p| p.wait_tracker.clone()),
        retry_used: previous.as_ref().and_then(|p| p.retry_used.clone()),
    };
    CALL_CTX.set(Some(next));
    CallContextGuard {
        previous,
        _not_send: PhantomData,
    }
}

pub(crate) fn with_view_call_context(
    options: CallOptions,
    retry_used: Option<Arc<std::sync::atomic::AtomicBool>>,
) -> CallContextGuard {
    let previous = CALL_CTX.with_borrow(|c| c.clone());
    let next = ThreadCallContext {
        options,
        wait_observer: previous.as_ref().and_then(|p| p.wait_observer.clone()),
        wait_tracker: previous.as_ref().and_then(|p| p.wait_tracker.clone()),
        retry_used,
    };
    CALL_CTX.set(Some(next));
    CallContextGuard {
        previous,
        _not_send: PhantomData,
    }
}

pub(crate) fn with_udf_wait_tracker(tracker: Arc<dyn UdfWaitTracker>) -> CallContextGuard {
    let previous = CALL_CTX.with_borrow(|c| c.clone());
    let mut next = previous.clone().unwrap_or_default();
    next.wait_tracker = Some(tracker);
    CALL_CTX.set(Some(next));
    CallContextGuard {
        previous,
        _not_send: PhantomData,
    }
}

pub(crate) fn current_call_options() -> CallOptions {
    CALL_CTX.with_borrow(|ctx| ctx.as_ref().map_or(CallOptions::default(), |c| c.options))
}

pub(crate) fn remaining_udf_deadline() -> Option<Instant> {
    CALL_CTX.with_borrow(|ctx| {
        ctx.as_ref()
            .and_then(|c| c.wait_tracker.as_ref())
            .and_then(|t| t.remaining_deadline())
    })
}

pub(crate) fn enter_udf_wait() -> UdfWaitGuard {
    CALL_CTX.with_borrow(|ctx| {
        ctx.as_ref()
            .and_then(|c| c.wait_tracker.as_ref())
            .map_or_else(UdfWaitGuard::none, |t| t.enter_wait())
    })
}

pub(crate) fn note_udf_retry_used() {
    CALL_CTX.with_borrow(|ctx| {
        if let Some(flag) = ctx.as_ref().and_then(|c| c.retry_used.as_ref()) {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
    });
}

pub(crate) fn has_wait_observer() -> bool {
    CALL_CTX.with_borrow(|ctx| ctx.as_ref().is_some_and(|c| c.wait_observer.is_some()))
}

pub(crate) fn note_wait_elapsed(elapsed: Duration) {
    if elapsed.is_zero() {
        return;
    }
    CALL_CTX.with_borrow(|ctx| {
        if let Some(observer) = ctx.as_ref().and_then(|c| c.wait_observer.as_ref()) {
            observer(elapsed);
        }
    });
}

/// Callable handle binding one [`UdfDefinition`] and [`WorkerKey`] to a database's [`UdfRuntime`].
///
/// Holds an `Arc<UdfRuntime>` (NOT an `Arc<Database>`) to avoid ownership cycles when stored
/// inside cached plans or view circuits.
pub struct UdfCallable {
    runtime: Arc<UdfRuntime>,
    key: WorkerKey,
    def: Arc<UdfDefinition>,
}

impl WorkerKey {
    pub(crate) fn host(db: &crate::Database, function_id: FunctionId) -> Self {
        Self {
            instance_id: db.instance_id(),
            function_id,
            effective: Principal::Host,
            invoker: Principal::Host,
            rights_generation: 0,
        }
    }

    pub(crate) fn for_call(
        db: &crate::Database,
        function_id: FunctionId,
        effective: Option<crate::rights::RightsStamp>,
        invoker: Option<crate::rights::RightsStamp>,
    ) -> Self {
        let (eff_principal, eff_gen) = match effective {
            Some(stamp) => (Principal::User(stamp.user), stamp.version),
            None => (Principal::Host, 0),
        };
        let (inv_principal, inv_gen) = match invoker {
            Some(stamp) => (Principal::User(stamp.user), stamp.version),
            None => (Principal::Host, 0),
        };
        Self {
            instance_id: db.instance_id(),
            function_id,
            effective: eff_principal,
            invoker: inv_principal,
            rights_generation: eff_gen.max(inv_gen),
        }
    }
}

/// Metadata-only placeholder callable used when validating persisted view definitions while
/// native functions are disabled (NU-28). Never invokes a worker.
pub(crate) struct MetadataOnlyUdf;

impl MetadataOnlyUdf {
    pub(crate) fn resolved(def: &UdfDefinition) -> ResolvedUdf {
        ResolvedUdf {
            id: def.id,
            name: Arc::clone(&def.name),
            signature: def.signature.clone(),
            immutable: def.immutable,
            implementation: Arc::new(Self),
        }
    }
}

impl Udf for MetadataOnlyUdf {
    fn call(&self, _batch: UdfBatch<'_>) -> Result<ArrayRef> {
        Err(Error::UdfUnavailable {
            reason: crate::error::UdfUnavailableReason::Disabled,
        })
    }
}

impl UdfCallable {
    pub fn new(runtime: Arc<UdfRuntime>, key: WorkerKey, def: Arc<UdfDefinition>) -> Self {
        Self { runtime, key, def }
    }

    pub fn into_resolved(self) -> ResolvedUdf {
        let def = Arc::clone(&self.def);
        ResolvedUdf {
            id: def.id,
            name: Arc::clone(&def.name),
            signature: def.signature.clone(),
            immutable: def.immutable,
            implementation: Arc::new(self),
        }
    }

    pub fn pre_wake(&self) {
        self.runtime.pre_wake(self.key, &self.def);
    }

    pub fn call_with_options(&self, batch: UdfBatch<'_>, options: CallOptions) -> Result<ArrayRef> {
        self.runtime.call(self.key, &self.def, batch, options)
    }
}

impl Udf for UdfCallable {
    fn pre_wake(&self) {
        UdfCallable::pre_wake(self);
    }

    fn call_nullable(&self, batch: UdfBatch<'_>) -> Result<ArrayRef> {
        // The pool charges the row map before allocating it.
        self.call(batch)
    }

    fn call(&self, batch: UdfBatch<'_>) -> Result<ArrayRef> {
        self.runtime
            .call(self.key, &self.def, batch, current_call_options())
    }
}
