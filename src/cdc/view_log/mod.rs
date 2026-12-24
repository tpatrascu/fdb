//! Durable, unfiltered output of a materialized view. The global CDC directory owns
//! the bookmarks. Only the epoch manifest can certify output (including silence).
mod codec;
mod manifest;
mod reader;
mod writer;

use super::manifest::sync_dir;
use super::{
    CdcBatch, CdcEffectiveRetention, CdcEntry, CdcLog, CdcReadEvent, CdcSlot, CdcSlotReaderStats,
    subscription::Predicates,
};
use crate::checksum::{crc32c, crc32c_update};
use crate::dbsp::ops::SpineFactory;
use crate::exec::batch::ExecBatch;
use crate::exec::spill::memory::ViewOutputBytes;
use crate::exec::spill::{
    MemoryManager, MemoryReservation, ReservationKind, RunFdPool, SpineSnapshot,
};
use crate::{Error, Result, TxnId, ViewId};
use manifest::{Manifest, Segment};
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

pub(crate) use manifest::sweep_epochs;
pub use manifest::verify;
pub(crate) use reader::Cursor;
pub(crate) use writer::RING;

fn corrupt(path: &Path, offset: u64, reason: impl ToString) -> Error {
    Error::CdcCorrupt {
        path: path.to_owned(),
        offset,
        reason: reason.to_string(),
    }
}

/// No state below is left half changed by a panic: every update is a plain assignment made
/// after the fallible work. A panicking writer step must not take the readers with it.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

struct Binding {
    dir: PathBuf,
    id: ViewId,
    epoch: u64,
    fingerprint: u32,
    schema: arrow_schema::SchemaRef,
    memory: Arc<MemoryManager>,
    pool: Arc<RunFdPool>,
    /// Bytes of replaced segments that a reader still holds.
    leased: Arc<AtomicU64>,
}

impl Binding {
    fn new(root: &Path, slot: &CdcSlot, memory: Arc<MemoryManager>, pool: Arc<RunFdPool>) -> Self {
        let id = slot.view_id().unwrap();
        let epoch = slot.view_epoch.unwrap();
        let mut bytes = slot.definition.clone();
        let schema = &slot.schemas[0];
        schema.encode(&mut bytes);
        Self {
            dir: root.join(format!("e_{epoch}")),
            id,
            epoch,
            fingerprint: crc32c(&bytes),
            schema: schema.to_arrow_schema(None, false),
            memory,
            pool,
            leased: Arc::default(),
        }
    }

    fn charge(&self, n: usize) -> Result<MemoryReservation> {
        let mut r = self
            .memory
            .reserve_with_kind("view_output", ReservationKind::ViewCdc, None);
        r.try_grow(n)?;
        Ok(r)
    }

    fn path(&self, id: u64) -> PathBuf {
        self.dir.join(format!("seg_{id}.vclog"))
    }

    fn current(&self) -> PathBuf {
        self.dir.join("manifest.current")
    }

    fn identity(&self, magic: &[u8; 4]) -> [u8; 24] {
        let mut v = [0; 24];
        v[..4].copy_from_slice(magic);
        v[4..8].copy_from_slice(&1u32.to_le_bytes());
        v[8..12].copy_from_slice(&self.id.0.to_le_bytes());
        v[12..20].copy_from_slice(&self.epoch.to_le_bytes());
        v[20..].copy_from_slice(&self.fingerprint.to_le_bytes());
        v
    }
}

/// The complete output of one commit.
#[derive(Clone)]
pub(crate) struct Output {
    pub ts: u64,
    pub txn: TxnId,
    pub delta: SpineSnapshot,
}

struct State {
    current: Manifest,
    /// Written to disk with an unknown outcome. Its files are protected like those of
    /// `current`. Nothing else is published, enrolled or staged until it has been settled.
    pending: Option<Manifest>,
    metadata: MemoryReservation,
    provisional: Option<u64>,
    retention: CdcEffectiveRetention,
    target: u64,
    last_wall_time_ms: u64,
    /// Number of writer steps begun.
    attempts: u64,
    /// The last finished step failed. Cleared by the next success.
    failure: Option<(u64, String)>,
    /// The numbers of [`Error::DatabaseFull`], if that is the failure.
    database_full: Option<(u64, u64)>,
    /// Consecutive failures have reached the maximum retry delay.
    stalled: bool,
    terminal: Option<crate::dbsp::view::ViewTerminalError>,
    /// `failure` is the view's `terminal` error, and no output is owed any more. Until then a
    /// failure is one of the writer's own, which it retries.
    ended: bool,
}

/// Serializes output durability and retention. The commit handoff only takes
/// the separate short queue lock, never the state lock. Order: state, then queue
/// or the global slot directory.
pub(crate) struct Epoch {
    binding: Binding,
    log: Arc<CdcLog>,
    factory: SpineFactory,
    state: Mutex<State>,
    changed: Condvar,
    /// `current.durable`, readable without the state lock.
    covered: AtomicU64,
    /// No usable slot is left. Checkpoints no longer wait for output.
    retired: AtomicBool,
    stop: AtomicBool,
    queue: Mutex<Queue>,
    wake: Condvar,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    counters: Counters,
}

struct Queue {
    items: VecDeque<Output>,
    retained: ViewOutputBytes,
    /// First commit that could not be handed off. Later ones are dropped.
    missing: Option<u64>,
    /// Set when `missing` is cleared: private replay owes everything through this cut, so the
    /// queue alone cannot certify anything until the output is durable through it.
    replay: Option<u64>,
    poked: bool,
    /// Commits were published since the last step began. They may have had no output, but the
    /// epoch still has to record how far it covers.
    published: bool,
    high_water: (usize, usize),
    charge: MemoryReservation,
}

/// The epochs of a database whose writers run, so that a published commit can wake them.
#[derive(Default)]
pub(crate) struct Writers {
    epochs: Mutex<Vec<Arc<Epoch>>>,
    /// Length of `epochs`, so that commits take no lock without any.
    count: AtomicUsize,
}

impl Writers {
    /// Commits were published, with all `Sync` views.
    pub(crate) fn note_published(&self) {
        if self.count.load(Ordering::Acquire) > 0 {
            for epoch in lock(&self.epochs).iter() {
                epoch.note_published();
            }
        }
    }
}

/// Lists an epoch in [`Writers`] while its writer thread runs.
struct Running(Arc<Epoch>);

impl Running {
    fn new(epoch: &Arc<Epoch>) -> Self {
        let writers = &epoch.log.view_writers;
        lock(&writers.epochs).push(Arc::clone(epoch));
        writers.count.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(epoch))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let writers = &self.0.log.view_writers;
        lock(&writers.epochs).retain(|epoch| !Arc::ptr_eq(epoch, &self.0));
        writers.count.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Default)]
struct Counters {
    commits: AtomicU64,
    bytes: AtomicU64,
    groups: AtomicU64,
    syncs: AtomicU64,
    staged: AtomicU64,
    overflows: AtomicU64,
    repairs: AtomicU64,
    repaired: AtomicU64,
    failures: AtomicU64,
    waits: AtomicU64,
    wait_ns: AtomicU64,
    expired: AtomicU64,
}

/// Replication progress of one durably subscribed materialized view, see
/// [`crate::Database::view_cdc_stats`]. Counters cover this session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ViewCdcStats {
    /// Output epoch the slots share.
    pub epoch: u64,
    /// Commit the view state has reached.
    pub applied_commit_ts: u64,
    /// Commit through which output is durable and readable.
    pub durable_commit_ts: u64,
    /// Oldest retained output position, inclusive.
    pub min_available_commit_ts: u64,
    /// Oldest acknowledgement that retains output.
    pub min_acked_commit_ts: Option<u64>,
    pub active_slots: usize,
    pub expired_slots: usize,
    /// Committed bytes in the retained segments.
    pub retained_bytes: u64,
    /// Bytes written beyond the last published manifest.
    pub staged_bytes: u64,
    /// Bytes of reclaimed segments that a reader still has open.
    pub leased_bytes: u64,
    pub segments: usize,
    pub commits_written: u64,
    pub bytes_written: u64,
    /// Published manifests, including those that only advance progress.
    pub publications: u64,
    /// Segment files synced.
    pub data_syncs: u64,
    pub queued_commits: usize,
    pub max_queued_commits: usize,
    pub max_queued_bytes: usize,
    /// Handoffs that did not fit the queue and started a replay.
    pub queue_overflows: u64,
    pub repairs: u64,
    /// Base commits applied by repairs.
    pub repaired_commits: u64,
    pub producer_failures: u64,
    pub last_error: Option<String>,
    /// Checkpoints that had to wait for output.
    pub checkpoint_waits: u64,
    pub checkpoint_wait_ns: u64,
    /// Slots expired by retention or lost history in this session.
    pub expirations: u64,
}

impl Epoch {
    pub(crate) fn stats(&self, applied: u64) -> ViewCdcStats {
        let slots = self.log.list_slots();
        let mine = || slots.iter().filter(|s| s.view_epoch == Some(self.id()));
        let st = lock(&self.state);
        let q = lock(&self.queue);
        let get = |n: &AtomicU64| n.load(Ordering::Relaxed);
        let c = &self.counters;
        ViewCdcStats {
            epoch: self.id(),
            applied_commit_ts: applied,
            durable_commit_ts: st.current.durable,
            min_available_commit_ts: st.current.floor,
            min_acked_commit_ts: mine()
                .filter(|s| s.expired_at.is_none())
                .map(|s| s.acked_commit_ts)
                .min(),
            active_slots: mine().filter(|s| s.expired_at.is_none()).count(),
            expired_slots: mine().filter(|s| s.expired_at.is_some()).count(),
            retained_bytes: st.current.bytes(),
            staged_bytes: get(&c.staged),
            leased_bytes: get(&self.binding.leased),
            segments: st.current.segments.len(),
            commits_written: get(&c.commits),
            bytes_written: get(&c.bytes),
            publications: get(&c.groups),
            data_syncs: get(&c.syncs),
            queued_commits: q.items.len(),
            max_queued_commits: q.high_water.0,
            max_queued_bytes: q.high_water.1,
            queue_overflows: get(&c.overflows),
            repairs: get(&c.repairs),
            repaired_commits: get(&c.repaired),
            producer_failures: get(&c.failures),
            last_error: st.failure.as_ref().map(|f| f.1.clone()),
            checkpoint_waits: get(&c.waits),
            checkpoint_wait_ns: get(&c.wait_ns),
            expirations: get(&c.expired),
        }
    }

    pub(crate) fn note_repair(&self, commits: u64) {
        self.counters.repairs.fetch_add(1, Ordering::Relaxed);
        self.counters.repaired.fetch_add(commits, Ordering::Relaxed);
    }
}

/// Boundaries at which tests fail, block or panic. Keyed by directory, because the files are
/// written by other threads and partly before the epoch they belong to is visible.
pub(crate) mod fault {
    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Step {
        Write,
        SegmentSync,
        SegmentDirSync,
        ManifestWrite,
        ManifestRename,
        ManifestDirSync,
        Read,
        SlotsWrite,
        SlotsRename,
        SlotsDirSync,
    }

    #[cfg(test)]
    type Hook = Arc<dyn Fn(Step) -> Result<()> + Send + Sync>;
    #[cfg(test)]
    static HOOKS: Mutex<Vec<(PathBuf, Hook)>> = Mutex::new(Vec::new());

    /// Call `hook` before every step under `dir` until the guard is dropped.
    #[cfg(test)]
    pub(crate) fn install(
        dir: &Path,
        hook: impl Fn(Step) -> Result<()> + Send + Sync + 'static,
    ) -> Installed {
        lock(&HOOKS).push((dir.to_owned(), Arc::new(hook)));
        Installed(dir.to_owned())
    }

    #[cfg(test)]
    pub(crate) struct Installed(PathBuf);
    #[cfg(test)]
    impl Drop for Installed {
        fn drop(&mut self) {
            lock(&HOOKS).retain(|(dir, _)| *dir != self.0);
        }
    }

    #[cfg(not(test))]
    #[inline(always)]
    pub(crate) fn reached(_: &Path, _: Step) -> Result<()> {
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn reached(path: &Path, step: Step) -> Result<()> {
        let hooks: Vec<Hook> = lock(&HOOKS)
            .iter()
            .filter(|(dir, _)| path.starts_with(dir))
            .map(|(_, hook)| hook.clone())
            .collect();
        hooks.iter().try_for_each(|hook| hook(step))
    }
}
use fault::{Step, reached};
