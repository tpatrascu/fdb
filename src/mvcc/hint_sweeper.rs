//! Background and quiet-read MVCC hint-bit sweeper.
//!
//! Lazily stamps `xmin_committed_hint` and `max_commit_ts` onto resident `PaxLeaf` pages
//! without writing WAL records and without triggering Copy-on-Write clones on concurrent
//! Arrow scans, maximizing hits on `TxnManager::build_visibility`'s $O(N/64)$ all-visible
//! fast path.
//!
//! Safety invariants:
//! - Holds `checkpoint_gate.try_read()` around every quiet/background page pin so `drop_table`,
//!   `drop_index`, and `checkpoint()` never encounter `Error::PagePinned`.
//! - Uses `BufferPool::try_fetch_write_if_quiet` + `PageWriteGuard::try_with_mut_inplace` so
//!   pinned, write-latched, or Arrow-snapshot-shared pages are skipped with zero blocking and
//!   zero CoW copies.
//! - Calls `PageWriteGuard::bump_wal_lsn(plan.max_commit_lsn)` after stamping, guaranteeing
//!   every referenced `TxnCommit` WAL record is fsynced before the dirty page can hit disk.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::mvcc::txn::TxnManager;
use crate::page::pax_leaf::{PaxLeafMut, PaxLeafRef};
use crate::page::{PageHeader, PageType};
use crate::storage::buffer_pool::BufferPool;
use crate::types::PageId;

/// Configuration for lazy and background MVCC hint-bit sweeping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HintSweeperConfig {
    /// Spawn a background worker thread that sweeps committed candidate and resident leaf pages.
    pub enabled: bool,
    /// Allow scans to perform non-blocking, zero-CoW inline hint stamping on quiet leaves.
    pub quiet_read_stamping: bool,
    /// Periodic wakeup interval in milliseconds for resident buffer-pool sweeps.
    pub sweep_interval_ms: u64,
    /// Maximum deduplicated candidate `PageId`s kept in the background sweeper queue.
    pub max_queue_len: usize,
    /// Maximum pages inspected per background sweeper batch.
    pub batch_pages_per_tick: usize,
}

impl Default for HintSweeperConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            quiet_read_stamping: true,
            sweep_interval_ms: 100,
            max_queue_len: 4096,
            batch_pages_per_tick: 32,
        }
    }
}

/// Cumulative metrics recorded by the hint-bit sweeper across all stamping paths.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HintSweeperStats {
    pub pages_inspected: u64,
    pub pages_hinted: u64,
    pub slots_hinted: u64,
    pub quiet_read_pages_hinted: u64,
    pub vacuum_pages_hinted: u64,
    pub bg_pages_hinted: u64,
    pub skipped_busy_pages: u64,
}

/// Summary returned by an explicit synchronous `Database::sweep_hints` / `sweep_all_hints` call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HintSweepResult {
    pub pages_scanned: usize,
    pub pages_hinted: usize,
    pub slots_hinted: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StampSource {
    QuietRead,
    Background,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StampOutcome {
    Stamped(usize),
    NoOp,
    Busy,
}

struct CandidateQueue {
    deque: VecDeque<PageId>,
    set: HashSet<PageId>,
    max_len: usize,
}

impl CandidateQueue {
    fn new(max_len: usize) -> Self {
        let cap = max_len.min(1024);
        Self {
            deque: VecDeque::with_capacity(cap),
            set: HashSet::with_capacity(cap),
            max_len: max_len.max(16),
        }
    }

    fn push(&mut self, page_id: PageId) -> bool {
        if page_id.0 < 2 || self.deque.len() >= self.max_len {
            return false;
        }
        if self.set.insert(page_id) {
            self.deque.push_back(page_id);
            return true;
        }
        false
    }

    fn drain_batch(&mut self, max_count: usize, out: &mut Vec<PageId>) {
        out.clear();
        for _ in 0..max_count {
            let Some(pid) = self.deque.pop_front() else {
                break;
            };
            self.set.remove(&pid);
            out.push(pid);
        }
    }

    fn is_empty(&self) -> bool {
        self.deque.is_empty()
    }
}

struct HintSweeperShared {
    bp: Arc<BufferPool>,
    txn_mgr: Arc<TxnManager>,
    checkpoint_gate: Arc<RwLock<()>>,
    queue: Mutex<CandidateQueue>,
    wake_cv: Condvar,
    stop: AtomicBool,
    pages_inspected: AtomicU64,
    pages_hinted: AtomicU64,
    slots_hinted: AtomicU64,
    quiet_read_pages_hinted: AtomicU64,
    vacuum_pages_hinted: AtomicU64,
    bg_pages_hinted: AtomicU64,
    skipped_busy_pages: AtomicU64,
}

impl HintSweeperShared {
    fn record_stamped(&self, source: StampSource, slots: u64) {
        self.pages_hinted.fetch_add(1, Ordering::Relaxed);
        self.slots_hinted.fetch_add(slots, Ordering::Relaxed);
        match source {
            StampSource::QuietRead => {
                self.quiet_read_pages_hinted.fetch_add(1, Ordering::Relaxed);
            }
            StampSource::Background => {
                self.bg_pages_hinted.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn try_stamp_page_if_quiet(&self, page_id: PageId, source: StampSource) -> StampOutcome {
        let Ok(_gate) = self.checkpoint_gate.try_read() else {
            self.skipped_busy_pages.fetch_add(1, Ordering::Relaxed);
            return StampOutcome::Busy;
        };
        let Some(mut guard) = self.bp.try_fetch_write_if_quiet(page_id) else {
            self.skipped_busy_pages.fetch_add(1, Ordering::Relaxed);
            return StampOutcome::Busy;
        };
        self.pages_inspected.fetch_add(1, Ordering::Relaxed);
        let Ok(hdr) = PageHeader::read_from(&guard, Some(page_id)) else {
            return StampOutcome::NoOp;
        };
        if hdr.page_type != PageType::PaxLeaf {
            return StampOutcome::NoOp;
        }
        let Ok(leaf) = PaxLeafRef::new(&guard) else {
            return StampOutcome::NoOp;
        };
        if leaf.active_delete_count() != 0 {
            return StampOutcome::NoOp;
        }
        let plan = self.txn_mgr.plan_hint_stamps(&leaf);
        if !plan.needs_update {
            return StampOutcome::NoOp;
        }
        let mutated = guard.try_with_mut_inplace(|b| -> crate::error::Result<()> {
            let mut leaf_mut = PaxLeafMut::open(b)?;
            leaf_mut.apply_xmin_hints(&plan.hint_words, plan.max_commit_ts);
            Ok(())
        });
        match mutated {
            Some(Ok(())) => {
                guard.bump_wal_lsn(plan.max_commit_lsn);
                self.record_stamped(source, plan.slots_hinted as u64);
                StampOutcome::Stamped(plan.slots_hinted)
            }
            Some(Err(_)) => StampOutcome::NoOp,
            None => {
                self.skipped_busy_pages.fetch_add(1, Ordering::Relaxed);
                StampOutcome::Busy
            }
        }
    }
}

/// Manages lazy quiet-read hint stamping and an optional background sweeper worker thread.
pub struct HintSweeper {
    config: HintSweeperConfig,
    shared: Arc<HintSweeperShared>,
    worker: Option<JoinHandle<()>>,
}

impl HintSweeper {
    pub fn start(
        config: HintSweeperConfig,
        bp: Arc<BufferPool>,
        txn_mgr: Arc<TxnManager>,
        checkpoint_gate: Arc<RwLock<()>>,
    ) -> Self {
        let shared = Arc::new(HintSweeperShared {
            bp,
            txn_mgr,
            checkpoint_gate,
            queue: Mutex::new(CandidateQueue::new(config.max_queue_len)),
            wake_cv: Condvar::new(),
            stop: AtomicBool::new(false),
            pages_inspected: AtomicU64::new(0),
            pages_hinted: AtomicU64::new(0),
            slots_hinted: AtomicU64::new(0),
            quiet_read_pages_hinted: AtomicU64::new(0),
            vacuum_pages_hinted: AtomicU64::new(0),
            bg_pages_hinted: AtomicU64::new(0),
            skipped_busy_pages: AtomicU64::new(0),
        });

        let worker = if config.enabled {
            let shared_bg = Arc::clone(&shared);
            let interval = Duration::from_millis(config.sweep_interval_ms.max(1));
            let batch_size = config.batch_pages_per_tick.max(1);
            thread::Builder::new()
                .name("fdb-hint-sweeper".into())
                .spawn(move || background_sweep_loop(shared_bg, interval, batch_size))
                .ok()
        } else {
            None
        };

        Self {
            config,
            shared,
            worker,
        }
    }

    pub fn config(&self) -> HintSweeperConfig {
        self.config
    }

    pub fn stats(&self) -> HintSweeperStats {
        HintSweeperStats {
            pages_inspected: self.shared.pages_inspected.load(Ordering::Relaxed),
            pages_hinted: self.shared.pages_hinted.load(Ordering::Relaxed),
            slots_hinted: self.shared.slots_hinted.load(Ordering::Relaxed),
            quiet_read_pages_hinted: self.shared.quiet_read_pages_hinted.load(Ordering::Relaxed),
            vacuum_pages_hinted: self.shared.vacuum_pages_hinted.load(Ordering::Relaxed),
            bg_pages_hinted: self.shared.bg_pages_hinted.load(Ordering::Relaxed),
            skipped_busy_pages: self.shared.skipped_busy_pages.load(Ordering::Relaxed),
        }
    }

    /// Enqueue a single candidate `PaxLeaf` page for background hint sweeping.
    pub fn enqueue_page(&self, page_id: PageId) {
        if !self.config.enabled {
            return;
        }
        let mut q = self.shared.queue.lock().unwrap();
        let was_empty = q.is_empty();
        if q.push(page_id) && was_empty {
            self.shared.wake_cv.notify_one();
        }
    }

    /// Enqueue a batch of candidate `PaxLeaf` pages (e.g. written by a newly committed txn).
    pub fn enqueue_pages(&self, pages: impl IntoIterator<Item = PageId>) {
        if !self.config.enabled {
            return;
        }
        let mut iter = pages.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        let mut q = self.shared.queue.lock().unwrap();
        let was_empty = q.is_empty();
        let mut pushed = false;
        for pid in iter {
            pushed |= q.push(pid);
        }
        if pushed && was_empty {
            self.shared.wake_cv.notify_one();
        }
    }

    /// Called by Arrow scans AFTER dropping their `page_buf` snapshot when `build_visibility`
    /// observed unhinted committed slots on a delete-free leaf.
    pub(crate) fn on_quiet_scan_leaf(&self, page_id: PageId) {
        if self.config.quiet_read_stamping {
            if self
                .shared
                .try_stamp_page_if_quiet(page_id, StampSource::QuietRead)
                == StampOutcome::Busy
            {
                self.enqueue_page(page_id);
            }
        } else {
            self.enqueue_page(page_id);
        }
    }

    /// Called by OLTP point reads when a matched committed slot lacks `xmin_committed_hint`.
    /// Enqueues the leaf asynchronously to avoid adding write-latch latency to hot point reads.
    pub(crate) fn on_point_read_unhinted_leaf(&self, page_id: PageId) {
        self.enqueue_page(page_id);
    }

    /// Record hint bits stamped during `vacuum` / compaction.
    pub(crate) fn record_vacuum_stamps(&self, pages_inspected: u64, pages_hinted: u64, slots: u64) {
        self.shared
            .pages_inspected
            .fetch_add(pages_inspected, Ordering::Relaxed);
        if pages_hinted > 0 {
            self.shared
                .pages_hinted
                .fetch_add(pages_hinted, Ordering::Relaxed);
            self.shared
                .vacuum_pages_hinted
                .fetch_add(pages_hinted, Ordering::Relaxed);
            self.shared.slots_hinted.fetch_add(slots, Ordering::Relaxed);
        }
    }

    /// Record hint bits stamped during an explicit synchronous `sweep_hints` call.
    pub(crate) fn record_explicit_sweep(
        &self,
        pages_inspected: u64,
        pages_hinted: u64,
        slots: u64,
    ) {
        self.shared
            .pages_inspected
            .fetch_add(pages_inspected, Ordering::Relaxed);
        if pages_hinted > 0 {
            self.shared
                .pages_hinted
                .fetch_add(pages_hinted, Ordering::Relaxed);
            self.shared
                .bg_pages_hinted
                .fetch_add(pages_hinted, Ordering::Relaxed);
            self.shared.slots_hinted.fetch_add(slots, Ordering::Relaxed);
        }
    }
}

impl Drop for HintSweeper {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::Release);
        {
            let _q = self.shared.queue.lock().unwrap();
            self.shared.wake_cv.notify_all();
        }
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

fn background_sweep_loop(shared: Arc<HintSweeperShared>, interval: Duration, batch_size: usize) {
    let mut batch = Vec::with_capacity(batch_size);
    let mut resident_cursor = 0usize;

    loop {
        if shared.stop.load(Ordering::Acquire) {
            break;
        }

        let timed_out = {
            let mut q = shared.queue.lock().unwrap();
            if q.is_empty() && !shared.stop.load(Ordering::Acquire) {
                let (guard, wait_res) = shared.wake_cv.wait_timeout(q, interval).unwrap();
                q = guard;
                q.drain_batch(batch_size, &mut batch);
                wait_res.timed_out()
            } else {
                q.drain_batch(batch_size, &mut batch);
                false
            }
        };

        if shared.stop.load(Ordering::Acquire) {
            break;
        }

        for &pid in &batch {
            if shared.stop.load(Ordering::Acquire) {
                return;
            }
            shared.try_stamp_page_if_quiet(pid, StampSource::Background);
        }

        // On periodic timer ticks when the candidate queue was empty, sweep a small clock slice
        // of resident buffer pool frames so pages missed under heavy queue load are still stamped.
        if timed_out && batch.is_empty() {
            let sampled = shared
                .bp
                .sample_resident_pages(&mut resident_cursor, batch_size);
            for pid in sampled {
                if shared.stop.load(Ordering::Acquire) {
                    return;
                }
                shared.try_stamp_page_if_quiet(pid, StampSource::Background);
            }
        }
    }
}
