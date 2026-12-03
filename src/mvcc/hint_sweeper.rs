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
//! - Uses `BufferPool::try_fetch_leaf_write_if_quiet` + `PageWriteGuard::try_with_mut_inplace` so
//!   pinned, write-latched, or Arrow-snapshot-shared pages are skipped with zero blocking and
//!   zero CoW copies. Non-leaf frames are rejected before pinning, so overflow
//!   reclamation can run concurrently with the sweeper.
//! - Calls `PageWriteGuard::bump_wal_lsn(plan.max_commit_lsn)` after stamping, guaranteeing
//!   every referenced `TxnCommit` WAL record is fsynced before the dirty page can hit disk.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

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
    /// Clamped at startup to `1..=min(buffer_pool_capacity, 4096)`.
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
    pub explicit_pages_hinted: u64,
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
    explicit_pages_hinted: AtomicU64,
    skipped_busy_pages: AtomicU64,
    #[cfg(test)]
    test_after_candidate_batch_hook: Mutex<Option<CandidateBatchHook>>,
}

#[cfg(test)]
type CandidateBatchHook = Box<dyn Fn(&HintSweeperShared) + Send>;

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
        let Some(mut guard) = self.bp.try_fetch_leaf_write_if_quiet(page_id) else {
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
    ) -> crate::error::Result<Self> {
        Self::start_with_spawner(config, bp, txn_mgr, checkpoint_gate, |worker| {
            thread::Builder::new()
                .name("fdb-hint-sweeper".into())
                .spawn(worker)
        })
    }

    fn start_with_spawner(
        mut config: HintSweeperConfig,
        bp: Arc<BufferPool>,
        txn_mgr: Arc<TxnManager>,
        checkpoint_gate: Arc<RwLock<()>>,
        spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<JoinHandle<()>>,
    ) -> crate::error::Result<Self> {
        config.batch_pages_per_tick = config
            .batch_pages_per_tick
            .clamp(1, bp.stats().capacity_pages.min(4096));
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
            explicit_pages_hinted: AtomicU64::new(0),
            skipped_busy_pages: AtomicU64::new(0),
            #[cfg(test)]
            test_after_candidate_batch_hook: Mutex::new(None),
        });

        let worker = if config.enabled {
            let shared_bg = Arc::clone(&shared);
            let interval = Duration::from_millis(config.sweep_interval_ms.max(1));
            let batch_size = config.batch_pages_per_tick;
            Some(spawn(Box::new(move || {
                background_sweep_loop(shared_bg, interval, batch_size)
            }))?)
        } else {
            None
        };

        Ok(Self {
            config,
            shared,
            worker,
        })
    }

    /// Return the effective configuration, including the bounded batch size.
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
            explicit_pages_hinted: self.shared.explicit_pages_hinted.load(Ordering::Relaxed),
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
                .explicit_pages_hinted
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
    let mut batch = Vec::with_capacity(batch_size.min(1024));
    let mut last_resident_sweep = Instant::now();
    let mut resident_cursor = 0usize;

    loop {
        if shared.stop.load(Ordering::Acquire) {
            break;
        }

        {
            let mut q = shared.queue.lock().unwrap();
            if q.is_empty() && !shared.stop.load(Ordering::Acquire) {
                let remaining = interval.saturating_sub(last_resident_sweep.elapsed());
                let (guard, _) = shared.wake_cv.wait_timeout(q, remaining).unwrap();
                q = guard;
                q.drain_batch(batch_size, &mut batch);
            } else {
                q.drain_batch(batch_size, &mut batch);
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

        #[cfg(test)]
        if let Some(hook) = shared
            .test_after_candidate_batch_hook
            .lock()
            .unwrap()
            .as_ref()
        {
            hook(&shared);
        }

        // Queue traffic must not postpone resident sweeps: these recover busy/dropped
        // candidates and rows migrated to sibling leaves before their creator commits.
        if last_resident_sweep.elapsed() >= interval {
            last_resident_sweep = Instant::now();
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::btree::init_empty_table_root;
    use crate::page::pax_leaf::NoOverflowWriter;
    use crate::storage::disk::DiskManager;
    use crate::types::{ColumnDef, DataType, RowId, TableId, TableSchema, TxnId, Value};
    use crate::wal::manager::WalManager;
    use std::collections::HashMap;
    use std::sync::mpsc;

    #[test]
    fn malformed_leaf_candidates_do_not_panic_or_poison_resident_frames() {
        let dir =
            std::env::temp_dir().join(format!("fdb_malformed_hint_leaf_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = Arc::new(BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal)));
        let txn_mgr = Arc::new(TxnManager::new(TxnId(1), 1, HashMap::new()));
        let gate = Arc::new(RwLock::new(()));
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("v", DataType::Int64, false)],
        };
        let pid = init_empty_table_root(&bp, &schema, 32).unwrap();
        let original = crate::page::PageBuf::from_bytes(&bp.fetch_read(pid).unwrap());
        bp.fetch_write(pid).unwrap().with_mut(|bytes| {
            bytes[56..58].copy_from_slice(&u16::MAX.to_le_bytes());
            bytes[58..60].copy_from_slice(&1u16.to_le_bytes());
            bytes[60..62].copy_from_slice(&1000u16.to_le_bytes());
            crate::page::stamp_page_checksum(bytes);
        });
        let sweeper = HintSweeper::start(
            HintSweeperConfig {
                enabled: false,
                quiet_read_stamping: true,
                ..Default::default()
            },
            Arc::clone(&bp),
            Arc::clone(&txn_mgr),
            Arc::clone(&gate),
        )
        .unwrap();
        assert_eq!(
            sweeper
                .shared
                .try_stamp_page_if_quiet(pid, StampSource::QuietRead),
            StampOutcome::NoOp
        );
        // Both normal readers and subsequent writers must still acquire the latch.
        {
            let page = bp.fetch_read(pid).unwrap();
            crate::page::verify_page_checksum(&page, Some(pid)).unwrap();
            assert!(matches!(
                PaxLeafRef::new(&page),
                Err(crate::error::Error::CorruptPage { .. })
            ));
        }
        drop(sweeper);
        let sweeper = HintSweeper::start(
            HintSweeperConfig {
                enabled: true,
                quiet_read_stamping: false,
                sweep_interval_ms: 1,
                ..Default::default()
            },
            Arc::clone(&bp),
            txn_mgr,
            gate,
        )
        .unwrap();
        sweeper.enqueue_page(pid);
        let deadline = Instant::now() + Duration::from_secs(2);
        while sweeper.stats().pages_inspected == 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(sweeper.stats().pages_inspected > 0);
        assert!(!sweeper.worker.as_ref().unwrap().is_finished());
        drop(sweeper);
        bp.fetch_write(pid)
            .unwrap()
            .replace_buf(original, crate::types::Lsn::ZERO);
        assert!(PaxLeafRef::new(&bp.fetch_read(pid).unwrap()).is_ok());
        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn extreme_batch_sizes_are_bounded_and_background_worker_still_hints() {
        for requested_batch in [0, usize::MAX] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_sweeper_batch_{requested_batch}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
            let disk = Arc::new(disk);
            let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
            let bp = Arc::new(BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal)));
            let txn_mgr = Arc::new(TxnManager::new(TxnId(1), 1, HashMap::new()));
            let schema = TableSchema {
                table_id: TableId(1),
                name: "t".into(),
                version: 1,
                columns: vec![ColumnDef::new("v", DataType::Int64, false)],
            };
            let pid = init_empty_table_root(&bp, &schema, 32).unwrap();
            let txn = txn_mgr.begin();
            bp.fetch_write(pid).unwrap().with_mut(|b| {
                PaxLeafMut::open(b)
                    .unwrap()
                    .insert_row(
                        &schema,
                        RowId(1),
                        txn.own_txn_id,
                        1,
                        &[Value::Int64(7)],
                        &mut NoOverflowWriter,
                    )
                    .unwrap();
            });
            txn_mgr.commit(txn.own_txn_id, &wal).unwrap();
            let sweeper = HintSweeper::start(
                HintSweeperConfig {
                    enabled: true,
                    quiet_read_stamping: false,
                    sweep_interval_ms: 1,
                    batch_pages_per_tick: requested_batch,
                    ..Default::default()
                },
                Arc::clone(&bp),
                txn_mgr,
                Arc::new(RwLock::new(())),
            )
            .unwrap();
            assert_eq!(
                sweeper.config().batch_pages_per_tick,
                if requested_batch == 0 { 1 } else { 16 }
            );
            sweeper.enqueue_page(pid);
            let deadline = Instant::now() + Duration::from_secs(2);
            while sweeper.stats().slots_hinted == 0 && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            assert!(!sweeper.worker.as_ref().unwrap().is_finished());
            assert_eq!(sweeper.stats().slots_hinted, 1);
            assert_eq!(sweeper.stats().bg_pages_hinted, 1);
            drop(sweeper);
            drop(bp);
            drop(wal);
            drop(disk);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn worker_spawn_failure_is_returned_instead_of_enabling_a_dead_queue() {
        let dir = std::env::temp_dir().join(format!("fdb_sweeper_spawn_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = Arc::new(BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal)));
        let txn_mgr = Arc::new(TxnManager::new(TxnId(1), 1, HashMap::new()));
        let error = HintSweeper::start_with_spawner(
            HintSweeperConfig::default(),
            Arc::clone(&bp),
            Arc::clone(&txn_mgr),
            Arc::new(RwLock::new(())),
            |_worker| Err(std::io::Error::from(std::io::ErrorKind::WouldBlock)),
        );
        assert!(
            matches!(error, Err(crate::error::Error::Io(err)) if err.kind() == std::io::ErrorKind::WouldBlock)
        );
        // Failed startup releases all shared state instead of retaining a workerless queue.
        assert_eq!(Arc::strong_count(&bp), 1);
        assert_eq!(Arc::strong_count(&txn_mgr), 1);
        drop(txn_mgr);
        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn resident_sweep_recovers_busy_and_overflowed_candidates_under_continuous_queue_traffic() {
        let dir = std::env::temp_dir().join(format!("fdb_resident_sweep_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = Arc::new(BufferPool::new(32, Arc::clone(&disk), Arc::clone(&wal)));
        let txn_mgr = Arc::new(TxnManager::new(TxnId(1), 1, HashMap::new()));
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("v", DataType::Int64, false)],
        };
        let busy = init_empty_table_root(&bp, &schema, 32).unwrap();
        let overflowed = init_empty_table_root(&bp, &schema, 32).unwrap();
        let noisy = init_empty_table_root(&bp, &schema, 32).unwrap();
        let txn = txn_mgr.begin();
        for pid in [busy, overflowed] {
            bp.fetch_write(pid).unwrap().with_mut(|b| {
                PaxLeafMut::open(b)
                    .unwrap()
                    .insert_row(
                        &schema,
                        RowId(1),
                        txn.own_txn_id,
                        1,
                        &[Value::Int64(7)],
                        &mut NoOverflowWriter,
                    )
                    .unwrap();
            });
        }
        txn_mgr.commit(txn.own_txn_id, &wal).unwrap();
        let mut sweeper = HintSweeper::start(
            HintSweeperConfig {
                enabled: false, // Start the real loop only after arranging the queue and pin.
                quiet_read_stamping: false,
                max_queue_len: 16,
                batch_pages_per_tick: 16,
                ..Default::default()
            },
            Arc::clone(&bp),
            txn_mgr,
            Arc::new(RwLock::new(())),
        )
        .unwrap();
        {
            let mut queue = sweeper.shared.queue.lock().unwrap();
            assert!(queue.push(busy));
            for i in 0..15 {
                assert!(queue.push(PageId(10_000 + i)));
            }
            assert!(!queue.push(overflowed), "candidate queue must overflow");
        }
        let pin = bp.fetch_read(busy).unwrap();
        let (first_batch_tx, first_batch_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let first = AtomicBool::new(true);
        *sweeper
            .shared
            .test_after_candidate_batch_hook
            .lock()
            .unwrap() = Some(Box::new(move |shared| {
            // Every next iteration has a candidate, so the loop never waits for a
            // queue-empty timeout. Neither missed leaf is explicitly retried.
            assert!(shared.queue.lock().unwrap().push(noisy));
            if first.swap(false, Ordering::Relaxed) {
                first_batch_tx.send(()).unwrap();
                let _ = release_rx.recv();
            }
        }));
        let shared = Arc::clone(&sweeper.shared);
        sweeper.worker = Some(thread::spawn(move || {
            background_sweep_loop(shared, Duration::from_millis(10), 16);
        }));
        first_batch_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(sweeper.stats().skipped_busy_pages, 16);
        assert_eq!(sweeper.stats().slots_hinted, 0);
        assert_eq!(PaxLeafRef::new(&pin).unwrap().hinted_xmin_count(), 0);
        drop(pin);
        release_tx.send(()).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while sweeper.stats().slots_hinted < 2 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        // Stop the worker before taking assertions or snapshots that could change
        // liveness. No Arrow scan, explicit sweep, or candidate enqueue retries it.
        let stats = sweeper.stats();
        drop(sweeper);
        assert_eq!(
            stats.slots_hinted, 2,
            "missed resident candidates: {stats:?}"
        );
        for pid in [busy, overflowed] {
            assert!(
                PaxLeafRef::new(&bp.fetch_read(pid).unwrap())
                    .unwrap()
                    .all_occupied_xmin_hinted()
            );
        }
        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
