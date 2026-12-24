//! When and in which order materialized views are checkpointed.
//!
//! One pass runs at a time. It copies view state under the commit gate, which takes no I/O, and
//! writes the files afterwards while commits go on. `Sync` views are copied together, at one
//! commit, and published downstream first. That keeps every parent's checkpoint at or behind
//! those of its `Sync` children: recovery replays base changes only, so a parent restored past
//! its child could no longer produce the output the child still needs.

use super::*;
use crate::dbsp::checkpoint::{DEFERRED_UNLINKS, ViewCapture, ViewStore};
use std::thread::JoinHandle;

/// Passes that may start over because a dependent view appeared while files were written.
const DEPENDENT_RETRIES: usize = 4;
/// How often the maintenance thread looks for work at most, and while it waits for a view.
const POLL: Duration = Duration::from_millis(250);
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// Checkpoints of materialized views on this database handle.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ViewCheckpointStats {
    /// Views whose files were written, whether or not that succeeded.
    pub attempts: u64,
    pub published: u64,
    pub failures: u64,
    /// Run and manifest bytes of published checkpoints.
    pub bytes_written: u64,
    pub runs_written: u64,
    /// Runs a checkpoint took over from the one before because their spine had not changed.
    pub runs_reused: u64,
    /// The last error of a pass the maintenance thread ran, until one succeeds.
    pub last_background_error: Option<String>,
    /// Replaced runs that a reader still held, so that their deletion waits for it. Counted
    /// over the life of the process.
    pub deferred_unlinks: u64,
}

#[derive(Default)]
struct Control {
    stop: bool,
    /// Set to have the thread look for work now.
    poked: bool,
    thread: Option<JoinHandle<()>>,
}

/// Shared by the database and its maintenance thread. Holds no reference to the `Database`, so
/// the thread never keeps one alive.
pub(super) struct ViewCheckpointer {
    views: Arc<ViewRegistry>,
    cdc: Arc<CdcLog>,
    wal: Arc<WalManager>,
    spill: Arc<SpillManager>,
    txn_mgr: Arc<TxnManager>,
    checkpoint_gate: Arc<RwLock<()>>,
    commit_ddl_gate: Arc<RwLock<()>>,
    threshold_bytes: u64,
    /// Held for a whole pass. Never acquired with a gate held.
    pass: Mutex<()>,
    /// Private replay leases the checkpoint runs and their existing base pins.
    /// Always taken after the output fence, never around a wait for the writer.
    pub(super) replay: Arc<RwLock<()>>,
    /// Held while a manifest becomes current, and by CREATE and DROP while a view joins or
    /// leaves the registry, so that neither sees the other half done. It covers one rename and
    /// one directory sync at most. Order: `pass`, a view's store, `publish`, the registry.
    publish: Mutex<()>,
    control: Mutex<Control>,
    wake: Condvar,
    /// Whether the thread was started, so that commits do nothing without it.
    running: AtomicBool,
    /// A commit may have made work for the thread since it last looked.
    due: AtomicBool,
    /// `CdcLog::bytes_appended` when the last complete pass copied its state.
    covered_bytes: AtomicU64,
    /// Bytes recovery replayed on top of that, until the first complete pass.
    replayed_bytes: AtomicU64,
    stats: Mutex<ViewCheckpointStats>,
}

enum Published {
    Done,
    /// A `Sync` child without a checkpoint at this cut exists now.
    DependentsChanged,
}

impl ViewCheckpointer {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        views: Arc<ViewRegistry>,
        cdc: Arc<CdcLog>,
        wal: Arc<WalManager>,
        spill: Arc<SpillManager>,
        txn_mgr: Arc<TxnManager>,
        checkpoint_gate: Arc<RwLock<()>>,
        commit_ddl_gate: Arc<RwLock<()>>,
        threshold_bytes: u64,
    ) -> Self {
        Self {
            covered_bytes: AtomicU64::new(cdc.bytes_appended()),
            replayed_bytes: AtomicU64::new(0),
            views,
            cdc,
            wal,
            spill,
            txn_mgr,
            checkpoint_gate,
            commit_ddl_gate,
            threshold_bytes,
            pass: Mutex::new(()),
            replay: Arc::default(),
            publish: Mutex::new(()),
            control: Mutex::default(),
            wake: Condvar::new(),
            running: AtomicBool::new(false),
            due: AtomicBool::new(false),
            stats: Mutex::default(),
        }
    }

    pub(super) fn stats(&self) -> ViewCheckpointStats {
        let mut stats = self.stats.lock().unwrap().clone();
        stats.deferred_unlinks = DEFERRED_UNLINKS.load(AtomicOrdering::Relaxed);
        stats
    }

    pub(super) fn lock_pass(&self) -> MutexGuard<'_, ()> {
        self.pass
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn lock_publish(&self) -> MutexGuard<'_, ()> {
        self.publish
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Account for log bytes that recovery replayed, which no checkpoint covers yet.
    pub(super) fn note_replayed(&self, bytes: u64) {
        self.replayed_bytes.store(bytes, AtomicOrdering::Relaxed);
    }

    /// Make `capture` current for a view that is not registered yet.
    pub(super) fn write_initial(&self, store: &ViewStore, capture: ViewCapture) -> Result<()> {
        self.wal.flush_sync()?;
        self.write(store, capture, |staged| staged.publish().map(Some))
            .map(|_| ())
    }

    /// Stage `capture` and hand it to `publish`, keeping the statistics.
    fn write<'s>(
        &self,
        store: &'s ViewStore,
        capture: ViewCapture,
        publish: impl FnOnce(
            crate::dbsp::checkpoint::StagedCheckpoint<'s>,
        ) -> Result<Option<crate::dbsp::checkpoint::CheckpointOutcome>>,
    ) -> Result<bool> {
        self.stats.lock().unwrap().attempts += 1;
        let result = store.begin(capture, &self.spill).and_then(publish);
        let mut stats = self.stats.lock().unwrap();
        match result {
            Ok(Some(outcome)) => {
                stats.published += 1;
                stats.bytes_written += outcome.bytes_written;
                stats.runs_written += outcome.runs_written;
                stats.runs_reused += outcome.runs_reused;
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(Error::Cancelled) => Err(Error::Cancelled),
            Err(err) => {
                stats.failures += 1;
                Err(err)
            }
        }
    }

    /// Checkpoint every view. A view whose worker failed is left out: it keeps its last
    /// checkpoint and the history after it, and cannot get any further in this session.
    ///
    /// Tries all views even if one fails, and then returns the first error.
    pub(super) fn checkpoint_all(&self, pass: &MutexGuard<'_, ()>) -> Result<()> {
        let bytes = self.cdc.bytes_appended();
        let wanted: Vec<_> = self
            .views
            .views_in_order()
            .into_iter()
            .filter(|v| !v.is_in_memory() && !v.has_failed())
            .collect();
        self.checkpoint_views(pass, &wanted)?;
        self.covered_bytes.store(bytes, AtomicOrdering::Relaxed);
        self.replayed_bytes.store(0, AtomicOrdering::Relaxed);
        Ok(())
    }

    /// Checkpoint `wanted`, and with each `Sync` view all `Sync` views that read from it.
    pub(super) fn checkpoint_views(
        &self,
        _pass: &MutexGuard<'_, ()>,
        wanted: &[Arc<MaterializedView>],
    ) -> Result<()> {
        let _reserve = Reserve::Views.enter();
        for v in wanted {
            stop::check()?;
            let _ = v.try_reclaim();
        }
        let (sync, independent): (Vec<_>, Vec<_>) = wanted
            .iter()
            .partition(|v| v.refresh_mode() == ViewRefreshMode::Sync);
        let mut first_error = None;
        if !sync.is_empty() {
            let ids = sync.iter().map(|v| v.view_id()).collect();
            first_error = self.checkpoint_sync(&ids).err();
        }
        stop::check()?;
        for view in independent {
            stop::check()?;
            let result = self.checkpoint_async(view);
            if let Err(err) = result {
                keep_first(&mut first_error, err);
            }
        }
        // History that only the replaced checkpoints needed. A failure keeps it until the next
        // rotation or checkpoint, so it is not an error of this one.
        let _ = self.cdc.collect_garbage();
        first_error.map_or(Ok(()), Err)
    }

    fn checkpoint_sync(&self, wanted: &HashSet<ViewId>) -> Result<()> {
        for _ in 0..DEPENDENT_RETRIES {
            let mut captures = Vec::new();
            let cut = {
                let _checkpoint = self.checkpoint_gate.read().unwrap();
                let _commit_order = self.commit_ddl_gate.write().unwrap();
                let cut = self.txn_mgr.latest_commit_ts();
                for view in self.views.sync_closure(wanted) {
                    match view.capture(cut) {
                        Ok(capture) => captures.push((view, capture)),
                        Err(Error::Cancelled) => dropped()?,
                        Err(err) => return Err(err),
                    }
                }
                cut
            };
            // A manifest must never be ahead of the log it will be replayed against.
            self.wal.flush_sync()?;
            let mut failed: HashSet<ViewId> = HashSet::new();
            let mut first_error = None;
            let mut retry = false;
            while let Some((view, capture)) = captures.pop() {
                let children = self.views.sync_children(view.view_id());
                if children.iter().any(|c| failed.contains(&c.view_id())) {
                    failed.insert(view.view_id());
                    continue;
                }
                match self.write_view(&view, capture, cut) {
                    Ok(Published::Done) => {}
                    Err(Error::Cancelled) => dropped()?,
                    Ok(Published::DependentsChanged) => {
                        retry = true;
                        break;
                    }
                    Err(err) => {
                        failed.insert(view.view_id());
                        keep_first(&mut first_error, err);
                    }
                }
            }
            match first_error {
                Some(err) => return Err(err),
                None if retry => {}
                None => return Ok(()),
            }
        }
        Err(Error::SqlExec(
            "materialized views kept being created while their upstream was checkpointed".into(),
        ))
    }

    fn checkpoint_async(&self, view: &Arc<MaterializedView>) -> Result<()> {
        let capture = match view.capture(0) {
            Err(Error::Cancelled) => return dropped(),
            capture => capture?,
        };
        self.wal.flush_sync()?;
        let cut = capture.checkpoint_ts;
        match self.write_view(view, capture, cut) {
            Err(Error::Cancelled) => dropped(),
            result => result.map(|_| ()),
        }
    }

    /// One capture for the first output generation and its checkpoint. The
    /// caller already armed the ring and holds the pass until slot publication.
    pub(super) fn initial_output(
        &self,
        view: &Arc<MaterializedView>,
        frontier: &Mutex<u64>,
    ) -> Result<(u64, SpineSnapshot)> {
        let (capture, snapshot, mut children) = if view.refresh_mode() == ViewRefreshMode::Sync {
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _order = self.commit_ddl_gate.write().unwrap();
            let cut = (*frontier.lock().unwrap()).min(self.txn_mgr.latest_commit_ts());
            let mut children = Vec::new();
            for child in self.views.sync_closure(&HashSet::from([view.view_id()])) {
                if child.view_id() != view.view_id() {
                    children.push((child.clone(), child.capture(cut)?));
                }
            }
            let (capture, snapshot) = view.capture_output(cut)?;
            (capture, snapshot, children)
        } else {
            let (capture, snapshot) = view.capture_output(0)?;
            (capture, snapshot, Vec::new())
        };
        let cut = capture.checkpoint_ts;
        self.wal.flush_sync()?;
        children.reverse();
        for (v, c) in children
            .into_iter()
            .chain(std::iter::once((view.clone(), capture)))
        {
            if matches!(self.write_view(&v, c, cut)?, Published::DependentsChanged) {
                return Err(Error::SqlExec(
                    "dependent views changed during enrollment, retry".into(),
                ));
            }
        }
        Ok((cut, snapshot))
    }

    fn write_view(
        &self,
        view: &Arc<MaterializedView>,
        capture: ViewCapture,
        cut: u64,
    ) -> Result<Published> {
        let Some(store) = view.store() else {
            return Ok(Published::Done);
        };
        // One cut has one state.
        if store.durable_ts() == Some(cut) {
            return Ok(Published::Done);
        }
        if let Some(epoch) = view.epoch()
            && self.cdc.view_pin(epoch.id()).is_some()
        {
            epoch.fence(cut)?;
        }
        let _replace = self.replay.write().unwrap();
        let published = self.write(store, capture, |staged| {
            let _publish = self.lock_publish();
            let _shield = stop::shield();
            if !self.views.is_registered(view) {
                return Err(Error::Cancelled);
            }
            if view.refresh_mode() == ViewRefreshMode::Sync
                && self
                    .views
                    .sync_children(view.view_id())
                    .iter()
                    .filter_map(|child| child.store())
                    .any(|child| child.durable_ts() < Some(cut))
            {
                return Ok(None);
            }
            let outcome = staged.publish()?;
            let tables = self.views.transitive_source_table_ids(view.view_id());
            self.cdc.pin_view_checkpoint(view.view_id(), cut, &tables);
            Ok(Some(outcome))
        })?;
        Ok(if published {
            Published::Done
        } else {
            Published::DependentsChanged
        })
    }

    /// Start the maintenance thread unless it runs. Called before a view is published, because
    /// starting a thread can fail.
    pub(super) fn ensure_running(self: &Arc<Self>) -> Result<()> {
        let mut control = self.control.lock().unwrap();
        if control.thread.is_none() && !control.stop {
            let this = Arc::clone(self);
            control.thread = Some(
                std::thread::Builder::new()
                    .name("fdb-view-ckpt".into())
                    .spawn(move || this.maintain())?,
            );
            self.running.store(true, AtomicOrdering::Release);
        }
        Ok(())
    }

    pub(super) fn note_background_error(&self, err: &Error) {
        self.stats.lock().unwrap().last_background_error = Some(err.to_string());
    }

    /// Have the thread look for work now, such as a view without a checkpoint.
    pub(super) fn poke(&self) {
        self.control.lock().unwrap().poked = true;
        self.wake.notify_all();
    }

    /// Frame bytes that recovery would have to replay for the views.
    fn new_bytes(&self) -> u64 {
        self.cdc
            .bytes_appended()
            .saturating_sub(self.covered_bytes.load(AtomicOrdering::Relaxed))
            .saturating_add(self.replayed_bytes.load(AtomicOrdering::Relaxed))
    }

    /// A commit was published. Wakes the thread if there can be work for it now.
    pub(super) fn note_commit(&self) {
        if self.running.load(AtomicOrdering::Acquire)
            && (self.threshold_bytes > 0 && self.new_bytes() >= self.threshold_bytes
                || self.cdc.has_age_retention())
            && !self.due.swap(true, AtomicOrdering::AcqRel)
        {
            // Not between the thread's look at `due` and its wait.
            drop(self.control.lock());
            self.wake.notify_all();
        }
    }

    /// Stop and join the thread. The caller cancelled the views first, which ends a pass in
    /// progress without publishing anything.
    pub(super) fn stop(&self) {
        let thread = {
            let mut control = self
                .control
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            control.stop = true;
            control.thread.take()
        };
        self.wake.notify_all();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }

    fn maintain(&self) {
        // Async views whose last checkpoint was behind the log, and the cut it fell short of.
        let mut lagging: HashMap<ViewId, u64> = HashMap::new();
        let mut backoff = None;
        // Until the next look, if nothing happens. The first one is for what recovery left.
        let mut pause = Some(POLL);
        loop {
            let start = Instant::now();
            {
                let mut control = self.control.lock().unwrap();
                while !control.stop && !control.poked {
                    let delay = match backoff {
                        // Commits do not cut this short.
                        Some(_) => backoff,
                        None if self.due.load(AtomicOrdering::Acquire) => {
                            Some(pause.map_or(POLL, |pause| pause.min(POLL)))
                        }
                        None => pause,
                    };
                    control = match delay.map(|delay| delay.saturating_sub(start.elapsed())) {
                        Some(Duration::ZERO) => break,
                        Some(left) => self.wake.wait_timeout(control, left).unwrap().0,
                        None => self.wake.wait(control).unwrap(),
                    };
                }
                if control.stop {
                    return;
                }
                control.poked = false;
            }
            // Before looking, so that a commit after that is not missed.
            self.due.swap(false, AtomicOrdering::AcqRel);
            match self.run_due(&mut lagging) {
                Ok(()) => {
                    backoff = None;
                    let collected = if self.cdc.has_age_retention() {
                        self.cdc.collect_garbage()
                    } else {
                        Ok(())
                    };
                    pause = self.next_look(&lagging);
                    if collected.is_err() {
                        pause = Some(pause.map_or(MAX_BACKOFF, |pause| pause.min(MAX_BACKOFF)));
                    }
                }
                Err(err) => {
                    self.stats.lock().unwrap().last_background_error = Some(err.to_string());
                    backoff =
                        Some(backoff.map_or(FIRST_BACKOFF, |d: Duration| (d * 2).min(MAX_BACKOFF)));
                }
            }
        }
    }

    /// When there can be work without a commit or a call of [`Self::poke`], now that everything
    /// is done that could be.
    fn next_look(&self, lagging: &HashMap<ViewId, u64>) -> Option<Duration> {
        let ages = self.cdc.has_age_retention();
        let head = self.txn_mgr.latest_commit_ts();
        let waits_for = |v: &Arc<MaterializedView>| {
            let durable = !v.is_in_memory();
            let behind = v.refresh_mode() == ViewRefreshMode::Async && v.applied_commit_ts() < head;
            !v.has_failed()
                && !v.is_cancelled()
                && (durable && (lagging.contains_key(&v.view_id()) || v.has_reclaim_request())
                    // It keeps history that is old enough to go.
                    || ages && behind)
        };
        if self.views.views_in_order().iter().any(waits_for) {
            return Some(POLL);
        }
        ages.then(|| self.cdc.next_expiry()).flatten()
    }

    fn run_due(&self, lagging: &mut HashMap<ViewId, u64>) -> Result<()> {
        let mut views = self.views.views_in_order();
        views.retain(|v| !v.is_in_memory());
        for v in &views {
            let _ = v.try_reclaim();
        }
        if self.threshold_bytes > 0 && self.new_bytes() >= self.threshold_bytes && !views.is_empty()
        {
            let head = self.txn_mgr.latest_commit_ts();
            self.checkpoint_all(&self.lock_pass())?;
            lagging.clear();
            lagging.extend(
                views
                    .iter()
                    .filter(|v| v.refresh_mode() == ViewRefreshMode::Async && !v.has_failed())
                    .filter(|v| v.store().is_some_and(|s| s.durable_ts() < Some(head)))
                    .map(|v| (v.view_id(), head)),
            );
        } else {
            lagging.retain(|id, _| views.iter().any(|v| v.view_id() == *id));
            let due: Vec<_> = views
                .into_iter()
                .filter(|v| !v.has_failed() && !v.is_cancelled())
                .filter(|v| {
                    v.store().is_some_and(|s| s.durable_ts().is_none())
                        || lagging
                            .get(&v.view_id())
                            .is_some_and(|&target| v.applied_commit_ts() >= target)
                })
                .collect();
            if due.is_empty() {
                return Ok(());
            }
            self.checkpoint_views(&self.lock_pass(), &due)?;
            for view in &due {
                lagging.remove(&view.view_id());
            }
        }
        self.stats.lock().unwrap().last_background_error = None;
        Ok(())
    }
}

/// Keep the first error, unless it only says that the database is full. A checkpoint of the database
/// goes on after that one.
fn keep_first(first: &mut Option<Error>, err: Error) {
    if first
        .as_ref()
        .is_none_or(|e| matches!(e, Error::DatabaseFull { .. }))
    {
        *first = Some(err);
    }
}

/// The view that was [`Error::Cancelled`] is being dropped and needs no checkpoint, unless it was
/// the statement that asks for one.
fn dropped() -> Result<()> {
    stop::check()
}

impl Database {
    /// Save the state of materialized view `name`, so that the next open restores it and
    /// replays only later changes. Returns the commit the checkpoint covers.
    ///
    /// `Sync` views that read from a `Sync` view are saved with it. An `Async` view is saved as
    /// far as its worker got, without waiting for the latest commit. Commits are held up only
    /// while the state is copied, not while it is written.
    pub fn checkpoint_view(&self, name: &str) -> Result<u64> {
        let (view, one) = self.use_view(name)?;
        one.finish(
            Self::require_durable(&view, "checkpoints").and_then(|()| self.checkpoint_one(&view)),
        )
    }

    fn checkpoint_one(&self, view: &Arc<MaterializedView>) -> Result<u64> {
        let pass = self.view_checkpoints.lock_pass();
        self.view_checkpoints
            .checkpoint_views(&pass, std::slice::from_ref(view))?;
        if !self.views.is_registered(view) {
            return Err(Error::SqlPlan(format!(
                "materialized view '{}' not found",
                view.name()
            )));
        }
        view.store()
            .and_then(|store| store.durable_ts())
            .ok_or(Error::Cancelled)
    }

    /// The commit covered by the saved state of view `name`, or `None` before its first
    /// checkpoint. [`Self::view_applied_commit_ts`] is the commit its live state covers.
    pub fn view_checkpoint_commit_ts(&self, name: &str) -> Result<Option<u64>> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        Ok(view.store().and_then(|store| store.durable_ts()))
    }
}
