//! Applies the commits of the source after the initial copy.
//!
//! Every source commit becomes one local commit, which also stores its timestamp as the position
//! of the subscription. The source gets an acknowledgement only for a position that is durable, so
//! after a crash it may send a commit again. A commit up to the position is skipped.
//!
//! These commits do not wait for a WAL sync, also with `sync_on_commit`. The WAL is synced before
//! every acknowledgement, after a failure and when the source is detached. A power loss undoes
//! only commits after the last sync, together with their positions, and the source sends them
//! again. Everything else that relies on a commit calls `WalManager::sync_commits` first.
//!
//! A change of the schema is a commit of its own on the source and is stored together with its
//! position here, see `ddl.rs`. Failures that pass by themselves are tried again, see `retry.rs`.
//!
//! No database is locked and no transaction is open while the source is called, except for the
//! source of this subscription itself. Two databases in one process can follow each other.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, TryLockError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema};

use super::apply::{ApplyContext, TargetInput, TargetRows, apply};
use super::frame::{CommitPart, FrameEntry};
use super::positions::{Position, PositionValue, SUBSCRIPTION_PREFIX};
use super::retry::{Retry, is_temporary};
use super::source::{ReplicationSource, SourceEvent};
use super::subscription::{RelationId, SubscriptionEntry, SubscriptionState};
use super::{IngestCounts, IngestTarget};
use crate::cdc::CdcDdlEvent;
use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::ExecBatch;
use crate::types::{DatabaseId, SubscriptionId, TableId};

/// Longest single wait for the source. Stopping, dropping the subscription and closing the
/// database take effect after at most this time.
const MAX_WAIT: Duration = Duration::from_millis(100);
/// Pause after a source reported too early that there is nothing.
const EARLY_PAUSE: Duration = Duration::from_millis(10);
/// Shortest time between two acknowledgements while there are changes. Each is synced to disk on
/// both sides.
const ACK_INTERVAL: Duration = Duration::from_secs(1);
/// The same if nothing in the scope changed. Storing such a position is a commit too. Two
/// databases that follow each other would send each other these commits forever, so there must not
/// be many.
const PROGRESS_ACK_INTERVAL: Duration = Duration::from_secs(5);
/// How long one step of a worker takes if nothing happens.
const WORKER_STEP: Duration = Duration::from_secs(1);

type Source = Box<dyn ReplicationSource>;

fn invalid(what: impl Into<String>) -> Error {
    Error::SubscriptionInvalid(what.into())
}

/// Status values are replaced one by one and stay valid after a panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// The name under which the position of a subscription is stored.
pub(super) fn position_name(id: SubscriptionId) -> String {
    format!("{SUBSCRIPTION_PREFIX}subscription/{}", id.0)
}

/// The source of a subscription, `None` once it was dropped. Locked while anything uses it.
#[derive(Default)]
pub(super) struct Attachment {
    source: Mutex<Option<Source>>,
    /// Callers of [`Self::lock_next`] that do not have the lock yet.
    waiting: AtomicUsize,
}

impl Attachment {
    pub(super) fn lock(&self) -> MutexGuard<'_, Option<Source>> {
        lock(&self.source)
    }

    /// `None` if something uses the source.
    pub(super) fn try_lock(&self) -> Option<MutexGuard<'_, Option<Source>>> {
        match self.source.try_lock() {
            Ok(source) => Some(source),
            Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }

    /// Lock as soon as the event in progress is done. A follower takes the lock again and again,
    /// and a mutex does not promise that anybody else ever gets it.
    pub(super) fn lock_next(&self) -> MutexGuard<'_, Option<Source>> {
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let source = self.lock();
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        source
    }

    /// Lock after everybody in [`Self::lock_next`].
    fn lock_last(&self) -> MutexGuard<'_, Option<Source>> {
        while self.waiting.load(Ordering::SeqCst) > 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.lock()
    }
}

/// What this process knows about the subscriptions of a database.
#[derive(Default)]
pub(crate) struct Attachments(Mutex<HashMap<SubscriptionId, Known>>);

#[derive(Default)]
struct Known {
    attachment: Weak<Attachment>,
    progress: Arc<Progress>,
}

impl Attachments {
    /// The attachment of a subscription and whether this call created it.
    pub(super) fn get(&self, id: SubscriptionId) -> (Arc<Attachment>, bool) {
        let mut map = lock(&self.0);
        let known = map.entry(id).or_default();
        if let Some(attachment) = known.attachment.upgrade() {
            return (attachment, false);
        }
        let attachment = Arc::<Attachment>::default();
        known.attachment = Arc::downgrade(&attachment);
        (attachment, true)
    }

    fn is_attached(&self, id: SubscriptionId) -> bool {
        // Without a temporary reference, which would make `get` report an attachment.
        let map = lock(&self.0);
        map.get(&id)
            .is_some_and(|known| known.attachment.strong_count() > 0)
    }

    pub(super) fn progress(&self, id: SubscriptionId) -> Arc<Progress> {
        Arc::clone(&lock(&self.0).entry(id).or_default().progress)
    }

    /// Forget a subscription that was dropped, and wake everybody who waits for it.
    pub(super) fn forget(&self, id: SubscriptionId) {
        if let Some(known) = lock(&self.0).remove(&id) {
            known.progress.change(|state| state.dropped = true);
        }
    }
}

/// How far a subscription is, since the database was opened.
#[derive(Default)]
pub(super) struct Progress {
    state: Mutex<ProgressState>,
    changed: Condvar,
}

/// What a failure means for a subscription.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Trouble {
    #[default]
    None,
    Retrying,
    Halted,
}

#[derive(Debug, Clone, Default)]
struct ProgressState {
    /// Whether `position` includes what was stored before the database was opened.
    loaded: bool,
    /// Everything in the scope up to this source commit is applied. May be ahead of the stored
    /// position if nothing changed since.
    position: u64,
    source_commit_ts: u64,
    applied_commits: u64,
    applied_rows: u64,
    last_applied: Option<SystemTime>,
    trouble: Trouble,
    failed_commit_ts: Option<u64>,
    last_error: Option<String>,
    dropped: bool,
}

impl ProgressState {
    fn reach(&mut self, position: u64) {
        self.position = self.position.max(position);
        self.source_commit_ts = self.source_commit_ts.max(self.position);
    }

    fn resolve_error(&mut self) {
        self.trouble = Trouble::None;
        self.failed_commit_ts = None;
        self.last_error = None;
    }
}

impl Progress {
    fn change(&self, change: impl FnOnce(&mut ProgressState)) {
        change(&mut lock(&self.state));
        self.changed.notify_all();
    }

    /// Show that the subscription cannot continue, and at which source commit if that is known.
    pub(super) fn halt(&self, commit_ts: Option<u64>, error: &Error) {
        self.fail(Trouble::Halted, commit_ts, error);
    }

    fn fail(&self, trouble: Trouble, commit_ts: Option<u64>, error: &Error) {
        self.change(|state| {
            state.trouble = trouble;
            state.failed_commit_ts = commit_ts;
            state.last_error = Some(error.to_string());
        });
    }
}

/// What a subscription is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionActivity {
    /// The initial copy is not complete.
    Bootstrapping,
    /// No source is attached.
    Detached,
    /// A source is attached and nothing failed.
    Running,
    /// The last attempt failed for a reason that passes by itself, for example because the source
    /// cannot be reached or a transaction is in the way. It is repeated after 10 ms, and after up
    /// to 5 seconds if it keeps failing.
    Retrying,
    /// The last step or attachment failed. Remove the cause, then attach the source or call
    /// [`Subscription::step`] again.
    Halted,
    /// Partly dropped. Drop it again to finish.
    Dropping,
}

/// One subscription in [`Database::list_subscriptions`]. The counters and errors start again when
/// the database is opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionStatus {
    pub name: String,
    pub activity: SubscriptionActivity,
    pub source_id: DatabaseId,
    /// The copies contain everything up to this commit of the source. `0` before the initial copy
    /// is complete.
    pub position: u64,
    /// The latest commit of the source known here. While a source is attached, it is updated about
    /// once per second. Not less than `position`.
    pub source_commit_ts: u64,
    pub applied_commits: u64,
    /// Rows inserted, updated and deleted by these commits.
    pub applied_rows: u64,
    pub last_applied: Option<SystemTime>,
    /// The source commit that could not be applied yet, if `last_error` is about one.
    pub failed_commit_ts: Option<u64>,
    /// Why the subscription is halted or has to try again, or that the last applied commit is
    /// missing in the CDC log of this database.
    pub last_error: Option<String>,
}

/// What [`Subscription::step`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    /// No complete commit arrived in time.
    Idle,
    /// A commit of the source was applied with the local commit `commit_ts`.
    Applied {
        source_commit_ts: u64,
        commit_ts: u64,
    },
    /// The schema of the copies was changed as by this commit of the source. It has no rows.
    SchemaChanged { source_commit_ts: u64 },
    /// The source sent a commit again that had been applied before.
    Skipped { source_commit_ts: u64 },
    /// Nothing in the scope changed up to this commit of the source.
    Progress { source_commit_ts: u64 },
    /// The last attempt failed for a reason that passes by itself, and the next one was not due in
    /// time. [`SubscriptionStatus::last_error`] has the reason.
    Retrying,
}

/// A subscription with its source. Only one can exist per subscription.
///
/// The copies change only during [`Self::step`]. [`Self::spawn`] calls it on a thread.
pub struct Subscription {
    db: Arc<Database>,
    follower: Follower,
}

impl Subscription {
    pub(super) fn new(db: Arc<Database>, follower: Follower) -> Self {
        Self { db, follower }
    }

    pub fn name(&self) -> &str {
        &self.follower.name
    }

    /// The stored state, `None` if the subscription was dropped.
    pub fn entry(&self) -> Option<SubscriptionEntry> {
        self.db.subscription_by_id(self.follower.id)
    }

    /// Apply the next commit of the source in one transaction, or wait up to `timeout` for one.
    ///
    /// Failures that pass by themselves are tried again within `timeout`. After that, the result
    /// is [`StepOutcome::Retrying`], and the next call continues. These are I/O errors of the
    /// source, too little memory, and transactions that are in the way.
    ///
    /// After an error, nothing of the commit is applied and its position is kept. Calling `step`
    /// again asks the source for the same commit again. Fails with
    /// [`Error::SubscriptionNotFound`] once the subscription was dropped.
    ///
    /// `CREATE TABLE`, `ADD COLUMN`, `RENAME` and `DROP TABLE` on the source are repeated here.
    /// Dropping a table has to wait for a moment without any transaction in this database, so
    /// **a long query here delays all later commits**. A view that reads a copy keeps it from being
    /// dropped or renamed, which is an error.
    pub fn step(&mut self, timeout: Duration) -> Result<StepOutcome> {
        self.follower
            .step(timeout, &AtomicBool::new(false))?
            .ok_or_else(|| Error::SubscriptionNotFound(self.follower.name.clone()))
    }

    /// Follow the source on a thread until the worker is stopped or dropped, a step fails for good,
    /// the subscription is dropped or the database is closed.
    ///
    /// The thread uses the database only while it applies a commit, so it does not keep the
    /// database open. To open the same directory again right after closing it, stop the worker
    /// first. A [`super::DatabaseSource`] keeps the source open until the worker has ended.
    pub fn spawn(self) -> Result<SubscriptionWorker> {
        let Self { db, mut follower } = self;
        let name = follower.name.clone();
        let stop = Arc::<AtomicBool>::default();
        let stopped = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("fdb-subscription".into())
            .spawn(move || {
                while !stopped.load(Ordering::Acquire) {
                    if follower.step(WORKER_STEP, &stopped)?.is_none() {
                        return Ok(());
                    }
                }
                follower.finish();
                Ok(())
            })?;
        drop(db);
        Ok(SubscriptionWorker {
            name,
            stop,
            thread: Some(thread),
        })
    }
}

/// A thread that follows a source, see [`Subscription::spawn`]. Dropping it stops the thread.
#[must_use = "the thread stops when the worker is dropped"]
pub struct SubscriptionWorker {
    name: String,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<Result<()>>>,
}

impl SubscriptionWorker {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether the thread has ended by itself. [`Self::stop`] returns the reason.
    pub fn is_finished(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// End the thread after the event in progress and detach the source. Returns the error if a
    /// step failed.
    pub fn stop(mut self) -> Result<()> {
        self.join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    fn join(&mut self) -> std::thread::Result<Result<()>> {
        self.stop.store(true, Ordering::Release);
        self.thread.take().map_or(Ok(Ok(())), JoinHandle::join)
    }
}

impl Drop for SubscriptionWorker {
    fn drop(&mut self) {
        let _ = self.join();
    }
}

/// The parts of a source commit received so far.
struct Commit {
    commit_ts: u64,
    parts: u32,
    entries: Vec<FrameEntry>,
}

/// Follows one source. Does not keep the database open.
pub(super) struct Follower {
    db: Weak<Database>,
    id: SubscriptionId,
    name: String,
    attachment: Arc<Attachment>,
    position: Arc<Position>,
    progress: Arc<Progress>,
    /// Whether the slot was resumed and no error happened since.
    connected: bool,
    incomplete: Option<Commit>,
    /// The stored position.
    stored: u64,
    /// The last commit the source delivered or that it knows to be acknowledged.
    delivered: u64,
    /// `delivered` was not acknowledged yet. True if commits were applied since the last
    /// acknowledgement, false if nothing in the scope changed.
    unacknowledged: Option<bool>,
    last_ack: Instant,
    /// Set after a temporary failure until something succeeds.
    retry: Option<Retry>,
    /// Whether the last call of the source failed, see [`Self::ask`].
    source_failed: bool,
}

impl Follower {
    pub(super) fn new(
        db: &Arc<Database>,
        id: SubscriptionId,
        name: &str,
        attachment: Arc<Attachment>,
        position: Arc<Position>,
    ) -> Self {
        Self {
            db: Arc::downgrade(db),
            id,
            name: name.into(),
            attachment,
            position,
            progress: db.attachments().progress(id),
            connected: false,
            incomplete: None,
            stored: 0,
            delivered: 0,
            unacknowledged: None,
            last_ack: Instant::now(),
            retry: None,
            source_failed: false,
        }
    }

    /// Remember whether an answer of the source is an error, which decides what happens next.
    fn ask<T>(&mut self, answer: Result<T>) -> Result<T> {
        self.source_failed = answer.is_err();
        answer
    }

    fn dropped(&self) -> Error {
        Error::SubscriptionNotFound(self.name.clone())
    }

    /// Check that both sides still fit together, complete the initial copy on the source if that is
    /// open, and continue its slot.
    pub(super) fn connect(
        &mut self,
        db: &Database,
        source: &mut dyn ReplicationSource,
    ) -> Result<()> {
        let entry = db
            .subscription_by_id(self.id)
            .ok_or_else(|| self.dropped())?;
        db.check_no_incomplete_drop()?;
        let latest = db.check_same_source(&entry, self.ask(source.identity())?)?;
        let stored = self.position.get()?.ok_or_else(|| self.dropped())?;
        let position = stored.number.max(entry.ddl_applied_ts);
        let slot = &entry.slot_name;
        let state = self
            .ask(source.slot_state(slot))?
            .ok_or_else(|| Error::CdcSlotNotFound(slot.clone()))?;
        if state.generation != entry.slot_generation {
            return Err(Error::CdcStaleGeneration(slot.clone()));
        }
        if state.acked_commit_ts > position {
            return Err(invalid(format!(
                "the copy has lost commits: it is at source commit {position}, but {} was \
                 acknowledged",
                state.acked_commit_ts
            )));
        }
        if position > latest {
            return Err(invalid(format!(
                "the source has lost commits: it is at commit {latest}, the copy at {position}"
            )));
        }
        if state.bootstrap_pending {
            // If storing the state failed halfway, it may not be durable yet.
            db.sync_wal()?;
            self.ask(source.complete_snapshot(slot, entry.slot_generation))?;
        }
        self.ask(source.resume(slot, entry.slot_generation))?;

        self.connected = true;
        self.incomplete = None;
        self.stored = position;
        self.delivered = state.acked_commit_ts;
        // The time of the last acknowledgement stays. If a commit fails again and again, those
        // before it are acknowledged at some point nevertheless.
        self.unacknowledged = None;
        let retrying = self.retry.is_some();
        self.progress.change(|state| {
            state.loaded = true;
            state.reach(position);
            state.source_commit_ts = state.source_commit_ts.max(latest);
            // Whether the next attempt succeeds is still open.
            if !retrying {
                state.resolve_error();
            }
        });
        Ok(())
    }

    /// See [`Subscription::step`]. Returns `None` if the subscription was dropped or the database
    /// closed, and returns early if `stop` is set.
    fn step(&mut self, timeout: Duration, stop: &AtomicBool) -> Result<Option<StepOutcome>> {
        let deadline = Instant::now().checked_add(timeout);
        loop {
            if let Some(ended) = self.wait_to_retry(deadline, stop) {
                return Ok(ended);
            }
            self.source_failed = false;
            let error = match self.try_step(deadline, stop) {
                Ok(outcome) => return Ok(outcome),
                Err(error) => error,
            };
            // It can take long until the next acknowledgement.
            self.sync_applied();
            let failed = self.incomplete.take().map(|commit| commit.commit_ts);
            self.connected = false;
            if !is_temporary(&error, self.source_failed) {
                self.retry = None;
                self.progress.halt(failed, &error);
                return Err(error);
            }
            self.retry = Some(Retry::after(self.retry, failed));
            self.progress.fail(Trouble::Retrying, failed, &error);
        }
    }

    /// Wait until the next attempt is due, without holding anything. Returns the result of the step
    /// if that ends before.
    fn wait_to_retry(
        &self,
        deadline: Option<Instant>,
        stop: &AtomicBool,
    ) -> Option<Option<StepOutcome>> {
        let due = self.retry?.at;
        loop {
            if self.db.strong_count() == 0 || self.attachment.lock_last().is_none() {
                return Some(None);
            }
            let now = Instant::now();
            if now >= due {
                return None;
            }
            let end = deadline.map_or(due, |deadline| deadline.min(due));
            if now >= end || stop.load(Ordering::Acquire) {
                return Some(Some(StepOutcome::Retrying));
            }
            std::thread::sleep((end - now).min(MAX_WAIT));
        }
    }

    /// The failure is over once the source answered and there is no commit left that failed.
    fn settle(&mut self) {
        let delivered = self.delivered;
        let over = |retry: &mut Retry| retry.commit_ts.is_none_or(|ts| ts <= delivered);
        if self.retry.take_if(over).is_some() {
            self.progress.change(ProgressState::resolve_error);
        }
    }

    fn try_step(
        &mut self,
        deadline: Option<Instant>,
        stop: &AtomicBool,
    ) -> Result<Option<StepOutcome>> {
        let attachment = Arc::clone(&self.attachment);
        loop {
            // Not held between two events, so that the subscription can be dropped there.
            let mut source = attachment.lock_last();
            let Some(source) = source.as_mut() else {
                return Ok(None);
            };
            if !self.connected || self.ack_is_due() {
                let Some(db) = self.db.upgrade() else {
                    return Ok(None);
                };
                if self.connected {
                    self.acknowledge(&db, source.as_mut())?;
                } else {
                    self.connect(&db, source.as_mut())?;
                }
            }
            let asked = Instant::now();
            let left = deadline.map_or(MAX_WAIT, |end| end.saturating_duration_since(asked));
            let wait = left.min(MAX_WAIT);
            // The database can be closed during this call.
            let event = self.ask(source.next(wait))?;
            let Some(db) = self.db.upgrade() else {
                return Ok(None);
            };
            match event {
                Some(event) => {
                    if let Some(outcome) = self.handle(&db, source.as_mut(), event)? {
                        return Ok(Some(outcome));
                    }
                }
                None if left <= wait => {
                    if self.unacknowledged == Some(true) {
                        self.acknowledge(&db, source.as_mut())?;
                    }
                    self.settle();
                    return Ok(Some(StepOutcome::Idle));
                }
                None => {
                    drop(db);
                    let early = wait.saturating_sub(asked.elapsed());
                    std::thread::sleep(early.min(EARLY_PAUSE));
                }
            }
            if stop.load(Ordering::Acquire) {
                return Ok(Some(StepOutcome::Idle));
            }
        }
    }

    /// Acknowledge what was applied, so that the source does not send it to the next attachment
    /// again. If this fails, those commits are skipped then.
    fn finish(&mut self) {
        let attachment = Arc::clone(&self.attachment);
        let mut source = attachment.lock_last();
        if self.connected
            && self.unacknowledged == Some(true)
            && let Some(source) = source.as_mut()
            && let Some(db) = self.db.upgrade()
        {
            let _ = self.acknowledge(&db, source.as_mut());
        }
    }

    /// Make what was applied durable if there may be no acknowledgement soon. If this fails, the
    /// next acknowledgement fails too and reports it.
    fn sync_applied(&self) {
        if let Some(db) = self.db.upgrade() {
            let _ = db.sync_commits();
        }
    }

    /// The source accepts only the last commit it delivered, so not within a commit.
    fn ack_is_due(&self) -> bool {
        self.incomplete.is_none()
            && self.unacknowledged.is_some_and(|applied| {
                let interval = if applied {
                    ACK_INTERVAL
                } else {
                    PROGRESS_ACK_INTERVAL
                };
                self.last_ack.elapsed() >= interval
            })
    }

    /// Tell the source that everything it delivered is durable here.
    fn acknowledge(
        &mut self,
        db: &Arc<Database>,
        source: &mut dyn ReplicationSource,
    ) -> Result<()> {
        if self.incomplete.is_some() {
            return Ok(());
        }
        let through = self.delivered;
        if through > self.stored {
            // Otherwise the source would seem to be ahead after a restart.
            self.advance(db, through, |_| Ok(()))?;
        }
        // Commits may not be synced, and a schema change that reported an error may only be in
        // memory.
        db.sync_wal()?;
        self.ask(source.ack(through))?;
        self.unacknowledged = None;
        self.last_ack = Instant::now();
        let latest = self.ask(source.identity())?.latest_commit_ts;
        self.progress
            .change(|state| state.source_commit_ts = state.source_commit_ts.max(latest));
        Ok(())
    }

    /// Commit the changes of `write` together with the new position. Returns the local commit and
    /// what is wrong with its CDC frame, if anything.
    fn advance(
        &mut self,
        db: &Arc<Database>,
        position: u64,
        mut write: impl FnMut(&mut OwnedTransaction) -> Result<()>,
    ) -> Result<(u64, Option<String>)> {
        let name = position_name(self.id);
        let apply = |txn: &mut OwnedTransaction, stored: Option<PositionValue>| {
            if stored.is_none() {
                return Ok(None);
            }
            write(txn)?;
            Ok(Some(position))
        };
        let committed = match self.position.advance(&name, db, apply) {
            Ok(Some(commit_ts)) => (commit_ts, None),
            Ok(None) => return Err(self.dropped()),
            Err(error @ Error::CommittedWithDegradedCdc { commit_ts, .. }) => {
                (commit_ts, Some(error.to_string()))
            }
            Err(error) => return Err(error),
        };
        self.stored = position;
        Ok(committed)
    }

    /// Returns `None` after a part of a commit that is not the last one.
    fn handle(
        &mut self,
        db: &Arc<Database>,
        source: &mut dyn ReplicationSource,
        event: SourceEvent,
    ) -> Result<Option<StepOutcome>> {
        match event {
            SourceEvent::CommitPart(part) => {
                let commit = self.collect(part)?;
                commit
                    .map(|commit_ts| self.finish_commit(db, source, commit_ts))
                    .transpose()
            }
            SourceEvent::Progress { through_commit_ts } => {
                if self.incomplete.is_some() || through_commit_ts < self.delivered {
                    return Err(invalid("the source sent its changes out of order"));
                }
                self.delivered = through_commit_ts;
                self.unacknowledged.get_or_insert(false);
                self.progress.change(|state| state.reach(through_commit_ts));
                self.settle();
                Ok(Some(StepOutcome::Progress {
                    source_commit_ts: through_commit_ts,
                }))
            }
        }
    }

    /// Keep a part of a commit. Returns the timestamp of the commit if it was the last part.
    fn collect(&mut self, part: CommitPart) -> Result<Option<u64>> {
        let commit = self.incomplete.get_or_insert(Commit {
            commit_ts: part.commit_ts,
            parts: 0,
            entries: Vec::new(),
        });
        if part.commit_ts != commit.commit_ts
            || part.part != commit.parts
            || part.commit_ts <= self.delivered
        {
            return Err(invalid("the source sent its changes out of order"));
        }
        commit.parts += 1;
        // The rows of a commit that is skipped need not fit in memory.
        if part.commit_ts > self.stored {
            commit.entries.extend(part.entries);
        }
        Ok(part.last.then_some(part.commit_ts))
    }

    /// Apply the complete commit in `self.incomplete`, which stays there if that fails.
    fn finish_commit(
        &mut self,
        db: &Arc<Database>,
        source: &mut dyn ReplicationSource,
        commit_ts: u64,
    ) -> Result<StepOutcome> {
        let outcome = if commit_ts <= self.stored {
            StepOutcome::Skipped {
                source_commit_ts: commit_ts,
            }
        } else {
            let entry = db
                .subscription_by_id(self.id)
                .ok_or_else(|| self.dropped())?;
            let commit = self.incomplete.as_mut().expect("complete commit");
            let mut entries = std::mem::take(&mut commit.entries);
            let mut counts = IngestCounts::default();
            let (outcome, degraded) = if let Some(event) = take_ddl(&mut entries)? {
                let degraded = self.change_schema(db, source, &entry, event, commit_ts)?;
                let outcome = StepOutcome::SchemaChanged {
                    source_commit_ts: commit_ts,
                };
                (outcome, degraded)
            } else {
                let changes = changes_by_table(&entry, entries)?;
                let id = self.id;
                let (local, degraded) = self.advance(db, commit_ts, |txn| {
                    txn.act_as(id);
                    counts = write_changes(txn, &changes)?;
                    Ok(())
                })?;
                let outcome = StepOutcome::Applied {
                    source_commit_ts: commit_ts,
                    commit_ts: local,
                };
                (outcome, degraded)
            };
            // If an attempt failed before, it was this commit or not about one.
            self.retry = None;
            self.progress.change(|state| {
                state.reach(commit_ts);
                state.applied_commits += 1;
                state.applied_rows += counts.inserted + counts.updated + counts.deleted;
                state.last_applied = Some(SystemTime::now());
                state.resolve_error();
                state.last_error = degraded;
            });
            outcome
        };
        self.incomplete = None;
        self.delivered = commit_ts;
        self.unacknowledged = Some(true);
        Ok(outcome)
    }

    /// Repeat a change of the schema. Returns what is wrong with its CDC frame here, if anything.
    fn change_schema(
        &mut self,
        db: &Database,
        source: &mut dyn ReplicationSource,
        entry: &SubscriptionEntry,
        event: CdcDdlEvent,
        commit_ts: u64,
    ) -> Result<Option<String>> {
        if let CdcDdlEvent::CreateTable { .. } = event {
            // The source may have begun to follow this database, also through others. Then every
            // new table would come back as another one, without end.
            db.check_same_source(entry, self.ask(source.identity())?)?;
        }
        let degraded = match db.apply_ddl(entry, event, commit_ts) {
            Ok(()) => None,
            Err(error @ Error::CommittedWithDegradedCdc { .. }) => Some(error.to_string()),
            Err(error) => return Err(error),
        };
        self.stored = commit_ts;
        Ok(degraded)
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.sync_applied();
        }
    }
}

/// The schema change of a source commit, which then has nothing else.
fn take_ddl(entries: &mut Vec<FrameEntry>) -> Result<Option<CdcDdlEvent>> {
    if !entries.iter().any(|e| matches!(e, FrameEntry::Ddl(_))) {
        return Ok(None);
    }
    match (entries.pop(), entries.is_empty()) {
        (Some(FrameEntry::Ddl(event)), true) => Ok(Some(event)),
        _ => Err(invalid(
            "the source sent a change of the schema together with others",
        )),
    }
}

/// The rows of a source commit for each local table. Fails if the copies do not have the schema the
/// rows were written with.
fn changes_by_table(
    subscription: &SubscriptionEntry,
    entries: Vec<FrameEntry>,
) -> Result<BTreeMap<TableId, Vec<ExecBatch>>> {
    let mut changes = BTreeMap::<_, Vec<_>>::new();
    for entry in entries {
        let (source, version, delta) = match entry {
            FrameEntry::Table {
                table_id,
                schema_version,
                delta,
            } => (RelationId::Table(table_id), Some(schema_version), delta),
            FrameEntry::View { view_id, delta } => (RelationId::View(view_id), None, delta),
            FrameEntry::Ddl(event) => {
                return Err(invalid(format!(
                    "the source sent an unexpected change of the schema of table ID {}",
                    event.table_id().0
                )));
            }
        };
        let relation = subscription.relations.iter().find(|r| r.source == source);
        let relation = relation.ok_or_else(|| {
            invalid(format!(
                "the source sent rows of {source:?}, which is not copied"
            ))
        })?;
        if version.is_some_and(|version| version != relation.source_version) {
            return Err(invalid(format!(
                "the source sent rows of {source:?} with another schema version than the copy has"
            )));
        }
        changes.entry(relation.local_table).or_default().push(delta);
    }
    Ok(changes)
}

fn write_changes(
    txn: &mut OwnedTransaction,
    changes: &BTreeMap<TableId, Vec<ExecBatch>>,
) -> Result<IngestCounts> {
    // Resolved within the transaction, which keeps local indexes from being created or dropped.
    let targets = changes
        .iter()
        .map(|(&table_id, batches)| {
            let target = txn.db().table_target(table_id)?;
            let batches = batches
                .iter()
                .map(|rows| with_columns_of(&target, rows))
                .collect::<Result<Vec<_>>>()?;
            Ok((target, batches))
        })
        .collect::<Result<Vec<_>>>()?;
    let delta: Vec<_> = targets
        .iter()
        .map(|(target, batches)| TargetRows {
            target,
            input: TargetInput::Batches(batches),
        })
        .collect();
    let context = ApplyContext::host(txn.db());
    txn.write_statement(|txn| apply(txn, &delta, context))
}

/// `rows` with the column names of `target`. Rows from frames do not have the real ones.
fn with_columns_of(target: &IngestTarget, rows: &ExecBatch) -> Result<ExecBatch> {
    let sent = rows.batch.schema();
    let columns = target.schema().fields();
    if sent.fields().len() != columns.len() {
        return Err(invalid(format!(
            "the source sent rows with {} columns for '{}', which has {}",
            sent.fields().len(),
            target.relation(),
            columns.len()
        )));
    }
    let fields: Vec<Field> = sent
        .fields()
        .iter()
        .zip(columns)
        .map(|(sent, column)| sent.as_ref().clone().with_name(column.name()))
        .collect();
    let mut renamed = rows.clone();
    renamed.batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        rows.batch.columns().to_vec(),
        &RecordBatchOptions::new().with_row_count(Some(rows.num_rows())),
    )?;
    Ok(renamed)
}

impl Database {
    /// All subscriptions, ordered by name. In SQL: `SHOW SUBSCRIPTIONS`.
    pub fn list_subscriptions(&self) -> Result<Vec<SubscriptionStatus>> {
        let mut all = self
            .subscriptions()
            .into_iter()
            .filter_map(|entry| Some((self.loaded_progress(&entry).transpose()?, entry)))
            .map(|(progress, entry)| {
                let attached = self.attachments().is_attached(entry.id);
                let progress = lock(&progress?.state).clone();
                let activity = match entry.state {
                    SubscriptionState::Dropping => SubscriptionActivity::Dropping,
                    SubscriptionState::Bootstrapping => SubscriptionActivity::Bootstrapping,
                    SubscriptionState::Active if progress.trouble == Trouble::Halted => {
                        SubscriptionActivity::Halted
                    }
                    SubscriptionState::Active
                        if attached && progress.trouble == Trouble::Retrying =>
                    {
                        SubscriptionActivity::Retrying
                    }
                    SubscriptionState::Active if attached => SubscriptionActivity::Running,
                    SubscriptionState::Active => SubscriptionActivity::Detached,
                };
                Ok(SubscriptionStatus {
                    name: entry.name,
                    activity,
                    source_id: entry.source_id,
                    position: progress.position,
                    source_commit_ts: progress.source_commit_ts,
                    applied_commits: progress.applied_commits,
                    applied_rows: progress.applied_rows,
                    last_applied: progress.last_applied,
                    failed_commit_ts: progress.failed_commit_ts,
                    last_error: progress.last_error,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        all.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(all)
    }

    /// Wait until the copies of a subscription contain source commit `commit_ts` and everything
    /// before it. A transaction that begins afterwards sees it. A power loss within about the next
    /// second can undo it until the source has sent it again.
    ///
    /// Returns `false` after `timeout`. Fails if the subscription is halted, does not exist or is
    /// dropped meanwhile. While no source is attached or an attempt is repeated, it keeps waiting.
    pub fn wait_for_source_commit(
        &self,
        name: &str,
        commit_ts: u64,
        timeout: Option<Duration>,
    ) -> Result<bool> {
        let not_found = || Error::SubscriptionNotFound(name.into());
        let entry = self.subscription(name).ok_or_else(not_found)?;
        let progress = self.loaded_progress(&entry)?.ok_or_else(not_found)?;
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        let mut state = lock(&progress.state);
        loop {
            if state.dropped {
                return Err(not_found());
            }
            if state.position >= commit_ts {
                return Ok(true);
            }
            if state.trouble == Trouble::Halted {
                let error = state.last_error.as_deref().unwrap_or("unknown error");
                return Err(invalid(format!("'{name}' is halted: {error}")));
            }
            state = match deadline {
                None => progress
                    .changed
                    .wait(state)
                    .unwrap_or_else(|e| e.into_inner()),
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Ok(false);
                    }
                    let waited = progress.changed.wait_timeout(state, left);
                    waited.unwrap_or_else(|e| e.into_inner()).0
                }
            };
        }
    }

    /// The progress of a subscription, including what earlier processes stored. `None` if it was
    /// dropped meanwhile.
    fn loaded_progress(&self, entry: &SubscriptionEntry) -> Result<Option<Arc<Progress>>> {
        let progress = self.attachments().progress(entry.id);
        if self.subscription_by_id(entry.id).is_none() {
            // Nobody would ever report the drop to a new progress.
            self.attachments().forget(entry.id);
            return Ok(None);
        }
        let loaded = lock(&progress.state).loaded;
        if !loaded {
            let stored = self.position_value(&position_name(entry.id))?;
            progress.change(|state| {
                state.loaded = true;
                state.reach(stored.map_or(0, |value| value.number));
            });
        }
        if !entry.is_loading() {
            progress.change(|state| state.reach(entry.ddl_applied_ts));
        }
        Ok(Some(progress))
    }

    /// Remove the stored positions of subscriptions that no longer exist.
    pub(super) fn drop_unused_positions(&self) -> Result<()> {
        let names = self.list_positions(|name| name.starts_with(SUBSCRIPTION_PREFIX))?;
        // Every position is younger than its subscription, so this list cannot miss one.
        let used: Vec<_> = self
            .subscriptions()
            .iter()
            .map(|entry| position_name(entry.id))
            .collect();
        for (name, _) in names {
            if !used.contains(&name) {
                self.drop_position(&name)?;
            }
        }
        Ok(())
    }
}
