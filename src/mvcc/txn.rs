//! Append-only in-page MVCC Transaction Manager, Snapshot Isolation visibility checks,
//! and Arrow `BooleanArray` visibility mask builder.

use std::cell::OnceCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};

use arrow_array::BooleanArray;
use arrow_buffer::{BooleanBuffer, Buffer};

use super::outcomes::{self, Outcomes};
use crate::error::{Error, Result};
use crate::page::pax_leaf::{PaxLeafRef, bitmap_get, bitmap_set};
use crate::types::{Lsn, TableId, TxnId};
use crate::wal::manager::WalManager;
use crate::wal::record::WalRecord;
use crate::wal::recovery::RecoveredTxnStatus;

pub use super::outcomes::TxnStatus;

/// Classification of a candidate PAX slot `(xmin, xmax)` during MVCC unique-constraint checking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UniqueSlotState {
    /// Slot is aborted or already visibly deleted; cannot cause a unique violation.
    Ignored,
    /// Slot is visibly live in the caller's snapshot (`UniqueViolation` / `ON CONFLICT` target).
    Visible,
    /// Slot is owned by another active txn or committed after `snap.read_ts` (`WriteConflict`).
    Concurrent(TxnId),
}

/// Snapshot Isolation view taken at `begin()` (or a historical timestamp for time-travel queries).
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub own_txn_id: TxnId,
    pub read_ts: u64,
    /// Strict upper bound on `page.max_commit_ts` for which an all-hinted, delete-free leaf is
    /// guaranteed 100% visible under this snapshot even when `active_txns` is non-empty.
    pub all_visible_ts: u64,
    pub active_txns: HashSet<TxnId>,
}

/// Vectorized visibility output for a single PAX leaf page.
#[derive(Debug, Clone)]
pub struct VisibilityMask {
    /// Compact selection vector of visible slot indices (`0..slot_capacity`).
    pub selection: Vec<u16>,
    /// Apache Arrow `BooleanArray` mask (`len == slot_capacity`) for `arrow_select::filter`.
    pub arrow_mask: BooleanArray,
    /// Raw packed LSB-first `u64` visibility bitmap.
    pub bitmap: Vec<u64>,
    /// `true` iff this page took the $O(N/64)$ all-visible fast path (or was empty).
    pub used_fast_path: bool,
    /// `true` iff the slow path saw a delete-free page with at least one committed slot missing
    /// `xmin_committed_hint` (or `max_commit_ts == 0`), making it a candidate for quiet stamping.
    pub has_unhinted_committed: bool,
}

/// Computed set of `xmin_committed_hint` updates for a single PAX leaf page.
#[derive(Debug, Clone, Default)]
pub struct HintStampPlan {
    /// Bitmask words to OR into `PaxLeafMut::xmin_hint_bitmap`.
    pub hint_words: Vec<u64>,
    /// Number of newly hinted slots in `hint_words`.
    pub slots_hinted: usize,
    /// Highest `commit_ts` among newly hinted (or inspected) committed slots.
    pub max_commit_ts: u64,
    /// Highest `commit_lsn` among inspected committed slots (for the frame WAL watermark).
    pub max_commit_lsn: Lsn,
    /// Whether all occupied slots are known committed from their statuses or existing hints.
    pub all_slots_committed: bool,
    /// Exact maximum across occupied slots when the exact planner verifies all creators committed.
    /// An empty leaf has an exact maximum of zero.
    pub exact_max_commit_ts: Option<u64>,
    /// Whether applying this plan changes the page's hint bits or `max_commit_ts`.
    pub needs_update: bool,
}

/// What [`TxnManager::key_claim`] knows about a row version, or about all versions of a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyClaim {
    None,
    Held,
    /// It depends on how this transaction ends, or it has just ended.
    Undecided(TxnId),
}

/// Batch vacuum classification for a single PAX leaf page.
#[derive(Debug, Clone, Default)]
pub struct VacuumLeafPlan {
    /// Versions that no transaction sees, now or later.
    pub dead_slots: Vec<u16>,
    /// Retained slots whose nonzero `xmax` is aborted.
    pub aborted_xmax_slots: Vec<u16>,
}

struct TxnManagerState {
    next_txn_id: u64,
    next_commit_ts: u64,
    /// Highest `commit_ts` slot contiguously resolved (committed or failed) in commit order.
    publish_cursor: u64,
    /// Highest actually-committed `commit_ts` at or below `publish_cursor`.
    published_commit_ts: u64,
    /// Active transactions mapped to their snapshot `read_ts`.
    active: HashMap<TxnId, u64>,
    /// Active transactions that have written at least one row, mapped to the tables they wrote.
    /// Read-only snapshots never enter this map.
    active_writers: HashMap<TxnId, Vec<TableId>>,
    /// Timestamps that are read without a transaction.
    retained_history: BTreeMap<u64, Retained>,
    /// Transactions currently flushing `TxnCommit` to WAL, mapped to their assigned `commit_ts`.
    committing: HashMap<TxnId, u64>,
    outcomes: Outcomes,
}

struct Retained {
    scans: usize,
    /// The oldest transaction that was active when one of them began, or the next one.
    oldest_txn: TxnId,
}

impl TxnManagerState {
    fn oldest_txn(&self) -> TxnId {
        let next = TxnId(self.next_txn_id);
        self.active.keys().copied().min().unwrap_or(next)
    }

    /// Forget how transactions have ended if this is the same for everybody.
    fn settle(&mut self, vacuumed: u64) {
        let history = self.retained_history.values().map(|r| r.oldest_txn);
        let oldest_ts = (self.active.values())
            .chain(self.retained_history.keys())
            .min();
        let readers = outcomes::Readers {
            oldest_txn: history.fold(self.oldest_txn(), TxnId::min),
            oldest_ts: oldest_ts.copied().unwrap_or(self.published_commit_ts),
        };
        (self.outcomes).settle(&readers, vacuumed, TxnId(self.next_txn_id));
    }
}

/// See [`TxnManager::checkpoint_snapshot`].
pub(crate) struct CheckpointTxns {
    pub next_txn_id: TxnId,
    pub next_commit_ts: u64,
    pub settled_before: TxnId,
    pub committed: Vec<(TxnId, u64)>,
    pub aborted: Vec<TxnId>,
}

pub struct TxnManager {
    state: RwLock<TxnManagerState>,
    standalone_commit_lock: Option<Mutex<()>>,
    visibility_fast_path_hits: AtomicU64,
    visibility_slow_path_scans: AtomicU64,
}

/// Timestamps that somebody reads, sorted. Those of the transactions that begin later are missing:
/// they see every commit so far.
struct Readers(Vec<u64>);

impl Readers {
    fn new(st: &TxnManagerState) -> Self {
        let history = st.retained_history.keys();
        let mut all: Vec<_> = st.active.values().chain(history).copied().collect();
        all.sort_unstable();
        all.dedup();
        Self(all)
    }

    /// Whether one of them sees a version that was created and deleted by these commits.
    fn see(&self, created: u64, deleted: u64) -> bool {
        let first = self.0.partition_point(|&read_ts| read_ts < created);
        self.0.get(first).is_some_and(|&read_ts| read_ts < deleted)
    }
}

/// Prevents GC from reclaiming history still in use by a non-transactional scan.
pub(crate) struct HistoryRead<'a> {
    manager: &'a TxnManager,
    read_ts: u64,
}

impl Drop for HistoryRead<'_> {
    fn drop(&mut self) {
        let mut st = self.manager.state.write().unwrap();
        let retained = st.retained_history.get_mut(&self.read_ts).unwrap();
        retained.scans -= 1;
        if retained.scans == 0 {
            st.retained_history.remove(&self.read_ts);
        }
    }
}

impl TxnManager {
    pub fn new(
        next_txn_id: TxnId,
        next_commit_ts: u64,
        recovered: HashMap<TxnId, RecoveredTxnStatus>,
    ) -> Self {
        Self::with_commit_lock(
            next_txn_id,
            next_commit_ts,
            TxnId(1),
            recovered,
            Some(Mutex::new(())),
            0,
        )
    }

    /// Transactions before `settled_before` have committed if they are not in `recovered`.
    pub(crate) fn new_for_database(
        committed_head: u64,
        next_txn_id: TxnId,
        next_commit_ts: u64,
        settled_before: TxnId,
        recovered: HashMap<TxnId, RecoveredTxnStatus>,
    ) -> Self {
        let manager = Self::with_commit_lock(
            next_txn_id,
            next_commit_ts,
            settled_before,
            recovered,
            None,
            committed_head,
        );
        manager.settle(0);
        manager
    }

    fn with_commit_lock(
        next_txn_id: TxnId,
        next_commit_ts: u64,
        settled_before: TxnId,
        recovered: HashMap<TxnId, RecoveredTxnStatus>,
        standalone_commit_lock: Option<Mutex<()>>,
        committed_head: u64,
    ) -> Self {
        let commits = recovered.values().filter_map(|status| match status {
            RecoveredTxnStatus::Committed(ts) => Some(*ts),
            RecoveredTxnStatus::Aborted => None,
        });
        let published_commit_ts = commits.fold(committed_head, u64::max);
        let next_commit_ts = next_commit_ts.max(1);
        Self {
            state: RwLock::new(TxnManagerState {
                next_txn_id: next_txn_id.0.max(1),
                next_commit_ts,
                publish_cursor: next_commit_ts - 1,
                published_commit_ts,
                active: HashMap::new(),
                active_writers: HashMap::new(),
                retained_history: BTreeMap::new(),
                committing: HashMap::new(),
                outcomes: Outcomes::new(settled_before, published_commit_ts, recovered),
            }),
            standalone_commit_lock,
            visibility_fast_path_hits: AtomicU64::new(0),
            visibility_slow_path_scans: AtomicU64::new(0),
        }
    }

    /// Return `(fast_path_hits, slow_path_scans)` recorded by `build_visibility`.
    pub fn visibility_stats(&self) -> (u64, u64) {
        (
            self.visibility_fast_path_hits.load(Ordering::Relaxed),
            self.visibility_slow_path_scans.load(Ordering::Relaxed),
        )
    }

    /// Begin a new Snapshot Isolation transaction.
    pub fn begin(&self) -> Snapshot {
        let mut st = self.state.write().unwrap();
        let txn_id = TxnId(st.next_txn_id);
        st.next_txn_id += 1;
        // Anchor snapshots to the contiguously published commit prefix so in-flight group
        // commits never create visibility holes and never degrade `all_visible_ts`.
        let read_ts = st.published_commit_ts;
        let all_visible_ts = st
            .committing
            .values()
            .copied()
            .min()
            .map_or(read_ts, |min_c| read_ts.min(min_c.saturating_sub(1)));
        let active_txns: HashSet<TxnId> = st.active.keys().copied().collect();
        st.active.insert(txn_id, read_ts);
        st.outcomes.begin(txn_id);
        Snapshot {
            own_txn_id: txn_id,
            read_ts,
            all_visible_ts,
            active_txns,
        }
    }

    /// Create a read-only historical snapshot at `at_ts` (for time-travel reads, view Z-set
    /// seeding and index backfill).
    pub fn snapshot_at(&self, at_ts: u64) -> Snapshot {
        Snapshot {
            own_txn_id: TxnId::NONE,
            read_ts: at_ts,
            all_visible_ts: at_ts,
            active_txns: HashSet::new(),
        }
    }

    /// Current highest contiguously published commit timestamp (`0` if none committed yet).
    pub fn latest_commit_ts(&self) -> u64 {
        let st = self.state.read().unwrap();
        st.published_commit_ts
    }

    /// Allocate and immediately publish a monotonic system `commit_ts` (e.g., for DDL CDC events).
    ///
    /// Caller MUST hold `Database::commit_ddl_gate.write()` so no user commits are in flight.
    /// That precondition is **checked**, not merely asserted (F-021): a system `commit_ts`
    /// publishes itself immediately, so reserving one while a user commit still holds an
    /// unresolved slot would set `publish_cursor`/`published_commit_ts` out of order and make
    /// the next [`TxnManager::resolve_commit_slot`] trip its hard `assert_eq!` -- a panic raised
    /// under `Database::commit_publish_state` that poisons the commit sequencer and wedges the
    /// database permanently. The former `debug_assert!` was compiled out of release builds,
    /// where the same mistake silently corrupted the sequencer and only panicked later, in an
    /// unrelated commit.
    ///
    /// Nothing is mutated before the check, so the error leaves the manager exactly as it was.
    pub(crate) fn reserve_and_publish_system_commit_ts(&self) -> Result<u64> {
        let mut st = self.state.write().unwrap();
        Self::check_commit_slots_drained(&st)?;
        let ts = st.next_commit_ts;
        st.next_commit_ts += 1;
        st.publish_cursor = ts;
        st.published_commit_ts = ts;
        Ok(ts)
    }

    /// Verify [`TxnManager::reserve_and_publish_system_commit_ts`]'s drained-slot precondition
    /// without reserving anything.
    ///
    /// For DDL paths whose reservation happens only *after* they have already mutated state
    /// (`Database::drop_table` reserves inside `free_pages_with_wal`'s closure, once the
    /// in-memory catalog entry is gone), so the precondition can fail up front while an early
    /// return is still clean.
    pub(crate) fn ensure_commit_slots_drained(&self) -> Result<()> {
        let st = self.state.read().unwrap();
        Self::check_commit_slots_drained(&st)
    }

    fn check_commit_slots_drained(st: &TxnManagerState) -> Result<()> {
        if !st.committing.is_empty() {
            return Err(Error::Unsupported(format!(
                "a system commit_ts cannot be reserved while {} user commit slot(s) are still \
                 in flight; the caller must hold the DDL gate exclusively so they drain first",
                st.committing.len()
            )));
        }
        Ok(())
    }

    /// Stage 1 of pipelined group commit: reserve a monotonic `commit_ts` and record `txn_id`
    /// as committing before appending `WalRecord::TxnCommit` and syncing WAL.
    pub(crate) fn reserve_commit_ts(&self, txn_id: TxnId) -> Result<u64> {
        let mut st = self.state.write().unwrap();
        if st.outcomes.get(txn_id) != TxnStatus::Active || st.committing.contains_key(&txn_id) {
            return Err(Error::TxnNotActive(txn_id));
        }
        let ts = st.next_commit_ts;
        st.next_commit_ts += 1;
        st.committing.insert(txn_id, ts);
        Ok(ts)
    }

    /// Stage 3 of pipelined group commit (success): publish `txn_id` as `Committed` in strict
    /// `commit_ts` order and advance the contiguously published visibility frontier.
    pub(crate) fn publish_commit(&self, txn_id: TxnId, commit_ts: u64, commit_lsn: Lsn) {
        let mut st = self.state.write().unwrap();
        Self::resolve_commit_slot(&mut st, txn_id, commit_ts);
        st.active.remove(&txn_id);
        st.active_writers.remove(&txn_id);
        st.outcomes.commit(txn_id, commit_ts, commit_lsn);
        st.published_commit_ts = commit_ts;
    }

    /// Stage 3 of pipelined group commit (failure): clear `committing` without publishing
    /// `Committed` or advancing `published_commit_ts`, while advancing `publish_cursor`.
    pub(crate) fn abort_committing(&self, txn_id: TxnId, commit_ts: u64) {
        let mut st = self.state.write().unwrap();
        Self::resolve_commit_slot(&mut st, txn_id, commit_ts);
    }

    fn resolve_commit_slot(st: &mut TxnManagerState, txn_id: TxnId, commit_ts: u64) {
        assert_eq!(
            commit_ts,
            st.publish_cursor + 1,
            "commit slots must resolve in timestamp order"
        );
        assert_eq!(st.committing.get(&txn_id), Some(&commit_ts));
        st.committing.remove(&txn_id);
        st.publish_cursor = commit_ts;
    }

    /// Commit a standalone transaction, flushing WAL before making it visible.
    ///
    /// Managers owned by a database publish through that database's commit sequencer.
    pub fn commit(&self, txn_id: TxnId, wal: &WalManager) -> Result<(u64, Lsn)> {
        let lock = self.standalone_commit_lock.as_ref().ok_or_else(|| {
            Error::InvalidConfig("database transactions must use the commit sequencer".into())
        })?;
        {
            let st = self.state.read().unwrap();
            if st.outcomes.get(txn_id) != TxnStatus::Active || st.committing.contains_key(&txn_id) {
                return Err(Error::TxnNotActive(txn_id));
            }
        }
        // Standalone callers bypass the database's Stage 3 sequencer. Serialize them
        // across assignment and resolution to preserve the same contiguous order.
        let guard = lock.lock().unwrap();
        let commit_ts = self.reserve_commit_ts(txn_id)?;

        let wal_res = catch_unwind(AssertUnwindSafe(|| -> Result<Lsn> {
            let lsn = wal.append(txn_id, WalRecord::TxnCommit { txn_id, commit_ts })?;
            wal.flush_up_to(lsn)?;
            Ok(lsn)
        }));

        match wal_res {
            Ok(Ok(lsn)) => {
                self.publish_commit(txn_id, commit_ts, lsn);
                Ok((commit_ts, lsn))
            }
            Ok(Err(err)) => {
                self.abort_committing(txn_id, commit_ts);
                Err(err)
            }
            Err(payload) => {
                self.abort_committing(txn_id, commit_ts);
                drop(guard);
                resume_unwind(payload)
            }
        }
    }

    /// Publish an isolated session's writes without allocating a database WAL slot.
    pub(crate) fn commit_local(&self, id: TxnId) -> Result<()> {
        let _guard = self
            .standalone_commit_lock
            .as_ref()
            .expect("local transaction manager")
            .lock()
            .unwrap();
        let ts = self.reserve_commit_ts(id)?;
        self.publish_commit(id, ts, Lsn::ZERO);
        Ok(())
    }

    pub(crate) fn abort_local(&self, id: TxnId) {
        self.mark_aborted(id);
    }

    /// Abort `txn_id` and log `WalRecord::TxnAbort`.
    pub fn abort(&self, txn_id: TxnId, wal: &WalManager) -> Result<()> {
        if self.mark_aborted(txn_id) {
            // Without I/O, because the transaction has ended already.
            wal.append_buffered(txn_id, WalRecord::TxnAbort { txn_id })?;
        }
        Ok(())
    }

    /// Record the abortion of a transaction whose outcome is already in WAL.
    pub(crate) fn mark_aborted(&self, txn_id: TxnId) -> bool {
        let mut st = self.state.write().unwrap();
        if st.outcomes.get(txn_id) != TxnStatus::Active || st.committing.contains_key(&txn_id) {
            return false;
        }
        st.active.remove(&txn_id);
        st.active_writers.remove(&txn_id);
        st.outcomes.abort(txn_id);
        true
    }

    /// End a read-only transaction (no writes performed) without writing a WAL frame.
    pub fn finish_readonly(&self, txn_id: TxnId) {
        let mut st = self.state.write().unwrap();
        if st.committing.contains_key(&txn_id) {
            return;
        }
        st.active.remove(&txn_id);
        st.active_writers.remove(&txn_id);
        st.outcomes.end_without_writes(txn_id);
    }

    /// Its rollback has removed all row versions that it had written, and undone all deletions.
    pub(crate) fn versions_removed(&self, txn_id: TxnId) {
        let mut st = self.state.write().unwrap();
        let next = TxnId(st.next_txn_id);
        st.outcomes.versions_removed(txn_id, next);
    }

    /// A vacuum of a whole table begins, see [`TableHandle::vacuumed`]. Returns its number.
    ///
    /// [`TableHandle::vacuumed`]: crate::btree::TableHandle::vacuumed
    pub(crate) fn begin_vacuum(&self) -> u64 {
        self.state.write().unwrap().outcomes.begin_vacuum()
    }

    /// The vacuum that every table still needs, because rolled back transactions have left versions.
    pub(crate) fn needed_vacuum(&self) -> Option<u64> {
        self.state.read().unwrap().outcomes.needed_vacuum()
    }

    /// Forget how transactions have ended if this is the same for everybody, now and later. All
    /// tables were cleaned by vacuum `vacuumed` or a later one, `0` for none.
    pub(crate) fn settle(&self, vacuumed: u64) {
        self.state.write().unwrap().settle(vacuumed);
    }

    /// How many transactions a checkpoint may have to list, with those that are active.
    pub(crate) fn listed_txns(&self) -> usize {
        self.state.read().unwrap().outcomes.len()
    }

    /// Protect history that is still physically present. Call under the table structure
    /// lock so reclamation cannot already be acting on an older horizon for this table.
    pub(crate) fn retain_history(&self, read_ts: u64) -> HistoryRead<'_> {
        let mut st = self.state.write().unwrap();
        assert!(
            read_ts >= st.outcomes.settled_ts(),
            "this state can no longer be read"
        );
        let oldest_txn = st.oldest_txn();
        let retained = st.retained_history.entry(read_ts).or_insert(Retained {
            scans: 0,
            oldest_txn,
        });
        retained.scans += 1;
        retained.oldest_txn = retained.oldest_txn.min(oldest_txn);
        HistoryRead {
            manager: self,
            read_ts,
        }
    }

    /// The smallest timestamp among active transactions and historical reads, or `next_commit_ts`
    /// when neither is active. See [`Self::classify_vacuum_slots`] for which versions they need.
    pub fn oldest_active_read_ts(&self) -> u64 {
        let st = self.state.read().unwrap();
        st.active
            .values()
            .copied()
            .chain(st.retained_history.first_key_value().map(|(&ts, _)| ts))
            .min()
            .unwrap_or(st.next_commit_ts)
    }

    pub(crate) fn has_active_except(&self, excluded: &HashSet<TxnId>) -> bool {
        self.state
            .read()
            .unwrap()
            .active
            .keys()
            .any(|id| !excluded.contains(id))
    }

    pub fn has_active_txns(&self) -> bool {
        !self.state.read().unwrap().active.is_empty()
    }

    /// Record that active transaction `txn_id` is mutating `table_id`. Called at most once per
    /// `(txn_id, table_id)` pair; read-only transactions never call this.
    pub(crate) fn mark_table_written(&self, txn_id: TxnId, table_id: TableId) {
        let mut st = self.state.write().unwrap();
        if st.active.contains_key(&txn_id) {
            let tables = st.active_writers.entry(txn_id).or_default();
            if !tables.contains(&table_id) {
                tables.push(table_id);
            }
        }
    }

    /// `true` if any active transaction has written rows or is currently flushing a commit.
    pub(crate) fn has_active_writers(&self) -> bool {
        let st = self.state.read().unwrap();
        !st.active_writers.is_empty() || !st.committing.is_empty()
    }

    /// `true` if any active transaction has written to `table_id`.
    pub(crate) fn has_active_writer_on(&self, table_id: TableId) -> bool {
        self.state
            .read()
            .unwrap()
            .active_writers
            .values()
            .any(|tables| tables.contains(&table_id))
    }

    /// Oldest active transaction ID across `active` and `retained_history`, or `next_txn_id`
    /// when neither has entries.
    pub(crate) fn oldest_active_txn_id(&self) -> TxnId {
        let st = self.state.read().unwrap();
        st.retained_history
            .values()
            .map(|r| r.oldest_txn)
            .fold(st.oldest_txn(), TxnId::min)
    }

    /// `true` if any non-transactional scan currently pins historical MVCC state.
    pub(crate) fn has_retained_history(&self) -> bool {
        !self.state.read().unwrap().retained_history.is_empty()
    }

    pub fn watermarks(&self) -> (TxnId, u64) {
        let st = self.state.read().unwrap();
        (TxnId(st.next_txn_id), st.next_commit_ts)
    }

    /// What a `Checkpoint` record says about transactions.
    pub(crate) fn checkpoint_snapshot(&self) -> CheckpointTxns {
        let st = self.state.read().unwrap();
        let (committed, aborted) = st.outcomes.ended();
        CheckpointTxns {
            next_txn_id: TxnId(st.next_txn_id),
            next_commit_ts: st.next_commit_ts,
            settled_before: st.outcomes.settled_before(),
            committed,
            aborted,
        }
    }

    /// Check if a version `(xmin, xmax)` is visible under `snap`.
    pub fn is_visible(&self, xmin: TxnId, xmax: TxnId, snap: &Snapshot) -> bool {
        let st = self.state.read().unwrap();
        Self::is_visible_locked(&st, xmin, xmax, snap)
    }

    /// Classify a slot `(xmin, xmax)` for MVCC-safe unique constraint enforcement.
    pub fn classify_unique_slot(
        &self,
        xmin: TxnId,
        xmax: TxnId,
        snap: &Snapshot,
    ) -> UniqueSlotState {
        let st = self.state.read().unwrap();
        if Self::is_visible_locked(&st, xmin, xmax, snap) {
            return UniqueSlotState::Visible;
        }
        // Not visible in `snap`: check if it is live in another active txn or committed after `snap.read_ts`.
        match st.outcomes.get(xmin) {
            TxnStatus::Active => {
                // If the same active txn also deleted its own slot, ignore it.
                if xmax == xmin {
                    UniqueSlotState::Ignored
                } else {
                    UniqueSlotState::Concurrent(xmin)
                }
            }
            TxnStatus::Committed { commit_ts, .. }
                if commit_ts > snap.read_ts || snap.active_txns.contains(&xmin) =>
            {
                if xmax.is_none() {
                    UniqueSlotState::Concurrent(xmin)
                } else {
                    match st.outcomes.get(xmax) {
                        TxnStatus::Committed { .. } | TxnStatus::Settled => {
                            UniqueSlotState::Ignored
                        }
                        TxnStatus::Active | TxnStatus::Aborted => UniqueSlotState::Concurrent(xmin),
                    }
                }
            }
            // If it is settled and yet not visible, the version is deleted.
            TxnStatus::Committed { .. } | TxnStatus::Settled | TxnStatus::Aborted => {
                UniqueSlotState::Ignored
            }
        }
    }

    /// Whether the version `(xmin, xmax)` holds its key in the state at `read_ts`, the latest commit.
    ///
    /// For a unique index that only some transactions have checked: from `first_checked` on, all of
    /// them did. What older ones have written or deleted counts only once they have ended.
    pub(crate) fn key_claim(
        &self,
        xmin: TxnId,
        xmax: TxnId,
        read_ts: u64,
        first_checked: TxnId,
    ) -> KeyClaim {
        let st = self.state.read().unwrap();
        // Since the caller has asked for the latest commit, later ones can have settled. Then it has
        // to ask again.
        let settled_later = st.outcomes.settled_ts() > read_ts;
        match st.outcomes.get(xmin) {
            // It has undone this itself, or has checked the index before it wrote the key.
            TxnStatus::Active if xmin == xmax || xmin >= first_checked => {
                return KeyClaim::None;
            }
            TxnStatus::Active => return KeyClaim::Undecided(xmin),
            // Also if it has checked the index: an update that keeps the key does not look at it.
            TxnStatus::Committed { commit_ts, .. } if commit_ts > read_ts => {
                return KeyClaim::Undecided(xmin);
            }
            TxnStatus::Settled if settled_later => return KeyClaim::Undecided(xmin),
            TxnStatus::Committed { .. } | TxnStatus::Settled => {}
            TxnStatus::Aborted => return KeyClaim::None,
        }
        match st.outcomes.get(xmax) {
            TxnStatus::Committed { commit_ts, .. } if commit_ts <= read_ts => KeyClaim::None,
            TxnStatus::Settled if !settled_later => KeyClaim::None,
            TxnStatus::Settled => KeyClaim::Undecided(xmax),
            TxnStatus::Committed { .. } | TxnStatus::Active if xmax < first_checked => {
                KeyClaim::Undecided(xmax)
            }
            TxnStatus::Committed { .. } | TxnStatus::Active | TxnStatus::Aborted => KeyClaim::Held,
        }
    }

    pub(crate) fn is_active(&self, txn_id: TxnId) -> bool {
        self.state.read().unwrap().active.contains_key(&txn_id)
    }

    #[inline]
    fn is_visible_locked(st: &TxnManagerState, xmin: TxnId, xmax: TxnId, snap: &Snapshot) -> bool {
        // 1. Must be visibly created.
        let created = if !snap.own_txn_id.is_none() && xmin == snap.own_txn_id {
            true
        } else if snap.active_txns.contains(&xmin) {
            false
        } else {
            match st.outcomes.get(xmin) {
                TxnStatus::Committed { commit_ts, .. } => commit_ts <= snap.read_ts,
                TxnStatus::Settled => true,
                TxnStatus::Active | TxnStatus::Aborted => false,
            }
        };
        if !created {
            return false;
        }

        // 2. Must not be visibly deleted.
        if xmax.is_none() {
            return true;
        }
        if !snap.own_txn_id.is_none() && xmax == snap.own_txn_id {
            return false;
        }
        if snap.active_txns.contains(&xmax) {
            return true;
        }
        match st.outcomes.get(xmax) {
            TxnStatus::Committed { commit_ts, .. } => commit_ts > snap.read_ts,
            TxnStatus::Settled => false,
            TxnStatus::Active | TxnStatus::Aborted => true,
        }
    }

    /// Check if `snap` is allowed to update or delete a slot with `(xmin, xmax)`.
    /// Implements First-Updater-Wins Snapshot Isolation conflict detection:
    /// - Returns `Ok(true)` if the slot is visible and uncontested.
    /// - Returns `Ok(false)` if the slot is not visible to `snap`.
    /// - Returns `Err(Error::WriteConflict)` if another active or newer committed txn holds `xmax`.
    pub fn check_modifiable(
        &self,
        row_id: u64,
        xmin: TxnId,
        xmax: TxnId,
        snap: &Snapshot,
    ) -> Result<bool> {
        let st = self.state.read().unwrap();
        if !Self::is_visible_locked(&st, xmin, xmax, snap) {
            return Ok(false);
        }
        if xmax.is_none() {
            return Ok(true);
        }
        if xmax == snap.own_txn_id {
            return Ok(false);
        }
        match st.outcomes.get(xmax) {
            TxnStatus::Aborted => Ok(true),
            TxnStatus::Active => Err(Error::WriteConflict {
                row_id,
                holder: xmax,
            }),
            TxnStatus::Committed { commit_ts, .. } if commit_ts > snap.read_ts => {
                Err(Error::WriteConflict {
                    row_id,
                    holder: xmax,
                })
            }
            TxnStatus::Committed { .. } | TxnStatus::Settled => Ok(false),
        }
    }

    /// Find the versions on `leaf` that nobody can see, and the deletions that were aborted.
    ///
    /// A version is needed only by readers between its creation and its deletion. An old reader
    /// keeps the version that it sees, but not those that came and went after it. So the number of
    /// versions of a row depends on how many different timestamps are read, and not on how often
    /// the row changes.
    ///
    /// The caller has to hold off [`Self::retain_history`] for the table until the versions are
    /// gone, which needs `smo_lock`. Transactions may begin meanwhile. They see all commits that
    /// this function has seen.
    pub fn classify_vacuum_slots(&self, leaf: &PaxLeafRef<'_>) -> VacuumLeafPlan {
        let mut plan = VacuumLeafPlan::default();
        if leaf.occupied_count() == 0 {
            return plan;
        }
        let st = self.state.read().unwrap();
        // Most leaves have no deleted version, and do not need them.
        let readers = OnceCell::new();
        let occ = leaf.occupancy_bitmap();
        let cap = leaf.slot_capacity();
        let xmins = leaf.xmins();
        let xmaxs = leaf.xmaxs();
        for (word_idx, &w) in occ.iter().enumerate() {
            let mut word = w;
            let base = word_idx * 64;
            while word != 0 {
                let slot = base + word.trailing_zeros() as usize;
                word &= word - 1;
                if slot >= cap {
                    continue;
                }
                let created = match st.outcomes.get(TxnId(xmins[slot])) {
                    TxnStatus::Committed { commit_ts, .. } => Some(commit_ts),
                    // Before everything that is read.
                    TxnStatus::Settled => Some(0),
                    TxnStatus::Active => None,
                    TxnStatus::Aborted => {
                        plan.dead_slots.push(slot as u16);
                        continue;
                    }
                };
                let xmax = TxnId(xmaxs[slot]);
                if xmax.is_none() {
                    continue;
                }
                match st.outcomes.get(xmax) {
                    TxnStatus::Settled => plan.dead_slots.push(slot as u16),
                    TxnStatus::Committed { commit_ts, .. } => {
                        let readers = readers.get_or_init(|| Readers::new(&st));
                        if created.is_some_and(|created| !readers.see(created, commit_ts)) {
                            plan.dead_slots.push(slot as u16);
                        }
                    }
                    TxnStatus::Active => {}
                    TxnStatus::Aborted => plan.aborted_xmax_slots.push(slot as u16),
                }
            }
        }
        plan
    }

    /// Compute a read-only plan of `xmin_committed_hint` bits to stamp on `leaf`.
    ///
    /// Fast-exits in $O(N/64)$ without locking `TxnManager` when every occupied slot is already
    /// hinted and `max_commit_ts > 0`. Use the plan to add hints and raise the page's
    /// timestamp bound. Only the exact planner can supply a bound for tightening it.
    pub fn plan_hint_stamps(&self, leaf: &PaxLeafRef<'_>) -> HintStampPlan {
        let occ_cnt = leaf.occupied_count();
        if occ_cnt == 0 {
            return HintStampPlan {
                all_slots_committed: true,
                ..Default::default()
            };
        }
        let cur_max_ts = leaf.max_commit_ts();
        if cur_max_ts > 0 && leaf.all_occupied_xmin_hinted() {
            return HintStampPlan {
                max_commit_ts: cur_max_ts,
                all_slots_committed: true,
                ..Default::default()
            };
        }

        let words = leaf.bitmap_words();
        let occ = leaf.occupancy_bitmap();
        let existing_hints = leaf.xmin_hint_bitmap();
        let cap = leaf.slot_capacity();
        let xmins = leaf.xmins();

        let mut hint_words = vec![0u64; words];
        let mut slots_hinted = 0usize;
        let mut max_commit_ts = 0u64;
        let mut max_commit_lsn = Lsn::ZERO;
        let mut all_unhinted_committed = true;

        let st = self.state.read().unwrap();
        for (word_idx, (&o, &h)) in occ.iter().zip(existing_hints.iter()).enumerate() {
            // If `cur_max_ts == 0`, inspect all occupied slots so `max_commit_ts` is guaranteed valid.
            let mut word = if cur_max_ts == 0 { o } else { o & !h };
            let base = word_idx * 64;
            while word != 0 {
                let slot = base + word.trailing_zeros() as usize;
                if slot < cap {
                    let hinted = bitmap_get(existing_hints, slot);
                    let committed = match st.outcomes.get(TxnId(xmins[slot])) {
                        TxnStatus::Committed {
                            commit_ts,
                            commit_lsn,
                        } => Some((commit_ts, commit_lsn)),
                        TxnStatus::Settled => {
                            let latest = st.outcomes.settled_ts();
                            // The page knows a limit of its own for the versions with a hint.
                            let known = hinted && cur_max_ts > 0;
                            let limit = if known {
                                latest.min(cur_max_ts)
                            } else {
                                latest
                            };
                            Some((limit, Lsn::ZERO))
                        }
                        TxnStatus::Active | TxnStatus::Aborted => None,
                    };
                    match committed {
                        Some((commit_ts, commit_lsn)) => {
                            if !hinted {
                                bitmap_set(&mut hint_words, slot);
                                slots_hinted += 1;
                            }
                            max_commit_ts = max_commit_ts.max(commit_ts);
                            max_commit_lsn = max_commit_lsn.max(commit_lsn);
                        }
                        None => {
                            all_unhinted_committed = false;
                        }
                    }
                }
                word &= word - 1;
            }
        }

        let needs_update = slots_hinted > 0 || max_commit_ts > cur_max_ts;
        HintStampPlan {
            hint_words,
            slots_hinted,
            max_commit_ts,
            max_commit_lsn,
            all_slots_committed: all_unhinted_committed,
            exact_max_commit_ts: None,
            needs_update,
        }
    }

    /// Compute an exact hint-stamp plan inspecting ALL occupied slots (used during compaction so
    /// `max_commit_ts` can be tightened after dead newer versions are reclaimed).
    pub fn plan_hint_stamps_exact(&self, leaf: &PaxLeafRef<'_>) -> HintStampPlan {
        let occ_cnt = leaf.occupied_count();
        if occ_cnt == 0 {
            return HintStampPlan {
                all_slots_committed: true,
                exact_max_commit_ts: Some(0),
                ..Default::default()
            };
        }

        let words = leaf.bitmap_words();
        let occ = leaf.occupancy_bitmap();
        let existing_hints = leaf.xmin_hint_bitmap();
        let cap = leaf.slot_capacity();
        let xmins = leaf.xmins();
        let cur_max_ts = leaf.max_commit_ts();

        let mut hint_words = vec![0u64; words];
        let mut slots_hinted = 0usize;
        let mut max_commit_ts = 0u64;
        let mut max_commit_lsn = Lsn::ZERO;
        let mut all_slots_committed = true;

        let st = self.state.read().unwrap();
        for (word_idx, &o) in occ.iter().enumerate() {
            let mut word = o;
            let base = word_idx * 64;
            while word != 0 {
                let slot = base + word.trailing_zeros() as usize;
                if slot < cap {
                    let hinted = bitmap_get(existing_hints, slot);
                    let committed = match st.outcomes.get(TxnId(xmins[slot])) {
                        TxnStatus::Committed {
                            commit_ts,
                            commit_lsn,
                        } => Some((commit_ts, commit_lsn)),
                        TxnStatus::Settled => {
                            let latest = st.outcomes.settled_ts();
                            // The page knows a limit of its own for the versions with a hint.
                            let known = hinted && cur_max_ts > 0;
                            let limit = if known {
                                latest.min(cur_max_ts)
                            } else {
                                latest
                            };
                            Some((limit, Lsn::ZERO))
                        }
                        TxnStatus::Active | TxnStatus::Aborted => None,
                    };
                    match committed {
                        Some((commit_ts, commit_lsn)) => {
                            if !hinted {
                                bitmap_set(&mut hint_words, slot);
                                slots_hinted += 1;
                            }
                            max_commit_ts = max_commit_ts.max(commit_ts);
                            max_commit_lsn = max_commit_lsn.max(commit_lsn);
                        }
                        None => {
                            all_slots_committed = false;
                        }
                    }
                }
                word &= word - 1;
            }
        }

        let needs_update = slots_hinted > 0
            || max_commit_ts > cur_max_ts
            || (all_slots_committed && max_commit_ts != cur_max_ts);
        HintStampPlan {
            hint_words,
            slots_hinted,
            max_commit_ts,
            max_commit_lsn,
            all_slots_committed,
            exact_max_commit_ts: all_slots_committed.then_some(max_commit_ts),
            needs_update,
        }
    }

    /// Vectorized visibility mask generator for a PAX leaf page.
    /// Produces an Arrow `BooleanArray` mask + compact `SelectionVector` (`Vec<u16>`).
    pub fn build_visibility(&self, leaf: &PaxLeafRef<'_>, snap: &Snapshot) -> VisibilityMask {
        let cap = leaf.slot_capacity();
        let words = leaf.bitmap_words();
        let occ = leaf.occupancy_bitmap();
        let mut vis_bm = vec![0u64; words];

        if leaf.occupied_count() == 0 {
            self.visibility_fast_path_hits
                .fetch_add(1, Ordering::Relaxed);
            let buf = Buffer::from_vec(vis_bm.clone());
            let arrow_mask = BooleanArray::new(BooleanBuffer::new(buf, 0, cap), None);
            return VisibilityMask {
                selection: Vec::new(),
                arrow_mask,
                bitmap: vis_bm,
                used_fast_path: true,
                has_unhinted_committed: false,
            };
        }

        let mut selection = Vec::with_capacity(leaf.occupied_count());

        // All-visible fast path: no active deletes, all occupied slots have `xmin_committed_hint`
        // set, and `max_commit_ts <= snap.all_visible_ts` (guaranteed no concurrent/in-flight
        // transaction in `snap.active_txns` committed at `<= max_commit_ts`).
        let can_fast_path = leaf.active_delete_count() == 0
            && leaf.max_commit_ts() > 0
            && leaf.max_commit_ts() <= snap.all_visible_ts
            && leaf.all_occupied_xmin_hinted();

        let mut has_unhinted_committed = false;

        if can_fast_path {
            self.visibility_fast_path_hits
                .fetch_add(1, Ordering::Relaxed);
            vis_bm.copy_from_slice(occ);
            for (word_idx, &w) in occ.iter().enumerate() {
                let mut word = w;
                let base = word_idx * 64;
                while word != 0 {
                    let slot = base + word.trailing_zeros() as usize;
                    if slot < cap {
                        selection.push(slot as u16);
                    }
                    word &= word - 1;
                }
            }
        } else {
            self.visibility_slow_path_scans
                .fetch_add(1, Ordering::Relaxed);
            let check_hints = leaf.active_delete_count() == 0;
            let hints = leaf.xmin_hint_bitmap();
            let cur_max_ts = leaf.max_commit_ts();
            let st = self.state.read().unwrap();
            let xmins = leaf.xmins();
            let xmaxs = leaf.xmaxs();
            for (word_idx, &w) in occ.iter().enumerate() {
                let mut word = w;
                let base = word_idx * 64;
                while word != 0 {
                    let slot = base + word.trailing_zeros() as usize;
                    if slot < cap {
                        let xmin = TxnId(xmins[slot]);
                        let xmax = TxnId(xmaxs[slot]);
                        if Self::is_visible_locked(&st, xmin, xmax, snap) {
                            bitmap_set(&mut vis_bm, slot);
                            selection.push(slot as u16);
                        }
                        if check_hints
                            && !has_unhinted_committed
                            && (cur_max_ts == 0 || !bitmap_get(hints, slot))
                            && matches!(
                                st.outcomes.get(xmin),
                                TxnStatus::Committed { .. } | TxnStatus::Settled
                            )
                        {
                            has_unhinted_committed = true;
                        }
                    }
                    word &= word - 1;
                }
            }
        }

        let buf = Buffer::from_vec(vis_bm.clone());
        let arrow_mask = BooleanArray::new(BooleanBuffer::new(buf, 0, cap), None);
        VisibilityMask {
            selection,
            arrow_mask,
            bitmap: vis_bm,
            used_fast_path: can_fast_path,
            has_unhinted_committed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::PageBuf;
    use crate::page::pax_leaf::{NoOverflowWriter, PaxLayout, PaxLeafMut};
    use crate::types::{ColumnDef, DataType, PageId, RowId, TableId, TableSchema, Value};

    /// F-021: the drained-slot precondition of
    /// [`TxnManager::reserve_and_publish_system_commit_ts`] is a *checked* error rather than a
    /// `debug_assert!` that release builds compile out.
    ///
    /// Pre-fix in a release build the reservation simply went ahead and overwrote
    /// `publish_cursor`/`published_commit_ts` with the system `commit_ts`, so the in-flight
    /// user commit's `resolve_commit_slot` then tripped its hard
    /// `assert_eq!(commit_ts, publish_cursor + 1, ...)` -- a panic under
    /// `Database::commit_publish_state` that poisoned the commit sequencer.
    ///
    /// This drives a genuine in-flight slot (Stage 1's own `reserve_commit_ts`), never a
    /// `debug_assert`, so it runs identically in debug and release.
    #[test]
    fn system_commit_ts_is_refused_while_a_user_commit_slot_is_in_flight() {
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let txn_id = manager.begin().own_txn_id;
        // Stage 1: `commit_ts` 1 is reserved and deliberately left unresolved.
        let user_ts = manager.reserve_commit_ts(txn_id).unwrap();
        assert_eq!(user_ts, 1);

        match manager.reserve_and_publish_system_commit_ts() {
            Err(Error::Unsupported(msg)) => {
                assert!(msg.contains("system commit_ts"), "{msg}");
                assert!(msg.contains("in flight"), "{msg}");
            }
            other => panic!("expected a checked refusal, got {other:?}"),
        }
        assert!(manager.ensure_commit_slots_drained().is_err());

        // Nothing was mutated by the refusal: no timestamp was published, and the user slot
        // still resolves in order (pre-fix this `assert_eq!` inside `resolve_commit_slot` was
        // the panic that poisoned the sequencer).
        assert_eq!(manager.latest_commit_ts(), 0);
        manager.publish_commit(txn_id, user_ts, Lsn(7));
        assert_eq!(manager.latest_commit_ts(), 1);

        // Drained now, so the system reservation is granted -- and lands on 2, proving the
        // refused call never consumed `next_commit_ts` either.
        assert!(manager.ensure_commit_slots_drained().is_ok());
        assert_eq!(manager.reserve_and_publish_system_commit_ts().unwrap(), 2);
        assert_eq!(manager.latest_commit_ts(), 2);
    }

    #[test]
    fn duplicate_commit_preserves_reservation_and_hinted_snapshot_visibility() {
        let dir = std::env::temp_dir().join(format!("fdb_duplicate_commit_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let wal = WalManager::open_or_create(dir.join("wal.log"), false).unwrap();
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let writer = manager.begin().own_txn_id;
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("v", DataType::Int64, false)],
        };
        let layout = PaxLayout::compute(8192, &schema, 32).unwrap();
        let mut page = PageBuf::new(8192);
        let slot = page.with_mut(|bytes| {
            PaxLeafMut::init(
                bytes,
                PageId(2),
                &schema,
                &layout,
                PageId::NONE,
                PageId::NONE,
                RowId(0),
                RowId(u64::MAX),
                Lsn::ZERO,
            )
            .insert_row(
                &schema,
                RowId(1),
                writer,
                &[Value::Int64(7)],
                &mut NoOverflowWriter,
            )
            .unwrap()
        });

        // Pause the first commit immediately after reservation, before WAL I/O.
        // A second caller must not overwrite that reservation or allocate another timestamp.
        let commit_ts = manager.reserve_commit_ts(writer).unwrap();
        let watermarks = manager.watermarks();
        let wal_lsn = wal.current_lsn();
        assert!(
            matches!(manager.commit(writer, &wal), Err(Error::TxnNotActive(id)) if id == writer)
        );
        assert_eq!(manager.watermarks(), watermarks);
        assert_eq!(manager.state.read().unwrap().committing[&writer], commit_ts);
        assert_eq!(wal.current_lsn(), wal_lsn);
        assert_eq!(manager.latest_commit_ts(), 0);
        let old_snapshot = manager.begin();
        assert!(old_snapshot.active_txns.contains(&writer));
        assert_eq!(old_snapshot.all_visible_ts, 0);

        manager.publish_commit(writer, commit_ts, Lsn(7));
        let plan = manager.plan_hint_stamps(&PaxLeafRef::new(&page).unwrap());
        assert_eq!(plan.slots_hinted, 1);
        page.with_mut(|bytes| {
            PaxLeafMut::open(bytes)
                .unwrap()
                .apply_xmin_hints(&plan.hint_words, plan.max_commit_ts);
        });
        let leaf = PaxLeafRef::new(&page).unwrap();
        assert!(leaf.all_occupied_xmin_hinted());
        assert!(!manager.is_visible(writer, TxnId::NONE, &old_snapshot));
        let old_visibility = manager.build_visibility(&leaf, &old_snapshot);
        assert!(!old_visibility.used_fast_path);
        assert!(old_visibility.selection.is_empty());

        let new_visibility = manager.build_visibility(&leaf, &manager.begin());
        assert!(new_visibility.used_fast_path);
        assert_eq!(new_visibility.selection, vec![slot]);
        assert!(
            matches!(manager.commit(writer, &wal), Err(Error::TxnNotActive(id)) if id == writer)
        );
        assert_eq!(wal.current_lsn(), wal_lsn);
        assert_eq!(manager.watermarks().1, watermarks.1);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn exact_hint_max_requires_inspecting_every_occupied_creator() {
        let older = TxnId(1);
        let newer = TxnId(2);
        let manager = TxnManager::new(
            TxnId(3),
            15,
            HashMap::from([
                (older, RecoveredTxnStatus::Committed(3)),
                (newer, RecoveredTxnStatus::Committed(14)),
            ]),
        );
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("v", DataType::Int64, false)],
        };
        let layout = PaxLayout::compute(8192, &schema, 32).unwrap();
        let mut page = PageBuf::new(8192);
        page.with_mut(|bytes| {
            let mut leaf = PaxLeafMut::init(
                bytes,
                PageId(2),
                &schema,
                &layout,
                PageId::NONE,
                PageId::NONE,
                RowId(0),
                RowId(u64::MAX),
                Lsn::ZERO,
            );
            assert_eq!(
                manager
                    .plan_hint_stamps_exact(&leaf.as_ref())
                    .exact_max_commit_ts,
                Some(0)
            );
            let [old_slot, new_slot] =
                [(RowId(1), older), (RowId(2), newer)].map(|(rid, creator)| {
                    leaf.insert_row(
                        &schema,
                        rid,
                        creator,
                        &[Value::Int64(7)],
                        &mut NoOverflowWriter,
                    )
                    .unwrap()
                });
            leaf.set_xmin_committed_hint(old_slot, 3);
            leaf.set_xmin_committed_hint(new_slot, 14);
            leaf.clear_slot(&schema, new_slot, &mut Vec::new()).unwrap();
            // The hint stays useful for visibility, but still carries the removed creator's bound.
            let approximate = manager.plan_hint_stamps(&leaf.as_ref());
            assert!(approximate.all_slots_committed);
            assert_eq!(approximate.max_commit_ts, 14);
            assert_eq!(approximate.exact_max_commit_ts, None);
            let exact = manager.plan_hint_stamps_exact(&leaf.as_ref());
            assert!(exact.all_slots_committed && exact.needs_update);
            assert_eq!(exact.exact_max_commit_ts, Some(3));

            let writer = manager.begin();
            leaf.insert_row(
                &schema,
                RowId(3),
                writer.own_txn_id,
                &[Value::Int64(8)],
                &mut NoOverflowWriter,
            )
            .unwrap();
            let pending = manager.plan_hint_stamps_exact(&leaf.as_ref());
            assert!(!pending.all_slots_committed);
            assert_eq!(pending.exact_max_commit_ts, None);

            // Once the commit times are forgotten, the page's own bound is all that is known of a
            // hinted version, and the latest settled commit of any other.
            manager.abort_local(writer.own_txn_id);
            leaf.clear_slot(&schema, new_slot, &mut Vec::new()).unwrap();
            leaf.set_max_commit_ts(3);
            manager.settle(0);
            assert_eq!(manager.listed_txns(), 1);
            let known = manager.plan_hint_stamps_exact(&leaf.as_ref());
            assert_eq!(known.exact_max_commit_ts, Some(3));
            leaf.insert_row(
                &schema,
                RowId(2),
                newer,
                &[Value::Int64(7)],
                &mut NoOverflowWriter,
            )
            .unwrap();
            for plan in [
                manager.plan_hint_stamps(&leaf.as_ref()),
                manager.plan_hint_stamps_exact(&leaf.as_ref()),
            ] {
                assert!(plan.all_slots_committed && plan.needs_update);
                assert_eq!(plan.max_commit_ts, 14);
            }
        });
    }

    /// The caller asks for the latest commit first. More can be committed and settled before it asks
    /// about a key, and that is too new for it, whichever way it changes the answer.
    #[test]
    fn a_key_that_has_settled_since_is_undecided() {
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let old = manager.begin().own_txn_id;
        manager.commit_local(old).unwrap();
        let read_ts = manager.latest_commit_ts();
        let new = manager.begin().own_txn_id;
        manager.commit_local(new).unwrap();
        let next = TxnId(100);
        let claim = |xmin, xmax, read_ts| manager.key_claim(xmin, xmax, read_ts, next);
        for settled in [false, true] {
            if settled {
                manager.settle(0);
                assert_eq!(manager.listed_txns(), 0);
            }
            assert_eq!(claim(new, TxnId::NONE, read_ts), KeyClaim::Undecided(new));
            assert!(matches!(claim(old, new, read_ts), KeyClaim::Undecided(_)));
            let read_ts = manager.latest_commit_ts();
            assert_eq!(claim(new, TxnId::NONE, read_ts), KeyClaim::Held);
            assert_eq!(claim(old, new, read_ts), KeyClaim::None);
        }
    }

    #[test]
    #[should_panic(expected = "commit slots must resolve in timestamp order")]
    fn publication_rejects_an_unresolved_predecessor() {
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let first = manager.begin().own_txn_id;
        let second = manager.begin().own_txn_id;
        manager.reserve_commit_ts(first).unwrap();
        let second_ts = manager.reserve_commit_ts(second).unwrap();
        manager.publish_commit(second, second_ts, Lsn(2));
    }

    #[test]
    fn aborted_slot_resolves_without_advancing_visibility() {
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let first = manager.begin().own_txn_id;
        let second = manager.begin().own_txn_id;
        let first_ts = manager.reserve_commit_ts(first).unwrap();
        let second_ts = manager.reserve_commit_ts(second).unwrap();
        manager.abort_committing(first, first_ts);
        assert_eq!(manager.state.read().unwrap().publish_cursor, first_ts);
        assert_eq!(manager.latest_commit_ts(), 0);
        manager.publish_commit(second, second_ts, Lsn(2));
        let snapshot = manager.begin();
        assert_eq!(snapshot.read_ts, second_ts);
        assert_eq!(snapshot.all_visible_ts, second_ts);
    }
}
