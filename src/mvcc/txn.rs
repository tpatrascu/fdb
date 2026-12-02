//! Append-only in-page MVCC Transaction Manager, Snapshot Isolation visibility checks,
//! Arrow `BooleanArray` visibility mask builder, and storage-native DBSP `diff_zset` extractor.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;

use arrow_array::BooleanArray;
use arrow_buffer::{BooleanBuffer, Buffer};

use crate::error::{Error, Result};
use crate::page::pax_leaf::{PaxLeafRef, bitmap_set};
use crate::types::{Lsn, TxnId, Weight};
use crate::wal::manager::WalManager;
use crate::wal::record::WalRecord;
use crate::wal::recovery::RecoveredTxnStatus;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnStatus {
    Active,
    Committed(u64),
    Aborted,
}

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
}

/// Storage-native MVCC DBSP delta extraction result for one PAX leaf over `(from_ts, to_ts]`.
#[derive(Debug, Clone)]
pub struct DiffSelection {
    /// Slot indices (`0..slot_capacity`) with non-zero net weight in `(from_ts, to_ts]`.
    pub slots: Vec<u32>,
    /// Signed DBSP delta weight (`+w` for created, `-w` for deleted) parallel to `slots`.
    pub weights: Vec<Weight>,
}

struct TxnManagerState {
    next_txn_id: u64,
    next_commit_ts: u64,
    /// Active transactions mapped to their snapshot `read_ts`.
    active: HashMap<TxnId, u64>,
    statuses: HashMap<TxnId, TxnStatus>,
}

pub struct TxnManager {
    state: RwLock<TxnManagerState>,
}

impl TxnManager {
    pub fn new(
        next_txn_id: TxnId,
        next_commit_ts: u64,
        recovered: HashMap<TxnId, RecoveredTxnStatus>,
    ) -> Self {
        let mut statuses = HashMap::with_capacity(recovered.len());
        for (tid, st) in recovered {
            match st {
                RecoveredTxnStatus::Committed(ts) => {
                    statuses.insert(tid, TxnStatus::Committed(ts));
                }
                RecoveredTxnStatus::Aborted => {
                    statuses.insert(tid, TxnStatus::Aborted);
                }
            }
        }
        Self {
            state: RwLock::new(TxnManagerState {
                next_txn_id: next_txn_id.0.max(1),
                next_commit_ts: next_commit_ts.max(1),
                active: HashMap::new(),
                statuses,
            }),
        }
    }

    /// Begin a new Snapshot Isolation transaction.
    pub fn begin(&self) -> Snapshot {
        let mut st = self.state.write().unwrap();
        let txn_id = TxnId(st.next_txn_id);
        st.next_txn_id += 1;
        let read_ts = st.next_commit_ts.saturating_sub(1);
        let active_txns: HashSet<TxnId> = st.active.keys().copied().collect();
        st.active.insert(txn_id, read_ts);
        st.statuses.insert(txn_id, TxnStatus::Active);
        Snapshot {
            own_txn_id: txn_id,
            read_ts,
            active_txns,
        }
    }

    /// Create a read-only historical snapshot at `at_ts` (for `snapshot_zset` / time-travel).
    pub fn snapshot_at(&self, at_ts: u64) -> Snapshot {
        Snapshot {
            own_txn_id: TxnId::NONE,
            read_ts: at_ts,
            active_txns: HashSet::new(),
        }
    }

    /// Current highest committed timestamp (`0` if no transaction has committed yet).
    pub fn latest_commit_ts(&self) -> u64 {
        let st = self.state.read().unwrap();
        st.next_commit_ts.saturating_sub(1)
    }

    /// Commit `txn_id`, persisting `WalRecord::TxnCommit` and flushing WAL before making visible.
    pub fn commit(&self, txn_id: TxnId, wal: &WalManager) -> Result<(u64, Lsn)> {
        // Assign commit_ts while holding write lock briefly, then flush WAL, then publish Committed.
        let commit_ts = {
            let mut st = self.state.write().unwrap();
            if st.statuses.get(&txn_id) != Some(&TxnStatus::Active) {
                return Err(Error::TxnNotActive(txn_id));
            }
            let ts = st.next_commit_ts;
            st.next_commit_ts += 1;
            ts
        };

        let lsn = wal.append(txn_id, WalRecord::TxnCommit { txn_id, commit_ts })?;
        wal.flush_up_to(lsn)?;

        let mut st = self.state.write().unwrap();
        st.active.remove(&txn_id);
        st.statuses.insert(txn_id, TxnStatus::Committed(commit_ts));
        Ok((commit_ts, lsn))
    }

    /// Abort `txn_id` and log `WalRecord::TxnAbort`.
    pub fn abort(&self, txn_id: TxnId, wal: &WalManager) -> Result<()> {
        {
            let mut st = self.state.write().unwrap();
            if st.statuses.get(&txn_id) != Some(&TxnStatus::Active) {
                return Ok(());
            }
            st.active.remove(&txn_id);
            st.statuses.insert(txn_id, TxnStatus::Aborted);
        }
        let _ = wal.append(txn_id, WalRecord::TxnAbort { txn_id })?;
        Ok(())
    }

    /// End a read-only transaction (no writes performed) without writing a WAL frame.
    pub fn finish_readonly(&self, txn_id: TxnId) {
        let mut st = self.state.write().unwrap();
        st.active.remove(&txn_id);
        st.statuses.remove(&txn_id);
    }

    /// Garbage collection horizon: the smallest `read_ts` among all active transactions
    /// (or `next_commit_ts` if no transactions are active).
    /// Any version whose `xmax` committed with `commit_ts < oldest_active_read_ts()` is dead.
    pub fn oldest_active_read_ts(&self) -> u64 {
        let st = self.state.read().unwrap();
        st.active
            .values()
            .copied()
            .min()
            .unwrap_or(st.next_commit_ts)
    }

    pub fn has_active_txns(&self) -> bool {
        !self.state.read().unwrap().active.is_empty()
    }

    pub fn watermarks(&self) -> (TxnId, u64) {
        let st = self.state.read().unwrap();
        (TxnId(st.next_txn_id), st.next_commit_ts)
    }

    /// Snapshot committed and aborted statuses for inclusion in a WAL `Checkpoint` record.
    pub fn checkpoint_snapshot(&self) -> (TxnId, u64, Vec<(TxnId, u64)>, Vec<TxnId>) {
        let st = self.state.read().unwrap();
        let mut committed = Vec::new();
        let mut aborted = Vec::new();
        for (&tid, &status) in &st.statuses {
            match status {
                TxnStatus::Committed(ts) => committed.push((tid, ts)),
                TxnStatus::Aborted => aborted.push(tid),
                TxnStatus::Active => {}
            }
        }
        (
            TxnId(st.next_txn_id),
            st.next_commit_ts,
            committed,
            aborted,
        )
    }

    /// Check if a version `(xmin, xmax)` is visible under `snap`.
    pub fn is_visible(&self, xmin: TxnId, xmax: TxnId, snap: &Snapshot) -> bool {
        let st = self.state.read().unwrap();
        Self::is_visible_locked(&st, xmin, xmax, snap)
    }

    /// Classify a slot `(xmin, xmax)` for MVCC-safe unique constraint enforcement.
    pub fn classify_unique_slot(&self, xmin: TxnId, xmax: TxnId, snap: &Snapshot) -> UniqueSlotState {
        let st = self.state.read().unwrap();
        if Self::is_visible_locked(&st, xmin, xmax, snap) {
            return UniqueSlotState::Visible;
        }
        // Not visible in `snap`: check if it is live in another active txn or committed after `snap.read_ts`.
        match st.statuses.get(&xmin) {
            Some(TxnStatus::Active) => {
                // If the same active txn also deleted its own slot, ignore it.
                if xmax == xmin {
                    UniqueSlotState::Ignored
                } else {
                    UniqueSlotState::Concurrent(xmin)
                }
            }
            Some(TxnStatus::Committed(ts))
                if *ts > snap.read_ts || snap.active_txns.contains(&xmin) =>
            {
                if xmax.is_none() {
                    UniqueSlotState::Concurrent(xmin)
                } else {
                    match st.statuses.get(&xmax) {
                        Some(TxnStatus::Committed(_)) => UniqueSlotState::Ignored,
                        Some(TxnStatus::Active) | Some(TxnStatus::Aborted) | None => {
                            UniqueSlotState::Concurrent(xmin)
                        }
                    }
                }
            }
            _ => UniqueSlotState::Ignored,
        }
    }

    #[inline]
    fn is_visible_locked(
        st: &TxnManagerState,
        xmin: TxnId,
        xmax: TxnId,
        snap: &Snapshot,
    ) -> bool {
        // 1. Must be visibly created.
        let created = if !snap.own_txn_id.is_none() && xmin == snap.own_txn_id {
            true
        } else if snap.active_txns.contains(&xmin) {
            false
        } else {
            matches!(st.statuses.get(&xmin), Some(TxnStatus::Committed(ts)) if *ts <= snap.read_ts)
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
        match st.statuses.get(&xmax) {
            Some(TxnStatus::Committed(ts)) => *ts > snap.read_ts,
            Some(TxnStatus::Active) | Some(TxnStatus::Aborted) | None => true,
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
        match st.statuses.get(&xmax) {
            Some(TxnStatus::Aborted) | None => Ok(true),
            Some(TxnStatus::Active) => Err(Error::WriteConflict {
                row_id,
                holder: xmax,
            }),
            Some(TxnStatus::Committed(ts)) if *ts > snap.read_ts => Err(Error::WriteConflict {
                row_id,
                holder: xmax,
            }),
            Some(TxnStatus::Committed(_)) => Ok(false),
        }
    }

    /// Check if a slot `(xmin, xmax)` is permanently dead and safe to vacuum given `gc_horizon`.
    pub fn is_dead_slot(&self, xmin: TxnId, xmax: TxnId, gc_horizon: u64) -> bool {
        let st = self.state.read().unwrap();
        Self::is_dead_locked(&st, xmin, xmax, gc_horizon)
    }

    #[inline]
    fn is_dead_locked(st: &TxnManagerState, xmin: TxnId, xmax: TxnId, gc_horizon: u64) -> bool {
        // Creator aborted -> slot is immediately dead.
        if matches!(st.statuses.get(&xmin), Some(TxnStatus::Aborted)) {
            return true;
        }
        // Deleter committed strictly before the oldest active snapshot's read_ts -> dead.
        if !xmax.is_none()
            && matches!(st.statuses.get(&xmax), Some(TxnStatus::Committed(ts)) if *ts < gc_horizon)
        {
            return true;
        }
        false
    }

    /// Batch helper for vacuuming a PAX leaf page under a single read lock.
    pub fn dead_slot_predicate(&self, gc_horizon: u64) -> impl Fn(TxnId, TxnId) -> bool + '_ {
        move |xmin, xmax| self.is_dead_slot(xmin, xmax, gc_horizon)
    }

    /// Vectorized visibility mask generator for a PAX leaf page.
    /// Produces an Arrow `BooleanArray` mask + compact `SelectionVector` (`Vec<u16>`).
    pub fn build_visibility(&self, leaf: &PaxLeafRef<'_>, snap: &Snapshot) -> VisibilityMask {
        let cap = leaf.slot_capacity();
        let words = leaf.bitmap_words();
        let occ = leaf.occupancy_bitmap();
        let mut vis_bm = vec![0u64; words];
        let mut selection = Vec::with_capacity(leaf.occupied_count());

        // Fast path: all occupied slots are committed before snapshot and no deletes exist on page.
        let can_fast_path = leaf.active_delete_count() == 0
            && leaf.max_commit_ts() > 0
            && leaf.max_commit_ts() <= snap.read_ts
            && snap.active_txns.is_empty()
            && {
                let hints = leaf.xmin_hint_bitmap();
                occ.iter().zip(hints.iter()).all(|(&o, &h)| (o & h) == o)
            };

        if can_fast_path {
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
            let st = self.state.read().unwrap();
            let xmins = leaf.xmins();
            let xmaxs = leaf.xmaxs();
            for (word_idx, &w) in occ.iter().enumerate() {
                let mut word = w;
                let base = word_idx * 64;
                while word != 0 {
                    let slot = base + word.trailing_zeros() as usize;
                    if slot < cap
                        && Self::is_visible_locked(
                            &st,
                            TxnId(xmins[slot]),
                            TxnId(xmaxs[slot]),
                            snap,
                        )
                    {
                        bitmap_set(&mut vis_bm, slot);
                        selection.push(slot as u16);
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
        }
    }

    /// Storage-native DBSP delta extraction over `(from_ts, to_ts]`:
    /// - Slot whose `xmin` committed in `(from_ts, to_ts]` -> `+weight`
    /// - Slot whose `xmax` committed in `(from_ts, to_ts]` -> `-weight`
    /// - Slot where both `xmin` and `xmax` committed inside `(from_ts, to_ts]` -> cancels to `0`!
    pub fn build_diff_weights(
        &self,
        leaf: &PaxLeafRef<'_>,
        from_ts: u64,
        to_ts: u64,
    ) -> DiffSelection {
        let mut slots = Vec::new();
        let mut weights = Vec::new();
        if to_ts <= from_ts {
            return DiffSelection { slots, weights };
        }

        let st = self.state.read().unwrap();
        let occ = leaf.occupancy_bitmap();
        let cap = leaf.slot_capacity();
        let xmins = leaf.xmins();
        let xmaxs = leaf.xmaxs();

        for (word_idx, &w) in occ.iter().enumerate() {
            let mut word = w;
            let base = word_idx * 64;
            while word != 0 {
                let slot = base + word.trailing_zeros() as usize;
                if slot < cap {
                    let created_in = matches!(
                        st.statuses.get(&TxnId(xmins[slot])),
                        Some(TxnStatus::Committed(ts)) if *ts > from_ts && *ts <= to_ts
                    );
                    let deleted_in = !TxnId(xmaxs[slot]).is_none()
                        && matches!(
                            st.statuses.get(&TxnId(xmaxs[slot])),
                            Some(TxnStatus::Committed(ts)) if *ts > from_ts && *ts <= to_ts
                        );
                    let base_w = leaf.weight_at(slot);
                    let net_w = match (created_in, deleted_in) {
                        (true, false) => base_w,
                        (false, true) => -base_w,
                        _ => 0, // Outside window OR self-cancelling (+w - w = 0)
                    };
                    if net_w != 0 {
                        slots.push(slot as u32);
                        weights.push(net_w);
                    }
                }
                word &= word - 1;
            }
        }

        DiffSelection { slots, weights }
    }
}
