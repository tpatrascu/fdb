//! How each transaction has ended, as far as this still makes a difference.
//!
//! Almost all transactions have committed long ago, and everybody sees what they have written. One
//! number stands for all of these: **a transaction below [`Outcomes::settled_before`] has committed
//! and is visible to everybody, unless it is listed.** So a transaction that was rolled back must
//! stay listed as long as somebody can come across one of its row versions. If it were forgotten
//! too early, they would count as committed.
//!
//! Nothing outside of this file can see the list. [`Outcomes::get`] is the only way to ask.

use std::collections::HashMap;
#[cfg(debug_assertions)]
use std::collections::HashSet;

use crate::types::{Lsn, TxnId};
use crate::wal::recovery::RecoveredTxnStatus;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnStatus {
    Active,
    Committed {
        commit_ts: u64,
        commit_lsn: Lsn,
    },
    /// Committed, before every snapshot that is open or yet to come. When exactly is forgotten, but
    /// not after [`Outcomes::settled_ts`].
    Settled,
    /// Rolled back, or it never wrote anything.
    Aborted,
}

#[derive(Debug, Clone, Copy)]
enum Entry {
    Active,
    Committed {
        commit_ts: u64,
        commit_lsn: Lsn,
    },
    /// Rolled back, and some versions can still be there. The vacuums from this one on remove them.
    Left {
        vacuum: u64,
    },
    /// Rolled back, and no page has a version anymore. A reader can have a copy of a page that did,
    /// but only if it began before this transaction.
    Gone {
        until: TxnId,
    },
}

/// What [`Outcomes::settle`] has to know about those who read.
pub(super) struct Readers {
    /// The oldest transaction that is active, or was when a read without a transaction began.
    /// Otherwise the next one.
    pub oldest_txn: TxnId,
    /// The oldest state that somebody reads.
    pub oldest_ts: u64,
}

pub(super) struct Outcomes {
    settled_before: TxnId,
    settled_ts: u64,
    listed: HashMap<TxnId, Entry>,
    /// Vacuums that have begun, of any table.
    vacuums: u64,
    /// All that did not commit, to check that none of them counts as settled.
    #[cfg(debug_assertions)]
    not_committed: HashSet<TxnId>,
}

impl Outcomes {
    /// No commit is later than `committed_head`.
    pub fn new(
        settled_before: TxnId,
        committed_head: u64,
        recovered: HashMap<TxnId, RecoveredTxnStatus>,
    ) -> Self {
        #[cfg(debug_assertions)]
        let not_committed = recovered
            .iter()
            .filter(|(_, status)| matches!(status, RecoveredTxnStatus::Aborted))
            .map(|(&id, _)| id)
            .collect();
        let entry = |status| match status {
            RecoveredTxnStatus::Committed(commit_ts) => Entry::Committed {
                commit_ts,
                commit_lsn: Lsn::ZERO,
            },
            RecoveredTxnStatus::Aborted => Entry::Left { vacuum: 1 },
        };
        Self {
            settled_before,
            settled_ts: committed_head,
            listed: (recovered.into_iter())
                .map(|(id, status)| (id, entry(status)))
                .collect(),
            vacuums: 0,
            #[cfg(debug_assertions)]
            not_committed,
        }
    }

    pub fn get(&self, id: TxnId) -> TxnStatus {
        match self.listed.get(&id) {
            Some(Entry::Active) => TxnStatus::Active,
            Some(&Entry::Committed {
                commit_ts,
                commit_lsn,
            }) => TxnStatus::Committed {
                commit_ts,
                commit_lsn,
            },
            Some(Entry::Left { .. } | Entry::Gone { .. }) => TxnStatus::Aborted,
            None if id.is_none() || id >= self.settled_before => TxnStatus::Aborted,
            None => {
                #[cfg(debug_assertions)]
                assert!(
                    !self.not_committed.contains(&id),
                    "{id:?} was not committed, but was forgotten while it had versions"
                );
                TxnStatus::Settled
            }
        }
    }

    pub fn settled_before(&self) -> TxnId {
        self.settled_before
    }

    /// No settled transaction has committed later.
    pub fn settled_ts(&self) -> u64 {
        self.settled_ts
    }

    pub fn begin(&mut self, id: TxnId) {
        self.listed.insert(id, Entry::Active);
    }

    pub fn commit(&mut self, id: TxnId, commit_ts: u64, commit_lsn: Lsn) {
        let entry = Entry::Committed {
            commit_ts,
            commit_lsn,
        };
        self.listed.insert(id, entry);
    }

    /// It is rolled back, but its versions are still there.
    pub fn abort(&mut self, id: TxnId) {
        self.record_not_committed(id);
        let vacuum = self.vacuums + 1;
        self.listed.insert(id, Entry::Left { vacuum });
    }

    /// The rollback has removed all versions. Transactions from `next` on have not begun yet.
    pub fn versions_removed(&mut self, id: TxnId, next: TxnId) {
        if let Some(entry @ Entry::Left { .. }) = self.listed.get_mut(&id) {
            *entry = Entry::Gone { until: next };
        }
    }

    /// It has ended and has never written a version.
    pub fn end_without_writes(&mut self, id: TxnId) {
        self.record_not_committed(id);
        self.listed.remove(&id);
    }

    fn record_not_committed(&mut self, _id: TxnId) {
        #[cfg(debug_assertions)]
        self.not_committed.insert(_id);
    }

    /// The number of a vacuum that begins now. If it cleans a whole table, no version is left there
    /// of the transactions that were rolled back before it.
    pub fn begin_vacuum(&mut self) -> u64 {
        self.vacuums += 1;
        self.vacuums
    }

    /// The vacuum that every table needs until all rolled back transactions can be forgotten.
    pub fn needed_vacuum(&self) -> Option<u64> {
        let needed = self.listed.values().filter_map(|entry| match entry {
            Entry::Left { vacuum } => Some(*vacuum),
            _ => None,
        });
        needed.max()
    }

    /// Forget what nobody needs anymore. Vacuum `vacuumed` or a later one has cleaned every table,
    /// and transactions from `next` on have not begun yet.
    pub fn settle(&mut self, readers: &Readers, vacuumed: u64, next: TxnId) {
        let mut settled_before = readers.oldest_txn;
        for (&id, entry) in &mut self.listed {
            match entry {
                Entry::Active => settled_before = settled_before.min(id),
                Entry::Committed { commit_ts, .. } if *commit_ts > readers.oldest_ts => {
                    settled_before = settled_before.min(id);
                }
                Entry::Left { vacuum } if *vacuum <= vacuumed => {
                    *entry = Entry::Gone { until: next };
                }
                _ => {}
            }
        }
        self.settled_before = settled_before.max(self.settled_before);
        let (settled_before, settled_ts) = (self.settled_before, &mut self.settled_ts);
        self.listed.retain(|&id, entry| match entry {
            Entry::Committed { commit_ts, .. } if id < settled_before => {
                *settled_ts = (*settled_ts).max(*commit_ts);
                false
            }
            Entry::Gone { until } => *until > readers.oldest_txn,
            _ => true,
        });
        self.listed.shrink_to(2 * self.listed.len());
    }

    pub fn len(&self) -> usize {
        self.listed.len()
    }

    /// Those that a checkpoint has to list: committed with the time, and rolled back.
    pub fn ended(&self) -> (Vec<(TxnId, u64)>, Vec<TxnId>) {
        let (mut committed, mut aborted) = (Vec::new(), Vec::new());
        for (&id, entry) in &self.listed {
            match entry {
                Entry::Committed { commit_ts, .. } => committed.push((id, *commit_ts)),
                Entry::Left { .. } | Entry::Gone { .. } => aborted.push(id),
                Entry::Active => {}
            }
        }
        (committed, aborted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn readers(oldest_txn: u64, oldest_ts: u64) -> Readers {
        Readers {
            oldest_txn: TxnId(oldest_txn),
            oldest_ts,
        }
    }

    /// Transactions 1 to 3: committed at 1, rolled back, and committed at 2.
    fn three() -> Outcomes {
        let mut outcomes = Outcomes::new(TxnId(1), 0, HashMap::new());
        for id in 1..=3 {
            outcomes.begin(TxnId(id));
        }
        outcomes.commit(TxnId(1), 1, Lsn(5));
        outcomes.abort(TxnId(2));
        outcomes.commit(TxnId(3), 2, Lsn(6));
        outcomes
    }

    #[test]
    fn a_missing_entry_means_committed_only_before_the_limit() {
        let mut outcomes = three();
        outcomes.versions_removed(TxnId(2), TxnId(4));
        outcomes.settle(&readers(4, 2), 0, TxnId(4));
        assert_eq!(outcomes.len(), 0);
        assert_eq!(
            (outcomes.settled_before(), outcomes.settled_ts()),
            (TxnId(4), 2)
        );
        assert_eq!(outcomes.get(TxnId(1)), TxnStatus::Settled);
        assert_eq!(outcomes.get(TxnId(3)), TxnStatus::Settled);
        assert_eq!(outcomes.get(TxnId(4)), TxnStatus::Aborted);
        // It marks a version that nobody has deleted.
        assert_eq!(outcomes.get(TxnId::NONE), TxnStatus::Aborted);
    }

    #[test]
    fn a_rollback_is_kept_while_a_reader_may_have_a_copy_of_its_pages() {
        let mut outcomes = three();
        // Transaction 5 has begun before the versions were removed.
        outcomes.versions_removed(TxnId(2), TxnId(6));
        outcomes.settle(&readers(5, 2), 0, TxnId(8));
        assert_eq!(outcomes.settled_before(), TxnId(5));
        assert_eq!(outcomes.get(TxnId(2)), TxnStatus::Aborted);
        outcomes.settle(&readers(6, 2), 0, TxnId(8));
        assert_eq!(outcomes.len(), 0);
    }

    #[test]
    fn a_rollback_that_left_versions_is_kept_until_a_later_vacuum() {
        let mut outcomes = Outcomes::new(TxnId(1), 0, HashMap::new());
        let before = outcomes.begin_vacuum();
        outcomes.begin(TxnId(1));
        outcomes.abort(TxnId(1));
        outcomes.settle(&readers(2, 0), before, TxnId(2));
        assert_eq!(outcomes.get(TxnId(1)), TxnStatus::Aborted);
        let after = outcomes.begin_vacuum();
        assert_eq!(outcomes.needed_vacuum(), Some(after));
        outcomes.settle(&readers(2, 0), after, TxnId(2));
        assert_eq!((outcomes.len(), outcomes.needed_vacuum()), (0, None));
    }

    #[test]
    fn a_commit_is_kept_while_an_older_state_is_read() {
        let mut outcomes = three();
        outcomes.settle(&readers(4, 1), 0, TxnId(4));
        assert_eq!(outcomes.settled_before(), TxnId(3));
        assert_eq!(outcomes.get(TxnId(1)), TxnStatus::Settled);
        assert!(matches!(
            outcomes.get(TxnId(3)),
            TxnStatus::Committed { commit_ts: 2, .. }
        ));
        // An older reader cannot come back, and must not move the limit back.
        outcomes.settle(&readers(2, 0), 0, TxnId(4));
        assert_eq!(outcomes.settled_before(), TxnId(3));
    }
}
