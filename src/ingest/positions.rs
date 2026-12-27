//! Durable positions by name.
//!
//! A position says how far a numbered input was applied. It commits in the same transaction as the
//! rows of that input, so after a crash both exist or neither does.
//!
//! Ingest streams and subscriptions share the names, see [`SUBSCRIPTION_PREFIX`].
//!
//! The positions are the rows of [`TableId::POSITIONS`], a system table that is created on first
//! use. It has no index: only `VACUUM` removes dead index entries, so each change of a position
//! would be slower than the one before. Instead, the table is read once and [`Positions`] keeps
//! the current `RowId` of every name.
//!
//! A change deletes the row and inserts a new one. An update in place would keep all versions on
//! one leaf. Queries that began at many different commits can fill it, and then writes fail with
//! `PageVersionChainFull`.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::db::{Database, OwnedTransaction, TxnOps};
use crate::error::{Error, Result};
use crate::types::{ColumnDef, DataType, RowId, TableId, TableSchema, Value};

/// Changes of positions between two vacuums of the table.
const CHANGES_PER_VACUUM: u64 = 100_000;
/// Longest name in bytes. Every page size stores a value of this length without overflow pages.
const MAX_NAME_LEN: usize = 255;
/// The names of the positions of subscriptions start with this, the names of streams must not.
pub(super) const SUBSCRIPTION_PREFIX: char = '\0';
/// How often [`retry_conflicts`] tries again.
const MAX_RETRIES: u32 = 8;

/// The positions of a database.
#[derive(Default)]
pub(crate) struct Positions {
    /// `None` until the table was read. Locked while a name is added or removed, which keeps names
    /// unique. Lock order: this map, then a [`Position`].
    by_name: Mutex<Option<BTreeMap<String, Arc<Position>>>>,
    changes: AtomicU64,
}

/// One named position. Its lock is held while a transaction changes it, so the state always agrees
/// with the last commit.
pub(crate) struct Position {
    state: Mutex<State>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PositionValue {
    /// How often the position was opened.
    pub(crate) epoch: u64,
    pub(crate) number: u64,
    /// A commit by which `number` was reached. It is the exact one unless the database was
    /// reopened since.
    pub(crate) as_of_commit_ts: u64,
}

#[derive(Debug, Clone, Copy)]
enum State {
    At(RowId, PositionValue),
    Dropped,
    /// A commit is in progress, or nobody knows whether it succeeded.
    Unknown,
}

/// Locks here protect values that are replaced as a whole, so a panic leaves nothing half done.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Run a transaction again if it conflicts with a concurrent one.
pub(super) fn retry_conflicts<T>(mut run: impl FnMut() -> Result<T>) -> Result<T> {
    let mut retries = 0;
    loop {
        match run() {
            Err(Error::WriteConflict { .. } | Error::CdcConsumerRaced { .. })
                if retries < MAX_RETRIES =>
            {
                // The other transaction has often committed already. If not, give it time.
                if retries > 0 {
                    std::thread::sleep(Duration::from_millis(1 << (retries - 1)));
                }
                retries += 1;
            }
            result => return result,
        }
    }
}

impl State {
    /// The current row, or `None` if the position was dropped.
    fn current(&self) -> Result<Option<(RowId, PositionValue)>> {
        match *self {
            State::At(row_id, value) => Ok(Some((row_id, value))),
            State::Dropped => Ok(None),
            State::Unknown => Err(Error::RecoveryRequired(crate::error::RecoveryCause::Table(
                TableId::POSITIONS,
            ))),
        }
    }
}

impl Position {
    /// The current value, or `None` if the position was dropped.
    pub(crate) fn get(&self) -> Result<Option<PositionValue>> {
        Ok(lock(&self.state).current()?.map(|(_, value)| value))
    }

    /// Run `apply` in a new transaction and commit it together with the position it returns.
    ///
    /// `apply` gets the current value, or `None` if the position was dropped. If it returns `None`
    /// or fails, nothing is committed. After a conflict with a concurrent transaction, it runs
    /// again with a new snapshot.
    ///
    /// Returns the commit timestamp, or `None` if there was nothing to commit. After
    /// [`Error::CommittedWithDegradedCdc`] the position has advanced.
    pub(crate) fn advance(
        &self,
        name: &str,
        db: &Arc<Database>,
        mut apply: impl FnMut(&mut OwnedTransaction, Option<PositionValue>) -> Result<Option<u64>>,
    ) -> Result<Option<u64>> {
        let mut state = lock(&self.state);
        let result = retry_conflicts(|| Self::try_advance(&mut state, name, db, &mut apply));
        drop(state);
        if matches!(
            result,
            Ok(Some(_)) | Err(Error::CommittedWithDegradedCdc { .. })
        ) {
            db.count_position_change();
        }
        result
    }

    fn try_advance(
        state: &mut State,
        name: &str,
        db: &Arc<Database>,
        apply: &mut impl FnMut(&mut OwnedTransaction, Option<PositionValue>) -> Result<Option<u64>>,
    ) -> Result<Option<u64>> {
        let current = state.current()?;
        let mut txn = db.begin_owned_txn();
        // The stored row decides, not the copy in memory.
        let stored = match current {
            Some((row_id, value)) => match txn.get_system(TableId::POSITIONS, row_id)? {
                Some(row) => {
                    let (_, epoch, number) = decode(row.values)?;
                    Some(PositionValue {
                        epoch,
                        number,
                        ..value
                    })
                }
                None => None,
            },
            None => None,
        };
        let number = apply(&mut txn, stored)?;
        let (Some(number), Some((row_id, _)), Some(stored)) = (number, current, stored) else {
            txn.finish_readonly()?;
            return Ok(None);
        };
        store(txn, state, Some(row_id), name, stored.epoch, number, None).map(Some)
    }
}

/// Replace the row `old` in `txn` by the new values and commit. The number was reached with this
/// commit, unless `reached` names an earlier one.
fn store<D: Deref<Target = Database>>(
    mut txn: TxnOps<D>,
    state: &mut State,
    old: Option<RowId>,
    name: &str,
    epoch: u64,
    number: u64,
    reached: Option<u64>,
) -> Result<u64> {
    if let Some(old) = old {
        delete(&mut txn, old)?;
    }
    let row = vec![
        Value::VarChar(name.into()),
        Value::Int64(epoch as i64),
        Value::Int64(number as i64),
    ];
    let row_id = txn.insert_system(TableId::POSITIONS, row)?;
    commit(txn, state, |commit_ts| {
        let value = PositionValue {
            epoch,
            number,
            as_of_commit_ts: reached.unwrap_or(commit_ts),
        };
        State::At(row_id, value)
    })
}

fn delete<D: Deref<Target = Database>>(txn: &mut TxnOps<D>, row_id: RowId) -> Result<()> {
    if txn.delete_system(TableId::POSITIONS, row_id)? {
        return Ok(());
    }
    Err(corrupt("a stored position disappeared"))
}

/// Commit and set `state` to `new` if that succeeded.
fn commit<D: Deref<Target = Database>>(
    txn: TxnOps<D>,
    state: &mut State,
    new: impl FnOnce(u64) -> State,
) -> Result<u64> {
    // Stays if the commit panics.
    let old = std::mem::replace(state, State::Unknown);
    let result = txn.commit();
    match &result {
        Ok(commit_ts) | Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => {
            *state = new(*commit_ts);
        }
        Err(Error::CommitOutcomeUnknown { .. }) => {}
        Err(_) => *state = old,
    }
    result
}

fn corrupt(reason: &str) -> Error {
    Error::InvalidSchema(format!("table of positions: {reason}"))
}

/// The name, epoch and number of a row.
fn decode(row: Vec<Value>) -> Result<(String, u64, u64)> {
    match <[Value; 3]>::try_from(row) {
        Ok(
            [
                Value::VarChar(name),
                Value::Int64(epoch),
                Value::Int64(number),
            ],
        ) => Ok((name, epoch as u64, number as u64)),
        _ => Err(corrupt("unexpected columns")),
    }
}

impl Database {
    /// Open the position `name`, which starts at 0, and increment its epoch. Returns the new epoch.
    pub(crate) fn open_position(&self, name: &str) -> Result<(Arc<Position>, u64)> {
        if name.is_empty() || name.len() > MAX_NAME_LEN {
            return Err(Error::Unsupported(format!(
                "a stream name must have 1 to {MAX_NAME_LEN} bytes"
            )));
        }
        let mut by_name = lock(&self.positions().by_name);
        if !self.system_table_exists(TableId::POSITIONS) {
            self.create_system_table(TableSchema {
                table_id: TableId::POSITIONS,
                name: "fdb_positions".into(),
                version: 1,
                columns: vec![
                    ColumnDef::new("name", DataType::VarChar, false),
                    ColumnDef::new("epoch", DataType::Int64, false),
                    ColumnDef::new("position", DataType::Int64, false),
                ],
            })?;
        }
        let by_name = self.load_positions(&mut by_name)?;
        let position = by_name.get(name).cloned().unwrap_or_else(|| {
            Arc::new(Position {
                state: Mutex::new(State::Dropped),
            })
        });
        let mut state = lock(&position.state);
        let (old, value) = state.current()?.unzip();
        let epoch = value.map_or(0, |value| value.epoch) + 1;
        let number = value.map_or(0, |value| value.number);
        let reached = value.map(|value| value.as_of_commit_ts);
        let txn = self.begin_txn();
        let stored = store(txn, &mut state, old, name, epoch, number, reached);
        // Also after an unknown outcome, so that the name is not used again before a reopen.
        if !matches!(*state, State::Dropped) {
            by_name.insert(name.into(), Arc::clone(&position));
        }
        drop(state);
        stored?;
        self.count_position_change();
        Ok((position, epoch))
    }

    /// Remove the position `name`. Returns `false` if it does not exist.
    pub(crate) fn drop_position(&self, name: &str) -> Result<bool> {
        let mut by_name = lock(&self.positions().by_name);
        let by_name = self.load_positions(&mut by_name)?;
        let Some(position) = by_name.get(name).cloned() else {
            return Ok(false);
        };
        let mut state = lock(&position.state);
        if let Some((row_id, _)) = state.current()? {
            let mut txn = self.begin_txn();
            delete(&mut txn, row_id)?;
            let committed = commit(txn, &mut state, |_| State::Dropped);
            if matches!(*state, State::Dropped) {
                by_name.remove(name);
            }
            committed?;
            self.count_position_change();
        }
        Ok(true)
    }

    /// The value of the position `name`, or `None` if it does not exist.
    pub(crate) fn position_value(&self, name: &str) -> Result<Option<PositionValue>> {
        let mut by_name = lock(&self.positions().by_name);
        match self.load_positions(&mut by_name)?.get(name) {
            Some(position) => position.get(),
            None => Ok(None),
        }
    }

    /// The positions whose names `select` accepts, ordered by name. Waits for a change of one of
    /// them that is in progress, but not for others.
    pub(crate) fn list_positions(
        &self,
        select: impl Fn(&str) -> bool,
    ) -> Result<Vec<(String, PositionValue)>> {
        let mut by_name = lock(&self.positions().by_name);
        let mut positions = Vec::new();
        for (name, position) in self.load_positions(&mut by_name)? {
            if select(name)
                && let Some(value) = position.get()?
            {
                positions.push((name.clone(), value));
            }
        }
        Ok(positions)
    }

    /// Read the table on first use.
    fn load_positions<'a>(
        &self,
        by_name: &'a mut Option<BTreeMap<String, Arc<Position>>>,
    ) -> Result<&'a mut BTreeMap<String, Arc<Position>>> {
        if by_name.is_none() {
            let mut loaded = BTreeMap::new();
            if self.system_table_exists(TableId::POSITIONS) {
                self.vacuum_positions();
                let txn = self.begin_txn();
                for row_id in txn.system_row_ids(TableId::POSITIONS)? {
                    let row = txn.get_system(TableId::POSITIONS, row_id)?;
                    let row = row.ok_or_else(|| corrupt("a row disappeared"))?;
                    let (name, epoch, number) = decode(row.values)?;
                    let value = PositionValue {
                        epoch,
                        number,
                        as_of_commit_ts: txn.read_ts(),
                    };
                    let state = Mutex::new(State::At(row_id, value));
                    if loaded.insert(name, Arc::new(Position { state })).is_some() {
                        return Err(corrupt("a name exists twice"));
                    }
                }
            }
            *by_name = Some(loaded);
        }
        Ok(by_name.as_mut().expect("loaded above"))
    }

    fn count_position_change(&self) {
        let before = self.positions().changes.fetch_add(1, Ordering::Relaxed);
        if (before + 1).is_multiple_of(CHANGES_PER_VACUUM) {
            self.vacuum_positions();
        }
    }

    /// A failure must not hide that a position was changed or prevent it from being read. The next
    /// vacuum tries again.
    fn vacuum_positions(&self) {
        let _ = self.vacuum_system_table(TableId::POSITIONS);
    }
}
