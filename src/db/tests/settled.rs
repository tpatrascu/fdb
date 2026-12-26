//! Checkpoints forget how transactions have ended if everybody sees the same. A transaction that
//! was rolled back and is forgotten too early would count as committed.
//!
//! In a debug build, `Outcomes` also remembers the ones that did not commit, and panics if one of
//! them is mistaken for a committed one. So every other test checks this as well.

use std::collections::BTreeSet;

use super::crash_copy::{copy_all_but_log, crash_copy};
use super::maintenance::{Fixture, Rng, Rows, add_batch, check_index, check_pages, config, read};
use super::*;
use crate::storage::disk::IoEvent;
use crate::{OwnedTransaction, PaxRangeCursor};

fn row(k: i64, v: &str) -> Vec<Value> {
    vec![Value::Int64(k), Value::VarChar(v.into())]
}

fn log_bytes(db: &Database) -> u64 {
    std::fs::metadata(db.dir().join("wal.log")).unwrap().len()
}

/// Transactions that the last checkpoint in the log lists.
fn listed_in_log(db: &Database) -> (usize, usize) {
    let (frames, _, _) = db.wal.read_all_frames().unwrap();
    let last = frames.iter().rev().find_map(|frame| match &frame.record {
        WalRecord::Checkpoint {
            committed_txns,
            aborted_txns,
            ..
        } => Some((committed_txns.len(), aborted_txns.len())),
        _ => None,
    });
    last.unwrap()
}

#[test]
fn past_transactions_take_no_room() {
    let fx = Fixture::new("past_transactions");
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 10, 5);
    let ids: Vec<u64> = rows.keys().copied().collect();
    let mut sizes = Vec::new();
    for count in [10, 3000] {
        for i in 0..count {
            let mut txn = fx.db.begin_txn();
            let id = ids[i % ids.len()];
            txn.update(a, RowId(id), &[(0, Value::Int64(i as i64))])
                .unwrap();
            if i % 3 == 0 {
                txn.abort().unwrap();
            } else {
                txn.commit().unwrap();
                rows.get_mut(&id).unwrap().0 = i as i64;
            }
        }
        assert!(fx.db.txn_mgr.listed_txns() >= count);
        fx.db.checkpoint().unwrap();
        assert_eq!(fx.db.txn_mgr.listed_txns(), 0);
        sizes.push(log_bytes(&fx.db));
    }
    assert_eq!(sizes[0], sizes[1]);
    let Fixture { dir, db } = fx;
    drop(db);
    let db = Arc::new(Database::open(&dir, config(false)).unwrap());
    assert_eq!(db.txn_mgr.listed_txns(), 0);
    assert_eq!(read(&db, a), rows);
    check_index(&db, a, &rows);
    Fixture { dir, db }.close();
}

/// Undoing its rows never happened, so every table can have some of them.
#[test]
fn a_transaction_cut_off_by_a_crash_stays_listed_until_every_table_is_clean() {
    let fx = Fixture::new("cut_off");
    let tables = [fx.table("a"), fx.table("b")];
    let mut rows = [Rows::new(), Rows::new()];
    for (table, rows) in tables.iter().zip(&mut rows) {
        fx.insert(*table, rows, 20, 5);
    }
    let mut open = fx.db.begin_txn();
    for (table, rows) in tables.iter().zip(&rows) {
        open.insert(*table, row(100, "never")).unwrap();
        let mut ids = rows.keys().map(|&id| RowId(id));
        assert!(open.delete(*table, ids.next().unwrap()).unwrap());
        (open.update(*table, ids.next().unwrap(), &[(0, Value::Int64(7))])).unwrap();
    }
    fx.db.wal.flush_sync().unwrap();
    // Its pages are on disk, and the log has a checkpoint that lists it as neither.
    fx.db.checkpoint().unwrap();
    let copy = fx.dir.with_extension("copy");
    let _ = std::fs::remove_dir_all(&copy);
    crash_copy(&fx.dir, &copy);
    drop(open);
    fx.close();

    let check = |db: &Database| {
        for (table, rows) in tables.iter().zip(&rows) {
            assert_eq!(read(db, *table), *rows);
            check_index(db, *table, rows);
        }
    };
    let open = || Database::open(&copy, config(false)).unwrap();
    let mut db = open();
    // It does not depend on when it was opened how often it is saved.
    for _ in 0..3 {
        check(&db);
        db.checkpoint().unwrap();
        assert_eq!(listed_in_log(&db), (0, 1));
        check(&db);
        drop(db);
        db = open();
    }
    // A vacuum that ended before it was opened again does not count.
    assert_eq!(db.vacuum(tables[0]).unwrap().slots_reclaimed, 2);
    db.checkpoint().unwrap();
    drop(db);
    let db = open();
    db.vacuum(tables[1]).unwrap();
    db.checkpoint().unwrap();
    assert_eq!(listed_in_log(&db), (0, 1));
    // Half of a vacuum does not either.
    db.vacuum(tables[0]).unwrap();
    // A table that is new cannot have rows of it.
    db.create_table("new", vec![ColumnDef::new("k", DataType::Int64, false)])
        .unwrap();
    db.checkpoint().unwrap();
    assert_eq!(listed_in_log(&db), (0, 0));
    check(&db);
    drop(db);
    let db = open();
    assert_eq!(db.txn_mgr.listed_txns(), 0);
    check(&db);
    drop(db);
    std::fs::remove_dir_all(&copy).unwrap();
}

/// The transaction has ended, but some of its versions are still there.
#[test]
fn a_rollback_that_failed_halfway_stays_listed_until_a_vacuum() {
    let mut config = config(false);
    config.group_commit.auto_flush_bytes = 4096;
    let fx = Fixture::with("failed_rollback", config);
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 200, 100);
    let mut left = 0;
    for skip in 0..12 {
        let mut txn = fx.db.begin_txn();
        for k in 0..100 {
            txn.insert(a, row(k, &"x".repeat(100))).unwrap();
        }
        for &id in rows.keys() {
            assert!(txn.delete(a, RowId(id)).unwrap());
        }
        let fail = failed_log_writes::fail_write(&fx.db.wal, skip);
        let result = txn.abort();
        fail.came();
        // It succeeds if only the entries of the index are left.
        if result.is_err() {
            // Checkpoints do not make it forgotten.
            for _ in 0..2 {
                fx.db.checkpoint().unwrap();
                left += fx.db.txn_mgr.listed_txns();
                assert_eq!(read(&fx.db, a), rows, "{skip}");
            }
            fx.db.vacuum(a).unwrap();
        }
        fx.db.checkpoint().unwrap();
        assert_eq!(fx.db.txn_mgr.listed_txns(), 0, "{skip}");
        assert_eq!(read(&fx.db, a), rows, "{skip}");
    }
    assert!(left > 0);
    fx.close();
}

/// A reader keeps what it needs, and later transactions with it.
#[test]
fn an_open_reader_holds_back_what_was_committed_since() {
    let fx = Fixture::new("reader_holds_back");
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 5, 5);
    fx.db.checkpoint().unwrap();
    let before = rows.clone();
    let mut reader = fx.db.begin_owned_txn();
    let id = *rows.keys().next().unwrap();
    for k in 0..3 {
        let mut txn = fx.db.begin_txn();
        txn.update(a, RowId(id), &[(0, Value::Int64(k))]).unwrap();
        txn.commit().unwrap();
        rows.get_mut(&id).unwrap().0 = k;
    }
    fx.db.checkpoint().unwrap();
    assert_eq!(listed_in_log(&fx.db), (3, 0));
    assert_eq!(read_at(&fx.db, a, &reader.inner.snapshot), before);
    assert_eq!(read(&fx.db, a), rows);
    let conflict = reader.update(a, RowId(id), &[(0, Value::Int64(9))]);
    assert!(
        matches!(conflict, Err(Error::WriteConflict { .. })),
        "{conflict:?}"
    );
    drop(reader);
    fx.db.checkpoint().unwrap();
    assert_eq!(listed_in_log(&fx.db), (0, 0));
    assert_eq!(read(&fx.db, a), rows);
    fx.close();
}

fn cursor<'a>(
    db: &'a Database,
    table: &'a TableHandle,
    snap: &'a Snapshot,
    config: PaxScanConfig,
) -> PaxRangeCursor<'a> {
    let all = RowId(0)..RowId(u64::MAX);
    PaxRangeCursor::new(&db.bp, &db.txn_mgr, table, all, None, true, snap, config)
}

fn read_at(db: &Database, table: TableId, snap: &Snapshot) -> Rows {
    let handle = db.get_table_handle(table).unwrap();
    let mut cursor = cursor(db, &handle, snap, PaxScanConfig::default());
    let mut rows = Rows::new();
    while let Some(batch) = cursor.next_batch().unwrap() {
        add_batch(&batch, &mut rows);
    }
    rows
}

type State = [Rows; 2];

/// What one transaction has changed: the row after it, `None` if it is deleted.
type Changes = Vec<(usize, u64, Option<(i64, String)>)>;

fn apply(state: &mut State, changes: &Changes) {
    for (table, id, new) in changes {
        match new {
            Some(row) => state[*table].insert(*id, row.clone()),
            None => state[*table].remove(id),
        };
    }
}

/// The files at one write or sync.
#[derive(Default)]
struct Moment {
    /// How many more to wait for.
    wait: u64,
    only_synced: bool,
    synced_log: usize,
    /// The latest commit that had returned.
    committed: u64,
    files: Option<(Vec<u8>, Vec<u8>, u64)>,
}

struct Run {
    rng: Rng,
    tables: [TableId; 2],
    /// Keys of the second table are unique.
    next_key: i64,
    counts: BTreeMap<&'static str, usize>,
}

impl Run {
    fn count(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }

    /// Change a few rows that nobody else is changing.
    fn write(
        &mut self,
        txn: &mut OwnedTransaction,
        state: &State,
        locked: &BTreeSet<(usize, u64)>,
    ) -> Changes {
        let mut changes = Changes::new();
        let mut mine: State = state.clone();
        for _ in 0..1 + self.rng.below(12) {
            let t = self.rng.below(2) as usize;
            let k = if t == 0 {
                self.rng.below(20) as i64
            } else {
                self.next_key += 1;
                self.next_key
            };
            let width = [3, 40, 700, 9000][(self.rng.below(12) as usize).saturating_sub(8)];
            let v = format!("{k:0width$}");
            let free: Vec<u64> = (mine[t].keys().copied())
                .filter(|&id| !locked.contains(&(t, id)))
                .collect();
            // The same few rows again and again.
            let picked = free.get(self.rng.below(12) as usize).copied();
            let (id, new) = match (picked, self.rng.below(6)) {
                (Some(id), 0) => {
                    assert!(txn.delete(self.tables[t], RowId(id)).unwrap());
                    (id, None)
                }
                (Some(id), 1..5) => {
                    let new: Vec<_> = row(k, &v).into_iter().enumerate().collect();
                    assert!(txn.update(self.tables[t], RowId(id), &new).unwrap());
                    (id, Some((k, v)))
                }
                _ => {
                    let id = txn.insert(self.tables[t], row(k, &v)).unwrap();
                    (id.0, Some((k, v)))
                }
            };
            changes.push((t, id, new));
            apply(&mut mine, &changes[changes.len() - 1..].to_vec());
        }
        changes
    }

    /// The state of a reader that has been open for a while, and what it may change.
    fn end_reader(
        &mut self,
        db: &Database,
        mut reader: OwnedTransaction,
        seen: &State,
        now: &State,
    ) {
        for (t, table) in self.tables.into_iter().enumerate() {
            assert_eq!(read_at(db, table, &reader.inner.snapshot), seen[t]);
            // Whatever has changed since is a conflict, and it finds out by row, not by scan.
            for (&id, old) in seen[t].iter().take(8) {
                let found = reader.get(table, RowId(id)).unwrap().unwrap();
                assert_eq!(found.values, row(old.0, &old.1));
            }
        }
        let picked = (seen[0].keys().nth(self.rng.below(6) as usize)).copied();
        if let Some(id) = picked
            && now[0].get(&id) != seen[0].get(&id)
        {
            self.count("conflict");
            let result = reader.update(self.tables[0], RowId(id), &[(0, Value::Int64(0))]);
            assert!(
                matches!(result, Err(Error::WriteConflict { .. })),
                "{result:?}"
            );
        }
        reader.abort().unwrap();
    }

    /// Open the database, change it, and leave it closed or as after a crash. `states` are the ones
    /// that it can have, each with its commit. Returns those for the next time.
    fn live(
        &mut self,
        dir: &Path,
        states: &mut BTreeMap<u64, State>,
        unknown: &mut Option<Changes>,
    ) {
        let sync = self.rng.below(2) == 0;
        let mut config = config(sync);
        config.group_commit.auto_flush_bytes = 4096;
        config.buffer_pool_pages = 64;
        config.hint_sweeper.enabled = self.rng.below(3) == 0;
        let db = Arc::new(Database::open(dir, config).unwrap());
        check_pages(&db);
        let opened = db.committed_ts();
        let (_, state) = states
            .range(..=opened)
            .next_back()
            .expect("a commit is missing");
        let mut state = state.clone();
        let found = self.tables.map(|table| read(&db, table));
        if let Some(changes) = unknown.take()
            && found != state
        {
            apply(&mut state, &changes);
            self.count("unknown that was committed");
        }
        assert_eq!(found, state);
        for t in 0..2 {
            check_index(&db, self.tables[t], &state[t]);
        }
        *states = BTreeMap::from([(opened, state.clone())]);

        let moment = Arc::new(Mutex::new(Moment {
            wait: 5 + self.rng.below(700),
            only_synced: self.rng.below(2) == 0,
            synced_log: log_bytes(&db) as usize,
            committed: opened,
            files: None,
        }));
        let observer: crate::storage::disk::IoObserver = {
            let (moment, dir) = (Arc::clone(&moment), dir.to_owned());
            Arc::new(move |event| {
                let mut moment = moment.lock().unwrap();
                if matches!(event, IoEvent::LogSynced | IoEvent::LogReplaced) {
                    let len = std::fs::metadata(dir.join("wal.log")).unwrap().len();
                    moment.synced_log = len as usize;
                }
                if moment.files.is_none() && moment.wait == 0 {
                    // First the data, because it needs what the log has by then.
                    let data = std::fs::read(dir.join("data.pax")).unwrap();
                    let mut log = std::fs::read(dir.join("wal.log")).unwrap();
                    if moment.only_synced {
                        log.truncate(moment.synced_log);
                    }
                    moment.files = Some((data, log, moment.committed));
                }
                moment.wait = moment.wait.saturating_sub(1);
            })
        };
        *db.disk.test_observer.lock().unwrap() = Some(Arc::clone(&observer));
        *db.wal.test_observer.lock().unwrap() = Some(observer);

        {
            let handles = self.tables.map(|table| db.get_table_handle(table).unwrap());
            let mut readers: Vec<(OwnedTransaction, State)> = Vec::new();
            let mut writers: Vec<(OwnedTransaction, Changes)> = Vec::new();
            let mut scans: Vec<(PaxRangeCursor<'_>, Rows, Rows)> = Vec::new();
            let mut locked = BTreeSet::new();
            for _ in 0..150 {
                match self.rng.below(100) {
                    0..8 if readers.len() < 4 => {
                        readers.push((db.begin_owned_txn(), state.clone()));
                    }
                    8..16 if !readers.is_empty() => {
                        let at = self.rng.below(readers.len() as u64) as usize;
                        let (reader, seen) = readers.swap_remove(at);
                        self.end_reader(&db, reader, &seen, &state);
                    }
                    // Without a transaction, as when a view is filled.
                    16..20 if scans.len() < 2 => {
                        let t = self.rng.below(2) as usize;
                        let snap = db.txn_mgr.snapshot_at(db.committed_ts());
                        let config = PaxScanConfig {
                            cursor_chunk_leaves: 1,
                            target_batch_size: 8,
                            ..PaxScanConfig::default()
                        };
                        let cursor = cursor(&db, &handles[t], Box::leak(Box::new(snap)), config);
                        scans.push((cursor, Rows::new(), state[t].clone()));
                    }
                    20..30 if !scans.is_empty() => {
                        let at = self.rng.below(scans.len() as u64) as usize;
                        let mut ended = false;
                        for _ in 0..self.rng.below(12) {
                            let (cursor, seen, expected) = &mut scans[at];
                            match cursor.next_batch().unwrap() {
                                Some(batch) => add_batch(&batch, seen),
                                None => {
                                    assert_eq!(seen, expected);
                                    ended = true;
                                    break;
                                }
                            }
                        }
                        if ended {
                            self.count("scan");
                            scans.swap_remove(at);
                        }
                    }
                    30..42 => {
                        let table = self.tables[self.rng.below(2) as usize];
                        let pages = 1 + self.rng.below(12) as usize;
                        db.vacuum_step(table, pages).unwrap();
                    }
                    42..52 => {
                        db.checkpoint().unwrap();
                        let alone = readers.is_empty() && writers.is_empty() && scans.is_empty();
                        self.count(if alone {
                            "checkpoint"
                        } else {
                            "checkpoint next to others"
                        });
                    }
                    52..55 if writers.is_empty() => {
                        let unique = self.rng.below(2) == 0;
                        let table = self.tables[usize::from(unique)];
                        // It can only be dropped while no transaction is open.
                        if !db
                            .catalog
                            .read()
                            .unwrap()
                            .index_ids_by_name
                            .contains_key("built")
                        {
                            db.create_index("built", table, vec![0], unique).unwrap();
                            self.count("index");
                        } else if readers.is_empty() && unknown.is_none() {
                            db.drop_index("built").unwrap();
                        }
                    }
                    55..63 if !writers.is_empty() => {
                        let at = self.rng.below(writers.len() as u64) as usize;
                        let (writer, changes) = writers.swap_remove(at);
                        for (t, id, _) in &changes {
                            locked.remove(&(*t, *id));
                        }
                        if self.rng.below(2) == 0 {
                            writer.abort().unwrap();
                        } else {
                            let ts = writer.commit().unwrap();
                            apply(&mut state, &changes);
                            states.insert(ts, state.clone());
                            moment.lock().unwrap().committed = ts;
                        }
                    }
                    _ => {
                        let mut txn = db.begin_owned_txn();
                        let changes = self.write(&mut txn, &state, &locked);
                        match self.rng.below(24) {
                            0..5 => txn.abort().unwrap(),
                            // Undoing it fails, so that some of its versions stay.
                            5..8 => {
                                let skip = self.rng.below(4) as usize;
                                let fail = failed_log_writes::fail_write(&db.wal, skip);
                                let result = txn.abort();
                                if fail.came() {
                                    self.count("failed rollback");
                                } else {
                                    result.unwrap();
                                }
                            }
                            8..11 if writers.len() < 2 => {
                                locked.extend(changes.iter().map(|(t, id, _)| (*t, *id)));
                                writers.push((txn, changes));
                            }
                            // Neither the commit nor taking it back is certain to be on disk.
                            11 if sync && unknown.is_none() => {
                                let failed = || Err(std::io::Error::other("injected"));
                                // Only after failed writes, one can go on.
                                let is_final = self.rng.below(3) == 0;
                                if is_final {
                                    *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(failed));
                                } else {
                                    let wal = Arc::clone(&db.wal);
                                    *db.wal.test_write_hook.lock().unwrap() =
                                        Some(Box::new(move || {
                                            *wal.test_write_hook.lock().unwrap() =
                                                Some(Box::new(failed));
                                            failed()
                                        }));
                                }
                                let result = txn.commit();
                                *db.wal.test_write_hook.lock().unwrap() = None;
                                assert!(
                                    matches!(result, Err(Error::CommitOutcomeUnknown { .. })),
                                    "{result:?}"
                                );
                                self.count("unknown");
                                locked.extend(changes.iter().map(|(t, id, _)| (*t, *id)));
                                *unknown = Some(changes);
                                if is_final {
                                    self.count("failed sync");
                                    break;
                                }
                            }
                            _ => {
                                let ts = txn.commit().unwrap();
                                apply(&mut state, &changes);
                                states.insert(ts, state.clone());
                                moment.lock().unwrap().committed = ts;
                            }
                        }
                    }
                }
            }
            for (reader, seen) in readers {
                self.end_reader(&db, reader, &seen, &state);
            }
            for (mut cursor, mut seen, expected) in scans {
                while let Some(batch) = cursor.next_batch().unwrap() {
                    add_batch(&batch, &mut seen);
                }
                assert_eq!(seen, expected);
            }
            assert_eq!(self.tables.map(|table| read(&db, table)), state);
        }

        *db.disk.test_observer.lock().unwrap() = None;
        *db.wal.test_observer.lock().unwrap() = None;
        let files = moment.lock().unwrap().files.take();
        if let Some((data, log, committed)) = files
            && self.rng.below(4) != 0
        {
            self.count("crash");
            if !sync {
                // The last ones may be missing, but no more than that.
            } else {
                states.retain(|&ts, _| ts >= committed);
            }
            let copy = dir.with_extension("copy");
            let _ = std::fs::remove_dir_all(&copy);
            copy_all_but_log(dir, &copy, &mut || {});
            std::fs::write(copy.join("data.pax"), data).unwrap();
            std::fs::write(copy.join("wal.log"), log).unwrap();
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
            std::fs::rename(copy, dir).unwrap();
            return;
        }
        if unknown.is_none() {
            // Now nothing is left that anybody could need.
            for table in self.tables {
                while !db.vacuum_step(table, 100).unwrap().done {}
                db.vacuum(table).unwrap();
            }
            db.checkpoint().unwrap();
            assert_eq!(db.txn_mgr.listed_txns(), 0);
            assert_eq!(self.tables.map(|table| read(&db, table)), state);
            self.count("clean end");
        }
    }
}

fn random_history(seed: u64) -> BTreeMap<&'static str, usize> {
    let fx = Fixture::new(&format!("settled_{seed}"));
    let tables = [fx.table("a"), fx.table("b")];
    (fx.db.create_index("b_unique", tables[1], vec![0], true)).unwrap();
    let mut run = Run {
        rng: Rng(seed),
        tables,
        next_key: 0,
        counts: BTreeMap::new(),
    };
    let mut states = BTreeMap::from([(0, State::default())]);
    let mut unknown = None;
    let Fixture { dir, db } = fx;
    drop(db);
    for _ in 0..6 {
        run.live(&dir, &mut states, &mut unknown);
    }
    std::fs::remove_dir_all(&dir).unwrap();
    run.counts
}

/// `FDB_SETTLED_RUNS` and `FDB_SETTLED_SEED` make longer runs.
#[test]
fn random_histories_agree_with_a_model_while_transactions_are_forgotten() {
    let env = |name, default| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let first: u64 = env("FDB_SETTLED_SEED", 1);
    let end = first + env("FDB_SETTLED_RUNS", 12);
    let next = AtomicU64::new(first);
    let counts = Mutex::new(BTreeMap::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, AtomicOrdering::Relaxed);
                    if seed >= end {
                        break;
                    }
                    let run = catch_unwind(|| random_history(seed));
                    let run = run.unwrap_or_else(|e| {
                        eprintln!("seed {seed}");
                        std::panic::resume_unwind(e)
                    });
                    let mut counts = counts.lock().unwrap();
                    for (what, n) in run {
                        *counts.entry(what).or_insert(0) += n;
                    }
                }
            });
        }
    });
    let counts = counts.into_inner().unwrap();
    println!("{counts:?}");
    for what in [
        "conflict",
        "scan",
        "checkpoint",
        "checkpoint next to others",
        "index",
        "failed rollback",
        "unknown",
        "failed sync",
        "crash",
        "clean end",
    ] {
        assert!(counts.contains_key(what), "no {what}: {counts:?}");
    }
}
