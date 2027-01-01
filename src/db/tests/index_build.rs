//! `CREATE INDEX` while others write.
//!
//! Most tests write from the hook of the build, so on its thread. That is deterministic, and it
//! proves that the build holds no lock at these steps.

use super::crash_copy::crash_copy;
use super::maintenance::{Fixture, Recorder, Rng, Rows, check_index, check_pages, config, read};
use super::*;
use crate::db::index_build::BuildStep::{self, *};
use crate::index::{index_insert_sorted, index_lookup_prefix};
use crate::page::index_page::{IndexInternalRef, IndexLeafRef};
use crate::{CancelToken, SqlResult, SqlSession};

/// Memory for the entries of a leaf or a few, so that small tables need several portions.
const SMALL: usize = 8 << 10;

type Step<'a> = &'a mut (dyn FnMut(BuildStep) + Send);

/// Create an index and call `step` at every step. Has only [`SMALL`] memory if nothing else was set.
fn build(
    db: &Database,
    name: &str,
    table: TableId,
    columns: &[usize],
    unique: bool,
    step: Step<'_>,
) -> Result<IndexId> {
    let _hook = hook(db, step);
    (db.test_index_build_memory.lock().unwrap()).get_or_insert(SMALL);
    db.create_index(name, table, columns.to_vec(), unique)
}

struct Unhook<'a>(&'a Database);

impl Drop for Unhook<'_> {
    fn drop(&mut self) {
        *self.0.test_index_build_hook.lock().unwrap() = None;
    }
}

/// Call `step` at every step of a build until the result is dropped.
fn hook<'a>(db: &'a Database, step: Step<'a>) -> Unhook<'a> {
    // SAFETY: the hook is removed before `'a` ends, and it is only cloned during a call of
    // `create_index`, which all tests here make on the thread that holds `Unhook` or join before.
    let step: Step<'static> = unsafe { std::mem::transmute(step) };
    let step = Mutex::new(step);
    *db.test_index_build_hook.lock().unwrap() =
        Some(Arc::new(move |at| (step.lock().unwrap())(at)));
    Unhook(db)
}

fn row(k: i64, v: impl ToString) -> Vec<Value> {
    vec![Value::Int64(k), Value::VarChar(v.to_string())]
}

/// Check that an index has exactly the entries of the rows, once `VACUUM` has removed all others.
/// No transaction may be open.
fn check_entries(db: &Database, table: TableId, index: IndexId) {
    // Twice, because the first one may start in the middle.
    for _ in 0..2 {
        while !db.vacuum_step(table, 100).unwrap().done {}
    }
    check_exact_entries(db, table, index);
}

/// Check that an index has exactly the entries of the rows. No transaction may be open.
fn check_exact_entries(db: &Database, table: TableId, index: IndexId) {
    let handle = db.get_index_handle(index).unwrap();
    let mut expected: Vec<_> = (read(db, table).into_iter())
        .map(|(id, (k, v))| {
            let values = row(k, v);
            let columns = &handle.def.column_indices;
            encode_row_index_entry(&values, columns, RowId(id), 8192).unwrap()
        })
        .collect();
    expected.sort();
    let found = entries(db, index);
    assert!(found == expected, "{} != {}", found.len(), expected.len());
}

fn entries(db: &Database, index: IndexId) -> Vec<Vec<u8>> {
    let handle = db.get_index_handle(index).unwrap();
    let mut found = Vec::new();
    let mut cursor = IndexRangeCursor::new(&[]);
    while let Some(entries) = cursor.next_keys(&db.bp, &handle, None, 256).unwrap() {
        found.extend(entries);
    }
    found
}

fn duplicates(rows: &Rows) -> usize {
    let keys: HashSet<_> = rows.values().map(|(k, _)| k).collect();
    rows.len() - keys.len()
}

fn no_trace(db: &Database, name: &str) {
    assert_eq!(check_pages(db).1, 0);
    let catalog = db.catalog.read().unwrap();
    assert!(catalog.building.is_empty());
    assert!(catalog.abandoned.is_empty());
    assert!(!catalog.index_ids_by_name.contains_key(name));
}

#[test]
fn an_index_built_under_random_writes_equals_one_built_alone() {
    let mut results = [0, 0];
    for seed in 1..=24 {
        println!("seed {seed}");
        let unique = seed % 2 == 0;
        let mut rng = Rng(seed);
        let fx = Fixture::new(&format!("index_random_{seed}"));
        let (db, t) = (&fx.db, fx.table("t"));
        // A portion for each leaf, for a few leaves, or for all.
        *db.test_index_build_memory.lock().unwrap() = Some([1, SMALL, 1 << 20][seed as usize % 3]);
        // Now and then a key is written twice.
        let keys = if unique { 60_000 } else { 200 };
        let mut txns: Vec<OwnedTransaction> = Vec::new();
        let mut last = 0;
        let mut now = None;
        let mut writes = |steps: u64, ends: Option<TxnId>, rng: &mut Rng| {
            if let Some(id) = ends {
                let at = txns.iter().position(|txn| txn.txn_id() == id).unwrap();
                let txn = txns.swap_remove(at);
                match rng.below(2) {
                    0 => drop(txn.commit().unwrap()),
                    _ => txn.abort().unwrap(),
                }
            }
            for _ in 0..steps {
                if txns.len() < 4 {
                    txns.push(db.begin_owned_txn());
                }
                let at = rng.below(txns.len() as u64) as usize;
                let id = RowId(rng.below(last + 1));
                let k = rng.below(keys) as i64;
                let v = "v".repeat(rng.below(300) as usize);
                let txn = &mut txns[at];
                let done = match rng.below(24) {
                    0..=8 => txn.insert(t, row(k, v)).map(|id| last = last.max(id.0)),
                    9..=12 => txn.update(t, id, &[(0, Value::Int64(k))]).map(drop),
                    13..=15 => txn.update(t, id, &[(1, Value::VarChar(v))]).map(drop),
                    16..=18 => txn.delete(t, id).map(drop),
                    19 => txns.swap_remove(at).commit().map(drop),
                    20 => txns.swap_remove(at).abort(),
                    21 => db.checkpoint().map(drop),
                    _ => db.vacuum_step(t, 1 + rng.below(9) as usize).map(drop),
                };
                match done {
                    Ok(()) | Err(Error::UniqueViolation { .. }) => {}
                    Err(Error::WriteConflict { .. }) => txns.swap_remove(at).abort().unwrap(),
                    Err(e) => panic!("{e}"),
                }
            }
        };
        writes(700, None, &mut rng);
        let mut steps = 0;
        let built = build(db, "new", t, &[0], unique, &mut |step| {
            steps += 1;
            match step {
                Waiting(txn) => writes(0, Some(txn), &mut rng),
                Unregistered => now = Some(read(db, t)),
                _ => {
                    let count = rng.below(12);
                    writes(count, None, &mut rng);
                }
            }
        });
        assert!(steps >= 4);
        writes(100, None, &mut rng);
        for txn in txns {
            txn.commit().unwrap();
        }
        match built {
            Ok(index) => {
                results[0] += 1;
                if unique {
                    assert_eq!(duplicates(&read(db, t)), 0);
                }
                check_entries(db, t, index);
                let again = db.create_index("again", t, vec![0], unique).unwrap();
                check_entries(db, t, again);
                assert_eq!(check_pages(db).1, 0);
            }
            Err(Error::UniqueViolation { .. }) => {
                results[1] += 1;
                assert!(duplicates(&now.unwrap()) > 0);
                no_trace(db, "new");
            }
            Err(e) => panic!("{e}"),
        }
        fx.close();
    }
    println!("{results:?} built and refused");
    assert!(results[0] > 12 && results[1] > 0, "{results:?}");
}

/// Two transactions want the key 7 in every order of their writes, their ends and the steps of the
/// build.
#[test]
fn no_order_of_two_writers_and_the_build_lets_a_key_in_twice() {
    #[derive(Debug, Clone, Copy)]
    enum Write {
        Insert,
        /// Change its own row to the key.
        Take,
        /// Delete the row that has the key.
        Delete,
        /// Give the row that has the key another one.
        Give,
        /// Change another column of the row that has the key.
        Keep,
    }
    use Write::*;
    /// The first step is before the build, and the last one after it.
    const STEPS: [BuildStep; 4] = [Registered, Filled, Enforced, Checked];
    const LAST: usize = STEPS.len() + 1;
    #[derive(Debug, Clone, Copy)]
    struct Plan {
        write: Write,
        at: usize,
        end: usize,
        commit: bool,
    }
    /// What happens now.
    enum Now {
        Step(usize),
        /// The build waits for this one.
        End(TxnId),
    }

    let mut plans = Vec::new();
    for write in [Insert, Take, Delete, Give, Keep] {
        for at in 0..=LAST {
            for end in at..=LAST {
                for commit in [true, false] {
                    plans.push(Plan {
                        write,
                        at,
                        end,
                        commit,
                    });
                }
            }
        }
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let counts: [AtomicU64; 4] = Default::default();
    let count = |i: usize| counts[i].fetch_add(1, AtomicOrdering::Relaxed);
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let (plans, next, count) = (&plans, &next, &count);
            scope.spawn(move || {
                let fx = Fixture::new(&format!("index_orders_{worker}"));
                let (db, t) = (&fx.db, fx.table("t"));
                // Rows in leaves of their own before those that the writers change.
                let mut others = HashSet::new();
                *db.test_index_build_memory.lock().unwrap() = Some(1);
                let mut txn = db.begin_txn();
                for k in 1_000..1_060 {
                    let id = txn.insert(t, row(k, "v".repeat(200))).unwrap();
                    others.insert(id.0);
                }
                txn.commit().unwrap();
                let mut portions = 0;
                while let Some(first) = plans.get(next.fetch_add(1, AtomicOrdering::Relaxed)) {
                    for second in plans {
                        // Who is first matters only if both do something at the same step.
                        let same_step = [first.at, first.end]
                            .iter()
                            .any(|step| [second.at, second.end].contains(step));
                        if !same_step && std::ptr::from_ref(second) < std::ptr::from_ref(first) {
                            continue;
                        }
                        let context = format!("{first:?}, {second:?}");
                        let mut txn = db.begin_txn();
                        let ids = [1, 7, 20, 30].map(|k| txn.insert(t, row(k, "")).unwrap());
                        txn.commit().unwrap();
                        let mut open = [0, 1].map(|_| Some(db.begin_owned_txn()));
                        let mut act = |now: Now| {
                            for (i, plan) in [first, second].into_iter().enumerate() {
                                let Some(txn) = &mut open[i] else { continue };
                                let set = |k| [(0, Value::Int64(k))];
                                let write = matches!(now, Now::Step(step) if step == plan.at);
                                let done = match plan.write {
                                    _ if !write => Ok(()),
                                    Insert => txn.insert(t, row(7, "")).map(drop),
                                    Take => txn.update(t, ids[2 + i], &set(7)).map(drop),
                                    Delete => txn.delete(t, ids[1]).map(drop),
                                    Give => txn.update(t, ids[1], &set(100 + i as i64)).map(drop),
                                    Keep => {
                                        let set = [(1, Value::VarChar("w".into()))];
                                        txn.update(t, ids[1], &set).map(drop)
                                    }
                                };
                                let ends = match now {
                                    Now::Step(step) => step == plan.end,
                                    Now::End(id) => txn.txn_id() == id,
                                };
                                match done {
                                    Ok(()) if !ends => {}
                                    Ok(()) if plan.commit => {
                                        open[i].take().unwrap().commit().unwrap();
                                    }
                                    Ok(()) => open[i].take().unwrap().abort().unwrap(),
                                    Err(
                                        Error::UniqueViolation { .. } | Error::WriteConflict { .. },
                                    ) => {
                                        count(0);
                                        open[i].take().unwrap().abort().unwrap();
                                    }
                                    Err(e) => panic!("{context}: {e}"),
                                }
                            }
                        };
                        act(Now::Step(0));
                        let mut at_failure = None;
                        let built = build(db, "new", t, &[0], true, &mut |step| match step {
                            Waiting(txn) => {
                                count(1);
                                act(Now::End(txn));
                            }
                            Unregistered => at_failure = Some(duplicates(&read(db, t))),
                            Sorted => portions += 1,
                            step => {
                                if let Some(at) = STEPS.iter().position(|s| *s == step) {
                                    act(Now::Step(at + 1));
                                }
                            }
                        });
                        // After a failure, the writers have not done all steps.
                        for step in 0..=LAST {
                            if built.is_ok() == (step == LAST) {
                                act(Now::Step(step));
                            }
                        }
                        act(Now::Step(LAST));
                        let rows = read(db, t);
                        match built {
                            Ok(index) => {
                                count(2);
                                assert_eq!(duplicates(&rows), 0, "{context}");
                                let handle = db.get_index_handle(index).unwrap();
                                for (&id, (k, _)) in &rows {
                                    let key = encode_key_prefix(&[Value::Int64(*k)]);
                                    let found = index_lookup_prefix(&db.bp, &handle, &key).unwrap();
                                    assert!(found.contains(&RowId(id)), "{context}: {k}");
                                }
                                db.drop_index("new").unwrap();
                            }
                            Err(Error::UniqueViolation { .. }) => {
                                count(3);
                                assert!(at_failure.unwrap() > 0, "{context}");
                            }
                            Err(e) => panic!("{context}: {e}"),
                        }
                        let mut txn = db.begin_txn();
                        for id in rows.into_keys().filter(|id| !others.contains(id)) {
                            txn.delete(t, RowId(id)).unwrap();
                        }
                        txn.commit().unwrap();
                        while !db.vacuum_step(t, 100).unwrap().done {}
                        assert!(std::mem::take(&mut portions) > 1);
                    }
                    db.checkpoint().unwrap();
                }
                no_trace(db, "new");
                fx.close();
            });
        }
    });
    let counts = counts.map(AtomicU64::into_inner);
    println!("writers refused, waits, built, refused: {counts:?}");
    assert!(counts.iter().all(|&n| n > 100), "{counts:?}");
}

/// The log names a page twice: as free, and then as one of the build. Only the later one counts.
#[test]
fn a_crash_loses_no_page_that_was_freed_before_the_build() {
    let fx = Fixture::with("index_crash_reuse", config(true));
    let (db, t, other) = (&fx.db, fx.table("t"), fx.table("other"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 900, 60);
    fx.insert(other, &mut Rows::new(), 900, 60);
    db.checkpoint().unwrap();
    db.drop_table("other").unwrap();
    let pages = db.disk.alloc_state().0;
    let copy = fx.dir.with_extension("crash");
    let mut batches = 0;
    build(db, "new", t, &[1, 0], false, &mut |step| {
        if matches!(step, BatchFilled) {
            batches += 1;
            if batches == 3 {
                db.wal.flush_sync().unwrap();
                crash_copy(&fx.dir, &copy);
            }
        }
    })
    .unwrap();
    assert_eq!(db.disk.alloc_state().0, pages, "pages are not reused");
    let crashed = Database::open(&copy, config(false)).unwrap();
    assert!(crashed.index_by_name("new").is_err());
    assert_eq!(read(&crashed, t), rows);
    assert_eq!(check_pages(&crashed).1, 0, "lost pages");
    drop(crashed);
    std::fs::remove_dir_all(&copy).unwrap();
    fx.close();
}

/// The log says that the build has taken a page before it has the first image of it. If the power
/// fails in between, the page still has the contents of an index of another table.
#[test]
fn a_log_that_ends_anywhere_in_a_build_opens_although_the_pages_were_those_of_another_table() {
    let fx = Fixture::with("index_cut_log", config(true));
    let (db, t, other) = (&fx.db, fx.table("t"), fx.table("other"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 900, 60);
    fx.insert(other, &mut Rows::new(), 900, 60);
    db.checkpoint().unwrap();
    // Nothing was synced since but the log.
    let base = fx.dir.with_extension("base");
    let _ = std::fs::remove_dir_all(&base);
    crash_copy(&fx.dir, &base);
    let kept = std::fs::metadata(base.join("wal.log")).unwrap().len();

    db.drop_index("other_k").unwrap();
    let pages = db.disk.alloc_state().0;
    build(db, "new", t, &[1, 0], false, &mut |_| {}).unwrap();
    assert!(db.disk.alloc_state().0 < pages + 20, "pages are not reused");
    db.wal.flush_sync().unwrap();

    let mut ends = Vec::new();
    let mut frames = db.wal.frame_iter().unwrap();
    while let Some(frame) = frames.next_frame().unwrap() {
        if frame.byte_offset >= kept {
            ends.push(frame.byte_offset);
        }
    }
    let log = std::fs::read(fx.dir.join("wal.log")).unwrap();
    assert!(ends.len() > 15, "{}", ends.len());
    let copy = fx.dir.with_extension("cut");
    for end in ends {
        let _ = std::fs::remove_dir_all(&copy);
        crash_copy(&base, &copy);
        std::fs::write(copy.join("wal.log"), &log[..end as usize]).unwrap();
        let crashed = Database::open(&copy, config(false))
            .unwrap_or_else(|err| panic!("the log ends at {end}: {err}"));
        assert_eq!(read(&crashed, t), rows);
        assert_eq!(check_pages(&crashed).1, 0, "lost pages with a log of {end}");
    }
    std::fs::remove_dir_all(&copy).unwrap();
    std::fs::remove_dir_all(&base).unwrap();
    fx.close();
}

/// Crash during a build that fails, and during one that uses its pages again, with checkpoints and
/// commits in between.
#[test]
fn a_crash_at_any_moment_of_a_build_leaves_a_whole_index_or_none_and_loses_no_page() {
    let fx = Fixture::with("index_crash", config(true));
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 900, 60);
    db.checkpoint().unwrap();
    // The rows, and whether the index exists.
    let recorder = Recorder::start(&fx, (rows.clone(), false));
    let commit = |rows: &mut Rows, k: i64| {
        let mut txn = db.begin_txn();
        let id = txn.insert(t, row(k, "x")).unwrap();
        rows.insert(id.0, (k, "x".into()));
        txn.commit().unwrap();
        recorder.committed((rows.clone(), false));
    };

    // Two rows get the key 5.
    commit(&mut rows, 5);
    let mut batches = 0;
    let failed = build(db, "new", t, &[0], true, &mut |step| match step {
        BatchFilled => {
            batches += 1;
            if batches == 3 {
                assert!(db.checkpoint_with_outcome().unwrap().wal_truncated);
                commit(&mut rows, 1_000);
            }
        }
        Unregistered => {
            db.checkpoint().unwrap();
            commit(&mut rows, 1_001);
        }
        _ => {}
    });
    assert!(matches!(failed, Err(Error::UniqueViolation { .. })));
    no_trace(db, "new");
    db.checkpoint().unwrap();

    let pages = db.disk.alloc_state().0;
    batches = 0;
    build(db, "new", t, &[1, 0], false, &mut |step| match step {
        BatchFilled => {
            batches += 1;
            if batches % 4 == 2 {
                commit(&mut rows, 1_010 + batches);
                db.checkpoint().unwrap();
            }
        }
        Filled => commit(&mut rows, 1_100),
        _ => {}
    })
    .unwrap();
    assert!(db.disk.alloc_state().0 < pages + 20, "pages are not reused");
    recorder.committed((rows.clone(), true));
    db.checkpoint().unwrap();

    let with_index = AtomicU64::new(0);
    let count = recorder.crash_everywhere(&fx, |db, expected, _| {
        let found = read(db, t);
        let index = db.index_by_name("new").ok();
        // One more commit may be on disk, or the finished index.
        assert!(
            (expected.iter().take(2))
                .any(|(rows, built)| *rows == found && (*built == index.is_some())),
            "{} rows, {index:?}",
            found.len()
        );
        check_index(db, t, &found);
        if let Some(index) = index {
            with_index.fetch_add(1, AtomicOrdering::Relaxed);
            check_entries(db, t, index.index_id);
        } else {
            let index = db.create_index("new", t, vec![1, 0], false).unwrap();
            check_entries(db, t, index);
        }
        assert_eq!(check_pages(db).1, 0);
    });
    let with_index = with_index.into_inner() as usize;
    println!("{with_index} of {count} with the index");
    assert!(with_index > 2 && count > with_index + 40);
    fx.close();
}

#[test]
fn a_build_that_is_cancelled_at_any_step_leaves_no_trace() {
    let fx = Fixture::new("index_cancel");
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 1_000, 60);
    let mut sql = SqlSession::new(Arc::clone(db));
    let mut cancelled = Vec::new();
    for at in 0.. {
        let token = CancelToken::new();
        sql.set_cancel_token(Some(token.clone()));
        let mut steps = 0;
        let mut cancelled_at = None;
        *db.test_index_build_memory.lock().unwrap() = Some(SMALL);
        // It waits for this one in the end.
        let mut writer = db.begin_owned_txn();
        writer.insert(t, row(5, "x")).unwrap();
        let mut writer = Some(writer);
        let done = {
            let mut step = |step| {
                if step == Unregistered {
                    return;
                }
                if steps == at {
                    cancelled_at = Some(step);
                    token.cancel();
                } else if matches!(step, Waiting(_)) {
                    writer.take().unwrap().abort().unwrap();
                }
                steps += 1;
            };
            let _hook = hook(db, &mut step);
            sql.execute("CREATE UNIQUE INDEX new ON t (k)")
        };
        if let Some(writer) = writer {
            // It has written to an index that is gone.
            writer.abort().unwrap();
        }
        let Some(step) = cancelled_at else {
            done.unwrap();
            break;
        };
        assert!(matches!(done, Err(Error::Cancelled)), "{step:?}: {done:?}");
        no_trace(db, "new");
        db.checkpoint().unwrap();
        cancelled.push(step);
    }
    let waiting = |step: &BuildStep| matches!(step, Waiting(_));
    assert!(cancelled.iter().any(waiting), "{cancelled:?}");
    for step in [
        Registered,
        LeafRead,
        Sorted,
        BatchFilled,
        Filled,
        Enforced,
        Checked,
    ] {
        assert!(cancelled.contains(&step), "{step:?}");
    }
    let portions = cancelled.iter().filter(|step| **step == Sorted).count();
    assert!(portions > 2, "{portions}");
    check_entries(db, t, db.index_by_name("new").unwrap().index_id);
    drop(sql);
    fx.close();
}

#[test]
fn a_panic_in_a_build_leaves_no_trace() {
    let fx = Fixture::new("index_panic");
    let (db, t) = (&fx.db, fx.table("t"));
    fx.insert(t, &mut Rows::new(), 100, 60);
    *db.test_index_build_hook.lock().unwrap() =
        Some(Arc::new(|step| assert_ne!(step, Filled, "on purpose")));
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.create_index("new", t, vec![0], false)
    }));
    assert!(result.is_err());
    *db.test_index_build_hook.lock().unwrap() = None;
    no_trace(db, "new");
    let index = db.create_index("new", t, vec![0], false).unwrap();
    check_entries(db, t, index);
    fx.close();
}

#[test]
fn schema_changes_that_a_build_cannot_survive_are_refused() {
    let fx = Fixture::new("index_refused");
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 300, 60);
    let mut sql = SqlSession::new(Arc::clone(db));
    let mut refused = |sql_text: &str| {
        let error = sql.execute(sql_text).unwrap_err();
        assert!(
            matches!(&error, Error::IndexBeingBuilt { index, .. } if index == "new"),
            "{sql_text}: {error}"
        );
    };
    let mut other = SqlSession::new(Arc::clone(db));
    let index = build(db, "new", t, &[0], true, &mut |step| {
        if matches!(step, Registered | Filled | Enforced | Checked) {
            for sql_text in [
                "DROP TABLE t",
                "ALTER TABLE t ADD COLUMN c BIGINT",
                "ALTER TABLE t RENAME TO u",
                "CREATE INDEX new ON t (v)",
                "CREATE TABLE w (a BIGINT NOT NULL, CONSTRAINT new UNIQUE (a))",
            ] {
                refused(sql_text);
            }
            // Nobody knows the index yet.
            assert!(matches!(
                db.index_by_name("new"),
                Err(Error::IndexNotFound(_))
            ));
            assert!(matches!(db.drop_index("new"), Err(Error::IndexNotFound(_))));
            assert_eq!(db.list_indexes(t).unwrap().len(), 1);
            // Others can be created and dropped.
            db.create_table("other", vec![ColumnDef::new("a", DataType::Int64, false)])
                .unwrap();
            db.drop_table("other").unwrap();
        }
        if step == Filled {
            // Row by row, as if a view read the table.
            assert!(!db.truncate_unwatched_table("t", t).unwrap());
            other.execute("TRUNCATE TABLE t").unwrap();
        }
    })
    .unwrap();
    assert!(read(db, t).is_empty());
    check_entries(db, t, index);
    db.drop_table("t").unwrap();
    drop((sql, other));
    fx.close();
}

#[test]
fn a_transaction_that_began_before_the_index_still_sees_all_duplicates() {
    let fx = Fixture::new("index_old_snapshot");
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 300, 20);
    fx.insert(t, &mut rows, 10, 20);
    let queries = [
        "SELECT COUNT(*) FROM (SELECT DISTINCT k FROM t) AS d",
        "SELECT COUNT(*) FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k) AS d WHERE c = 2",
        "SELECT COUNT(*) FROM t WHERE k = 5",
        "SELECT COUNT(*) FROM t AS a JOIN t AS b ON a.k = b.k",
    ];
    let run = |sql: &mut SqlSession| {
        queries.map(|q| match sql.execute(q).unwrap() {
            SqlResult::Query { rows, .. } => match rows[0][0] {
                Value::Int64(n) => n,
                _ => panic!("{rows:?}"),
            },
            other => panic!("{other:?}"),
        })
    };
    let mut old = SqlSession::new(Arc::clone(db));
    old.execute("BEGIN").unwrap();
    let expected = [300, 10, 2, 330];
    assert_eq!(run(&mut old), expected);
    fx.delete(t, &mut rows, |id| id > 300);
    db.create_index("new", t, vec![0], true).unwrap();
    let mut new = SqlSession::new(Arc::clone(db));
    assert_eq!(run(&mut new), [300, 0, 1, 300]);
    assert_eq!(run(&mut old), expected);

    // A plan from outside the transaction may rely on the index.
    let text = "SELECT DISTINCT k FROM t WHERE k = 5";
    let prepared = new.prepare(text).unwrap();
    let session = SqlSession::new(Arc::clone(db));
    let own = session.prepare(text).unwrap();
    assert!(own.planned().unique_from > 0 && prepared.planned().unique_from > 0);
    // The transaction plans for itself, and the others keep the plan that relies on the index.
    let all = "SELECT DISTINCT k FROM t WHERE v <> $1";
    let shared = new.prepare(all).unwrap();
    let distinct = |s: &mut SqlSession| {
        let result = s.execute_prepared(&shared, &[Value::VarChar("none".into())]);
        let SqlResult::Query { rows, .. } = result.unwrap() else {
            panic!("not a query");
        };
        rows.len()
    };
    let plan = shared.planned();
    assert_eq!(distinct(&mut old), 300);
    let stream = old.execute_prepared_stream(&shared, &[Value::VarChar("none".into())]);
    let rows_of_stream: usize = stream.unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rows_of_stream, 300);
    assert!(Arc::ptr_eq(&plan, &shared.planned()));
    assert_eq!(distinct(&mut new), 300);
    assert!(Arc::ptr_eq(&plan, &shared.planned()));
    old.execute("COMMIT").unwrap();
    old.execute_prepared(&prepared, &[]).unwrap();
    assert_eq!(run(&mut old), [300, 0, 1, 300]);
    drop((old, new, session));
    fx.close();
}

/// The plan was chosen before the index was dropped, and the snapshot is taken after that.
#[test]
fn a_unique_index_that_is_dropped_just_before_the_snapshot_is_noticed() {
    let fx = Fixture::new("index_drop_before_snapshot");
    let db = &fx.db;
    let mut sql = SqlSession::new(Arc::clone(db));
    sql.execute_batch(
        "CREATE TABLE d (k BIGINT NOT NULL, v BIGINT); CREATE TABLE copy (k BIGINT);
         INSERT INTO d VALUES (1, 7), (2, 7)",
    )
    .unwrap();
    let query = "SELECT DISTINCT k FROM d WHERE v = $1";
    let statements = [query.to_string(), format!("INSERT INTO copy {query}")];
    for (round, text) in statements.iter().chain([&statements[0]]).enumerate() {
        sql.execute("DELETE FROM d WHERE _row_id > 2").unwrap();
        sql.execute("CREATE UNIQUE INDEX d_k ON d (k)").unwrap();
        let prepared = sql.prepare(text).unwrap();
        assert!(!prepared.plan().explain().contains("Distinct"));
        let other = Arc::clone(db);
        *db.test_before_snapshot_hook.lock().unwrap() = Some(Box::new(move || {
            let mut other = SqlSession::new(other);
            other
                .execute_batch("DROP INDEX d_k; INSERT INTO d VALUES (1, 7)")
                .unwrap();
        }));
        let params = [Value::Int64(7)];
        let rows = if round == 2 {
            let stream = sql.execute_prepared_stream(&prepared, &params).unwrap();
            stream.map(|batch| batch.unwrap().num_rows()).sum::<usize>()
        } else {
            match sql.execute_prepared(&prepared, &params).unwrap() {
                SqlResult::Query { rows, .. } => rows.len(),
                SqlResult::Mutation { rows_affected } => rows_affected as usize,
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(rows, 2, "{text}");
        assert!(db.test_before_snapshot_hook.lock().unwrap().is_none());
    }
    drop(sql);
    fx.close();
}

/// Then the query has run already, and the table exists.
#[test]
fn a_table_gets_its_rows_if_an_index_is_dropped_just_before_they_are_inserted() {
    let fx = Fixture::new("index_drop_before_insert");
    let db = &fx.db;
    let mut sql = SqlSession::new(Arc::clone(db));
    sql.execute_batch("CREATE TABLE src (k BIGINT); INSERT INTO src VALUES (1), (2)")
        .unwrap();
    for text in [
        "CREATE TABLE IF NOT EXISTS copy AS SELECT k FROM src",
        "CREATE TABLE copy AS SELECT k FROM src",
        "SELECT k INTO copy FROM src",
    ] {
        sql.execute("CREATE INDEX src_k ON src (k)").unwrap();
        let other = Arc::clone(db);
        let set = |hook| *db.test_before_snapshot_hook.lock().unwrap() = Some(hook);
        set(Box::new(move || {
            let db = Arc::clone(&other);
            let drop_index = move || {
                let mut other = SqlSession::new(other);
                other.execute("DROP INDEX src_k").unwrap();
            };
            *db.test_before_snapshot_hook.lock().unwrap() = Some(Box::new(drop_index));
        }));
        sql.execute(text).unwrap();
        assert!(!db.index_exists("src_k"), "{text}");
        let SqlResult::Query { rows, .. } = sql.execute("SELECT k FROM copy").unwrap() else {
            panic!("{text}");
        };
        assert_eq!(rows.len(), 2, "{text}");
        sql.execute("DROP TABLE copy").unwrap();
    }
    drop(sql);
    fx.close();
}

#[test]
fn a_build_waits_only_for_transactions_that_decide_about_a_duplicate() {
    let fx = Fixture::new("index_wait");
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 300, 20);
    let reader = db.begin_owned_txn();
    let mut others = db.begin_owned_txn();
    others.insert(t, row(1_000, "")).unwrap();
    others
        .update(t, RowId(3), &[(1, Value::VarChar("w".into()))])
        .unwrap();
    let mut index = build(db, "new", t, &[0], true, &mut |step| {
        assert!(!matches!(step, Waiting(_)));
    })
    .unwrap();
    others.commit().unwrap();
    drop(reader);
    check_entries(db, t, index);

    // It frees the key, or takes it.
    for (commit, frees) in [(true, true), (false, true), (true, false), (false, false)] {
        db.drop_index("new").unwrap();
        let mut setup = db.begin_txn();
        let extra = frees.then(|| setup.insert(t, row(5, "extra")).unwrap());
        setup.commit().unwrap();
        let mut writer = db.begin_owned_txn();
        let id = match extra {
            Some(id) => {
                writer.delete(t, id).unwrap();
                id
            }
            None => writer.insert(t, row(5, "extra")).unwrap(),
        };
        let writer_id = writer.txn_id();
        let mut writer = Some(writer);
        let mut waited = 0;
        let result = build(db, "new", t, &[0], true, &mut |step| {
            if let Waiting(txn) = step {
                assert_eq!(txn, writer_id);
                waited += 1;
                match commit {
                    true => drop(writer.take().unwrap().commit().unwrap()),
                    false => writer.take().unwrap().abort().unwrap(),
                }
            }
        });
        assert_eq!(waited, 1);
        assert_eq!(result.is_ok(), commit == frees, "{commit} {frees}");
        index = match result {
            Ok(index) => index,
            Err(err) => {
                assert!(matches!(err, Error::UniqueViolation { .. }), "{err:?}");
                let mut cleanup = db.begin_txn();
                assert!(cleanup.delete(t, id).unwrap());
                cleanup.commit().unwrap();
                db.create_index("new", t, vec![0], true).unwrap()
            }
        };
        check_entries(db, t, index);
    }
    fx.close();
}

/// The check looks at the two rows one after the other, and a commit in between moves the key.
#[test]
fn a_key_that_moves_to_another_row_is_no_duplicate() {
    let fx = Fixture::new("index_moved_key");
    let (db, t) = (&fx.db, fx.table("t"));
    fx.insert(t, &mut Rows::new(), 20, 20);
    let mut writer = None;
    let mut compared = 0;
    let index = build(db, "new", t, &[0], true, &mut |step| match step {
        Enforced => {
            let mut txn = db.begin_owned_txn();
            for (id, k) in [(8, 100), (15, 7)] {
                // The first row has the ID 1.
                let set = [(0, Value::Int64(k))];
                assert!(txn.update(t, RowId(id), &set).unwrap());
            }
            writer = Some(txn);
        }
        Compared => {
            compared += 1;
            if let Some(txn) = writer.take() {
                txn.commit().unwrap();
            }
        }
        _ => {}
    })
    .unwrap();
    assert!(compared >= 2);
    assert_eq!(duplicates(&read(db, t)), 0);
    check_entries(db, t, index);
    fx.close();
}

#[test]
fn an_insert_that_ignores_conflicts_also_ignores_those_with_an_unfinished_index() {
    let fx = Fixture::new("index_on_conflict");
    let (db, t) = (&fx.db, fx.table("t"));
    fx.insert(t, &mut Rows::new(), 300, 20);
    let mut sql = SqlSession::new(Arc::clone(db));
    let index = build(db, "new", t, &[0], true, &mut |step| {
        if matches!(step, Enforced | Checked) {
            sql.execute("INSERT INTO t VALUES (5, 'again') ON CONFLICT DO NOTHING")
                .unwrap();
            let refused = sql.execute("INSERT INTO t VALUES (5, 'again')");
            assert!(matches!(refused, Err(Error::UniqueViolation { .. })));
        }
    })
    .unwrap();
    assert_eq!(read(db, t).len(), 300);
    check_entries(db, t, index);
    drop(sql);
    fx.close();
}

#[test]
fn null_keys_are_never_duplicates() {
    let fx = Fixture::new("index_null");
    let db = &fx.db;
    let mut sql = SqlSession::new(Arc::clone(db));
    sql.execute_batch(
        "CREATE TABLE n (a BIGINT, b TEXT);
         INSERT INTO n VALUES (NULL, 'x'), (NULL, 'x'), (1, NULL), (1, NULL), (1, 'x');
         CREATE UNIQUE INDEX n_ab ON n (a, b)",
    )
    .unwrap();
    assert!(sql.execute("INSERT INTO n VALUES (1, 'x')").is_err());
    sql.execute("INSERT INTO n VALUES (1, NULL)").unwrap();
    drop(sql);
    fx.close();
}

/// A version that nobody sees anymore can have a key that is too large for the index.
#[test]
fn a_dead_version_with_a_large_key_does_not_fail_the_build() {
    let fx = Fixture::new("index_dead_key");
    let (db, t) = (&fx.db, fx.table("t"));
    let mut txn = db.begin_txn();
    let id = txn.insert(t, row(1, "x".repeat(6_000))).unwrap();
    txn.commit().unwrap();
    assert!(matches!(
        db.create_index("new", t, vec![1], false),
        Err(Error::IndexKeyTooLarge { .. })
    ));
    no_trace(db, "new");
    let mut txn = db.begin_txn();
    txn.update(t, id, &[(1, Value::VarChar("short".into()))])
        .unwrap();
    txn.commit().unwrap();
    let index = db.create_index("new", t, vec![1], false).unwrap();
    check_entries(db, t, index);
    fx.close();
}

/// The seed of a view reads its sources for a long time, and `CREATE INDEX` waits for no readers.
#[test]
fn a_build_does_not_wait_for_the_seed_of_a_view() {
    let fx = Fixture::new("index_seed");
    let (db, t) = (&fx.db, fx.table("t"));
    fx.insert(t, &mut Rows::new(), 300, 20);
    let other = Arc::clone(db);
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        std::thread::spawn(move || other.create_index("new", t, vec![0], true))
            .join()
            .unwrap()
            .unwrap();
    }));
    let view = db
        .create_materialized_view("v", "SELECT k FROM t", ViewRefreshMode::Sync)
        .unwrap();
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 300);
    drop(view);
    check_entries(db, t, db.index_by_name("new").unwrap().index_id);
    fx.close();
}

/// Rows are deleted and changed after a portion was read, and `VACUUM` removes the old versions and
/// their entries. The build then adds entries without a row.
#[test]
fn the_next_vacuum_removes_entries_whose_rows_went_away_while_they_were_sorted() {
    for (memory, unique) in [
        (SMALL, false),
        (SMALL, true),
        (1 << 20, false),
        (1 << 20, true),
    ] {
        let fx = Fixture::new("index_vacuum");
        let (db, t) = (&fx.db, fx.table("t"));
        let mut rows = Rows::new();
        fx.insert(t, &mut rows, 1_000, 60);
        *db.test_index_build_memory.lock().unwrap() = Some(memory);
        let mut portions = 0;
        let index = build(db, "new", t, &[0], unique, &mut |step| {
            if step != Sorted {
                return;
            }
            portions += 1;
            if portions > 2 {
                return;
            }
            // The key of every fifth row moves to another one, which a unique index must allow.
            fx.delete(t, &mut rows, |id| id % 5 == portions);
            let mut txn = db.begin_txn();
            for (&id, (k, _)) in rows.iter_mut().filter(|(id, _)| *id % 5 == portions + 2) {
                *k += 10_000 * portions as i64;
                txn.update(t, RowId(id), &[(0, Value::Int64(*k))]).unwrap();
            }
            for id in 0..20 {
                let k = (id * 5 + portions - 1) as i64;
                let id = txn.insert(t, row(k, "again")).unwrap();
                rows.insert(id.0, (k, "again".into()));
            }
            txn.commit().unwrap();
            db.vacuum(t).unwrap();
        })
        .unwrap();
        assert_eq!(portions > 2, memory == SMALL, "{portions}");
        assert_eq!(read(db, t), rows);
        let found = entries(db, index).len();
        assert!(found > rows.len(), "{found} entries, {} rows", rows.len());
        // Queries find no row twice and none that is gone.
        db.drop_index("t_k").unwrap();
        let mut sql = SqlSession::new(Arc::clone(db));
        let mut by_key = BTreeMap::<i64, usize>::new();
        for (k, _) in rows.values() {
            *by_key.entry(*k).or_default() += 1;
        }
        for k in 0..1_000 {
            let result = sql.execute(&format!("SELECT v FROM t WHERE k = {k}"));
            let SqlResult::Query { rows: found, .. } = result.unwrap() else {
                panic!("not a query");
            };
            assert_eq!(found.len(), by_key.get(&k).copied().unwrap_or(0), "{k}");
        }
        drop(sql);
        db.vacuum(t).unwrap();
        check_exact_entries(db, t, index);
        assert_eq!(check_pages(db).1, 0);
        fx.close();
    }
}

/// The entries of a leaf often do not fit in the rest of a portion, and then it is read twice.
#[test]
fn long_keys_need_several_portions() {
    let fx = Fixture::new("index_long_keys");
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    let mut rng = Rng(7);
    let mut txn = db.begin_txn();
    for k in 0..400 {
        let v = format!(
            "{:x}{}",
            rng.below(1 << 40),
            "v".repeat(rng.below(1_900) as usize)
        );
        let id = txn.insert(t, row(k, &v)).unwrap();
        rows.insert(id.0, (k, v));
    }
    txn.commit().unwrap();
    *db.test_index_build_memory.lock().unwrap() = Some(100 << 10);
    let (mut leaves, mut portions) = (0, 0);
    let index = build(db, "new", t, &[1], true, &mut |step| match step {
        LeafRead => leaves += 1,
        Sorted => portions += 1,
        _ => {}
    })
    .unwrap();
    assert!(
        portions > 3 && leaves > portions,
        "{leaves} leaves, {portions} portions"
    );
    check_exact_entries(db, t, index);
    fx.close();
}

/// Otherwise hundreds of MiB would wait for the next sync, and all commits with them.
#[cfg(target_os = "linux")]
#[test]
fn freed_pages_are_written_after_each_batch() {
    use crate::storage::disk::IoEvent;
    let fx = Fixture::new("index_free_writeback");
    let (db, t) = (&fx.db, fx.table("t"));
    fx.insert(t, &mut Rows::new(), 1_500, 1_900);
    db.checkpoint().unwrap();
    let mut sql = SqlSession::new(Arc::clone(db));
    let token = CancelToken::new();
    sql.set_cancel_token(Some(token.clone()));
    {
        let mut step = |step| {
            if step == Filled {
                token.cancel();
            }
        };
        let _hook = hook(db, &mut step);
        let result = sql.execute("CREATE INDEX new ON t (v)");
        assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
    }
    // Pages that were written since the disk was told to begin.
    let waiting = Arc::new(AtomicUsize::new(0));
    let observer: crate::storage::disk::IoObserver = {
        let waiting = Arc::clone(&waiting);
        Arc::new(move |event| match event {
            IoEvent::DataWritten => drop(waiting.fetch_add(1, AtomicOrdering::SeqCst)),
            IoEvent::DataWriteback | IoEvent::DataSynced => {
                waiting.store(0, AtomicOrdering::SeqCst)
            }
            _ => {}
        })
    };
    *db.disk.test_observer.lock().unwrap() = Some(observer);
    let mut batches = 0;
    {
        let mut step = |step| {
            if step == BatchFreed {
                batches += 1;
                assert_eq!(waiting.load(AtomicOrdering::SeqCst), 0);
            }
        };
        let _hook = hook(db, &mut step);
        db.checkpoint().unwrap();
    }
    assert!(batches > 4, "{batches}");
    assert_eq!(check_pages(db).1, 0, "lost pages");
    *db.disk.test_observer.lock().unwrap() = None;
    drop(sql);
    fx.close();
}

/// Freeing many pages takes a while, so the next checkpoint or build does it, or recovery.
#[test]
fn a_large_build_that_was_cancelled_gives_back_its_pages_later() {
    let fx = Fixture::new("index_cancel_large");
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 1_500, 1_900);
    db.checkpoint().unwrap();
    let mut sql = SqlSession::new(Arc::clone(db));
    let copy = fx.dir.with_extension("crash");
    let recovers = || {
        db.wal.flush_sync().unwrap();
        crash_copy(&fx.dir, &copy);
        let crashed = Database::open(&copy, config(false)).unwrap();
        assert_eq!(read(&crashed, t), rows);
        assert_eq!(check_pages(&crashed).1, 0, "lost pages");
        drop(crashed);
        std::fs::remove_dir_all(&copy).unwrap();
    };
    let mut cancel_at = |sql_text: &str, at: BuildStep| {
        let token = CancelToken::new();
        sql.set_cancel_token(Some(token.clone()));
        let mut freed = 0;
        let mut step = |step| {
            freed += usize::from(step == BatchFreed);
            if step == BatchFreed && at == BatchFreed && sql_text.starts_with("CREATE") {
                recovers();
                // The cleaner owns the work item, so this checkpoint cannot finish the drop.
                assert!(db.checkpoint_with_outcome().unwrap().wal_truncated);
                let other = db
                    .create_table(
                        "reused",
                        vec![
                            ColumnDef::new("k", DataType::Int64, false),
                            ColumnDef::new("v", DataType::VarChar, false),
                        ],
                    )
                    .unwrap();
                fx.insert(other, &mut Rows::new(), 20, 500);
                assert!(db.checkpoint_with_outcome().unwrap().wal_truncated);
                recovers();
            }
            if step == at {
                token.cancel();
            }
        };
        let result = {
            let _hook = hook(db, &mut step);
            sql.execute(sql_text)
        };
        sql.set_cancel_token(None);
        assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
        freed
    };
    let left = || {
        let catalog = db.catalog.read().unwrap();
        assert!(catalog.building.is_empty());
        let builds = db.abandoned_index_builds.lock().unwrap().len();
        assert_eq!(catalog.abandoned.len(), builds);
        builds
    };

    let create = "CREATE INDEX new ON t (v)";
    assert_eq!(cancel_at(create, Filled), 0);
    let lost = check_pages(db).1;
    assert!(left() == 1 && lost > 256, "{lost}");
    recovers();
    // A full disk only puts the rest off.
    for at in 1..3 {
        let mut freed = 0;
        let mut step = |step| {
            freed += usize::from(step == BatchFreed);
            if step == BatchFreed && freed == at {
                *db.wal.test_write_hook.lock().unwrap() =
                    Some(Box::new(|| Err(std::io::ErrorKind::StorageFull.into())));
            }
        };
        {
            let _hook = hook(db, &mut step);
            db.checkpoint().unwrap();
        }
        assert_eq!(freed, at);
        assert_eq!(left(), 1);
        recovers();
    }
    let lost = check_pages(db).1;
    assert!(lost > 256, "{lost}");
    // The next build is cancelled while it frees the pages of the first one, and so is a checkpoint.
    assert_eq!(cancel_at(create, BatchFreed), 1);
    assert_eq!(cancel_at("CHECKPOINT", BatchFreed), 1);
    assert_eq!((left(), check_pages(db).1), (1, lost - 128));
    recovers();
    // Every build uses the pages of the one before.
    let pages = db.disk.alloc_state().0;
    for _ in 0..3 {
        assert!(cancel_at(create, Filled) > 1);
        assert_eq!(left(), 1);
    }
    assert!(db.disk.alloc_state().0 < pages + 20, "pages are not reused");
    db.checkpoint().unwrap();
    no_trace(db, "new");
    let log = std::fs::metadata(fx.dir.join("wal.log")).unwrap().len();
    assert!(log < 100_000, "{log}");
    recovers();
    let index = db.create_index("new", t, vec![1], false).unwrap();
    check_entries(db, t, index);
    drop(sql);
    fx.close();
}

#[test]
fn a_logged_but_uninstalled_split_keeps_the_log_even_after_cancellation() {
    let fx = Fixture::new("index_split_failure");
    let (db, t) = (&fx.db, fx.table("t"));
    let token = CancelToken::new();
    let mut step = |at| {
        if at == Registered {
            let index = db
                .catalog
                .read()
                .unwrap()
                .building
                .values()
                .next()
                .unwrap()
                .clone();
            index.fail_split_for_test();
            assert!(!db.checkpoint_with_outcome().unwrap().wal_truncated);
            token.cancel();
        }
    };
    {
        let _hook = hook(db, &mut step);
        assert!(
            db.create_index_with_cancel("failed", t, vec![1], false, &token)
                .is_err()
        );
    }
    assert_eq!(db.catalog.read().unwrap().abandoned.len(), 1);
    assert!(!db.checkpoint_with_outcome().unwrap().wal_truncated);
    fx.close();
}

/// The entries of every leaf from left to right, and how many pages the index has.
fn leaves(db: &Database, index: &IndexHandle) -> (Vec<Vec<Vec<u8>>>, usize) {
    let pages = collect_index_pages(&db.bp, index).unwrap().len();
    let mut page_id = index.root_page();
    loop {
        let guard = db.bp.fetch_read(page_id).unwrap();
        let Ok(node) = IndexInternalRef::new(&guard) else {
            break;
        };
        page_id = node.leftmost_child();
    }
    let (mut leaves, mut previous) = (Vec::new(), PageId::NONE);
    while !page_id.is_none() {
        let guard = db.bp.fetch_read(page_id).unwrap();
        let leaf = IndexLeafRef::new(&guard).unwrap();
        assert_eq!(leaf.prev_leaf(), previous);
        let keys = (0..leaf.entry_count()).map(|slot| leaf.key_at(slot).to_vec());
        leaves.push(keys.collect());
        (previous, page_id) = (page_id, leaf.next_leaf());
    }
    (leaves, pages)
}

/// Sorted entries for one index one by one and for the other together, with deletions in between.
#[test]
fn entries_that_are_added_together_get_the_same_leaves_as_one_by_one() {
    let mut roots = 0;
    for seed in 1..=40 {
        let fx = Fixture::new(&format!("index_together_{seed}"));
        let (db, t) = (&fx.db, fx.table("t"));
        let mut rng = Rng(seed);
        let [single, together] = ["single", "together"].map(|name| {
            let id = db.create_index(name, t, vec![1], false).unwrap();
            db.get_index_handle(id).unwrap()
        });
        // Up to the longest key, of which a page has only a few.
        let longest = [20, 300, 2_000][seed as usize % 3];
        let mut all: BTreeSet<Vec<u8>> = BTreeSet::new();
        let space = [1 << 14, u64::MAX][seed as usize % 2];
        for round in 0..12 {
            let count = [3, 40, 700][rng.below(3) as usize] * 20 / longest.min(100);
            let start = rng.below(space);
            let mut entries: Vec<Vec<u8>> = (0..count)
                .map(|i| {
                    // In every third round next to each other, as rows in the order of the index.
                    let key = match round % 3 {
                        0 => start.wrapping_add(i),
                        _ => rng.below(space),
                    };
                    let mut entry = key.to_be_bytes().to_vec();
                    let len = 8 + key % longest;
                    entry.resize(len as usize, 7);
                    entry
                })
                .collect();
            // Some are there already, and some come twice.
            entries.extend(all.iter().step_by(17).cloned());
            entries.extend_from_within(..entries.len() / 10);
            entries.sort();
            for entry in &entries {
                index_insert(&db.bp, &single, entry).unwrap();
            }
            let refs: Vec<&[u8]> = entries.iter().map(Vec::as_slice).collect();
            let (mut taken, mut max_pages) = (0, 1 + rng.below(16) as usize);
            while taken < refs.len() {
                let root = together.root_page();
                let done =
                    index_insert_sorted(&db.bp, &together, &refs[taken..], max_pages).unwrap();
                assert!(done.taken > 0 || max_pages < 16);
                assert!(done.changed_pages <= max_pages, "{done:?} {max_pages}");
                roots += usize::from(root != together.root_page());
                taken += done.taken;
                max_pages = if done.taken == 0 {
                    16
                } else {
                    1 + rng.below(16) as usize
                };
            }
            all.extend(entries);
            assert!(leaves(db, &single) == leaves(db, &together), "seed {seed}");
            assert!(leaves(db, &together).0.concat().iter().eq(&all));
            // Leaves with room only after they are compacted.
            let gone: Vec<_> = all.iter().filter(|_| rng.below(4) == 0).cloned().collect();
            for entry in gone {
                for index in [&single, &together] {
                    assert!(index_delete(&db.bp, index, &entry).unwrap());
                }
                all.remove(&entry);
            }
        }
        assert_eq!(check_pages(db).1, 0);
        fx.close();
    }
    assert!(roots > 40, "{roots} new roots");
}

/// One build stands still in its middle while the other one goes on, with checkpoints and other DDL in
/// between. The root that the last checkpoint knows is often not the root any more.
#[test]
fn a_crash_after_checkpoints_at_random_steps_of_two_builds_loses_no_page() {
    let mut crashes = [0, 0];
    for seed in 1..=16 {
        let fx = Fixture::with(&format!("index_two_builds_{seed}"), config(true));
        let (db, t, u) = (&fx.db, fx.table("t"), fx.table("u"));
        let mut rng = Rng(seed);
        let mut rows = [Rows::new(), Rows::new()];
        for (table, rows) in [t, u].into_iter().zip(&mut rows) {
            fx.insert(table, rows, 500, 200);
        }
        db.checkpoint().unwrap();
        *db.test_index_build_memory.lock().unwrap() = Some(SMALL);
        let checkpoints: Vec<u64> = (0..seed % 4).map(|_| rng.below(30)).collect();
        let crash_at = 2 + rng.below(40);
        let copy = fx.dir.with_extension("crash");
        let mut steps = 0;
        let mut step = |_| {
            if checkpoints.contains(&steps) {
                assert!(db.checkpoint_with_outcome().unwrap().wal_truncated);
            }
            if steps == crash_at / 2 {
                // Writes the whole catalog, which has to keep the unfinished indexes.
                let columns = vec![ColumnDef::new("k", DataType::Int64, false)];
                db.create_table("more", columns).unwrap();
            }
            if steps == crash_at {
                db.wal.flush_sync().unwrap();
                crash_copy(&fx.dir, &copy);
            }
            steps += 1;
        };
        std::thread::scope(|scope| {
            let _hook = hook(db, &mut step);
            let steps_of_new = db.test_index_build_hook.lock().unwrap().take().unwrap();
            let (began, has_begun) = std::sync::mpsc::channel();
            let (go_on, may_go_on) = std::sync::mpsc::channel::<()>();
            let may_go_on = Mutex::new(may_go_on);
            let stop_at = AtomicU64::new(rng.below(6));
            *db.test_index_build_hook.lock().unwrap() = Some(Arc::new(move |at| {
                if std::thread::current().name() != Some("other") {
                    steps_of_new(at);
                } else if at == BatchFilled && stop_at.fetch_sub(1, AtomicOrdering::Relaxed) == 0 {
                    began.send(()).unwrap();
                    // Until the sender is dropped.
                    let _ = may_go_on.lock().unwrap().recv();
                }
            }));
            let other = std::thread::Builder::new()
                .name("other".into())
                .spawn_scoped(scope, || db.create_index("other", u, vec![1], false))
                .unwrap();
            has_begun.recv().unwrap();
            db.create_index("new", t, vec![1, 0], seed % 2 == 0)
                .unwrap();
            drop(go_on);
            check_entries(db, u, other.join().unwrap().unwrap());
        });
        assert_eq!(check_pages(db).1, 0);
        let is_after = steps <= crash_at;
        crashes[usize::from(is_after)] += 1;
        if !is_after {
            let crashed = Database::open(&copy, config(false)).unwrap();
            for ((table, name), rows) in [(t, "new"), (u, "other")].into_iter().zip(&rows) {
                assert!(crashed.index_by_name(name).is_err());
                assert_eq!(read(&crashed, table), *rows);
                assert_eq!(check_pages(&crashed).1, 0, "seed {seed}: lost pages");
                let index = crashed.create_index(name, table, vec![1], false).unwrap();
                check_entries(&crashed, table, index);
            }
            assert_eq!(check_pages(&crashed).1, 0, "seed {seed}: lost pages");
            drop(crashed);
            std::fs::remove_dir_all(&copy).unwrap();
        }
        fx.close();
    }
    println!("{crashes:?} during and after the build");
    assert!(crashes[0] > 10, "{crashes:?}");
}

/// Other DDL can fill the catalog. The root of the unfinished index already has its place there.
#[test]
fn checkpoints_go_on_while_the_catalog_is_full_during_a_build() {
    let fx = Fixture::new("index_full_catalog");
    let (db, t) = (&fx.db, fx.table("t"));
    fx.insert(t, &mut Rows::new(), 300, 60);
    let mut refused = 0;
    let name = "n".repeat(200);
    let built = build(db, &name, t, &[1], false, &mut |step| {
        if step != Registered && step != BatchFilled {
            return;
        }
        for n in 0.. {
            let columns = vec![ColumnDef::new("k", DataType::Int64, false)];
            // Smaller and smaller, so that not one byte too many is left.
            let name = format!("{refused}_{n}_{}", "x".repeat(60 / (refused + 1)));
            match db.create_table(name, columns) {
                Ok(_) => {}
                Err(err) => {
                    assert!(matches!(err, Error::PageFull { .. }), "{err}");
                    break;
                }
            }
        }
        refused += 1;
        assert!(db.checkpoint_with_outcome().unwrap().wal_truncated);
    });
    assert!(refused > 1);
    // The name of the index does not fit any more.
    assert!(matches!(built, Err(Error::PageFull { .. })), "{built:?}");
    no_trace(db, &name);
    db.checkpoint().unwrap();
    fx.close();
}

/// A power failure while a leaf is written whose entries came in one record.
#[test]
fn a_partly_written_leaf_with_many_new_entries_is_repaired() {
    const BLOCK: usize = 1024;
    let fx = Fixture::with("index_torn_many", config(true));
    let (db, t) = (&fx.db, fx.table("t"));
    let mut rows = Rows::new();
    fx.insert(t, &mut rows, 300, 40);
    let id = db.create_index("new", t, vec![1], false).unwrap();
    let index = db.get_index_handle(id).unwrap();
    db.checkpoint().unwrap();
    // Entries without a row, as after a row was removed. `VACUUM` finds them.
    let extra: Vec<_> = (0..20u64)
        .map(|n| {
            let row = row(0, format!("{n:040}+"));
            encode_row_index_entry(&row, &[1], RowId(9_000 + n), 8192).unwrap()
        })
        .collect();
    let refs: Vec<&[u8]> = extra.iter().map(Vec::as_slice).collect();
    let done = index_insert_sorted(&db.bp, &index, &refs, 16).unwrap();
    assert_eq!((done.taken, done.changed_pages), (refs.len(), 1));
    let expected = entries(db, id);
    db.wal.flush_sync().unwrap();
    let (frames, _) = WalManager::inspect_file(fx.dir.join("wal.log")).unwrap();
    assert!((frames.iter()).any(|f| matches!(f.record, WalRecord::IndexInsertMany { .. })));
    let before = fx.dir.with_extension("before");
    crash_copy(&fx.dir, &before);
    db.checkpoint().unwrap();
    let old = std::fs::read(before.join("data.pax")).unwrap();
    let new = std::fs::read(fx.dir.join("data.pax")).unwrap();
    let size = db.disk.page_size();
    let changed: Vec<_> = (2..old.len() / size)
        .filter(|no| old[no * size..][..size] != new[no * size..][..size])
        .collect();
    assert_eq!(changed.len(), 1);
    let at = changed[0] * size;
    let after = fx.dir.with_extension("after");
    for blocks in 0..=size / BLOCK {
        let mut data = old.clone();
        // From the front, and then from the back.
        for torn in [at..at + blocks * BLOCK, at + blocks * BLOCK..at + size] {
            data[at..at + size].copy_from_slice(&old[at..at + size]);
            data[torn.clone()].copy_from_slice(&new[torn]);
            crash_copy(&before, &after);
            std::fs::write(after.join("data.pax"), &data).unwrap();
            let crashed = Database::open(&after, config(false)).unwrap();
            assert!(entries(&crashed, id) == expected, "{blocks} blocks");
            assert_eq!(read(&crashed, t), rows);
            drop(crashed);
            std::fs::remove_dir_all(&after).unwrap();
        }
    }
    std::fs::remove_dir_all(before).unwrap();
    fx.close();
}
