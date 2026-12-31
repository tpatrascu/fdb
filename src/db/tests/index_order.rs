//! Indexes read backwards, and several ranges of them merged.

use super::maintenance::Rng;
use super::*;
use crate::exec::storage::KeyRange;
use crate::index::OrderedKeys;
use crate::index::key::{encode_key_prefix, prefix_successor};
use crate::sql::index_keys::IndexOrder;
use std::sync::atomic::{AtomicUsize, Ordering};

const TYPES: [DataType; 2] = [DataType::Int64, DataType::VarChar];

/// A table with an index over a number and a text, which can be `NULL`. The pages are small and the
/// texts long, so that the index gets many pages.
fn table(name: &str) -> (std::path::PathBuf, Database, TableId, IndexId) {
    let dir = std::env::temp_dir().join(format!("fdb_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let config = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 256,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, config).unwrap();
    let columns = vec![
        ColumnDef::new("a", DataType::Int64, false),
        ColumnDef::new("b", DataType::VarChar, true),
    ];
    let table = db.create_table("t", columns).unwrap();
    let index = db.create_index("i", table, vec![0, 1], false).unwrap();
    (dir, db, table, index)
}

fn row(a: u64, b: Option<u64>) -> Vec<Value> {
    let text = |b| Value::VarChar(format!("{b:05}{}", "x".repeat(150)));
    vec![Value::Int64(a as i64), b.map_or(Value::Null, text)]
}

/// All keys in the order in which they come, in random portions. Now and then some are given back.
fn read(
    db: &Database,
    index: IndexId,
    ranges: &[KeyRange],
    order: IndexOrder,
    rng: &mut Rng,
) -> Vec<Vec<u8>> {
    let handle = db.get_index_handle(index).unwrap();
    let mut keys = OrderedKeys::new(ranges.to_vec(), order, &TYPES).unwrap();
    let mut found = Vec::new();
    let mut may_be_done = false;
    loop {
        let count = [1, 7, 100, usize::MAX][rng.below(4) as usize];
        let Some(mut next) = keys.next_keys(&db.bp, &handle, count).unwrap() else {
            return found;
        };
        assert!(next.len() <= count);
        assert!(!may_be_done || next.is_empty(), "more keys than said");
        if rng.below(3) == 0 {
            let used = rng.below(next.len() as u64 + 1) as usize;
            keys.give_back(next.drain(used..));
        }
        found.extend(next);
        may_be_done |= !keys.may_have_more(&db.bp, &handle).unwrap();
    }
}

fn every_order(columns: usize) -> impl Iterator<Item = IndexOrder> {
    [false, true].into_iter().flat_map(move |reverse| {
        (0..=columns).map(move |after| IndexOrder {
            reverse,
            after,
            ..IndexOrder::default()
        })
    })
}

#[test]
fn ranges_of_an_index_come_in_every_order() {
    let (dir, db, t, index) = table("index_order");
    let mut rng = Rng(7);
    let mut rows = Vec::new();
    let mut txn = db.begin_txn();
    for _ in 0..4000 {
        let b = (rng.below(20) > 0).then(|| rng.below(3000));
        rows.push(txn.insert(t, row(rng.below(12), b)).unwrap());
    }
    txn.commit().unwrap();
    // The entries of whole pages go away.
    let mut txn = db.begin_txn();
    for &id in &rows {
        let values = txn.get(t, id).unwrap().unwrap().values;
        if matches!(values[0], Value::Int64(5 | 6)) {
            txn.delete(t, id).unwrap();
        }
    }
    txn.commit().unwrap();
    db.vacuum(t).unwrap();

    let all = read(
        &db,
        index,
        &[(vec![], None)],
        IndexOrder::default(),
        &mut rng,
    );
    assert!(all.len() > 3000 && all.is_sorted());
    for round in 0..300 {
        // Up to six values of the first column, each with all texts or with a part of them.
        let mut firsts: Vec<_> = (0..1 + rng.below(6)).map(|_| rng.below(14)).collect();
        firsts.sort_unstable();
        firsts.dedup();
        let part = (rng.below(2) == 0).then(|| (rng.below(3000), rng.below(1500)));
        let ranges: Vec<KeyRange> = (firsts.iter())
            .map(|&a| match part {
                Some((from, count)) => (
                    encode_key_prefix(&row(a, Some(from))),
                    Some(encode_key_prefix(&row(a, Some(from + count)))),
                ),
                None => {
                    let prefix = encode_key_prefix(&row(a, None)[..1]);
                    let end = prefix_successor(&prefix);
                    (prefix, end)
                }
            })
            .collect();
        for order in every_order(1) {
            let inside = |key: &&Vec<u8>| {
                (ranges.iter())
                    .any(|(low, high)| *key >= low && high.as_ref().is_none_or(|high| *key < high))
            };
            let mut expected: Vec<_> = all.iter().filter(inside).cloned().collect();
            if order.after == 1 {
                let first = encode_key_prefix(&row(1, None)[..1]).len();
                expected.sort_by(|a, b| a[first..].cmp(&b[first..]));
            }
            if order.reverse {
                expected.reverse();
            }
            let found = read(&db, index, &ranges, order, &mut rng);
            assert!(
                found == expected,
                "round {round}, {order:?}, {firsts:?}, {part:?}"
            );
        }
    }
    // An index can be empty, and so can a range.
    for order in every_order(1) {
        let key = encode_key_prefix(&row(5, None));
        let ranges = [(key.clone(), Some(key))];
        assert!(read(&db, index, &ranges, order, &mut rng).is_empty());
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Half of the rows stay. Each read has to find them all, once and in order, while other threads
/// split pages and a vacuum removes entries and pages.
#[test]
fn no_row_is_missing_in_an_index_that_changes_while_it_is_read() {
    const FIRSTS: u64 = 4;
    let (dir, db, t, index) = table("index_order_threads");
    let mut txn = db.begin_txn();
    let mut stay = HashSet::new();
    for n in 0..1200 {
        let values = row(n % FIRSTS, Some(n * 10));
        let id = txn.insert(t, values.clone()).unwrap();
        stay.insert(encode_row_index_entry(&values, &[0, 1], id, 8192).unwrap());
    }
    txn.commit().unwrap();
    let ranges: Vec<KeyRange> = (0..FIRSTS)
        .map(|a| {
            let prefix = encode_key_prefix(&row(a, None)[..1]);
            let end = prefix_successor(&prefix);
            (prefix, end)
        })
        .collect();
    let skipped = ranges[0].0.len();

    let pages = |db: &Database| {
        let handle = db.get_index_handle(index).unwrap();
        collect_index_pages(&db.bp, &handle).unwrap().len()
    };
    let before = pages(&db);
    let most = AtomicUsize::new(0);
    let done = AtomicBool::new(false);
    let (reads, vacuums) = std::thread::scope(|scope| {
        let (db, ranges, stay, done, most) = (&db, &ranges, &stay, &done, &most);
        let writers: Vec<_> = (0..3)
            .map(|seed| {
                scope.spawn(move || {
                    let mut rng = Rng(100 + seed);
                    for _ in 0..25 {
                        // Many keys next to each other, so that pages fill up and get empty.
                        let start = rng.below(11_000);
                        let mut txn = db.begin_txn();
                        let new = |n| row(rng.below(FIRSTS), Some(start + n));
                        let rows: Vec<_> = (0..600).map(new).collect();
                        let ids: Vec<_> = (rows.into_iter())
                            .map(|row| txn.insert(t, row).unwrap())
                            .collect();
                        txn.commit().unwrap();
                        most.fetch_max(pages(db), Ordering::Relaxed);
                        let mut txn = db.begin_txn();
                        for id in ids {
                            txn.delete(t, id).unwrap();
                        }
                        txn.commit().unwrap();
                    }
                })
            })
            .collect();
        let vacuum = scope.spawn(move || {
            let mut runs = 0;
            while !done.load(Ordering::Relaxed) {
                db.vacuum(t).unwrap();
                runs += 1;
            }
            runs
        });
        let readers: Vec<_> = (0..3)
            .map(|seed| {
                scope.spawn(move || {
                    let mut rng = Rng(200 + seed);
                    let mut reads = 0;
                    while !done.load(Ordering::Relaxed) {
                        for order in every_order(1) {
                            let keys = read(db, index, ranges, order, &mut rng);
                            let compared = |key: &[u8]| match order.after {
                                0 => key.to_vec(),
                                _ => key[skipped..].to_vec(),
                            };
                            let sorted = keys.is_sorted_by(|a, b| {
                                let (a, b) = (compared(a), compared(b));
                                if order.reverse { a > b } else { a < b }
                            });
                            assert!(sorted, "{order:?}");
                            let found = keys.iter().filter(|key| stay.contains(*key)).count();
                            assert_eq!(found, stay.len(), "{order:?}");
                            reads += 1;
                        }
                    }
                    reads
                })
            })
            .collect();
        // Others see the end also if a writer fails.
        let written: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        done.store(true, Ordering::Relaxed);
        let reads: usize = readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .sum();
        written.into_iter().for_each(|result| result.unwrap());
        (reads, vacuum.join().unwrap())
    });
    let most = most.into_inner();
    println!("{reads} reads, {vacuums} vacuums, {before} to {most} pages");
    assert!(reads >= 12 && vacuums >= 2);
    assert!(
        most > before + before / 4,
        "pages were split: {before}, {most}"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
