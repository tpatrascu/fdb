//! `VACUUM` in steps, freeing empty leaves, and checkpoints that let commits go on.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::mpsc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};

use super::crash_copy::{copy_all_but_log, crash_copy};
use super::*;
use crate::btree::collect_leaves_in_range;
use crate::page::index_page::{IndexInternalRef, IndexLeafRef};
use crate::storage::disk::IoEvent;
use crate::{CancelToken, PaxRangeCursor, SqlSession};

/// The rows of a table by `RowId`.
pub(super) type Rows = BTreeMap<u64, (i64, String)>;

pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

pub(super) fn config(sync_on_commit: bool) -> DbConfig {
    let mut config = DbConfig {
        page_size: 8192,
        sync_on_commit,
        ..DbConfig::default()
    };
    config.hint_sweeper.enabled = false;
    config
}

pub(super) struct Fixture {
    pub(super) dir: PathBuf,
    pub(super) db: Arc<Database>,
}

impl Fixture {
    pub(super) fn new(name: &str) -> Self {
        Self::with(name, config(false))
    }

    pub(super) fn with(name: &str, config: DbConfig) -> Self {
        let dir = stage3_test_dir(&format!("maintenance_{name}"));
        let db = Arc::new(Database::open(&dir, config).unwrap());
        Self { dir, db }
    }

    /// A table with an index on its first column.
    pub(super) fn table(&self, name: &str) -> TableId {
        let id = (self.db)
            .create_table(
                name,
                vec![
                    ColumnDef::new("k", DataType::Int64, false),
                    ColumnDef::new("v", DataType::VarChar, false),
                ],
            )
            .unwrap();
        self.db
            .create_index(format!("{name}_k"), id, vec![0], false)
            .unwrap();
        id
    }

    pub(super) fn insert(&self, table: TableId, rows: &mut Rows, count: i64, width: usize) {
        let mut txn = self.db.begin_txn();
        for k in 0..count {
            let v = format!("{k:0width$}");
            let values = vec![Value::Int64(k), Value::VarChar(v.clone())];
            let id = txn.insert(table, values).unwrap();
            assert!(rows.insert(id.0, (k, v)).is_none(), "{id:?} was used twice");
        }
        txn.commit().unwrap();
    }

    pub(super) fn delete(
        &self,
        table: TableId,
        rows: &mut Rows,
        mut which: impl FnMut(u64) -> bool,
    ) {
        let mut txn = self.db.begin_txn();
        rows.retain(|&id, _| {
            let delete = which(id);
            if delete {
                assert!(txn.delete(table, RowId(id)).unwrap());
            }
            !delete
        });
        txn.commit().unwrap();
    }

    pub(super) fn close(self) {
        drop(self.db);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(super) fn read(db: &Database, table: TableId) -> Rows {
    let handle = db.get_table_handle(table).unwrap();
    let txn = db.begin_txn();
    let mut cursor = PaxRangeCursor::new(
        &db.bp,
        &db.txn_mgr,
        &handle,
        RowId(0)..RowId(u64::MAX),
        None,
        true,
        &txn.inner.snapshot,
        PaxScanConfig::default(),
    );
    let mut rows = Rows::new();
    while let Some(batch) = cursor.next_batch().unwrap() {
        add_batch(&batch, &mut rows);
    }
    rows
}

pub(super) fn add_batch(batch: &RecordBatch, rows: &mut Rows) {
    let ids = batch.column(0).as_primitive::<UInt64Type>();
    let keys = batch.column(1).as_primitive::<Int64Type>();
    for i in 0..batch.num_rows() {
        let row = (
            keys.value(i),
            batch.column(2).as_string_view().value(i).into(),
        );
        assert!(rows.insert(ids.value(i), row).is_none(), "a row came twice");
    }
}

/// Leaves of the tree below `page`, whose keys are `min..max`, in order.
fn walk(db: &Database, page: PageId, min: u64, max: u64, leaves: &mut Vec<PageId>) {
    let guard = db.bp.fetch_read(page).unwrap();
    if let Ok(node) = BTreeInternalRef::new(&guard) {
        assert_eq!((node.min_key().0, node.max_key().0), (min, max), "{page:?}");
        let mut children = vec![(min, node.leftmost_child())];
        children.extend(node.entries().iter().map(|e| (e.key, PageId(e.child))));
        for (i, &(from, child)) in children.iter().enumerate() {
            let to = children.get(i + 1).map_or(max, |next| next.0);
            assert!(from < to, "{page:?}");
            walk(db, child, from, to, leaves);
        }
    } else {
        let leaf = PaxLeafRef::new(&guard).unwrap();
        assert_eq!((leaf.min_key().0, leaf.max_key().0), (min, max), "{page:?}");
        assert_eq!(leaf.prev_leaf(), *leaves.last().unwrap_or(&PageId::NONE));
        for slot in (0..leaf.slot_capacity()).filter(|&slot| leaf.is_occupied(slot)) {
            assert!((min..max).contains(&leaf.row_ids()[slot]));
        }
        leaves.push(page);
    }
}

/// Check all trees and that no page is used twice. Returns the leaves of each table, and how many
/// pages are neither used nor free.
pub(super) fn check_pages(db: &Database) -> (Vec<Vec<PageId>>, usize) {
    let tables: Vec<_> = {
        let catalog = db.catalog.read().unwrap();
        catalog.tables_by_id.values().cloned().collect()
    };
    let mut used = HashSet::from([PageId::META, PageId::CATALOG]);
    let mut all = Vec::new();
    for table in tables {
        let mut leaves = Vec::new();
        walk(db, table.root_page(), 0, u64::MAX, &mut leaves);
        for (i, &leaf) in leaves.iter().enumerate() {
            let guard = db.bp.fetch_read(leaf).unwrap();
            let next = PaxLeafRef::new(&guard).unwrap().next_leaf();
            assert_eq!(next, *leaves.get(i + 1).unwrap_or(&PageId::NONE));
        }
        all.push(leaves);
        let mut pages = collect_table_pages(&db.bp, &table).unwrap();
        for index in db.table_index_handles(table.table_id) {
            pages.extend(collect_index_pages(&db.bp, &index).unwrap());
        }
        for page in pages {
            assert!(used.insert(page), "{page:?} is used twice");
        }
    }
    let (next_page, mut free, _) = db.disk.alloc_state();
    while !free.is_none() {
        assert!(used.insert(free), "{free:?} is free and used");
        free = crate::page::read_free_page_next(&db.disk.read_page(free).unwrap());
    }
    (all, next_page as usize - used.len())
}

pub(super) fn check_index(db: &Database, table: TableId, rows: &Rows) {
    let index = db.table_index_handles(table)[0].index_id();
    let txn = db.begin_txn();
    let mut by_key = BTreeMap::<i64, Vec<RowId>>::new();
    for (&id, (k, _)) in rows {
        by_key.entry(*k).or_default().push(RowId(id));
    }
    for (k, ids) in by_key {
        // It may also find rows that were deleted since.
        let found = txn.index_get(index, &[Value::Int64(k)]).unwrap();
        let missing: Vec<_> = ids.iter().filter(|id| !found.contains(id)).collect();
        assert!(missing.is_empty(), "key {k}: {missing:?}");
    }
}

/// What the disk has at some moment.
struct Moment {
    data: Arc<Vec<u8>>,
    log: Arc<Vec<u8>>,
    /// Commits that had returned.
    commits: usize,
    event: IoEvent,
}

/// Remembers the files after every write and every sync. Each file either has all that was written
/// to it or only what was synced.
pub(super) struct Recorder<S> {
    moments: Arc<Mutex<Vec<Moment>>>,
    commits: Arc<AtomicU64>,
    /// The state after each commit.
    history: Mutex<Vec<S>>,
}

impl<S: Sync> Recorder<S> {
    /// Everything so far must be on disk.
    pub(super) fn start(fx: &Fixture, state: S) -> Self {
        let moments = Arc::new(Mutex::new(Vec::<Moment>::new()));
        let commits = Arc::new(AtomicU64::new(0));
        let files = [fx.dir.join("data.pax"), fx.dir.join("wal.log")];
        let synced = files
            .each_ref()
            .map(|f| Arc::new(std::fs::read(f).unwrap()));
        let synced = Mutex::new(synced);
        let observer: crate::storage::disk::IoObserver = {
            let (moments, commits) = (Arc::clone(&moments), Arc::clone(&commits));
            Arc::new(move |event| {
                // Changes neither what was written nor what is certain to be on disk.
                if event == IoEvent::DataWriteback {
                    return;
                }
                let now = files
                    .each_ref()
                    .map(|f| Arc::new(std::fs::read(f).unwrap()));
                let mut synced = synced.lock().unwrap();
                match event {
                    IoEvent::DataSynced => synced[0] = Arc::clone(&now[0]),
                    IoEvent::LogSynced | IoEvent::LogReplaced => synced[1] = Arc::clone(&now[1]),
                    IoEvent::DataWritten | IoEvent::DataWriteback | IoEvent::LogWritten => {}
                }
                let commits = commits.load(AtomicOrdering::SeqCst) as usize;
                let mut moments = moments.lock().unwrap();
                for data in [&now[0], &synced[0]] {
                    for log in [&now[1], &synced[1]] {
                        moments.push(Moment {
                            data: Arc::clone(data),
                            log: Arc::clone(log),
                            commits,
                            event,
                        });
                    }
                }
            })
        };
        *fx.db.disk.test_observer.lock().unwrap() = Some(Arc::clone(&observer));
        *fx.db.wal.test_observer.lock().unwrap() = Some(observer);
        Self {
            moments,
            commits,
            history: Mutex::new(vec![state]),
        }
    }

    pub(super) fn committed(&self, state: S) {
        self.history.lock().unwrap().push(state);
        self.commits.fetch_add(1, AtomicOrdering::SeqCst);
    }

    /// Open the files of every moment and check that no page is lost. `check` gets the state that
    /// was committed at least and all later ones, and then all earlier ones. Returns how many
    /// different moments there were.
    pub(super) fn crash_everywhere(
        self,
        fx: &Fixture,
        check: impl Fn(&Arc<Database>, &[S], &[S]) + Sync,
    ) -> usize {
        *fx.db.disk.test_observer.lock().unwrap() = None;
        *fx.db.wal.test_observer.lock().unwrap() = None;
        let moments = std::mem::take(&mut *self.moments.lock().unwrap());
        let mut seen = HashSet::new();
        let different: Vec<_> = (moments.iter())
            .filter(|m| {
                let mut hasher = DefaultHasher::new();
                (&m.data, &m.log).hash(&mut hasher);
                seen.insert(hasher.finish())
            })
            .collect();
        println!("{} moments, {} different", moments.len(), different.len());
        for event in [
            IoEvent::DataWritten,
            IoEvent::DataSynced,
            IoEvent::LogWritten,
            IoEvent::LogSynced,
            IoEvent::LogReplaced,
        ] {
            assert!(moments.iter().any(|m| m.event == event), "{event:?}");
        }
        let history = self.history.into_inner().unwrap();
        let next = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let (next, different, history, check) = (&next, &different, &history, &check);
                scope.spawn(move || {
                    let dir = fx.dir.with_extension(format!("crash{worker}"));
                    while let Some(moment) =
                        different.get(next.fetch_add(1, AtomicOrdering::Relaxed))
                    {
                        let _ = std::fs::remove_dir_all(&dir);
                        copy_all_but_log(&fx.dir, &dir, &mut || {});
                        std::fs::write(dir.join("data.pax"), &*moment.data).unwrap();
                        std::fs::write(dir.join("wal.log"), &*moment.log).unwrap();
                        let db = Arc::new(Database::open(&dir, config(false)).unwrap());
                        assert_eq!(check_pages(&db).1, 0, "lost pages, {:?}", moment.event);
                        let (before, after) = history.split_at(moment.commits);
                        check(&db, after, before);
                    }
                    let _ = std::fs::remove_dir_all(&dir);
                });
            }
        });
        different.len()
    }
}

/// Vacuum, checkpoint and write, and crash after every write and every sync.
#[test]
fn a_crash_at_any_moment_of_maintenance_loses_no_row_and_no_page() {
    let fx = Fixture::with("crash", config(true));
    let (a, b) = (fx.table("a"), fx.table("b"));
    let mut rows = [Rows::new(), Rows::new()];
    fx.insert(a, &mut rows[0], 1500, 90);
    fx.insert(b, &mut rows[1], 100, 90);
    fx.db.checkpoint().unwrap();
    // Whole leaves, single rows, and the last leaf.
    fx.delete(a, &mut rows[0], |id| {
        matches!(id, 200..700 | 800..1100 | 1300..) || id % 7 == 0
    });
    let recorder = Recorder::start(&fx, rows.clone());

    let vacuum = |table, pages| {
        let mut freed = 0;
        loop {
            let step = fx.db.vacuum_step(table, pages).unwrap();
            freed += step.stats.pages_freed;
            if step.done {
                break freed;
            }
        }
    };
    let committed = |rows: &[Rows; 2]| recorder.committed(rows.clone());
    assert!(vacuum(a, 3) > 5);
    fx.db.checkpoint().unwrap();
    // These take the pages of `a`.
    let pages = fx.db.disk.alloc_state().0;
    fx.insert(b, &mut rows[1], 300, 90);
    committed(&rows);
    assert_eq!(fx.db.disk.alloc_state().0, pages);
    fx.delete(b, &mut rows[1], |id| id < 250);
    committed(&rows);
    fx.insert(b, &mut rows[1], 1, 90);
    committed(&rows);
    // It sees none of the deleted rows, but keeps the checkpoint from replacing the log. So that
    // names pages as free that belong to `a` by the time of the checkpoint.
    let reader = fx.db.begin_txn();
    assert!(vacuum(b, 100) > 0);
    fx.insert(a, &mut rows[0], 300, 90);
    committed(&rows);
    fx.db.checkpoint().unwrap();
    drop(reader);
    fx.delete(b, &mut rows[1], |id| id < 350);
    committed(&rows);
    vacuum(b, 100);
    fx.insert(a, &mut rows[0], 200, 90);
    committed(&rows);
    fx.db.checkpoint().unwrap();
    let count = recorder.crash_everywhere(&fx, |db, expected, before| {
        let found = [read(db, a), read(db, b)];
        let version = (expected.iter().take(2))
            .position(|rows| *rows == found)
            .expect("wrong rows");
        let ever = before.iter().chain(&expected[..=version]);
        let highest = ever.filter_map(|r| r[0].keys().next_back()).max();
        check_index(db, a, &found[0]);
        check_index(db, b, &found[1]);
        let mut txn = db.begin_txn();
        let row = vec![Value::Int64(1), Value::VarChar("new".into())];
        assert!(txn.insert(a, row).unwrap().0 > *highest.unwrap());
    });
    assert!(count > 80);
    fx.close();
}

/// A table with three levels, so that whole inner pages become empty too.
#[test]
fn empty_leaves_and_the_pages_above_them_are_used_again() {
    let fx = Fixture::new("reuse");
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 6000, 1000);
    let handle = fx.db.get_table_handle(a).unwrap();
    let height = || {
        let all = RowId(0)..RowId(u64::MAX);
        (fx.db.split_table_morsels(a, all, 1).unwrap()).tree_height
    };
    assert_eq!(height(), 3);
    let leaves = check_pages(&fx.db).0.concat().len();
    fx.delete(a, &mut rows, |id| id > 3 && id != 3000);
    fx.db.checkpoint().unwrap();

    let first = fx.db.vacuum(a).unwrap();
    let second = fx.db.vacuum(a).unwrap();
    println!("{leaves} leaves, then {first:?} and {second:?}");
    assert!(first.pages_freed + 10 > leaves);
    // The second one frees the first leaf below an inner page, which then is the only one.
    assert!(second.pages_freed > 0);
    let (left, lost) = check_pages(&fx.db);
    assert_eq!(lost, 0);
    assert!(left.concat().len() <= 6, "{left:?}");
    assert_eq!(fx.db.vacuum(a).unwrap().pages_freed, 0);
    assert_eq!(read(&fx.db, a), rows);

    // The log has all the records, since the last checkpoint was before.
    fx.db.wal.flush_sync().unwrap();
    let copy = fx.dir.with_extension("copy");
    let _ = std::fs::remove_dir_all(&copy);
    crash_copy(&fx.dir, &copy);
    let crashed = Database::open(&copy, config(false)).unwrap();
    assert_eq!(check_pages(&crashed), (left, 0));
    assert_eq!(read(&crashed, a), rows);
    drop(crashed);
    std::fs::remove_dir_all(&copy).unwrap();

    let pages = fx.db.disk.alloc_state().0;
    for _ in 0..3 {
        fx.insert(a, &mut rows, 5000, 1000);
        assert_eq!(read(&fx.db, a), rows);
        fx.delete(a, &mut rows, |_| true);
        fx.db.vacuum(a).unwrap();
        assert_eq!(check_pages(&fx.db).1, 0);
    }
    assert!(fx.db.disk.alloc_state().0 <= pages + 2);
    drop(handle);
    fx.close();
}

/// Random changes, steps of all sizes and scans that are open meanwhile, compared with a model.
#[test]
fn random_steps_keep_every_row_that_someone_can_see() {
    for seed in 1..=6 {
        println!("seed {seed}");
        let mut rng = Rng(seed);
        let fx = Fixture::new(&format!("random_{seed}"));
        let a = fx.table("a");
        let mut rows = Rows::new();
        let handle = fx.db.get_table_handle(a).unwrap();
        let mut scans = Vec::new();
        let mut freed = 0;
        for _ in 0..120 {
            match rng.below(8) {
                0..=1 => {
                    let (count, width) = (rng.below(300) as i64, 20 + rng.below(700) as usize);
                    fx.insert(a, &mut rows, count, width);
                }
                2..=3 if !rows.is_empty() => {
                    let last = rows.keys().next_back().unwrap() + 1;
                    let from = rng.below(last);
                    let to = from + rng.below(last - from + 1);
                    let keep = 1 + rng.below(40);
                    let mut left = Rng(rng.below(u64::MAX));
                    fx.delete(a, &mut rows, |id| {
                        (from..to).contains(&id) && left.below(keep * 5) != 0
                    });
                }
                4 if scans.len() < 3 => {
                    // Chunks of one or two leaves, so that much is still unread.
                    let txn = fx.db.begin_owned_txn();
                    let snap = Box::leak(Box::new(txn.inner.snapshot.clone()));
                    let config = PaxScanConfig {
                        cursor_chunk_leaves: 1 + rng.below(2) as usize,
                        target_batch_size: 16,
                        ..PaxScanConfig::default()
                    };
                    let cursor = PaxRangeCursor::new(
                        &fx.db.bp,
                        &fx.db.txn_mgr,
                        &handle,
                        RowId(0)..RowId(u64::MAX),
                        None,
                        true,
                        snap,
                        config,
                    );
                    scans.push((txn, cursor, Rows::new(), rows.clone()));
                }
                5 if !scans.is_empty() => {
                    let at = rng.below(scans.len() as u64) as usize;
                    let mut ended = false;
                    for _ in 0..rng.below(30) {
                        let (_, cursor, seen, expected) = &mut scans[at];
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
                        scans.swap_remove(at);
                    }
                }
                _ => {
                    let pages = 1 + rng.below(40) as usize;
                    freed += fx.db.vacuum_step(a, pages).unwrap().stats.pages_freed;
                    assert_eq!(check_pages(&fx.db).1, 0);
                }
            }
        }
        for (_txn, mut cursor, mut seen, expected) in scans {
            while let Some(batch) = cursor.next_batch().unwrap() {
                add_batch(&batch, &mut seen);
            }
            assert_eq!(seen, expected);
        }
        assert!(freed > 0);
        assert_eq!(read(&fx.db, a), rows);
        check_index(&fx.db, a, &rows);
        // Twice, because the first one may start in the middle.
        for _ in 0..2 {
            while !fx.db.vacuum_step(a, 7).unwrap().done {}
        }
        let index = &fx.db.table_index_handles(a)[0];
        let entries = crate::index::index_lookup_prefix(&fx.db.bp, index, &[]).unwrap();
        assert_eq!(entries.len(), rows.len());
        drop(handle);
        fx.close();
    }
}

#[test]
fn steps_go_on_where_the_last_one_stopped_and_use_a_new_horizon() {
    let fx = Fixture::new("steps");
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 2000, 90);
    let total = fx.db.vacuum(a).unwrap().pages_scanned;
    let reader = fx.db.begin_txn();
    fx.delete(a, &mut rows, |_| true);

    let first = fx.db.vacuum_step(a, 5).unwrap();
    assert!(!first.done);
    assert_eq!(first.stats.pages_scanned, 5);
    assert_eq!(first.stats.slots_reclaimed, 0);
    drop(reader);
    let mut stats = fx.db.vacuum_step(a, 0).unwrap().stats;
    assert_eq!(stats.pages_scanned, 1);
    assert!(stats.slots_reclaimed > 0, "the reader has ended");
    while stats.index_entries_reclaimed == 0 {
        let step = fx.db.vacuum_step(a, 5).unwrap();
        assert!(!step.done);
        stats.pages_scanned += step.stats.pages_scanned;
        stats.index_entries_reclaimed += step.stats.index_entries_reclaimed;
    }
    assert_eq!(stats.pages_scanned + 5, total);
    while !fx.db.vacuum_step(a, 5).unwrap().done {}
    // From the beginning again, for what the first step had to leave.
    assert!(fx.db.vacuum_step(a, 5).unwrap().stats.slots_reclaimed > 0);
    // `vacuum` is not affected by where a step stopped.
    fx.db.vacuum(a).unwrap();
    let handle = fx.db.get_table_handle(a).unwrap();
    let occupied = collect_leaves_in_range(&fx.db.bp, &handle, RowId(0)..RowId(u64::MAX))
        .unwrap()
        .into_iter()
        .map(|leaf| {
            let guard = fx.db.bp.fetch_read(leaf).unwrap();
            PaxLeafRef::new(&guard).unwrap().occupied_count()
        });
    assert_eq!(occupied.sum::<usize>(), 0);
    drop(handle);

    let _ = fx.db.vacuum_step(a, 1).unwrap();
    fx.db.drop_table("a").unwrap();
    assert!(matches!(
        fx.db.vacuum_step(a, 1),
        Err(Error::TableIdNotFound(id)) if id == a
    ));
    fx.close();
}

/// DDL and checkpoints wait for `checkpoint_gate`, and then nobody else gets in. So a vacuum must
/// not hold it until it is done, but it must hold it while it changes anything.
#[test]
fn a_long_vacuum_lets_others_in_and_ends_when_its_table_is_dropped() {
    let fx = Fixture::new("gate");
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 20_000, 90);
    let visited = || fx.db.stats().hint_sweeper.pages_inspected;
    let total = fx.db.vacuum(a).unwrap().pages_scanned as u64;
    // On a busy machine a vacuum may be over before this thread gets the gate.
    let stopped_in_the_middle = (0..50).any(|_| {
        let before = visited();
        std::thread::scope(|scope| {
            let vacuum = scope.spawn(|| fx.db.vacuum(a));
            let middle = loop {
                let gate = fx.db.checkpoint_gate.write().unwrap();
                let now = visited() - before;
                if (1..total).contains(&now) {
                    std::thread::sleep(Duration::from_millis(30));
                    assert_eq!(visited() - before, now, "it went on without the gate");
                    break true;
                }
                drop(gate);
                if vacuum.is_finished() {
                    break false;
                }
                std::thread::yield_now();
            };
            if middle {
                fx.db.drop_table("a").unwrap();
            }
            vacuum.join().unwrap().unwrap();
            middle
        })
    });
    assert!(stopped_in_the_middle, "nobody got in");
    assert_eq!(check_pages(&fx.db).1, 0);
    fx.close();
}

/// A scan remembers which leaf comes next. That leaf may be freed without being changed first, if
/// it was empty already, and then belong to another table.
#[test]
fn a_scan_does_not_follow_a_link_to_a_freed_leaf() {
    let fx = Fixture::new("link");
    let (a, b) = (fx.table("a"), fx.table("b"));
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 6000, 1000);
    fx.delete(a, &mut rows, |id| id > 3 && id < 5900);
    // Only the first leaf below each inner page stays, and the first of them has rows.
    fx.db.vacuum(a).unwrap();
    let handle = fx.db.get_table_handle(a).unwrap();
    let txn = fx.db.begin_txn();
    let config = PaxScanConfig {
        cursor_chunk_leaves: 1,
        target_batch_size: 1,
        ..PaxScanConfig::default()
    };
    let mut cursor = PaxRangeCursor::new(
        &fx.db.bp,
        &fx.db.txn_mgr,
        &handle,
        RowId(0)..RowId(u64::MAX),
        None,
        true,
        &txn.inner.snapshot,
        config,
    );
    let mut seen = Rows::new();
    // The next leaf after these rows is one that the second vacuum frees.
    for _ in 0..3 {
        add_batch(&cursor.next_batch().unwrap().unwrap(), &mut seen);
    }
    let stats = fx.db.vacuum(a).unwrap();
    assert!(stats.pages_freed > 0);
    assert_eq!(stats.pages_compacted, 0);
    let pages = fx.db.disk.alloc_state().0;
    while fx.db.disk.alloc_state().0 == pages {
        fx.insert(b, &mut Rows::new(), 100, 1000);
    }
    while let Some(batch) = cursor.next_batch().unwrap() {
        add_batch(&batch, &mut seen);
    }
    assert_eq!(seen, rows);
    drop(cursor);
    drop(txn);
    drop(handle);
    fx.close();
}

/// Run a commit on another thread, which must not wait for this one.
fn commit_now(db: &Arc<Database>, table: TableId, k: i64) -> bool {
    let (done, wait) = mpsc::channel();
    let db = Arc::clone(db);
    std::thread::spawn(move || {
        let mut txn = db.begin_txn();
        let row = vec![Value::Int64(k), Value::VarChar("new".into())];
        txn.insert(table, row).unwrap();
        txn.commit().unwrap();
        let _ = done.send(());
    });
    wait.recv_timeout(Duration::from_secs(10)).is_ok()
}

/// Commits go on during the long part of a checkpoint, and during the last write.
#[test]
fn commits_go_on_while_a_checkpoint_writes_the_changed_pages() {
    let fx = Fixture::new("checkpoint");
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 5000, 90);
    let events = Arc::new(Mutex::new(Vec::new()));
    let wrote_off_gate = Arc::new(AtomicBool::new(false));
    let observer: crate::storage::disk::IoObserver = {
        let (db, events, wrote_off_gate) = (
            Arc::downgrade(&fx.db),
            Arc::clone(&events),
            Arc::clone(&wrote_off_gate),
        );
        Arc::new(move |event| {
            let Some(db) = db.upgrade() else { return };
            let blocked = db.checkpoint_gate.try_read().is_err();
            if event == IoEvent::DataWritten
                && !blocked
                && !wrote_off_gate.swap(true, AtomicOrdering::SeqCst)
            {
                events.lock().unwrap().push(false);
                assert!(commit_now(&db, a, 1), "a commit had to wait");
                return;
            }
            if event != IoEvent::DataSynced {
                return;
            }
            let mut events = events.lock().unwrap();
            events.push(blocked);
            let k = events.len() as i64;
            drop(events);
            assert!(blocked || commit_now(&db, a, k), "a commit had to wait");
        })
    };
    *fx.db.disk.test_observer.lock().unwrap() = Some(observer);
    let dirty = fx.db.bp.dirty_pages();
    assert!(dirty > 64, "{dirty}");
    fx.db.checkpoint().unwrap();
    *fx.db.disk.test_observer.lock().unwrap() = None;
    // The first write, and the syncs before, under and after the gate.
    assert_eq!(*events.lock().unwrap(), [false, false, true, false]);

    let copy = fx.dir.with_extension("copy");
    let _ = std::fs::remove_dir_all(&copy);
    crash_copy(&fx.dir, &copy);
    let crashed = Database::open(&copy, config(false)).unwrap();
    assert_eq!(read(&crashed, a).len(), 5003);
    assert_eq!(check_pages(&crashed).1, 0);
    drop(crashed);
    std::fs::remove_dir_all(&copy).unwrap();
    fx.close();
}

/// A vacuum syncs the log before it frees pages. Everybody else waits for that, so what was
/// written before must be synced first, without a lock.
#[test]
fn commits_go_on_while_a_vacuum_syncs_what_others_have_written() {
    let fx = Fixture::new("backlog");
    let a = fx.table("a");
    let b = fx.table("b");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 10_000, 200);
    fx.delete(a, &mut rows, |_| true);
    assert!(fx.db.wal.unsynced_bytes() > 2 << 20);
    let result = Arc::new(Mutex::new(None));
    let observer: crate::storage::disk::IoObserver = {
        let (db, result) = (Arc::downgrade(&fx.db), Arc::clone(&result));
        let first = AtomicBool::new(true);
        Arc::new(move |event| {
            if event == IoEvent::LogSynced && first.swap(false, AtomicOrdering::SeqCst) {
                let committed = commit_now(&db.upgrade().unwrap(), b, 1);
                *result.lock().unwrap() = Some(committed);
            }
        })
    };
    *fx.db.wal.test_observer.lock().unwrap() = Some(observer);
    assert!(fx.db.vacuum(a).unwrap().pages_freed > 0);
    *fx.db.wal.test_observer.lock().unwrap() = None;
    assert_eq!(*result.lock().unwrap(), Some(true), "a commit had to wait");
    fx.close();
}

#[test]
fn a_cancelled_vacuum_leaves_a_table_that_the_next_one_can_finish() {
    let fx = Fixture::new("cancel");
    let a = fx.table("a");
    let mut rows = Rows::new();
    fx.insert(a, &mut rows, 20_000, 90);
    fx.delete(a, &mut rows, |id| id % 500 != 0);
    let mut sql = SqlSession::new(Arc::clone(&fx.db));
    let token = CancelToken::new();
    sql.set_cancel_token(Some(token.clone()));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while fx.db.stats().hint_sweeper.pages_inspected == 0 {
                std::thread::yield_now();
            }
            token.cancel();
        });
        assert!(matches!(sql.execute("VACUUM a"), Err(Error::Cancelled)));
    });
    assert_eq!(check_pages(&fx.db).1, 0);
    assert_eq!(read(&fx.db, a), rows);
    fx.db.vacuum(a).unwrap();
    assert_eq!(check_pages(&fx.db).1, 0);
    assert_eq!(read(&fx.db, a), rows);
    check_index(&fx.db, a, &rows);
    drop(sql);
    fx.close();
}

/// The leaves of an index from left to right. Checks the whole tree: every key is where a search
/// looks for it, and the leaves are linked.
fn index_leaves(db: &Database, index: &IndexHandle) -> Vec<PageId> {
    fn walk(
        db: &Database,
        page_id: PageId,
        low: &[u8],
        high: Option<&[u8]>,
        leaves: &mut Vec<PageId>,
    ) -> u16 {
        let page = db.bp.fetch_read(page_id).unwrap();
        let in_range = |key: &[u8]| key >= low && high.is_none_or(|high| key < high);
        if let Ok(leaf) = IndexLeafRef::new(&page) {
            assert_eq!(leaf.high_key(), high, "{page_id:?}");
            assert!((0..leaf.entry_count()).all(|i| in_range(leaf.key_at(i))));
            leaves.push(page_id);
            return 0;
        }
        let node = IndexInternalRef::new(&page).unwrap();
        assert_eq!(node.high_key(), high, "{page_id:?}");
        let keys: Vec<_> = (0..node.entry_count()).map(|i| node.key_at(i)).collect();
        assert!(keys.is_sorted_by(|a, b| a < b) && keys.iter().all(|key| in_range(key)));
        for child in 0..=keys.len() {
            let low = if child == 0 { low } else { keys[child - 1] };
            let high = keys.get(child).copied().or(high);
            let level = walk(db, node.nth_child(child), low, high, leaves);
            assert_eq!(level + 1, node.level());
        }
        node.level()
    }
    let mut leaves = Vec::new();
    walk(db, index.root_page(), &[], None, &mut leaves);
    for (i, &leaf) in leaves.iter().enumerate() {
        let page = db.bp.fetch_read(leaf).unwrap();
        let leaf = IndexLeafRef::new(&page).unwrap();
        let before = i.checked_sub(1).map_or(PageId::NONE, |i| leaves[i]);
        assert_eq!(leaf.prev_leaf(), before);
        assert_eq!(
            leaf.next_leaf(),
            *leaves.get(i + 1).unwrap_or(&PageId::NONE)
        );
    }
    leaves
}

#[test]
fn a_vacuum_frees_the_empty_leaves_of_an_index() {
    for seed in 1..=8 {
        println!("seed {seed}");
        let mut rng = Rng(seed);
        let mut fx = Fixture::new(&format!("index_leaves_{seed}"));
        let mut session = SqlSession::new(Arc::clone(&fx.db));
        session
            .execute_batch(
                "CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR); CREATE INDEX t_v ON t (v)",
            )
            .unwrap();
        // Long keys make a high tree, and keys of different lengths uneven pages.
        let widest = 1 + rng.below(1500);
        let mut rows = BTreeMap::new();
        for step in 0..8 {
            let table = fx.db.table_id("t").unwrap();
            let mut txn = fx.db.begin_txn();
            for _ in 0..rng.below(600) {
                let key = rng.below(1000) as i64;
                let v = format!("{key:04}{}", "x".repeat(rng.below(widest) as usize));
                let id = txn
                    .insert(table, vec![Value::Int64(key), Value::VarChar(v.clone())])
                    .unwrap();
                rows.insert(id, (key, v));
            }
            let (from, to) = (rng.below(1200) as i64 - 100, rng.below(1200) as i64);
            let everything = step == 7 || rng.below(6) == 0;
            rows.retain(|&id, (key, _)| {
                let delete = everything || (from..to).contains(key);
                assert!(!delete || txn.delete(table, id).unwrap());
                !delete
            });
            txn.commit().unwrap();
            fx.db.vacuum(table).unwrap();

            let index = fx.db.table_index_handles(table).remove(0);
            let leaves = index_leaves(&fx.db, &index);
            let empty = (leaves.iter())
                .filter(|&&leaf| {
                    let page = fx.db.bp.fetch_read(leaf).unwrap();
                    IndexLeafRef::new(&page).unwrap().entry_count() == 0
                })
                .count();
            let pages = crate::index::collect_index_pages(&fx.db.bp, &index).unwrap();
            // One for each page above, at most.
            assert!(empty <= (pages.len() - leaves.len()).max(1));
            if rows.is_empty() {
                assert_eq!((leaves.len(), empty), (1, 1));
            }
            let mut entries = Vec::new();
            crate::index::index_scan_range(&fx.db.bp, &index, &[], None, |id| {
                entries.push(id);
                Ok(true)
            })
            .unwrap();
            let mut expected: Vec<_> = rows.iter().map(|(id, (_, v))| (v, *id)).collect();
            expected.sort();
            let expected: Vec<_> = expected.into_iter().map(|(_, id)| id).collect();
            assert_eq!(entries, expected);
            assert_eq!(check_pages(&fx.db).1, 0, "lost pages");

            if rng.below(3) == 0 {
                // What a crash leaves has the same tree.
                if rng.below(2) == 0 {
                    fx.db.checkpoint().unwrap();
                }
                fx.db.wal.flush_sync().unwrap();
                let copy = fx.dir.with_extension("crash");
                crash_copy(&fx.dir, &copy);
                let db = Database::open(&copy, config(false)).unwrap();
                let index = db.table_index_handles(table).remove(0);
                assert_eq!(index_leaves(&db, &index), leaves);
                assert_eq!(check_pages(&db).1, 0, "lost pages");
                drop(session);
                drop(fx.db);
                std::fs::remove_dir_all(&fx.dir).unwrap();
                std::fs::rename(&copy, &fx.dir).unwrap();
                drop(db);
                fx.db = Arc::new(Database::open(&fx.dir, config(false)).unwrap());
                session = SqlSession::new(Arc::clone(&fx.db));
            }
        }
        drop(session);
        fx.close();
    }
}

/// Going on from such numbers would overflow, and new changes would then look older than the log.
#[test]
fn numbers_that_nothing_reaches_are_refused_on_opening() {
    use crate::wal::recovery::MAX_COUNTER;
    type Damage = fn(&Database, TableId);
    // A checkpoint with these numbers, and otherwise as it has to be.
    fn log_checkpoint(db: &Database, next_txn: u64, next_ts: u64, head: u64, cdc: u64) {
        let number = |number: u64, real: u64| if number == 0 { real } else { number };
        let real = db.latest_commit_ts();
        let record = WalRecord::Checkpoint {
            checkpoint_lsn: Lsn(1),
            next_txn_id: TxnId(number(next_txn, 1)),
            next_commit_ts: number(next_ts, real + 1),
            committed_head: number(head, real),
            cdc_flushed_commit_ts: cdc,
            settled_before: TxnId(1),
            committed_txns: Vec::new(),
            aborted_txns: Vec::new(),
        };
        db.wal.append(TxnId::NONE, record).unwrap();
    }
    const TOO_MUCH: u64 = MAX_COUNTER + 1;
    let damage: [(&str, Damage); 7] = [
        ("transaction", |db, _| log_checkpoint(db, TOO_MUCH, 0, 0, 0)),
        ("commit timestamp", |db, _| {
            log_checkpoint(db, 0, TOO_MUCH, 0, 0);
        }),
        ("commit timestamp", |db, _| {
            log_checkpoint(db, 0, 0, TOO_MUCH, 0);
        }),
        ("commit timestamp", |db, _| {
            log_checkpoint(db, 0, 0, db.latest_commit_ts() + 100, 0);
        }),
        ("commit timestamp", |db, _| {
            log_checkpoint(db, 0, 0, 0, TOO_MUCH);
        }),
        ("LSN", |db, _| db.wal.set_next_lsn(Lsn(MAX_COUNTER + 1))),
        ("row", |db, table| {
            let table = db.get_table_handle(table).unwrap();
            table
                .next_row_id
                .store(MAX_COUNTER + 1, AtomicOrdering::Release);
        }),
    ];
    for (i, (name, damage)) in damage.into_iter().enumerate() {
        let fx = Fixture::new(&format!("impossible_{i}"));
        let table = fx.table("t");
        damage(&fx.db, table);
        fx.insert(table, &mut Rows::new(), 1, 1);
        let Fixture { dir, db } = fx;
        drop(db);
        let log = std::fs::read(dir.join("wal.log")).unwrap();
        for _ in 0..2 {
            let error = Database::open(&dir, config(false)).err().unwrap();
            assert!(
                matches!(&error, Error::CorruptPage { reason, .. } if reason.contains(name)),
                "{error}"
            );
        }
        if name != "row" {
            assert_eq!(std::fs::read(dir.join("wal.log")).unwrap(), log);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
