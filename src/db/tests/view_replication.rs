//! Faults, races and tiny budgets in the durable output of materialized views. Every test
//! compares each commit's signed rows, timestamp and transaction with a model, because a lost
//! pair of cancelling commits leaves no trace in the final state.

use super::*;
use crate::cdc::view_log::fault::{Installed, Step, install};
use crate::{CdcReadEvent, CdcSlot, CdcSlotReader};
use arrow_array::{cast::AsArray, types::Int64Type};
use std::sync::atomic::AtomicUsize;

const SUMS: &str = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
const WAIT: Duration = Duration::from_secs(20);
const MODES: [ViewRefreshMode; 2] = [ViewRefreshMode::Sync, ViewRefreshMode::Async];

/// Rows and weights.
type Bag = BTreeMap<Vec<i64>, i64>;
type Change = (u64, TxnId, Bag);

fn config() -> DbConfig {
    let mut config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    config.exec.view_checkpoint_delta_bytes = 0;
    config
}

fn injected() -> Error {
    Error::Io(std::io::Error::other("injected"))
}

fn add(bag: &mut Bag, row: Vec<i64>, weight: i64) {
    let total = bag.entry(row.clone()).or_default();
    *total += weight;
    if *total == 0 {
        bag.remove(&row);
    }
}

fn bag_of(delta: &SpineSnapshot) -> Bag {
    let stop = AtomicBool::new(false);
    let mut scan = delta.scan_all(&stop).unwrap();
    let mut bag = Bag::new();
    while let Some(b) = scan.next_payload_batch().unwrap() {
        add_batch(&mut bag, &b);
    }
    bag
}

fn add_batch(bag: &mut Bag, b: &ExecBatch) {
    for (i, &w) in b.weights_slice().unwrap().iter().enumerate() {
        assert_ne!(w, 0);
        let row = b
            .batch
            .columns()
            .iter()
            .map(|c| c.as_primitive::<Int64Type>().value(i))
            .collect();
        add(bag, row, w);
    }
}

/// Table `a(k, v)` and the view `g` of its sums, with every change the view must emit.
struct World {
    dir: PathBuf,
    db: Arc<Database>,
    cfg: DbConfig,
    a: TableId,
    rows: BTreeMap<RowId, (i64, i64)>,
    changes: Vec<Change>,
}

impl World {
    fn new(name: &str, mode: ViewRefreshMode, cfg: DbConfig) -> Self {
        let dir =
            std::env::temp_dir().join(format!("fdb_vrepl_{name}_{mode:?}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let a = db
            .create_table(
                "a",
                vec![
                    ColumnDef::new("k", DataType::Int64, false),
                    ColumnDef::new("v", DataType::Int64, false),
                ],
            )
            .unwrap();
        let mut world = Self {
            dir,
            db,
            cfg,
            a,
            rows: BTreeMap::new(),
            changes: Vec::new(),
        };
        world.commit(&[(0, 10), (1, 20)], 0);
        world.db.create_materialized_view("g", SUMS, mode).unwrap();
        world
    }

    fn sums(&self) -> Bag {
        let mut sums: BTreeMap<i64, i64> = BTreeMap::new();
        for &(k, v) in self.rows.values() {
            *sums.entry(k).or_default() += v;
        }
        sums.into_iter().map(|(k, s)| (vec![k, s], 1)).collect()
    }

    /// Insert `rows` and delete the newest `remove` older ones in one transaction.
    fn commit(&mut self, rows: &[(i64, i64)], remove: usize) -> u64 {
        let before = self.sums();
        let mut txn = self.db.begin_txn();
        let gone: Vec<_> = self.rows.keys().rev().take(remove).copied().collect();
        for id in gone {
            txn.delete(self.a, id).unwrap();
            self.rows.remove(&id);
        }
        for &(k, v) in rows {
            let id = txn
                .insert(self.a, vec![Value::Int64(k), Value::Int64(v)])
                .unwrap();
            self.rows.insert(id, (k, v));
        }
        let id = txn.txn_id();
        let ts = txn.commit().unwrap();
        let mut change = self.sums();
        for (row, w) in before {
            add(&mut change, row, -w);
        }
        if !change.is_empty() {
            self.changes.push((ts, id, change));
        }
        ts
    }

    /// One commit that changes the view and one that takes it back.
    fn there_and_back(&mut self, i: i64) -> u64 {
        self.commit(&[(i % 3, 1 + i)], 0);
        self.commit(&[], 1)
    }

    fn slot(&self, name: &str) -> CdcSlot {
        let (slot, snapshot) = self
            .db
            .create_view_cdc_slot_with_snapshot(name, "g")
            .unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
        slot
    }

    /// Everything from the reader's position through the last commit, against the model.
    fn check(&self, name: &str) {
        let mut reader = self.db.open_cdc_slot(name).unwrap();
        self.check_reader(&mut reader);
    }

    fn check_reader(&self, reader: &mut CdcSlotReader) {
        let from = reader.position();
        let got = drain(reader, self.db.latest_commit_ts());
        let want: Vec<_> = self.changes.iter().filter(|c| c.0 > from).collect();
        assert_eq!(got.iter().collect::<Vec<_>>(), want);
    }

    fn stats(&self) -> crate::ViewCdcStats {
        self.db.view_cdc_stats("g").unwrap().unwrap()
    }

    fn crash(&mut self) {
        self.close();
        self.open().unwrap();
    }

    fn close(&mut self) {
        // Replace the handle by one that is closed as well, since there is no empty one.
        let spare = self.dir.with_extension("spare");
        let _ = std::fs::remove_dir_all(&spare);
        let spare_db = Arc::new(Database::open(&spare, DbConfig::default()).unwrap());
        let db = std::mem::replace(&mut self.db, spare_db);
        assert!(Arc::into_inner(db).is_some(), "still shared");
    }

    fn open(&mut self) -> Result<()> {
        self.db = Arc::new(Database::open(&self.dir, self.cfg.clone())?);
        Ok(())
    }

    fn view_dir(&self) -> PathBuf {
        self.dir.join(format!(
            "views/v_{}",
            self.db.get_view("g").unwrap().view_id().0
        ))
    }

    fn finish(self) {
        let spare = self.dir.with_extension("spare");
        a4_cleanup(self.dir, self.db);
        let _ = std::fs::remove_dir_all(spare);
    }
}

/// All batches through `through`, tolerating reported production failures.
fn drain(reader: &mut CdcSlotReader, through: u64) -> Vec<Change> {
    let deadline = Instant::now() + WAIT;
    let mut out = Vec::new();
    while reader.position() < through {
        assert!(
            Instant::now() < deadline,
            "stalled at {}",
            reader.position()
        );
        match reader.next_event_blocking(Some(Duration::from_millis(200))) {
            Ok(Some(CdcReadEvent::Batch(b))) => {
                let [CdcEntry::ViewZSetDelta { delta, .. }] = b.entries.as_slice() else {
                    panic!("{:?}", b.entries)
                };
                out.push((b.commit_ts, b.txn_id, bag_of(delta)));
            }
            Ok(_) => {}
            Err(Error::CdcRepairRequired { .. }) => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => panic!("{e}"),
        }
    }
    out
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Blocks whoever reaches `step` under a directory until opened.
struct Gate {
    state: Arc<(Mutex<(bool, usize)>, Condvar)>,
    _hook: Installed,
}

impl Gate {
    fn at(dir: &Path, step: Step) -> Self {
        Self::when(dir, move |at| at == step)
    }

    fn when(dir: &Path, here: impl Fn(Step) -> bool + Send + Sync + 'static) -> Self {
        let state = Arc::new((Mutex::new((false, 0)), Condvar::new()));
        let shared = state.clone();
        let hook = install(dir, move |at| {
            if here(at) {
                let mut st = shared.0.lock().unwrap();
                st.1 += 1;
                while !st.0 {
                    st = shared.1.wait(st).unwrap();
                }
            }
            Ok(())
        });
        Self { state, _hook: hook }
    }

    fn reached(&self) {
        until("nobody reached the gate", || {
            self.state.0.lock().unwrap().1 > 0
        });
    }

    fn open(&self) {
        self.state.0.lock().unwrap().0 = true;
        self.state.1.notify_all();
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.open();
    }
}

const OUTPUT_STEPS: [Step; 6] = [
    Step::Write,
    Step::SegmentSync,
    Step::SegmentDirSync,
    Step::ManifestWrite,
    Step::ManifestRename,
    Step::ManifestDirSync,
];

#[test]
fn a_full_queue_is_replayed_while_commits_continue() {
    for mode in MODES {
        let mut w = World::new("full_queue", mode, config());
        w.slot("s");
        let gate = Gate::at(&w.view_dir(), Step::SegmentSync);
        w.commit(&[(0, 5)], 0);
        gate.reached();
        let durable = w.stats().durable_commit_ts;
        for i in 0..200 {
            w.there_and_back(i);
        }
        // An aborted transaction leaves nothing in the output.
        let mut txn = w.db.begin_txn();
        txn.insert(w.a, vec![Value::Int64(0), Value::Int64(1000)])
            .unwrap();
        txn.abort().unwrap();
        // A commit that cancels out emits nothing either, and still counts as progress.
        let last = w.commit(&[], 0);
        w.db.wait_for_view_commit_ts("g", last, Some(WAIT)).unwrap();
        let stats = w.stats();
        assert_eq!(stats.queue_overflows, 1, "{mode:?}");
        assert_eq!(stats.max_queued_commits, crate::cdc::view_log::RING);
        assert_eq!(stats.durable_commit_ts, durable);
        assert_eq!(stats.applied_commit_ts, last);
        gate.open();
        // Commits go on during the replay.
        for i in 0..100 {
            w.there_and_back(i);
        }
        w.check("s");
        // The last output is readable an instant before its repair is counted.
        until("no repair", || w.stats().repairs >= 1);
        let stats = w.stats();
        assert_eq!(stats.last_error, None);
        // Back on the queue.
        let repairs = stats.repairs;
        w.there_and_back(7);
        w.check("s");
        assert_eq!(w.stats().repairs, repairs);
        w.crash();
        w.check("s");
        w.finish();
    }
}

fn check_one_delta_larger_than_the_queue_is_replayed(mode: ViewRefreshMode) {
    {
        let mut cfg = config();
        cfg.exec.memory_limit_bytes = 4 << 20;
        cfg.exec.spine_mem_budget_bytes = 256 << 10;
        cfg.exec.target_batch_size = 512;
        let mut w = World::new("oversized", mode, cfg);
        w.slot("s");
        w.commit(&[(0, 1)], 0);
        // Every group is new, so the delta has as many rows as the transaction.
        let many: Vec<_> = (0..12_000).map(|k| (k + 10, k)).collect();
        w.commit(&many, 0);
        w.commit(&[], many.len());
        w.commit(&[(0, 2)], 0);
        w.check("s");
        let stats = w.stats();
        assert!(stats.queue_overflows >= 1, "{stats:?}");
        assert!(stats.max_queued_bytes <= 512 << 10, "{stats:?}");
        let mut reader = w.db.open_cdc_slot("s").unwrap();
        w.check_reader(&mut reader);
        assert!(reader.stats().blocks_decoded > 40);
        drop(reader);
        w.crash();
        w.check("s");
        w.finish();
    }
}

#[test]
fn one_delta_larger_than_the_queue_is_replayed_sync() {
    check_one_delta_larger_than_the_queue_is_replayed(ViewRefreshMode::Sync);
}

#[test]
fn one_delta_larger_than_the_queue_is_replayed_async() {
    check_one_delta_larger_than_the_queue_is_replayed(ViewRefreshMode::Async);
}

/// A second overflow during the replay, and then failures of the replay itself.
#[test]
fn a_replay_that_is_overrun_or_fails_is_finished_later() {
    for mode in MODES {
        let mut w = World::new("overrun", mode, config());
        w.slot("s");
        let gate = Gate::at(&w.view_dir(), Step::SegmentSync);
        w.commit(&[(0, 5)], 0);
        gate.reached();
        for i in 0..150 {
            w.there_and_back(i);
        }
        let last = w.db.latest_commit_ts();
        w.db.wait_for_view_commit_ts("g", last, Some(WAIT)).unwrap();
        let dir = w.view_dir();
        let mut second = None;
        std::thread::scope(|s| {
            // Catch the replay's own first write.
            s.spawn(|| {
                let epoch = w.db.get_view("g").unwrap().epoch().unwrap();
                let replay = Gate::when(&dir, move |at| at == Step::Write && !epoch.needs_replay());
                gate.open();
                replay.reached();
                second = Some(replay);
            });
        });
        for i in 0..150 {
            w.there_and_back(i);
        }
        let last = w.db.latest_commit_ts();
        w.db.wait_for_view_commit_ts("g", last, Some(WAIT)).unwrap();
        assert_eq!(w.stats().queue_overflows, 2);
        let left = Arc::new(AtomicUsize::new(0));
        let fail = {
            let left = left.clone();
            install(&dir.join("cdc"), move |step| {
                if step != Step::Read
                    && left.load(AtomicOrdering::SeqCst) > 0
                    && left.fetch_sub(1, AtomicOrdering::SeqCst) > 0
                {
                    return Err(injected());
                }
                Ok(())
            })
        };
        left.store(4, AtomicOrdering::SeqCst);
        second.unwrap().open();
        w.check("s");
        assert_eq!(left.load(AtomicOrdering::SeqCst), 0);
        assert!(w.stats().producer_failures >= 4);
        drop(fail);
        w.finish();
    }
}

#[test]
fn a_synchronous_cascade_is_replayed_for_parent_and_child() {
    let mut w = World::new("cascade", ViewRefreshMode::Sync, config());
    w.db.create_materialized_view(
        "c",
        "SELECT k, s FROM g WHERE s >= 12",
        ViewRefreshMode::Sync,
    )
    .unwrap();
    w.slot("s");
    let (_, snapshot) = w.db.create_view_cdc_slot_with_snapshot("c", "c").unwrap();
    snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
    // The child's checkpoint moves ahead of the parent's, so the two replay from their own.
    for i in 0..5 {
        w.there_and_back(i);
    }
    w.db.checkpoint_view("c").unwrap();
    let gate = Gate::at(&w.dir.join("views"), Step::SegmentSync);
    w.commit(&[(0, 5)], 0);
    gate.reached();
    for i in 0..150 {
        w.there_and_back(i);
    }
    gate.open();
    w.check("s");
    for _ in 0..2 {
        let mut child = w.db.open_cdc_slot("c").unwrap();
        let from = child.position();
        let want: Vec<Change> = w
            .changes
            .iter()
            .filter(|c| c.0 > from)
            .map(|(ts, txn, bag)| {
                let bag = bag.iter().filter(|(row, _)| row[1] >= 12);
                (*ts, *txn, bag.map(|(r, w)| (r.clone(), *w)).collect())
            })
            .filter(|c: &Change| !c.2.is_empty())
            .collect();
        assert_eq!(drain(&mut child, w.db.latest_commit_ts()), want);
        drop(child);
        until("no repair", || {
            let stats = w.db.view_cdc_stats("c").unwrap().unwrap();
            stats.repairs > 0 || stats.commits_written == 0
        });
        w.crash();
    }
    w.finish();
}

/// Each step fails by itself, by a panic, and until the process dies. No output is lost,
/// nothing unpublished is readable, and the checkpoint never passes the output.
fn check_a_failure_at_any_output_step_loses_nothing(mode: ViewRefreshMode) {
    {
        for step in OUTPUT_STEPS {
            for kind in 0..3 {
                let cfg = config();
                let mut w = World::new("steps", mode, cfg);
                // Small segments, so that every group also starts a file.
                w.db.update_cdc_config(|cdc| {
                    cdc.segment_size_bytes = 512;
                    cdc.view_max_retention_bytes = 8 << 20;
                })
                .unwrap();
                w.slot("s");
                w.there_and_back(1);
                w.check("s");
                let durable = w.stats().durable_commit_ts;
                let hits = Arc::new(AtomicUsize::new(0));
                let seen = hits.clone();
                let hook = install(&w.view_dir().join("cdc"), move |at| {
                    if at == step {
                        let n = seen.fetch_add(1, AtomicOrdering::SeqCst);
                        match kind {
                            0 if n < 2 => return Err(injected()),
                            1 if n < 2 => panic!("injected"),
                            2 => return Err(injected()),
                            _ => {}
                        }
                    }
                    Ok(())
                });
                for i in 0..4 {
                    w.there_and_back(i);
                }
                let mut i = 0;
                until(&format!("{mode:?} {step:?} {kind} is not reached"), || {
                    // Not every group starts a file.
                    i += 1;
                    if i % 50 == 0 {
                        w.there_and_back(i);
                    }
                    hits.load(AtomicOrdering::SeqCst) > 0
                });
                if kind == 2 {
                    let last = w.db.latest_commit_ts();
                    w.db.wait_for_view_commit_ts("g", last, Some(WAIT)).unwrap();
                    let stats = w.stats();
                    assert_eq!(stats.durable_commit_ts, durable, "{step:?}");
                    let mut reader = w.db.open_cdc_slot("s").unwrap();
                    // What was durable before is still delivered, then the failure.
                    assert!(matches!(
                        loop {
                            match reader.next_event_blocking(Some(WAIT)) {
                                Ok(Some(_)) => {}
                                other => break other,
                            }
                        },
                        Err(Error::CdcRepairRequired { .. })
                    ));
                    assert_eq!(reader.position(), durable);
                    let before = w.db.view_checkpoint_commit_ts("g").unwrap();
                    assert!(w.db.checkpoint_view("g").is_err());
                    assert_eq!(w.db.view_checkpoint_commit_ts("g").unwrap(), before);
                    drop(reader);
                    w.close();
                    drop(hook);
                    w.open().unwrap();
                    assert_eq!(w.db.stats().view_recovery.base_scans, 0);
                    w.check("s");
                    w.crash();
                } else {
                    w.check("s");
                    drop(hook);
                }
                w.check("s");
                w.there_and_back(9);
                w.db.checkpoint().unwrap();
                w.check("s");
                w.finish();
            }
        }
    }
}

#[test]
fn a_failure_at_any_output_step_loses_nothing_sync() {
    check_a_failure_at_any_output_step_loses_nothing(ViewRefreshMode::Sync);
}

#[test]
fn a_failure_at_any_output_step_loses_nothing_async() {
    check_a_failure_at_any_output_step_loses_nothing(ViewRefreshMode::Async);
}

/// Recovery writes the missing suffix itself. Dying again at any of its steps is harmless.
#[test]
fn recovery_can_fail_at_any_output_step_and_start_over() {
    for step in OUTPUT_STEPS {
        let mut w = World::new("recovery_steps", ViewRefreshMode::Sync, config());
        w.slot("s");
        let cdc = w.view_dir().join("cdc");
        let hook = install(&cdc, move |at| match at {
            Step::Write => Err(injected()),
            _ => Ok(()),
        });
        for i in 0..5 {
            w.there_and_back(i);
        }
        w.close();
        drop(hook);
        for _ in 0..2 {
            let hook = install(
                &cdc,
                move |at| {
                    if at == step { Err(injected()) } else { Ok(()) }
                },
            );
            assert!(w.open().is_err(), "{step:?}");
            drop(hook);
        }
        w.open().unwrap();
        w.check("s");
        w.finish();
    }
}

#[test]
fn history_that_is_gone_expires_the_slots_before_anything_else() {
    for step in [Step::SlotsWrite, Step::SlotsRename, Step::SlotsDirSync] {
        let mut w = World::new("expiry", ViewRefreshMode::Sync, config());
        let slot = w.slot("s");
        let gate = Gate::at(&w.view_dir(), Step::SegmentSync);
        w.commit(&[(0, 5)], 0);
        gate.reached();
        for i in 0..150 {
            w.there_and_back(i);
        }
        // The replay has nothing to start from.
        std::fs::remove_file(w.view_dir().join("manifest.current")).unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = hits.clone();
        let hook = install(&w.dir.join("cdc"), move |at| {
            if at == step {
                seen.fetch_add(1, AtomicOrdering::SeqCst);
                return Err(injected());
            }
            Ok(())
        });
        gate.open();
        until("no expiry was tried", || {
            hits.load(AtomicOrdering::SeqCst) > 1
        });
        // The queue is empty and armed again. It must not certify what the replay owes.
        let durable = w.stats().durable_commit_ts;
        let last = w.there_and_back(1);
        let tried = hits.load(AtomicOrdering::SeqCst);
        until("no retry", || hits.load(AtomicOrdering::SeqCst) > tried + 1);
        let stats = w.stats();
        assert_eq!(stats.durable_commit_ts, durable, "{step:?}");
        assert!(durable < last);
        assert_eq!((stats.active_slots, stats.expired_slots), (1, 0));
        drop(hook);
        until("the slot does not expire", || {
            matches!(w.db.open_cdc_slot("s"), Err(Error::CdcSlotExpired { .. }))
        });
        // It stays listed until dropped, and the view accepts a new epoch at once.
        assert!(w.db.drop_view("g").is_err());
        let fresh = w.slot("fresh");
        assert!(fresh.view_epoch > slot.view_epoch);
        w.there_and_back(2);
        w.check("fresh");
        w.crash();
        w.check("fresh");
        assert!(matches!(
            w.db.open_cdc_slot("s"),
            Err(Error::CdcSlotExpired { .. })
        ));
        w.db.drop_cdc_slot("s", slot.generation).unwrap();
        w.db.drop_cdc_slot("fresh", fresh.generation).unwrap();
        assert!(!w.view_dir().join("cdc").exists());
        assert!(w.db.drop_view("g").unwrap());
        w.finish();
    }
}

/// Handing off output, filling the queue and dropping what does not fit are all part of the
/// publication of a commit.
#[test]
fn stage3_handoff_allocates_nothing_even_when_it_overflows() {
    for sql in [SUMS, "SELECT k, v AS s FROM a WHERE v > 0"] {
        let dir = stage3_test_dir("vrepl_allocs");
        let db = Arc::new(Database::open(&dir, config()).unwrap());
        let columns = ["k", "v"].map(|c| ColumnDef::new(c, DataType::Int64, false));
        let a = db.create_table("a", columns.to_vec()).unwrap();
        let view = db
            .create_materialized_view("g", sql, ViewRefreshMode::Sync)
            .unwrap();
        let (_, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "g").unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
        let gate = Gate::at(
            &dir.join(format!("views/v_{}", view.view_id().0)),
            Step::SegmentSync,
        );
        reset_stage3_alloc_probe(&db);
        for v in 1..=300 {
            let mut txn = db.begin_txn();
            txn.insert(a, vec![Value::Int64(0), Value::Int64(v)])
                .unwrap();
            txn.commit().unwrap();
        }
        assert_eq!(stage3_alloc_probe(&db), (0, 300), "{sql}");
        let stats = db.view_cdc_stats("g").unwrap().unwrap();
        assert_eq!(stats.queue_overflows, 1);
        drop(gate);
        drop(view);
        a4_cleanup(dir, db);
    }
}

/// A commit whose views panic is published, so its output has to come from a replay.
#[test]
fn output_of_a_commit_whose_view_update_panicked_is_not_certified_as_empty() {
    let mut w = World::new("panic", ViewRefreshMode::Sync, config());
    w.slot("s");
    w.there_and_back(1);
    w.check("s");
    *w.db.test_apply_views_hook.lock().unwrap() = Some(Box::new(|| panic!("injected")));
    let result = catch_unwind(AssertUnwindSafe(|| w.commit(&[(0, 7)], 0)));
    assert!(result.is_err());
    let last = w.db.latest_commit_ts();
    let mut reader = w.db.open_cdc_slot("s").unwrap();
    let got = drain(&mut reader, last);
    let (ts, _, bag) = got.last().unwrap();
    assert_eq!(*ts, last);
    let want = Bag::from([(vec![0, 10], -1), (vec![0, 17], 1)]);
    assert_eq!(*bag, want);
    drop(reader);
    w.finish();
}

#[test]
fn a_checkpoint_waits_for_output_and_reports_why_it_cannot_go_on() {
    for mode in MODES {
        let mut w = World::new("fence", mode, config());
        w.slot("s");
        let gate = Gate::at(&w.view_dir(), Step::SegmentSync);
        let before = w.db.view_checkpoint_commit_ts("g").unwrap();
        let last = w.there_and_back(1);
        gate.reached();
        std::thread::scope(|s| {
            let db = &w.db;
            let waiter = s.spawn(|| db.checkpoint_view("g"));
            std::thread::sleep(Duration::from_millis(100));
            assert!(!waiter.is_finished());
            assert_eq!(db.view_checkpoint_commit_ts("g").unwrap(), before);
            // Commits and barriers do not wait with it.
            let mut txn = db.begin_txn();
            txn.insert(w.a, vec![Value::Int64(0), Value::Int64(0)])
                .unwrap();
            let ts = txn.commit().unwrap();
            db.wait_for_view_commit_ts("g", ts, Some(WAIT)).unwrap();
            gate.open();
            assert!(waiter.join().unwrap().unwrap() >= last);
        });
        let stats = w.stats();
        assert!(stats.checkpoint_waits >= 1 && stats.checkpoint_wait_ns > 50_000_000);
        assert!(Some(stats.durable_commit_ts) >= w.db.view_checkpoint_commit_ts("g").unwrap());
        w.finish();
    }
}

/// Closing the database while a checkpoint waits for output must not let it go ahead.
#[test]
fn shutdown_does_not_release_a_checkpoint_past_the_output() {
    for mode in MODES {
        let mut w = World::new("shutdown", mode, config());
        w.slot("s");
        let hook = install(&w.view_dir().join("cdc"), |at| match at {
            Step::SegmentSync => {
                std::thread::sleep(Duration::from_millis(150));
                Err(injected())
            }
            _ => Ok(()),
        });
        w.there_and_back(1);
        w.db.view_checkpoints.poke();
        let checkpoints = w.db.view_checkpoints.clone();
        let wanted = vec![w.db.get_view("g").unwrap()];
        let pass = std::thread::spawn(move || {
            let guard = checkpoints.lock_pass();
            let _ = checkpoints.checkpoint_views(&guard, &wanted);
        });
        std::thread::sleep(Duration::from_millis(50));
        w.close();
        pass.join().unwrap();
        drop(hook);
        w.open().unwrap();
        assert_eq!(w.db.stats().view_recovery.base_scans, 0);
        w.check("s");
        w.finish();
    }
}

/// Every write of the first and of a later enrollment fails once. Either there is no slot, or
/// there is a pending one that has all it needs. A retry works in both cases.
#[test]
fn enrollment_can_fail_at_any_step_and_be_retried() {
    let steps = [
        Step::ManifestWrite,
        Step::ManifestRename,
        Step::ManifestDirSync,
        Step::SlotsWrite,
        Step::SlotsRename,
        Step::SlotsDirSync,
    ];
    for later in [false, true] {
        for step in steps {
            for mode in MODES {
                let mut w = World::new("enroll_steps", mode, config());
                if later {
                    w.slot("first");
                    w.there_and_back(1);
                }
                let armed = Arc::new(AtomicBool::new(true));
                let used = armed.clone();
                let hook = install(&w.dir, move |at| {
                    if at == step && used.swap(false, AtomicOrdering::SeqCst) {
                        return Err(injected());
                    }
                    Ok(())
                });
                let result = w.db.create_view_cdc_slot_with_snapshot("s", "g");
                let listed = w.db.list_cdc_slots().into_iter().find(|s| s.name == "s");
                // With an epoch running, its writer may be the one to fail, and recover.
                if let Ok((_, snapshot)) = result {
                    snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
                } else {
                    if let Some(slot) = listed {
                        assert_eq!(step, Step::SlotsDirSync);
                        assert!(slot.bootstrap_pending);
                        w.there_and_back(2);
                        w.crash();
                        assert!(matches!(
                            w.db.open_cdc_slot("s"),
                            Err(Error::CdcBootstrapPending(_))
                        ));
                        w.db.drop_cdc_slot("s", slot.generation).unwrap();
                    } else if !later {
                        assert!(!w.view_dir().join("cdc").exists(), "{step:?}");
                        assert!(w.db.view_cdc_stats("g").unwrap().is_none());
                    }
                    w.slot("s");
                }
                drop(hook);
                w.there_and_back(3);
                w.check("s");
                if later {
                    w.check("first");
                }
                w.crash();
                w.check("s");
                w.finish();
            }
        }
    }
}

/// Pause enrollment at each of its durable steps and commit, collect, checkpoint and try to
/// drop meanwhile. The snapshot plus the tail after it is always the whole view.
#[test]
fn enrollment_joins_snapshot_and_tail_whatever_happens_in_between() {
    for later in [false, true] {
        for step in [Step::ManifestWrite, Step::SlotsWrite] {
            for mode in MODES {
                let mut w = World::new("enroll_race", mode, config());
                if later {
                    w.slot("first");
                }
                let dir = match step {
                    Step::SlotsWrite => w.dir.join("cdc"),
                    _ => w.view_dir().join("cdc"),
                };
                let gate = Gate::at(&dir, step);
                let db = w.db.clone();
                let enroll =
                    std::thread::spawn(move || db.create_view_cdc_slot_with_snapshot("s", "g"));
                if later && step == Step::ManifestWrite {
                    // Give the epoch something to publish.
                    w.commit(&[(2, 2)], 0);
                }
                gate.reached();
                std::thread::scope(|s| {
                    if step == Step::SlotsWrite {
                        // Commits wait for the slot directory, so they cannot open the gate.
                        s.spawn(|| {
                            std::thread::sleep(Duration::from_millis(50));
                            gate.open();
                        });
                    }
                    for i in 0..5 {
                        w.there_and_back(i);
                    }
                });
                gate.open();
                let (slot, snapshot) = enroll.join().unwrap().unwrap();
                assert!(w.db.drop_view("g").is_err());
                w.commit(&[(1, 1)], 0);
                w.db.checkpoint().unwrap();
                let mut state = Bag::new();
                let done = snapshot
                    .scan(|b| {
                        add_batch(&mut state, &b);
                        Ok(())
                    })
                    .unwrap();
                done.complete().unwrap();
                let mut reader = w.db.open_cdc_slot("s").unwrap();
                assert_eq!(reader.position(), slot.acked_commit_ts);
                for (_, _, change) in drain(&mut reader, w.db.latest_commit_ts()) {
                    for (row, weight) in change {
                        add(&mut state, row, weight);
                    }
                }
                assert_eq!(state, w.sums(), "{later} {step:?} {mode:?}");
                drop(reader);
                w.finish();
            }
        }
    }
}

/// A reader keeps the file it reads from across retention, and then learns that it is too late.
#[test]
fn retention_keeps_files_that_are_being_read() {
    let cfg = config();
    let mut w = World::new("lease", ViewRefreshMode::Sync, cfg);
    w.db.update_cdc_config(|cdc| cdc.view_max_retention_bytes = 1200)
        .unwrap();
    let slow = w.slot("slow");
    w.slot("fast");
    let first = w.commit(&[(0, 1)], 0);
    let mut fast = w.db.open_cdc_slot("fast").unwrap();
    assert_eq!(drain(&mut fast, first).len(), 1);
    fast.ack(first).unwrap();
    let path = w
        .view_dir()
        .join(format!("cdc/e_{}/seg_{first}.vclog", slow.generation));
    assert!(path.exists());
    let mut reader = w.db.open_cdc_slot("slow").unwrap();
    let gate = Gate::at(&path, Step::Read);
    let blocked = std::thread::spawn(move || {
        let result = reader.next_event();
        (result, reader)
    });
    gate.reached();
    for i in 0..10 {
        let last = w.commit(&[(0, i)], 0);
        drain(&mut fast, last);
        fast.ack(last).unwrap();
    }
    // Forced out of the manifest, still there for the reader.
    assert!(path.exists());
    let stats = w.stats();
    assert!(stats.min_available_commit_ts > first);
    assert!(
        stats.leased_bytes > 0 && stats.retained_bytes <= 1200,
        "{stats:?}"
    );
    assert_eq!((stats.active_slots, stats.expired_slots), (1, 1));
    gate.open();
    let (result, reader) = blocked.join().unwrap();
    assert!(
        matches!(result, Err(Error::CdcSlotExpired { .. })),
        "{result:?}"
    );
    assert!(reader.ack(first).is_err());
    assert!(!path.exists());
    assert_eq!(w.stats().leased_bytes, 0);
    w.check("fast");
    drop((reader, fast));
    w.finish();
}

/// If the expiry of an overtaken slot cannot be made durable, nothing it needs is deleted.
#[test]
fn retention_does_not_pass_a_slot_whose_expiry_is_not_durable() {
    for step in [Step::SlotsWrite, Step::SlotsDirSync] {
        let cfg = config();
        let mut w = World::new("expiry_write", ViewRefreshMode::Sync, cfg);
        w.db.update_cdc_config(|cdc| cdc.view_max_retention_bytes = 1200)
            .unwrap();
        w.slot("s");
        // The base log creates its active segment now, which the hook would hit too.
        w.there_and_back(0);
        w.check("s");
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = hits.clone();
        let hook = install(&w.dir.join("cdc"), move |at| {
            if at == step {
                seen.fetch_add(1, AtomicOrdering::SeqCst);
                return Err(injected());
            }
            Ok(())
        });
        for i in 0..10 {
            w.there_and_back(i);
        }
        until("retention is not enforced", || {
            hits.load(AtomicOrdering::SeqCst) > 1
        });
        let stats = w.stats();
        assert_eq!(stats.expired_slots, 0);
        assert!(stats.retained_bytes <= 1200);
        // All that was published can still be read.
        let mut reader = w.db.open_cdc_slot("s").unwrap();
        let got = drain(&mut reader, stats.durable_commit_ts);
        assert!(!got.is_empty());
        assert_eq!(got[..], w.changes[w.changes.len() - 22..][..got.len()]);
        drop(reader);
        w.close();
        drop(hook);
        w.open().unwrap();
        // The directory may or may not say so yet, but the history never just vanishes.
        until("the slot does not expire", || {
            matches!(w.db.open_cdc_slot("s"), Err(Error::CdcSlotExpired { .. }))
        });
        w.finish();
    }
}

/// Acknowledged history goes segment by segment, and the output of one commit that is larger
/// than the limit ends the epoch without a partial delivery.
#[test]
fn retention_is_exact_at_the_floor() {
    let cfg = config();
    let mut w = World::new("floor", ViewRefreshMode::Sync, cfg);
    w.db.update_cdc_config(|cdc| {
        cdc.segment_size_bytes = 512;
        cdc.view_max_retention_bytes = 8 << 20;
    })
    .unwrap();
    let slot = w.slot("s");
    for i in 0..20 {
        w.there_and_back(i);
    }
    // Acknowledged output can be dropped whenever the writer publishes, so let it finish first.
    w.db.checkpoint_view("g").unwrap();
    let mut reader = w.db.open_cdc_slot("s").unwrap();
    let ack = w.changes[25].0;
    drain(&mut reader, ack);
    assert_eq!(w.stats().min_available_commit_ts, slot.acked_commit_ts + 1);
    reader.ack(ack).unwrap();
    let floor = w.stats().min_available_commit_ts;
    let stats = w.stats();
    assert!(
        floor > slot.acked_commit_ts + 1 && floor <= ack + 1,
        "{ack} {stats:?}"
    );
    let late = w.db.create_view_cdc_slot("late", "g", floor - 1, None);
    assert!(
        matches!(late, Err(Error::CdcSlotExpired { .. })),
        "{late:?}"
    );
    w.db.create_view_cdc_slot("floor", "g", floor, None)
        .unwrap();
    w.check("floor");
    let head = w.stats().durable_commit_ts;
    assert!(
        w.db.create_view_cdc_slot("ahead", "g", head + 2, None)
            .is_err()
    );
    w.db.create_view_cdc_slot("ready", "g", head + 1, None)
        .unwrap();
    w.there_and_back(1);
    w.check("ready");
    drop(reader);
    w.crash();
    assert_eq!(w.stats().min_available_commit_ts, floor);
    w.check("floor");
    w.check("ready");
    w.finish();
}

/// Output goes through the tiniest budgets in several blocks, with one file handle or so.
fn check_constrained_memory_and_descriptors_only_slow_output_down(mode: ViewRefreshMode) {
    {
        let mut cfg = config();
        cfg.exec.memory_limit_bytes = 3 << 20;
        cfg.exec.spine_mem_budget_bytes = 128 << 10;
        cfg.exec.target_batch_size = 256;
        let mut w = World::new("tiny", mode, cfg);
        w.db.update_cdc_config(|cdc| cdc.segment_size_bytes = 64 << 10)
            .unwrap();
        w.slot("s");
        for round in 0..3 {
            let many: Vec<_> = (0..5_000).map(|k| (k + 10, k + round)).collect();
            w.commit(&many, 0);
            w.commit(&[], many.len());
        }
        w.check("s");
        assert!(w.db.memory_manager().used_bytes() <= 3 << 20);
        w.crash();
        w.check("s");
        w.finish();
    }
}

#[test]
fn constrained_memory_and_descriptors_only_slow_output_down_sync() {
    check_constrained_memory_and_descriptors_only_slow_output_down(ViewRefreshMode::Sync);
}

#[test]
fn constrained_memory_and_descriptors_only_slow_output_down_async() {
    check_constrained_memory_and_descriptors_only_slow_output_down(ViewRefreshMode::Async);
}

/// Slots acknowledged before and after the checkpoint, one that never finished its bootstrap, a
/// slot on the base table and one on another view. Two crashes without a checkpoint in between.
/// Nobody's progress concerns anybody else.
#[test]
fn slots_on_either_side_of_the_checkpoint_resume_independently() {
    for mode in MODES {
        let cfg = config();
        let mut w = World::new("either_side", mode, cfg);
        w.db.update_cdc_config(|cdc| {
            cdc.segment_size_bytes = 1024;
            cdc.view_max_retention_bytes = 8 << 20;
        })
        .unwrap();
        w.db.create_materialized_view("other", "SELECT k FROM a WHERE v > 1000000", mode)
            .unwrap();
        for name in ["slow", "fast", "idle"] {
            w.slot(name);
        }
        let (_, snapshot) =
            w.db.create_view_cdc_slot_with_snapshot("elsewhere", "other")
                .unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
        let start = w.db.latest_commit_ts();
        w.db.create_cdc_slot("base", start + 1, crate::CdcSubscription::AllTables)
            .unwrap();
        let (pending, unfinished) =
            w.db.create_view_cdc_slot_with_snapshot("pending", "g")
                .unwrap();
        drop(unfinished);
        let ack_at = |w: &World, name: &str, ts: u64| {
            let mut r = w.db.open_cdc_slot(name).unwrap();
            drain(&mut r, ts);
            let at = r.position();
            r.ack(at).unwrap();
            at
        };
        for i in 0..10 {
            w.there_and_back(i);
        }
        let slow = ack_at(&w, "slow", start + 5);
        for i in 0..10 {
            w.there_and_back(i);
        }
        let head = w.db.latest_commit_ts();
        w.db.wait_for_view_commit_ts("g", head, Some(WAIT)).unwrap();
        let c = w.db.checkpoint_view("g").unwrap();
        assert_eq!(c, head);
        for i in 0..10 {
            w.there_and_back(i);
        }
        let fast = ack_at(&w, "fast", w.db.latest_commit_ts() - 6);
        assert!(slow < c && c < fast);
        for round in 0..2 {
            w.crash();
            assert_eq!(w.db.stats().view_recovery.base_scans, 0);
            assert_eq!(w.db.view_checkpoint_commit_ts("g").unwrap(), Some(c));
            let acked: BTreeMap<_, _> =
                w.db.list_cdc_slots()
                    .into_iter()
                    .map(|s| (s.name, (s.acked_commit_ts, s.bootstrap_pending)))
                    .collect();
            assert_eq!(acked["slow"], (slow, false));
            assert_eq!(acked["fast"], (fast, false));
            assert_eq!(acked["idle"], (start, false));
            assert_eq!(acked["base"], (start, false));
            assert_eq!(acked["pending"], (pending.acked_commit_ts, true));
            assert!(matches!(
                w.db.open_cdc_slot("pending"),
                Err(Error::CdcBootstrapPending(_))
            ));
            for name in ["slow", "fast", "idle"] {
                w.check(name);
            }
            // The other view never changes, but its progress is as good as any.
            let mut r = w.db.open_cdc_slot("elsewhere").unwrap();
            assert!(drain(&mut r, w.db.latest_commit_ts()).is_empty());
            let mut base = w.db.open_cdc_slot("base").unwrap();
            let mut commits = 0;
            while let Some(event) = base.next_event().unwrap() {
                commits += u64::from(matches!(event, CdcReadEvent::Batch(_)));
            }
            assert_eq!(commits, w.db.latest_commit_ts() - start);
            w.there_and_back(round);
        }
        // Only the pending generation and the idle slot are left to hold the output.
        for name in ["slow", "fast", "base", "elsewhere"] {
            let slot = w.db.list_cdc_slots().into_iter().find(|s| s.name == name);
            w.db.drop_cdc_slot(name, slot.unwrap().generation).unwrap();
        }
        assert!(w.db.view_cdc_stats("other").unwrap().is_none());
        assert_eq!(w.stats().min_available_commit_ts, start + 1);
        let idle = ack_at(&w, "idle", w.db.latest_commit_ts());
        assert_eq!(w.stats().min_available_commit_ts, start + 1);
        w.db.drop_cdc_slot("pending", pending.generation).unwrap();
        assert!(w.stats().min_available_commit_ts > c);
        assert!(w.stats().min_available_commit_ts <= idle + 1);
        w.there_and_back(3);
        w.check("idle");
        w.finish();
    }
}

/// The worker of an asynchronous view fails for good. Its output stays readable through the
/// last good commit, and what comes after is an error and not progress.
#[test]
fn a_failed_async_step_is_reported_and_never_certified() {
    let mut w = World::new("failed_step", ViewRefreshMode::Async, config());
    w.slot("s");
    let full = install(&w.view_dir(), |at| match at {
        Step::SegmentSync => Err(injected()),
        _ => Ok(()),
    });
    let good = w.there_and_back(1);
    let insert = |w: &World| {
        let mut txn = w.db.begin_txn();
        txn.insert(w.a, vec![Value::Int64(0), Value::Int64(i64::MAX)])
            .unwrap();
        txn.commit().unwrap()
    };
    // The sum overflows.
    let bad = insert(&w);
    insert(&w);
    // Output from before the failure is still owed. Until it is written, the reader hears of
    // the writer's own trouble and not of the end.
    let mut r = w.db.open_cdc_slot("s").unwrap();
    let view = w.db.get_view("g").unwrap();
    until("no failure", || view.last_error().is_some());
    let failures = w.stats().producer_failures;
    until("no attempt", || w.stats().producer_failures > failures + 1);
    let early = r.next_event();
    assert!(
        matches!(early, Err(Error::CdcRepairRequired { .. })),
        "{early:?}"
    );
    drop((r, view, full));
    for _ in 0..2 {
        assert!(w.db.wait_for_view_commit_ts("g", bad, Some(WAIT)).is_err());
        let mut r = w.db.open_cdc_slot("s").unwrap();
        let got = drain(&mut r, good);
        assert_eq!(got, w.changes[1..], "all but the commit before the slot");
        assert_eq!(r.position(), good);
        let start = Instant::now();
        let failure = r.next_event_blocking(Some(WAIT));
        assert!(failure.is_err(), "{failure:?}");
        assert!(start.elapsed() < WAIT / 2, "a waiting reader is told");
        assert_eq!(r.position(), good);
        assert!(r.ack(bad).is_err());
        assert_eq!(w.stats().durable_commit_ts, good);
        assert!(w.db.checkpoint_view("g").is_err());
        drop(r);
        w.crash();
    }
    // The slot can still be dropped, and then the view.
    let slot = w.db.list_cdc_slots().remove(0);
    w.db.drop_cdc_slot("s", slot.generation).unwrap();
    assert!(w.db.drop_view("g").unwrap());
    w.finish();
}

/// Closing the database in the middle of a delivery ends it like any other blocking read.
#[test]
fn closing_the_database_ends_a_read_in_progress_without_an_error() {
    let mut w = World::new("close_read", ViewRefreshMode::Sync, config());
    w.slot("s");
    w.commit(&[(0, 1)], 0);
    w.db.checkpoint_view("g").unwrap();
    let mut reader = w.db.open_cdc_slot("s").unwrap();
    let start = reader.position();
    let gate = Gate::at(&w.view_dir(), Step::Read);
    let blocked = std::thread::spawn(move || {
        let end = reader.next_event_blocking(None);
        (end, reader)
    });
    gate.reached();
    w.close();
    gate.open();
    let (end, reader) = blocked.join().unwrap();
    assert!(matches!(end, Ok(None)), "{end:?}");
    assert_eq!(reader.position(), start);
    drop((reader, gate));
    w.open().unwrap();
    w.check("s");
    w.finish();
}
