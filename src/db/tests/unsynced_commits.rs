//! Replicated commits do not wait for a WAL sync, also with `sync_on_commit`. Here the power fails
//! at different moments, and nothing that a copy gave away may refer to a commit it lost.

use arrow_array::{cast::AsArray, types::Int64Type};

use super::*;
use crate::ingest::{
    ReplicationSource, SnapshotEvent, SourceEvent, SourceIdentity, SourceSlotState,
};
use crate::wal::manager::WalFrameIter;
use crate::{
    CdcReadEvent, CdcSlotReader, CdcSubscription, DatabaseSource, OnDrop, ReplicationScope,
    StepOutcome, Subscription, SubscriptionOptions,
};

/// A database with `sync_on_commit` whose power can fail.
struct Node {
    dir: PathBuf,
    db: Arc<Database>,
}

impl Node {
    fn new(name: &str) -> Self {
        Self::open(stage3_test_dir(&format!("unsynced_{name}")))
    }

    fn open(dir: PathBuf) -> Self {
        let config = DbConfig {
            page_size: 8192,
            ..DbConfig::default()
        };
        assert!(config.sync_on_commit);
        let db = Arc::new(Database::open(&dir, config).unwrap());
        Self { dir, db }
    }

    /// Open the files as a power loss right now may leave them: without the part of the log that
    /// was not synced, but with everything else that was written.
    fn power_loss(&self) -> Self {
        self.slow_power_loss(Duration::ZERO)
    }

    /// Pauses between any two steps, so that the threads of the database can write in between.
    fn slow_power_loss(&self, pause: Duration) -> Self {
        let dir = self.dir.with_extension("lost");
        let _ = std::fs::remove_dir_all(&dir);
        let mut between = || std::thread::sleep(pause);
        // A checkpoint could remove commits from the log that the copied pages do not have.
        let no_checkpoint = self.db.checkpoint_gate.read().unwrap();
        crash_copy::copy_all_but_log(&self.dir, &dir, &mut between);
        // Only now, because the copied files may refer to commits that were synced meanwhile.
        let durable = self.db.wal.durable_lsn();
        between();
        crash_copy::copy_log(&self.dir, &dir);
        drop(no_checkpoint);
        let log = dir.join("wal.log");
        let mut frames = WalFrameIter::open(&log).unwrap();
        let mut synced = 0;
        while let Some(frame) = frames.next_frame().unwrap() {
            if frame.lsn > durable {
                break;
            }
            synced = frames.valid_len();
        }
        let log = std::fs::OpenOptions::new().write(true).open(log).unwrap();
        log.set_len(synced).unwrap();
        Self::open(dir)
    }

    fn table(&self, name: &str) -> TableId {
        let columns = vec![ColumnDef::new("n", DataType::Int64, false)];
        self.db.create_table(name, columns).unwrap()
    }

    /// Commit each number on its own.
    fn insert(&self, table: &str, numbers: std::ops::Range<i64>) {
        let table = self.db.table_id(table).unwrap();
        for n in numbers {
            let mut txn = self.db.begin_txn();
            txn.insert(table, vec![Value::Int64(n)]).unwrap();
            txn.commit().unwrap();
        }
    }

    /// The numbers in a table, sorted.
    fn numbers(&self, table: &str) -> Vec<i64> {
        let table = self.db.table_id(table).unwrap();
        let txn = self.db.begin_txn();
        let all = RowId(0)..RowId(u64::MAX);
        let mut numbers = Vec::new();
        for batch in txn.scan_arrow(table, all, None, false).unwrap() {
            let column = batch.batch().column(0).as_primitive::<Int64Type>();
            numbers.extend_from_slice(column.values());
        }
        numbers.sort_unstable();
        numbers
    }

    fn source(&self) -> Box<dyn ReplicationSource> {
        Box::new(DatabaseSource::new(Arc::clone(&self.db)))
    }

    fn follow(&self, source: Box<dyn ReplicationSource>) -> Subscription {
        let all = SubscriptionOptions::new(ReplicationScope::AllTables);
        self.db.create_subscription("sub", source, all).unwrap()
    }

    fn position(&self) -> u64 {
        self.db.list_subscriptions().unwrap()[0].position
    }

    fn is_synced(&self) -> bool {
        !self.db.wal.has_unsynced_commits()
    }

    fn close(self) {
        let Self { dir, db } = self;
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Apply commits until `count` of them have rows. Never idle, so that only the time can cause an
/// acknowledgement.
fn apply(subscription: &mut Subscription, count: usize) {
    let mut applied = 0;
    while applied < count {
        match subscription.step(WAIT).unwrap() {
            StepOutcome::Applied { .. } => applied += 1,
            StepOutcome::Progress { .. } | StepOutcome::Skipped { .. } => {}
            other => panic!("{other:?}"),
        }
    }
}

fn drain(subscription: &mut Subscription) {
    while subscription.step(Duration::ZERO).unwrap() != StepOutcome::Idle {}
}

const WAIT: Duration = Duration::from_secs(20);

/// Calls a function before some methods of the source, which fail if it does.
struct Hooked<F>(Box<dyn ReplicationSource>, F);

impl<F: FnMut(&str) -> Result<()> + Send> ReplicationSource for Hooked<F> {
    fn identity(&mut self) -> Result<SourceIdentity> {
        self.0.identity()
    }
    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>> {
        self.0.slot_state(slot)
    }
    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()> {
        self.0.snapshot(slot, scope, sink)
    }
    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()> {
        (self.1)("complete")?;
        self.0.complete_snapshot(slot, generation)
    }
    fn resume(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.0.resume(slot, generation)
    }
    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        (self.1)("next")?;
        self.0.next(timeout)
    }
    fn ack(&mut self, through_commit_ts: u64) -> Result<()> {
        (self.1)("ack")?;
        self.0.ack(through_commit_ts)
    }
    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()> {
        (self.1)("drop")?;
        self.0.drop_slot(slot, generation)
    }
}

#[test]
fn lost_replicated_commits_are_sent_again_and_local_ones_are_never_lost() {
    let (source, copy) = (Node::new("again_source"), Node::new("again_copy"));
    source.table("t");
    copy.table("own");
    let mut subscription = copy.follow(source.source());
    source.insert("t", 0..200);

    let syncs = copy.db.wal_stats().sync_epochs;
    apply(&mut subscription, 100);
    let synced = copy.db.wal_stats().sync_epochs - syncs;
    assert!(synced < 50, "{synced} syncs for 100 commits");
    let lost = copy.power_loss();
    assert!(lost.numbers("t").len() <= 100);
    lost.close();

    // A local commit syncs what it may have read.
    let applied = copy.numbers("t");
    copy.insert("own", 7..8);
    assert!(copy.is_synced());
    let lost = copy.power_loss();
    assert_eq!(lost.numbers("own"), [7]);
    assert_eq!(lost.numbers("t"), applied);
    lost.close();

    // Whatever was lost, rows and position fit together, and the source accepts them.
    apply(&mut subscription, 50);
    let lost = copy.power_loss();
    let kept = lost.numbers("t").len();
    assert!((100..=150).contains(&kept), "{kept}");
    assert!(kept < 150 || copy.is_synced());
    drop(subscription);
    let mut again = lost.db.attach_subscription("sub", source.source()).unwrap();
    drain(&mut again);
    assert_eq!(lost.numbers("t"), source.numbers("t"));
    // An acknowledgement is only sent for what is durable.
    assert!(lost.is_synced());
    drop(again);
    for node in [lost, copy, source] {
        node.close();
    }
}

#[test]
fn a_chain_survives_a_power_loss_of_the_middle_database_at_every_commit() {
    let [first, middle, last] = ["first", "middle", "last"].map(|n| Node::new(&format!("ch_{n}")));
    first.table("t");
    let mut near = middle.follow(first.source());
    let mut far = last.follow(middle.source());
    let mut losses = 0;
    for round in 0..12 {
        first.insert("t", round * 3..round * 3 + 3);
        apply(&mut near, 3);
        // The last database is sometimes behind, sometimes not.
        if round % 3 != 0 {
            apply(&mut far, if round % 3 == 1 { 1 } else { 2 });
        }
        losses += usize::from(!middle.is_synced());
        let lost = middle.power_loss();
        assert!(
            lost.db.latest_commit_ts() >= last.position(),
            "round {round}: the last database has commits that the middle one lost"
        );
        // Everything continues from there.
        let end = last.power_loss();
        let mut near = lost.db.attach_subscription("sub", first.source()).unwrap();
        drain(&mut near);
        let mut far = end.db.attach_subscription("sub", lost.source()).unwrap();
        drain(&mut far);
        assert_eq!(lost.numbers("t"), first.numbers("t"));
        assert_eq!(end.numbers("t"), first.numbers("t"));
        drop((near, far));
        end.close();
        lost.close();
    }
    assert!(losses > 0, "nothing was ever at risk");
    drop((near, far));
    for node in [last, middle, first] {
        node.close();
    }
}

/// The sum over all events up to the last delivered boundary.
fn read(reader: &mut CdcSlotReader, sum: &mut i64) {
    while let Some(event) = reader.next_event().unwrap() {
        let CdcReadEvent::Batch(batch) = event else {
            continue;
        };
        for entry in batch.entries {
            let crate::CdcEntry::ViewZSetDelta { delta, .. } = entry else {
                panic!("not a view");
            };
            let stop = AtomicBool::new(false);
            let mut scan = delta.scan_all(&stop).unwrap();
            while let Some(rows) = scan.next_payload_batch().unwrap() {
                let values = rows.batch.column(0).as_primitive::<Int64Type>();
                let weights = rows.weights_slice().unwrap();
                *sum += values
                    .values()
                    .iter()
                    .zip(weights)
                    .map(|(v, w)| v * w)
                    .sum::<i64>();
            }
        }
    }
}

#[test]
fn the_output_of_a_view_on_a_copy_never_outlives_the_commits_it_belongs_to() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let source = Node::new(&format!("view_source_{mode:?}"));
        let copy = Node::new(&format!("view_copy_{mode:?}"));
        source.table("t");
        let mut subscription = copy.follow(source.source());
        let sql = "SELECT n FROM t WHERE n >= 0";
        copy.db.create_materialized_view("v", sql, mode).unwrap();
        let (slot, snapshot) = copy
            .db
            .create_view_cdc_slot_with_snapshot("out", "v")
            .unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
        for round in 0..6 {
            source.insert("t", round * 5..round * 5 + 5);
            apply(&mut subscription, 5);
            let mut sum = 0;
            let mut reader = copy.db.open_cdc_slot("out").unwrap();
            if round % 2 == 1 {
                // Until the writer has stored everything.
                let head = copy.db.latest_commit_ts();
                let end = Instant::now() + WAIT;
                while reader.position() < head && Instant::now() < end {
                    read(&mut reader, &mut sum);
                    std::thread::sleep(Duration::from_millis(1));
                }
                let n = round * 5 + 5;
                assert_eq!(sum, n * (n - 1) / 2);
            }
            // Opening fails if there is output beyond the last commit.
            let lost = copy.power_loss();
            assert!(lost.db.latest_commit_ts() >= reader.position());
            let mut again = lost.db.attach_subscription("sub", source.source()).unwrap();
            drain(&mut again);
            assert_eq!(lost.numbers("t"), source.numbers("t"));
            drop(again);
            lost.close();
        }
        copy.db.drop_cdc_slot("out", slot.generation).unwrap();
        drop(subscription);
        copy.close();
        source.close();
    }
}

/// The same while commits are applied and their output is published during the whole copy.
#[test]
fn output_published_during_a_power_loss_fits_the_commits_that_are_left() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let source = Node::new(&format!("busy_source_{mode:?}"));
        let copy = Node::new(&format!("busy_copy_{mode:?}"));
        source.table("t");
        let mut subscription = copy.follow(source.source());
        let sql = "SELECT n FROM t WHERE n >= 0";
        copy.db.create_materialized_view("v", sql, mode).unwrap();
        let (_, snapshot) = copy
            .db
            .create_view_cdc_slot_with_snapshot("out", "v")
            .unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
        std::thread::scope(|s| {
            let losses = s.spawn(|| {
                for _ in 0..2 {
                    // Opening fails if the files do not fit together.
                    let lost = copy.slow_power_loss(Duration::from_millis(30));
                    let n = lost.numbers("t").len() as i64;
                    assert_eq!(lost.numbers("t"), (0..n).collect::<Vec<_>>());
                    let mut reader = lost.db.open_cdc_slot("out").unwrap();
                    let (mut sum, end) = (0, Instant::now() + WAIT);
                    while reader.position() < lost.db.latest_commit_ts() && Instant::now() < end {
                        read(&mut reader, &mut sum);
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    assert_eq!(sum, n * (n - 1) / 2);
                    drop(reader);
                    lost.close();
                }
            });
            let mut next = 0;
            while !losses.is_finished() {
                source.insert("t", next..next + 1);
                apply(&mut subscription, 1);
                next += 1;
            }
        });
        drop(subscription);
        copy.close();
        source.close();
    }
}

#[test]
fn a_new_slot_on_a_copy_starts_at_a_durable_commit() {
    let (source, copy) = (Node::new("slot_source"), Node::new("slot_copy"));
    source.table("t");
    let mut subscription = copy.follow(source.source());
    let table = copy.db.table_id("t").unwrap();
    source.insert("t", 0..10);

    apply(&mut subscription, 5);
    let scope = || CdcSubscription::tables([table]);
    let (_, snapshot) = copy.db.create_cdc_slot_with_snapshot("a", scope()).unwrap();
    assert!(copy.is_synced());
    drop(snapshot);
    apply(&mut subscription, 5);
    let next = copy.db.latest_commit_ts() + 1;
    copy.db.create_cdc_slot("b", next, scope()).unwrap();
    assert!(copy.is_synced());
    let lost = copy.power_loss();
    assert_eq!(lost.numbers("t"), source.numbers("t"));
    drop(subscription);
    for node in [lost, copy, source] {
        node.close();
    }
}

#[test]
fn a_promoted_copy_keeps_everything_once_the_slot_on_the_source_is_gone() {
    let (source, copy) = (Node::new("keep_source"), Node::new("keep_copy"));
    source.table("t");
    drop(copy.follow(source.source()));
    source.insert("t", 0..20);
    let synced = Arc::new(Mutex::new(None));
    let (db, seen) = (Arc::downgrade(&copy.db), Arc::clone(&synced));
    let hooked = Hooked(source.source(), move |call: &str| {
        if call == "drop" {
            let wal = &db.upgrade().unwrap().wal;
            *seen.lock().unwrap() = Some(!wal.has_unsynced_commits());
        }
        Ok(())
    });
    let mut subscription = copy
        .db
        .attach_subscription("sub", Box::new(hooked))
        .unwrap();
    apply(&mut subscription, 20);
    let left = copy.db.drop_subscription("sub", OnDrop::Keep).unwrap();
    assert!(left.is_none());
    assert_eq!(*synced.lock().unwrap(), Some(true));
    let lost = copy.power_loss();
    assert_eq!(lost.numbers("t"), source.numbers("t"));
    drop(subscription);
    for node in [lost, copy, source] {
        node.close();
    }
}

#[test]
fn applied_commits_are_synced_when_the_source_fails_or_is_detached() {
    let (source, copy) = (Node::new("fail_source"), Node::new("fail_copy"));
    source.table("t");
    drop(copy.follow(source.source()));
    source.insert("t", 0..30);
    let fail = Arc::new(AtomicBool::new(false));
    let failing = Arc::clone(&fail);
    let hooked = Hooked(source.source(), move |call: &str| {
        if call == "next" && failing.load(AtomicOrdering::SeqCst) {
            return Err(Error::Io(std::io::Error::other("no connection")));
        }
        Ok(())
    });
    let mut subscription = copy
        .db
        .attach_subscription("sub", Box::new(hooked))
        .unwrap();
    apply(&mut subscription, 10);
    fail.store(true, AtomicOrdering::SeqCst);
    let outcome = subscription.step(Duration::ZERO).unwrap();
    assert_eq!(outcome, StepOutcome::Retrying);
    assert!(copy.is_synced());
    fail.store(false, AtomicOrdering::SeqCst);
    apply(&mut subscription, 10);
    drop(subscription);
    assert!(copy.is_synced());
    copy.close();
    source.close();
}

#[test]
fn a_slot_of_an_ordinary_database_causes_no_sync() {
    let node = Node::new("ordinary");
    let table = node.table("t");
    let scope = CdcSubscription::tables([table]);
    node.db.create_cdc_slot("a", 1, scope).unwrap();
    node.insert("t", 0..5);
    // Something in the log that nobody waits for.
    let mut open = node.db.begin_txn();
    open.insert(table, vec![Value::Int64(9)]).unwrap();
    assert!(node.db.wal.current_lsn() > node.db.wal.durable_lsn());
    let before = node.db.wal_stats();
    let mut reader = node.db.open_cdc_slot("a").unwrap();
    let mut events = 0;
    while reader.next_event().unwrap().is_some() {
        events += 1;
    }
    assert!(events >= 5);
    assert_eq!(node.db.wal_stats(), before);
    drop(open);
    drop(reader);
    node.close();
}
