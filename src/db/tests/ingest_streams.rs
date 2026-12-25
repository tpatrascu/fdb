//! Ingest streams under injected failures, and the table that stores their positions.

use std::sync::atomic::Ordering;

use super::crash_copy::crash_copy;
use super::*;
use crate::btree::collect_leaves_in_range;
use crate::exec::batch::rows_to_record_batch;
use crate::{CdcSubscription, IngestDelta, IngestPosition, IngestStream, PushOutcome, SqlSession};

const T: TableId = TableId(1);

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
}

fn open(dir: &Path) -> Arc<Database> {
    let config = DbConfig {
        page_size: 8192,
        ..DbConfig::default()
    };
    Arc::new(Database::open(dir, config).unwrap())
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = stage3_test_dir(&format!("ingest_stream_{name}"));
        let db = open(&dir);
        let id = db
            .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
            .unwrap();
        assert_eq!(id, T);
        Self { dir, db }
    }

    /// The database as it would look after a crash right now.
    fn crash(&self, name: &str) -> Fixture {
        let dir = self.dir.with_extension(name);
        let _ = std::fs::remove_dir_all(&dir);
        crash_copy(&self.dir, &dir);
        let db = open(&dir);
        Fixture { dir, db }
    }

    fn stream(&self, name: &str) -> IngestStream {
        self.db.open_ingest_stream(name).unwrap()
    }

    /// Pages in the table of positions.
    fn pages(&self) -> usize {
        let handle = self.db.any_table_handle(TableId::POSITIONS).unwrap();
        collect_table_pages(&self.db.bp, &handle).unwrap().len()
    }

    fn vacuum(&self) {
        self.db.vacuum_system_table(TableId::POSITIONS).unwrap();
    }

    fn close(self) {
        drop(self.db);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Insert `n` into `t`.
fn insert(db: &Database, n: i64) -> [IngestDelta; 1] {
    let schema = db.table_schema(T).unwrap().to_arrow_schema(None, false);
    let rows = rows_to_record_batch(&schema, &[vec![Value::Int64(n)]]).unwrap();
    [IngestDelta {
        target: db.ingest_target("t").unwrap(),
        rows: ExecBatch::new(rows),
    }]
}

/// The sorted contents of `t`.
fn rows(db: &Database) -> Vec<i64> {
    let txn = db.begin_txn();
    let mut rows = Vec::new();
    for batch in txn.scan_all_arrow(T, None).unwrap() {
        let column = batch.batch().column(0);
        let column = column.as_any().downcast_ref::<arrow_array::Int64Array>();
        rows.extend_from_slice(column.unwrap().values());
    }
    rows.sort_unstable();
    rows
}

fn last_seq(stream: &IngestStream) -> u64 {
    stream.position().unwrap().last_seq
}

fn applied(outcome: Result<PushOutcome>) -> bool {
    matches!(outcome.unwrap(), PushOutcome::Applied { .. })
}

#[test]
fn a_batch_is_applied_once_across_a_crash_at_every_commit_hook() {
    // The number says whether the commit is durable when the hook runs.
    for (hook, durable) in [
        ("prepare", false),
        ("publish", true),
        ("cdc", true),
        ("views", true),
    ] {
        let fx = Fixture::new(&format!("crash_{hook}"));
        fx.db
            .create_materialized_view("v", "SELECT SUM(n) AS s FROM t", ViewRefreshMode::Sync)
            .unwrap();
        let mut stream = fx.stream("s");
        assert!(applied(stream.push(1, &insert(&fx.db, 1))));

        let copy = fx.dir.with_extension("copy");
        let _ = std::fs::remove_dir_all(&copy);
        let crash = {
            let (from, to) = (fx.dir.clone(), copy.clone());
            move || crash_copy(&from, &to)
        };
        match hook {
            "prepare" => {
                *fx.db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(crash));
            }
            "publish" => {
                *fx.db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_| crash()));
            }
            "cdc" => {
                *fx.db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(move |_| {
                    crash();
                    Ok(true)
                }));
            }
            _ => *fx.db.test_apply_views_hook.lock().unwrap() = Some(Box::new(crash)),
        }
        assert!(applied(stream.push(2, &insert(&fx.db, 2))));
        assert!(copy.exists(), "{hook} did not run");

        let copy = Fixture {
            db: open(&copy),
            dir: copy,
        };
        let mut stream = copy.stream("s");
        assert_eq!(last_seq(&stream), 1 + u64::from(durable), "{hook}");
        assert_eq!(rows(&copy.db).len(), 1 + usize::from(durable), "{hook}");
        // The application does not know the outcome and sends the batch again.
        assert_eq!(applied(stream.push(2, &insert(&copy.db, 2))), !durable);
        assert_eq!(rows(&copy.db), [1, 2], "{hook}");
        assert!(applied(stream.push(3, &insert(&copy.db, 3))));
        drop(stream);
        copy.close();
        fx.close();
    }
}

#[test]
fn a_crash_after_open_or_drop_keeps_the_epoch_and_the_position() {
    let fx = Fixture::new("crash_open");
    let mut first = fx.stream("s");
    first.push(1, &insert(&fx.db, 1)).unwrap();
    let _second = fx.stream("s");
    let opened = fx.crash("opened");
    let [info] = &opened.db.list_ingest_streams().unwrap()[..] else {
        panic!("expected one stream")
    };
    assert_eq!(
        (info.epoch, info.position.last_seq),
        (2, 1),
        "epoch and number survive"
    );
    opened.close();

    assert!(fx.db.drop_ingest_stream("s").unwrap());
    let dropped = fx.crash("dropped");
    assert!(dropped.db.list_ingest_streams().unwrap().is_empty());
    assert_eq!(last_seq(&dropped.stream("s")), 0);
    dropped.close();
    fx.close();
}

#[test]
fn a_failed_commit_leaves_the_number_free() {
    let fx = Fixture::new("failed_commit");
    let mut stream = fx.stream("s");
    *fx.db.wal.test_sync_hook.lock().unwrap() =
        Some(Box::new(|| Err(std::io::Error::other("sync failed"))));
    let failed = stream.push(1, &insert(&fx.db, 1));
    assert!(matches!(failed, Err(Error::Io(_))), "{failed:?}");
    assert_eq!(last_seq(&stream), 0);
    assert!(rows(&fx.db).is_empty());
    assert!(applied(stream.push(1, &insert(&fx.db, 1))));
    assert_eq!(rows(&fx.db), [1]);
    drop(stream);
    fx.close();
}

#[test]
fn a_stream_with_an_unknown_outcome_is_unusable_until_the_database_is_reopened() {
    let fx = Fixture::new("unknown");
    let mut stream = fx.stream("s");
    let mut other = fx.stream("other");
    stream.push(1, &insert(&fx.db, 1)).unwrap();
    let wal = Arc::clone(&fx.db.wal);
    *fx.db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
        *wal.test_sync_hook.lock().unwrap() =
            Some(Box::new(|| Err(std::io::Error::other("abort sync failed"))));
        Err(std::io::Error::other("commit sync failed"))
    }));
    let unknown = stream.push(2, &insert(&fx.db, 2));
    assert!(
        matches!(unknown, Err(Error::CommitOutcomeUnknown { .. })),
        "{unknown:?}"
    );

    let unusable = |err: Error| assert!(matches!(err, Error::RecoveryRequired(_)), "{err:?}");
    unusable(stream.push(2, &insert(&fx.db, 2)).unwrap_err());
    unusable(stream.position().unwrap_err());
    unusable(fx.db.open_ingest_stream("s").err().unwrap());
    unusable(fx.db.drop_ingest_stream("s").unwrap_err());
    unusable(fx.db.list_ingest_streams().unwrap_err());
    assert_eq!(last_seq(&other), 0);
    let _ = other.push(1, &insert(&fx.db, 10));

    drop((stream, other));
    let Fixture { dir, db } = fx;
    drop(db);
    let db = open(&dir);
    let fx = Fixture { dir, db };
    let mut stream = fx.stream("s");
    // Whatever happened, the position and the rows agree.
    let applied_before = last_seq(&stream) == 2;
    assert_eq!(rows(&fx.db).contains(&2), applied_before);
    assert_eq!(applied(stream.push(2, &insert(&fx.db, 2))), !applied_before);
    assert_eq!(rows(&fx.db).iter().filter(|&&n| n == 2).count(), 1);
    drop(stream);
    fx.close();
}

#[test]
fn a_batch_with_a_failed_cdc_append_uses_its_number() {
    let fx = Fixture::new("degraded");
    fx.db
        .create_cdc_slot("all", 1, CdcSubscription::AllTables)
        .unwrap();
    let mut stream = fx.stream("s");
    *fx.db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_| {
        Err(Error::Io(std::io::Error::other("append failed")))
    }));
    let Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) = stream.push(1, &insert(&fx.db, 1))
    else {
        panic!("expected a degraded commit")
    };
    let position = IngestPosition {
        last_seq: 1,
        as_of_commit_ts: commit_ts,
    };
    assert_eq!(stream.position().unwrap(), position);
    assert_eq!(
        stream.push(1, &insert(&fx.db, 1)).unwrap(),
        PushOutcome::AlreadyApplied {
            as_of_commit_ts: commit_ts
        }
    );
    assert_eq!(rows(&fx.db), [1]);
    drop(stream);
    fx.close();
}

#[test]
fn a_panic_during_the_commit_does_not_leave_a_wrong_position() {
    let fx = Fixture::new("panic");
    fx.db
        .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Sync)
        .unwrap();
    let mut stream = fx.stream("s");
    *fx.db.test_apply_views_hook.lock().unwrap() = Some(Box::new(|| panic!("injected")));
    let batch = insert(&fx.db, 1);
    assert!(catch_unwind(AssertUnwindSafe(|| stream.push(1, &batch))).is_err());
    assert!(matches!(
        stream.push(1, &batch),
        Err(Error::RecoveryRequired(_))
    ));
    drop(stream);
    let reopened = fx.crash("panicked");
    assert_eq!(last_seq(&reopened.stream("s")), 1);
    assert_eq!(rows(&reopened.db), [1]);
    reopened.close();
    fx.close();
}

/// Push empty batches, which only change the position.
fn push_empty(stream: &mut IngestStream, count: u64) {
    let start = last_seq(stream);
    for seq in start + 1..=start + count {
        assert!(applied(stream.push(seq, &[])));
    }
}

/// Push `count` empty batches and open a query after each. Every query keeps the versions that it
/// sees, so the table of positions grows.
fn push_and_query<'a>(
    fx: &'a Fixture,
    stream: &mut IngestStream,
    count: u64,
) -> Vec<Transaction<'a>> {
    (0..count)
        .map(|_| {
            push_empty(stream, 1);
            fx.db.begin_txn()
        })
        .collect()
}

fn no_sync(name: &str) -> Fixture {
    let fx = Fixture::new(name);
    let dir = fx.dir.clone();
    drop(fx.db);
    let config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    Fixture { dir, db }
}

#[test]
fn the_table_of_positions_shrinks_after_many_long_running_queries() {
    let fx = no_sync("shrink");
    let mut idle: Vec<_> = (0..20).map(|n| fx.stream(&format!("idle-{n}"))).collect();
    for (n, stream) in idle.iter_mut().enumerate() {
        push_empty(stream, n as u64);
    }
    let mut busy = fx.stream("busy");
    push_empty(&mut busy, 500);
    assert_eq!(fx.pages(), 1, "full leaves reuse the space of old versions");
    let query = fx.db.begin_txn();
    push_empty(&mut busy, 500);
    assert_eq!(
        fx.pages(),
        1,
        "one query needs one version of each position"
    );
    drop(query);

    let mut allocated = 0;
    for round in 1..=3 {
        let queries = push_and_query(&fx, &mut busy, 1500);
        assert!(fx.pages() > 10);
        // Versions that the queries can see stay.
        fx.vacuum();
        assert!(fx.pages() > 10);
        drop(queries);
        fx.vacuum();
        assert_eq!(fx.pages(), 1);

        // The freed pages are used again.
        let pages = fx.db.stats().total_pages_allocated;
        assert!(round == 1 || pages <= allocated, "{pages} > {allocated}");
        allocated = pages;
    }
    push_empty(&mut busy, 10);

    fx.db.wal.flush_sync().unwrap();
    let check = |fx: &Fixture| {
        let streams = fx.db.list_ingest_streams().unwrap();
        assert_eq!(streams.len(), 21);
        for stream in streams {
            let expected = match stream.name.strip_prefix("idle-") {
                Some(n) => n.parse().unwrap(),
                None => 1000 + 3 * 1500 + 10,
            };
            assert_eq!(stream.position.last_seq, expected, "{}", stream.name);
        }
        push_empty(&mut fx.stream("busy"), 5);
        push_empty(&mut fx.stream("idle-3"), 5);
    };
    check(&fx);
    let replayed = fx.crash("replayed");
    let busy_now = replayed.db.list_ingest_streams().unwrap()[0].clone();
    assert_eq!(busy_now.name, "busy");
    assert!(busy_now.position.last_seq >= 1000 + 3 * 1500 + 10);
    replayed.close();
    drop((idle, busy));
    fx.close();
}

/// Recovery must not read the pages that a collapsed tree gave up: a crash can tear them while
/// they are written to the free list.
#[test]
fn recovery_ignores_torn_pages_of_a_collapsed_tree() {
    let fx = no_sync("torn");
    let mut stream = fx.stream("s");
    drop(push_and_query(&fx, &mut stream, 600));
    // After this, the last leaf only gets new rows, so the next vacuum does not log an image of
    // it, only the retirement.
    let handle = fx.db.any_table_handle(TableId::POSITIONS).unwrap();
    vacuum_table_with_sweeper(&fx.db.bp, &fx.db.txn_mgr, &handle, None).unwrap();
    fx.db.checkpoint().unwrap();
    for name in ["x", "y", "z"] {
        fx.stream(name);
    }
    let mut retired = collect_table_pages(&fx.db.bp, &handle).unwrap();
    retired.retain(|&page| page != handle.root_page());
    assert!(retired.len() > 1);
    fx.vacuum();
    assert_eq!(fx.pages(), 1);
    push_empty(&mut stream, 1);
    fx.db.wal.flush_sync().unwrap();

    let dir = fx.dir.with_extension("torn");
    let _ = std::fs::remove_dir_all(&dir);
    crash_copy(&fx.dir, &dir);
    let data = dir.join("data.pax");
    let mut bytes = std::fs::read(&data).unwrap();
    for page in &retired {
        let start = page.0 as usize * 8192;
        bytes[start + 4096..start + 8192].fill(0xa5);
    }
    std::fs::write(&data, bytes).unwrap();
    let torn = Fixture {
        db: open(&dir),
        dir,
    };
    let mut again = torn.stream("s");
    assert_eq!(last_seq(&again), 601);
    assert_eq!(torn.db.list_ingest_streams().unwrap().len(), 4);
    push_empty(&mut again, 300);
    drop(again);
    torn.close();
    drop(stream);
    fx.close();
}

#[test]
fn many_streams_stay_correct_when_their_rows_need_more_than_one_page() {
    let fx = no_sync("many");
    let mut streams: Vec<_> = (0..400).map(|n| fx.stream(&format!("{n:0>200}"))).collect();
    let query = fx.db.begin_txn();
    for (n, stream) in streams.iter_mut().enumerate() {
        push_empty(stream, n as u64 % 4);
    }
    drop(query);
    fx.vacuum();
    assert!(fx.pages() > 1);
    drop(streams);
    let Fixture { dir, db } = fx;
    drop(db);
    let fx = Fixture {
        db: open(&dir),
        dir,
    };
    for (n, stream) in fx.db.list_ingest_streams().unwrap().iter().enumerate() {
        assert_eq!(stream.name, format!("{n:0>200}"));
        assert_eq!(stream.position.last_seq, n as u64 % 4);
    }
    fx.close();
}

#[test]
fn vacuum_runs_next_to_pushes_and_long_queries() {
    let fx = no_sync("vacuum_race");
    let done = AtomicBool::new(false);
    let collapsed = AtomicU64::new(0);
    std::thread::scope(|scope| {
        let (fx, done, collapsed) = (&fx, &done, &collapsed);
        scope.spawn(move || {
            while !done.load(Ordering::Acquire) {
                let mut queries = vec![fx.db.begin_txn()];
                let enough = queries[0].read_ts() + 1000;
                while fx.db.latest_commit_ts() < enough && !done.load(Ordering::Acquire) {
                    match fx.db.latest_commit_ts() > queries.last().unwrap().read_ts() {
                        true => queries.push(fx.db.begin_txn()),
                        false => std::thread::sleep(Duration::from_micros(20)),
                    }
                }
                drop(queries);
                let before = fx.pages();
                fx.vacuum();
                if before > 1 && fx.pages() < before {
                    collapsed.fetch_add(1, Ordering::Relaxed);
                }
                fx.db.list_ingest_streams().unwrap();
            }
        });
        let pushers: Vec<_> = (0..3)
            .map(|n| {
                scope.spawn(move || {
                    let mut stream = fx.stream(&format!("s{n}"));
                    push_empty(&mut stream, 5000);
                })
            })
            .collect();
        let results: Vec<_> = pushers.into_iter().map(|h| h.join()).collect();
        done.store(true, Ordering::Release);
        for result in results {
            result.unwrap();
        }
    });
    assert!(collapsed.into_inner() > 0, "the table never shrank");
    let check = |fx: &Fixture| {
        let streams = fx.db.list_ingest_streams().unwrap();
        let positions: Vec<_> = streams.iter().map(|s| s.position.last_seq).collect();
        assert_eq!(positions, [5000; 3]);
    };
    check(&fx);
    fx.db.wal.flush_sync().unwrap();
    let recovered = fx.crash("recovered");
    check(&recovered);
    recovered.close();
    fx.close();
}

/// Otherwise two streams could share a `RowId` after a reopen.
#[test]
fn row_ids_are_not_reused_after_the_last_leaf_was_emptied() {
    let fx = no_sync("row_ids");
    let mut txn = fx.db.begin_txn();
    let ids: Vec<_> = (0..2000)
        .map(|n| txn.insert(T, vec![Value::Int64(n)]).unwrap())
        .collect();
    txn.commit().unwrap();
    let handle = fx.db.get_table_handle(T).unwrap();
    let leaves = collect_leaves_in_range(&fx.db.bp, &handle, RowId(0)..RowId(u64::MAX)).unwrap();
    assert!(leaves.len() > 3);
    let last = {
        let guard = fx.db.bp.fetch_read(*leaves.last().unwrap()).unwrap();
        PaxLeafRef::new(&guard).unwrap().min_key()
    };
    let mut txn = fx.db.begin_txn();
    for &id in ids.iter().filter(|&&id| id >= last) {
        assert!(txn.delete(T, id).unwrap());
    }
    txn.commit().unwrap();
    fx.db.vacuum(T).unwrap();
    // A checkpoint would store the next ID. The log only has the empty leaf.
    fx.db.wal.flush_sync().unwrap();
    drop(handle);

    let Fixture { dir, db } = fx;
    drop(db);
    let fx = Fixture {
        db: open(&dir),
        dir,
    };
    let mut txn = fx.db.begin_txn();
    let id = txn.insert(T, vec![Value::Int64(-1)]).unwrap();
    assert!(id >= last, "{id:?} is below {last:?}");
    drop(txn);
    fx.close();
}

#[test]
fn public_methods_do_not_find_the_table_of_positions() {
    let fx = Fixture::new("hidden");
    let _stream = fx.stream("s");
    let id = TableId::POSITIONS;
    let db = &fx.db;
    let hidden = |err: Error| assert!(matches!(err, Error::TableIdNotFound(t) if t == id), "{err}");

    let mut txn = db.begin_owned_txn();
    let row = vec![Value::VarChar("x".into()), Value::Int64(1), Value::Int64(1)];
    hidden(txn.insert(id, row).unwrap_err());
    hidden(txn.get(id, RowId(1)).unwrap_err());
    hidden(
        txn.update(id, RowId(1), &[(2, Value::Int64(9))])
            .unwrap_err(),
    );
    hidden(txn.delete(id, RowId(1)).unwrap_err());
    hidden(txn.scan_all_arrow(id, None).unwrap_err());
    let all = RowId(0)..RowId(u64::MAX);
    hidden(txn.pax_cursor(id, all.clone(), None, true).err().unwrap());
    drop(txn);

    hidden(db.table_schema(id).unwrap_err());
    hidden(db.table_schema_version(id).unwrap_err());
    hidden(db.list_indexes(id).unwrap_err());
    hidden(db.vacuum(id).unwrap_err());
    hidden(db.sweep_hints(id).unwrap_err());
    hidden(db.split_table_morsels(id, all, 1).unwrap_err());
    hidden(db.create_index("i", id, vec![0], true).unwrap_err());
    hidden(db.rename_table(id, "x".into()).unwrap_err());
    let column = ColumnDef::new("x", DataType::Int64, true);
    hidden(db.alter_table_add_column(id, column).unwrap_err());
    hidden(
        db.update_cdc_config(|config| config.capture = crate::CdcCaptureMode::Tables(vec![id]))
            .unwrap_err(),
    );
    hidden(db.set_table_cdc_retention(id, None).unwrap_err());
    let slot = CdcSubscription::Tables(vec![crate::CdcTableSubscription {
        table_id: id,
        predicate: None,
    }]);
    hidden(db.create_cdc_slot("slot", 1, slot).unwrap_err());

    assert_eq!(db.stats().table_count, 1);
    assert_eq!(db.list_tables(), ["t"]);
    assert_eq!(db.list_table_ids_and_names(), [(T, "t".to_string())]);
    // The name is free as well.
    let mut sql = SqlSession::new(Arc::clone(db));
    sql.execute("SELECT * FROM fdb_positions").unwrap_err();
    fx.close();
}

/// Run in a release build:
/// `cargo test --release --lib -- --ignored --nocapture push_time`
#[test]
#[ignore = "measurement"]
fn push_time_does_not_grow_with_the_number_of_pushes() {
    const PARTS: usize = 5;
    for old_snapshot in [false, true] {
        let fx = no_sync(&format!("time_{old_snapshot}"));
        let mut stream = fx.stream("s");
        push_empty(&mut stream, 1000);
        let query = old_snapshot.then(|| fx.db.begin_txn());
        let mut times = Vec::new();
        for _ in 0..PARTS {
            let start = Instant::now();
            for _ in 0..100_000 / PARTS {
                let seq = last_seq(&stream) + 1;
                stream.push(seq, &insert(&fx.db, seq as i64)).unwrap();
            }
            times.push(start.elapsed().as_secs_f64() * 1e6 / (100_000 / PARTS) as f64);
        }
        let pages = fx.pages();
        drop(query);
        fx.vacuum();
        println!(
            "old snapshot {old_snapshot}: µs per push {times:.1?}, {pages} pages, then {}",
            fx.pages()
        );
        assert_eq!(fx.pages(), 1);
        assert!(times[PARTS - 1] < times[0] * 2.0, "{times:?}");
        drop(stream);
        fx.close();
    }
}
