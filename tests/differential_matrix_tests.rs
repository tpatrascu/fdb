//! Every committed mutation is observed independently through both OLAP
//! plans, both incremental plans, a view without a database that gets the same
//! changes, and the two snapshot-plus-tail readers.
mod support;

use fdb::sql::types::append_record_batch_rows;
use fdb::{
    CdcEntry, CdcReader, Database, DbConfig, Error, ExecutionConfig, SpineSnapshot, SqlResult,
    SqlSession, Value, ViewRefreshMode,
};
use fdb_query::local::LocalLimits;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use support::TestDb;
use support::local_views::{Bag, Commits, Follower, Query, Random, SCHEMA, add, kinds};

fn rows(result: SqlResult) -> Bag {
    let SqlResult::Query { rows, .. } = result else {
        panic!("expected rows")
    };
    let mut bag = Bag::new();
    for row in rows {
        add(&mut bag, &row, 1);
    }
    bag
}

// Do not use the DBSP consolidation or materialization code as an oracle.
fn apply(snapshot: &SpineSnapshot, bag: &mut Bag) {
    let cancel = AtomicBool::new(false);
    let mut cursor = snapshot.scan_all(&cancel).unwrap();
    while let Some((batch, _)) = cursor.next_batch().unwrap() {
        let mut rows = Vec::new();
        append_record_batch_rows(&batch.batch, &mut rows).unwrap();
        let weights = batch.weights.unwrap();
        assert_eq!(rows.len(), weights.len());
        for (row, &w) in rows.iter().zip(weights.values()) {
            add(bag, row, w);
        }
    }
}

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
struct Tail {
    name: String,
    reader: CdcReader,
    state: Bag,
    through: u64,
}
struct Case {
    sql: String,
    tails: Vec<Tail>,
    local: Follower,
    spilled: bool,
}
struct Matrix {
    ram: SqlSession,
    spill: SqlSession,
    dbs: [Arc<Database>; 2],
    cases: Vec<Case>,
    commits: Commits,
    changes: usize,
    temp: Temp,
}
impl Matrix {
    fn config(spill: bool) -> DbConfig {
        DbConfig {
            // The views of the RAM database are reopened, so its commits have to be durable.
            sync_on_commit: !spill,
            exec: ExecutionConfig {
                worker_threads: 1,
                memory_limit_bytes: if spill { 256 * 1024 } else { 128 * 1024 * 1024 },
                target_batch_size: if spill { 64 } else { 509 },
                target_batch_bytes: if spill { 16 * 1024 } else { 512 * 1024 },
                spill_trigger_ratio: if spill { 0.4 } else { 0.8 },
                spine_mem_budget_bytes: 64 * 1024,
                view_checkpoint_delta_bytes: 0,
                in_memory_view_budget_bytes: 1 << 30,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn new(label: &str, setup: &str, queries: &[&str]) -> Self {
        let temp =
            Temp(std::env::temp_dir().join(format!("fdb_matrix_{label}_{}", std::process::id())));
        let _ = std::fs::remove_dir_all(&temp.0);
        let dbs = [false, true].map(|spill| {
            let db = Arc::new(
                Database::open(
                    temp.0.join(if spill { "spill" } else { "ram" }),
                    Self::config(spill),
                )
                .unwrap(),
            );
            SqlSession::new(db.clone()).execute_batch(setup).unwrap();
            db
        });
        let mut cases = Vec::new();
        for (i, &sql) in queries.iter().enumerate() {
            Self::create_in_memory_twins(&dbs[0], i, sql);
            let mut tails = Vec::new();
            for (suffix, mode) in [("s", ViewRefreshMode::Sync), ("a", ViewRefreshMode::Async)] {
                let name = format!("m{i}_{suffix}");
                dbs[0]
                    .create_materialized_view(&name, sql, mode)
                    .unwrap_or_else(|e| panic!("{sql}: {e}"));
                let (reader, snap) = dbs[0].open_view_cdc_reader_with_snapshot(&name).unwrap();
                let mut state = Bag::new();
                apply(&snap, &mut state);
                let (_, bootstrap) = dbs[0]
                    .create_view_cdc_slot_with_snapshot(&name, &name)
                    .unwrap();
                let mut initial = Bag::new();
                bootstrap
                    .scan(|b| {
                        let mut rows = Vec::new();
                        append_record_batch_rows(&b.batch, &mut rows)?;
                        for (r, w) in rows.iter().zip(b.weights_slice().unwrap()) {
                            add(&mut initial, r, *w);
                        }
                        Ok(())
                    })
                    .unwrap()
                    .complete()
                    .unwrap();
                assert_eq!(initial, state);
                tails.push(Tail {
                    name,
                    reader,
                    state,
                    through: dbs[0].latest_commit_ts(),
                });
            }
            let query = Query::plain(sql, sql);
            let local = Follower::create(&dbs[0], &query, LocalLimits::memory(256 << 20))
                .unwrap_or_else(|e| panic!("local {sql}: {e}"));
            cases.push(Case {
                sql: sql.into(),
                tails,
                local,
                spilled: false,
            });
        }
        let mut m = Self {
            ram: SqlSession::new(dbs[0].clone()),
            spill: SqlSession::new(dbs[1].clone()),
            commits: Commits::new(&dbs[0]),
            dbs,
            cases,
            changes: 0,
            temp,
        };
        m.check();
        m
    }

    fn create_in_memory_twins(db: &Database, i: usize, sql: &str) {
        for (suffix, mode) in [("s", ViewRefreshMode::Sync), ("a", ViewRefreshMode::Async)] {
            db.create_in_memory_view(&format!("mem{i}_{suffix}"), sql, mode, Some(64 << 20))
                .unwrap_or_else(|e| panic!("in memory {sql}: {e}"));
        }
    }

    fn change(&mut self, mut change: impl FnMut(&Arc<Database>)) {
        // Every other change is replayed on top of an older checkpoint.
        if self.changes.is_multiple_of(2) {
            self.dbs[0].checkpoint().unwrap();
        }
        self.changes += 1;
        for db in &self.dbs {
            change(db);
        }
        for commit in self.commits.next() {
            for case in &mut self.cases {
                let followed = case.local.follow(&commit);
                followed.unwrap_or_else(|e| panic!("local {}: {e}", case.sql));
            }
        }
        self.check();
        self.reopen();
        self.check();
    }

    /// Close and open the RAM database. Its views come back without a base scan, with the state
    /// they had, and new subscriptions see nothing of the past.
    fn reopen(&mut self) {
        let placeholder = self.dbs[1].clone();
        self.ram = SqlSession::new(placeholder.clone());
        let states: Vec<Vec<Bag>> = self
            .cases
            .iter_mut()
            .map(|case| std::mem::take(&mut case.tails))
            .map(|tails| tails.into_iter().map(|tail| tail.state).collect())
            .collect();
        let old = std::mem::replace(&mut self.dbs[0], placeholder);
        drop(Arc::into_inner(old).expect("the database is still shared"));
        let db = Arc::new(Database::open(self.temp.0.join("ram"), Self::config(false)).unwrap());
        let recovery = db.stats().view_recovery;
        assert_eq!(recovery.base_scans, 0, "{recovery:?}");
        assert_eq!(recovery.restored as usize, 2 * self.cases.len());
        let head = db.latest_commit_ts();
        for (i, (case, states)) in self.cases.iter_mut().zip(states).enumerate() {
            Self::create_in_memory_twins(&db, i, &case.sql);
            for (suffix, expected) in ["s", "a"].into_iter().zip(states) {
                let name = format!("m{i}_{suffix}");
                assert!(db.wait_for_view_commit_ts(&name, head, None).unwrap());
                let (reader, snap) = db.open_view_cdc_reader_with_snapshot(&name).unwrap();
                let mut state = Bag::new();
                apply(&snap, &mut state);
                assert!(state == expected, "{name} after reopen, {}", case.sql);
                case.tails.push(Tail {
                    name,
                    reader,
                    state,
                    through: head,
                });
            }
        }
        self.ram = SqlSession::new(db.clone());
        self.commits = Commits::new(&db);
        self.dbs[0] = db;
    }

    fn check(&mut self) {
        let db = &self.dbs[0];
        let ts = db.latest_commit_ts();
        for (i, case) in self.cases.iter_mut().enumerate() {
            let sql = &case.sql;
            let plan = self.ram.prepare_unoptimized(sql).unwrap();
            let expected = rows(
                self.ram
                    .execute_prepared(&plan, &[])
                    .unwrap_or_else(|e| panic!("RAM {sql}: {e}")),
            );
            assert_eq!(self.ram.last_exec_stats().bytes_spilled, 0);
            let actual = rows(
                self.spill
                    .execute(sql)
                    .unwrap_or_else(|e| panic!("spill {sql}: {e}")),
            );
            case.spilled |= self.spill.last_exec_stats().bytes_spilled > 0;
            assert!(actual == expected, "spill mismatch at {ts}, {sql}");
            assert_eq!(self.dbs[1].memory_manager().used_bytes(), 0);
            case.local.check(&expected, &format!("at {ts}, {sql}"));
            for suffix in ["s", "a"] {
                let name = format!("mem{i}_{suffix}");
                assert!(db.wait_for_view_commit_ts(&name, ts, None).unwrap());
                let view = rows(self.ram.execute(&format!("SELECT * FROM {name}")).unwrap());
                assert!(view == expected, "{name} at {ts}, {sql}");
                assert_eq!(
                    db.get_view(&name).unwrap().spine_stats().total_disk_bytes,
                    0
                );
            }
            for tail in &mut case.tails {
                assert!(db.wait_for_view_commit_ts(&tail.name, ts, None).unwrap());
                let view = rows(
                    self.ram
                        .execute(&format!("SELECT * FROM {}", tail.name))
                        .unwrap(),
                );
                assert!(view == expected, "{} at {ts}, {sql}", tail.name);
                let mut durable = db.open_cdc_slot(&tail.name).unwrap();
                let mut replica = tail.state.clone();
                assert_eq!(durable.position(), tail.through);
                while durable.position() < ts {
                    let event = durable
                        .next_event_blocking(Some(std::time::Duration::from_secs(30)))
                        .unwrap()
                        .expect("durable writer stalled");
                    if let fdb::CdcReadEvent::Batch(b) = event {
                        let [
                            CdcEntry::ViewZSetDelta {
                                view_name, delta, ..
                            },
                        ] = b.entries.as_slice()
                        else {
                            panic!("unexpected durable event")
                        };
                        assert_eq!(view_name, &tail.name);
                        apply(delta, &mut replica);
                    }
                    durable.ack(durable.position()).unwrap();
                }
                assert!(
                    replica == expected,
                    "durable output {} at {ts}, {sql}",
                    tail.name
                );
                while let Some(batch) = tail.reader.next_batch().unwrap() {
                    assert!(batch.commit_ts > tail.through && batch.commit_ts <= ts);
                    tail.through = batch.commit_ts;
                    for entry in batch.entries {
                        let CdcEntry::ViewZSetDelta { delta, .. } = entry else {
                            panic!("unexpected view event")
                        };
                        apply(&delta, &mut tail.state);
                    }
                }
                assert!(tail.state == expected, "CDC {} at {ts}, {sql}", tail.name);
                tail.through = ts;
            }
        }
    }
}

#[test]
fn seeded_high_cardinality_and_three_way_join() {
    let mut m = Matrix::new(
        "large",
        "CREATE TABLE facts(id INT NOT NULL,g INT NOT NULL,k INT NOT NULL,v BIGINT NOT NULL);
         CREATE TABLE dim(k INT NOT NULL,v INT NOT NULL);
         CREATE TABLE tags(v INT NOT NULL);
         INSERT INTO dim VALUES(0,7),(1,8),(2,9);
         INSERT INTO tags VALUES(7),(8),(8),(9);
         INSERT INTO facts VALUES(-1,0,1,7);",
        &[
            "SELECT g,COUNT(*) AS n,SUM(v) AS total FROM facts GROUP BY g",
            "SELECT f.id,t.v FROM facts f JOIN dim d ON f.k=d.k JOIN tags t ON d.v=t.v",
            "SELECT f.id,d.v FROM facts f LEFT JOIN dim d ON f.k=d.k",
            "SELECT id FROM facts WHERE k NOT IN (SELECT k FROM dim)",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM facts",
        ],
    );
    m.change(|db| {
        let mut tx = db.begin_txn();
        let tid = db.table_id("facts").unwrap();
        let dim = db.table_id("dim").unwrap();
        for k in 4..3004 {
            tx.insert(dim, vec![Value::Int32(k), Value::Int32(7)])
                .unwrap();
        }
        let mut seed = 0x5eed_u64;
        for i in 0..20_000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            tx.insert(
                tid,
                vec![
                    Value::Int32(i),
                    Value::Int32(i % 4096),
                    Value::Int32((seed >> 62) as i32),
                    Value::Int64((seed >> 32) as i64),
                ],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    });
    for case in &m.cases {
        assert!(case.spilled, "no spill for {}", case.sql);
    }
    assert!(m.dbs[0].get_view("m0_s").unwrap().spine_stats().disk_runs > 0);
    for sql in [
        "UPDATE facts SET k=3,v=-5 WHERE id<19",
        "DELETE FROM facts WHERE id<29",
    ] {
        m.change(|db| {
            SqlSession::new(db.clone()).execute(sql).unwrap();
        });
    }
}

#[test]
fn ordered_peer_offset_and_frame_replay() {
    let specs = [
        "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
        "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
        "ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING",
        "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
        "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING",
        "ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
        "ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING",
        "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
        "ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
        "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
        "RANGE BETWEEN CURRENT ROW AND CURRENT ROW",
        "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    ];
    let mut queries = vec![
        "SELECT id,pad,LAG(x,3) OVER (ORDER BY id) AS prev, \
         LEAD(x,5) OVER (ORDER BY id) AS nxt FROM w"
            .to_owned(),
    ];
    for group in specs[..13].chunks(4).chain(specs[13..].chunks(4)) {
        let by = if group[0].starts_with("RANGE") {
            "g"
        } else {
            "id"
        };
        let exprs = group
            .iter()
            .enumerate()
            .map(|(i, f)| format!("AVG(x) OVER (ORDER BY {by} {f}) AS a{i}"))
            .collect::<Vec<_>>()
            .join(",");
        queries.push(format!("SELECT id,pad,{exprs} FROM w"));
    }
    let mut m = Matrix::new(
        "frames",
        "CREATE TABLE w(id INT NOT NULL,g INT NOT NULL,x FLOAT64,pad VARCHAR); INSERT INTO w VALUES(-1,0,NULL,'start')",
        &queries.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    m.change(|db| {
        let tid = db.table_id("w").unwrap();
        let mut tx = db.begin_txn();
        for i in 0..1024 {
            let x = [1e16, 1.0, -1e16, 0.0, -0.0][i % 5];
            tx.insert(
                tid,
                vec![
                    Value::Int32(i as i32),
                    Value::Int32((i / 73) as i32),
                    Value::Float64(x),
                    Value::VarChar("w".repeat(164)),
                ],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    });
    for case in &m.cases {
        assert!(case.spilled, "no spill for {}", case.sql);
    }
    m.change(|db| {
        SqlSession::new(db.clone())
            .execute("DELETE FROM w WHERE id=72 OR id=509")
            .unwrap();
    });
}

#[test]
fn mixed_keys_signed_zero_nan_and_cancellation() {
    let mut m = Matrix::new(
        "keys",
        "CREATE TABLE a(i INT NOT NULL,s VARCHAR,x FLOAT64,n BIGINT);
     CREATE TABLE b(i INT NOT NULL,s VARCHAR);
     INSERT INTO b VALUES(0,'n'),(1,'z');
     INSERT INTO a VALUES(0,'z',1.0,9223372036854775807);",
        &[
            "SELECT x,COUNT(*) AS c FROM a GROUP BY x",
            "SELECT SUM(n) AS total FROM a",
            "SELECT a.i FROM a JOIN b ON a.i=b.i AND CASE WHEN a.i=0 THEN 7 ELSE a.s END=CASE WHEN b.i=0 THEN 7 ELSE b.s END",
        ],
    );
    for pass in 0..3 {
        m.change(|db| {
            let mut tx = db.begin_txn();
            let tid = db.table_id("a").unwrap();
            for (i, x) in [0.0, -0.0, f64::NAN, f64::from_bits(0x7ff8_0000_0000_0001)]
                .into_iter()
                .enumerate()
            {
                tx.insert(
                    tid,
                    vec![
                        Value::Int32(4 * pass + i as i32 + 1),
                        Value::VarChar("z".into()),
                        Value::Float64(x),
                        Value::Int64(if i % 2 == 0 { i64::MAX } else { -i64::MAX }),
                    ],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        });
    }
    m.change(|db| {
        SqlSession::new(db.clone())
            .execute("DELETE FROM a WHERE i>4")
            .unwrap();
    });
}

#[test]
fn overflow_class_matches_at_commit_and_async_barrier() {
    let sql = "SELECT SUM(n) AS total FROM a";
    let mut m = Matrix::new(
        "overflow",
        "CREATE TABLE a(n BIGINT); INSERT INTO a VALUES(9223372036854775807)",
        &[sql],
    );
    let insert = "INSERT INTO a VALUES(1)";
    let check = |e: fdb::Error| {
        assert!(
            matches!(&e,fdb::Error::SqlExec(msg) if msg.contains("overflow")),
            "{e:?}"
        )
    };
    check(m.ram.execute(insert).unwrap_err());
    m.check();
    // A synchronous error vetoes the commit. Remove that veto to observe
    // the same invalid state through SQL and the asynchronous worker.
    assert!(m.ram.execute("DROP MATERIALIZED VIEW m0_s").is_err());
    let generation = m.dbs[0].open_cdc_slot("m0_s").unwrap().generation();
    m.dbs[0].drop_cdc_slot("m0_s", generation).unwrap();
    m.ram.execute("DROP MATERIALIZED VIEW m0_s").unwrap();
    // The in-memory view has no veto. It is evicted with the same error.
    m.ram.execute(insert).unwrap();
    let check_evicted = |e: fdb::Error| {
        assert!(
            matches!(&e, fdb::Error::ViewEvicted { reason: fdb::EvictionReason::Failed(msg), .. }
                if msg.contains("overflow")),
            "{e:?}"
        )
    };
    check_evicted(m.ram.execute("SELECT * FROM mem0_s").unwrap_err());
    // The view without a database reports it, too, and stays as it was.
    let [commit] = &m.commits.next()[..] else {
        panic!("one commit")
    };
    check(m.cases[0].local.follow(commit).unwrap_err());
    let mut before = Bag::new();
    add(&mut before, &[Value::Int64(i64::MAX)], 1);
    m.cases[0].local.check(&before, "after an overflow");
    m.spill.execute(insert).unwrap();
    let plan = m.ram.prepare_unoptimized(sql).unwrap();
    check(m.ram.execute_prepared(&plan, &[]).unwrap_err());
    check(m.spill.execute(sql).unwrap_err());
    let db = &m.dbs[0];
    check(
        db.wait_for_view_commit_ts("m0_a", db.latest_commit_ts(), None)
            .unwrap_err(),
    );
    check_evicted(
        db.wait_for_view_commit_ts("mem0_a", db.latest_commit_ts(), None)
            .unwrap_err(),
    );
    check_evicted(m.ram.execute("SELECT * FROM mem0_a").unwrap_err());
    check(
        db.open_cdc_slot("m0_a")
            .unwrap()
            .next_event_blocking(Some(std::time::Duration::from_secs(5)))
            .unwrap_err(),
    );
    check(
        m.cases[0].tails[1]
            .reader
            .next_batch_blocking(None)
            .unwrap_err(),
    );
}

#[test]
fn scoped_replica_matches_sql_after_every_signed_mutation() {
    use fdb::{CdcReadEvent, CdcSubscription, CdcTableSubscription, ColumnDef, DataType};
    let temp = Temp(std::env::temp_dir().join(format!("fdb_matrix_cdc_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&temp.0);
    let db = Arc::new(Database::open(&temp.0, DbConfig::default()).unwrap());
    let t = db
        .create_table(
            "measurements",
            vec![
                ColumnDef::new("x", DataType::Float64, true),
                ColumnDef::new("label", DataType::VarChar, true),
                ColumnDef::new("payload", DataType::VarBytes, true),
            ],
        )
        .unwrap();
    let mut sql = SqlSession::new(db.clone());
    let predicate = "(x IS NULL OR x >= 0.0) AND (label IS NULL OR lower(label) = 'keep')";
    let query = format!("SELECT * FROM measurements WHERE {predicate}");
    let row = |x: Value, label: &str| {
        vec![
            x,
            Value::VarChar(label.into()),
            Value::VarBytes(label.as_bytes().repeat(40)),
        ]
    };
    let mut tx = db.begin_txn();
    let mut ids = Vec::new();
    for x in [0.0, -0.0, f64::NAN, 1.0, -2.0] {
        ids.push(tx.insert(t, row(Value::Float64(x), "KEEP")).unwrap());
    }
    tx.insert(t, row(Value::Null, "EXCLUDED")).unwrap();
    tx.commit().unwrap();
    let (_, snap) = db
        .create_cdc_slot_with_snapshot(
            "s",
            CdcSubscription::Tables(vec![CdcTableSubscription {
                table_id: t,
                predicate: Some(predicate.into()),
            }]),
        )
        .unwrap();
    let mut replica = Bag::new();
    let merge = |replica: &mut Bag, b: &fdb::ExecBatch| {
        let mut data = Vec::new();
        append_record_batch_rows(&b.batch, &mut data).unwrap();
        for (row, w) in data.iter().zip(b.weights_slice().unwrap()) {
            add(replica, row, *w);
        }
    };
    snap.scan(|_, b| {
        merge(&mut replica, &b);
        Ok(())
    })
    .unwrap()
    .complete()
    .unwrap();
    assert_eq!(replica, rows(sql.execute(&query).unwrap()));
    let mut reader = db.open_cdc_slot("s").unwrap();
    for (i, id) in ids.into_iter().enumerate() {
        let mut tx = db.begin_txn();
        tx.update(t, id, &[(1, Value::VarChar("discard".into()))])
            .unwrap();
        if i % 2 == 0 {
            tx.update(t, id, &[(1, Value::Null), (0, Value::Null)])
                .unwrap();
        }
        if i == 3 {
            tx.delete(t, id).unwrap();
        }
        let ts = tx.commit().unwrap();
        if let Some(CdcReadEvent::Batch(b)) = reader.next_event().unwrap() {
            for entry in b.entries {
                let CdcEntry::ZSetDelta { delta, .. } = entry else {
                    panic!()
                };
                merge(&mut replica, &delta);
            }
        }
        assert_eq!(reader.position(), ts);
        assert_eq!(replica, rows(sql.execute(&query).unwrap()), "commit {ts}");
        reader.ack(ts).unwrap();
    }
}

/// Slots are disconnected while many small commits, some of which undo the one before, go by
/// with checkpoints and reopens in between. Each commit's output has to be exactly the
/// difference between the SQL results around it.
#[test]
fn disconnected_view_slots_replay_every_commit() {
    let queries = [
        "SELECT v, k FROM a WHERE v % 3 <> 0",
        "SELECT a.k, b.w FROM a JOIN b ON a.k = b.k",
        "SELECT a.v, b.w FROM a LEFT JOIN b ON a.k = b.k",
        "SELECT k, COUNT(*) AS n, SUM(v) AS s, MAX(v) AS m FROM a GROUP BY k",
        "SELECT DISTINCT k FROM a",
        "SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS r FROM a",
        // Over the fourth view.
        "SELECT n, COUNT(*) AS c FROM up GROUP BY n",
    ];
    let temp = Temp(std::env::temp_dir().join(format!("fdb_matrix_slots_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&temp.0);
    let mut config = Matrix::config(false);
    config.sync_on_commit = false;
    let mut db = Arc::new(Database::open(&temp.0, config.clone()).unwrap());
    let mut sql = SqlSession::new(db.clone());
    sql.execute_batch(
        "CREATE TABLE a(k INT NOT NULL, v INT NOT NULL); CREATE TABLE b(k INT, w INT);
         INSERT INTO a VALUES (1, 1), (2, 2), (2, 2); INSERT INTO b VALUES (1, 7), (NULL, 8)",
    )
    .unwrap();
    let text = |i: usize, suffix: &str| queries[i].replace("up", &format!("m3_{suffix}"));
    // Plain SQL over the base tables, with the cascade's upstream written out.
    let plain: Vec<String> = queries
        .iter()
        .map(|q| q.replace("FROM up", &format!("FROM ({}) AS up", queries[3])))
        .collect();
    let mut names = Vec::new();
    for i in 0..queries.len() {
        for (suffix, mode) in [("s", ViewRefreshMode::Sync), ("a", ViewRefreshMode::Async)] {
            let name = format!("m{i}_{suffix}");
            db.create_materialized_view(&name, &text(i, suffix), mode)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            let (_, snapshot) = db.create_view_cdc_slot_with_snapshot(&name, &name).unwrap();
            snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
            names.push((i, name));
        }
    }
    let state = |sql: &mut SqlSession| -> Vec<Bag> {
        plain
            .iter()
            .map(|q| rows(sql.execute(q).unwrap_or_else(|e| panic!("{q}: {e}"))))
            .collect()
    };
    let mut before = state(&mut sql);
    let start = db.latest_commit_ts();
    let mut want: Vec<Vec<(u64, Bag)>> = vec![Vec::new(); queries.len()];
    let mut seed = 0x5eed_u64;
    for step in 0..90 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let (k, v) = ((seed >> 60) % 5, (seed >> 40) % 11);
        let statement = match step % 9 {
            0 | 3 => format!("INSERT INTO a VALUES ({k}, {}), ({k}, {v})", 1000 + step),
            // Undo exactly the part above that the view of sums noticed.
            1 | 4 => format!("DELETE FROM a WHERE v = {}", 999 + step),
            2 => format!("UPDATE a SET k = {k} WHERE v = {v}"),
            5 => format!("INSERT INTO b VALUES ({k}, {v}), (NULL, {v})"),
            6 => format!("DELETE FROM b WHERE k = {k}"),
            7 => "UPDATE a SET v = v".into(),
            _ => format!("DELETE FROM a WHERE k = {k} AND v < 6"),
        };
        sql.execute(&statement).unwrap();
        let ts = db.latest_commit_ts();
        let after = state(&mut sql);
        for (i, (old, new)) in before.iter().zip(&after).enumerate() {
            let mut change = new.clone();
            for (row, w) in old {
                let count = change.entry(row.clone()).or_default();
                *count -= w;
            }
            change.retain(|_, w| *w != 0);
            if !change.is_empty() {
                want[i].push((ts, change));
            }
        }
        before = after;
        match step % 30 {
            10 => drop(db.checkpoint().unwrap()),
            20 => {
                drop(sql);
                drop(Arc::into_inner(db).expect("the database is still shared"));
                db = Arc::new(Database::open(&temp.0, config.clone()).unwrap());
                assert_eq!(db.stats().view_recovery.base_scans, 0);
                sql = SqlSession::new(db.clone());
            }
            _ => {}
        }
    }
    let head = db.latest_commit_ts();
    for (i, name) in &names {
        let mut r = db.open_cdc_slot(name).unwrap();
        assert!(r.position() <= start);
        let mut got = Vec::new();
        while r.position() < head {
            let event = r
                .next_event_blocking(Some(std::time::Duration::from_secs(30)))
                .unwrap()
                .expect("durable writer stalled");
            if let fdb::CdcReadEvent::Batch(b) = event {
                let CdcEntry::ViewZSetDelta { delta, .. } = &b.entries[0] else {
                    panic!("unexpected durable event")
                };
                let mut bag = Bag::new();
                apply(delta, &mut bag);
                got.push((b.commit_ts, bag));
            }
        }
        assert!(got == want[*i], "{name}: {}", queries[*i]);
        assert!(got.len() > 2, "{name}");
    }
    drop(sql);
}

/// A database with the tables of [`kinds`] that logs every change of them.
fn database_of_kinds(name: &str) -> TestDb {
    let db = TestDb::with_config(
        name,
        DbConfig {
            sync_on_commit: false,
            exec: ExecutionConfig {
                worker_threads: 1,
                in_memory_view_budget_bytes: 4 << 30,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    db.sql(SCHEMA);
    db.sql("ALTER DATABASE SET CDC CAPTURE ALL TABLES");
    db
}

/// Statements of one commit.
fn random_commit(random: &mut Random, next_id: &mut u64) -> String {
    let mut rows_of_t = |random: &mut Random, count: u64| {
        let rows = (0..count).map(|_| {
            *next_id += 1;
            random.row_of_t(*next_id)
        });
        let rows = rows.collect::<Vec<_>>().join(", ");
        format!("INSERT INTO t VALUES {rows};")
    };
    let mut commit = "BEGIN;".to_owned();
    for _ in 0..=random.below(3) {
        let g = random.below(6);
        commit += &match random.below(14) {
            0..=3 => {
                let count = 1 + random.below(5);
                rows_of_t(random, count)
            }
            4 => rows_of_t(random, 40),
            5..=6 => {
                let (one, two) = (random.row_of_u(), random.row_of_u());
                format!("INSERT INTO u VALUES {one}, {two};")
            }
            7 => format!("UPDATE t SET g = {g} WHERE id % 7 = {};", random.below(7)),
            8 => format!(
                "UPDATE t SET n = n + 1, s = {}, x = -x WHERE g = {g} AND id % 3 = 0;",
                random.text()
            ),
            9 => format!("UPDATE u SET name = {} WHERE g = {g};", random.text()),
            10 => format!("DELETE FROM t WHERE id % 5 = {};", random.below(5)),
            11 => format!("DELETE FROM t WHERE g = {g};"),
            12 => format!("DELETE FROM u WHERE g = {g};"),
            _ => ["DELETE FROM t;", "DELETE FROM u;", "", ""][random.below(4) as usize].into(),
        };
    }
    commit + "COMMIT;"
}

fn views_equal_their_queries(seed: u64) {
    const COMMITS: usize = 60;
    let mut random = Random(seed);
    let mut next_id = 0;
    let db = database_of_kinds(&format!("local_{seed:x}"));
    for _ in 0..3 {
        db.sql(&random_commit(&mut random, &mut next_id));
    }
    let queries = kinds();
    let mut commits = Commits::new(&db);
    let mut followers = Vec::new();
    for (i, query) in queries.iter().enumerate() {
        let mode = ViewRefreshMode::Sync;
        db.create_in_memory_view(&format!("v{i}"), &query.written(), mode, Some(64 << 20))
            .unwrap_or_else(|e| panic!("{}: {e}", query.name));
        let local = Follower::create(&db, query, LocalLimits::memory(64 << 20));
        followers.push((local.unwrap_or_else(|e| panic!("{}: {e}", query.name)), 0));
    }
    let mut session = SqlSession::new(Arc::clone(&db));
    for step in 0..=COMMITS {
        if step > 0 {
            db.sql(&random_commit(&mut random, &mut next_id));
        }
        for commit in commits.next() {
            for (query, (local, changes)) in queries.iter().zip(&mut followers) {
                let changed = local.follow(&commit);
                let changed = changed.unwrap_or_else(|e| panic!("{}: {e}", query.name));
                *changes += usize::from(changed);
            }
        }
        for (i, (query, (local, _))) in queries.iter().zip(&followers).enumerate() {
            let what = format!("{}, seed {seed:#x}, commit {step}", query.name);
            let expected = session.execute(&query.written());
            let expected = rows(expected.unwrap_or_else(|e| panic!("{what}: {e}")));
            let view = rows(session.execute(&format!("SELECT * FROM v{i}")).unwrap());
            assert!(view == expected, "view of the database, {what}");
            local.check(&expected, &what);
        }
    }
    for (query, (_, changes)) in queries.iter().zip(&followers) {
        assert!(
            *changes > COMMITS / 10,
            "{} changed {changes} times",
            query.name
        );
    }
}

/// After every commit, a view without a database, the same view in the database and the ordinary
/// query have the same rows, and the changes add up to them.
#[test]
fn views_without_a_database_equal_views_and_queries_after_every_commit() {
    std::thread::scope(|scope| {
        for seed in [0xf00d, 0xbeef, 0xcafe, 0x5eed] {
            scope.spawn(move || views_equal_their_queries(seed));
        }
    });
}

/// After how many commits a view with a memory limit has no more room: in a database, and without one.
/// Nothing else is in the database, because all of its views share what a commit may merge.
fn commits_until_full(query: &Query, limit: usize, seed: u64, most: usize) -> (usize, usize) {
    let db = database_of_kinds(&format!(
        "limit_{}_{limit}_{seed:x}",
        query.name.replace(' ', "_")
    ));
    let mode = ViewRefreshMode::Sync;
    db.create_in_memory_view("v", &query.written(), mode, Some(limit))
        .unwrap_or_else(|e| panic!("{}: {e}", query.name));
    let mut local = Some(Follower::create(&db, query, LocalLimits::memory(limit)).unwrap());
    let mut commits = Commits::new(&db);
    let mut random = Random(seed);
    let (mut in_database, mut without) = (None, None);
    for step in 0..most as u64 {
        let rows: Vec<_> = (0..80).map(|i| random.row_of_t(step * 80 + i)).collect();
        // Removed rows need memory until the state is merged.
        let old = random.below(step * 80 + 1);
        db.sql(&format!(
            "BEGIN; INSERT INTO t VALUES {}; INSERT INTO u VALUES {}; \
             DELETE FROM t WHERE id > {old} AND id <= {old} + 20; COMMIT;",
            rows.join(", "),
            random.row_of_u()
        ));
        for commit in commits.next() {
            match local.as_mut().map(|local| local.follow(&commit)) {
                Some(Err(Error::MemoryLimitExceeded { .. })) => {
                    without = Some(step as usize);
                    local = None;
                }
                Some(Err(e)) => panic!("{}: {e}", query.name),
                _ => {}
            }
        }
        if in_database.is_none() && db.get_view("v").unwrap().last_error().is_some() {
            in_database = Some(step as usize);
        }
        if in_database.is_some() && without.is_some() {
            break;
        }
    }
    (in_database.unwrap_or(most), without.unwrap_or(most))
}

/// With the same limit, a view without a database has room for as many commits as one in the memory
/// of a database, give or take some. Both do the same work, but a view of a database also keeps its
/// last change. So close to the limit, an optional merge can fit into one and not into the other, and
/// then their states differ. Over many seeds, neither is ahead.
#[test]
fn views_without_a_database_do_not_run_out_of_memory_much_earlier() {
    const COMMITS: usize = 80;
    let queries = kinds();
    let next = AtomicUsize::new(0);
    let full = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while let Some(query) = queries.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let (in_database, without) =
                        commits_until_full(query, 1 << 20, 0x11_417, COMMITS);
                    let what = format!(
                        "{}: {in_database} commits in a database, {without} without",
                        query.name
                    );
                    println!("{what}");
                    assert!(10 * without >= 9 * in_database, "{what}");
                    full.fetch_add(usize::from(in_database < COMMITS), Ordering::Relaxed);
                }
            });
        }
    });
    let full = full.into_inner();
    assert!(full >= 10, "only {full} views reached the limit");
}
