//! `OwnedTransaction::apply_zset` on base tables: a table changes by exactly the delta or not at
//! all, on every access path, and its CDC feed delivers the same delta.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::Int64Array;
use fdb::dbsp::AbelianGroup;
use fdb::exec::batch::rows_to_record_batch;
use fdb::{
    ArrowZSetBatch, CdcCaptureMode, CdcConfig, CdcEntry, ColumnDef, ConflictKind, DataType,
    Database, DbConfig, Error, ExecBatch, IngestConfig, IngestCounts, IngestDelta,
    OwnedTransaction, Result, RowConflict, RowTuple, ScalarType, SqlResult, SqlSession, Value,
    ZSet, values_to_tuple,
};

struct TestDb {
    dir: PathBuf,
    db: Option<Arc<Database>>,
}

impl TestDb {
    fn new(name: &str) -> Self {
        Self::with_config(name, config())
    }

    fn with_config(name: &str, config: DbConfig) -> Self {
        let dir = std::env::temp_dir().join(format!("fdb_ingest_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Some(Arc::new(Database::open(&dir, config).unwrap()));
        Self { dir, db }
    }

    fn reopen(&mut self) {
        let db = Arc::into_inner(self.db.take().unwrap()).expect("database still shared");
        let config = db.config().clone();
        drop(db);
        self.db = Some(Arc::new(Database::open(&self.dir, config).unwrap()));
    }

    fn sql(&self, sql: &str) {
        SqlSession::new(Arc::clone(self))
            .execute_batch(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn delta(&self, table: &str, rows: &[(Vec<Value>, i64)]) -> IngestDelta {
        delta(self, table, rows)
    }

    /// Apply in a transaction of its own.
    fn apply(&self, delta: &[IngestDelta]) -> Result<IngestCounts> {
        let mut txn = self.begin_owned_txn();
        let counts = txn.apply_zset(delta)?;
        txn.commit()?;
        Ok(counts)
    }

    fn rows(&self, table: &str) -> ZSet<RowTuple> {
        rows(&self.begin_owned_txn(), table)
    }
}

impl Deref for TestDb {
    type Target = Arc<Database>;
    fn deref(&self) -> &Self::Target {
        self.db.as_ref().unwrap()
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        self.db = None;
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

fn config() -> DbConfig {
    DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    }
}

fn delta(db: &Database, table: &str, rows: &[(Vec<Value>, i64)]) -> IngestDelta {
    let schema = db.table_schema(db.table_id(table).unwrap()).unwrap();
    let values: Vec<_> = rows.iter().map(|(row, _)| row.clone()).collect();
    let batch = rows_to_record_batch(&schema.to_arrow_schema(None, false), &values).unwrap();
    let weights = Int64Array::from_iter_values(rows.iter().map(|(_, weight)| *weight));
    IngestDelta {
        target: db.ingest_target(table).unwrap(),
        rows: ExecBatch::with_weights(batch, weights).unwrap(),
    }
}

fn rows(txn: &OwnedTransaction, table: &str) -> ZSet<RowTuple> {
    let id = txn.db().table_id(table).unwrap();
    let mut rows = ZSet::new();
    for batch in txn.scan_all_arrow(id, None).unwrap() {
        let batch = ArrowZSetBatch::from_unweighted(batch.into_record_batch());
        rows.add_assign(&batch.to_zset().unwrap());
    }
    rows
}

fn zset(rows: &[(Vec<Value>, i64)]) -> ZSet<RowTuple> {
    ZSet::from_pairs(
        rows.iter()
            .map(|(row, weight)| (values_to_tuple(row), *weight)),
    )
}

fn int(value: i64) -> Value {
    Value::Int64(value)
}

fn text(value: &str) -> Value {
    Value::VarChar(value.into())
}

fn ints(values: &[i64]) -> Vec<Value> {
    values.iter().copied().map(int).collect()
}

fn conflicts(result: Result<IngestCounts>) -> Vec<RowConflict> {
    match result {
        Err(Error::IngestConflict { total, rows, .. }) => {
            assert_eq!(total, rows.len());
            rows
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
}

fn rejection(result: Result<IngestCounts>) -> String {
    match result {
        Err(Error::IngestRejected { reason, .. }) => reason,
        other => panic!("expected a rejection, got {other:?}"),
    }
}

fn is_stale(result: Result<IngestCounts>) -> bool {
    matches!(result, Err(Error::IngestTargetInvalid(_)))
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        ((self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n as u64) as usize
    }

    fn pick<T: Clone>(&mut self, values: &[T]) -> T {
        values[self.below(values.len())].clone()
    }
}

/// One table shape for the random test.
struct Shape {
    name: &'static str,
    id_type: &'static str,
    indexes: &'static [&'static str],
    /// Columns with a unique index of their own.
    unique: &'static [usize],
    primary: bool,
}

const ID: usize = 0;
const A: usize = 1;

fn random_row(rng: &mut Rng, ids: usize, null_ids: bool) -> Vec<Value> {
    let list = |values: Vec<Value>| Value::List {
        elem: ScalarType::Int64,
        depth: 1.try_into().unwrap(),
        values,
    };
    let id = if null_ids && rng.below(4) == 0 {
        Value::Null
    } else {
        int(rng.below(ids) as i64)
    };
    let floats = [
        Value::Null,
        Value::Float64(f64::NAN),
        Value::Float64(-f64::NAN),
        Value::Float64(0.0),
        Value::Float64(-0.0),
    ];
    let texts = [
        Value::Null,
        text(""),
        text("x\0y"),
        text(&"long ".repeat(9)),
    ];
    let s = if rng.below(12) == 0 {
        text(&"overflow".repeat(3000))
    } else {
        rng.pick(&texts)
    };
    let rare = int(7 + rng.below(30) as i64);
    let a = rng.pick(&[Value::Null, int(0), int(1), rare]);
    let lists = [
        Value::Null,
        list(vec![]),
        list(vec![int(1), Value::Null]),
        list(vec![int(1)]),
    ];
    vec![id, a, s, rng.pick(&floats), rng.pick(&lists)]
}

/// A random delta against `model`: updates, deletes and inserts, sometimes of rows that do not
/// exist, with weights split into several input rows.
fn random_delta(
    rng: &mut Rng,
    model: &ZSet<RowTuple>,
    ids: usize,
    null_ids: bool,
) -> Vec<(Vec<Value>, i64)> {
    let stored: Vec<(Vec<Value>, i64)> = model
        .iter()
        .map(|(row, weight)| (row.iter().map(|v| v.0.clone()).collect(), weight))
        .collect();
    let mut delta = Vec::new();
    for _ in 0..rng.below(5) {
        let fresh = random_row(rng, ids, null_ids);
        if stored.is_empty() || rng.below(3) == 0 {
            delta.push((fresh, 1 + i64::from(rng.below(8) == 0)));
            continue;
        }
        let (row, copies) = rng.pick(&stored);
        let retracted = match rng.below(12) {
            0 => copies + 1,
            1 => copies,
            _ => 1,
        };
        delta.push((row.clone(), -retracted));
        if rng.below(2) == 0 {
            // An update, possibly of the other unique column.
            let mut new = row;
            let column = 1 + rng.below(4);
            new[column] = fresh[column].clone();
            delta.push((new, 1));
        } else if rng.below(12) == 0 {
            delta.push((fresh, -1));
        }
    }
    for _ in 0..rng.below(3) {
        // Rows that cancel out must have no effect at all.
        let row = random_row(rng, ids, null_ids);
        delta.push((row.clone(), 3));
        delta.push((row.clone(), -1));
        delta.push((row, -2));
    }
    for i in (1..delta.len()).rev() {
        delta.swap(i, rng.below(i + 1));
    }
    delta
}

#[derive(Debug, PartialEq, Clone, Copy)]
enum Outcome {
    Applied,
    Conflict,
    Rejected,
}

fn expected(model: &ZSet<RowTuple>, delta: &ZSet<RowTuple>, shape: &Shape) -> Outcome {
    let duplicate = |rows: &ZSet<RowTuple>, column: usize| {
        let mut keys = BTreeMap::new();
        for (row, weight) in rows
            .iter()
            .filter(|(row, w)| *w > 0 && row[column].0 != Value::Null)
        {
            *keys.entry(row[column].clone()).or_insert(0) += weight;
        }
        keys.values().any(|&count| count > 1)
    };
    if shape.unique.iter().any(|&column| duplicate(delta, column))
        || shape.primary && delta.iter().any(|(_, weight)| weight.abs() > 1)
    {
        return Outcome::Rejected;
    }
    let mut after = model.clone();
    after.add_assign(delta);
    if after.iter().any(|(_, weight)| weight < 0)
        || shape.unique.iter().any(|&column| duplicate(&after, column))
    {
        return Outcome::Conflict;
    }
    Outcome::Applied
}

/// Apply the same random deltas to all shapes. Deltas on which the shapes disagree are skipped,
/// so every shape has to give the same result.
fn check_shapes(name: &str, seed: u64, shapes: &[Shape], ids: usize, null_ids: bool) {
    println!("{name}: seed {seed}");
    let mut fx = TestDb::new(&format!("{name}_{seed}"));
    fx.set_cdc_config(CdcConfig {
        capture: CdcCaptureMode::AllTables,
        ..CdcConfig::default()
    })
    .unwrap();
    for shape in shapes {
        let table = shape.name;
        fx.sql(&format!(
            "CREATE TABLE {table} (id {}, a BIGINT, s VARCHAR, f DOUBLE, l BIGINT[])",
            shape.id_type
        ));
        for (i, index) in shape.indexes.iter().enumerate() {
            let (kind, columns) = index.split_once(' ').unwrap();
            let unique = if kind == "unique" { "UNIQUE" } else { "" };
            fx.sql(&format!(
                "CREATE {unique} INDEX {table}_{i} ON {table} ({columns})"
            ));
        }
    }

    let mut rng = Rng(seed);
    let mut model = ZSet::new();
    let mut outcomes = [0; 3];
    for step in 0..250 {
        let input = random_delta(&mut rng, &model, ids, null_ids);
        let folded = zset(&input);
        let outcome = expected(&model, &folded, &shapes[0]);
        if shapes
            .iter()
            .any(|s| expected(&model, &folded, s) != outcome)
        {
            continue;
        }
        outcomes[outcome as usize] += 1;
        for shape in shapes {
            let at = format!("{name}, seed {seed}, step {step}, table {}", shape.name);
            let id = fx.table_id(shape.name).unwrap();
            let mut txn = fx.begin_owned_txn();
            let result = txn.apply_zset(&[fx.delta(shape.name, &input)]);
            match outcome {
                Outcome::Applied => {
                    let counts = result.unwrap_or_else(|e| panic!("{at}: {e}\n{input:?}"));
                    let weights = |sign: i64| -> u64 {
                        folded.iter().map(|(_, w)| (w * sign).max(0) as u64).sum()
                    };
                    assert_eq!(counts.inserted + counts.updated, weights(1), "{at}");
                    assert_eq!(counts.deleted + counts.updated, weights(-1), "{at}");
                    let commit_ts = txn.commit().unwrap();
                    let mut feed = fx.open_cdc_reader(commit_ts, Some(vec![id])).unwrap();
                    let mut delivered = ZSet::new();
                    while let Some(batch) = feed.next_batch().unwrap() {
                        for entry in &batch.entries {
                            let CdcEntry::ZSetDelta { delta, .. } = entry else {
                                panic!("{at}: unexpected {entry:?}");
                            };
                            let weights = delta.weights.clone().unwrap();
                            let rows = ArrowZSetBatch::new(delta.batch.clone(), weights).unwrap();
                            delivered.add_assign(&rows.to_zset().unwrap());
                        }
                    }
                    assert_eq!(delivered, folded, "{at}: feed");
                }
                Outcome::Conflict | Outcome::Rejected => {
                    let err = result.expect_err(&at);
                    assert_eq!(
                        matches!(err, Error::IngestConflict { .. }),
                        outcome == Outcome::Conflict,
                        "{at}: {err}"
                    );
                    assert_eq!(rows(&txn, shape.name), model, "{at}: after {err}");
                    txn.commit().unwrap();
                }
            }
            if rng.below(40) == 0 {
                fx.vacuum(id).unwrap();
            }
        }
        if outcome == Outcome::Applied {
            model.add_assign(&folded);
        }
        for shape in shapes {
            assert_eq!(
                fx.rows(shape.name),
                model,
                "{name}, seed {seed}, step {step}"
            );
        }
    }
    println!("{name}: seed {seed}: applied, conflict, rejected {outcomes:?}");
    assert!(outcomes[0] > 20 && outcomes[1] > 5, "{outcomes:?}");

    // After recovery, every index still finds every row.
    fx.reopen();
    let everything: Vec<(Vec<Value>, i64)> = model
        .iter()
        .map(|(row, weight)| (row.iter().map(|v| v.0.clone()).collect(), -weight))
        .collect();
    for shape in shapes {
        assert_eq!(fx.rows(shape.name), model, "{} after reopen", shape.name);
        fx.apply(&[fx.delta(shape.name, &everything)]).unwrap();
        assert!(fx.rows(shape.name).is_empty());
    }
}

const SCAN: Shape = Shape {
    name: "by_scan",
    id_type: "BIGINT",
    indexes: &[],
    unique: &[],
    primary: false,
};
const PLAIN: Shape = Shape {
    name: "by_index",
    id_type: "BIGINT",
    indexes: &["plain a"],
    unique: &[],
    primary: false,
};
const TWO_PLAIN: Shape = Shape {
    name: "by_two_indexes",
    id_type: "BIGINT",
    indexes: &["plain a", "plain f, id"],
    unique: &[],
    primary: false,
};
const UNIQUE: Shape = Shape {
    name: "by_unique",
    id_type: "BIGINT",
    indexes: &["unique id"],
    unique: &[ID],
    primary: false,
};
const PRIMARY: Shape = Shape {
    name: "by_key",
    id_type: "BIGINT PRIMARY KEY",
    indexes: &[],
    unique: &[ID],
    primary: true,
};

#[test]
fn duplicate_rows_change_exactly_by_the_delta_on_every_path() {
    for seed in [11, 12, 13] {
        check_shapes("keyless", seed, &[SCAN, PLAIN, TWO_PLAIN], 3, true);
    }
}

#[test]
fn keyed_rows_change_exactly_by_the_delta_on_every_path() {
    for seed in [21, 22, 23] {
        let shapes = [PRIMARY, UNIQUE, SCAN, PLAIN, TWO_PLAIN];
        check_shapes("keyed", seed, &shapes, 40, false);
    }
}

#[test]
fn constraints_are_checked_against_the_final_state() {
    let nullable = Shape {
        name: "nullable_unique",
        indexes: &["unique id", "plain a"],
        ..UNIQUE
    };
    let two_keys = Shape {
        name: "two_keys",
        indexes: &["unique a"],
        unique: &[ID, A],
        ..PRIMARY
    };
    for seed in [31, 32] {
        check_shapes("nullable", seed, std::slice::from_ref(&nullable), 20, true);
    }
    for seed in [41, 42] {
        check_shapes("two_keys", seed, std::slice::from_ref(&two_keys), 40, false);
    }
}

#[test]
fn rows_swap_unique_values_and_update_in_place() {
    let fx = TestDb::new("swap");
    fx.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, slot BIGINT UNIQUE, n BIGINT);
         INSERT INTO t VALUES (1, 10, 0), (2, 20, 0), (3, 30, 0)",
    );
    let counts = fx
        .apply(&[fx.delta(
            "t",
            &[
                (ints(&[1, 10, 0]), -1),
                (ints(&[1, 20, 0]), 1),
                (ints(&[2, 20, 0]), -1),
                (ints(&[2, 10, 0]), 1),
                (ints(&[3, 30, 0]), -1),
                (ints(&[3, 30, 5]), 1),
            ],
        )])
        .unwrap();
    let expected = IngestCounts {
        inserted: 2,
        updated: 1,
        deleted: 2,
    };
    assert_eq!(counts, expected);
    let rows = [ints(&[1, 20, 0]), ints(&[2, 10, 0]), ints(&[3, 30, 5])];
    assert_eq!(fx.rows("t"), zset(&rows.map(|row| (row, 1))));

    // The unique index finds the rows under their new keys.
    let mut sql = SqlSession::new(Arc::clone(&fx));
    let SqlResult::Query { rows, .. } = sql.execute("SELECT id FROM t WHERE slot = 10").unwrap()
    else {
        panic!("not a query result")
    };
    assert_eq!(rows, vec![vec![int(2)]]);
}

#[test]
fn every_conflict_kind_reports_the_current_row() {
    let fx = TestDb::new("kinds");
    fx.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, slot BIGINT, n BIGINT);
         CREATE UNIQUE INDEX t_slot ON t (slot);
         INSERT INTO t VALUES (1, 10, 0), (2, 20, 0);
         CREATE TABLE bag (n BIGINT);
         INSERT INTO bag VALUES (5), (5)",
    );
    let before = (fx.rows("t"), fx.rows("bag"));
    let conflict = |relation: &str, kind, expected: Option<&[i64]>, current: Option<&[i64]>| {
        let row = |values: &[i64]| values_to_tuple(&ints(values));
        RowConflict {
            relation: relation.into(),
            kind,
            expected: expected.map(row),
            current: current.map(row),
        }
    };
    let mut txn = fx.begin_owned_txn();
    let found = conflicts(txn.apply_zset(&[
        fx.delta(
            "t",
            &[
                // One edit of a row that changed is one conflict.
                (ints(&[1, 10, 7]), -1),
                (ints(&[1, 10, 8]), 1),
                (ints(&[2, 99, 1]), 1),
                (ints(&[3, 30, 0]), -1),
                (ints(&[4, 20, 0]), 1),
            ],
        ),
        fx.delta("bag", &[(ints(&[5]), -3), (ints(&[6]), -2)]),
    ]));
    let expected = [
        conflict(
            "t",
            ConflictKind::RowChanged,
            Some(&[1, 10, 7]),
            Some(&[1, 10, 0]),
        ),
        conflict("t", ConflictKind::RowMissing, Some(&[3, 30, 0]), None),
        conflict("t", ConflictKind::KeyExists, None, Some(&[2, 20, 0])),
        conflict(
            "t",
            ConflictKind::UniqueTaken("t_slot".into()),
            None,
            Some(&[2, 20, 0]),
        ),
        conflict("bag", ConflictKind::TooFewCopies, Some(&[5]), Some(&[5])),
        conflict("bag", ConflictKind::RowMissing, Some(&[6]), None),
    ];
    assert_eq!(found, expected);

    // The transaction goes on as if the call had not happened, and sees its own writes.
    assert_eq!((rows(&txn, "t"), rows(&txn, "bag")), before);
    let insert = [fx.delta("t", &[(ints(&[3, 30, 0]), 1)])];
    txn.apply_zset(&insert).unwrap();
    assert_eq!(conflicts(txn.apply_zset(&insert)).len(), 2);
    txn.apply_zset(&[fx.delta("t", &[(ints(&[3, 30, 0]), -1), (ints(&[3, 31, 1]), 1)])])
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(fx.rows("t").weight(&values_to_tuple(&ints(&[3, 31, 1]))), 1);
}

#[test]
fn conflicts_are_counted_beyond_the_reported_ones() {
    let fx = TestDb::new("many_conflicts");
    fx.sql("CREATE TABLE t (id BIGINT PRIMARY KEY)");
    let missing: Vec<_> = (0..250).map(|id| (ints(&[id]), -1)).collect();
    let mut txn = fx.begin_owned_txn();
    let read_ts = txn.read_ts();
    match txn.apply_zset(&[fx.delta("t", &missing)]) {
        Err(Error::IngestConflict {
            read_ts: at,
            total,
            rows,
        }) => assert_eq!((at, total, rows.len()), (read_ts, 250, 100)),
        other => panic!("{other:?}"),
    }
}

#[test]
fn concurrent_writers_cause_write_conflicts_not_ingest_conflicts() {
    let fx = TestDb::new("concurrent");
    fx.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT); INSERT INTO t VALUES (1, 0), (2, 0)");
    let table = fx.table_id("t").unwrap();
    let mut late = fx.begin_owned_txn();
    let mut blocked = fx.begin_owned_txn();
    fx.sql("UPDATE t SET n = 1 WHERE id = 2; INSERT INTO t VALUES (3, 0)");

    // Nothing was written yet, so the transaction stays usable.
    let taken = late.apply_zset(&[fx.delta("t", &[(ints(&[3, 9]), 1)])]);
    assert!(
        matches!(taken, Err(Error::WriteConflict { .. })),
        "{taken:?}"
    );
    assert_eq!(rows(&late, "t").len(), 2);

    // Here the first deletion has already happened.
    let both = [fx.delta("t", &[(ints(&[1, 0]), -1), (ints(&[2, 0]), -1)])];
    let failed = blocked.apply_zset(&both);
    assert!(
        matches!(failed, Err(Error::WriteConflict { .. })),
        "{failed:?}"
    );
    assert!(matches!(
        blocked.insert(table, ints(&[8, 8])),
        Err(Error::TxnNeedsAbort(_))
    ));
    assert!(matches!(blocked.commit(), Err(Error::TxnNeedsAbort(_))));

    // A new snapshot shows the real conflict.
    let found = conflicts(fx.apply(&both));
    assert_eq!(found[0].kind, ConflictKind::RowChanged);
    let expected = [ints(&[1, 0]), ints(&[2, 1]), ints(&[3, 0])];
    assert_eq!(fx.rows("t"), zset(&expected.map(|row| (row, 1))));
}

#[test]
fn malformed_deltas_are_rejected_before_any_write() {
    let mut config = config();
    config.ingest = IngestConfig {
        max_rows_per_txn: 10,
    };
    let fx = TestDb::with_config("malformed", config);
    fx.sql(
        "CREATE TABLE bag (n BIGINT NOT NULL, s VARCHAR);
         CREATE TABLE keyed (id BIGINT PRIMARY KEY, s VARCHAR UNIQUE);
         INSERT INTO keyed VALUES (1, 'a')",
    );
    let bag = |n: i64| vec![int(n), Value::Null];
    let mut txn = fx.begin_owned_txn();
    let mut reject = |delta: &[IngestDelta], reason: &str| {
        let actual = rejection(txn.apply_zset(delta));
        assert!(actual.contains(reason), "{actual}");
    };

    reject(
        &[fx.delta("bag", &[(bag(1), i64::MAX), (bag(1), 1)])],
        "overflow",
    );
    reject(
        &[fx.delta("bag", &[(bag(1), i64::MIN), (bag(1), -1)])],
        "overflow",
    );
    reject(
        &[fx.delta("bag", &[(bag(1), i64::MIN)])],
        "more than 10 rows",
    );
    reject(
        &[fx.delta("bag", &[(bag(1), 1_000_000_000)])],
        "more than 10 rows",
    );
    let (six, five) = ((bag(1), 6), (vec![int(5), text("k")], 1));
    let keyed: Vec<_> = (5..10)
        .map(|id| {
            (
                vec![int(id), five.0[1].clone()],
                if id == 5 { 1 } else { -1 },
            )
        })
        .collect();
    reject(
        &[fx.delta("bag", &[six]), fx.delta("keyed", &keyed)],
        "more than 10 rows",
    );

    let twice = fx.delta("bag", &[(bag(1), 1)]);
    reject(&[twice.clone(), twice.clone()], "two deltas");
    reject(&[fx.delta("keyed", &[(bag(1), 2)])], "weight above 1");
    reject(&[fx.delta("keyed", &[(bag(1), -2)])], "weight above 1");
    let same_key = [(vec![int(7), text("x")], 1), (vec![int(7), text("y")], 1)];
    reject(&[fx.delta("keyed", &same_key)], "keyed_pkey");
    let same_text = [(vec![int(7), text("x")], 1), (vec![int(8), text("x")], 1)];
    reject(&[fx.delta("keyed", &same_text)], "two inserted rows");

    let shaped = |columns: Vec<(&str, DataType, Value)>| {
        let schema = fdb::exec::batch::arrow_schema_from_types(
            &columns
                .iter()
                .map(|(n, t, _)| (*n, *t, true))
                .collect::<Vec<_>>(),
        );
        let row = columns.into_iter().map(|(_, _, v)| v).collect();
        IngestDelta {
            target: fx.ingest_target("bag").unwrap(),
            rows: ExecBatch::new(rows_to_record_batch(&schema, &[row]).unwrap()),
        }
    };
    let n = ("n", DataType::Int64, int(1));
    reject(&[shaped(vec![n.clone()])], "1 columns");
    reject(
        &[shaped(vec![n.clone(), ("t", DataType::VarChar, text("a"))])],
        "column 't'",
    );
    reject(
        &[shaped(vec![n.clone(), ("s", DataType::Int64, int(1))])],
        "column 's'",
    );
    let mut unweighted_row = shaped(vec![n, ("s", DataType::VarChar, text("a"))]);
    unweighted_row.rows.weights = Some(Int64Array::from(vec![None]));
    reject(&[unweighted_row], "no weight");

    // Constraint errors keep their types, also for rows that would cancel out.
    let null = shaped(vec![
        ("n", DataType::Int64, Value::Null),
        ("s", DataType::VarChar, text("a")),
    ]);
    let result = txn.apply_zset(&[null]);
    assert!(
        matches!(result, Err(Error::NotNullViolation { .. })),
        "{result:?}"
    );
    let long = vec![int(2), text(&"k".repeat(20_000))];
    let result = txn.apply_zset(&[
        fx.delta("bag", &[(bag(1), 1)]),
        fx.delta("keyed", &[(long, 1)]),
    ]);
    assert!(
        matches!(result, Err(Error::IndexKeyTooLarge { .. })),
        "{result:?}"
    );

    // The limit is inclusive, and none of the failures left a trace.
    assert_eq!(
        txn.apply_zset(&[fx.delta("bag", &[(bag(1), 10)])])
            .unwrap()
            .inserted,
        10
    );
    assert_eq!(txn.apply_zset(&[]).unwrap(), IngestCounts::default());
    txn.commit().unwrap();
    assert_eq!(fx.rows("bag").total_weight(), 10);
    assert_eq!(fx.rows("keyed").len(), 1);
}

#[test]
fn batches_without_weights_insert_each_row() {
    let fx = TestDb::new("unweighted");
    fx.sql("CREATE TABLE t (n BIGINT)");
    let mut delta = fx.delta("t", &[(ints(&[1]), 1), (ints(&[1]), 1), (ints(&[2]), 1)]);
    delta.rows.weights = None;
    assert_eq!(fx.apply(&[delta]).unwrap().inserted, 3);
    assert_eq!(fx.rows("t"), zset(&[(ints(&[1]), 2), (ints(&[2]), 1)]));
}

#[test]
fn tables_of_one_call_change_together_in_any_order() {
    let fx = TestDb::new("tables");
    fx.sql("CREATE TABLE x (n BIGINT); CREATE TABLE y (id BIGINT PRIMARY KEY)");
    let x = fx.delta("x", &[(ints(&[1]), 2)]);
    let y = fx.delta("y", &[(ints(&[1]), 1)]);
    let missing = fx.delta("y", &[(ints(&[5]), -1)]);
    for delta in [[x.clone(), missing.clone()], [missing, x.clone()]] {
        assert_eq!(conflicts(fx.apply(&delta)).len(), 1);
        assert!(fx.rows("x").is_empty() && fx.rows("y").is_empty());
    }
    fx.apply(&[y.clone(), x.clone()]).unwrap();
    let undo_x = fx.delta("x", &[(ints(&[1]), -2)]);
    let undo_y = fx.delta("y", &[(ints(&[1]), -1)]);
    fx.apply(&[undo_x, undo_y]).unwrap();
    assert!(fx.rows("x").is_empty() && fx.rows("y").is_empty());
    fx.apply(&[x, y]).unwrap();
    assert_eq!((fx.rows("x").total_weight(), fx.rows("y").len()), (2, 1));
}

#[test]
fn schema_changes_invalidate_targets() {
    let fx = TestDb::new("stale");
    fx.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT); INSERT INTO t VALUES (1, 1)");
    let changes = [
        "ALTER TABLE t ADD COLUMN extra BIGINT DEFAULT 7",
        "CREATE INDEX t_n ON t (n)",
        "DROP INDEX t_n",
        "ALTER TABLE t RENAME TO u; ALTER TABLE u RENAME TO t",
        "DROP TABLE t; CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT)",
    ];
    for change in changes {
        let stale = fx.delta("t", &[]);
        fx.apply(std::slice::from_ref(&stale)).unwrap();
        fx.sql(change);
        assert!(is_stale(fx.apply(&[stale])), "{change}");
    }

    // Truncating keeps the schema and the indexes.
    let kept = fx.delta("t", &[(ints(&[4, 4]), 1)]);
    fx.sql("TRUNCATE TABLE t");
    fx.apply(&[kept]).unwrap();
    assert_eq!(fx.rows("t").len(), 1);
}

#[test]
fn only_permanent_tables_are_targets() {
    let fx = TestDb::new("targets");
    let mut session = SqlSession::new(Arc::clone(&fx));
    session
        .execute_batch(
            "CREATE TABLE t (id BIGINT PRIMARY KEY);
             CREATE VIEW plain AS SELECT id FROM t;
             CREATE MATERIALIZED VIEW stored AS SELECT id FROM t;
             CREATE TEMP TABLE own (id BIGINT)",
        )
        .unwrap();
    for view in ["plain", "stored"] {
        let err = fx.ingest_target(view).unwrap_err();
        assert!(matches!(err, Error::IngestTargetInvalid(_)), "{err}");
    }
    for name in ["own", "nothing"] {
        let err = fx.ingest_target(name).unwrap_err();
        assert!(matches!(err, Error::TableNotFound(_)), "{err}");
    }
}

#[test]
fn a_column_added_during_a_call_is_never_reported_as_a_conflict() {
    const ROWS: i64 = 300;
    let fx = TestDb::new("add_column");
    let (mut applied, mut stale) = (0, 0);
    for run in 0..6 {
        let name = format!("t{run}");
        fx.sql(&format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, n BIGINT)"
        ));
        let table = fx.table_id(&name).unwrap();
        // Even IDs are updated in place, odd ones move on to a new ID.
        let id = |i: i64, round: i64| if i % 2 == 0 { i } else { i + round * ROWS };
        let load: Vec<_> = (0..ROWS).map(|i| (ints(&[id(i, 0), 0]), 1)).collect();
        fx.apply(&[fx.delta(&name, &load)]).unwrap();

        let done = AtomicBool::new(false);
        let mut round = 0;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for i in 0..12 {
                    let column = ColumnDef::new(format!("c{i}"), DataType::Int64, true);
                    fx.alter_table_add_column(table, column).unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                done.store(true, Ordering::Release);
            });
            // The last call starts after the last column was added, so it succeeds.
            let mut last = false;
            while !last {
                last = done.load(Ordering::Acquire);
                // Take the target first: the rows then have its columns or more.
                let target = fx.ingest_target(&name).unwrap();
                let schema = fx.table_schema(table).unwrap();
                let row = |i: i64, round: i64| {
                    let mut row = ints(&[id(i, round), round]);
                    row.resize(schema.columns.len(), Value::Null);
                    row
                };
                let (rows, weights): (Vec<_>, Vec<_>) = (0..ROWS)
                    .flat_map(|i| [(row(i, round), -1), (row(i, round + 1), 1)])
                    .unzip();
                let batch = rows_to_record_batch(&schema.to_arrow_schema(None, false), &rows);
                let rows = ExecBatch::with_weights(batch.unwrap(), weights.into()).unwrap();
                match fx.apply(&[IngestDelta { target, rows }]) {
                    Ok(counts) => {
                        assert_eq!((counts.updated, counts.inserted), (150, 150));
                        applied += 1;
                        round += 1;
                    }
                    Err(Error::IngestTargetInvalid(_)) => stale += 1,
                    Err(err) => panic!("run {run}, round {round}: {err}"),
                }
            }
        });
        let rows = fx.rows(&name);
        assert_eq!(rows.total_weight(), ROWS);
        assert!(rows.iter().all(|(row, _)| row[1].0 == int(round)));
    }
    println!("applied {applied}, stale {stale}");
    assert!(applied > 0 && stale > 0);
}

#[test]
fn views_and_later_snapshots_see_an_ingested_commit() {
    let fx = TestDb::new("views");
    fx.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT);
         INSERT INTO t VALUES (1, 10), (2, 20);
         CREATE MATERIALIZED VIEW total AS SELECT SUM(n) AS n, COUNT(*) AS rows FROM t",
    );
    let changes = [
        (ints(&[1, 10]), -1),
        (ints(&[1, 11]), 1),
        (ints(&[2, 20]), -1),
        (ints(&[3, 30]), 1),
    ];
    fx.apply(&[fx.delta("t", &changes)]).unwrap();
    let mut sql = SqlSession::new(Arc::clone(&fx));
    let SqlResult::Query { rows, .. } = sql.execute("SELECT n, rows FROM total").unwrap() else {
        panic!("not a query result")
    };
    assert_eq!(rows, vec![ints(&[41, 2])]);
}

#[test]
fn input_that_exceeds_the_memory_limit_fails_cleanly() {
    let mut config = config();
    config.exec.memory_limit_bytes = 16 << 20;
    let fx = TestDb::with_config("memory", config);
    fx.sql("CREATE TABLE t (n BIGINT, s VARCHAR)");
    let wide: Vec<_> = (0..20_000)
        .map(|n| (vec![int(n), text(&"w".repeat(1000))], 1))
        .collect();
    let used = fx.memory_manager().used_bytes();
    let mut txn = fx.begin_owned_txn();
    let result = txn.apply_zset(&[fx.delta("t", &wide)]);
    assert!(
        matches!(result, Err(Error::MemoryLimitExceeded { .. })),
        "{result:?}"
    );
    assert_eq!(fx.memory_manager().used_bytes(), used);
    txn.apply_zset(&[fx.delta("t", &wide[..100])]).unwrap();
    txn.commit().unwrap();
    assert_eq!(fx.memory_manager().used_bytes(), used);
    assert_eq!(fx.rows("t").total_weight(), 100);
}
