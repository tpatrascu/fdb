//! Shared by the tests of ingestion and of views without a database. Each uses only a part.
#![allow(dead_code)]

pub mod crash_copy;
pub mod local_views;
pub mod source;
pub mod view_client;

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use arrow_array::Int64Array;
use crash_copy::crash_copy;
use fdb::dbsp::AbelianGroup;
use fdb::exec::batch::rows_to_record_batch;
use fdb::{
    ArrowZSetBatch, Database, DbConfig, Error, ExecBatch, IngestCounts, IngestDelta, IngestTarget,
    OwnedTransaction, Result, RowConflict, RowTuple, SqlResult, SqlSession, Value, ZSet,
    values_to_tuple,
};
use view_client::{Change, Rows};

pub struct TestDb {
    dir: PathBuf,
    db: Option<Arc<Database>>,
}

impl TestDb {
    pub fn new(name: &str) -> Self {
        Self::with_config(name, config())
    }

    pub fn with_config(name: &str, config: DbConfig) -> Self {
        let dir = std::env::temp_dir().join(format!("fdb_ingest_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Some(Arc::new(Database::open(&dir, config).unwrap()));
        Self { dir, db }
    }

    pub fn reopen(&mut self) {
        let db = Arc::into_inner(self.db.take().unwrap()).expect("database still shared");
        let config = db.config().clone();
        drop(db);
        self.db = Some(Arc::new(Database::open(&self.dir, config).unwrap()));
    }

    /// Open the files as a crash right now would leave them. This database stays open.
    pub fn crash(&self, name: &str) -> Self {
        let dir = self.crash_files(name);
        Self::open_files(dir, self.config().clone())
    }

    /// Copy the files for [`Self::open_files`].
    pub fn crash_files(&self, name: &str) -> PathBuf {
        let dir = self.dir.with_extension(name);
        let _ = std::fs::remove_dir_all(&dir);
        crash_copy(&self.dir, &dir);
        dir
    }

    pub fn open_files(dir: PathBuf, config: DbConfig) -> Self {
        let db = Some(Arc::new(Database::open(&dir, config).unwrap()));
        Self { dir, db }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn sql(&self, sql: &str) {
        SqlSession::new(Arc::clone(self))
            .execute_batch(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    pub fn delta(&self, table: &str, rows: &[(Vec<Value>, i64)]) -> IngestDelta {
        delta(self, table, rows)
    }

    /// Apply in a transaction of its own.
    pub fn apply(&self, delta: &[IngestDelta]) -> Result<IngestCounts> {
        let mut txn = self.begin_owned_txn();
        let counts = txn.apply_zset(delta)?;
        txn.commit()?;
        Ok(counts)
    }

    pub fn rows(&self, table: &str) -> ZSet<RowTuple> {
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

/// Whether the buffers of a batch contain `bytes` anywhere, also outside the values of its rows.
pub fn buffers_contain(batch: &ExecBatch, bytes: &[u8]) -> bool {
    let arrays = batch.batch.columns().iter();
    let mut parts: Vec<_> = arrays.map(|array| array.to_data()).collect();
    while let Some(part) = parts.pop() {
        for buffer in part.buffers() {
            let mut windows = buffer.windows(bytes.len());
            if windows.any(|window| window == bytes) {
                return true;
            }
        }
        parts.extend_from_slice(part.child_data());
    }
    false
}

pub fn config() -> DbConfig {
    DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    }
}

pub fn delta(db: &Database, table: &str, rows: &[(Vec<Value>, i64)]) -> IngestDelta {
    delta_for(&db.ingest_target(table).unwrap(), rows)
}

pub fn delta_for(target: &IngestTarget, rows: &[(Vec<Value>, i64)]) -> IngestDelta {
    let values: Vec<_> = rows.iter().map(|(row, _)| row.clone()).collect();
    let batch = rows_to_record_batch(target.schema(), &values).unwrap();
    let weights = Int64Array::from_iter_values(rows.iter().map(|(_, weight)| *weight));
    IngestDelta {
        target: target.clone(),
        rows: ExecBatch::with_weights(batch, weights).unwrap(),
    }
}

pub fn rows(txn: &OwnedTransaction, table: &str) -> ZSet<RowTuple> {
    let id = txn.db().table_id(table).unwrap();
    let mut rows = ZSet::new();
    for batch in txn.scan_all_arrow(id, None).unwrap() {
        let batch = ArrowZSetBatch::from_unweighted(batch.into_record_batch());
        rows.add_assign(&batch.to_zset().unwrap());
    }
    rows
}

pub fn zset(rows: &[(Vec<Value>, i64)]) -> ZSet<RowTuple> {
    ZSet::from_pairs(
        rows.iter()
            .map(|(row, weight)| (values_to_tuple(row), *weight)),
    )
}

pub fn int(value: i64) -> Value {
    Value::Int64(value)
}

pub fn text(value: &str) -> Value {
    Value::VarChar(value.into())
}

pub fn ints(values: &[i64]) -> Vec<Value> {
    values.iter().copied().map(int).collect()
}

pub fn conflicts(result: Result<IngestCounts>) -> Vec<RowConflict> {
    match result {
        Err(Error::IngestConflict { total, rows, .. }) => {
            assert_eq!(total, rows.len());
            rows
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
}

pub fn rejection(result: Result<IngestCounts>) -> String {
    match result {
        Err(Error::IngestRejected { reason, .. }) => reason,
        other => panic!("expected a rejection, got {other:?}"),
    }
}

pub fn is_stale(result: Result<IngestCounts>) -> bool {
    matches!(result, Err(Error::IngestTargetInvalid(_)))
}

/// A small generator with a fixed sequence for each seed.
pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        ((self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n as u64) as usize
    }

    pub fn pick<T: Clone>(&mut self, values: &[T]) -> T {
        values[self.below(values.len())].clone()
    }
}

pub fn query(db: &Arc<Database>, sql: &str) -> Vec<Vec<Value>> {
    match SqlSession::new(Arc::clone(db)).execute(sql) {
        Ok(SqlResult::Query { rows, .. }) => rows,
        other => panic!("{sql}: {other:?}"),
    }
}

/// The table of §2.1 of the specification.
pub const PRODUCTS: &str = "CREATE TABLE products (
        id     BIGINT PRIMARY KEY,
        name   VARCHAR NOT NULL,
        price  BIGINT NOT NULL,
        cost   BIGINT NOT NULL DEFAULT 0,
        listed BOOLEAN NOT NULL DEFAULT TRUE
    );
    INSERT INTO products VALUES (1, 'Pen', 20, 12, TRUE), (2, 'Ink', 30, 777, FALSE);";

/// A row of `SELECT id, name, price`.
pub fn product(id: i64, name: &str, price: i64) -> Vec<Value> {
    vec![int(id), text(name), int(price)]
}

/// A change of the displayed rows of `catalog`. Every value it writes is new.
pub fn random_change(rng: &mut Rng, client: usize, step: usize) -> Change {
    let marker = format!("c{client}-{step}");
    let fresh = 1_000_000 * (client as i64 + 1) + step as i64;
    let (action, choice) = (rng.below(8), rng.below(1000));
    let picked = OnceLock::new();
    Box::new(move |rows: &Rows| {
        let mut delta = Rows::new();
        if action == 0 {
            let id = if choice < 200 {
                choice as i64 % 40
            } else {
                fresh
            };
            let new = values_to_tuple(&product(id, &marker, 1));
            if !rows
                .iter()
                .any(|(row, weight)| weight > 0 && row[0] == new[0])
            {
                delta.insert(new, 1);
            }
            return delta;
        }
        // Later calls redo the edit for the same row, if it still exists.
        let id = picked.get_or_init(|| {
            let row = rows.iter().nth(choice % rows.len().max(1));
            row.map(|(row, _)| row[0].clone())
        });
        let old = rows
            .iter()
            .find(|(row, weight)| *weight > 0 && Some(&row[0]) == id.as_ref());
        let Some((old, _)) = old else {
            return delta;
        };
        delta.insert(old.clone(), -1);
        let mut new = old.clone();
        new[1].0 = text(&marker);
        match action {
            1 => return delta,
            2 => new[0].0 = int(fresh),
            _ => new[2].0 = int(step as i64),
        }
        delta.insert(new, 1);
        delta
    })
}
