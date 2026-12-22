//! Apply signed Z-set deltas to tables as part of an ordinary transaction.
//!
//! [`OwnedTransaction::apply_zset`] changes each target by exactly the given delta, or changes
//! nothing. `apply.rs` folds and checks the input, finds all conflicts and then writes with the
//! row operations every other writer uses. `locate.rs` finds the stored rows a delta retracts.
//!
//! [`IngestStream`] numbers the deltas of one application and applies each once. `positions.rs`
//! stores the last number in the transaction that writes the rows.

mod apply;
mod locate;
pub(crate) mod positions;
mod stream;

pub use stream::{IngestPosition, IngestStream, IngestStreamInfo, PushOutcome};

use std::fmt;

use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::ExecBatch;
use crate::types::{IndexDef, IndexId, RowTuple, TableId, TableSchema};

/// Conflicts that [`Error::IngestConflict`] describes in detail. It counts all of them.
pub const MAX_REPORTED_CONFLICTS: usize = 100;

/// Limits for [`OwnedTransaction::apply_zset`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestConfig {
    /// Most rows one call may insert and delete, counted as the sum of the absolute weights
    /// after equal rows were folded. `0` means no limit.
    pub max_rows_per_txn: usize,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_rows_per_txn: 8 * 1024 * 1024,
        }
    }
}

/// A table that deltas can be applied to, as it was when [`Database::ingest_target`] resolved it.
///
/// `ADD COLUMN`, a rename and a created or dropped index make it stale. Applying to a stale
/// target fails with [`Error::IngestTargetInvalid`]. Resolve it again then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestTarget {
    relation: String,
    table_id: TableId,
    schema_version: u32,
    index_ids: Vec<IndexId>,
}

impl IngestTarget {
    /// The name the target was resolved from.
    pub fn relation(&self) -> &str {
        &self.relation
    }

    /// The current schema and indexes, if they are still those the target was resolved with.
    fn check(&self, db: &Database) -> Result<(TableSchema, Vec<IndexDef>)> {
        let stale = |change: &str| {
            Error::IngestTargetInvalid(format!("table '{}' {change}", self.relation))
        };
        let missing = |err| match err {
            Error::TableIdNotFound(_) => stale("no longer exists"),
            err => err,
        };
        let schema = db.table_schema(self.table_id).map_err(missing)?;
        if schema.version != self.schema_version || schema.name != self.relation {
            return Err(stale("has a new schema"));
        }
        let indexes = db.list_indexes(self.table_id).map_err(missing)?;
        if !indexes
            .iter()
            .map(|i| i.index_id)
            .eq(self.index_ids.iter().copied())
        {
            return Err(stale("has other indexes"));
        }
        Ok((schema, indexes))
    }
}

/// Signed row changes for one target.
#[derive(Debug, Clone)]
pub struct IngestDelta {
    pub target: IngestTarget,
    /// The columns of the target in order, with matching names and types. Rows of a batch
    /// without weights count as `+1`.
    pub rows: ExecBatch,
}

/// Row operations performed by [`OwnedTransaction::apply_zset`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestCounts {
    pub inserted: u64,
    /// Rows changed in place, each from one retraction and one insertion.
    pub updated: u64,
    pub deleted: u64,
}

/// Why a row of a delta does not fit the current contents of its target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictKind {
    /// The key of a retracted row exists with other values.
    RowChanged,
    /// The retracted row does not exist.
    RowMissing,
    /// Fewer equal rows exist than the delta retracts.
    TooFewCopies,
    /// The primary key of an inserted row is taken.
    KeyExists,
    /// The named unique index already contains the key of an inserted row.
    UniqueTaken(String),
}

impl fmt::Display for ConflictKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RowChanged => write!(f, "a retracted row has other values now"),
            Self::RowMissing => write!(f, "a retracted row does not exist"),
            Self::TooFewCopies => write!(f, "fewer copies of a row exist than were retracted"),
            Self::KeyExists => write!(f, "the primary key of an inserted row is taken"),
            Self::UniqueTaken(index) => {
                write!(
                    f,
                    "unique index '{index}' contains the key of an inserted row"
                )
            }
        }
    }
}

/// One conflict of an [`Error::IngestConflict`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowConflict {
    pub relation: String,
    pub kind: ConflictKind,
    /// The retracted row. `None` if an inserted row caused the conflict.
    pub expected: Option<RowTuple>,
    /// The row that exists instead, or that holds the key of the inserted row.
    pub current: Option<RowTuple>,
}

impl Database {
    /// Resolve a permanent table by name as a target for [`OwnedTransaction::apply_zset`].
    /// Views are not supported.
    pub fn ingest_target(&self, relation: &str) -> Result<IngestTarget> {
        let table_id = match self.table_id(relation) {
            Err(Error::TableNotFound(_))
                if self.ordinary_view_id(relation).is_some()
                    || self.get_view(relation).is_some() =>
            {
                return Err(Error::IngestTargetInvalid(format!(
                    "'{relation}' is a view, only tables can be targets"
                )));
            }
            found => found?,
        };
        Ok(IngestTarget {
            relation: relation.into(),
            table_id,
            schema_version: self.table_schema_version(table_id)?,
            index_ids: self
                .list_indexes(table_id)?
                .iter()
                .map(|index| index.index_id)
                .collect(),
        })
    }
}

impl OwnedTransaction {
    /// Change every target by exactly its delta, or change nothing.
    ///
    /// A retraction names a row by its complete contents. All rows are located and all conflicts
    /// are found before the first write, so the transaction stays usable after
    /// [`Error::IngestConflict`] and [`Error::IngestRejected`]. An error after the first write
    /// makes it abort-only, as for a failed SQL statement.
    ///
    /// Each table may appear once per call. The call does not remember what it applied: calling
    /// it again applies the delta again.
    ///
    /// ```
    /// # let dir = std::env::temp_dir().join(format!("fdb_doc_ingest_{}", std::process::id()));
    /// # let _ = std::fs::remove_dir_all(&dir);
    /// use std::sync::Arc;
    /// use arrow_array::Int64Array;
    /// use fdb::exec::batch::rows_to_record_batch;
    /// use fdb::{Database, DbConfig, ExecBatch, IngestDelta, SqlSession, Value};
    ///
    /// let db = Arc::new(Database::open(&dir, DbConfig::default())?);
    /// let mut sql = SqlSession::new(Arc::clone(&db));
    /// sql.execute("CREATE TABLE products (id BIGINT PRIMARY KEY, price BIGINT NOT NULL)")?;
    /// sql.execute("INSERT INTO products VALUES (1, 20)")?;
    ///
    /// let schema = db.table_schema(db.table_id("products")?)?.to_arrow_schema(None, false);
    /// let rows = [
    ///     vec![Value::Int64(1), Value::Int64(20)],
    ///     vec![Value::Int64(1), Value::Int64(25)],
    /// ];
    /// let batch = rows_to_record_batch(&schema, &rows)?;
    /// let mut txn = db.begin_owned_txn();
    /// let counts = txn.apply_zset(&[IngestDelta {
    ///     target: db.ingest_target("products")?,
    ///     rows: ExecBatch::with_weights(batch, Int64Array::from(vec![-1, 1]))?,
    /// }])?;
    /// txn.commit()?;
    /// assert_eq!(counts.updated, 1);
    /// # drop(sql);
    /// # drop(db);
    /// # std::fs::remove_dir_all(&dir)?;
    /// # Ok::<(), fdb::Error>(())
    /// ```
    pub fn apply_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts> {
        self.ensure_active()?;
        self.write_statement(|txn| apply::apply(txn, delta))
    }
}
