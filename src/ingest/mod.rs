//! Apply signed Z-set deltas to tables as part of an ordinary transaction.
//!
//! [`OwnedTransaction::apply_zset`] changes each target by exactly the given delta, or changes
//! nothing. `apply.rs` folds and checks the input, finds all conflicts and then writes with the
//! row operations every other writer uses. `locate.rs` finds the stored rows a delta retracts.
//! `view.rs` turns the rows of a view into rows of its table. It also applies the rights of a user,
//! for whom every relation is such a view.
//!
//! [`IngestStream`] numbers the deltas of one application and applies each once. `positions.rs`
//! stores the last number in the transaction that writes the rows.
//!
//! `frame.rs` encodes everything that crosses a process boundary: pushed deltas, and the snapshot
//! and commits that one database copies from another.
//!
//! A subscription copies tables of another database. `source.rs` is what it needs from that
//! database, `subscriber.rs` creates, continues and drops subscriptions, `follow.rs` applies the
//! later commits of the source, and `subscription.rs` is their catalog entry.

mod apply;
mod ddl;
pub(crate) mod follow;
mod frame;
mod locate;
pub(crate) mod positions;
mod retry;
mod source;
mod stream;
pub(crate) mod subscriber;
pub(crate) mod subscription;
mod view;

pub use follow::{
    StepOutcome, Subscription, SubscriptionActivity, SubscriptionStatus, SubscriptionWorker,
};
pub use frame::{
    CommitPart, FRAME_HEADER_LEN, Frame, FrameDecoder, FrameEntry, PushBatch, PushDelta,
    RelationShape, encode_commit, encode_snapshot_rows, frame_len,
};
pub use source::{
    DatabaseSource, ReplicationSource, SnapshotEvent, SourceEvent, SourceIdentity, SourceSlotState,
};
pub use stream::{IngestPosition, IngestStream, IngestStreamInfo, PushOutcome};
pub use subscriber::{AbandonedSlot, OnDrop, SubscriptionOptions};
pub use subscription::{
    RelationId, RelationMapping, ReplicationScope, SubscriptionEntry, SubscriptionState,
};

use std::sync::Arc;

use arrow_schema::SchemaRef;

use crate::db::{Database, OwnedTransaction};
pub use crate::error::{ConflictKind, RowConflict};
use crate::error::{Error, Result};
use crate::exec::ExecBatch;
use crate::rights::{RightsStamp, WriteAccess};
use crate::types::{IndexDef, IndexId, TableId, TableSchema, Value, Weight};
pub(crate) use apply::ApplyContext;
use apply::{TargetInput, TargetRows};
use view::{ResolvedView, ViewTarget};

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

/// A table or view that deltas can be applied to, as it was when [`Database::ingest_target`]
/// resolved it.
///
/// `ADD COLUMN`, a rename and a created or dropped index make it stale, for a view also a created
/// or dropped trigger and a view that was dropped. Applying to a stale target fails with
/// [`Error::IngestTargetInvalid`]. Resolve it again then.
///
/// A target from [`SqlSession::ingest_target`](crate::SqlSession::ingest_target) belongs to the
/// user of the session. It contains only what this user reads, fails the same way for anybody else
/// and becomes stale once the rights of this user change. A target through a view that a user
/// created also does if the rights of the creator change, because the view writes with them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestTarget {
    db_instance_id: u64,
    relation: String,
    schema: SchemaRef,
    /// The table that is written. For a view, the one it reads.
    table: String,
    table_id: TableId,
    schema_version: u32,
    index_ids: Vec<IndexId>,
    view: Option<Arc<ViewTarget>>,
}

impl IngestTarget {
    /// The name the target was resolved from.
    pub fn relation(&self) -> &str {
        &self.relation
    }

    /// The columns that the rows of a delta must have.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Returns `true` if this target still matches `db`'s current catalog, indexes, views,
    /// and (when user-scoped) rights.
    ///
    /// For a [`SqlSession`](crate::SqlSession) that may switch users or have an open
    /// transaction, prefer [`SqlSession::is_ingest_target_valid`](crate::SqlSession::is_ingest_target_valid).
    pub fn is_valid(&self, db: &Database) -> bool {
        self.check(db, u64::MAX).is_ok()
    }

    /// The user that the target belongs to.
    pub(crate) fn stamp(&self) -> Option<RightsStamp> {
        self.view.as_ref()?.user
    }

    pub(crate) fn is_valid_at(&self, db: &Database, read_ts: u64) -> bool {
        self.check(db, read_ts).is_ok()
    }

    /// The current schema and indexes of the table, if they are still those the target was
    /// resolved with. A transaction that reads the state at `read_ts` gets the indexes for it.
    fn check(&self, db: &Database, read_ts: u64) -> Result<(TableSchema, Vec<IndexDef>)> {
        if self.db_instance_id != db.instance_id() {
            return Err(Error::IngestTargetInvalid(format!(
                "target '{}' belongs to another database instance",
                self.relation
            )));
        }
        if let Some(view) = &self.view {
            view.check(db)?;
        }
        let stale =
            |change: &str| Error::IngestTargetInvalid(format!("table '{}' {change}", self.table));
        let missing = |err| match err {
            Error::TableIdNotFound(_) => stale("no longer exists"),
            err => err,
        };
        let schema = db.table_schema(self.table_id).map_err(missing)?;
        if schema.version != self.schema_version || schema.name != self.table {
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
        let at_snapshot = db
            .list_indexes_at(self.table_id, read_ts)
            .map_err(missing)?;
        // A view may identify its rows by this index.
        if self.view.is_some() && at_snapshot != indexes {
            return Err(stale(
                "has a unique index that is newer than the transaction",
            ));
        }
        Ok((schema, at_snapshot))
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

/// Signed row changes for one target supplied directly as `(row, weight)` slices without
/// constructing an Arrow `RecordBatch`.
#[derive(Debug, Clone, Copy)]
pub struct IngestRowsDelta<'a> {
    pub target: &'a IngestTarget,
    /// Each row must have the exact column count and types of `target.schema()`.
    /// Zero-weight entries are ignored after validation; duplicate rows fold by summing weights.
    pub rows: &'a [(Vec<Value>, Weight)],
}

/// Row operations performed by [`OwnedTransaction::apply_zset`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestCounts {
    pub inserted: u64,
    /// Rows changed in place, each from one retraction and one insertion.
    pub updated: u64,
    pub deleted: u64,
}

impl Database {
    /// Resolve a permanent table or a view by name as a target for
    /// [`OwnedTransaction::apply_zset`].
    ///
    /// An ordinary or materialized view qualifies if it is a projection and filter of one table,
    /// directly or through other views, without `INSTEAD OF` triggers on any of them. It must
    /// also show what identifies a row: the primary key, all columns of a unique index over
    /// `NOT NULL` columns, or every column of the table. Fails with
    /// [`Error::IngestTargetInvalid`] and the reason otherwise.
    pub fn ingest_target(&self, relation: &str) -> Result<IngestTarget> {
        match self.table_id(relation) {
            Ok(table_id) => self.table_target(table_id),
            Err(Error::TableNotFound(_)) => self.resolved_target(relation, None),
            Err(err) => Err(err),
        }
    }

    /// The same for a user, which sees the relation as a view of what it reads.
    pub(crate) fn ingest_target_for(
        &self,
        relation: &str,
        access: &WriteAccess,
    ) -> Result<IngestTarget> {
        self.resolved_target(relation, Some(access))
    }

    fn resolved_target(
        &self,
        relation: &str,
        access: Option<&WriteAccess>,
    ) -> Result<IngestTarget> {
        let resolved = ViewTarget::resolve(self, relation, access)?;
        let ResolvedView {
            target,
            columns,
            table,
            indexes,
        } = resolved.ok_or_else(|| Error::TableNotFound(relation.into()))?;
        Ok(IngestTarget {
            db_instance_id: self.instance_id(),
            relation: relation.into(),
            schema: columns,
            table_id: table.table_id,
            schema_version: table.version,
            table: table.name,
            index_ids: indexes.iter().map(|index| index.index_id).collect(),
            view: Some(Arc::new(target)),
        })
    }

    /// A permanent table as a target.
    fn table_target(&self, table_id: TableId) -> Result<IngestTarget> {
        let table = self.table_schema(table_id)?;
        let indexes = self.list_indexes(table_id)?;
        Ok(IngestTarget {
            db_instance_id: self.instance_id(),
            relation: table.name.clone(),
            schema: table.to_arrow_schema(None, false),
            table_id,
            schema_version: table.version,
            table: table.name,
            index_ids: indexes.iter().map(|index| index.index_id).collect(),
            view: None,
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
    /// A delta for a view changes the rows of its table. A retraction and an insertion with the
    /// same key change one row, whose hidden columns keep their values. Every other inserted row
    /// gets the defaults of the hidden columns, **also if its key was changed**.
    ///
    /// Each table may appear once per call, also below a view. The call does not remember what it
    /// applied: calling it again applies the delta again.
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
        let context = ApplyContext::host(self.db());
        self.apply_zset_with(delta, context)
    }

    /// The same with the rights of a user.
    pub(crate) fn apply_zset_with(
        &mut self,
        delta: &[IngestDelta],
        context: ApplyContext,
    ) -> Result<IngestCounts> {
        self.ensure_active()?;
        self.write_statement(|txn| apply::apply(txn, &target_rows(delta), context))
    }

    /// Like [`Self::apply_zset`], taking row slices directly without constructing Arrow batches.
    pub fn apply_zset_rows(&mut self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts> {
        let context = ApplyContext::host(self.db());
        self.apply_zset_rows_with(delta, context)
    }

    /// The same with the rights of a user.
    pub(crate) fn apply_zset_rows_with(
        &mut self,
        delta: &[IngestRowsDelta<'_>],
        context: ApplyContext,
    ) -> Result<IngestCounts> {
        self.ensure_active()?;
        self.write_statement(|txn| apply::apply(txn, &target_row_slices(delta), context))
    }

    /// What [`Self::apply_zset_with`] would return, without writing.
    pub(crate) fn check_zset(
        &self,
        delta: &[IngestDelta],
        context: ApplyContext,
    ) -> Result<IngestCounts> {
        self.ensure_active()?;
        apply::check(self, &target_rows(delta), context)
    }

    /// What [`Self::apply_zset_rows`] would return, without writing.
    pub fn check_zset_rows(&self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts> {
        let context = ApplyContext::host(self.db());
        self.check_zset_rows_with(delta, context)
    }

    /// The same with the rights of a user.
    pub(crate) fn check_zset_rows_with(
        &self,
        delta: &[IngestRowsDelta<'_>],
        context: ApplyContext,
    ) -> Result<IngestCounts> {
        self.ensure_active()?;
        apply::check(self, &target_row_slices(delta), context)
    }
}

fn target_rows(delta: &[IngestDelta]) -> Vec<TargetRows<'_>> {
    let rows = delta.iter().map(|delta| TargetRows {
        target: &delta.target,
        input: TargetInput::Batches(std::slice::from_ref(&delta.rows)),
    });
    rows.collect()
}

fn target_row_slices<'a>(delta: &'a [IngestRowsDelta<'a>]) -> Vec<TargetRows<'a>> {
    delta
        .iter()
        .map(|delta| TargetRows {
            target: delta.target,
            input: TargetInput::Rows(delta.rows),
        })
        .collect()
}
