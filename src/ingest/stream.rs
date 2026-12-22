//! Numbered deltas that are applied once.

use std::sync::Arc;

use super::IngestDelta;
use super::positions::{Position, PositionValue, SUBSCRIPTION_PREFIX};
use crate::db::Database;
use crate::error::{Error, Result};

/// How far an ingest stream was applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestPosition {
    /// The number of the last applied batch, `0` if there is none.
    pub last_seq: u64,
    /// A commit by which that batch was applied. A CDC feed that has reached this timestamp
    /// contains the batch. It may be later than the commit of the batch if the database was
    /// reopened since.
    pub as_of_commit_ts: u64,
}

/// One stream in [`Database::list_ingest_streams`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestStreamInfo {
    pub name: String,
    /// How often the stream was opened.
    pub epoch: u64,
    pub position: IngestPosition,
}

/// The result of [`IngestStream::push`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    Applied {
        commit_ts: u64,
    },
    /// An earlier push applied this number. The rows of this call were not looked at.
    AlreadyApplied {
        as_of_commit_ts: u64,
    },
}

/// The only valid handle of a named stream of deltas. See [`Database::open_ingest_stream`].
pub struct IngestStream {
    db: Arc<Database>,
    name: String,
    epoch: u64,
    position: Arc<Position>,
}

impl From<PositionValue> for IngestPosition {
    fn from(value: PositionValue) -> Self {
        Self {
            last_seq: value.number,
            as_of_commit_ts: value.as_of_commit_ts,
        }
    }
}

impl Database {
    /// Open the stream `name`, or create it. Every application instance needs its own name.
    ///
    /// All earlier handles of the stream become invalid, also those of a process that crashed or
    /// hangs. They fail with [`Error::IngestStreamFenced`].
    ///
    /// ```
    /// # let dir = std::env::temp_dir().join(format!("fdb_doc_stream_{}", std::process::id()));
    /// # let _ = std::fs::remove_dir_all(&dir);
    /// use std::sync::Arc;
    /// use fdb::exec::batch::rows_to_record_batch;
    /// use fdb::{Database, DbConfig, ExecBatch, IngestDelta, PushOutcome, SqlSession, Value};
    ///
    /// let db = Arc::new(Database::open(&dir, DbConfig::default())?);
    /// SqlSession::new(Arc::clone(&db)).execute("CREATE TABLE events (id BIGINT NOT NULL)")?;
    /// let schema = db.table_schema(db.table_id("events")?)?.to_arrow_schema(None, false);
    /// let rows = rows_to_record_batch(&schema, &[vec![Value::Int64(1)]])?;
    /// let batch = [IngestDelta {
    ///     target: db.ingest_target("events")?,
    ///     rows: ExecBatch::new(rows),
    /// }];
    ///
    /// let mut stream = db.open_ingest_stream("sensor-7")?;
    /// let PushOutcome::Applied { commit_ts } = stream.push(1, &batch)? else {
    ///     unreachable!()
    /// };
    /// // Sending it again, for example after a timeout, changes nothing.
    /// let again = stream.push(1, &batch)?;
    /// assert_eq!(again, PushOutcome::AlreadyApplied { as_of_commit_ts: commit_ts });
    /// # drop(stream);
    /// # drop(db);
    /// # std::fs::remove_dir_all(&dir)?;
    /// # Ok::<(), fdb::Error>(())
    /// ```
    pub fn open_ingest_stream(self: &Arc<Self>, name: &str) -> Result<IngestStream> {
        if name.starts_with(SUBSCRIPTION_PREFIX) {
            return Err(Error::Unsupported(
                "a stream name must not start with a NUL character".into(),
            ));
        }
        let (position, epoch) = self.open_position(name)?;
        Ok(IngestStream {
            db: Arc::clone(self),
            name: name.into(),
            epoch,
            position,
        })
    }

    /// Forget a stream and its position. Returns `false` if it does not exist. A stream that is
    /// opened with this name later starts at number 1 again.
    pub fn drop_ingest_stream(&self, name: &str) -> Result<bool> {
        if name.starts_with(SUBSCRIPTION_PREFIX) {
            return Ok(false);
        }
        self.drop_position(name)
    }

    /// All ingest streams, ordered by name.
    pub fn list_ingest_streams(&self) -> Result<Vec<IngestStreamInfo>> {
        let positions = self.list_positions(|name| !name.starts_with(SUBSCRIPTION_PREFIX))?;
        Ok(positions
            .into_iter()
            .map(|(name, value)| IngestStreamInfo {
                name,
                epoch: value.epoch,
                position: value.into(),
            })
            .collect())
    }
}

impl IngestStream {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The last applied number, and a commit by which it was applied.
    pub fn position(&self) -> Result<IngestPosition> {
        Ok(self.own(self.position.get()?)?.into())
    }

    /// The value, if this handle still owns the stream.
    fn own(&self, value: Option<PositionValue>) -> Result<PositionValue> {
        value
            .filter(|value| value.epoch == self.epoch)
            .ok_or_else(|| Error::IngestStreamFenced(self.name.clone()))
    }

    /// Apply batch number `seq` in a transaction of its own, unless that happened before.
    ///
    /// Numbers start at 1 and have no gaps, otherwise the call fails with
    /// [`Error::IngestSequence`]. A batch that fails does not use up its number, for example after
    /// [`Error::IngestConflict`]. Push the corrected batch with the same number. A batch without
    /// any effect does use its number.
    ///
    /// The call retries conflicts with concurrent transactions, which takes up to 130 ms, and only
    /// then fails with [`Error::WriteConflict`].
    ///
    /// Two errors are different, because the batch may be stored:
    /// - After [`Error::CommittedWithDegradedCdc`] the batch is applied and its number is used.
    /// - After [`Error::CommitOutcomeUnknown`] every use of the stream fails with
    ///   [`Error::RecoveryRequired`]. Reopen the database and read [`Self::position`].
    ///
    /// With `sync_on_commit` off, a power loss can undo a batch that was reported as applied. Its
    /// number is free again then.
    pub fn push(&mut self, seq: u64, delta: &[IngestDelta]) -> Result<PushOutcome> {
        let mut as_of_commit_ts = 0;
        let committed = self.position.advance(&self.name, &self.db, |txn, value| {
            let value = self.own(value)?;
            if (1..=value.number).contains(&seq) {
                as_of_commit_ts = value.as_of_commit_ts;
                return Ok(None);
            }
            let expected = value.number + 1;
            if seq != expected {
                return Err(Error::IngestSequence { expected, got: seq });
            }
            txn.apply_zset(delta)?;
            Ok(Some(seq))
        })?;
        Ok(match committed {
            Some(commit_ts) => PushOutcome::Applied { commit_ts },
            None => PushOutcome::AlreadyApplied { as_of_commit_ts },
        })
    }
}
