//! Following the contents of a materialized view with the rights of a session.
//!
//! A view contains what its creator reads. Another user may follow it if it reads exactly the same
//! of every source, so that a host can share one view between several users. Whether it may read the
//! view with SQL does not matter.
//!
//! **Nothing arrives after a change of rights has returned that takes this away.** Two things
//! ensure this:
//! - Every call checks the rights after it has read something and before it returns it. This also
//!   covers a change while the reader is opened, and rows that a host reads only later.
//! - The change ends the subscriptions of the users that it affects, which wakes a waiting reader
//!   and frees what is queued for it. The new rights are in effect before it looks for them. So a
//!   reader that it does not find fails its own check.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use arrow_schema::SchemaRef;

use crate::cdc::{CdcBatch, CdcEntry, CdcReader};
use crate::db::Database;
use crate::dbsp::view::{MaterializedView, ViewCdcSubscription};
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::spill::spine::OwnedSpineScanCursor;
use crate::exec::spill::{ReservationKind, SpineSnapshot};
use crate::rights::{Caller, SameReads, UserErrors};
use crate::types::UserId;

/// The changes of a materialized view, see
/// [`SqlSession::open_view_cdc_reader`](crate::SqlSession::open_view_cdc_reader) and
/// [`SqlSession::open_view_cdc_reader_with_snapshot`](crate::SqlSession::open_view_cdc_reader_with_snapshot).
///
/// It does not depend on the session: it keeps the user that the session had, and goes on after the
/// token of the session was cancelled. It keeps the database open, and the view from
/// [expiring](Database::set_view_ttl).
pub struct ViewReader {
    changes: CdcReader,
    access: Arc<Access>,
}

/// What one commit changed in a view.
pub struct ViewChange {
    pub commit_ts: u64,
    pub rows: ViewRows,
}

/// Rows of a materialized view with their weights: its contents, or how a commit changed them.
/// They are read on demand, and only as long as the user keeps its rights.
pub struct ViewRows {
    snapshot: SpineSnapshot,
    /// Unset before the first batch.
    cursor: Option<OwnedSpineScanCursor>,
    failed: bool,
    access: Arc<Access>,
}

/// Who reads which view.
struct Access {
    db: Arc<Database>,
    view: String,
    registration_id: u64,
    /// `None` for the host.
    user: Option<(SameReads, UserErrors)>,
}

impl Access {
    fn clear_error(&self) {
        if let Some((_, errors)) = &self.user {
            errors.clear();
        }
    }

    /// Fail if nobody may read the view anymore, or not this user.
    fn check(&self) -> Result<()> {
        (self.db).check_view_not_revoked(&self.view, self.registration_id)?;
        match &self.user {
            Some((same, _)) => same.check(&self.db, &self.view),
            None => Ok(()),
        }
    }

    /// What a public method returns. An error could quote a row, so the rights count for it too.
    fn returned<T>(&self, result: Result<T>) -> Result<T> {
        let result = self.check().and(result);
        match &self.user {
            Some((_, errors)) => errors.convert(&self.db, result),
            None => result,
        }
    }
}

/// Subscribe to `view` and take its contents at the same commit. With a user, `errors` is set.
pub(super) fn open_with_rows(
    db: &Arc<Database>,
    view: &str,
    caller: Option<Caller<'_>>,
    errors: Option<UserErrors>,
) -> Result<(ViewReader, ViewRows)> {
    let (reader, snapshot) = open_as(db, view, caller, errors, |view, user| {
        view.open_cdc_subscription_with_snapshot(user)
    })?;
    let rows = ViewRows::new(snapshot, &reader.access);
    Ok((reader, rows))
}

/// Subscribe to `view` without its contents. With a user, `errors` is set.
pub(super) fn open(
    db: &Arc<Database>,
    view: &str,
    caller: Option<Caller<'_>>,
    errors: Option<UserErrors>,
) -> Result<ViewReader> {
    let subscribe = |view: &MaterializedView, user| Ok((view.open_cdc_subscription(user)?, ()));
    open_as(db, view, caller, errors, subscribe).map(|(reader, ())| reader)
}

/// Check the rights around `subscribe`, which returns the subscription and what comes with it.
fn open_as<T>(
    db: &Arc<Database>,
    view: &str,
    caller: Option<Caller<'_>>,
    errors: Option<UserErrors>,
    subscribe: impl FnOnce(&MaterializedView, Option<UserId>) -> Result<(ViewCdcSubscription, T)>,
) -> Result<(ViewReader, T)> {
    let (found, one) = match db.use_view(view) {
        Ok(found) => found,
        Err(_) if caller.is_some() => return Err(Error::TableNotFound(view.into())),
        Err(err) => return Err(err),
    };
    let opened = (|| {
        // First, because a user must not notice a hidden view in any way.
        let same = caller.map(|caller| caller.reads_like_creator(db, &found));
        let access = Access {
            db: Arc::clone(db),
            view: view.into(),
            registration_id: found.registration_id(),
            user: same.transpose()?.zip(errors),
        };
        found.check_not_revoked()?;
        let user = caller.map(|caller| caller.user);
        let (changes, rest) = subscribe(&found, user)?;
        // A change of rights meanwhile may have come too early to find the subscription.
        access.check()?;
        Ok((access, changes, rest))
    })();
    let (access, changes, rest) = match opened {
        Ok(opened) => opened,
        Err(err) => {
            one.discard();
            return Err(err);
        }
    };
    let reader = ViewReader {
        changes: CdcReader::from_view_subscription(changes, one),
        access: Arc::new(access),
    };
    Ok((reader, rest))
}

impl ViewReader {
    /// The commit of the last change that was returned. Before the first one, every change with a
    /// higher `commit_ts` is still to come, and nothing up to it. A transaction that begins after
    /// the reader was opened reads at this commit or later.
    pub fn position(&self) -> u64 {
        self.changes.position()
    }

    /// The next change, or `None` if there is none yet.
    ///
    /// After an error the reader is of no use anymore:
    /// - [`Error::RightsChanged`]: the rights of the user or of the creator of the view changed.
    /// - [`Error::ViewEvicted`]: an in-memory view gave up its contents.
    /// - [`Error::CdcSlotExpired`]: changes were given up because they were not read in time.
    pub fn next_batch(&mut self) -> Result<Option<ViewChange>> {
        self.access.clear_error();
        let batch = self.changes.next_batch();
        self.change(batch)
    }

    /// Like [`Self::next_batch`], but wait for a change. `None` after `timeout`, or if the view was
    /// dropped.
    pub fn next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<ViewChange>> {
        self.access.clear_error();
        let batch = self.changes.next_batch_blocking(timeout);
        self.change(batch)
    }

    fn change(&self, batch: Result<Option<CdcBatch>>) -> Result<Option<ViewChange>> {
        if matches!(batch, Ok(None)) {
            return Ok(None);
        }
        let Some(batch) = self.access.returned(batch)? else {
            return Ok(None);
        };
        let mut entries = batch.entries.into_iter();
        let Some(CdcEntry::ViewZSetDelta { delta, .. }) = entries.next() else {
            unreachable!("the subscription of a view delivers one delta for each commit")
        };
        Ok(Some(ViewChange {
            commit_ts: batch.commit_ts,
            rows: ViewRows::new(delta, &self.access),
        }))
    }
}

impl ViewRows {
    fn new(snapshot: SpineSnapshot, access: &Arc<Access>) -> Self {
        Self {
            // Reading must not take the memory of an in-memory view.
            snapshot: snapshot.with_memory(access.db.memory_manager()),
            cursor: None,
            failed: false,
            access: Arc::clone(access),
        }
    }

    pub fn schema(&self) -> &SchemaRef {
        self.snapshot.schema()
    }

    /// The next rows, each once with its weight, or `None` after the last ones.
    ///
    /// If the session had a user, the buffers of the batch contain nothing else, see
    /// [`ExecBatch::detached`]. Fails with [`Error::RightsChanged`] once its rights or those of the
    /// creator of the view have changed. After an error, no more rows come.
    pub fn next_batch(&mut self) -> Result<Option<ExecBatch>> {
        self.access.clear_error();
        let batch = match self.failed {
            true => Err(Error::ScanCursorFailed),
            false => self.read(),
        };
        if matches!(batch, Ok(None)) {
            return Ok(None);
        }
        let batch = self.access.returned(batch);
        self.failed |= batch.is_err();
        batch
    }

    fn read(&mut self) -> Result<Option<ExecBatch>> {
        let cursor = match &mut self.cursor {
            Some(cursor) => cursor,
            None => {
                let memory = self.snapshot.memory();
                let memory =
                    memory.reserve_with_kind("view_reader_scan", ReservationKind::Spine, None);
                self.cursor.insert(self.snapshot.owned_scan_cursor(memory)?)
            }
        };
        let batch = cursor.next_payload_batch(&AtomicBool::new(false))?;
        match self.access.user {
            Some(_) => batch.map(|batch| batch.detached()).transpose(),
            None => Ok(batch),
        }
    }
}
