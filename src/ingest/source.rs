//! What a subscription needs from the database it follows.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use super::frame::{CommitPart, FrameEntry, RelationShape, weighted};
use super::subscription::{RelationId, ReplicationScope};
use crate::cdc::{
    CdcBatch, CdcEntry, CdcReadEvent, CdcSlot, CdcSlotReader, CdcSubscription, CdcTableSubscription,
};
use crate::db::Database;
use crate::error::{Error, Result};
use crate::exec::ExecBatch;
use crate::exec::spill::ReservationKind;
use crate::exec::spill::spine::OwnedSpineScanCursor;
use crate::rights::{NamedUser, RestrictedScope, SlotRights};
use crate::types::{DatabaseId, TxnId, ViewId};

/// A database that tables can be copied from.
///
/// [`DatabaseSource`] implements this for a database in the same process. For another process,
/// implement it over your transport. [`super::Frame`] encodes the events.
///
/// The subscription calls one method at a time and holds none of its own locks or transactions
/// that the source could wait for.
pub trait ReplicationSource: Send {
    fn identity(&mut self) -> Result<SourceIdentity>;

    /// The state of a slot, `None` if it does not exist.
    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>>;

    /// Create a slot and pass everything in `scope` to `sink`: one [`SnapshotEvent::Begin`], any
    /// number of [`SnapshotEvent::Rows`] and one [`SnapshotEvent::End`]. The slot stays pending
    /// until [`Self::complete_snapshot`]. If `sink` fails, stop and return its error. The caller
    /// then drops the slot.
    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()>;

    /// The snapshot is durable at the destination. Has to succeed again if it is repeated.
    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()>;

    /// Continue after the last acknowledged commit of a slot. Fails if the slot has another
    /// generation or can no longer deliver everything.
    fn resume(&mut self, slot: &str, generation: u64) -> Result<()>;

    /// The next event of the resumed slot, `None` if there is none within `timeout`.
    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>>;

    /// Everything up to this commit is durable at the destination and will not be needed again.
    fn ack(&mut self, through_commit_ts: u64) -> Result<()>;

    /// Drop a slot. Succeeds if there is no slot with this name, but not if it has another
    /// generation.
    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceIdentity {
    pub database_id: DatabaseId,
    pub latest_commit_ts: u64,
    /// The databases that the source follows itself, directly or through others.
    pub upstream_ids: Vec<DatabaseId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSlotState {
    pub generation: u64,
    pub acked_commit_ts: u64,
    /// [`ReplicationSource::complete_snapshot`] was not called yet.
    pub bootstrap_pending: bool,
    /// The source no longer has all changes after `acked_commit_ts`.
    pub expired: bool,
}

/// A piece of an initial copy.
#[derive(Debug, Clone)]
pub enum SnapshotEvent {
    Begin {
        source_id: DatabaseId,
        slot_generation: u64,
        /// The snapshot contains all commits up to this timestamp.
        cut: u64,
        /// The relations in the scope, also the empty ones.
        relations: Vec<RelationShape>,
    },
    /// Rows with positive weights. The names of the columns do not matter.
    Rows {
        relation: RelationId,
        rows: ExecBatch,
    },
    End {
        /// The sum of the weights of each relation, also of the empty ones.
        rows: Vec<(RelationId, u64)>,
    },
}

/// A change of the source after the snapshot.
#[derive(Debug, Clone)]
pub enum SourceEvent {
    /// The parts of a commit follow each other. The last one is marked and may be empty.
    CommitPart(CommitPart),
    /// Nothing in the scope changed up to this commit.
    Progress { through_commit_ts: u64 },
}

impl SourceEvent {
    /// The same event without values of other rows in its buffers.
    fn detached(mut self) -> Result<Self> {
        if let Self::CommitPart(part) = &mut self {
            for entry in &mut part.entries {
                match entry {
                    FrameEntry::Table { delta, .. } | FrameEntry::View { delta, .. } => {
                        *delta = delta.detached()?;
                    }
                    FrameEntry::Ddl(_) => {}
                }
            }
        }
        Ok(self)
    }
}

/// A source in the same process.
pub struct DatabaseSource {
    db: Arc<Database>,
    /// Whose rights apply, `None` for everything.
    user: Option<NamedUser>,
    resumed: Option<Resumed>,
}

type Sink<'a> = &'a mut dyn FnMut(SnapshotEvent) -> Result<()>;

struct Resumed {
    reader: CdcSlotReader,
    /// Checked for every event. `None` without a user.
    rights: Option<SlotRights>,
    /// The rest of a commit that is delivered in parts.
    rest: Option<Rest>,
}

struct Rest {
    commit_ts: u64,
    txn_id: TxnId,
    part: u32,
    entries: VecDeque<CdcEntry>,
    view: Option<(ViewId, OwnedSpineScanCursor)>,
}

impl DatabaseSource {
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            db,
            user: None,
            resumed: None,
        }
    }

    /// A source that delivers only what `user` may read (see [`Database::change_rights`]). Fails
    /// with [`Error::UserNotFound`] if there is no such user.
    ///
    /// [`Database::restrict_scope`] says which scopes it accepts. The rights are added to the slot
    /// when it is created. **Once the rights to one of its relations change, every call that could
    /// deliver something fails with [`Error::RightsChanged`]**, also if they allow more than before
    /// or if the relation was dropped. If the user was dropped, resuming a slot fails with
    /// [`Error::UserNotFound`]. The slot stays until [`Self::drop_slot`], which always works.
    pub fn with_user(db: Arc<Database>, user: &str) -> Result<Self> {
        Ok(Self {
            user: Some(NamedUser::find(&db, user)?),
            ..Self::new(db)
        })
    }

    /// The rights of the user, if `slot` was created with them.
    fn slot_rights(&self, slot: &CdcSlot) -> Result<Option<SlotRights>> {
        let user = self.user.as_ref();
        user.map(|user| SlotRights::of_slot(&self.db, user, slot))
            .transpose()
    }

    /// Pass the snapshot of a new slot on as long as the rights stay.
    fn guard<'a>(
        &self,
        slot: &CdcSlot,
        sink: Sink<'a>,
    ) -> Result<impl FnMut(SnapshotEvent) -> Result<()> + use<'a>> {
        let rights = self.slot_rights(slot)?;
        Ok(move |event| {
            let Some(rights) = &rights else {
                return sink(event);
            };
            rights.check()?;
            sink(match event {
                SnapshotEvent::Rows { relation, rows } => SnapshotEvent::Rows {
                    relation,
                    rows: rows.detached()?,
                },
                SnapshotEvent::Begin { .. } | SnapshotEvent::End { .. } => event,
            })
        })
    }

    fn resumed(&mut self) -> Result<&mut Resumed> {
        self.resumed
            .as_mut()
            .ok_or_else(|| Error::SubscriptionInvalid("no slot was resumed".into()))
    }

    fn snapshot_tables(&self, slot: &str, subscription: CdcSubscription, sink: Sink) -> Result<()> {
        let (slot, snapshot) = self.db.create_cdc_slot_with_snapshot(slot, subscription)?;
        let sink = &mut self.guard(&slot, sink)?;
        let relations: Vec<_> = snapshot
            .schemas()
            .iter()
            .zip(snapshot.primary_keys())
            .map(|(schema, key)| RelationShape::of_table(schema, key))
            .collect();
        let mut sent = Sent::begin(
            &self.db,
            slot.generation,
            snapshot.read_ts(),
            relations,
            sink,
        )?;
        snapshot.scan(|table, rows| sent.rows(RelationId::Table(table), rows, sink))?;
        sent.end(sink)
    }

    fn snapshot_view(
        &self,
        slot: &str,
        name: &str,
        predicate: Option<&String>,
        sink: Sink,
    ) -> Result<()> {
        let (slot, snapshot) = match predicate {
            None => self.db.create_view_cdc_slot_with_snapshot(slot, name)?,
            Some(predicate) => self
                .db
                .create_filtered_view_cdc_slot_with_snapshot(slot, name, predicate)?,
        };
        let sink = &mut self.guard(&slot, sink)?;
        let relation = RelationId::View(snapshot.view_id());
        let columns = snapshot.binding();
        let relations = vec![RelationShape {
            relation,
            ..RelationShape::of_table(columns, &[])
        }];
        let mut sent = Sent::begin(
            &self.db,
            slot.generation,
            snapshot.read_ts(),
            relations,
            sink,
        )?;
        snapshot.scan(|rows| sent.rows(relation, rows, sink))?;
        sent.end(sink)
    }
}

/// Counts the rows of a snapshot on their way to the sink.
struct Sent(BTreeMap<RelationId, u64>);

impl Sent {
    fn begin(
        db: &Database,
        slot_generation: u64,
        cut: u64,
        relations: Vec<RelationShape>,
        sink: Sink,
    ) -> Result<Self> {
        let sent = Self(relations.iter().map(|shape| (shape.relation, 0)).collect());
        sink(SnapshotEvent::Begin {
            source_id: db.database_id(),
            slot_generation,
            cut,
            relations,
        })?;
        Ok(sent)
    }

    fn rows(&mut self, relation: RelationId, rows: ExecBatch, sink: Sink) -> Result<()> {
        let sent = self.0.entry(relation).or_default();
        *sent = add_weights(*sent, &rows)?;
        sink(SnapshotEvent::Rows { relation, rows })
    }

    fn end(self, sink: Sink) -> Result<()> {
        sink(SnapshotEvent::End {
            rows: self.0.into_iter().collect(),
        })
    }
}

/// `sum` plus the weights of a snapshot batch, which must be positive.
pub(super) fn add_weights(sum: u64, rows: &ExecBatch) -> Result<u64> {
    let total = match rows.weights_slice() {
        None => Some(rows.num_rows() as u64),
        Some(weights) => weights.iter().try_fold(0u64, |sum, &weight| {
            let weight = u64::try_from(weight).ok().filter(|&weight| weight > 0)?;
            sum.checked_add(weight)
        }),
    };
    total
        .and_then(|total| sum.checked_add(total))
        .ok_or_else(|| {
            Error::SubscriptionInvalid(
                "the snapshot has a weight that is not positive, or too many rows".into(),
            )
        })
}

impl Resumed {
    fn next(&mut self, db: &Database, timeout: Duration) -> Result<Option<SourceEvent>> {
        if self.rest.is_none() {
            let batch = match self.reader.next_event_blocking(Some(timeout))? {
                None => return Ok(None),
                Some(CdcReadEvent::Progress { through_commit_ts }) => {
                    return Ok(Some(SourceEvent::Progress { through_commit_ts }));
                }
                Some(CdcReadEvent::Batch(batch)) => batch,
            };
            self.rest = Some(Rest::new(batch));
        }
        let rest = self.rest.as_mut().expect("set above");
        let part = rest.next_part(db)?;
        if part.last {
            self.rest = None;
        }
        Ok(Some(SourceEvent::CommitPart(part)))
    }
}

impl Rest {
    fn new(batch: CdcBatch) -> Self {
        Self {
            commit_ts: batch.commit_ts,
            txn_id: batch.txn_id,
            part: 0,
            entries: batch.entries.into(),
            view: None,
        }
    }

    /// Everything up to the next changes of a view, or one batch of those. They may not fit in
    /// memory.
    fn next_part(&mut self, db: &Database) -> Result<CommitPart> {
        let mut entries = Vec::new();
        loop {
            if let Some((view_id, cursor)) = &mut self.view {
                let view_id = *view_id;
                if let Some(rows) = cursor.next_payload_batch(&AtomicBool::new(false))? {
                    let delta = weighted(&rows)?.into_owned();
                    entries.push(FrameEntry::View { view_id, delta });
                    return Ok(self.part(entries, false));
                }
                self.view = None;
            }
            match self.entries.pop_front() {
                None => return Ok(self.part(entries, true)),
                Some(CdcEntry::ZSetDelta {
                    table_id,
                    schema_version,
                    delta,
                }) => entries.push(FrameEntry::Table {
                    table_id,
                    schema_version,
                    delta,
                }),
                Some(CdcEntry::Ddl(event)) => entries.push(FrameEntry::Ddl(event)),
                Some(CdcEntry::ViewZSetDelta { view_id, delta, .. }) => {
                    let memory = db.memory_manager().reserve_with_kind(
                        "replication_view_scan",
                        ReservationKind::ViewCdc,
                        None,
                    );
                    self.view = Some((view_id, delta.owned_scan_cursor(memory)?));
                }
            }
        }
    }

    fn part(&mut self, entries: Vec<FrameEntry>, last: bool) -> CommitPart {
        let part = self.part;
        self.part += 1;
        CommitPart {
            commit_ts: self.commit_ts,
            txn_id: self.txn_id,
            part,
            last,
            entries,
        }
    }
}

impl ReplicationSource for DatabaseSource {
    fn identity(&mut self) -> Result<SourceIdentity> {
        Ok(SourceIdentity {
            database_id: self.db.database_id(),
            latest_commit_ts: self.db.latest_commit_ts(),
            upstream_ids: self.db.upstream_ids(),
        })
    }

    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>> {
        let slots = self.db.list_cdc_slots();
        let Some(slot) = slots.into_iter().find(|s| s.name == slot) else {
            return Ok(None);
        };
        Ok(Some(SourceSlotState {
            generation: slot.generation,
            acked_commit_ts: slot.acked_commit_ts,
            bootstrap_pending: slot.bootstrap_pending,
            expired: matches!(
                self.db.check_cdc_slot(&slot),
                Err(Error::CdcSlotExpired { .. })
            ),
        }))
    }

    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()> {
        let user = self.user.as_ref();
        let restricted = user.map(|user| self.db.restrict_scope_for(user, scope));
        let restricted = restricted.transpose()?;
        match restricted.as_ref().map_or(scope, RestrictedScope::scope) {
            ReplicationScope::AllTables => {
                self.snapshot_tables(slot, CdcSubscription::AllTables, sink)
            }
            ReplicationScope::Tables(tables) => {
                let tables = tables
                    .iter()
                    .map(|(name, predicate)| {
                        Ok(CdcTableSubscription {
                            table_id: self.db.table_id(name)?,
                            predicate: predicate.clone(),
                        })
                    })
                    .collect::<Result<_>>()?;
                self.snapshot_tables(slot, CdcSubscription::Tables(tables), sink)
            }
            ReplicationScope::View {
                name, predicate, ..
            } => self.snapshot_view(slot, name, predicate.as_ref(), sink),
        }
    }

    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.db.complete_cdc_bootstrap(slot, generation)
    }

    fn resume(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.resumed = None;
        let reader = self.db.open_cdc_slot(slot)?;
        if reader.generation() != generation {
            return Err(Error::CdcStaleGeneration(slot.into()));
        }
        let rights = self.slot_rights(reader.slot())?;
        self.resumed = Some(Resumed {
            reader,
            rights,
            rest: None,
        });
        Ok(())
    }

    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        let db = Arc::clone(&self.db);
        let resumed = self.resumed()?;
        let event = resumed.next(&db, timeout);
        let Some(rights) = &resumed.rights else {
            return event;
        };
        // Not before, because the rights can change while this waits.
        if let Err(changed) = rights.check() {
            // The event is lost, so only the slot knows where to go on.
            self.resumed = None;
            return Err(changed);
        }
        event?.map(SourceEvent::detached).transpose()
    }

    fn ack(&mut self, through_commit_ts: u64) -> Result<()> {
        self.resumed()?.reader.ack(through_commit_ts)
    }

    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()> {
        match self.db.drop_cdc_slot(slot, generation) {
            Err(Error::CdcSlotNotFound(_)) => {}
            result => result?,
        }
        self.resumed = None;
        Ok(())
    }
}
