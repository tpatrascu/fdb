//! Creates, continues and drops subscriptions.
//!
//! The initial copy takes these steps, so that a crash never leaves a slot on the source that
//! nobody knows of:
//!
//! 1. Check the names, the identity of the source and that no two databases copy each other.
//! 2. Store the subscription as [`SubscriptionState::Bootstrapping`] with the name of its slot.
//! 3. Create the slot on the source together with a snapshot.
//! 4. Create the tables and load the rows. Nobody can read or write the tables.
//! 5. Store [`SubscriptionState::Active`] with the generation of the slot and sync the WAL.
//! 6. Tell the source that the snapshot is complete.
//!
//! After a crash before step 5, attaching starts again at step 3. After a later one, it repeats
//! step 6. `follow.rs` continues from there.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::follow::{Follower, Subscription, position_name};
use super::frame::RelationShape;
use super::positions::retry_conflicts;
use super::source::{ReplicationSource, SnapshotEvent, SourceIdentity, add_weights};
use super::subscription::{
    RelationId, RelationMapping, ReplicationScope, SubscriptionEntry, SubscriptionState,
};
use crate::db::{Database, DdlCaller};
use crate::error::{Error, Result};
use crate::exec::ExecBatch;
use crate::exec::spill::{MemoryReservation, ReservationKind};
use crate::types::{DatabaseId, SubscriptionId, TableId, TableSchema, Value, row_bytes};

/// Most rows one transaction of the initial copy inserts.
const LOAD_ROWS: usize = 16 * 1024;
/// Bytes of rows after which a transaction of the initial copy ends.
const LOAD_BYTES: usize = 8 * 1024 * 1024;
/// Rows that are converted at a time.
const CHUNK_ROWS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionOptions {
    pub scope: ReplicationScope,
    /// Put before the name of every copied table.
    pub name_prefix: String,
}

impl SubscriptionOptions {
    pub fn new(scope: ReplicationScope) -> Self {
        Self {
            scope,
            name_prefix: String::new(),
        }
    }
}

/// What happens to the copies of a dropped subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnDrop {
    /// They become ordinary tables with their current rows.
    Keep,
    /// They are dropped too.
    Drop,
}

/// A slot that [`Database::drop_subscription`] left on the source. It holds back the change log
/// there until somebody drops it with [`Database::drop_cdc_slot`].
#[derive(Debug)]
pub struct AbandonedSlot {
    pub source_id: DatabaseId,
    pub slot_name: String,
    /// `0` if the initial copy was not complete.
    pub generation: u64,
    /// Why the source did not drop it, `None` if no source was attached.
    pub error: Option<Error>,
}

fn invalid(what: impl Into<String>) -> Error {
    Error::SubscriptionInvalid(what.into())
}

/// The entry of subscription `id` in a changed catalog.
fn entry_of(
    entries: &mut [SubscriptionEntry],
    id: SubscriptionId,
) -> Result<&mut SubscriptionEntry> {
    entries
        .iter_mut()
        .find(|entry| entry.id == id)
        .ok_or_else(|| invalid("it was dropped meanwhile"))
}

fn drop_source_slot(source: &mut dyn ReplicationSource, slot: &str) -> Result<()> {
    match source.slot_state(slot)? {
        Some(state) => source.drop_slot(slot, state.generation),
        None => Ok(()),
    }
}

impl Database {
    /// Copy tables or a view of another database into new tables, which only the subscription may
    /// change from then on. Returns when the initial copy is complete. Until then, reading the new
    /// tables fails with [`Error::SubscriptionNotReady`].
    ///
    /// After an error, look at [`Database::subscription`]. There is usually nothing left. If the
    /// source could not be cleaned up or the last step failed, the subscription still exists and
    /// [`Database::attach_subscription`] continues it.
    ///
    /// ```
    /// # let dir = std::env::temp_dir().join(format!("fdb_doc_subscription_{}", std::process::id()));
    /// # let _ = std::fs::remove_dir_all(&dir);
    /// use std::sync::Arc;
    /// use fdb::{
    ///     Database, DatabaseSource, DbConfig, Error, ReplicationScope, SqlResult, SqlSession,
    ///     SubscriptionOptions,
    /// };
    ///
    /// let primary = Arc::new(Database::open(dir.join("primary"), DbConfig::default())?);
    /// SqlSession::new(Arc::clone(&primary))
    ///     .execute_batch("CREATE TABLE t (id BIGINT PRIMARY KEY); INSERT INTO t VALUES (1), (2)")?;
    ///
    /// let replica = Arc::new(Database::open(dir.join("replica"), DbConfig::default())?);
    /// let source = Box::new(DatabaseSource::new(primary));
    /// let options = SubscriptionOptions::new(ReplicationScope::AllTables);
    /// let subscription = replica.create_subscription("primary", source, options)?;
    ///
    /// let mut session = SqlSession::new(Arc::clone(&replica));
    /// let result = session.execute("SELECT id FROM t")?;
    /// assert!(matches!(result, SqlResult::Query { rows, .. } if rows.len() == 2));
    /// let write = session.execute("DELETE FROM t");
    /// assert!(matches!(write, Err(Error::ReplicatedTableReadOnly { .. })));
    /// # drop((session, subscription, replica));
    /// # std::fs::remove_dir_all(&dir)?;
    /// # Ok::<(), fdb::Error>(())
    /// ```
    pub fn create_subscription(
        self: &Arc<Self>,
        name: &str,
        mut source: Box<dyn ReplicationSource>,
        options: SubscriptionOptions,
    ) -> Result<Subscription> {
        let SubscriptionOptions { scope, name_prefix } = options;
        if name.is_empty() {
            return Err(invalid("empty name"));
        }
        scope.check().map_err(|e| match e {
            Error::InvalidSchema(reason) => invalid(reason),
            e => e,
        })?;
        if self.subscription(name).is_some() {
            return Err(Error::SubscriptionAlreadyExists(name.into()));
        }
        match &scope {
            ReplicationScope::AllTables => {}
            ReplicationScope::Tables(tables) => {
                for (table, _) in tables {
                    self.check_name_free(&format!("{name_prefix}{table}"))?;
                }
            }
            ReplicationScope::View { name, .. } => {
                self.check_name_free(&format!("{name_prefix}{name}"))?;
            }
        }
        let SourceIdentity {
            database_id: source_id,
            upstream_ids,
            ..
        } = self.check_identity(source.identity()?, &scope)?;
        let id = self.take_subscription_id()?;
        let slot_name = format!("fdb_{}_{}", self.database_id(), id.0);
        if source.slot_state(&slot_name)?.is_some() {
            return Err(Error::CdcSlotAlreadyExists(slot_name));
        }

        let (attachment, _) = self.attachments().get(id);
        let mut attached = attachment.lock();
        let stored = self.change_subscriptions(None, |entries| {
            if entries.iter().any(|entry| entry.name == name) {
                return Err(Error::SubscriptionAlreadyExists(name.into()));
            }
            entries.push(SubscriptionEntry {
                id,
                name: name.into(),
                scope,
                name_prefix,
                source_id,
                upstream_ids,
                slot_name: slot_name.clone(),
                slot_generation: 0,
                state: SubscriptionState::Bootstrapping,
                ddl_applied_ts: 0,
                relations: Vec::new(),
            });
            Ok(())
        });
        let followed = stored.and_then(|()| {
            let (position, _) = self.open_position(&position_name(id))?;
            self.bootstrap(id, source.as_mut())?;
            let mut follower = Follower::new(self, id, name, Arc::clone(&attachment), position);
            follower.connect(self, source.as_mut())?;
            Ok(follower)
        });
        let follower = followed.inspect_err(|error| {
            // What cannot be removed now stays known, so attaching or dropping can do it.
            if let Some(entry) = self.subscription_by_id(id).filter(|e| e.is_loading()) {
                let _ = drop_source_slot(source.as_mut(), &entry.slot_name)
                    .and_then(|()| self.drop_copies(id))
                    .and_then(|()| self.forget_subscription(id, None));
            }
            if self.subscription_by_id(id).is_some() {
                self.attachments().progress(id).halt(None, error);
            } else {
                self.attachments().forget(id);
            }
        })?;
        *attached = Some(source);
        drop(attached);
        Ok(Subscription::new(Arc::clone(self), follower))
    }

    /// Continue an existing subscription, for example after a restart. `source` has to be the
    /// database that the subscription was created with. If the initial copy was not complete, it
    /// starts again. Otherwise [`Subscription::step`] continues after the last applied commit.
    ///
    /// Fails if the source is another database, no longer has the changes that are missing here, or
    /// if one of the two databases has lost commits that the other one relied on, for example
    /// because it was restored from an old backup. Drop the subscription and create it again then.
    pub fn attach_subscription(
        self: &Arc<Self>,
        name: &str,
        mut source: Box<dyn ReplicationSource>,
    ) -> Result<Subscription> {
        let not_found = || Error::SubscriptionNotFound(name.into());
        let id = self.subscription(name).ok_or_else(not_found)?.id;
        let (attachment, created) = self.attachments().get(id);
        if !created {
            return Err(invalid(format!("'{name}' is already attached")));
        }
        let mut attached = attachment.lock();
        // Only now nobody else can change it.
        let entry = self.subscription_by_id(id).ok_or_else(not_found)?;
        if entry.state == SubscriptionState::Dropping {
            return Err(invalid(format!(
                "'{name}' is partly dropped, drop it again to finish"
            )));
        }
        let (position, _) = self.open_position(&position_name(id))?;
        let mut follower = Follower::new(self, id, name, Arc::clone(&attachment), position);
        self.restart(&entry, source.as_mut())
            .and_then(|()| follower.connect(self, source.as_mut()))
            .inspect_err(|error| self.attachments().progress(id).halt(None, error))?;
        *attached = Some(source);
        drop(attached);
        Ok(Subscription::new(Arc::clone(self), follower))
    }

    /// Repeat the initial copy if it was not complete.
    fn restart(
        self: &Arc<Self>,
        entry: &SubscriptionEntry,
        source: &mut dyn ReplicationSource,
    ) -> Result<()> {
        let id = entry.id;
        if entry.is_loading() {
            self.check_same_source(entry, source.identity()?)?;
            drop_source_slot(source, &entry.slot_name)?;
            self.drop_copies(id)?;
            if let Err(error) = self.bootstrap(id, source) {
                if self.subscription_by_id(id).is_some_and(|e| e.is_loading()) {
                    // The next attempt cannot use the slot. Until then it would hold back the log
                    // of the source.
                    let _ = drop_source_slot(source, &entry.slot_name);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    /// End a subscription. Its slot on the source is dropped if a source is attached. Otherwise,
    /// or if that fails, the result names the slot, which then has to be dropped on the source.
    ///
    /// [`OnDrop::Drop`] removes the tables one by one. If it fails or the process ends in the
    /// middle, call it again. It fails before it changes anything if a view reads one of the tables
    /// or a transaction is active. [`OnDrop::Keep`] needs a complete initial copy.
    pub fn drop_subscription(&self, name: &str, tables: OnDrop) -> Result<Option<AbandonedSlot>> {
        let not_found = || Error::SubscriptionNotFound(name.into());
        let id = self.subscription(name).ok_or_else(not_found)?.id;
        // Without a source this creates an empty attachment, which keeps others from attaching.
        let (attachment, _) = self.attachments().get(id);
        let mut source = match attachment.try_lock() {
            Some(source) => source,
            // The initial copy can take long. It cannot be interrupted here.
            None if self.subscription_by_id(id).is_some_and(|e| e.is_loading()) => {
                return Err(Error::SubscriptionNotReady(name.into()));
            }
            None => attachment.lock_next(),
        };
        let entry = self.subscription_by_id(id).ok_or_else(not_found)?;
        match (tables, entry.state) {
            (OnDrop::Keep, SubscriptionState::Active) => {}
            (OnDrop::Keep, SubscriptionState::Bootstrapping) => {
                return Err(Error::SubscriptionNotReady(name.into()));
            }
            (OnDrop::Keep, SubscriptionState::Dropping) => {
                return Err(invalid(format!(
                    "some tables of '{name}' are dropped already, drop the others too"
                )));
            }
            (OnDrop::Drop, _) => {
                for relation in &entry.relations {
                    self.check_droppable(relation.local_table)?;
                }
                self.change_subscriptions(None, |entries| {
                    entry_of(entries, id)?.state = SubscriptionState::Dropping;
                    Ok(())
                })?;
                self.drop_copies(id)?;
            }
        }
        if tables == OnDrop::Keep {
            // Without the slot, the source cannot send a commit again.
            self.sync_commits()?;
        }
        // The slot goes before the entry. After a crash in between, the entry still names it.
        let error = match source.as_mut() {
            Some(source) => drop_source_slot(source.as_mut(), &entry.slot_name)
                .err()
                .map(Some),
            None => Some(None),
        };
        self.forget_subscription(id, (tables == OnDrop::Keep).then_some(id))?;
        *source = None;
        self.attachments().forget(id);
        Ok(error.map(|error| AbandonedSlot {
            source_id: entry.source_id,
            slot_name: entry.slot_name,
            generation: entry.slot_generation,
            error,
        }))
    }

    /// Fail if this database must not follow a source. The upstream IDs of the result are ascending.
    fn check_identity(
        &self,
        identity: SourceIdentity,
        scope: &ReplicationScope,
    ) -> Result<SourceIdentity> {
        let own = self.database_id();
        if identity.database_id == own {
            return Err(invalid(
                "a database cannot follow itself or a copy of its files",
            ));
        }
        if *scope == ReplicationScope::AllTables && identity.upstream_ids.contains(&own) {
            // Every copy would be a new table that is copied again.
            return Err(invalid(
                "the source follows this database, so it cannot be followed with all its tables",
            ));
        }
        let upstream: BTreeSet<_> = identity.upstream_ids.into_iter().collect();
        Ok(SourceIdentity {
            upstream_ids: upstream.into_iter().collect(),
            ..identity
        })
    }

    /// Check that a subscription can still follow a source. Returns the latest commit there.
    pub(super) fn check_same_source(
        &self,
        entry: &SubscriptionEntry,
        identity: SourceIdentity,
    ) -> Result<u64> {
        let identity = self.check_identity(identity, &entry.scope)?;
        if identity.database_id != entry.source_id {
            return Err(invalid(format!(
                "'{}' follows database {}, not {}",
                entry.name, entry.source_id, identity.database_id
            )));
        }
        if identity.upstream_ids != entry.upstream_ids {
            self.change_subscriptions(None, |entries| {
                entry_of(entries, entry.id)?.upstream_ids = identity.upstream_ids;
                Ok(())
            })?;
        }
        Ok(identity.latest_commit_ts)
    }

    /// Steps 3 to 5 of the initial copy. There must be no slot and no tables yet.
    fn bootstrap(
        self: &Arc<Self>,
        id: SubscriptionId,
        source: &mut dyn ReplicationSource,
    ) -> Result<()> {
        let entry = self
            .subscription_by_id(id)
            .ok_or_else(|| invalid("it was dropped meanwhile"))?;
        let mut load = Load::new(self, &entry);
        source.snapshot(&entry.slot_name, &entry.scope, &mut |event| {
            load.take(event)
        })?;
        let loaded = load.finish()?;
        let stored = self.change_subscriptions(None, |entries| {
            let entry = entry_of(entries, id)?;
            entry.state = SubscriptionState::Active;
            entry.slot_generation = loaded.slot_generation;
            entry.ddl_applied_ts = loaded.cut;
            Ok(())
        });
        // An error does not always undo the change.
        let entry = self
            .subscription_by_id(id)
            .filter(|entry| !entry.is_loading());
        if entry.is_some() {
            self.show_copies(id, loaded.last_commit);
        }
        stored?;
        match entry {
            Some(_) => Ok(()),
            None => Err(invalid("it was dropped meanwhile")),
        }
    }

    /// Create the empty copy of a relation. `ddl_ts` is the commit of the source that created it, or
    /// `None` during the initial copy.
    pub(super) fn create_copy(
        &self,
        entry: &SubscriptionEntry,
        shape: RelationShape,
        ddl_ts: Option<u64>,
    ) -> Result<TableId> {
        let name = format!("{}{}", entry.name_prefix, shape.name);
        let mut indexes = Vec::new();
        if !shape.primary_key.is_empty() {
            let index = self.free_key_name(&name);
            indexes.push((index, shape.primary_key, true, true));
        }
        let mapping = |local_table| RelationMapping {
            source: shape.relation,
            source_version: shape.version,
            local_table,
        };
        let caller = DdlCaller::Applier {
            id: entry.id,
            update: &|entry, table_id| {
                let relations = &mut entry.relations;
                let at = relations.partition_point(|r| r.source < shape.relation);
                relations.insert(at, mapping(table_id));
                entry.ddl_applied_ts = ddl_ts.unwrap_or(entry.ddl_applied_ts);
            },
        };
        let (table_id, _) = self.create_table_as(name, shape.columns, indexes, caller)?;
        Ok(table_id)
    }

    /// A name for the primary key index of a new copy. A copy that was renamed since keeps the name
    /// of its index, so the usual one can be taken. The source does not send its own names.
    fn free_key_name(&self, table: &str) -> String {
        let usual = format!("{table}_pkey");
        if !self.index_exists(&usual) {
            return usual;
        }
        (1u64..)
            .map(|n| format!("{usual}{n}"))
            .find(|name| !self.index_exists(name))
            .expect("fewer indexes than numbers")
    }

    fn drop_copies(&self, id: SubscriptionId) -> Result<()> {
        let relations = self.subscription_by_id(id).map(|entry| entry.relations);
        for relation in relations.into_iter().flatten() {
            let name = self.table_schema(relation.local_table)?.name;
            // The entry loses the relation along with the table.
            let update = &|_: &mut SubscriptionEntry, _| {};
            self.drop_table_as(&name, DdlCaller::Applier { id, update }, None)?;
        }
        Ok(())
    }

    fn forget_subscription(
        &self,
        id: SubscriptionId,
        released: Option<SubscriptionId>,
    ) -> Result<()> {
        self.change_subscriptions(released, |entries| {
            entries.retain(|entry| entry.id != id);
            Ok(())
        })?;
        // After the entry, so that a crash cannot leave a subscription without its position. IDs
        // are not used again, so a position that stays behind only takes up space until the next
        // subscription is dropped.
        let _ = self.drop_unused_positions();
        Ok(())
    }
}

/// Receives a snapshot and writes it into new tables. Nothing the source sends is trusted.
struct Load<'a> {
    db: &'a Arc<Database>,
    subscription: &'a SubscriptionEntry,
    begun: Option<(u64, u64)>,
    ended: bool,
    tables: BTreeMap<RelationId, LoadedTable>,
    /// Rows for the next transaction.
    pending: Vec<(RelationId, Vec<Value>)>,
    pending_bytes: usize,
    memory: MemoryReservation,
    max_rows: usize,
    max_bytes: usize,
    last_commit: u64,
}

struct LoadedTable {
    schema: TableSchema,
    rows: u64,
}

struct Loaded {
    slot_generation: u64,
    cut: u64,
    /// The commit that completed the tables, `0` if they are empty.
    last_commit: u64,
}

impl<'a> Load<'a> {
    fn new(db: &'a Arc<Database>, subscription: &'a SubscriptionEntry) -> Self {
        // One transaction also has to fit in the change log of this database.
        let cdc = db.cdc_config();
        let limit = |limit: usize| if limit == 0 { usize::MAX } else { limit };
        Self {
            db,
            subscription,
            begun: None,
            ended: false,
            tables: BTreeMap::new(),
            pending: Vec::new(),
            pending_bytes: 0,
            memory: db.memory_manager().reserve_with_kind(
                "subscription_load",
                ReservationKind::ViewCdc,
                None,
            ),
            max_rows: LOAD_ROWS.min(limit(cdc.max_txn_delta_rows)),
            max_bytes: LOAD_BYTES
                .min(limit(cdc.max_txn_delta_bytes) / 2)
                .min(limit(cdc.max_txn_frame_bytes) / 2),
            last_commit: 0,
        }
    }

    fn take(&mut self, event: SnapshotEvent) -> Result<()> {
        if self.ended || self.begun.is_some() == matches!(event, SnapshotEvent::Begin { .. }) {
            return Err(invalid("the events of the snapshot are out of order"));
        }
        match event {
            SnapshotEvent::Begin {
                source_id,
                slot_generation,
                cut,
                relations,
            } => {
                if source_id != self.subscription.source_id || slot_generation == 0 {
                    return Err(invalid("the snapshot is not from this source"));
                }
                self.begun = Some((slot_generation, cut));
                self.create_tables(relations)
            }
            SnapshotEvent::Rows { relation, rows } => self.add(relation, &rows),
            SnapshotEvent::End { rows } => {
                let sent: BTreeMap<_, _> = rows.iter().copied().collect();
                let same = self.tables.iter().map(|(&id, table)| (id, table.rows));
                if sent.len() != rows.len() || !same.eq(sent) {
                    return Err(invalid("the snapshot does not have the announced rows"));
                }
                self.flush()?;
                self.ended = true;
                Ok(())
            }
        }
    }

    fn finish(self) -> Result<Loaded> {
        match self.begun {
            Some((slot_generation, cut)) if self.ended => Ok(Loaded {
                slot_generation,
                cut,
                last_commit: self.last_commit,
            }),
            _ => Err(invalid("the snapshot is incomplete")),
        }
    }

    fn create_tables(&mut self, mut shapes: Vec<RelationShape>) -> Result<()> {
        shapes.sort_by_key(|shape| shape.relation);
        let names: BTreeSet<_> = shapes.iter().map(|shape| shape.name.as_str()).collect();
        let ids: BTreeSet<_> = shapes.iter().map(|shape| shape.relation).collect();
        let (of_view, expected) = match &self.subscription.scope {
            ReplicationScope::AllTables => (false, None),
            ReplicationScope::Tables(tables) => (
                false,
                Some(tables.iter().map(|(name, _)| name.as_str()).collect()),
            ),
            ReplicationScope::View { name, .. } => (true, Some(BTreeSet::from([name.as_str()]))),
        };
        if names.len() != shapes.len()
            || ids.len() != shapes.len()
            || expected.is_some_and(|expected| expected != names)
            || ids
                .iter()
                .any(|id| matches!(id, RelationId::View(_)) != of_view)
        {
            return Err(invalid(
                "the snapshot does not have the subscribed relations",
            ));
        }
        // Find a taken name before the first table exists.
        for name in names {
            let name = format!("{}{name}", self.subscription.name_prefix);
            self.db.check_name_free(&name)?;
        }
        shapes
            .into_iter()
            .try_for_each(|shape| self.create_table(shape))
    }

    fn create_table(&mut self, mut shape: RelationShape) -> Result<()> {
        if let ReplicationScope::View { key, .. } = &self.subscription.scope {
            shape.primary_key = key
                .iter()
                .map(|name| {
                    let column = shape.columns.iter().position(|column| column.name == *name);
                    column.ok_or_else(|| invalid(format!("the view has no column '{name}'")))
                })
                .collect::<Result<_>>()?;
            for &column in &shape.primary_key {
                shape.columns[column].nullable = false;
            }
        }
        let relation = shape.relation;
        let table_id = self.db.create_copy(self.subscription, shape, None)?;
        let schema = self.db.table_schema(table_id)?;
        self.tables
            .insert(relation, LoadedTable { schema, rows: 0 });
        Ok(())
    }

    fn add(&mut self, relation: RelationId, rows: &ExecBatch) -> Result<()> {
        let table = self
            .tables
            .get_mut(&relation)
            .ok_or_else(|| invalid("the snapshot has rows of an unknown relation"))?;
        let columns = &table.schema.columns;
        let arrow = rows.batch.schema();
        if columns.len() != arrow.fields().len()
            || columns
                .iter()
                .zip(arrow.fields())
                .any(|(column, field)| column.data_type.to_arrow_type() != *field.data_type())
        {
            return Err(invalid(format!(
                "the rows of '{}' do not have its columns",
                table.schema.name
            )));
        }
        table.rows = add_weights(table.rows, rows)?;
        let weights = rows.weights_slice();
        let mut values = Vec::new();
        for start in (0..rows.num_rows()).step_by(CHUNK_ROWS) {
            let len = CHUNK_ROWS.min(rows.num_rows() - start);
            rows.slice(start, len).append_rows(&mut values)?;
            for (row, values) in values.drain(..).enumerate() {
                // A copy has equal rows as often as the source.
                for _ in 1..weights.map_or(1, |weights| weights[start + row]) {
                    self.push(relation, values.clone())?;
                }
                self.push(relation, values)?;
            }
        }
        Ok(())
    }

    fn push(&mut self, relation: RelationId, row: Vec<Value>) -> Result<()> {
        let bytes = row_bytes(&row);
        if self.pending.len() >= self.max_rows
            || self.pending_bytes.saturating_add(bytes) > self.max_bytes
        {
            self.flush()?;
        }
        if self.memory.try_grow(bytes).is_err() {
            self.flush()?;
            self.memory.try_grow(bytes)?;
        }
        self.pending_bytes += bytes;
        self.pending.push((relation, row));
        Ok(())
    }

    /// Insert the pending rows in one transaction.
    fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.last_commit = retry_conflicts(|| {
            let mut txn = self.db.begin_owned_txn();
            txn.act_as(self.subscription.id);
            for (relation, row) in &self.pending {
                txn.insert(self.tables[relation].schema.table_id, row.clone())?;
            }
            txn.commit()
        })?;
        self.pending.clear();
        self.memory.shrink(self.pending_bytes);
        self.pending_bytes = 0;
        Ok(())
    }
}
