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
//! step 6.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError, Weak};

use super::frame::RelationShape;
use super::positions::retry_conflicts;
use super::source::{ReplicationSource, SnapshotEvent, add_weights};
use super::subscription::{
    RelationId, RelationMapping, ReplicationScope, SubscriptionEntry, SubscriptionState,
};
use crate::db::{Database, DdlCaller};
use crate::error::{Error, Result};
use crate::exec::ExecBatch;
use crate::exec::spill::{MemoryReservation, ReservationKind};
use crate::types::{DatabaseId, SubscriptionId, TableSchema, Value, row_bytes};

/// Most rows one transaction of the initial copy inserts.
const LOAD_ROWS: usize = 16 * 1024;
/// Bytes of rows after which a transaction of the initial copy ends.
const LOAD_BYTES: usize = 8 * 1024 * 1024;
/// Rows that are converted at a time.
const CHUNK_ROWS: usize = 1024;

type Source = Box<dyn ReplicationSource>;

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

/// A subscription with its source. Only one can exist per subscription.
pub struct Subscription {
    db: Arc<Database>,
    id: SubscriptionId,
    name: String,
    _attachment: Arc<Attachment>,
}

impl Subscription {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The stored state, `None` if the subscription was dropped.
    pub fn entry(&self) -> Option<SubscriptionEntry> {
        self.db.subscription_by_id(self.id)
    }
}

/// The source of a subscription, `None` once it was dropped. Locked while anything uses it.
#[derive(Default)]
struct Attachment {
    source: Mutex<Option<Source>>,
}

impl Attachment {
    fn lock(&self) -> MutexGuard<'_, Option<Source>> {
        self.source.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The attached subscriptions of a database.
#[derive(Default)]
pub(crate) struct Attachments(Mutex<HashMap<SubscriptionId, Weak<Attachment>>>);

impl Attachments {
    /// The attachment of a subscription and whether this call created it.
    fn get(&self, id: SubscriptionId) -> (Arc<Attachment>, bool) {
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, attachment| attachment.strong_count() > 0);
        if let Some(attachment) = map.get(&id).and_then(Weak::upgrade) {
            return (attachment, false);
        }
        let attachment = Arc::<Attachment>::default();
        map.insert(id, Arc::downgrade(&attachment));
        (attachment, true)
    }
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
        let (source_id, upstream_ids) = self.check_source(source.as_mut(), &scope)?;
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
        if let Err(error) = stored.and_then(|()| self.bootstrap(id, source.as_mut())) {
            // What cannot be removed now stays known, so attaching or dropping can do it.
            if let Some(entry) = self.subscription_by_id(id).filter(|e| e.is_loading()) {
                let _ = drop_source_slot(source.as_mut(), &entry.slot_name)
                    .and_then(|()| self.drop_copies(id))
                    .and_then(|()| self.forget_subscription(id, None));
            }
            return Err(error);
        }
        *attached = Some(source);
        drop(attached);
        Ok(self.attached(id, name, attachment))
    }

    /// Continue an existing subscription, for example after a restart. `source` has to be the
    /// database that the subscription was created with. If the initial copy was not complete, it
    /// starts again.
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
        let (source_id, upstream_ids) = self.check_source(source.as_mut(), &entry.scope)?;
        if source_id != entry.source_id {
            return Err(invalid(format!(
                "'{name}' follows database {}, not {source_id}",
                entry.source_id
            )));
        }
        if upstream_ids != entry.upstream_ids {
            self.change_subscriptions(None, |entries| {
                entry_of(entries, id)?.upstream_ids = upstream_ids;
                Ok(())
            })?;
        }
        if entry.is_loading() {
            drop_source_slot(source.as_mut(), &entry.slot_name)?;
            self.drop_copies(id)?;
            if let Err(error) = self.bootstrap(id, source.as_mut()) {
                if self.subscription_by_id(id).is_some_and(|e| e.is_loading()) {
                    // The next attempt cannot use the slot. Until then it would hold back the log
                    // of the source.
                    let _ = drop_source_slot(source.as_mut(), &entry.slot_name);
                }
                return Err(error);
            }
        } else {
            self.follow(&entry, source.as_mut())?;
        }
        *attached = Some(source);
        drop(attached);
        Ok(self.attached(id, name, attachment))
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
        let mut source = match attachment.source.try_lock() {
            Ok(source) => source,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            // The initial copy can take long. It cannot be interrupted here.
            Err(TryLockError::WouldBlock)
                if self.subscription_by_id(id).is_some_and(|e| e.is_loading()) =>
            {
                return Err(Error::SubscriptionNotReady(name.into()));
            }
            Err(TryLockError::WouldBlock) => attachment.lock(),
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
        // The slot goes before the entry. After a crash in between, the entry still names it.
        let error = match source.as_mut() {
            Some(source) => drop_source_slot(source.as_mut(), &entry.slot_name)
                .err()
                .map(Some),
            None => Some(None),
        };
        self.forget_subscription(id, (tables == OnDrop::Keep).then_some(id))?;
        *source = None;
        Ok(error.map(|error| AbandonedSlot {
            source_id: entry.source_id,
            slot_name: entry.slot_name,
            generation: entry.slot_generation,
            error,
        }))
    }

    fn attached(
        self: &Arc<Self>,
        id: SubscriptionId,
        name: &str,
        attachment: Arc<Attachment>,
    ) -> Subscription {
        Subscription {
            db: Arc::clone(self),
            id,
            name: name.into(),
            _attachment: attachment,
        }
    }

    /// The ID of a source and of all databases it follows, if this database may follow it.
    fn check_source(
        &self,
        source: &mut dyn ReplicationSource,
        scope: &ReplicationScope,
    ) -> Result<(DatabaseId, Vec<DatabaseId>)> {
        let identity = source.identity()?;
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
        Ok((identity.database_id, upstream.into_iter().collect()))
    }

    /// Steps 3 to 6 of the initial copy. There must be no slot and no tables yet.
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
            Some(entry) => self.follow(&entry, source),
            None => Err(invalid("it was dropped meanwhile")),
        }
    }

    /// Continue the slot of a complete copy, whether the source knows that it is complete or not.
    fn follow(&self, entry: &SubscriptionEntry, source: &mut dyn ReplicationSource) -> Result<()> {
        let slot = &entry.slot_name;
        if source
            .slot_state(slot)?
            .is_some_and(|state| state.bootstrap_pending)
        {
            // If storing the state failed halfway, it may not be durable yet.
            self.sync_wal()?;
            source.complete_snapshot(slot, entry.slot_generation)?;
        }
        source.resume(slot, entry.slot_generation)
    }

    fn drop_copies(&self, id: SubscriptionId) -> Result<()> {
        let relations = self.subscription_by_id(id).map(|entry| entry.relations);
        for relation in relations.into_iter().flatten() {
            let name = self.table_schema(relation.local_table)?.name;
            // The entry loses the relation along with the table.
            let update = &|_: &mut SubscriptionEntry, _| {};
            self.drop_table_as(&name, DdlCaller::Applier { id, update })?;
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
        })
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
        let name = format!("{}{}", self.subscription.name_prefix, shape.name);
        let mut indexes = Vec::new();
        if !shape.primary_key.is_empty() {
            indexes.push((format!("{name}_pkey"), shape.primary_key, true, true));
        }
        let mapping = |local_table| RelationMapping {
            source: shape.relation,
            source_version: shape.version,
            local_table,
        };
        let caller = DdlCaller::Applier {
            id: self.subscription.id,
            // The relations are created in ascending order, as the entry needs them.
            update: &|entry, table_id| entry.relations.push(mapping(table_id)),
        };
        let (table_id, _) = self
            .db
            .create_table_as(name, shape.columns, indexes, caller)?;
        let schema = self.db.table_schema(table_id)?;
        self.tables
            .insert(shape.relation, LoadedTable { schema, rows: 0 });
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
