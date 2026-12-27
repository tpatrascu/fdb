//! Stored subscriptions, and who may read and write the tables they own.

use super::*;

impl Database {
    /// Whether `applier`, or a user if `None`, may change a table and its schema.
    pub(super) fn check_ownership(
        &self,
        table: &TableHandle,
        applier: Option<SubscriptionId>,
    ) -> Result<()> {
        match table.owner() {
            Some(owner) if applier != Some(owner) => Err(Error::ReplicatedTableReadOnly {
                table: table.schema_snapshot().name,
                subscription: self.owner_name(table),
            }),
            _ => Ok(()),
        }
    }

    /// Fail if a user must not change a table. Any other problem with it is not reported here.
    pub(crate) fn check_local_write(&self, table_id: TableId) -> Result<()> {
        match self.get_table_handle(table_id) {
            Ok(table) => self.check_ownership(&table, None),
            Err(_) => Ok(()),
        }
    }

    /// Fail if a copy is still being loaded. Any other problem with the table is not reported here.
    pub(crate) fn check_complete_table(&self, table_id: TableId) -> Result<()> {
        match self.get_table_handle(table_id) {
            Ok(table) => self.check_visible(&table, u64::MAX - 1, None),
            Err(_) => Ok(()),
        }
    }

    /// Whether the snapshot at `read_ts` shows a table completely. The applier may read its own
    /// tables at any time.
    #[inline]
    pub(super) fn check_visible(
        &self,
        table: &TableHandle,
        read_ts: u64,
        applier: Option<SubscriptionId>,
    ) -> Result<()> {
        if read_ts >= table.complete_from() || (applier.is_some() && applier == table.owner()) {
            return Ok(());
        }
        Err(Error::SubscriptionNotReady(self.owner_name(table)))
    }

    /// The subscription of a copy. If it was dropped, the name of the table has to do.
    fn owner_name(&self, table: &TableHandle) -> String {
        let owner = table.owner();
        let name = {
            let catalog = self.catalog.read().unwrap();
            let mut entries = catalog.subscriptions.iter();
            entries
                .find(|s| Some(s.id) == owner)
                .map(|s| s.name.clone())
        };
        name.unwrap_or_else(|| table.schema_snapshot().name)
    }

    /// The stored state of a subscription.
    pub fn subscription(&self, name: &str) -> Option<SubscriptionEntry> {
        let catalog = self.catalog.read().unwrap();
        catalog
            .subscriptions
            .iter()
            .find(|s| s.name == name)
            .cloned()
    }

    pub(crate) fn subscriptions(&self) -> Vec<SubscriptionEntry> {
        self.catalog.read().unwrap().subscriptions.clone()
    }

    pub(crate) fn subscription_by_id(&self, id: SubscriptionId) -> Option<SubscriptionEntry> {
        let catalog = self.catalog.read().unwrap();
        catalog.subscriptions.iter().find(|s| s.id == id).cloned()
    }

    /// The databases that this one follows, directly or through others. Ascending.
    pub(crate) fn upstream_ids(&self) -> Vec<DatabaseId> {
        let catalog = self.catalog.read().unwrap();
        let ids: std::collections::BTreeSet<_> = catalog
            .subscriptions
            .iter()
            .flat_map(|s| s.upstream_ids.iter().copied().chain([s.source_id]))
            .collect();
        ids.into_iter().collect()
    }

    /// The ID for a new subscription. It is stored with the first subscription that uses it.
    pub(crate) fn take_subscription_id(&self) -> Result<SubscriptionId> {
        let mut catalog = self.catalog.write().unwrap();
        let id = catalog.next_subscription_id;
        catalog.next_subscription_id = id
            .checked_add(1)
            .ok_or_else(|| Error::SubscriptionInvalid("subscription IDs are exhausted".into()))?;
        Ok(SubscriptionId(id))
    }

    /// Change the stored subscriptions with `change` and make the result durable. The copies of
    /// `released` become ordinary tables in the same catalog image.
    ///
    /// If this fails after the image was logged, the change stands, as for DDL.
    pub(crate) fn change_subscriptions(
        &self,
        released: Option<SubscriptionId>,
        change: impl FnOnce(&mut Vec<SubscriptionEntry>) -> Result<()>,
    ) -> Result<()> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        self.check_no_incomplete_drop()?;
        let mut subscriptions = self.subscriptions();
        change(&mut subscriptions)?;
        let image = self.view_dropper.writer.page(&CatalogChange {
            subscriptions: Some(&subscriptions),
            released,
            ..CatalogChange::default()
        })?;
        let lsn = self.log_catalog_image(&image)?;
        {
            let mut catalog = self.catalog.write().unwrap();
            catalog.subscriptions = subscriptions;
            for table in catalog.tables_by_id.values() {
                if released.is_some() && table.owner() == released {
                    table.clear_owner();
                }
            }
        }
        self.install_logged_catalog_image(image, lsn)?;
        // The source relies on it, also if commits here are not synced.
        self.wal.sync_up_to(lsn)
    }

    /// Fail if a table was dropped in memory and nobody knows whether the log has it.
    pub(crate) fn check_no_incomplete_drop(&self) -> Result<()> {
        match self.catalog.read().unwrap().incomplete_drop {
            Some(table_id) => Err(Error::RecoveryRequired(RecoveryCause::Table(table_id))),
            None => Ok(()),
        }
    }

    /// Make everything that was committed or stored so far durable.
    pub(crate) fn sync_wal(&self) -> Result<()> {
        self.wal.flush_sync().map(|_| ())
    }

    /// Make every commit that was published so far durable, but not what else was stored.
    pub(crate) fn sync_commits(&self) -> Result<()> {
        self.wal.sync_commits()
    }

    /// The subscriptions after the change that `caller` makes along with DDL on `table_id`.
    /// Call with `catalog_persist_lock` held until they are stored.
    pub(super) fn subscriptions_after(
        &self,
        caller: DdlCaller<'_>,
        table_id: TableId,
    ) -> Result<Option<Vec<SubscriptionEntry>>> {
        let DdlCaller::Applier { id, update } = caller else {
            return Ok(None);
        };
        let mut subscriptions = self.catalog.read().unwrap().subscriptions.clone();
        let entry = subscriptions
            .iter_mut()
            .find(|s| s.id == id)
            .ok_or_else(|| Error::SubscriptionNotFound(format!("ID {}", id.0)))?;
        update(entry, table_id);
        Ok(Some(subscriptions))
    }

    /// Show the copies of a subscription to snapshots at `commit_ts` and later.
    pub(crate) fn show_copies(&self, id: SubscriptionId, commit_ts: u64) {
        let catalog = self.catalog.read().unwrap();
        for table in catalog.tables_by_id.values() {
            if table.owner() == Some(id) {
                table.set_complete_from(commit_ts);
            }
        }
    }

    /// Fail for the reasons that would now keep [`Self::drop_table`] from dropping a table.
    pub(crate) fn check_droppable(&self, table_id: TableId) -> Result<()> {
        let name = self.table_schema(table_id)?.name;
        {
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            self.check_no_index_build(table_id, || format!("drop table '{name}'"))?;
        }
        self.check_no_views_read(table_id, "drop", &name)?;
        self.wal.syncs().check()?;
        let seeds = self.seed_admission.lock().unwrap();
        if self.txn_mgr.has_active_except(&seeds.pins) {
            return Err(Error::TransactionsActive(format!("drop table '{name}'")));
        }
        Ok(())
    }
}

impl OwnedTransaction {
    /// Let this transaction read and write the tables of a subscription. Its commit does not wait
    /// until it is durable.
    pub(crate) fn act_as(&mut self, applier: SubscriptionId) {
        self.inner.applier = Some(applier);
    }

    /// Fail if this transaction must not write a table.
    pub(crate) fn check_write(&self, table_id: TableId) -> Result<()> {
        let table = self.db.get_table_handle(table_id)?;
        self.db.check_ownership(&table, self.inner.applier)
    }
}
