//! Writing the catalog and dropping views without a `Database`, for the thread that drops
//! unused views. That thread cannot hold the `Database`, which has to stop and join it.

use super::*;

/// How the next catalog image differs from the live catalog.
#[derive(Default)]
pub(super) struct CatalogChange<'a> {
    /// Drop a live table and its indexes.
    pub(super) excluding_table: Option<TableId>,
    pub(super) excluding_index: Option<IndexId>,
    /// Each replaces the live entry with the same ID and is always included.
    pub(super) extra_tables: &'a [Arc<TableHandle>],
    pub(super) extra_indexes: &'a [Arc<IndexHandle>],
    pub(super) added_view: Option<&'a ViewCatalogEntry>,
    /// The creator of `added_view`, `None` for the host.
    pub(super) view_creator: Option<ViewCreator>,
    pub(super) removed_view: Option<ViewId>,
    pub(super) ordinary_views: Option<&'a [OrdinaryViewEntry]>,
    pub(super) cdc_config: Option<&'a CdcConfig>,
    /// The new TTL of one view, `None` for no TTL.
    pub(super) view_ttl: Option<(ViewId, Option<u32>)>,
    pub(super) subscriptions: Option<&'a [SubscriptionEntry]>,
    /// The copies of this subscription become ordinary tables.
    pub(super) released: Option<SubscriptionId>,
    /// Deferred drops to append to `CatalogData::pending_drops`.
    pub(super) added_pending_drops: &'a [PendingDropEntry],
    /// A pending drop root page to remove once its physical pages are reclaimed.
    pub(super) removed_pending_root: Option<PageId>,
    /// Replacement durable blocked-view set (NU-27).
    pub(super) blocked_views: Option<&'a BTreeSet<ViewId>>,
}

#[derive(Clone)]
pub(super) struct CatalogWriter {
    pub(super) catalog: Arc<RwLock<CatalogState>>,
    pub(super) persist_lock: Arc<Mutex<()>>,
    pub(super) wal: Arc<WalManager>,
    pub(super) bp: Arc<BufferPool>,
    pub(super) page_size: usize,
}

impl CatalogWriter {
    /// Serialize the catalog as it will be after `change`.
    ///
    /// An entry in `extra_tables` / `extra_indexes` **replaces** the live entry with the same
    /// id, which is how a schema change validates its own prospective image. Replacing rather
    /// than filtering also keeps this function from touching the live handle's schema lock,
    /// which its caller may already hold.
    pub(super) fn page(&self, change: &CatalogChange<'_>) -> Result<PageBuf> {
        let cat_data = {
            let cat = self.catalog.read().unwrap();
            let mut tables = Vec::with_capacity(cat.tables_by_id.len() + change.extra_tables.len());
            for handle in cat
                .tables_by_id
                .values()
                .filter(|h| {
                    Some(h.table_id) != change.excluding_table
                        && !change.extra_tables.iter().any(|e| e.table_id == h.table_id)
                })
                .chain(change.extra_tables)
            {
                tables.push(TableCatalogEntry {
                    schema: handle.schema_snapshot(),
                    root_page_id: handle.root_page(),
                    next_row_id: RowId(handle.next_row_id.load(AtomicOrdering::Acquire)),
                    avg_varlen_budget: handle.avg_varlen_budget,
                    owner: handle.owner().filter(|id| Some(*id) != change.released),
                    creator: handle.creator(),
                });
            }
            tables.sort_by_key(|e| e.schema.table_id.0);

            let mut indexes =
                Vec::with_capacity(cat.indexes_by_id.len() + change.extra_indexes.len());
            for handle in cat
                .indexes_by_id
                .values()
                .filter(|h| {
                    Some(h.table_id()) != change.excluding_table
                        && Some(h.index_id()) != change.excluding_index
                        && !change
                            .extra_indexes
                            .iter()
                            .any(|e| e.index_id() == h.index_id())
                })
                .chain(change.extra_indexes)
            {
                indexes.push(IndexCatalogEntry {
                    def: handle.def.clone(),
                    root_page_id: handle.root_page(),
                });
            }
            indexes.sort_by_key(|e| e.def.index_id.0);
            let mut views: Vec<ViewCatalogEntry> = cat
                .views_catalog
                .iter()
                .filter(|v| Some(v.view_id) != change.removed_view)
                .chain(change.added_view)
                .cloned()
                .collect();
            views.sort_by_key(|e| e.view_id.0);
            let mut cdc_config = change
                .cdc_config
                .cloned()
                .unwrap_or_else(|| cat.cdc_config.clone());
            if let Some(tid) = change.excluding_table {
                cdc_config.remove_table(tid);
            }
            if let Some(vid) = change.removed_view {
                cdc_config.remove_view(vid);
            }
            // A queued DROP still enforces the floor until the log sync
            // completes, but no subsequent image can revive the entry.
            let mut event_time = cat.event_time.clone();
            event_time.retain(|id, _| views.iter().any(|v| v.view_id == *id));
            let mut view_ttl = cat.view_ttl.clone();
            match change.view_ttl {
                Some((id, Some(secs))) => _ = view_ttl.insert(id, secs),
                Some((id, None)) => _ = view_ttl.remove(&id),
                None => {}
            }
            view_ttl.retain(|id, _| views.iter().any(|v| v.view_id == *id));
            let mut view_creators = cat.view_creators.clone();
            if let (Some(view), Some(creator)) = (change.added_view, change.view_creator) {
                view_creators.insert(view.view_id, creator);
            }
            view_creators.retain(|id, _| views.iter().any(|v| v.view_id == *id));
            let mut subscriptions = change.subscriptions.unwrap_or(&cat.subscriptions).to_vec();
            if let Some(tid) = change.excluding_table {
                subscriptions.iter_mut().for_each(|s| s.remove_table(tid));
            }
            let mut pending_drops: Vec<PendingDropEntry> = cat
                .pending_drops
                .iter()
                .filter(|p| Some(p.entry.root_page_id) != change.removed_pending_root)
                .map(|p| p.entry.clone())
                .collect();
            pending_drops.extend(change.added_pending_drops.iter().cloned());
            // Only the stored page treats these builds as drops. The live
            // reclaimer must never follow a tree still maintained by writers.
            for index in cat.building.values().chain(cat.abandoned.values()) {
                let index_id = index.index_id();
                let root_page_id = index.root_page();
                if change
                    .extra_indexes
                    .iter()
                    .any(|i| i.index_id() == index_id)
                    || Some(root_page_id) == change.removed_pending_root
                {
                    continue;
                }
                pending_drops.push(PendingDropEntry {
                    root_page_id,
                    kind: PendingDropKind::Index {
                        table_id: index.table_id(),
                        index_id,
                    },
                });
            }
            let mut blocked_views = change
                .blocked_views
                .cloned()
                .unwrap_or_else(|| cat.blocked_views.clone());
            blocked_views.retain(|id| views.iter().any(|v| v.view_id == *id));
            CatalogData {
                tables,
                indexes,
                views,
                ordinary_views: change
                    .ordinary_views
                    .unwrap_or(&cat.ordinary_views)
                    .to_vec(),
                next_view_id: cat.next_view_id,
                cdc_config,
                event_time,
                view_ttl,
                view_creators,
                subscriptions,
                next_subscription_id: cat.next_subscription_id,
                pending_drops,
                blocked_views,
                lsn: Lsn::ZERO,
            }
        };
        let mut buf = PageBuf::new(self.page_size);
        buf.with_mut(|b| cat_data.write_to(b))?;
        Ok(buf)
    }

    /// Queue a serialized catalog image without writing the log. Once it is queued, a later flush
    /// can make it durable, so publish it then and report any I/O failure from
    /// [`Self::install_logged`] as an uncertain outcome.
    ///
    /// If the database is full, this fails before anything is queued.
    pub(super) fn log(&self, buf: &PageBuf) -> Result<Lsn> {
        let _room = self.bp.admit(0, 1, 0)?;
        self.log_admitted(buf)
    }

    /// [`Self::log`] for a caller that has set aside the room.
    pub(super) fn log_admitted(&self, buf: &PageBuf) -> Result<Lsn> {
        self.wal.syncs().check()?;
        self.wal.append_buffered(
            TxnId::NONE,
            WalRecord::PageImage {
                page_id: PageId::CATALOG,
                image: buf.as_slice().to_vec(),
            },
        )
    }

    /// Install a logged catalog image into the buffer pool and make its frame durable. Any
    /// error here is an *uncertain* outcome: the image is already in the log, so recovery may
    /// still install it and the caller must keep its publication.
    pub(super) fn install_logged(&self, buf: PageBuf, lsn: Lsn) -> Result<()> {
        self.install_page(buf, lsn)?;
        self.wal.flush_up_to(lsn)
    }

    pub(super) fn install_page(&self, mut buf: PageBuf, lsn: Lsn) -> Result<()> {
        buf.with_mut(|b| {
            PageHeader::write_lsn(b, lsn);
            stamp_page_checksum(b);
        });
        self.bp.replace_page(PageId::CATALOG, buf, lsn)
    }
}

/// A catalog image and where the log has it.
pub(super) type LoggedImage = (PageBuf, Lsn);

/// A view that is cancelled and out of the durable catalog, but still registered.
pub(super) struct PendingViewDrop {
    pub(super) view: Arc<MaterializedView>,
    /// The catalog image without the view, and whether it reached the page and the log. The
    /// drop happens either way. `None` for an in-memory view, which the catalog never had.
    logged: Option<(Lsn, Result<()>)>,
}

/// What dropping a view needs. Shared by `DROP MATERIALIZED VIEW` and the expiry thread.
pub(super) struct ViewDropper {
    pub(super) writer: CatalogWriter,
    pub(super) views: Arc<ViewRegistry>,
    pub(super) cdc: Arc<CdcLog>,
    pub(super) checkpoint_gate: Arc<RwLock<()>>,
    pub(super) commit_ddl_gate: Arc<RwLock<()>>,
    pub(super) view_checkpoints: Arc<ViewCheckpointer>,
    pub(super) published_frontier: Arc<Mutex<u64>>,
    pub(super) published_frontier_cv: Arc<Condvar>,
}

impl ViewDropper {
    #[cfg(test)]
    pub(super) fn begin(&self, name: &str) -> Result<Option<PendingViewDrop>> {
        self.begin_if(name, None)
    }

    /// Commit to dropping `name`. `None` if there is no such view or it is being dropped.
    ///
    /// The catalog without the view is queued in the WAL before anything else changes, under
    /// the same registry lock. If that fails, nothing has happened. Once it is queued, recovery
    /// may apply it, so the drop goes through whatever happens next.
    ///
    /// With `expected`, fails if `name` is another view.
    pub(super) fn begin_if(
        &self,
        name: &str,
        expected: Option<ViewId>,
    ) -> Result<Option<PendingViewDrop>> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _persist = self.writer.persist_lock.lock().unwrap();
        let logged = self.views.begin_drop(name, |view| {
            if expected.is_some_and(|id| id != view.view_id()) {
                return Err(Error::SqlPlan(format!(
                    "materialized view '{name}' was created again"
                )));
            }
            self.log_drop(view)
        })?;
        Ok(self.install(logged))
    }

    /// [`Self::begin_if`] for a view that nobody uses. `None` if the view is in use, not past its
    /// TTL, read by another view or a durable slot, or gone.
    pub(super) fn begin_expiry(
        &self,
        view: &Arc<MaterializedView>,
    ) -> Result<Option<PendingViewDrop>> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _persist = self.writer.persist_lock.lock().unwrap();
        let logged = self.views.begin_expiry(
            view,
            || !self.cdc.references_view(view.view_id()),
            |view| self.log_drop(view),
        )?;
        Ok(self.install(logged))
    }

    fn log_drop(&self, view: &Arc<MaterializedView>) -> Result<Option<LoggedImage>> {
        let id = view.view_id();
        if id.is_in_memory() {
            let mut cat = self.writer.catalog.write().unwrap();
            cat.view_creators.remove(&id);
            return Ok(None);
        }
        if self.cdc.references_view(id) {
            return Err(Error::SqlExec(format!(
                "drop CDC slots for view '{}' first",
                view.name()
            )));
        }
        self.log_removal(id).map(Some)
    }

    /// Queue the catalog without a durable view, and remove its entry. Its event time stays, see
    /// [`CatalogWriter::page`].
    pub(super) fn log_removal(&self, id: ViewId) -> Result<LoggedImage> {
        let image = self.writer.page(&CatalogChange {
            removed_view: Some(id),
            ..CatalogChange::default()
        })?;
        let lsn = self.writer.log(&image)?;
        let mut cat = self.writer.catalog.write().unwrap();
        cat.views_catalog.retain(|e| e.view_id != id);
        cat.cdc_config.remove_view(id);
        cat.view_ttl.remove(&id);
        cat.view_creators.remove(&id);
        cat.blocked_views.remove(&id);
        cat.blocked_reasons.remove(&id);
        cat.blocked_runtime = BlockedViews::rebuild(&cat.views_catalog, &cat.blocked_reasons);
        Ok((image, lsn))
    }

    fn install(
        &self,
        logged: Option<(Arc<MaterializedView>, Option<LoggedImage>)>,
    ) -> Option<PendingViewDrop> {
        logged.map(|(view, image)| PendingViewDrop {
            view,
            logged: image.map(|(image, lsn)| (lsn, self.writer.install_logged(image, lsn))),
        })
    }

    pub(super) fn finish(&self, pending: PendingViewDrop) -> Result<bool> {
        let PendingViewDrop {
            view: target,
            logged,
        } = pending;
        // Phase 1: unregister under `checkpoint_gate.read() -> commit_ddl_gate.write()`.
        let removed = {
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            self.views.finish_drop(&target)?
        };
        let Some(view) = removed else {
            return Ok(false);
        };
        view.mark_dropped_and_close_cdc();
        self.wake_view_barriers();
        // Join any background async worker BEFORE releasing pins so an exiting worker cannot
        // call `update_view_watermark` afterwards and resurrect recording for a dropped view.
        view.stop_and_join_async_worker(&self.cdc);
        // Phase 2: until the drop is certain to survive a crash, a reopen may bring the view back
        // and need its files and base CDC history. An error here leaves both in place.
        if let Some((lsn, installed)) = logged {
            installed.and_then(|()| self.writer.wal.sync_up_to(lsn))?;
        }
        // Phase 3: release pins and persist cleared coverage floors under
        // `checkpoint_gate.read() -> commit_ddl_gate.write() -> view_checkpoints.publish`.
        let released = {
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            let _publish = self.view_checkpoints.lock_publish();
            let cfg = self.writer.catalog.read().unwrap().cdc_config.clone();
            self.cdc.apply_config(cfg);
            self.writer
                .catalog
                .write()
                .unwrap()
                .event_time
                .remove(&view.view_id());
            self.cdc.release_view(view.view_id())
        };
        // Phase 4: reclaim sealed segments owned solely by newly disabled tables off-gate. An
        // in-memory view that commits feed has kept no history since it was published, and
        // dropping it must not write anything. A checkpoint reclaims what is left of its seed.
        let kept_history =
            !view.view_id().is_in_memory() || view.refresh_mode() == ViewRefreshMode::Async;
        if kept_history && released.is_ok() {
            let _ = self.cdc.collect_garbage();
        }
        if let Some(store) = view.store() {
            store.destroy();
        }
        Ok(true)
    }

    /// Wake synchronous view barriers so they observe a dropped view.
    pub(super) fn wake_view_barriers(&self) {
        let _frontier = self
            .published_frontier
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.published_frontier_cv.notify_all();
    }
}
