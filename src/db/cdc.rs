use super::*;
use crate::cdc::log::CdcTableStatus;
use crate::cdc::{
    CdcCaptureMode, CdcRecordingScope, CdcRetentionOverride, CdcSlotReader, CdcSnapshot,
    CdcSubscription,
};

impl Database {
    pub fn cdc_stats(&self) -> CdcStats {
        self.cdc.stats()
    }

    /// Return the current persisted internal CDC configuration stored in `CatalogData`.
    pub fn cdc_config(&self) -> CdcConfig {
        self.catalog.read().unwrap().cdc_config.clone()
    }

    /// Return the current effective base-table CDC recording scope (union of explicit
    /// `cdc_config.capture`, active durable base-table slots, active/seeding views' transitive
    /// source tables, and any `pending_disable` tables awaiting manifest confirmation).
    pub fn cdc_recording_scope(&self) -> CdcRecordingScope {
        self.cdc.effective_recording_scope()
    }

    /// Configure which base tables keep in-memory logical delta buffering armed even when no CDC
    /// slot or materialized view is attached (in-memory only, not persisted across reopens).
    ///
    /// Transactions that begin after this returns buffer `pending_deltas` in RAM for matching
    /// tables without writing WAL `LogicalDeltaChunk` records or `.clog` frames unless an actual
    /// CDC consumer requires them, eliminating [`Error::CdcConsumerRaced`] when attaching the
    /// first view or slot.
    pub fn set_delta_buffering(&self, scope: CdcRecordingScope) {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        self.cdc.set_always_buffer(scope);
    }

    /// Return the current in-memory delta buffering scope configured via
    /// [`DbConfig::always_buffer_logical_deltas`] or [`Self::set_delta_buffering`].
    pub fn delta_buffering_scope(&self) -> CdcRecordingScope {
        self.cdc.always_buffer_scope()
    }

    /// Inspect a base table's CDC provenance, enablement, and coverage floors.
    pub(crate) fn cdc_table_status(&self, table_id: TableId) -> CdcTableStatus {
        self.cdc.table_status(table_id, self.committed_ts())
    }

    /// Atomically replace the persisted internal [`CdcConfig`] in `CatalogData` (WAL-backed),
    /// reconcile per-object coverage floors, refresh the live recording policy, and propagate
    /// retention changes to base `.clog` GC and all active 6C view output epochs.
    pub fn set_cdc_config(&self, config: CdcConfig) -> Result<CdcConfig> {
        self.apply_cdc_config_mutation(|cfg, _| {
            *cfg = config;
            Ok(())
        })
    }

    /// Atomically read, mutate, validate, and persist the internal [`CdcConfig`] under the
    /// database's DDL and catalog persistence locks.
    pub fn update_cdc_config(&self, f: impl FnOnce(&mut CdcConfig)) -> Result<CdcConfig> {
        self.apply_cdc_config_mutation(|cfg, _| {
            f(cfg);
            Ok(())
        })
    }

    /// Fallible variant of [`Self::update_cdc_config`] used by SQL DDL (`ALTER TABLE ... DISABLE
    /// CDC`, `SET CDC RETENTION`) so checks against live `CdcConfig` run atomically under locks.
    pub(crate) fn update_table_cdc_config(
        &self,
        table_id: TableId,
        f: impl FnOnce(&mut CdcConfig) -> Result<()>,
    ) -> Result<CdcConfig> {
        self.apply_cdc_config_mutation(|cfg, cat| {
            if !cat.has_table(table_id) {
                return Err(Error::TableIdNotFound(table_id));
            }
            f(cfg)
        })
    }

    /// Fallible view-scoped variant of [`Self::update_cdc_config`] validating `view_id` against
    /// `CatalogState::views_catalog` under `catalog_persist_lock`.
    pub(crate) fn update_view_cdc_config(
        &self,
        view_id: ViewId,
        f: impl FnOnce(&mut CdcConfig) -> Result<()>,
    ) -> Result<CdcConfig> {
        self.apply_cdc_config_mutation(|cfg, cat| {
            require_cataloged_view(cat, view_id)?;
            f(cfg)
        })
    }

    /// Snapshot sorted `(TableId, name)` pairs for all live base tables (`SHOW CDC OBJECTS`).
    pub(crate) fn list_table_ids_and_names(&self) -> Vec<(TableId, String)> {
        let cat = self.catalog.read().unwrap();
        let mut out: Vec<(TableId, String)> = cat
            .tables_by_id
            .iter()
            .filter(|(tid, _)| !tid.is_system())
            .map(|(&tid, h)| (tid, h.schema_snapshot().name))
            .collect();
        out.sort_by_key(|(tid, _)| tid.0);
        out
    }

    /// Snapshot sorted `(ViewId, name)` pairs for all cataloged materialized views (`SHOW CDC OBJECTS`).
    pub(crate) fn list_view_ids_and_names(&self) -> Vec<(ViewId, String)> {
        let cat = self.catalog.read().unwrap();
        let mut out: Vec<(ViewId, String)> = cat
            .views_catalog
            .iter()
            .map(|v| (v.view_id, v.name.clone()))
            .collect();
        out.sort_by_key(|(vid, _)| vid.0);
        out
    }

    /// Set or clear (`None` or all-`None`) the per-table retention override for `table_id`.
    pub fn set_table_cdc_retention(
        &self,
        table_id: TableId,
        retention: Option<CdcRetentionOverride>,
    ) -> Result<CdcConfig> {
        self.apply_cdc_config_mutation(|cfg, cat| {
            if !cat.has_table(table_id) {
                return Err(Error::TableIdNotFound(table_id));
            }
            match retention {
                Some(ov) if !ov.is_empty() => {
                    cfg.table_retention.insert(table_id, ov);
                }
                _ => {
                    cfg.table_retention.remove(&table_id);
                }
            }
            Ok(())
        })
    }

    /// Set or clear (`None` or all-`None`) the per-view 6C output retention override for `view_id`.
    pub fn set_view_cdc_retention(
        &self,
        view_id: ViewId,
        retention: Option<CdcRetentionOverride>,
    ) -> Result<CdcConfig> {
        self.apply_cdc_config_mutation(|cfg, cat| {
            require_cataloged_view(cat, view_id)?;
            match retention {
                Some(ov) if !ov.is_empty() => {
                    cfg.view_retention.insert(view_id, ov);
                }
                _ => {
                    cfg.view_retention.remove(&view_id);
                }
            }
            Ok(())
        })
    }

    fn apply_cdc_config_mutation(
        &self,
        mutate: impl FnOnce(&mut CdcConfig, &CatalogState) -> Result<()>,
    ) -> Result<CdcConfig> {
        let (new_config, reconcile_res) = {
            // It can shorten what is retained.
            let _reserve = may_use_reserve();
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            let _persist = self.catalog_persist_lock.lock().unwrap();
            let candidate = {
                let cat = self.catalog.read().unwrap();
                if let Some(tid) = cat.incomplete_drop {
                    return Err(Error::RecoveryRequired(RecoveryCause::Table(tid)));
                }
                let mut candidate = cat.cdc_config.clone();
                mutate(&mut candidate, &cat)?;
                candidate.canonicalize();
                candidate.validate()?;
                if let CdcCaptureMode::Tables(ids) = &candidate.capture {
                    for &tid in ids {
                        if !cat.has_table(tid) {
                            return Err(Error::TableIdNotFound(tid));
                        }
                    }
                }
                for &tid in candidate.table_retention.keys() {
                    if !cat.has_table(tid) {
                        return Err(Error::TableIdNotFound(tid));
                    }
                }
                for &vid in candidate.view_retention.keys() {
                    if !cat.views_catalog.iter().any(|v| v.view_id == vid) {
                        return Err(Error::SqlPlan(format!(
                            "materialized view ID {} not found",
                            vid.0
                        )));
                    }
                }
                candidate
            };
            // Re-validate after canonicalization/catalog check and preflight `PageFull` before
            // mutating any live state.
            candidate.validate()?;
            let image = self.catalog_page_with_cdc_config(&candidate)?;
            let lsn = self.log_catalog_image(&image)?;
            self.catalog.write().unwrap().cdc_config = candidate.clone();
            self.install_logged_catalog_image(image, lsn)?;
            self.wal.sync_up_to(lsn)?;
            let reconcile_res = self
                .cdc
                .apply_config_and_reconcile(candidate.clone(), self.committed_ts());
            (candidate, reconcile_res)
        };

        // Release DDL gates before enforcing base GC / compaction and 6C epoch retention so
        // `Epoch::state` is never acquired under `checkpoint_gate` / `commit_ddl_gate` /
        // `catalog_persist_lock`.
        if new_config.has_age_retention() {
            let _ = self.view_checkpoints.ensure_running();
            self.view_checkpoints.poke();
        }
        if reconcile_res.is_ok() {
            let _ = self.cdc.collect_retention_and_disabled();
        }
        for view in self.views.views_in_order() {
            if let Some(epoch) = view.epoch() {
                epoch.apply_config(&new_config);
                let _ = epoch.collect();
            }
        }
        reconcile_res.map(|()| new_config)
    }

    /// Why the logical CDC stream is no longer known to be complete, if it is degraded.
    ///
    /// Degradation is recorded (first cause wins) when `Database::open` cannot project part of
    /// the WAL logical tail into `<db_dir>/cdc/`. A retryable degradation may heal on the next
    /// reopen; a permanent one is an acknowledged gap in the stream.
    pub fn cdc_degradation(&self) -> Option<CdcDegradation> {
        self.cdc.degradation()
    }

    /// Create a durable CDC consumer slot starting at `from_commit_ts` (inclusive).
    ///
    /// Takes `commit_ddl_gate.write()` for the same reason as
    /// [`Database::create_cdc_slot_with_snapshot`]: a commit decides whether to record a CDC
    /// frame *before* Stage 1 and publishes in Stage 3, so draining in-flight commits ensures
    /// no commit can publish after the slot exists without recording the slot's subscribed tables.
    pub fn create_cdc_slot(
        &self,
        name: &str,
        from_commit_ts: u64,
        subscription: CdcSubscription,
    ) -> Result<CdcSlot> {
        // Eagerly enforce hard age/byte retention before checking historical attachment.
        let _ = self.cdc.collect_retention_only();
        let (mut slot, _) = subscription.prepare(self, name)?;
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        slot.verify_schema(self)?;
        let latest = self.committed_ts();
        let floor = self
            .cdc
            .history_available_from_subscription(&slot.subscription, latest);
        if from_commit_ts.max(1) < floor {
            return Err(Error::CdcSlotExpired {
                slot: name.into(),
                requested_ts: from_commit_ts.max(1),
                min_available_ts: floor,
            });
        }
        slot.acked_commit_ts = from_commit_ts.saturating_sub(1);
        self.wal.sync_commits()?;
        self.cdc.create_slot_acked(slot, latest)
    }

    /// Atomically create a durable CDC slot aligned with a consistent MVCC snapshot transaction.
    ///
    /// Guarantees `snap.read_ts() == slot.acked_commit_ts` with zero gaps and zero duplicates
    /// between scanning `snap` and tailing `open_cdc_slot(name)`.
    ///
    /// The `commit_ddl_gate` is taken for **write** (not read) so that in-flight commits drain
    /// first — the same reason DDL and view registration take it exclusively. `record_cdc` is
    /// decided in `TxnState::commit` before Stage 1 and acted on in Stage 3, both under
    /// `commit_ddl_gate.read()`. A shared lock here excludes nothing, so with
    /// `cdc.enabled = false` a transaction that had already reserved `commit_ts` and decided
    /// "no CDC frame" could publish *after* the slot was pinned at the lower
    /// `published_commit_ts`: absent from the snapshot and absent from the tail, i.e. lost
    /// (F-004). Holding it exclusively makes the two cases exhaustive — a commit either
    /// publishes before the snapshot is taken (so the snapshot contains it) or decides after the
    /// slot exists (so `should_record()` is true and it emits a frame).
    ///
    /// The second case relies on the committing transaction still *having* its logical deltas to
    /// emit. Because a transaction that begins while nothing can consume deltas skips buffering
    /// them (`Database::delta_recording_armed`), there is a second window the exclusive gate
    /// does not cover: a transaction may have begun before this slot existed, dropped its
    /// deltas, and only then reach `commit` and observe `should_record() == true`. It would
    /// decide "record a frame" with nothing to put in it — absent from the snapshot (it
    /// publishes later) and absent from the tail (it has no deltas), i.e. the same lost commit.
    /// `TxnState::commit` therefore fails those transactions closed with
    /// [`Error::CdcConsumerRaced`] instead of committing a hole: the latch is armed here before
    /// the slot is published, so the caller's retry records its deltas and lands in the tail.
    pub fn create_cdc_slot_with_snapshot(
        self: &Arc<Self>,
        name: &str,
        subscription: CdcSubscription,
    ) -> Result<(CdcSlot, CdcSnapshot)> {
        let (mut slot, predicates) = subscription.prepare(self, name)?;
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _ddl_gate = self.commit_ddl_gate.write().unwrap();
        slot.verify_schema(self)?;
        let mut tables = match slot.subscription {
            CdcSubscription::View { .. } => unreachable!("rejected by prepare"),
            CdcSubscription::Tables(_) => slot.schemas.clone(),
            CdcSubscription::AllTables => self
                .list_tables()
                .iter()
                .map(|name| self.table_schema(self.table_id(name)?))
                .collect::<Result<Vec<_>>>()?,
        };
        tables.sort_by_key(|s| s.table_id);
        for table in &tables {
            self.check_complete_table(table.table_id)?;
        }
        let primary_keys = tables
            .iter()
            .map(|table| {
                let indexes = self.list_indexes(table.table_id)?;
                let key = indexes.into_iter().find(|index| index.is_primary);
                Ok(key.map_or_else(Vec::new, |index| index.column_indices))
            })
            .collect::<Result<_>>()?;
        self.wal.sync_commits()?;
        // The commit sequencer is taken only long enough to read a snapshot that coincides with
        // a quiescent publish cursor, then released *before* `create_slot_acked` -- which calls
        // `write_manifest_atomic` and therefore fsyncs twice. Holding `commit_publish_state`
        // across that I/O stalled the publish step of every concurrent commit for the whole
        // duration (F-017).
        //
        // Releasing it early does not widen the F-004 window: `commit_ddl_gate.write()` is still
        // held exclusively for this entire function, and both the point where a commit decides
        // `record_cdc` (Stage 1) and the point where it publishes (Stage 3) run under
        // `commit_ddl_gate.read()`. So no commit can publish, or decide, between taking the
        // snapshot below and the slot becoming durable: the two cases stay exhaustive -- a
        // commit either published before the gate was acquired (and is in the snapshot) or
        // decides after this returns (and sees the slot, so it records a frame).
        let snapshot = {
            let _pub_st = self.lock_commit_publish_state();
            self.txn_mgr.begin()
        };
        slot.acked_commit_ts = snapshot.read_ts;
        slot.bootstrap_pending = true;
        let txn = OwnedTransaction {
            temp: None,
            db: self.clone(),
            inner: TxnState::new(snapshot, self.cdc.recording_policy()),
        };
        let slot = self.cdc.create_slot_acked(slot, txn.read_ts())?;
        Ok((
            slot.clone(),
            CdcSnapshot {
                txn,
                tables,
                primary_keys,
                predicates,
                slot,
                log: self.cdc.clone(),
                memory: self.memory_mgr.clone(),
            },
        ))
    }

    /// Complete the initial copy of a slot by name and generation, so that the slot can be opened.
    ///
    /// Does the same as [`crate::CdcBootstrap::complete`] for a consumer that no longer has that
    /// handle, for example after a restart. Call it only after the complete snapshot is durable at
    /// the destination. Completing a generation again succeeds. Fails with
    /// [`Error::CdcStaleGeneration`] if the slot has another generation.
    pub fn complete_cdc_bootstrap(&self, slot: &str, generation: u64) -> Result<()> {
        let current = self.cdc.get_slot(slot)?;
        if current.generation != generation {
            return Err(Error::CdcStaleGeneration(slot.into()));
        }
        self.cdc.complete_bootstrap(&current)
    }

    /// Open an ad-hoc logical Z-set CDC reader starting at `from_commit_ts` (inclusive).
    pub fn open_cdc_reader(
        &self,
        from_commit_ts: u64,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<CdcReader> {
        CdcReader::new(Arc::clone(&self.cdc), from_commit_ts, None, table_filter)
    }

    /// Open a logical Z-set CDC reader resuming from a durable slot's `acked_commit_ts + 1`.
    pub fn open_cdc_slot(&self, name: &str) -> Result<CdcSlotReader> {
        // Eagerly enforce hard age/byte retention before checking slot validity.
        let _ = self.cdc.collect_retention_only();
        let slot = self.cdc.get_slot(name)?;
        if let Some(id) = slot.view_id()
            && let Some(err) = self.blocked_view_error_by_id(id)
        {
            return Err(err);
        }
        let epoch = slot
            .view_id()
            .and_then(|id| self.views.get_view_by_id(id))
            .and_then(|view| view.epoch());
        if let Some(ep) = &epoch {
            let _ = ep.collect_retention();
        }
        for original in slot.schemas.iter().filter(|_| slot.view_epoch.is_none()) {
            // A dropped ID can still be decoded from its saved binding.
            if let Ok(current) = self.table_schema(original.table_id) {
                crate::cdc::subscription::check_prefix(original, &current)?;
            }
        }
        CdcSlotReader::open(
            self.cdc.clone(),
            self.memory_mgr.clone(),
            slot,
            Arc::downgrade(&self.wal),
            epoch,
        )
    }

    /// Remove exactly one durable generation and wake blocked readers.
    pub fn drop_cdc_slot(&self, name: &str, generation: u64) -> Result<()> {
        let slot = self.cdc.get_slot(name)?;
        if let Some(id) = slot.view_id() {
            let view = self.views.get_view_by_id(id);
            let _enroll = view.as_ref().map(|view| view.lock_enrollment());
            self.cdc.drop_slot(name, generation)?;
            if let Some(view) = &view {
                // The slot kept the view in use until now.
                view.usage().touch();
            }
            if let Some(view) = &view
                && let Some(epoch) = view.epoch()
                && slot.view_epoch == Some(epoch.id())
            {
                // The slot is gone for good. If reclaiming fails, the next output tries again.
                let _ = epoch.collect();
                epoch.wake_readers();
                if epoch.stopped() {
                    view.set_epoch(None);
                    epoch.shutdown();
                }
            }
            return Ok(());
        }
        {
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            self.cdc.drop_slot(name, generation)?;
        }
        let _ = self.cdc.collect_garbage();
        Ok(())
    }

    /// Fail if a slot was replaced or can no longer deliver all changes after its position.
    pub(crate) fn check_cdc_slot(&self, slot: &CdcSlot) -> Result<()> {
        self.cdc.check_slot(slot)
    }

    /// List all durable CDC slots.
    pub fn list_cdc_slots(&self) -> Vec<CdcSlot> {
        self.cdc.list_slots()
    }
}

impl Database {
    /// Reserve and publish a monotonic system `commit_ts` for a DDL event while holding
    /// `commit_ddl_gate.write()` (so all in-flight user commits have already drained).
    ///
    /// Fallible because that drained-slot precondition is now checked rather than
    /// `debug_assert`ed (F-021); see
    /// [`crate::mvcc::txn::TxnManager::reserve_and_publish_system_commit_ts`].
    pub(super) fn reserve_ddl_commit_ts_locked(&self) -> Result<u64> {
        // The sequencer is taken *before* reserving. That is the lock order the commit path
        // already uses (`commit_publish_state`, then `TxnManager::state`, see
        // `CommitSlotGuard::finish_ok`), and it is what makes the drained-slot check race-free:
        // `TxnManager::committing` is emptied by `resolve_commit_slot` *under* this mutex, so
        // holding it excludes the window in which a slot is already resolved but
        // `next_publish_ts` has not yet advanced past it.
        let mut pub_st = self.lock_commit_publish_state();
        let ddl_ts = self.txn_mgr.reserve_and_publish_system_commit_ts()?;
        // With every user slot drained (now checked, above) `next_publish_ts == ddl_ts` holds,
        // so the `debug_assert_eq!` stays as the invariant's statement. Release builds get a
        // monotonic advance rather than a bare assignment: a lower `next_publish_ts` would
        // re-open a slot another committer has already resolved, which either double-publishes
        // a `commit_ts` or parks every waiter on the condvar. `max` cannot do that, and -- unlike
        // a checked error here -- it adds no way for a correct commit to fail, which matters
        // because `ddl_ts` is already reserved and published at this point.
        debug_assert_eq!(pub_st.next_publish_ts, ddl_ts);
        pub_st.next_publish_ts = pub_st.next_publish_ts.max(ddl_ts + 1);
        // `published_frontier` deliberately stays below `ddl_ts` here: the caller's
        // `PendingDdlFrame` advances it once the WAL write and the CDC append are done.
        self.commit_publish_cv.notify_all();
        Ok(ddl_ts)
    }

    /// Append a published DDL event's CDC frame, reporting a *committed* outcome if it fails.
    ///
    /// The catalog image is already installed and durable by this point and `ddl_ts` has already
    /// been published, so a bare append error would be indistinguishable from "the DDL did not
    /// happen" and invite a pointless retry. Mirror the user-commit path (F-002) and report
    /// `CommittedWithDegradedCdc`, which says plainly that the schema change stands and only the
    /// CDC stream is degraded. `CdcLog::append_committed` has already marked the log degraded, so
    /// a reopen re-projects this frame from `wal.log`.
    pub(super) fn append_ddl_cdc_frame(
        &self,
        pending_ddl: Option<PendingDdlFrame<'_>>,
    ) -> Result<()> {
        let Some(pending) = pending_ddl else {
            return Ok(());
        };
        let ddl_ts = pending.ddl_ts;
        #[cfg(test)]
        {
            let hook = self.test_before_ddl_cdc_append_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self.published_view_frontier(), ddl_ts);
            }
        }
        // `pending` drops at the end of this function, after the append, and only then advances
        // `published_frontier` past `ddl_ts`.
        self.cdc
            .append_committed(ddl_ts, TxnId::NONE, &pending.payload)
            .map_err(|err| Error::CommittedWithDegradedCdc {
                txn_id: TxnId::NONE,
                commit_ts: ddl_ts,
                source: Box::new(err),
            })
    }

    /// Queue a serialized catalog image (and optional `LogicalDdl` record) without auto-spilling
    /// the WAL. The caller has [admitted](Database::admit_ddl) both.
    pub(super) fn log_catalog_image_with_ddl(
        &self,
        buf: &PageBuf,
        ddl: Option<CdcDdlEvent>,
    ) -> Result<(Lsn, Option<PendingDdlFrame<'_>>)> {
        self.wal.syncs().check()?;
        let page_rec = WalRecord::PageImage {
            page_id: PageId::CATALOG,
            image: buf.as_slice().to_vec(),
        };
        if let Some(event) = ddl {
            let mut entry_bytes = Vec::new();
            encode_cdc_entry(&CdcEntry::Ddl(event), &mut entry_bytes)?;
            let frame_payload = pack_frame_entries(std::slice::from_ref(&entry_bytes))?;
            let ddl_ts = self.reserve_ddl_commit_ts_locked()?;
            // Constructed before the WAL append so an append error still advances the frontier.
            let pending = PendingDdlFrame {
                db: self,
                ddl_ts,
                payload: frame_payload,
            };
            let lsn = self.wal.append_batch_buffered(
                TxnId::NONE,
                &[
                    WalRecord::LogicalDdl {
                        commit_ts: ddl_ts,
                        payload: entry_bytes,
                    },
                    page_rec,
                ],
            )?;
            Ok((lsn, Some(pending)))
        } else {
            Ok((self.wal.append_buffered(TxnId::NONE, page_rec)?, None))
        }
    }

    /// See [`CatalogWriter::log`].
    pub(super) fn log_catalog_image(&self, buf: &PageBuf) -> Result<Lsn> {
        self.view_dropper.writer.log(buf)
    }

    /// Report a DDL catalog-install failure that left a reserved-and-published CDC `commit_ts`
    /// with no frame in the live stream.
    ///
    /// `install_logged_catalog_image` is an *uncertain* outcome: the WAL record is already
    /// queued, so recovery may or may not install the DDL. Speculatively appending the frame
    /// would therefore publish a DDL event that may never have happened. Instead the logical
    /// stream is marked degraded naming the DDL `commit_ts`, which (because a degraded log
    /// refuses later appends and `checkpoint()` will not truncate `wal.log` while the
    /// degradation is retryable) turns the former silent drop into a fail-safe gap that a reopen
    /// re-projects from the `LogicalDdl` record. The install error is returned unchanged.
    pub(super) fn degrade_cdc_for_failed_ddl_install(
        &self,
        pending_ddl: Option<&PendingDdlFrame<'_>>,
        err: Error,
    ) -> Error {
        if let Some(PendingDdlFrame { ddl_ts, .. }) = pending_ddl {
            self.cdc.mark_degraded(CdcDegradation {
                reason: format!(
                    "DDL catalog install failed after publishing CDC commit_ts {ddl_ts}: {err}"
                ),
                at_commit_ts: *ddl_ts,
                retryable: matches!(err, Error::Io(_))
                    || matches!(&err, Error::RecoveryRequired(c) if c.is_sync_failure()),
            });
        }
        err
    }
}

/// The effective per-transaction `.clog` frame payload ceiling: the configured
/// `cdc.max_txn_frame_bytes`, never above the hard segment-level `MAX_FRAME_PAYLOAD_LEN`.
fn effective_cdc_frame_limit(cdc: &CdcConfig) -> usize {
    cdc.max_txn_frame_bytes.clamp(1, MAX_FRAME_PAYLOAD_LEN)
}

/// Approximate in-memory footprint of one buffered logical delta row.
///
/// Only used to bound `TxnState::pending_deltas` (see `CdcConfig::max_txn_delta_bytes`), so an
/// estimate is enough: the inline `Value` enum storage for the whole row plus the heap payload
/// of the variable-length variants, which is what actually makes a row large. The `Vec<Value>`'s
/// own header and any spare capacity are ignored -- they are a constant per row that the row
/// cap already bounds.
pub(super) fn estimate_delta_row_bytes(values: &[Value]) -> usize {
    let mut total = std::mem::size_of_val(values);
    for value in values {
        total += match value {
            Value::VarChar(s) => s.len(),
            Value::VarBytes(b) => b.len(),
            Value::List { .. } => crate::types::value_heap_bytes(value),
            _ => 0,
        };
    }
    total
}

/// Reject a packed CDC frame that could never be appended to a `.clog` segment.
///
/// Both the commit path and `Database::open`'s WAL-tail projection apply this identical ceiling,
/// so a transaction that is rejected pre-commit can never later be rebuilt from the WAL.
pub(super) fn check_cdc_frame_fits(cdc: &CdcConfig, frame_len: usize) -> Result<()> {
    let limit = effective_cdc_frame_limit(cdc);
    if frame_len > limit {
        return Err(Error::Unsupported(format!(
            "transaction CDC frame is {frame_len} bytes, which exceeds the \
             {limit} byte per-transaction limit (cdc.max_txn_frame_bytes); \
             split the transaction into smaller commits"
        )));
    }
    Ok(())
}

fn require_cataloged_view(cat: &CatalogState, view_id: ViewId) -> Result<()> {
    if view_id.is_in_memory() {
        return Err(Error::SqlPlan(
            "in-memory views do not support CDC retention".into(),
        ));
    }
    if !cat.views_catalog.iter().any(|v| v.view_id == view_id) {
        return Err(Error::SqlPlan(format!(
            "materialized view ID {} not found",
            view_id.0
        )));
    }
    Ok(())
}
