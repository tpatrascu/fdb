use super::*;
use crate::cdc::{CdcSlotReader, CdcSnapshot, CdcSubscription};

impl Database {
    pub fn cdc_stats(&self) -> CdcStats {
        self.cdc.stats()
    }

    /// Why the logical CDC stream is no longer known to be complete, if it is degraded.
    ///
    /// Degradation is recorded (first cause wins) when `Database::open` cannot project part of
    /// the WAL logical tail into `<db_dir>/cdc/`. A retryable degradation may heal on the next
    /// reopen; a permanent one is an acknowledged gap in the stream.
    pub fn cdc_degradation(&self) -> Option<CdcDegradation> {
        self.cdc.degradation()
    }

    /// Arm the monotonic logical-delta recording latch (see `Database::delta_recording_armed`).
    ///
    /// Every caller must arm **before** the consumer it is creating becomes visible, so that no
    /// transaction can begin between "consumer exists" and "latch set" and then skip the deltas
    /// that consumer needs. Arming speculatively (e.g. before a slot creation that then fails)
    /// is harmless: the latch only ever turns recording *on*.
    pub(super) fn arm_delta_recording(&self) {
        self.delta_recording_armed
            .store(true, AtomicOrdering::SeqCst);
    }

    /// Whether a transaction beginning now must buffer its logical Z-set deltas.
    pub(super) fn records_deltas(&self) -> bool {
        self.delta_recording_armed.load(AtomicOrdering::SeqCst)
    }

    /// Create a durable CDC consumer slot starting at `from_commit_ts` (inclusive).
    ///
    /// Takes `commit_ddl_gate.write()` for the same reason as
    /// [`Database::create_cdc_slot_with_snapshot`]: a commit decides whether to record a CDC
    /// frame *before* Stage 1 and publishes in Stage 3, so without draining the in-flight
    /// commits a transaction that decided "no CDC" while `cdc.enabled = false` could publish a
    /// `commit_ts` after the slot exists and emit no frame — an undetectable hole in the middle
    /// of the new slot's stream. After this returns, every commit that has not yet decided sees
    /// the slot and records.
    pub fn create_cdc_slot(
        &self,
        name: &str,
        from_commit_ts: u64,
        subscription: CdcSubscription,
    ) -> Result<CdcSlot> {
        let (mut slot, _) = subscription.prepare(self, name)?;
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        slot.verify_schema(self)?;
        let latest = self.latest_commit_ts();
        let floor = self.cdc.history_available_from(latest);
        if from_commit_ts.max(1) < floor {
            return Err(Error::CdcSlotExpired {
                slot: name.into(),
                requested_ts: from_commit_ts.max(1),
                min_available_ts: floor,
            });
        }
        slot.acked_commit_ts = from_commit_ts.saturating_sub(1);
        self.arm_delta_recording();
        if !self.config.sync_on_commit {
            self.wal.flush_sync()?;
        }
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
        if !self.config.sync_on_commit {
            self.wal.flush_sync()?;
        }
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
            self.arm_delta_recording();
            self.txn_mgr.begin()
        };
        slot.acked_commit_ts = snapshot.read_ts;
        slot.bootstrap_pending = true;
        let txn = OwnedTransaction {
            db: self.clone(),
            inner: TxnState::new(snapshot, self.records_deltas()),
        };
        let slot = self.cdc.create_slot_acked(slot, txn.read_ts())?;
        Ok((
            slot.clone(),
            CdcSnapshot {
                txn,
                tables,
                predicates,
                slot,
                log: self.cdc.clone(),
                memory: self.memory_mgr.clone(),
            },
        ))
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
        let slot = self.cdc.get_slot(name)?;
        let epoch = slot
            .view_id()
            .and_then(|id| self.views.get_view_by_id(id))
            .and_then(|view| view.epoch());
        for original in slot.schemas.iter().filter(|_| slot.view_epoch.is_none()) {
            // A dropped ID can still be decoded from its saved binding.
            if let Ok(current) = self.table_schema(original.table_id) {
                original.check_prefix(&current)?;
            }
        }
        CdcSlotReader::open(
            self.cdc.clone(),
            self.memory_mgr.clone(),
            slot,
            (!self.config.sync_on_commit).then(|| Arc::downgrade(&self.wal)),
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
        self.cdc.drop_slot(name, generation)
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
    /// the WAL.
    pub(super) fn log_catalog_image_with_ddl(
        &self,
        buf: &PageBuf,
        ddl: Option<CdcDdlEvent>,
    ) -> Result<(Lsn, Option<PendingDdlFrame<'_>>)> {
        let page_rec = WalRecord::PageImage {
            page_id: PageId::CATALOG,
            image: buf.as_slice().to_vec(),
        };
        if let Some(event) = ddl
            && self.cdc.should_record()
        {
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

    /// Queue a serialized catalog image without auto-spilling the WAL. An ordinary append may
    /// fail after queuing its record, so reclaiming staged pages on that error would leave a
    /// future flush able to publish a catalog referencing those freed pages. Publish first and
    /// report any I/O failure from `install_logged_catalog_image` as an uncertain outcome.
    pub(super) fn log_catalog_image(&self, buf: &PageBuf) -> Result<Lsn> {
        self.wal.append_buffered(
            TxnId::NONE,
            WalRecord::PageImage {
                page_id: PageId::CATALOG,
                image: buf.as_slice().to_vec(),
            },
        )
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
                retryable: matches!(err, Error::Io(_)),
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
