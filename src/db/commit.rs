use super::*;

impl Database {
    /// Acquire the Stage 3 commit sequencer, recovering from mutex poisoning instead of
    /// propagating it.
    ///
    /// A panic raised under this mutex used to make *every* later `commit()` panic at
    /// `.lock().unwrap()`, wedging the `Database` permanently (F-021). Recovering the guard is
    /// sound because [`CommitPublishState`] is a single `next_publish_ts: u64` whose repair is
    /// exactly what [`CommitSlotGuard::finish_ok`] and [`CommitSlotGuard::finish_err`]
    /// guarantee: both resolve their slot and advance `next_publish_ts` even when the work
    /// under the lock unwinds, so a recovered guard holds the value a panic-free run would have
    /// left. The advance is also clamped monotonically, so a recovered sequencer can never run
    /// backwards.
    pub(super) fn lock_commit_publish_state(&self) -> MutexGuard<'_, CommitPublishState> {
        self.commit_publish_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wait on the Stage 3 sequencer condvar, recovering from poisoning for the same reason as
    /// [`Database::lock_commit_publish_state`]. Panicking here would be strictly worse than
    /// anywhere else: the waiter would abandon its *own* unresolved slot, so every later
    /// committer would block on `commit_publish_cv` forever.
    fn wait_commit_publish<'a>(
        &'a self,
        guard: MutexGuard<'a, CommitPublishState>,
    ) -> MutexGuard<'a, CommitPublishState> {
        self.commit_publish_cv
            .wait(guard)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Database {
    /// Execute the 3-stage group commit pipeline (Option A WAL-to-CDC atomicity):
    /// 1. Stage 1 (`commit_assign_lock`): reserve monotonic `commit_ts` and atomically *buffer*
    ///    `LogicalDeltaChunk`(s) + `TxnCommit` via `wal.buffer_batch_with_tail`. No I/O and no
    ///    payload copying happen under the lock.
    /// 2. Stage 2 (unlocked when group commit is enabled): single durable WAL `fdatasync` epoch,
    ///    or only a write if `sync` does not wait for it.
    /// 3. Stage 3 (`commit_publish_state`): publish `Committed`, append committed frame to
    ///    `CdcLog`, and apply synchronous DBSP views in strict `commit_ts` order.
    pub(super) fn execute_commit_stages(
        &self,
        txn_id: TxnId,
        sync: CommitSync,
        wal_delta_chunks: &[WalRecord],
        cdc_frame_payload: Option<CdcFrameRef<'_>>,
        finished: &mut bool,
        apply_views: impl FnOnce(u64, TxnId) -> RetiredViewResources,
    ) -> Result<CommitStagesOk> {
        #[cfg(test)]
        {
            let hook = self.test_after_view_prepare_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        // The last moment to cancel. From here on, whether it commits is up to the log.
        stop::check()?;
        self.wal.syncs().check()?;
        let _shield = stop::shield();
        let mut assign_guard = Some(self.commit_assign_lock.lock().unwrap());
        let commit_ts = self.txn_mgr.reserve_commit_ts(txn_id)?;
        let mut slot_guard = CommitSlotGuard {
            db: self,
            txn_id,
            commit_ts,
            resolved: false,
        };
        let durability = catch_unwind(AssertUnwindSafe(|| {
            let commit_rec = WalRecord::TxnCommit { txn_id, commit_ts };
            // Buffer-only, by reference: encoding borrows the pre-encoded
            // `LogicalDeltaChunk` payloads instead of deep-cloning them into a temporary
            // `Vec<WalRecord>`, and performs no I/O. An empty `wal_delta_chunks` degenerates to
            // "buffer the `TxnCommit` alone" with no allocation at all, so the former fast path
            // is preserved rather than regressed (F-018).
            let (lsn, spill_target) =
                self.wal
                    .buffer_batch_with_tail(txn_id, wal_delta_chunks, commit_rec)?;
            if !sync.serialize {
                drop(assign_guard.take());
            }
            // Both the auto-spill `write(2)` and the durability flush happen *after*
            // `commit_assign_lock` is released, so Stage 1's hold time is a few `memcpy`s and
            // stays in the nanosecond range no matter how large the transaction is. When
            // `sync.serialize` is set the guard is deliberately held through Stage 2, exactly as
            // before.
            if let Some(target) = spill_target {
                self.wal.flush_write_only(target)?;
            }
            if sync.wait {
                self.wal.flush_up_to(lsn)?;
            } else {
                self.wal.flush_commit_unsynced(lsn)?;
            }
            Ok(lsn)
        }));
        let (error, panic) = match durability {
            Ok(Ok(lsn)) => {
                // Both outcomes travel back to `TxnState::commit` instead of short-circuiting
                // here: a Stage 3 CDC failure must not bypass the caller's `finished`
                // bookkeeping (clearing `pending_deltas` and enqueuing the hint sweeper) for a
                // transaction that is already committed, durable and published.
                #[cfg(test)]
                {
                    let hook = self.test_before_publish_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook(commit_ts);
                    }
                }
                let (view_outcome, cdc_outcome) =
                    slot_guard.finish_ok(lsn, cdc_frame_payload, finished, apply_views);
                return Ok(CommitStagesOk {
                    commit_ts,
                    view_outcome,
                    cdc_outcome,
                });
            }
            Ok(Err(err)) => (err, None),
            Err(payload) => (
                std::io::Error::other("WAL commit I/O unwound").into(),
                Some(payload),
            ),
        };
        drop(assign_guard);
        drop(apply_views);
        let error = slot_guard.finish_failed_commit(error, finished);
        if !*finished && let Some(payload) = panic {
            // Cancellation is durable. Resume the panic after the caller has
            // released the outer guards, so transaction Drop can safely undo.
            return Ok(CommitStagesOk {
                commit_ts,
                view_outcome: Err(payload),
                cdc_outcome: Ok(()),
            });
        }
        Err(error)
    }
}

/// How Stage 2 of a commit syncs the WAL.
#[derive(Clone, Copy)]
pub(super) struct CommitSync {
    /// Whether commits sync one after the other instead of in groups.
    pub(super) serialize: bool,
    /// Whether the commit is published only once it is durable, if `sync_on_commit` is set.
    pub(super) wait: bool,
}

/// What the 3-stage commit pipeline reports once the WAL commit itself did not fail outright.
///
/// Both failure channels are data rather than `?`-propagated errors so `TxnState::commit` can
/// finish its bookkeeping first and keep the existing panic-resume ordering.
pub(super) struct CommitStagesOk {
    pub(super) commit_ts: u64,
    /// `Err` carries a panic payload (from applying prepared DBSP views, or from a durable
    /// cancellation) that the caller resumes after releasing its outer guards.
    pub(super) view_outcome: std::thread::Result<()>,
    /// `Err` when Stage 3 could not append the logical CDC frame. The transaction *is*
    /// committed; the caller reports `Error::CommittedWithDegradedCdc` after its bookkeeping.
    pub(super) cdc_outcome: Result<()>,
}

pub(super) struct CommitSlotGuard<'a> {
    db: &'a Database,
    txn_id: TxnId,
    commit_ts: u64,
    resolved: bool,
}

impl CommitSlotGuard<'_> {
    fn finish_failed_commit(&mut self, commit_error: Error, finished: &mut bool) -> Error {
        // A failed append can leave a buffered commit marker, and a failed sync
        // can leave a replayable one on disk. Persist its cancellation before
        // reporting a definite failure or allowing Drop to undo row versions.
        let cancellation = catch_unwind(AssertUnwindSafe(|| {
            let abort_lsn = self.db.wal.append_buffered(
                self.txn_id,
                WalRecord::TxnAbort {
                    txn_id: self.txn_id,
                },
            )?;
            self.db.wal.sync_up_to(abort_lsn)
        }))
        .unwrap_or_else(|_| Err(std::io::Error::other("WAL cancellation I/O unwound").into()));
        self.finish_err();
        match cancellation {
            Ok(()) => {
                self.db.txn_mgr.mark_aborted(self.txn_id);
                commit_error
            }
            Err(abort_error) => {
                // Keep the unresolved transaction out of live snapshots and leave its
                // row versions intact for recovery. Drop must not physically undo them.
                *finished = true;
                Error::CommitOutcomeUnknown {
                    txn_id: self.txn_id,
                    commit_error: Box::new(commit_error),
                    abort_error: Box::new(abort_error),
                }
            }
        }
    }

    /// Stage 3's logical CDC append.
    ///
    /// Factored out of [`CommitSlotGuard::finish_ok`] purely so it can run inside that
    /// function's `catch_unwind` (F-021) without nesting the `#[cfg(test)]` hook inside a
    /// closure inside a `match`. The behaviour is unchanged.
    fn append_stage3_cdc_frame(&self, cdc_frame_payload: Option<CdcFrameRef<'_>>) -> Result<()> {
        let Some(CdcFrameRef {
            payload: frame_payload,
            ticket,
        }) = cdc_frame_payload
        else {
            self.db.cdc.note_empty_commit(self.commit_ts);
            return Ok(());
        };
        #[cfg(test)]
        let should_append = {
            let hook = self.db.test_before_cdc_append_hook.lock().unwrap().take();
            match hook {
                Some(f) => f(self.commit_ts),
                None => Ok(true),
            }
        };
        #[cfg(not(test))]
        let should_append: Result<bool> = Ok(true);

        match should_append {
            Ok(true) => self.db.cdc.append_committed_ticketed(
                self.commit_ts,
                self.txn_id,
                frame_payload,
                ticket,
            ),
            // A skipped append models a crash *before* Stage 3 wrote anything, so the log
            // stays healthy and the reopen's WAL-tail projection restores the frame.
            Ok(false) => Ok(()),
            #[cfg(test)]
            Err(err) => {
                self.db.cdc.record_append_failure(self.commit_ts, &err);
                Err(err)
            }
            #[cfg(not(test))]
            Err(err) => Err(err),
        }
    }

    fn finish_ok(
        &mut self,
        lsn: Lsn,
        cdc_frame_payload: Option<CdcFrameRef<'_>>,
        finished: &mut bool,
        apply_views: impl FnOnce(u64, TxnId) -> RetiredViewResources,
    ) -> (std::thread::Result<()>, Result<()>) {
        let mut pub_st = self.db.lock_commit_publish_state();
        while pub_st.next_publish_ts < self.commit_ts {
            pub_st = self.db.wait_commit_publish(pub_st);
        }
        debug_assert_eq!(pub_st.next_publish_ts, self.commit_ts);

        // Publication and the Stage 3 CDC append run under `catch_unwind` for exactly the
        // reason the view apply below always has (F-021). A panic escaping from here while
        // `commit_publish_state` was held poisoned the sequencer -- so every later `commit()`
        // panicked at `.lock().unwrap()` -- and left this slot unresolved, so every other
        // committer waited on `commit_publish_cv` forever. The payload is carried out instead
        // and resumed by `TxnState::commit` once it has released its outer guards, which is the
        // contract that was already in place for a view-apply panic.
        let mut cdc_outcome: Result<()> = Ok(());
        let publish_outcome = catch_unwind(AssertUnwindSafe(|| {
            self.db
                .txn_mgr
                .publish_commit(self.txn_id, self.commit_ts, lsn);
            // The WAL and MVCC outcome are committed. Transaction Drop must never undo
            // the base rows if applying an already prepared view panics or CDC append errors.
            // This stays at exactly this point -- immediately after publication, before the CDC
            // append -- so a Stage 3 CDC failure can never undo rows that are already committed
            // and published.
            *finished = true;
            cdc_outcome = self.append_stage3_cdc_frame(cdc_frame_payload);
        }));

        // A panic between publication and a *confirmed* CDC append leaves this `commit_ts`'s
        // frame unconfirmed, so the log has to be degraded here for the same reason
        // `CdcLog::append_committed` degrades on an error (F-002): otherwise the next commit
        // appends `commit_ts + 1` cleanly, `last_commit_ts` advances past the hole, and the
        // reopen's WAL-tail projection -- which only projects `commit_ts > cdc_last_ts` -- can
        // never refill it. `retryable: false`, because a panic is a permanent defect rather
        // than a transient `Error::Io`. This must run *before* `next_publish_ts` advances
        // below, or a waiting committer could append past the gap first.
        if publish_outcome.is_err() && *finished && cdc_frame_payload.is_some() {
            self.db.cdc.mark_degraded(CdcDegradation {
                reason: format!(
                    "Stage 3 CDC append panicked at commit_ts {}; the frame was never confirmed",
                    self.commit_ts
                ),
                at_commit_ts: self.commit_ts,
                retryable: false,
            });
        }

        // Keep publication ordered until apply returns or unwinds, then move the
        // sequencer forward before the caller resumes the panic outside its locks.
        //
        // The apply is skipped only when *publication itself* unwound (`*finished` is still
        // false): the commit is not visible, so pushing its deltas into the DBSP views would
        // publish rows no snapshot can see. After a CDC panic the transaction *is* published,
        // so the views must still be applied or they would silently lag the base tables.
        let (view_outcome, retired_views) = if *finished {
            match catch_unwind(AssertUnwindSafe(|| {
                #[cfg(test)]
                {
                    let hook = self.db.test_apply_views_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                #[cfg(test)]
                let _probe = {
                    self.db
                        .test_stage3_view_applies
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    crate::test_alloc::Probe::start(&self.db.test_stage3_view_allocs)
                };
                apply_views(self.commit_ts, self.txn_id)
            })) {
                Ok(retired) => (Ok(()), Some(retired)),
                Err(payload) => {
                    self.db.views.mark_output_gap(self.commit_ts);
                    (Err(payload), None)
                }
            }
        } else {
            drop(apply_views);
            (Ok(()), None)
        };
        // Monotonic rather than a bare `= self.commit_ts + 1`. The wait loop above already
        // establishes `next_publish_ts >= self.commit_ts`, so the `debug_assert_eq!` is really
        // checking `==`; keep it as the invariant's statement, but never let a release build
        // move the sequencer *backwards* if it is ever violated. A backwards move re-opens a
        // slot another committer has already resolved, which double-publishes a `commit_ts` or
        // parks every waiter on the condvar -- a silent corruption strictly worse than the
        // stale-but-monotonic cursor `max` leaves. A checked error here is not an option: the
        // transaction is already committed, durable and published by this point, so failing
        // would invent a new way for a correct commit to be reported as broken.
        pub_st.next_publish_ts = pub_st.next_publish_ts.max(self.commit_ts + 1);
        self.db.advance_published_frontier(pub_st.next_publish_ts);
        self.resolved = true;
        self.db.commit_publish_cv.notify_all();
        // Release `commit_publish_state` BEFORE dropping retired spine runs/files so unlink I/O
        // and deallocation never execute under the publication lock (HTAP Stage-3 safety).
        drop(pub_st);
        drop(retired_views);

        // One panic payload travels back, through the channel the caller already resumes. The
        // publish/CDC payload wins over a view-apply payload: it is the earlier panic and hence
        // the likelier root cause.
        let view_outcome = match publish_outcome {
            Err(payload) => Err(payload),
            Ok(()) => view_outcome,
        };
        (view_outcome, cdc_outcome)
    }

    fn finish_err(&mut self) {
        if self.resolved {
            return;
        }
        let mut pub_st = self.db.lock_commit_publish_state();
        while pub_st.next_publish_ts < self.commit_ts {
            pub_st = self.db.wait_commit_publish(pub_st);
        }
        debug_assert_eq!(pub_st.next_publish_ts, self.commit_ts);
        self.db
            .txn_mgr
            .abort_committing(self.txn_id, self.commit_ts);
        // Monotonic for the same reason as in `finish_ok`; see the comment there.
        pub_st.next_publish_ts = pub_st.next_publish_ts.max(self.commit_ts + 1);
        self.db.advance_published_frontier(pub_st.next_publish_ts);
        self.resolved = true;
        self.db.commit_publish_cv.notify_all();
    }
}

impl Drop for CommitSlotGuard<'_> {
    fn drop(&mut self) {
        if !self.resolved {
            self.finish_err();
        }
    }
}
