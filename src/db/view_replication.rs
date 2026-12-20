//! Durable output slots. Enrollment owns the name before checking registration
//! again. DROP checks reservations under the registry write lock, before WAL.
use super::*;
use crate::cdc::{
    CdcBootstrap, CdcSubscription,
    subscription::Predicates,
    view_log::{Epoch, Output, RING, ViewCdcStats},
};
use crate::dbsp::checkpoint::ViewStore;
use crate::sql::opt::stats::StaticStatsProvider;

/// Immutable output at the slot's bootstrap cut. No MVCC transaction is held.
pub struct CdcViewSnapshot {
    snapshot: SpineSnapshot,
    slot: CdcSlot,
    log: Arc<CdcLog>,
    memory: Arc<MemoryManager>,
    predicates: Predicates,
}
impl CdcViewSnapshot {
    pub fn read_ts(&self) -> u64 {
        self.slot.acked_commit_ts
    }
    pub fn schema(&self) -> &arrow_schema::SchemaRef {
        self.snapshot.schema()
    }
    pub fn view_id(&self) -> ViewId {
        self.slot.view_id().unwrap()
    }
    /// Stream complete output rows with signed multiplicities. Call complete
    /// only after installing the full snapshot and generation durably.
    pub fn scan(self, mut on_batch: impl FnMut(ExecBatch) -> Result<()>) -> Result<CdcBootstrap> {
        self.log.check_slot(&self.slot)?;
        let cancelled = AtomicBool::new(false);
        let mut scan = self.snapshot.scan_all(&cancelled)?;
        while let Some(b) = scan.next_payload_batch()? {
            self.log.check_slot(&self.slot)?;
            if self.log.is_closed() {
                return Err(Error::Cancelled);
            }
            if let Some(selected) =
                self.predicates
                    .select(self.slot.schemas[0].table_id, 1, &b, &self.memory)?
            {
                on_batch(selected)?;
            }
        }
        self.log.check_slot(&self.slot)?;
        Ok(CdcBootstrap {
            log: self.log,
            slot: self.slot,
        })
    }
}

impl Database {
    /// Subscribe durably to all changes of a materialized view. The snapshot holds the view's
    /// contents at the slot's cut and the slot delivers every later commit. Opening the slot
    /// fails until the snapshot's scan has been completed.
    pub fn create_view_cdc_slot_with_snapshot(
        &self,
        name: &str,
        view_name: &str,
    ) -> Result<(CdcSlot, CdcViewSnapshot)> {
        self.snapshot_slot(name, view_name, None)
    }

    /// Like [`Database::create_view_cdc_slot_with_snapshot`], for the output rows for which a
    /// deterministic SQL Boolean expression over the view's columns is TRUE.
    pub fn create_filtered_view_cdc_slot_with_snapshot(
        &self,
        name: &str,
        view_name: &str,
        predicate: &str,
    ) -> Result<(CdcSlot, CdcViewSnapshot)> {
        self.snapshot_slot(name, view_name, Some(predicate))
    }

    /// Enroll a destination that already holds the view through `from_commit_ts - 1`. Another
    /// slot must have kept the view's output from there on.
    pub fn create_view_cdc_slot(
        &self,
        name: &str,
        view_name: &str,
        from_commit_ts: u64,
        predicate: Option<&str>,
    ) -> Result<CdcSlot> {
        self.with_view_slot(name, view_name, predicate, |view, mut slot, _| {
            slot.acked_commit_ts = from_commit_ts.checked_sub(1).ok_or_else(|| {
                Error::CdcInvalidSubscription("view start must be positive".into())
            })?;
            let epoch = view.epoch().filter(|e| !e.stopped()).ok_or_else(|| {
                Error::CdcInvalidSubscription(
                    "no retained view output, bootstrap a snapshot".into(),
                )
            })?;
            slot.view_epoch = Some(epoch.id());
            epoch.enroll(&slot)?;
            Ok(slot)
        })
    }

    fn snapshot_slot(
        &self,
        name: &str,
        view_name: &str,
        predicate: Option<&str>,
    ) -> Result<(CdcSlot, CdcViewSnapshot)> {
        self.with_view_slot(name, view_name, predicate, |view, mut slot, predicates| {
            slot.bootstrap_pending = true;
            let _enrollment = view.cdc_hub.begin_enrollment();
            let snapshot = if let Some(epoch) = view.epoch().filter(|e| !e.stopped()) {
                slot.view_epoch = Some(epoch.id());
                // Pinned before the capture, so retention cannot pass the snapshot's cut.
                let (durable, pin) = epoch.provision();
                let (cut, snapshot) = match view.refresh_mode() {
                    ViewRefreshMode::Async => {
                        // Recovered output can be ahead of the recovered state.
                        view.wait_for_commit_ts(durable, None)?;
                        view.at_output(|ts, s| (ts, s))
                    }
                    ViewRefreshMode::Sync => {
                        let _gate = self.commit_ddl_gate.write().unwrap();
                        (
                            self.published_view_frontier().min(self.latest_commit_ts()),
                            view.snapshot_output(),
                        )
                    }
                };
                pin.raise(cut);
                slot.acked_commit_ts = cut;
                epoch.fence(cut)?;
                epoch.enroll(&slot)?;
                snapshot
            } else {
                let _pass = self.view_checkpoints.lock_pass();
                if let Some(old) = view.epoch() {
                    old.shutdown();
                }
                slot.view_epoch = Some(slot.generation);
                let epoch = self.prepare_epoch(view, &slot, false)?;
                view.set_epoch(Some(epoch.clone()));
                let created = (|| {
                    let (cut, snapshot) = self
                        .view_checkpoints
                        .initial_output(view, &self.published_frontier)?;
                    slot.acked_commit_ts = cut;
                    epoch.initialize(&slot)?;
                    self.start_output(view, &epoch)?;
                    epoch.enroll(&slot)?;
                    Ok::<_, Error>(snapshot)
                })();
                // A slot whose installation had an unknown outcome stays, with its files.
                if created.is_err() && self.cdc.view_pin(epoch.id()).is_none() {
                    view.set_epoch(None);
                    epoch.shutdown();
                    epoch.discard();
                }
                created?
            };
            Ok((
                slot.clone(),
                CdcViewSnapshot {
                    snapshot,
                    slot,
                    log: self.cdc.clone(),
                    memory: self.memory_mgr.clone(),
                    predicates,
                },
            ))
        })
    }

    fn with_view_slot<T>(
        &self,
        name: &str,
        view_name: &str,
        predicate: Option<&str>,
        f: impl FnOnce(&Arc<MaterializedView>, CdcSlot, Predicates) -> Result<T>,
    ) -> Result<T> {
        let invalid = || Error::CdcInvalidSubscription(format!("no durable view '{view_name}'"));
        let view = self.get_view(view_name).ok_or_else(invalid)?;
        let _serialize = view.lock_enrollment();
        let id = view.view_id();
        struct Reserved<'a>(&'a CdcLog, &'a str);
        impl Drop for Reserved<'_> {
            fn drop(&mut self) {
                self.0.release_view_slot(self.1);
            }
        }
        let generation = self.cdc.reserve_view_slot(name, id)?;
        let _reserved = Reserved(&self.cdc, name);
        {
            if !self.views.is_registered(&view) || view.store().is_none() {
                return Err(invalid());
            }
            let entry = self
                .catalog
                .read()
                .unwrap()
                .views_catalog
                .iter()
                .find(|e| e.view_id == id)
                .cloned()
                .ok_or_else(invalid)?;
            let mut definition = Vec::new();
            entry.encode(&mut definition);
            let slot = CdcSlot {
                name: name.into(),
                generation,
                acked_commit_ts: 0,
                bootstrap_pending: false,
                subscription: CdcSubscription::View {
                    view_id: id,
                    predicate: predicate.map(str::to_owned),
                },
                view_epoch: None,
                expired_at: None,
                definition,
                schemas: vec![output_binding(&view)],
            };
            let predicates =
                crate::stack::preparing(&self.memory_mgr, || Predicates::compile(&slot))?;
            f(&view, slot, predicates)
        }
    }

    fn output_factory(&self) -> SpineFactory {
        SpineFactory::ephemeral(
            self.memory_mgr.clone(),
            self.spill_mgr.clone(),
            self.config.exec.spine_mem_budget_bytes,
            self.config.exec.target_batch_size,
            None,
        )
        .with_target_batch_bytes(self.config.exec.target_batch_bytes)
    }

    pub(super) fn prepare_epoch(
        &self,
        view: &MaterializedView,
        slot: &CdcSlot,
        recover: bool,
    ) -> Result<Arc<Epoch>> {
        let root = view.store().unwrap().dir().join("cdc");
        let cfg = self.cdc_config();
        Epoch::prepare(
            &root,
            slot,
            self.cdc.clone(),
            self.output_factory(),
            &cfg,
            recover,
        )
    }

    pub(super) fn start_output(
        &self,
        view: &Arc<MaterializedView>,
        epoch: &Arc<Epoch>,
    ) -> Result<()> {
        let plan = RepairPlan::new(self, view)?;
        let frontier = self.published_frontier.clone();
        let txn = self.txn_mgr.clone();
        let view = view.clone();
        let order = self.commit_ddl_gate.clone();
        let checkpoint = self.checkpoint_gate.clone();
        let wal = self.wal.clone();
        let relaxed = !self.config.sync_on_commit;
        let sync = view.refresh_mode() == ViewRefreshMode::Sync;
        let sync_cut = move || {
            (*frontier.lock().unwrap_or_else(|e| e.into_inner())).min(txn.latest_commit_ts())
        };
        // Output must never outlive the commits it belongs to. Otherwise a published commit is
        // durable already.
        let sync_wal = move || {
            if relaxed {
                // A reset between sampling a cut and this syncs the whole old WAL itself.
                let _reset = checkpoint.read().unwrap();
                wal.flush_sync()?;
            }
            Ok(())
        };
        epoch.start(move |epoch| {
            if plan.log.view_pin(epoch.id()).is_none() {
                return Ok(None);
            }
            // Read before the cut: a worker that has failed applies nothing more, so the cut
            // below is its last and all output before the error is written first.
            let ended = view.last_error();
            let cut = if sync {
                sync_cut()
            } else {
                view.applied_commit_ts()
            };
            if cut > epoch.durable() {
                sync_wal()?;
                if epoch.drain(cut)? {
                    plan.repair(epoch, &|| {
                        let through = epoch.rearm(|arm| {
                            if sync {
                                // No commit is between its handoff and the frontier.
                                let _order = order.write().unwrap();
                                arm(sync_cut());
                            } else {
                                view.at_output(|ts, _| arm(ts));
                            }
                        });
                        sync_wal().map(|()| through)
                    })?;
                }
            }
            Ok(ended)
        })
    }

    /// Replication progress of materialized view `name`, or `None` if no durable slot has
    /// subscribed to it since its last usable one was dropped.
    pub fn view_cdc_stats(&self, name: &str) -> Result<Option<ViewCdcStats>> {
        let applied = self.view_applied_commit_ts(name)?;
        Ok(self
            .get_view(name)
            .and_then(|view| view.epoch())
            .map(|epoch| epoch.stats(applied)))
    }
}

/// Replayed output on its way to an epoch, written in groups like the output of live commits.
#[derive(Default)]
pub(super) struct Backlog {
    items: Vec<Output>,
    bytes: usize,
}

impl Backlog {
    pub(super) fn push(&mut self, epoch: &Epoch, item: Output) -> Result<()> {
        if item.ts <= epoch.durable() {
            return Ok(());
        }
        self.bytes += item.delta.total_bytes_estimate();
        self.items.push(item);
        if self.items.len() >= RING || self.bytes >= epoch.backlog_limit() {
            let through = self.items.last().unwrap().ts;
            self.flush(epoch, through)?;
        }
        Ok(())
    }

    pub(super) fn flush(&mut self, epoch: &Epoch, through: u64) -> Result<()> {
        epoch.append(&self.items, through)?;
        self.items.clear();
        self.bytes = 0;
        Ok(())
    }
}

pub(super) fn output_binding(view: &MaterializedView) -> TableSchema {
    TableSchema {
        table_id: TableId(view.view_id().0),
        version: 1,
        name: view.name().into(),
        columns: view
            .output_columns()
            .iter()
            .zip(view.output_schema().fields())
            .map(|(c, field)| ColumnDef::new(&c.name, c.data_type, field.is_nullable()))
            .collect(),
    }
}

/// Only the lowered plan inputs are retained. The second set of circuits exists
/// solely during a missed handoff, with the same memory and file budgets.
struct RepairPlan {
    tables: HashMap<TableId, TableSchema>,
    views: HashMap<String, ViewLookupInfo>,
    chain: Vec<(Arc<MaterializedView>, Arc<ViewStore>)>,
    factory: SpineFactory,
    log: Arc<CdcLog>,
    directory: Arc<File>,
    /// Keeps the checkpoints and their base history while a replay reads them.
    lease: Arc<RwLock<()>>,
}
impl CircuitCatalog for RepairPlan {
    fn lookup_table_schema(&self, id: TableId) -> Result<TableSchema> {
        self.tables
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::InvalidSchema(format!("missing view input {id:?}")))
    }
    fn lookup_view_info(&self, name: &str) -> Option<ViewLookupInfo> {
        self.views.get(name).cloned()
    }
}
impl RepairPlan {
    fn new(db: &Database, target: &MaterializedView) -> Result<Self> {
        let mut needed = HashSet::from([target.view_id()]);
        let mut chain = Vec::new();
        let mut tables = HashMap::new();
        let mut views = HashMap::new();
        for v in db.views.views_in_order().into_iter().rev() {
            if !needed.contains(&v.view_id()) {
                continue;
            }
            if v.refresh_mode() == ViewRefreshMode::Sync {
                needed.extend(v.source_view_ids());
            }
            for &id in v.source_table_ids() {
                tables.insert(id, db.table_schema(id)?);
            }
            views.insert(
                v.name().into(),
                db.lookup_view_info(v.name()).ok_or(Error::Cancelled)?,
            );
            chain.push((v.clone(), v.store().ok_or(Error::Cancelled)?.clone()));
        }
        chain.reverse();
        Ok(Self {
            tables,
            views,
            chain,
            factory: db.output_factory(),
            log: db.cdc.clone(),
            directory: db.directory_lock.clone(),
            lease: db.view_checkpoints.replay.clone(),
        })
    }

    /// Compute the output after the durable cut from the checkpoints and the base log. `arm`
    /// accepts handoffs again and returns the cut up to which the replay has to go.
    ///
    /// Whatever goes wrong, the epoch still knows that it owes this replay.
    fn repair(&self, epoch: &Epoch, arm: &dyn Fn() -> Result<u64>) -> Result<()> {
        let mut through = arm()?;
        let mut commits = 0;
        let result = self.replay(epoch, arm, &mut through, &mut commits);
        epoch.note_repair(commits);
        match result {
            // What the replay needs is gone. No later attempt can do better.
            Err(Error::CdcSlotExpired { .. }) => epoch.expire(through),
            result => result,
        }
    }

    fn replay(
        &self,
        epoch: &Epoch,
        arm: &dyn Fn() -> Result<u64>,
        through: &mut u64,
        commits: &mut u64,
    ) -> Result<()> {
        // Catching up can take longer than filling the queue again. The circuits go on from
        // where they are, but not for ever, since a checkpoint waits for the lease.
        const ROUNDS: usize = 8;
        let memory = &self.factory.memory;
        let _lease = self.lease.read().unwrap_or_else(|e| e.into_inner());
        let mut circuits = Vec::new();
        let mut start = *through;
        for (v, store) in &self.chain {
            let manifest = store.load()?.ok_or_else(|| Error::CdcSlotExpired {
                slot: v.name().into(),
                requested_ts: epoch.durable() + 1,
                min_available_ts: *through + 1,
            })?;
            let graph = v.optimized_graph();
            let meta = compute_meta(graph, &StaticStatsProvider::default())?;
            let mut circuit = lower_plan_graph_to_circuit(
                graph,
                &meta,
                self,
                v.refresh_mode(),
                self.factory.clone(),
            )?;
            let slots = circuit
                .slots()
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>();
            let runs = store.open_runs(
                &manifest,
                &slots,
                memory,
                self.factory.spill.fd_pool(),
                &self.directory,
            )?;
            circuit.restore_slots(runs)?;
            start = start.min(manifest.checkpoint_ts);
            circuits.push((v, manifest.checkpoint_ts, circuit));
        }
        let target = self.chain.last().unwrap().0.view_id();
        let mut reader = CdcReader::new(
            self.log.clone(),
            start + 1,
            Some("view output repair".into()),
            Some(self.tables.keys().copied().collect()),
        )?;
        let mut backlog = Backlog::default();
        for _ in 0..ROUNDS {
            let (covered, gap) = self.log.observed_frontier().resolve(start);
            if covered < *through || gap.is_some_and(|(first, _)| first <= *through) {
                return Err(Error::CdcRepairRequired {
                    at_commit_ts: start + 1,
                    reason: "missing base projection".into(),
                });
            }
            while !epoch.stopped() {
                let frame = match reader.next_batch_through(memory, *through)? {
                    AdmittedReadOutcome::Batch(b) => b,
                    AdmittedReadOutcome::Empty => break,
                    AdmittedReadOutcome::TemporaryPressure {
                        needed,
                        observed_used,
                    } => {
                        return Err(Error::MemoryLimitExceeded {
                            requested: observed_used.saturating_add(needed),
                            limit: memory.limit_bytes(),
                        });
                    }
                    AdmittedReadOutcome::PermanentlyOversized { needed, limit } => {
                        return Err(Error::MemoryLimitExceeded {
                            requested: needed,
                            limit,
                        });
                    }
                };
                let ts = frame.batch.commit_ts;
                let txn = frame.batch.txn_id;
                let (deltas, _charge) = build_burst_table_deltas(vec![frame], None, memory)?;
                let mut outputs = HashMap::new();
                for (v, cut, c) in &mut circuits {
                    if ts <= *cut
                        || !(v
                            .source_table_ids()
                            .iter()
                            .any(|id| deltas.contains_key(id))
                            || v.source_view_ids()
                                .iter()
                                .any(|id| outputs.contains_key(id)))
                    {
                        continue;
                    }
                    let step = c.prepare_step(&deltas, &outputs)?;
                    let delta = c.apply_prepared(step).0;
                    if !delta.is_physically_empty() {
                        outputs.insert(v.view_id(), delta);
                    }
                }
                *commits += 1;
                if let Some(delta) = outputs.remove(&target) {
                    backlog.push(epoch, Output { ts, txn, delta })?;
                }
            }
            backlog.flush(epoch, *through)?;
            if epoch.stopped() || !epoch.needs_replay() {
                break;
            }
            *through = arm()?;
        }
        Ok(())
    }
}
