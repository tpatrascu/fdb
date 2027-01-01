use super::codec::Sink;
use super::*;
use crate::cdc::CdcConfig;
use crate::storage::usage::{Reserve, UNNEEDED_SEGMENT_BYTES};

/// Commits a queue can hold, whatever their size.
pub(crate) const RING: usize = 256;
const FIRST_BACKOFF: Duration = Duration::from_millis(10);
const MAX_BACKOFF: Duration = Duration::from_secs(2);
/// How long the writer gathers commits without output before it records that it covers them.
const IDLE: Duration = Duration::from_millis(100);

/// Output retained for a snapshot that has no slot yet. The caller holds the enrollment lock
/// of the view, so there is one at a time.
pub(crate) struct Provision<'a>(&'a Epoch);

impl Provision<'_> {
    /// The pin starts at a cut the epoch still covers and only moves up.
    pub(crate) fn raise(&self, cut: u64) {
        let mut st = lock(&self.0.state);
        debug_assert!(st.provisional.is_some_and(|old| old <= cut));
        st.provisional = Some(cut);
    }
}

impl Drop for Provision<'_> {
    fn drop(&mut self) {
        lock(&self.0.state).provisional = None;
    }
}

impl Epoch {
    pub(crate) fn prepare(
        root: &Path,
        slot: &CdcSlot,
        log: Arc<CdcLog>,
        factory: SpineFactory,
        config: &CdcConfig,
        recover: bool,
    ) -> Result<Arc<Self>> {
        let binding = Binding::new(
            root,
            slot,
            factory.memory.clone(),
            factory.spill.fd_pool().clone(),
        );
        let current = if recover {
            binding.load(false)?
        } else {
            Manifest {
                initial: 0,
                floor: 1,
                durable: 0,
                segments: vec![],
            }
        };
        // Unlike codec scratch, neither charge can drain to make room for an async step.
        let mut metadata =
            factory
                .memory
                .reserve_with_kind("view_output", ReservationKind::ViewOutput, None);
        metadata.try_grow(current.metadata_bytes())?;
        let mut charge = metadata.sibling("view_output");
        charge.try_grow(2 * RING * size_of::<Output>())?;
        let queue = Queue {
            items: VecDeque::with_capacity(RING),
            retained: ViewOutputBytes::new(&factory.memory),
            missing: None,
            replay: None,
            poked: false,
            published: false,
            high_water: (0, 0),
            charge,
        };
        let retention = config.effective_view_retention(binding.id);
        let cap = retention.max_retention_bytes as u64;
        let target = Self::segment_target(config.segment_size_bytes, cap);
        let last_wall_time_ms = current
            .segments
            .iter()
            .map(|s| s.max_wall_time_ms)
            .max()
            .unwrap_or(0);
        Ok(Arc::new(Self {
            covered: AtomicU64::new(current.durable),
            binding,
            log,
            factory,
            state: Mutex::new(State {
                current,
                pending: None,
                metadata,
                provisional: None,
                retention,
                target,
                last_wall_time_ms,
                attempts: 0,
                failure: None,
                database_full: None,
                stalled: false,
                terminal: None,
                ended: false,
            }),
            changed: Condvar::new(),
            retired: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            queue: Mutex::new(queue),
            wake: Condvar::new(),
            thread: Mutex::new(None),
            counters: Counters::default(),
        }))
    }

    fn segment_target(segment_size_bytes: usize, cap: u64) -> u64 {
        // Retention drops whole segments. Keep them well below the cap, but few.
        (segment_size_bytes as u64)
            .min(cap / 8)
            .max(cap / 65_536)
            .max(1)
    }

    /// Apply a live `CdcConfig` update to this view output epoch's retention policy.
    ///
    /// Callers must invoke [`Epoch::collect`] afterwards (outside DDL gates) so tightened
    /// caps or age ceilings take effect immediately.
    pub(crate) fn apply_config(&self, config: &CdcConfig) {
        let mut st = lock(&self.state);
        let retention = config.effective_view_retention(self.binding.id);
        let cap = retention.max_retention_bytes as u64;
        st.retention = retention;
        st.target = Self::segment_target(config.segment_size_bytes, cap);
        drop(st);
        // Its output may expire earlier now.
        self.poke();
    }

    /// If the size of the database is limited, also the last segment can go once all slots have it.
    fn gives_back_last(&self, seg: &Segment) -> bool {
        self.binding.pool.is_limited() && seg.bytes >= UNNEEDED_SEGMENT_BYTES
    }

    fn has_reclaimable_segment(
        &self,
        m: &Manifest,
        pin: u64,
        retention: &CdcEffectiveRetention,
        now_ms: u64,
    ) -> bool {
        let Some(seg0) = m.segments.first() else {
            return false;
        };
        let cap = retention.max_retention_bytes as u64;
        let min_ms = retention.min_retention_secs.saturating_mul(1000);
        let max_ms = retention.max_retention_secs.saturating_mul(1000);
        let age_ms = now_ms.saturating_sub(seg0.max_wall_time_ms);
        let age_expired = retention.max_retention_secs > 0 && age_ms >= max_ms;
        let replaced = m.segments.len() >= 2 || self.gives_back_last(seg0);
        let acked_reclaimable = seg0.last <= pin && replaced && age_ms >= min_ms;
        m.bytes() > cap || age_expired || acked_reclaimable
    }

    pub(crate) fn id(&self) -> u64 {
        self.binding.epoch
    }

    pub(crate) fn durable(&self) -> u64 {
        self.covered.load(Ordering::Acquire)
    }

    pub(crate) fn stopped(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }

    pub(crate) fn validate(
        &self,
        slot: &CdcSlot,
        checkpoint: Option<u64>,
        head: u64,
    ) -> Result<()> {
        let st = lock(&self.state);
        let m = &st.current;
        if slot.view_epoch != Some(self.id())
            || m.check(slot).is_err()
            || m.durable > head
            || checkpoint.is_some_and(|c| c > m.durable || c < m.initial)
        {
            return Err(corrupt(
                &self.binding.current(),
                0,
                format!(
                    "inconsistent cuts: slot '{}' acknowledged {}, checkpoint {checkpoint:?}, \
                     output {}..={}, committed head {head}",
                    slot.name, slot.acked_commit_ts, m.floor, m.durable
                ),
            ));
        }
        Ok(())
    }

    /// Remove what a crash left beyond the manifest, and settle which manifest that is: the
    /// rename that made it current may not have been synced. Only while the database opens.
    pub(crate) fn clean_tail(&self) -> Result<()> {
        let st = lock(&self.state);
        for seg in &st.current.segments {
            if fs::metadata(&seg.file.path)?.len() > seg.bytes {
                self.binding.pool.with_permit(|| {
                    OpenOptions::new()
                        .write(true)
                        .open(&seg.file.path)?
                        .set_len(seg.bytes)?;
                    Ok(())
                })?;
            }
        }
        manifest::sweep_segments(&self.binding.dir, &st.current.segments)?;
        reached(&self.binding.dir, Step::ManifestDirSync)?;
        sync_dir(&self.binding.dir)
    }

    /// Create the files of a new epoch that covers nothing but its first snapshot.
    pub(crate) fn initialize(&self, slot: &CdcSlot) -> Result<()> {
        let dir = &self.binding.dir;
        let root = dir.parent().unwrap();
        crate::private_fs::create_dir_all(dir)?;
        if !root.symlink_metadata()?.is_dir() {
            return Err(corrupt(root, 0, "invalid output directory"));
        }
        sync_dir(root.parent().unwrap())?;
        sync_dir(root)?;
        let mut st = lock(&self.state);
        let cut = slot.acked_commit_ts;
        let m = Manifest {
            initial: cut,
            floor: cut + 1,
            durable: cut,
            segments: vec![],
        };
        self.binding.publish(&m)?;
        st.current = m;
        self.covered.store(cut, Ordering::Release);
        Ok(())
    }

    pub(crate) fn enroll(&self, slot: &CdcSlot) -> Result<()> {
        let mut st = lock(&self.state);
        if self.stopped() || slot.view_epoch != Some(self.id()) {
            return Err(Error::CdcInvalidSubscription(
                "the view output was retired during enrollment, retry".into(),
            ));
        }
        self.settle(&mut st)?;
        st.current.check(slot)?;
        self.log.install_view_slot(slot)
    }

    /// Keep all output after the current durable cut, until the guard is dropped or a slot
    /// takes over. Returns that cut. A snapshot must not be older.
    pub(crate) fn provision(&self) -> (u64, Provision<'_>) {
        let mut st = lock(&self.state);
        let cut = st.current.durable;
        st.provisional = Some(cut);
        (cut, Provision(self))
    }

    pub(crate) fn terminal(&self, error: crate::dbsp::view::ViewTerminalError) {
        lock(&self.state).terminal = Some(error);
        self.poke();
    }

    /// Have the writer run a step now, even if it is backing off.
    fn poke(&self) {
        lock(&self.queue).poked = true;
        self.wake.notify_all();
    }

    /// Commits were published that may have had no output. Called for every commit, so it wakes
    /// the writer only once per step.
    pub(crate) fn note_published(&self) {
        let mut q = lock(&self.queue);
        if !std::mem::replace(&mut q.published, true) {
            drop(q);
            self.wake.notify_one();
        }
    }

    /// Time until the oldest output is too old to keep.
    fn next_expiry(&self) -> Option<Duration> {
        let st = lock(&self.state);
        // `collect_retention` leaves an unsettled publication alone. The next output settles it.
        if st.retention.max_retention_secs == 0 || st.pending.is_some() {
            return None;
        }
        let oldest = st.current.segments.first()?.max_wall_time_ms;
        let max_ms = st.retention.max_retention_secs.saturating_mul(1000);
        // If it could not be removed just now, do not try again at once.
        let left = self.log.time_until(oldest.saturating_add(max_ms));
        Some(left.max(IDLE))
    }

    /// Wake blocked readers so that they look at their slot again. Going through the state
    /// lock means none can be between its check and its wait.
    pub(crate) fn wake_readers(&self) {
        drop(lock(&self.state));
        self.changed.notify_all();
    }

    /// Wait until output is durable through `cut`. Fails once a step that began after the call
    /// has failed. `Ok` after the epoch is retired, since no slot needs the output then.
    pub(crate) fn fence(&self, cut: u64) -> Result<()> {
        if self.durable() >= cut {
            return Ok(());
        }
        let start = Instant::now();
        let mut st = lock(&self.state);
        let before = st.attempts;
        drop(st);
        self.poke();
        st = lock(&self.state);
        let result = loop {
            if st.current.durable >= cut || self.retired.load(Ordering::Acquire) {
                break Ok(());
            }
            if self.log.is_closed() || self.stopped() {
                break Err(Error::Cancelled);
            }
            if let Some((attempt, reason)) = &st.failure
                && *attempt > before
            {
                if let Some((used, limit)) = st.database_full {
                    break Err(Error::DatabaseFull { used, limit });
                }
                break Err(Error::CdcRepairRequired {
                    at_commit_ts: st.current.durable + 1,
                    reason: reason.clone(),
                });
            }
            st = self
                .changed
                .wait_timeout(st, IDLE)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        };
        drop(st);
        let c = &self.counters;
        c.waits.fetch_add(1, Ordering::Relaxed);
        c.wait_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        result
    }

    /// Stage 3 handoff. Neither allocates nor waits for anything but the queue lock, under
    /// which nothing else is done than moving entries.
    pub(crate) fn enqueue(&self, ts: u64, txn: TxnId, delta: &SpineSnapshot) {
        let n = delta.total_bytes_estimate();
        let mut q = lock(&self.queue);
        // A recovering async view passes through output that is already durable.
        if self.stopped() || ts <= self.durable() || q.missing.is_some() {
            return;
        }
        if q.items.len() == RING || !q.retained.try_grow(n) {
            q.missing = Some(ts);
            self.counters.overflows.fetch_add(1, Ordering::Relaxed);
        } else {
            q.items.push_back(Output {
                ts,
                txn,
                delta: delta.clone(),
            });
            q.high_water.0 = q.high_water.0.max(q.items.len());
            q.high_water.1 = q.high_water.1.max(q.retained.bytes());
        }
        drop(q);
        self.wake.notify_one();
    }

    /// The output of commit `ts` may not have been handed off.
    pub(crate) fn mark_missing(&self, ts: u64) {
        let mut q = lock(&self.queue);
        q.missing = Some(q.missing.map_or(ts, |old| old.min(ts)));
    }

    /// Settle a manifest whose publication had an unknown outcome by publishing it again.
    fn settle(&self, st: &mut State) -> Result<()> {
        let Some(m) = &st.pending else {
            return Ok(());
        };
        self.binding.publish(m)?;
        let m = st.pending.take().unwrap();
        for s in &st.current.segments {
            if s.last < m.floor {
                s.file.retire(s.bytes);
            }
        }
        let _ = st.metadata.resize(m.metadata_bytes());
        self.covered.store(m.durable, Ordering::Release);
        st.current = m;
        self.counters.groups.fetch_add(1, Ordering::Relaxed);
        self.changed.notify_all();
        Ok(())
    }

    /// Reclaim what `m` need not retain and make it current. Slots that retention overtakes are
    /// durably expired before anything they need can go.
    fn publish(&self, st: &mut State, mut m: Manifest) -> Result<()> {
        debug_assert!(st.pending.is_none());
        let Some(slots) = self.log.view_pin(self.id()) else {
            self.retire_locked(st);
            return Ok(());
        };
        let pin = st.provisional.map_or(slots, |p| p.min(slots));
        let now_ms = self.log.now_ms();
        let cap = st.retention.max_retention_bytes as u64;
        let min_ms = st.retention.min_retention_secs.saturating_mul(1000);
        let max_ms = st.retention.max_retention_secs.saturating_mul(1000);
        let mut retained = m.bytes();
        let mut removed = 0;
        for (i, seg) in m.segments.iter().enumerate() {
            let age_ms = now_ms.saturating_sub(seg.max_wall_time_ms);
            let age_expired = st.retention.max_retention_secs > 0 && age_ms >= max_ms;
            let byte_exceeded = retained > cap;
            let replaced = i + 1 < m.segments.len() || self.gives_back_last(seg);
            let acknowledged = seg.last <= pin && replaced && age_ms >= min_ms;
            if !age_expired && !byte_exceeded && !acknowledged {
                break;
            }
            retained -= seg.bytes;
            m.floor = seg.last + 1;
            removed += 1;
        }
        m.segments.drain(..removed);
        if m.floor > slots + 1 {
            self.expire_slots(m.floor)?;
            if self.log.view_pin(self.id()).is_none() {
                self.retire_locked(st);
                return Ok(());
            }
        }
        st.metadata
            .resize(m.metadata_bytes().max(st.current.metadata_bytes()))?;
        for s in &m.segments {
            s.file.keep();
        }
        st.pending = Some(m);
        self.settle(st)
    }

    /// Apply acknowledgements, wall-clock expiration, and removed slots to retention.
    pub(crate) fn collect(&self) -> Result<()> {
        let mut st = lock(&self.state);
        if self.stopped() {
            return Ok(());
        }
        let Some(slots) = self.log.view_pin(self.id()) else {
            self.retire_locked(&mut st);
            return Ok(());
        };
        self.settle(&mut st)?;
        let pin = st.provisional.map_or(slots, |p| p.min(slots));
        let now_ms = self.log.now_ms();
        if !self.has_reclaimable_segment(&st.current, pin, &st.retention, now_ms) {
            return Ok(());
        }
        let m = st.current.clone();
        self.publish(&mut st, m)
    }

    /// Eagerly enforce byte/age retention ceilings without disturbing an unsettled writer
    /// publication or prematurely retiring an epoch that has not yet enrolled its first slot.
    pub(crate) fn collect_retention(&self) -> Result<()> {
        let mut st = lock(&self.state);
        if self.stopped() || st.pending.is_some() {
            return Ok(());
        }
        let Some(seg0) = st.current.segments.first() else {
            return Ok(());
        };
        if self.log.view_pin(self.id()).is_none() {
            if st.provisional.is_none() {
                self.retire_locked(&mut st);
            }
            return Ok(());
        }
        let now_ms = self.log.now_ms();
        let cap = st.retention.max_retention_bytes as u64;
        let max_ms = st.retention.max_retention_secs.saturating_mul(1000);
        let age_expired = st.retention.max_retention_secs > 0
            && now_ms.saturating_sub(seg0.max_wall_time_ms) >= max_ms;
        if st.current.bytes() <= cap && !age_expired {
            return Ok(());
        }
        let m = st.current.clone();
        self.publish(&mut st, m)
    }

    fn expire_slots(&self, floor: u64) -> Result<()> {
        let n = self.log.expire_view_slots(self.id(), floor)?;
        self.counters.expired.fetch_add(n as u64, Ordering::Relaxed);
        self.changed.notify_all();
        Ok(())
    }

    /// The output of some commit at or before `through` is lost for good. A slot that has read all of it
    /// still needs the files.
    pub(crate) fn expire(&self, through: u64) -> Result<()> {
        let mut st = lock(&self.state);
        if self.stopped() {
            return Ok(());
        }
        self.expire_slots(through.saturating_add(1))?;
        if self.log.view_pin(self.id()).is_none() {
            self.retire_locked(&mut st);
        }
        Ok(())
    }

    /// Remove an epoch whose first slot was never installed.
    pub(crate) fn discard(&self) {
        self.retire_locked(&mut lock(&self.state));
    }

    /// The slot directory has no usable slot of this epoch any more, so nothing refers to its
    /// files but readers that still hold them.
    fn retire_locked(&self, st: &mut State) {
        self.retired.store(true, Ordering::Release);
        self.stop.store(true, Ordering::Release);
        self.discard_queue();
        st.metadata.shrink(usize::MAX);
        let _ = fs::remove_file(self.binding.current());
        let _ = fs::remove_file(self.binding.dir.join("manifest.tmp"));
        let pending = st.pending.take().map_or(Vec::new(), |m| m.segments);
        let current = std::mem::take(&mut st.current.segments);
        let listed = current.len();
        for (i, seg) in current.iter().chain(&pending).enumerate() {
            if i < listed || !current.iter().any(|s| Arc::ptr_eq(&s.file, &seg.file)) {
                seg.file.retire(seg.bytes);
            }
        }
        drop((current, pending));
        manifest::remove_empty_dirs(&self.binding.dir);
        self.changed.notify_all();
        self.wake.notify_all();
    }

    /// Write `items` in order and certify everything through `through`. There is one producer,
    /// the writer thread or recovery before it starts. Data is staged without the state lock,
    /// then merged into what acknowledgements have left meanwhile. After an error the durable
    /// prefix stands, and the caller offers the rest again.
    pub(crate) fn append(&self, items: &[Output], through: u64) -> Result<()> {
        let mut rest = items;
        while self.durable() < through && !self.stopped() {
            let (mut seg, mut cut, cap, target, wall_time_ms) = {
                let mut st = lock(&self.state);
                self.settle(&mut st)?;
                let wall_time_ms = self.log.now_ms().max(st.last_wall_time_ms);
                st.last_wall_time_ms = wall_time_ms;
                (
                    st.current.segments.last().cloned(),
                    st.current.durable,
                    st.retention.max_retention_bytes as u64,
                    st.target,
                    wall_time_ms,
                )
            };
            while let Some((item, tail)) = rest.split_first()
                && item.ts <= cut
            {
                rest = tail;
            }
            let old = seg.as_ref().map(|s| s.file.clone());
            let mut sink: Option<Sink> = None;
            let mut added = 0;
            let staged = self.stage(
                &mut rest,
                &mut seg,
                &mut sink,
                &mut cut,
                &mut added,
                cap,
                target,
                wall_time_ms,
            );
            self.counters.staged.store(0, Ordering::Relaxed);
            if let Some(lost) = staged? {
                drop(sink);
                return self.expire(lost);
            }
            if rest.is_empty() {
                cut = cut.max(through);
            }
            let commits = match (&seg, sink) {
                (Some(s), Some(sink)) if added > 0 => {
                    sink.finish()?;
                    self.counters.syncs.fetch_add(1, Ordering::Relaxed);
                    if old.as_ref().is_none_or(|old| !Arc::ptr_eq(old, &s.file)) {
                        reached(&self.binding.dir, Step::SegmentDirSync)?;
                        sync_dir(&self.binding.dir)?;
                    }
                    added
                }
                _ => 0,
            };
            let mut st = lock(&self.state);
            if self.stopped() {
                return Ok(());
            }
            self.settle(&mut st)?;
            let mut m = st.current.clone();
            let mut grown = 0;
            if let Some(s) = seg.filter(|_| commits > 0) {
                grown = s.bytes;
                match m.segments.last_mut() {
                    Some(last) if Arc::ptr_eq(&last.file, &s.file) => {
                        grown -= last.bytes;
                        *last = s;
                    }
                    _ => m.segments.push(s),
                }
            }
            m.durable = cut;
            self.publish(&mut st, m)?;
            self.counters.commits.fetch_add(commits, Ordering::Relaxed);
            self.counters.bytes.fetch_add(grown, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Append items to one segment, the active one or a new one, until it is full. Returns the
    /// timestamp of a commit that exceeds the retention limit by itself.
    #[allow(clippy::too_many_arguments)]
    fn stage<'a>(
        &'a self,
        rest: &mut &[Output],
        seg: &mut Option<Segment>,
        sink: &mut Option<Sink<'a>>,
        cut: &mut u64,
        added: &mut u64,
        cap: u64,
        target: u64,
        wall_time_ms: u64,
    ) -> Result<Option<u64>> {
        while let Some((item, tail)) = rest.split_first() {
            let expected = item.delta.total_bytes_estimate() as u64;
            if seg
                .as_ref()
                .is_some_and(|s| s.bytes > 0 && s.bytes.saturating_add(expected) > target)
            {
                if *added > 0 {
                    break;
                }
                *sink = None;
                *seg = None;
            }
            let s = seg.get_or_insert_with(|| Segment::new(&self.binding, item.ts));
            if sink.is_none() {
                *sink = Some(Sink::new(&self.binding, s.file.path.clone(), s.bytes)?);
            }
            let out = sink.as_mut().unwrap();
            match out.commit(item, wall_time_ms, cap.saturating_sub(s.bytes), &self.stop)? {
                Some(0) if s.commits == 0 => {
                    // Named after a commit without output. The next one gets its own.
                    *sink = None;
                    *seg = None;
                }
                Some(0) => {}
                Some(len) => {
                    s.push(item.ts, wall_time_ms, len);
                    *added += 1;
                    self.counters.staged.fetch_add(len, Ordering::Relaxed);
                }
                None if s.bytes == 0 => return Ok(Some(item.ts)),
                None => {
                    out.rewind(s.bytes);
                    if *added > 0 {
                        break;
                    }
                    *sink = None;
                    *seg = None;
                    continue;
                }
            }
            *rest = tail;
            *cut = item.ts;
        }
        Ok(None)
    }

    /// A reader may hold the stopped epoch long after shutdown or retirement.
    fn discard_queue(&self) {
        let mut q = lock(&self.queue);
        let items = std::mem::take(&mut q.items);
        let retained =
            std::mem::replace(&mut q.retained, ViewOutputBytes::new(&self.binding.memory));
        let bytes = q.charge.reserved();
        let charge = q.charge.split_off(bytes);
        drop(q);
        drop((items, retained, charge));
    }

    pub(crate) fn shutdown(&self) {
        self.stop.store(true, Ordering::Release);
        self.wake_readers();
        self.poke();
        if let Some(handle) = lock(&self.thread).take() {
            let _ = handle.join();
        }
        self.discard_queue();
    }

    /// Run `step` in the background, whenever there can be something to write, until shutdown.
    /// It returns the error of a view that has stopped for good, once all output from before
    /// that is durable.
    pub(crate) fn start(
        self: &Arc<Self>,
        mut step: impl FnMut(&Self) -> Result<Option<String>> + Send + 'static,
    ) -> Result<()> {
        let running = Running::new(self);
        let thread = std::thread::Builder::new()
            .name("fdb-view-output".into())
            .spawn(move || {
                let this = &running.0;
                let _reserve = Reserve::Views.enter();
                let mut backoff = FIRST_BACKOFF;
                while !this.stopped() && !this.log.is_closed() {
                    let attempt = {
                        let mut st = lock(&this.state);
                        st.attempts += 1;
                        st.attempts
                    };
                    {
                        // Before the step reads how far commits are published.
                        let mut q = lock(&this.queue);
                        q.poked = false;
                        q.published = false;
                    }
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let outcome = step(this)?;
                        if outcome.is_none() {
                            this.collect_retention()?;
                        }
                        Ok(outcome)
                    }))
                    .unwrap_or_else(|panic| {
                        let reason = panic
                            .downcast_ref::<String>()
                            .map(String::as_str)
                            .or_else(|| panic.downcast_ref::<&str>().copied())
                            .unwrap_or("unknown reason");
                        Err(Error::SqlExec(format!("view output panicked: {reason}")))
                    });
                    let ended = matches!(result, Ok(Some(_)));
                    let database_full = match result {
                        Err(Error::DatabaseFull { used, limit }) => Some((used, limit)),
                        _ => None,
                    };
                    let error = match result {
                        Ok(reason) => reason,
                        Err(e) => Some(e.to_string()),
                    }
                    .map(|reason| (attempt, reason));
                    let failed = error.is_some();
                    backoff = if failed {
                        (backoff * 2).min(MAX_BACKOFF)
                    } else {
                        FIRST_BACKOFF
                    };
                    {
                        let mut st = lock(&this.state);
                        if failed || st.failure.is_some() {
                            this.changed.notify_all();
                        }
                        st.failure = error;
                        st.database_full = database_full;
                        st.stalled = backoff == MAX_BACKOFF;
                        st.ended = ended;
                    }
                    if failed {
                        this.counters.failures.fetch_add(1, Ordering::Relaxed);
                    }
                    let expiry = if ended { None } else { this.next_expiry() };
                    let start = Instant::now();
                    let mut q = lock(&this.queue);
                    // The handoff precedes the publication of its commit by an instant.
                    let handed_off = !q.items.is_empty();
                    while !q.poked && !this.stopped() {
                        let delay = if failed && !ended {
                            // New output does not cut a backoff short. A fence does.
                            Some(backoff)
                        } else if handed_off {
                            Some(Duration::from_millis(1))
                        } else if !q.items.is_empty() {
                            break;
                        } else if q.published || q.missing.is_some() || q.replay.is_some() {
                            Some(expiry.map_or(IDLE, |expiry| expiry.min(IDLE)))
                        } else {
                            // Until something is published, or some output is too old.
                            expiry
                        };
                        q = match delay.map(|delay| delay.saturating_sub(start.elapsed())) {
                            Some(Duration::ZERO) => break,
                            Some(left) => {
                                let waited = this.wake.wait_timeout(q, left);
                                waited.unwrap_or_else(|e| e.into_inner()).0
                            }
                            None => this.wake.wait(q).unwrap_or_else(|e| e.into_inner()),
                        };
                    }
                }
            })?;
        *lock(&self.thread) = Some(thread);
        Ok(())
    }

    /// Write the queue through `through`, a published cut sampled BEFORE this call: every
    /// commit up to it was handed off or latched as missing. Returns whether some output can
    /// only come from a replay. Entries leave the queue once they are durable, so a failed
    /// write is simply tried again.
    pub(crate) fn drain(&self, through: u64) -> Result<bool> {
        self.forget_durable();
        let (batch, safe) = {
            let q = lock(&self.queue);
            if q.replay.is_some() {
                return Ok(true);
            }
            let safe = q.missing.map_or(through, |gap| through.min(gap - 1));
            let batch: Vec<_> = q
                .items
                .iter()
                .take_while(|item| item.ts <= safe)
                .cloned()
                .collect();
            (batch, safe)
        };
        self.append(&batch, safe)?;
        drop(batch);
        self.forget_durable();
        Ok(safe < through)
    }

    fn forget_durable(&self) {
        let durable = self.durable();
        let mut done = Vec::with_capacity(RING);
        let mut bytes = 0;
        let mut q = lock(&self.queue);
        while q.items.front().is_some_and(|item| item.ts <= durable) {
            let item = q.items.pop_front().unwrap();
            bytes += item.delta.total_bytes_estimate();
            done.push(item);
        }
        if q.replay.is_some_and(|through| through <= durable) {
            q.replay = None;
        }
        let retained = q.retained.split_off(bytes);
        drop(q);
        // The last owner of a spilled run deletes it. Not under the lock a commit needs.
        drop((done, retained));
    }

    pub(crate) fn needs_replay(&self) -> bool {
        lock(&self.queue).missing.is_some()
    }

    /// Accept handoffs again. `cut` runs `boundary` at a publication boundary with no publisher
    /// in flight, and returns what `boundary` was given. The replay then owes everything
    /// through that cut, and the queue has everything after it.
    pub(crate) fn rearm(&self, cut: impl FnOnce(&mut dyn FnMut(u64))) -> u64 {
        let mut retained = ViewOutputBytes::new(&self.binding.memory);
        let mut fresh = VecDeque::with_capacity(RING);
        let mut through = 0;
        cut(&mut |ts| {
            let mut q = lock(&self.queue);
            std::mem::swap(&mut q.items, &mut fresh);
            std::mem::swap(&mut q.retained, &mut retained);
            q.missing = None;
            q.replay = Some(ts.max(q.replay.unwrap_or(0)));
            through = ts;
        });
        through
    }
}
