//! Out-of-core spine-backed incremental `ORDER BY ... LIMIT K [OFFSET M]` operator (`SpineTopKOp`).
//!
//! Stores input rows in a [`ColumnarSpine`] ordered by `order_key || full_row_tiebreaker`.
//! On each step, streams `[offset, offset + limit)` positive-weight slices from the old and
//! post-update snapshots with opposite signs into a bounded [`DeltaConsolidator`]. A step whose
//! changes all sort after the last row of a full window skips both scans.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::{Int64Array, UInt32Array};

use arrow_schema::SchemaRef;

use crate::dbsp::ops::{SlotRole, SpineFactory, StateSlots};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, extract_value_at, rows_to_record_batch};
use crate::exec::block::EncodedKeys;
use crate::exec::pipeline::sort::{SortKeySpec, encode_order_keys, encode_view_keys};
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, MemoryReservation, OwnedEncodedKeys, PreparedSpineUpdate,
    ReservationKind, RetiredSpineResources, SortKeyDir, SpineKeySpec, SpineRun, SpineSnapshot,
    SpineStats, SpineWeightProbe, exec_batch_memory_bytes,
};
use crate::types::{Value, row_bytes};

#[derive(Clone, Default)]
struct Boundary {
    // All copies of every key through end are present. None means the input is complete.
    end: Option<OwnedEncodedKeys>,
    rows: u64,
}

#[derive(Clone)]
pub(crate) struct Prefix {
    batch: ExecBatch,
    boundary: Boundary,
    /// The rows are those after the changes of the commit, except for new ones.
    has_changes: bool,
}

/// How many of the first rows to read.
#[derive(Clone, Copy)]
pub(crate) struct Wanted {
    pub(crate) count: usize,
    /// With fewer, the next commits would have to read again soon.
    pub(crate) least: usize,
}

/// What the commit changes that reads the rows, in their order.
pub(crate) struct Changes {
    by_key: SpineSnapshot,
    pub(crate) deletes: usize,
}

/// Collects rows that come in the order of the view, except that equal sort values can come in any
/// order. So each group of them is finished before its deleted rows leave. Then a commit that deletes
/// many rows needs no memory for them.
pub(crate) struct SortedRowsCollector<'a> {
    first: FirstRowsCollector<'a>,
    gone: Option<SpineWeightProbe>,
    deletes: u64,
    /// The sort values of the group that is being read, and its rows.
    group: Option<Vec<u8>>,
    open: BTreeMap<Vec<u8>, (Vec<Value>, i64)>,
    open_rows: u64,
}

impl<'a> SortedRowsCollector<'a> {
    pub(crate) fn new(first: FirstRowsCollector<'a>, changes: Option<&Changes>) -> Self {
        Self {
            first,
            gone: changes.map(|c| c.by_key.weight_probe()),
            deletes: changes.map_or(0, |c| c.deletes as u64),
            group: None,
            open: BTreeMap::new(),
            open_rows: 0,
        }
    }

    /// Returns whether more rows are needed. `None` if they are not in order.
    pub(crate) fn push(&mut self, batch: &ExecBatch) -> Result<Option<bool>> {
        let groups = encode_order_keys(&batch.batch, self.first.order, &[], None)?;
        let keys = encode_view_keys(&batch.batch, &[], self.first.order)?;
        for i in 0..batch.num_rows() {
            let group = groups.key_at(i);
            if self.group.as_deref() != Some(group) {
                if self.group.as_deref().is_some_and(|last| last > group) {
                    return Ok(None);
                }
                self.end_group()?;
                if self.first.rows >= self.first.target {
                    self.first.discarded = true;
                    return Ok(Some(false));
                }
                self.group = Some(group.to_vec());
            }
            self.push_open(batch, keys.key_at(i), i)?;
        }
        Ok(Some(true))
    }

    /// Keep a row of the group, if it can be among the first ones once the deleted ones are gone.
    fn push_open(&mut self, batch: &ExecBatch, key: &[u8], row: usize) -> Result<()> {
        let most = (self.first.target - self.first.rows).saturating_add(self.deletes);
        if let Some((_, copies)) = self.open.get_mut(key) {
            *copies += 1;
        } else {
            let last = self.open.last_key_value();
            if self.open_rows >= most && last.is_some_and(|(last, _)| key > last.as_slice()) {
                self.first.discarded = true;
                return Ok(());
            }
            let values = (batch.batch.columns().iter())
                .map(|column| extract_value_at(column.as_ref(), row))
                .collect::<Result<Vec<_>>>()?;
            (self.first.memory).try_grow(entry_bytes(key, &values))?;
            self.open.insert(key.to_vec(), (values, 1));
        }
        self.open_rows += 1;
        while let Some((_, (_, copies))) = self.open.last_key_value()
            && self.open_rows - *copies as u64 >= most
        {
            let (key, (values, copies)) = self.open.pop_last().unwrap();
            self.first.memory.shrink(entry_bytes(&key, &values));
            self.open_rows -= copies as u64;
            self.first.discarded = true;
        }
        Ok(())
    }

    /// All rows of the group are there, so their weights are, too.
    fn end_group(&mut self) -> Result<()> {
        for (key, (values, copies)) in std::mem::take(&mut self.open) {
            let change = match &mut self.gone {
                Some(gone) => gone.get_weight(&key)?,
                None => 0,
            };
            let weight = i64::try_from(i128::from(copies) + change)
                .map_err(|_| Error::InvalidSchema("LIMIT weight overflow".into()))?;
            if weight > 0 {
                self.first.rows += weight as u64;
                self.first.entries.insert(key, (values, weight));
            } else {
                self.first.memory.shrink(entry_bytes(&key, &values));
            }
        }
        self.open_rows = 0;
        Ok(())
    }

    /// `is_cut` says that there may be more rows, also of the last group. `None` if too few are left.
    pub(crate) fn finish(
        mut self,
        is_cut: bool,
        least: usize,
        factory: &SpineFactory,
    ) -> Result<Option<Prefix>> {
        if self.first.rows < self.first.target {
            if is_cut {
                self.first.discarded = true;
            } else {
                self.end_group()?;
            }
        }
        let first = self.first;
        if first.discarded && (first.entries.is_empty() || first.rows < least as u64) {
            return Ok(None);
        }
        let mut prefix = first.finish(factory)?;
        prefix.has_changes = self.gone.is_some();
        Ok(Some(prefix))
    }
}

fn entry_bytes(key: &[u8], row: &[Value]) -> usize {
    128 + key.len() + row_bytes(row)
}

/// Keep owned values only for keys that survive selection. In particular a single
/// surviving row never pins a whole scan page. Never split copies at the cutoff.
pub(crate) struct FirstRowsCollector<'a> {
    schema: &'a SchemaRef,
    order: &'a [SortKeySpec],
    entries: BTreeMap<Vec<u8>, (Vec<Value>, i64)>,
    target: u64,
    rows: u64,
    discarded: bool,
    memory: MemoryReservation,
}

impl<'a> FirstRowsCollector<'a> {
    pub(crate) fn new(
        count: usize,
        schema: &'a SchemaRef,
        order: &'a [SortKeySpec],
        factory: &SpineFactory,
    ) -> Self {
        Self {
            schema,
            order,
            entries: BTreeMap::new(),
            target: count as u64,
            rows: 0,
            discarded: false,
            memory: factory
                .memory
                .reserve_with_kind("topk_prefix", ReservationKind::Spine, None),
        }
    }
    pub(crate) fn push(&mut self, batch: &ExecBatch) -> Result<()> {
        let keys = encode_view_keys(&batch.batch, &[], self.order)?;
        for i in 0..batch.num_rows() {
            let key = keys.key_at(i);
            let weight = batch.weights_slice().map_or(1, |w| w[i]);
            if weight <= 0 {
                return Err(Error::InvalidSchema("nonpositive LIMIT input".into()));
            }
            if self.rows >= self.target
                && self
                    .entries
                    .last_key_value()
                    .is_some_and(|(k, _)| key > k.as_slice())
            {
                self.discarded = true;
                continue;
            }
            if let Some((_, copies)) = self.entries.get_mut(key) {
                *copies = copies
                    .checked_add(weight)
                    .ok_or_else(|| Error::InvalidSchema("LIMIT weight overflow".into()))?;
            } else {
                let row = batch
                    .batch
                    .columns()
                    .iter()
                    .map(|a| extract_value_at(a.as_ref(), i))
                    .collect::<Result<Vec<_>>>()?;
                self.memory.try_grow(entry_bytes(key, &row))?;
                self.entries.insert(key.to_vec(), (row, weight));
            }
            self.rows += weight as u64;
            while let Some((_, (_, copies))) = self.entries.last_key_value() {
                if self.rows - (*copies as u64) < self.target {
                    break;
                }
                let (k, (row, n)) = self.entries.pop_last().unwrap();
                self.memory.shrink(entry_bytes(&k, &row));
                self.rows -= n as u64;
                self.discarded = true;
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self, factory: &SpineFactory) -> Result<Prefix> {
        let end = if self.discarded {
            let key = self.entries.last_key_value().ok_or(Error::TopKNeedsRows)?.0;
            Some(own_key(key, factory)?)
        } else {
            None
        };
        let (values, weights): (Vec<_>, Vec<_>) = self.entries.into_values().unzip();
        let batch = ExecBatch::with_weights(
            rows_to_record_batch(self.schema, &values)?,
            Int64Array::from(weights),
        )?;
        let mut charge =
            factory
                .memory
                .reserve_with_kind("topk_collected", ReservationKind::Spine, None);
        charge.try_grow(exec_batch_memory_bytes(&batch))?;
        Ok(Prefix {
            batch: batch.attach_reservation(charge),
            boundary: Boundary {
                end,
                rows: self.rows,
            },
            has_changes: false,
        })
    }
}

fn own_key(key: &[u8], factory: &SpineFactory) -> Result<OwnedEncodedKeys> {
    let mut keys = EncodedKeys::new();
    keys.push_key(key)?;
    let mut charge =
        factory
            .memory
            .reserve_with_kind("topk_boundary", ReservationKind::Spine, None);
    charge.try_grow(keys.memory_bytes())?;
    Ok(OwnedEncodedKeys::with_reservation(keys, charge))
}

impl SpineTopKOp {
    pub(crate) fn bound(&mut self, spare: usize) {
        self.spare = spare;
        self.boundary = Some(Boundary::default());
    }
    pub(crate) fn bounded(&self) -> bool {
        self.boundary.is_some()
    }
    pub(crate) fn partial(&self) -> bool {
        self.boundary.as_ref().is_some_and(|b| b.end.is_some())
    }
    fn needed(&self) -> usize {
        self.offset.saturating_add(self.limit)
    }
    fn target(&self) -> usize {
        self.needed().saturating_add(self.spare)
    }
    fn least(&self) -> usize {
        self.needed().saturating_add(self.spare.div_ceil(2))
    }
    fn wanted(&self) -> Wanted {
        Wanted {
            count: self.target(),
            least: self.least(),
        }
    }

    pub(crate) fn restore_boundary(&mut self, partial: bool, factory: &SpineFactory) -> Result<()> {
        if !self.bounded() {
            return Ok(());
        }
        let mut state = Boundary::default();
        let snap = self.spine.snapshot();
        let mut scan = snap.scan_all(factory.cancelled())?;
        while let Some((eb, keys)) = scan.next_batch()? {
            for i in 0..eb.num_rows() {
                let n = eb.weights_slice().map_or(1, |w| w[i]);
                state.rows = state
                    .rows
                    .checked_add_signed(n)
                    .filter(|_| n > 0)
                    .ok_or_else(|| Error::InvalidSchema("invalid LIMIT state".into()))?;
            }
            if partial && !eb.is_empty() {
                state.end = Some(own_key(keys.key_at(eb.num_rows() - 1), factory)?)
            }
        }
        if partial && state.rows < self.needed() as u64 {
            return Err(Error::InvalidSchema("short LIMIT checkpoint".into()));
        }
        self.boundary = Some(state);
        Ok(())
    }

    /// Count all deletions, even those outside the old boundary. They might
    /// be inside the larger prefix read on the second pass.
    fn stage_prefix(
        &self,
        delta: &SpineSnapshot,
        state: &mut Boundary,
    ) -> Result<(Vec<SpineRun>, usize)> {
        let mut deletes = 0usize;
        let (runs, _) = self.spine.stage_snapshot_with_keys(delta, |eb| {
            let keys = encode_view_keys(&eb.batch, &[], &self.order_by)?;
            let mut selected = Vec::new();
            for i in 0..eb.num_rows() {
                let weight = eb.weights_slice().map_or(1, |w| w[i]);
                if weight < 0 {
                    deletes = deletes.saturating_add(weight.unsigned_abs() as usize)
                }
                if state
                    .end
                    .as_ref()
                    .is_none_or(|end| keys.key_at(i) <= end.key_at(0))
                {
                    state.rows = state
                        .rows
                        .checked_add_signed(weight)
                        .ok_or_else(|| Error::InvalidSchema("invalid LIMIT row count".into()))?;
                    selected.push(i as u32);
                }
            }
            if selected.len() == eb.num_rows() {
                return Ok(Some((eb.clone(), keys)));
            }
            if selected.is_empty() {
                return Ok(None);
            }
            let mut kept = EncodedKeys::new();
            for &i in &selected {
                kept.push_key(keys.key_at(i as usize))?
            }
            Ok(Some((
                eb.take_detached(&UInt32Array::from(selected))?,
                kept,
            )))
        })?;
        Ok((runs, deletes))
    }

    /// The rows of `delta` up to the end that were not there before. `known` has all others, and the
    /// changes of those already.
    fn stage_new_rows(
        &self,
        delta: &SpineSnapshot,
        state: &mut Boundary,
        known: Option<&EncodedKeys>,
    ) -> Result<Vec<SpineRun>> {
        let is_known = |key: &[u8]| {
            known.is_some_and(|known| {
                let (mut low, mut high) = (0, known.len());
                while low < high {
                    let middle = low + (high - low) / 2;
                    if known.key_at(middle) < key {
                        low = middle + 1;
                    } else {
                        high = middle;
                    }
                }
                low < known.len() && known.key_at(low) == key
            })
        };
        // A row can be in the changes more than once, so they have to be put together first.
        let (_, changes) = self.stage_changes(delta)?;
        let mut stager = self.spine.run_stager();
        let stop = AtomicBool::new(false);
        let mut scan = changes.scan_all(&stop)?;
        while let Some((eb, keys)) = scan.next_batch()? {
            let mut selected = Vec::new();
            let mut kept = EncodedKeys::new();
            for i in 0..eb.num_rows() {
                let weight = eb.weights_slice().map_or(1, |w| w[i]);
                let key = keys.key_at(i);
                let is_after = state.end.as_ref().is_some_and(|end| key > end.key_at(0));
                if weight > 0 && !is_after && !is_known(key) {
                    state.rows += weight as u64;
                    selected.push(i as u32);
                    kept.push_key(key)?;
                }
            }
            if !selected.is_empty() {
                stager.push(&eb.take_detached(&UInt32Array::from(selected))?, &kept)?;
            }
        }
        stager.finish()
    }

    /// The changes in the order of the view.
    fn stage_changes(&self, delta: &SpineSnapshot) -> Result<(Vec<SpineRun>, SpineSnapshot)> {
        (self.spine).stage_snapshot_with_keys(delta, |eb| self.encode_topk_keys(eb))
    }

    fn replacement(
        &self,
        prefix: Prefix,
        delta: &SpineSnapshot,
    ) -> Result<(PreparedSpineUpdate, Boundary)> {
        let Prefix {
            batch,
            mut boundary,
            has_changes,
        } = prefix;
        let encoded = self.encode_topk_keys(&batch)?;
        let mut runs = if has_changes {
            self.stage_new_rows(delta, &mut boundary, encoded.as_ref().map(|(_, keys)| keys))?
        } else {
            self.stage_prefix(delta, &mut boundary)?.0
        };
        if let Some((batch, keys)) = encoded {
            let mut stager = self.spine.run_stager();
            stager.push(&batch, &keys)?;
            runs.extend(stager.finish()?);
        }
        Ok((self.spine.prepare_replacement(runs)?, boundary))
    }

    pub(crate) fn reading(&self) -> bool {
        self.reading
    }
    fn low(&self, b: &Boundary) -> bool {
        b.end.is_some() && b.rows < self.least() as u64
    }

    pub(crate) fn start_read(&mut self, factory: &SpineFactory) -> Option<Wanted> {
        if self.reading || !self.low(self.boundary.as_ref()?) {
            return None;
        }
        self.reading = true;
        self.tracking = Some(Tracking {
            changes: Vec::new(),
            bytes: 0,
            _charge: factory
                .memory
                .reserve_with_kind("topk_tail", ReservationKind::Spine, None),
        });
        Some(self.wanted())
    }

    pub(crate) fn finish_read(
        &mut self,
        prefix: Option<Prefix>,
        factory: &SpineFactory,
    ) -> Result<bool> {
        self.reading = false;
        let (Some(tail), Some(prefix)) = (self.tracking.take(), prefix) else {
            return Ok(false);
        };
        let mut cons = factory.create_temp_consolidator(self.schema.clone());
        for changes in tail.changes {
            let mut scan = changes.scan_all(factory.cancelled())?;
            while let Some(batch) = scan.next_payload_batch()? {
                cons.push_batch(&batch)?;
            }
        }
        let (update, boundary) = self.replacement(prefix, &cons.finish()?)?;
        // Never install a stale result that could truncate the visible window.
        if boundary.end.is_some() && boundary.rows < self.needed() as u64 {
            return Ok(false);
        }
        self.spine.apply_prepared(update);
        self.boundary = Some(boundary);
        Ok(true)
    }

    pub(crate) fn prepare_prefix(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
        seed: bool,
        read: impl FnOnce(Wanted, Option<&Changes>) -> Result<Prefix>,
    ) -> Result<PreparedTopKStep> {
        if !seed && delta.is_physically_empty() {
            return self.unchanged(factory);
        }
        let mut boundary = self.boundary.clone().unwrap();
        let (runs, deletes) = if seed {
            (Vec::new(), 0)
        } else {
            self.stage_prefix(delta, &mut boundary)?
        };
        let refill = seed || (boundary.end.is_some() && boundary.rows < self.needed() as u64);
        let unaffected = !refill && self.is_after_window(&runs);
        let (mut update, mut boundary) = if refill {
            drop(runs);
            let changes = match deletes {
                0 => None,
                deletes => Some(Changes {
                    by_key: self.stage_changes(delta)?.1,
                    deletes,
                }),
            };
            let prefix = read(self.wanted(), changes.as_ref())?;
            drop(changes);
            // A shared scan can have other consumers during bootstrap.
            let empty = factory.empty_snapshot(self.schema.clone());
            self.replacement(prefix, if seed { &empty } else { delta })?
        } else {
            (
                self.spine.prepare_from_staged_runs_inner(runs, true)?,
                boundary,
            )
        };
        if boundary.rows > self.target().saturating_mul(2) as u64 {
            let mut collector =
                FirstRowsCollector::new(self.target(), &self.schema, &self.order_by, factory);
            let snap = update.snapshot();
            let mut scan = snap.scan_all(factory.cancelled())?;
            while let Some(batch) = scan.next_payload_batch()? {
                collector.push(&batch)?;
                if collector.rows >= collector.target {
                    break;
                }
            }
            // All of it can be copies of one row, which stay together.
            if collector.rows < boundary.rows {
                collector.discarded = true;
                (update, boundary) = self.replacement(
                    collector.finish(factory)?,
                    &factory.empty_snapshot(self.schema.clone()),
                )?;
            }
        }
        let mut step = self.output(update, unaffected, factory)?;
        step.refill_early = !self.reading && self.low(&boundary);
        if !refill && let Some(previous) = &self.tracking {
            let bytes = previous
                .bytes
                .saturating_add(delta.total_bytes_estimate())
                .saturating_add(size_of::<SpineSnapshot>());
            let mut charge =
                factory
                    .memory
                    .reserve_with_kind("topk_tail", ReservationKind::Spine, None);
            if bytes <= 1 << 20
                && charge
                    .try_grow((previous.changes.len() + 1) * size_of::<SpineSnapshot>())
                    .is_ok()
            {
                let mut changes = Vec::with_capacity(previous.changes.len() + 1);
                changes.extend_from_slice(&previous.changes);
                changes.push(delta.clone());
                step.tracking = Some(Tracking {
                    changes,
                    bytes,
                    _charge: charge,
                });
            }
        }
        step.boundary = Some(boundary);
        Ok(step)
    }
}

/// The snapshots already own charged runs. Only their handles are copied.
/// None inside an active read means to discard its result at completion.
struct Tracking {
    changes: Vec<SpineSnapshot>,
    bytes: usize,
    _charge: MemoryReservation,
}

pub struct PreparedTopKStep {
    /// `None` ends the recording, and no change keeps it as it is.
    tracking: Option<Tracking>,
    has_changes: bool,
    pub(crate) refill_early: bool,
    boundary: Option<Boundary>,
    spine_update: PreparedSpineUpdate,
    out_delta: SpineSnapshot,
    window_end: NextWindowEnd,
}

/// What a step does to [`SpineTopKOp::window_end`].
enum NextWindowEnd {
    Keep,
    Set(Option<OwnedEncodedKeys>),
}

impl PreparedTopKStep {
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        self.spine_update.added_compactions()
    }
}

pub struct SpineTopKOp {
    reading: bool,
    tracking: Option<Tracking>,
    boundary: Option<Boundary>,
    spare: usize,
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    limit: usize,
    offset: usize,
    spine: ColumnarSpine,
    /// The key of the last row in the window, if the window is full. `None` also means that no
    /// step has looked yet, as after a restart.
    window_end: Option<OwnedEncodedKeys>,
}

impl StateSlots for SpineTopKOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        vec![(SlotRole::TopK, None, &self.spine)]
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        vec![(SlotRole::TopK, None, &mut self.spine)]
    }
}

impl SpineTopKOp {
    pub(crate) fn new(
        schema: SchemaRef,
        order_by: Vec<SortKeySpec>,
        limit: usize,
        offset: usize,
        factory: &SpineFactory,
    ) -> Self {
        let key_spec = if order_by.is_empty() {
            SpineKeySpec::FullRow
        } else {
            let dirs = order_by
                .iter()
                .map(|ob| SortKeyDir {
                    asc: ob.asc,
                    nulls_first: ob.nulls_first,
                })
                .collect();
            SpineKeySpec::External {
                sort_dirs: dirs,
                bloom_extractor: BloomKeyExtractor::FullKey,
            }
        };
        let mut spine = factory
            .create_spine(Arc::clone(&schema), key_spec)
            .expect("TopK SpineKeySpec is always valid");
        // TopK only scans sorted order from offset 0 (never point-looked-up), so skip Bloom RAM.
        spine.set_enable_bloom(false);
        Self {
            schema,
            order_by,
            limit,
            offset,
            spine,
            reading: false,
            tracking: None,
            window_end: None,
            boundary: None,
            spare: 0,
        }
    }

    #[inline]
    pub fn limit(&self) -> usize {
        self.limit
    }

    #[inline]
    pub fn offset(&self) -> usize {
        self.offset
    }

    fn encode_topk_keys(&self, eb: &ExecBatch) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        let n = eb.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let enc = encode_view_keys(&eb.batch, &[], &self.order_by)?;
        Ok(Some((eb.clone(), enc)))
    }

    /// Whether `delta`, sorted runs in the key order of the spine, leaves the window alone.
    ///
    /// A change of the last row itself does not, because the window may hold only some of its
    /// copies.
    fn is_after_window(&self, delta: &[SpineRun]) -> bool {
        let Some(end) = &self.window_end else {
            return false;
        };
        delta
            .iter()
            .filter_map(SpineRun::min_key)
            .all(|key| key > end.key_at(0))
    }

    /// The key of the last row of `batch`. Knowing it only saves work, so it is `None` if there
    /// is no memory for it.
    fn last_key(
        &self,
        batch: &ExecBatch,
        factory: &SpineFactory,
    ) -> Result<Option<OwnedEncodedKeys>> {
        let last = batch.slice(batch.num_rows() - 1, 1);
        let Some((_, key)) = self.encode_topk_keys(&last)? else {
            return Ok(None);
        };
        let mut charge =
            factory
                .memory
                .reserve_with_kind("dbsp_topk_window_end", ReservationKind::Spine, None);
        match charge.try_grow(key.memory_bytes()) {
            Ok(_) => Ok(Some(OwnedEncodedKeys::with_reservation(key, charge))),
            Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub fn prepare_step(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedTopKStep> {
        if self.limit == 0 || delta.is_physically_empty() {
            return self.unchanged(factory);
        }

        let (staged_runs, _) = self
            .spine
            .stage_snapshot_with_keys(delta, |eb| self.encode_topk_keys(eb))?;
        let unaffected = self.is_after_window(&staged_runs);

        let spine_update = self
            .spine
            .prepare_from_staged_runs_inner(staged_runs, true)?;
        self.output(spine_update, unaffected, factory)
    }

    fn unchanged(&self, factory: &SpineFactory) -> Result<PreparedTopKStep> {
        Ok(PreparedTopKStep {
            tracking: None,
            has_changes: false,
            refill_early: false,
            boundary: None,
            spine_update: self
                .spine
                .prepare_delta(&ExecBatch::empty(Arc::clone(&self.schema)))?,
            out_delta: factory.empty_snapshot(Arc::clone(&self.schema)),
            window_end: NextWindowEnd::Keep,
        })
    }

    fn output(
        &self,
        spine_update: PreparedSpineUpdate,
        unaffected: bool,
        factory: &SpineFactory,
    ) -> Result<PreparedTopKStep> {
        let old_snap = self.spine.snapshot();
        if unaffected {
            return Ok(PreparedTopKStep {
                tracking: None,
                has_changes: true,
                refill_early: false,
                boundary: None,
                spine_update,
                out_delta: factory.empty_snapshot(Arc::clone(&self.schema)),
                window_end: NextWindowEnd::Keep,
            });
        }
        let new_snap = spine_update.snapshot();

        let cancelled = factory.cancelled();
        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&self.schema));

        // Retract old top-K slice `[offset, offset + limit)`.
        let mut old_iter = old_snap.positive_range_iter(self.offset, self.limit, cancelled)?;
        while let Some(eb) = old_iter.next_payload_batch()? {
            if eb.is_empty() {
                continue;
            }
            // Admit the negated weights; the payload keeps its owner (`F-004`).
            let mut w_res =
                factory
                    .memory
                    .reserve_with_kind("dbsp_topk_negate", ReservationKind::Spine, None);
            w_res.try_grow(eb.num_rows().saturating_mul(size_of::<i64>()))?;
            let neg_eb = eb.negate_owned_with_reservation(Some(w_res))?;
            consolidator.push_batch(&neg_eb)?;
        }

        // Insert new top-K slice `[offset, offset + limit)`.
        let mut new_iter = new_snap.positive_range_iter(self.offset, self.limit, cancelled)?;
        let mut window_end = None;
        while let Some(eb) = new_iter.next_payload_batch()? {
            if eb.is_empty() {
                continue;
            }
            consolidator.push_batch(&eb)?;
            if new_iter.is_complete() {
                window_end = self.last_key(&eb, factory)?;
            }
        }

        let out_delta = consolidator.finish()?;
        Ok(PreparedTopKStep {
            tracking: None,
            has_changes: true,
            refill_early: false,
            boundary: None,
            spine_update,
            out_delta,
            window_end: NextWindowEnd::Set(window_end),
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedTopKStep,
    ) -> (SpineSnapshot, RetiredSpineResources) {
        if step.has_changes {
            self.tracking = step.tracking;
        }
        if let Some(state) = step.boundary {
            self.boundary = Some(state)
        }
        if let NextWindowEnd::Set(end) = step.window_end {
            self.window_end = end;
        }
        let retired = self.spine.apply_prepared(step.spine_update);
        (step.out_delta, retired)
    }

    pub fn stats(&self) -> SpineStats {
        self.spine.stats()
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.spine.flush_all_to_disk(sync_data)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::exec::spill::{MemoryManager, SpillManager};
    use crate::exec::vec_expr::VecExpr;
    use crate::types::DataType;

    fn factory() -> SpineFactory {
        let memory = Arc::new(MemoryManager::new(8 << 20, 0.75));
        SpineFactory::ephemeral(
            memory,
            Arc::new(SpillManager::ephemeral()),
            1 << 20,
            64,
            None,
        )
    }

    fn top(factory: &SpineFactory, limit: usize, offset: usize) -> SpineTopKOp {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "n",
            ArrowDataType::Int64,
            true,
        )]));
        let order_by = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "n".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        SpineTopKOp::new(schema, order_by, limit, offset, factory)
    }

    /// Prepare the changes `(value, weight)`. Returns the step, its output and whether it scanned.
    fn prepare(
        op: &SpineTopKOp,
        factory: &SpineFactory,
        changes: &[(i64, i64)],
    ) -> (PreparedTopKStep, Vec<(i64, i64)>, bool) {
        let values = Int64Array::from_iter_values(changes.iter().map(|c| c.0));
        let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.1));
        let batch = RecordBatch::try_new(Arc::clone(&op.schema), vec![Arc::new(values)]).unwrap();
        let mut delta = factory.create_temp_consolidator(Arc::clone(&op.schema));
        delta
            .push_batch(&ExecBatch::with_weights(batch, weights).unwrap())
            .unwrap();
        let step = op.prepare_step(&delta.finish().unwrap(), factory).unwrap();
        let mut out = Vec::new();
        let cancelled = AtomicBool::new(false);
        let mut scan = step.out_delta.scan_all(&cancelled).unwrap();
        while let Some(batch) = scan.next_payload_batch().unwrap() {
            let values = batch.batch.column(0).as_any().downcast_ref::<Int64Array>();
            let weights = batch.weights_slice();
            for (i, value) in values.unwrap().values().iter().enumerate() {
                out.push((*value, weights.map_or(1, |w| w[i])));
            }
        }
        let scanned = matches!(step.window_end, NextWindowEnd::Set(_));
        (step, out, scanned)
    }

    #[test]
    fn only_changes_after_a_full_window_skip_the_scans() {
        let factory = factory();
        let mut op = top(&factory, 2, 1);
        for (changes, output, scans) in [
            // Not full: any row can move into the window.
            (&[(10, 1), (20, 1)][..], &[(20, 1)][..], true),
            (&[(50, 1)], &[(50, 1)], true),
            // Rows 10, 20, 50 and a window that ends with 50.
            (&[(60, 1)], &[], false),
            (&[(60, -1), (70, 5)], &[], false),
            // A second copy of the last row is no change, but taking the first one away is.
            (&[(50, 1)], &[], true),
            (&[(50, -2)], &[(50, -1), (70, 1)], true),
            // One change inside is enough.
            (&[(30, 1), (90, 1)], &[(30, 1), (70, -1)], true),
            // Now 30 is the last one.
            (&[(40, 1)], &[], false),
            (&[(10, -1)], &[(20, -1), (40, 1)], true),
            // Back to a window that is not full.
            (&[(40, -1), (70, -5), (90, -1)], &[(40, -1)], true),
            (&[(80, 1)], &[(80, 1)], true),
        ] {
            let (step, out, scanned) = prepare(&op, &factory, changes);
            assert_eq!((&out[..], scanned), (output, scans), "{changes:?}");
            op.apply_prepared(step);
        }
        drop(op);
        assert_eq!(factory.memory.used_bytes(), 0);
    }

    /// A step with these changes, for an operator that keeps only the first rows and has all of them.
    fn step(op: &SpineTopKOp, factory: &SpineFactory, changes: &[(i64, i64)]) -> PreparedTopKStep {
        let values = Int64Array::from_iter_values(changes.iter().map(|c| c.0));
        let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.1));
        let batch = RecordBatch::try_new(Arc::clone(&op.schema), vec![Arc::new(values)]).unwrap();
        let mut delta = factory.create_temp_consolidator(Arc::clone(&op.schema));
        delta
            .push_batch(&ExecBatch::with_weights(batch, weights).unwrap())
            .unwrap();
        let delta = delta.finish().unwrap();
        (op.prepare_prefix(&delta, factory, false, |_, _| panic!("it has all rows"))).unwrap()
    }

    #[test]
    fn nothing_is_read_without_changes() {
        let factory = factory();
        let mut op = top(&factory, 10, 0);
        op.bound(0);
        op.apply_prepared(step(&op, &factory, &[(10, 1), (20, 1)]));
        // The window is not full, so any row could move into it.
        let empty = step(&op, &factory, &[]);
        assert!(matches!(empty.window_end, NextWindowEnd::Keep));
        assert!(empty.boundary.is_none() && empty.out_delta.is_physically_empty());
        op.apply_prepared(empty);
        assert!(matches!(
            step(&op, &factory, &[(30, 1)]).window_end,
            NextWindowEnd::Set(_)
        ));
    }

    /// They cannot be cut in between, so each step would replace all of them.
    #[test]
    fn copies_of_one_row_are_not_replaced_by_themselves() {
        let factory = factory();
        let mut op = top(&factory, 10, 0);
        op.bound(0);
        for changes in [[(10, 5000)], [(10, -1)], [(10, 7)]] {
            op.apply_prepared(step(&op, &factory, &changes));
            // It would only have some of the rows after that.
            assert!(!op.partial(), "{changes:?}");
        }
        op.apply_prepared(step(&op, &factory, &[(20, 1)]));
        assert!(op.partial());
    }

    #[test]
    fn a_step_that_is_not_applied_does_not_move_the_window() {
        let factory = factory();
        let mut op = top(&factory, 2, 0);
        let (step, ..) = prepare(&op, &factory, &[(10, 1), (20, 1), (30, 1)]);
        op.apply_prepared(step);
        // The commit fails, so the window still ends with 20 and not with 10.
        drop(prepare(&op, &factory, &[(5, 1)]));
        let (_, out, scanned) = prepare(&op, &factory, &[(15, 1)]);
        assert_eq!((out, scanned), (vec![(15, 1), (20, -1)], true));
    }
}
