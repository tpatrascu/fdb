//! Spines that stay in RAM, for in-memory views. Their [`SpillManager`] refuses to create
//! files, so whatever does not fit the pool is reported as [`Error::MemoryLimitExceeded`].
//!
//! All levels hold in-memory runs. There is no spilling to make room, so a merge that does not
//! fit is put off as long as the number of runs is bearable.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use arrow_array::{BinaryViewArray, StringViewArray};

use super::*;
use crate::exec::spill::merge::gather_interleaved;

/// Merge everything once the runs beside the largest one exceed this part of its size. Bounds
/// the space of rows that later runs changed or removed.
const RAM_FULL_MERGE_RATIO: f64 = 0.5;

/// Spines below this fraction of the pool take optimistic commits without looking at the ratio.
const RAM_MERGE_FLOOR: usize = 16;

/// Whether the runs beside the largest one hold enough bytes to be worth a full merge.
fn is_wasteful(total: usize, largest: usize) -> bool {
    total.saturating_sub(largest) as f64 > largest as f64 * RAM_FULL_MERGE_RATIO
}

/// Upper bound on the bytes of the rows `picks` of `sources` in one new batch, apart from their
/// weights, or `None` if a column type has no cheap one.
fn picked_batch_bytes(
    schema: &SchemaRef,
    sources: &[RecordBatch],
    picks: &[(usize, usize)],
) -> Option<usize> {
    // Rounding of the buffers of a column and its validity.
    const PER_COLUMN: usize = 256;
    let mut bytes = 0usize;
    for (c, field) in schema.fields().iter().enumerate() {
        let values = match field.data_type() {
            ArrowDataType::Utf8View => picked_view_bytes(sources, picks, |b| {
                b.column(c)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .map(|a| &a.views()[..])
            })?,
            ArrowDataType::BinaryView => picked_view_bytes(sources, picks, |b| {
                b.column(c)
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .map(|a| &a.views()[..])
            })?,
            ArrowDataType::Boolean => picks.len().div_ceil(8),
            fixed => fixed.primitive_width()?.saturating_mul(picks.len()),
        };
        bytes = bytes
            .saturating_add(values)
            .saturating_add(picks.len().div_ceil(8))
            .saturating_add(PER_COLUMN);
    }
    Some(bytes)
}

fn picked_view_bytes<'a>(
    sources: &'a [RecordBatch],
    picks: &[(usize, usize)],
    views: impl Fn(&'a RecordBatch) -> Option<&'a [u128]>,
) -> Option<usize> {
    let views: Vec<&[u128]> = sources.iter().map(views).collect::<Option<_>>()?;
    Some(picks.iter().fold(0usize, |sum, &(run, row)| {
        // The length is in the low 32 bits. Up to 12 bytes are in the view itself.
        let len = views[run][row] as u32 as usize;
        sum.saturating_add(16 + if len > 12 { len } else { 0 })
    }))
}

/// More runs than this mean that merges keep failing for lack of memory.
pub(crate) const RAM_MAX_RUNS: usize = 32;

/// Keys merged between two looks at the cancellation token.
const CANCEL_INTERVAL: usize = 4096;

impl ColumnarSpine {
    /// Whether this spine may not write its runs to disk.
    #[inline]
    pub(crate) fn is_ram_only(&self) -> bool {
        self.ram_only
    }

    /// Merge `runs` into at most one run, in RAM or on disk as this spine requires.
    pub(crate) fn merge_runs(&self, runs: Vec<SpineRun>) -> Result<Option<SpineRun>> {
        if self.ram_only {
            Ok(self.merge_runs_in_ram(&runs, true)?.map(SpineRun::InMemory))
        } else {
            Ok(self
                .compact_runs_to_disk(runs, false)?
                .map(SpineRun::OnDisk))
        }
    }

    /// `run` as part of the state of this RAM-only spine: in memory and charged to its pool.
    /// A delta that another view produced can be on disk or belong to another pool.
    pub(super) fn adopt_run(&self, run: SpineRun) -> Result<Option<SpineRun>> {
        match &run {
            SpineRun::InMemory(m) if Arc::ptr_eq(m.reservation.manager(), &self.memory) => {
                Ok(Some(run))
            }
            _ => Ok(self
                .compact_runs_to_mem(std::slice::from_ref(&run))?
                .map(SpineRun::InMemory)),
        }
    }

    /// Bring the levels of a RAM-only spine in order after new runs reached L0. Returns the
    /// number of merges.
    ///
    /// A merge needs room for its output next to its input. If the pool refuses, the runs stay
    /// as they are, which is correct but slower to read.
    pub(super) fn settle_ram_levels(&self, levels: &mut Vec<Vec<SpineRun>>) -> Result<u64> {
        for level in levels.iter_mut() {
            level.retain(|r| !r.is_empty());
        }
        let runs: usize = levels.iter().map(Vec::len).sum();
        let total: usize = levels.iter().flatten().map(SpineRun::mem_bytes).sum();
        let largest = levels
            .iter()
            .flatten()
            .map(SpineRun::mem_bytes)
            .max()
            .unwrap_or(0);
        if runs > 1 && is_wasteful(total, largest) {
            let all: Vec<SpineRun> = levels.iter().flatten().cloned().collect();
            if let Some(merged) = self.try_merge(&all)? {
                levels.iter_mut().for_each(Vec::clear);
                levels[2].extend(merged);
                return Ok(1);
            }
        }
        let mut merges = 0;
        let mut lvl = 0;
        while lvl < levels.len() && levels[lvl].len() >= LEVEL_FANOUT {
            let Some(merged) = self.try_merge(&levels[lvl])? else {
                break;
            };
            levels[lvl].clear();
            if levels.len() == lvl + 1 {
                levels.push(Vec::new());
            }
            levels[lvl + 1].extend(merged);
            merges += 1;
            lvl += 1;
        }
        if levels.iter().map(Vec::len).sum::<usize>() > RAM_MAX_RUNS {
            return Err(self.ram_refusal(total));
        }
        Ok(merges)
    }

    /// Whether a RAM-only spine should merge rather than take another run as it is. Merging late
    /// is not only slower to read: the merged run needs room next to the old ones.
    pub(super) fn is_ram_merge_due(&self, more_bytes: usize) -> bool {
        let total = self.total_mem_bytes.saturating_add(more_bytes);
        let largest = self
            .published_runs
            .iter()
            .map(SpineRun::mem_bytes)
            .max()
            .unwrap_or(0)
            .max(more_bytes);
        total > self.memory.limit_bytes() / RAM_MERGE_FLOOR && is_wasteful(total, largest)
    }

    /// `None` if the pool has no room for the merged run.
    fn try_merge(&self, runs: &[SpineRun]) -> Result<Option<Option<SpineRun>>> {
        match self.merge_runs_in_ram(runs, true) {
            Ok(merged) => Ok(Some(merged.map(SpineRun::InMemory))),
            Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn ram_refusal(&self, needed: usize) -> Error {
        Error::MemoryLimitExceeded {
            requested: self.memory.used_bytes().saturating_add(needed),
            limit: self.memory.limit_bytes(),
        }
    }

    /// Merge in-memory runs into one. The rows of the output are chosen first and written once,
    /// into memory that was admitted for their size. Rows that cancel out need no room, which
    /// matters most when the pool is nearly full of them.
    pub(crate) fn merge_runs_in_ram(
        &self,
        runs: &[SpineRun],
        split_overflow_pieces: bool,
    ) -> Result<Option<Arc<MemSpineRun>>> {
        let mut mem: Vec<&Arc<MemSpineRun>> = Vec::with_capacity(runs.len());
        for run in runs.iter().filter(|r| !r.is_empty()) {
            match run {
                SpineRun::InMemory(m) => mem.push(m),
                SpineRun::OnDisk(_) => return self.compact_runs_to_mem(runs),
            }
        }
        match mem.as_slice() {
            [] => return Ok(None),
            [one] if !one.has_split_pieces => return Ok(Some(Arc::clone(one))),
            _ => {}
        }

        let rows: usize = mem.iter().map(|m| m.row_count()).sum();
        let view_columns = self
            .schema
            .fields()
            .iter()
            .filter(|f| {
                matches!(
                    f.data_type(),
                    ArrowDataType::Utf8View | ArrowDataType::BinaryView
                )
            })
            .count();
        // The choice of rows with their weights, the views before they are compacted, and small
        // buffers for every column.
        let scratch = rows
            .saturating_mul(size_of::<(usize, usize)>() + size_of::<i64>() + 16 * view_columns)
            .saturating_add((self.schema.fields().len() + 1).saturating_mul(1024));
        let mut res = self.reserve("spine_ram_merge");
        res.try_grow(scratch)?;

        let mut picks: Vec<(usize, usize)> = Vec::with_capacity(rows);
        let mut weights: Vec<i64> = Vec::with_capacity(rows);
        let mut key_bytes = 0usize;
        let mut has_split_pieces = false;
        let overflow = || Error::SqlExec("Z-set weight overflow during spine compaction".into());

        // The run index breaks ties, so the oldest row represents a key.
        let mut heap: BinaryHeap<Reverse<(&[u8], usize)>> = mem
            .iter()
            .enumerate()
            .map(|(i, m)| Reverse((m.keys.key_at(0), i)))
            .collect();
        let mut next_row = vec![0usize; mem.len()];
        let mut merged_keys = 0usize;
        while let Some(&Reverse((key, first))) = heap.peek() {
            if merged_keys.is_multiple_of(CANCEL_INTERVAL) && self.cancel.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            merged_keys += 1;
            let pick = (first, next_row[first]);
            let mut sum = 0i128;
            while let Some(mut top) = heap.peek_mut() {
                let Reverse((k, i)) = *top;
                if k != key {
                    break;
                }
                let run = mem[i];
                let ws = run.batch.weights_slice();
                let mut row = next_row[i];
                while row < run.keys.len() && run.keys.key_at(row) == key {
                    sum = sum
                        .checked_add(i128::from(ws.map_or(1, |w| w[row])))
                        .ok_or_else(overflow)?;
                    row += 1;
                }
                next_row[i] = row;
                if row < run.keys.len() {
                    *top = Reverse((run.keys.key_at(row), i));
                } else {
                    std::collections::binary_heap::PeekMut::pop(top);
                }
            }
            let mut rest = sum;
            while rest != 0 {
                let piece = rest.clamp(i128::from(i64::MIN), i128::from(i64::MAX));
                if piece != rest {
                    if !split_overflow_pieces {
                        return Err(overflow());
                    }
                    has_split_pieces = true;
                }
                rest -= piece;
                picks.push(pick);
                weights.push(piece as i64);
                key_bytes = key_bytes.saturating_add(key.len());
            }
        }
        drop(heap);
        if picks.is_empty() {
            return Ok(None);
        }
        if picks.len() < rows / 4 * 3 {
            weights.shrink_to_fit();
        }
        let sources: Vec<RecordBatch> = mem.iter().map(|m| m.batch.batch.clone()).collect();
        let output = match picked_batch_bytes(&self.schema, &sources, &picks) {
            Some(rows) => rows
                .saturating_add(key_bytes)
                .saturating_add((picks.len() + 1).saturating_mul(size_of::<u32>())),
            // The rows of the output are rows of the input.
            None => mem.iter().map(|m| m.mem_bytes).sum(),
        };
        res.try_grow(output)?;
        let mut out_keys = EncodedKeys::with_capacity(picks.len(), key_bytes);
        for &(run, row) in &picks {
            out_keys.push_key(mem[run].keys.key_at(row))?;
        }
        let batch = gather_interleaved(&self.schema, &sources, &picks)?;
        drop((sources, picks));
        let batch = ExecBatch::with_weights(batch, Int64Array::from(weights))?;
        MemSpineRun::new_charged(batch, out_keys, has_split_pieces, res).map(Some)
    }
}
