//! Sideways information passing for invariant scans inside recursive steps.
//! A negative test may discard a row. A positive test still goes through the exact join.
use super::*;
use crate::exec::pipeline::{OpDesc, SourceDesc, StepExternalSpool};
use crate::exec::selection::{BatchView, FreshOutput};
use crate::exec::spill::BlockedBloomFilter;
use std::sync::RwLock;

/// Only cross a scan boundary and plain column renames. In particular we cannot drop
/// unmatched rows of an anti/outer join or change the input of LIMIT or a fallible expression.
pub(in crate::exec::pipeline) fn candidate<'a>(
    source: &SourceDesc,
    ops: &'a [OpDesc],
    external: &[StepExternalSpool],
) -> Option<(usize, &'a OpDesc)> {
    #[cfg(any(test, feature = "test-hooks"))]
    if crate::exec::profile::reference() {
        return None;
    }
    match source {
        SourceDesc::PaxScan { .. } => {}
        SourceDesc::Spool { spool_id, .. }
            if matches!(
                external.get(*spool_id),
                Some(StepExternalSpool::CapturedOuter(_))
            ) => {}
        _ => return None,
    }
    let pos = ops
        .iter()
        .position(|op| !matches!(op, OpDesc::Project { .. }))?;
    let op = &ops[pos];
    let keys = match op {
        OpDesc::KeyedStateLookupJoin {
            kind: JoinKind::Inner | JoinKind::Semi,
            left_keys,
            ..
        }
        | OpDesc::HashJoinProbe {
            kind: JoinKind::Inner | JoinKind::Semi,
            left_keys,
            ..
        } => left_keys,
        _ => return None,
    };
    let mut column = direct_fixed(keys)?;
    for projection in ops[..pos].iter().rev() {
        let OpDesc::Project {
            exprs,
            output_types,
            ..
        } = projection
        else {
            unreachable!()
        };
        column = *crate::exec::selection::passthrough(exprs, output_types)?.get(column)?;
    }
    Some((column, op))
}

/// Only the coordinator writes between rounds. Cached inline scans keep the same handle.
/// Every newly admitted frontier extends the range and Bloom filter, even after index spill.
#[derive(Clone)]
pub(in crate::exec::pipeline) struct FrontierKeys(Arc<RwLock<Summary>>);

struct Summary {
    min: u64,
    max: u64,
    bloom: Option<(BlockedBloomFilter, MemoryReservation)>,
}

impl FrontierKeys {
    pub(in crate::exec::pipeline) fn new(ctx: &ExecContext<'_>) -> Self {
        // Keep the range even when optional Bloom storage cannot be admitted.
        let mut charge = ctx.reserve_memory("recursive_sip");
        let bytes = (charge.available_bytes() / 128).min(32 * 1024);
        let blocks = bytes / BlockedBloomFilter::BLOCK_BYTES;
        let bloom = (blocks > 0
            && matches!(
                charge.try_grow_optional(blocks * BlockedBloomFilter::BLOCK_BYTES),
                Ok(MemoryPressure::Ok)
            ))
        .then(|| (BlockedBloomFilter::with_blocks(blocks, 0x534950), charge));
        Self(Arc::new(RwLock::new(Summary {
            min: u64::MAX,
            max: 0,
            bloom,
        })))
    }

    pub(in crate::exec::pipeline) fn extend(&self, array: &dyn Array) -> Result<()> {
        let mut summary = self.0.write().unwrap();
        with_fixed_keys!(array, |values| {
            for key in (0..values.len()).filter_map(|i| ordered_key(values, i)) {
                summary.min = summary.min.min(key);
                summary.max = summary.max.max(key);
                if let Some((bloom, _)) = &mut summary.bloom {
                    bloom.insert(&key.to_le_bytes());
                }
            }
            Ok(())
        })
    }
}

/// Widen signed keys before flipping the sign bit to preserve integer order.
fn ordered_key<T: FixedKey>(values: &PrimitiveArray<T>, row: usize) -> Option<u64> {
    if values.is_null(row) {
        return None;
    }
    let bits = T::widen(values.value(row));
    Some(if T::DATA_TYPE == arrow_schema::DataType::UInt64 {
        bits
    } else {
        bits ^ (1 << 63)
    })
}

impl HashJoinState {
    /// A step-local hash build may be a raw frontier or a derived set of keys. Use the
    /// actual build column, never a guess about which recursive member produced it.
    pub(in crate::exec::pipeline) fn scan_keys(
        &self,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<FrontierKeys>> {
        let (JoinKeys::Fixed { build }, Some(HashJoinMode::InMemory { table, .. })) =
            (self.strategy, self.mode.get())
        else {
            return Ok(None);
        };
        let keys = FrontierKeys::new(ctx);
        keys.extend(table.right_batch.column(build).as_ref())?;
        Ok(Some(keys))
    }
}

/// First streaming operator on a PAX or captured spool scan. Whole rejected batches never
/// enter the lookup. Under memory pressure pass the original batch to the exact join.
pub(in crate::exec::pipeline) struct ScanPushdownFilter {
    pub column: usize,
    pub keys: FrontierKeys,
}

impl ScanPushdownFilter {
    fn filter(&self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        let mut scratch = ctx.reserve_memory("sip_mask");
        if !matches!(
            scratch.try_grow_optional(batch.num_rows().div_ceil(512) * 64),
            Ok(MemoryPressure::Ok)
        ) {
            return Ok(None);
        }
        let array = batch.batch.column(self.column);
        let keys = self.keys.0.read().unwrap();
        let keep = with_fixed_keys!(array, |values| {
            Ok(BooleanArray::new(
                BooleanBuffer::collect_bool(values.len(), |i| {
                    // Keep NULLs conservatively, including for IS NOT DISTINCT FROM.
                    let Some(key) = ordered_key(values, i) else {
                        return true;
                    };
                    key >= keys.min
                        && key <= keys.max
                        && keys
                            .bloom
                            .as_ref()
                            .is_none_or(|(bloom, _)| bloom.may_contain(&key.to_le_bytes()))
                }),
                None,
            ))
        })?;
        drop(keys);
        let mut view = BatchView::new(batch, scratch).with_fresh_output(FreshOutput::Uncharged);
        view.restrict(keep)?;
        if view.len() == batch.num_rows() {
            return Ok(None);
        }
        view.dense(None).map(Some)
    }
}

impl VectorizedOp for ScanPushdownFilter {
    type LocalState = ();
    fn init_local(&self, _: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
    fn supports_parallel(&self) -> bool {
        true
    }
    fn process(
        &self,
        batch: ExecBatch,
        _: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        match self.filter(&batch, ctx) {
            Ok(Some(filtered)) => {
                #[cfg(any(test, feature = "test-hooks"))]
                crate::exec::profile::count(
                    "sip_rows_skipped",
                    batch.num_rows() - filtered.num_rows(),
                );
                drop(batch);
                if filtered.num_rows() == 0 {
                    Ok(true)
                } else {
                    emit(filtered)
                }
            }
            Ok(None) | Err(Error::MemoryLimitExceeded { .. }) => emit(batch),
            Err(e) => Err(e),
        }
    }
}
