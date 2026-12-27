//! Universal columnar data unit (`ExecBatch`), batch coalescing, and Arrow <-> `Value`
//! conversion helpers shared across OLAP push pipelines and DBSP circuits.

use std::collections::VecDeque;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder, make_view};
use arrow_array::types::ByteViewType;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array,
    GenericByteViewArray, Int32Array, Int64Array, ListArray, RecordBatch, RecordBatchOptions,
    StringViewArray, TimestampMicrosecondArray, UInt32Array, UInt64Array, new_null_array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use arrow_select::coalesce::BatchCoalescer;
use arrow_select::{concat, filter, take};

use crate::error::{Error, Result};
use crate::exec::DEFAULT_TARGET_BATCH_BYTES;
use crate::exec::spill::memory::{buffer_backing_allocation, logical_array_bytes};
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, exec_batch_memory_bytes, logical_exec_batch_bytes,
};
use crate::sql::types::{ColumnMeta, ColumnReader, append_record_batch_rows, coerce_value};
use crate::types::{DataType, Value};

#[cfg(test)]
static TEST_STAGE_DETACH_COUNT: AtomicUsize = AtomicUsize::new(0);
#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    /// Batch copies made on this thread (per-thread so parallel tests cannot perturb a probe).
    static TEST_TOTAL_COPY_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_COPIED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_stage_detach_count() {
    TEST_STAGE_DETACH_COUNT.store(0, Ordering::SeqCst);
    TEST_TOTAL_COPY_COUNT.with(|c| c.set(0));
    TEST_COPIED_BYTES.with(|c| c.set(0));
}

#[cfg(test)]
pub(crate) fn stage_detach_count() -> usize {
    TEST_STAGE_DETACH_COUNT.load(Ordering::SeqCst)
}

#[cfg(test)]
pub(crate) fn total_batch_copy_count() -> usize {
    TEST_TOTAL_COPY_COUNT.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn total_batch_copied_bytes() -> usize {
    TEST_COPIED_BYTES.with(std::cell::Cell::get)
}

#[cfg(any(test, feature = "test-hooks"))]
#[inline]
fn record_batch_copy(bytes: usize) {
    TEST_TOTAL_COPY_COUNT.with(|c| c.set(c.get() + 1));
    TEST_COPIED_BYTES.with(|c| c.set(c.get() + bytes));
    super::profile::event("detach", bytes);
}

/// One backing-allocation ownership group tracked on an [`ExecBatch`].
///
/// Tracks the shared [`MemoryReservation`], whether its Arrow buffers are externally pinned via
/// custom allocations (`MemSpineRun`), and the deduplicated base pointers of backing buffers it
/// covers (`backing_ptrs.is_empty()` only for bufferless 0-column / all-`NullArray` anchors).
#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct OwnerGroup {
    pub(crate) reservation: Arc<MemoryReservation>,
    pub(crate) pinned_external: bool,
    pub(crate) backing_ptrs: Arc<[usize]>,
}

/// Composable memory-accounting ownership state attached to an [`ExecBatch`].
///
/// Keeps a zero-heap-allocation fast path for fresh (`Uncharged`), single-owner dense (`Charged`),
/// and immutable `MemSpineRun` (`PinnedExternal`) batches, while representing mixed projections,
/// multi-input joins, negations, filters, and slices via deduplicated [`OwnerGroup`]s in
/// [`BatchOwnership::Composite`].
#[derive(Debug, Clone)]
#[doc(hidden)]
pub enum BatchOwnership {
    /// Freshly owned, uncharged buffers (e.g., PAX/Index/Values scan, detached copy, empty).
    Uncharged,
    /// Single-owner fast path: one allocation group covering EVERY buffer in `batch` + `weights`
    /// densely (not a sparse slice and no uncharged freshly allocated columns/weights).
    Charged(Arc<MemoryReservation>),
    /// Externally pinned `MemSpineRun` custom Arrow buffer allocations plus an `Arc` anchor so
    /// 0-column or bufferless arrays never drop their reservation early.
    PinnedExternal(Arc<MemoryReservation>),
    /// Composable ownership referencing one or more deduplicated [`OwnerGroup`]s, optionally
    /// slicing/projecting a subset (`partial`) and/or carrying freshly allocated buffers not yet
    /// covered by any group (`has_uncharged`).
    Composite {
        groups: Vec<OwnerGroup>,
        partial: bool,
        has_uncharged: bool,
    },
}

/// A batch paired with its exact admitted [`MemoryReservation`] under a destination
/// [`crate::exec::spill::MemoryManager`].
///
/// Field declaration order guarantees `batch` drops BEFORE `reservation`, so Arrow buffers are
/// freed before their budget returns to the manager (including on error, cancellation, or unwind).
#[derive(Debug)]
pub(crate) struct StagedBatch {
    batch: ExecBatch,
    reservation: MemoryReservation,
}

impl StagedBatch {
    /// Prepare `batch` for retention by a sink or writer using `template` for destination manager,
    /// kind, query account, and label.
    ///
    /// - Exclusive, dense, same-manager input transfers with **zero copy and zero global churn**.
    /// - Sole-owner `Composite` input transfers without copying when dense, growing only for
    ///   uncovered fresh buffers (or shrinking away dropped columns' bytes) and restoring the
    ///   original input intact on refusal.
    /// - Shared, sparse, externally pinned, or foreign-manager input pre-admits the full copy peak
    ///   while preserving existing source coverage, copies in a single pass, drops the source,
    ///   and shrinks excess slack to the exact detached footprint.
    /// - On capacity refusal (`max_total_bytes` or global hard cap), returns
    ///   [`PrepareStage::NeedCapacity`] with the **exact original input untouched**.
    pub(crate) fn prepare(
        batch: ExecBatch,
        template: &MemoryReservation,
        current_sink_bytes: usize,
        max_total_bytes: Option<usize>,
    ) -> Result<PrepareStage> {
        if batch.is_empty() {
            let pressure = if template.should_spill() {
                MemoryPressure::ShouldSpill
            } else {
                MemoryPressure::Ok
            };
            let weights = batch.weights.map(|_| Int64Array::from(Vec::<i64>::new()));
            let empty = ExecBatch {
                batch: RecordBatch::new_empty(batch.batch.schema()),
                weights,
                ownership: BatchOwnership::Uncharged,
            };
            return Ok(PrepareStage::Ready {
                staged: StagedBatch {
                    batch: empty,
                    reservation: template.sibling(template.label()),
                },
                pressure,
            });
        }

        let (rb, weights, ownership) = batch.into_parts_with_ownership();
        let uncharged_view = ExecBatch::from_parts(rb, weights, BatchOwnership::Uncharged);

        match ownership {
            BatchOwnership::Uncharged => {
                let retained = exec_batch_memory_bytes(&uncharged_view);
                let logical = logical_exec_batch_bytes(&uncharged_view);
                let oversized = retained > 4096 && retained > logical.saturating_mul(2);
                if oversized {
                    return Self::detach_into_staged(
                        uncharged_view,
                        template,
                        current_sink_bytes,
                        max_total_bytes,
                    );
                }
                if max_total_bytes
                    .is_some_and(|cap| current_sink_bytes.saturating_add(retained) > cap)
                {
                    return Ok(PrepareStage::NeedCapacity {
                        batch: uncharged_view,
                        needed: retained,
                    });
                }
                let mut res = template.sibling(template.label());
                match res.try_grow(retained) {
                    Ok(pressure) => Ok(PrepareStage::Ready {
                        staged: StagedBatch {
                            batch: uncharged_view,
                            reservation: res,
                        },
                        pressure,
                    }),
                    Err(Error::MemoryLimitExceeded { .. }) => Ok(PrepareStage::NeedCapacity {
                        batch: uncharged_view,
                        needed: retained,
                    }),
                    Err(err) => Err(err),
                }
            }
            BatchOwnership::Charged(reservation) => {
                let same_mgr = Arc::ptr_eq(template.manager(), reservation.manager());
                let charged = reservation.reserved();
                if same_mgr {
                    if max_total_bytes
                        .is_some_and(|cap| current_sink_bytes.saturating_add(charged) > cap)
                    {
                        let restored = ExecBatch::from_parts(
                            uncharged_view.batch,
                            uncharged_view.weights,
                            BatchOwnership::Charged(reservation),
                        );
                        return Ok(PrepareStage::NeedCapacity {
                            batch: restored,
                            needed: charged,
                        });
                    }
                    match Arc::try_unwrap(reservation) {
                        Ok(mut res) => {
                            let mut dst_res = template.sibling(template.label());
                            dst_res.absorb(&mut res);
                            let pressure = if dst_res.should_spill() {
                                MemoryPressure::ShouldSpill
                            } else {
                                MemoryPressure::Ok
                            };
                            return Ok(PrepareStage::Ready {
                                staged: StagedBatch {
                                    batch: uncharged_view,
                                    reservation: dst_res,
                                },
                                pressure,
                            });
                        }
                        Err(shared) => {
                            let restored = ExecBatch::from_parts(
                                uncharged_view.batch,
                                uncharged_view.weights,
                                BatchOwnership::Charged(shared),
                            );
                            return Self::detach_into_staged(
                                restored,
                                template,
                                current_sink_bytes,
                                max_total_bytes,
                            );
                        }
                    }
                }
                // Foreign MemoryManager: never transfer reservations across managers.
                let restored = ExecBatch::from_parts(
                    uncharged_view.batch,
                    uncharged_view.weights,
                    BatchOwnership::Charged(reservation),
                );
                Self::detach_into_staged(restored, template, current_sink_bytes, max_total_bytes)
            }
            BatchOwnership::PinnedExternal(reservation) => {
                let restored = ExecBatch::from_parts(
                    uncharged_view.batch,
                    uncharged_view.weights,
                    BatchOwnership::PinnedExternal(reservation),
                );
                Self::detach_into_staged(restored, template, current_sink_bytes, max_total_bytes)
            }
            BatchOwnership::Composite {
                mut groups,
                partial,
                has_uncharged,
            } => {
                let actual = exec_batch_memory_bytes(&uncharged_view);
                let logical = logical_exec_batch_bytes(&uncharged_view);
                let dense_enough = actual <= logical.saturating_mul(2).max(4096);
                let all_absorbable = dense_enough
                    && !groups.is_empty()
                    && groups.iter().all(|g| {
                        !g.pinned_external
                            && Arc::ptr_eq(template.manager(), g.reservation.manager())
                            && Arc::strong_count(&g.reservation) == 1
                    });

                if all_absorbable {
                    let total_group_res: usize =
                        groups.iter().map(|g| g.reservation.reserved()).sum();
                    // Target charge is `actual` when `has_uncharged` or `partial` (reconciling
                    // freshly allocated columns/weights or already-dropped columns), or
                    // `total_group_res.max(actual)` when exact.
                    let target_bytes = if has_uncharged || partial {
                        actual
                    } else {
                        total_group_res.max(actual)
                    };
                    if max_total_bytes
                        .is_some_and(|cap| current_sink_bytes.saturating_add(target_bytes) > cap)
                    {
                        let restored = ExecBatch::from_parts(
                            uncharged_view.batch,
                            uncharged_view.weights,
                            BatchOwnership::Composite {
                                groups,
                                partial,
                                has_uncharged,
                            },
                        );
                        return Ok(PrepareStage::NeedCapacity {
                            batch: restored,
                            needed: target_bytes,
                        });
                    }
                    let mut dst_res = template.sibling(template.label());
                    if target_bytes > total_group_res {
                        let extra = target_bytes - total_group_res;
                        match dst_res.try_grow(extra) {
                            Ok(_) => {}
                            Err(Error::MemoryLimitExceeded { .. }) => {
                                let restored = ExecBatch::from_parts(
                                    uncharged_view.batch,
                                    uncharged_view.weights,
                                    BatchOwnership::Composite {
                                        groups,
                                        partial,
                                        has_uncharged,
                                    },
                                );
                                return Ok(PrepareStage::NeedCapacity {
                                    batch: restored,
                                    needed: target_bytes,
                                });
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    // Attempt to unwrap every group; if a concurrent clone raced strong_count,
                    // restore any already-unwrapped groups cleanly and fall back to detach.
                    let mut unwrapped = Vec::with_capacity(groups.len());
                    let mut raced_idx = None;
                    for (idx, g) in groups.iter_mut().enumerate() {
                        // Move Arc out temporarily by swapping with a dummy only if strong_count == 1
                        if Arc::strong_count(&g.reservation) != 1 {
                            raced_idx = Some(idx);
                            break;
                        }
                    }
                    if raced_idx.is_none() {
                        let mut failed_restore: Option<Vec<OwnerGroup>> = None;
                        let mut iter = groups.into_iter();
                        while let Some(g) = iter.next() {
                            match Arc::try_unwrap(g.reservation) {
                                Ok(res) => unwrapped.push((res, g.pinned_external, g.backing_ptrs)),
                                Err(shared) => {
                                    let mut rebuilt = Vec::new();
                                    for (r, p, ptrs) in unwrapped.drain(..) {
                                        rebuilt.push(OwnerGroup {
                                            reservation: Arc::new(r),
                                            pinned_external: p,
                                            backing_ptrs: ptrs,
                                        });
                                    }
                                    rebuilt.push(OwnerGroup {
                                        reservation: shared,
                                        pinned_external: g.pinned_external,
                                        backing_ptrs: g.backing_ptrs,
                                    });
                                    rebuilt.extend(iter);
                                    failed_restore = Some(rebuilt);
                                    break;
                                }
                            }
                        }
                        if let Some(restored_groups) = failed_restore {
                            drop(dst_res);
                            let restored = ExecBatch::from_parts(
                                uncharged_view.batch,
                                uncharged_view.weights,
                                BatchOwnership::Composite {
                                    groups: restored_groups,
                                    partial,
                                    has_uncharged,
                                },
                            );
                            return Self::detach_into_staged(
                                restored,
                                template,
                                current_sink_bytes,
                                max_total_bytes,
                            );
                        }
                        for (mut res, _, _) in unwrapped {
                            dst_res.absorb(&mut res);
                        }
                        if dst_res.reserved() > target_bytes {
                            dst_res.shrink(dst_res.reserved() - target_bytes);
                        }
                        let pressure = if dst_res.should_spill() {
                            MemoryPressure::ShouldSpill
                        } else {
                            MemoryPressure::Ok
                        };
                        return Ok(PrepareStage::Ready {
                            staged: StagedBatch {
                                batch: uncharged_view,
                                reservation: dst_res,
                            },
                            pressure,
                        });
                    }
                }

                let restored = ExecBatch::from_parts(
                    uncharged_view.batch,
                    uncharged_view.weights,
                    BatchOwnership::Composite {
                        groups,
                        partial,
                        has_uncharged,
                    },
                );
                Self::detach_into_staged(restored, template, current_sink_bytes, max_total_bytes)
            }
        }
    }

    /// Pre-admit the full single-pass copy peak while preserving `batch`'s existing source
    /// coverage, copy into right-sized owned buffers, drop `batch`, and shrink slack to exact
    /// detached bytes. Never mutates or drops `batch` on admission refusal.
    fn detach_into_staged(
        batch: ExecBatch,
        template: &MemoryReservation,
        current_sink_bytes: usize,
        max_total_bytes: Option<usize>,
    ) -> Result<PrepareStage> {
        let copy_peak = batch.exact_detached_peak_bytes(0, batch.num_rows());
        if max_total_bytes.is_some_and(|cap| current_sink_bytes.saturating_add(copy_peak) > cap) {
            return Ok(PrepareStage::NeedCapacity {
                batch,
                needed: copy_peak,
            });
        }
        let mut copy_res = template.sibling(template.label());
        match copy_res.try_grow(copy_peak) {
            Ok(_) => {}
            Err(Error::MemoryLimitExceeded { .. }) => {
                return Ok(PrepareStage::NeedCapacity {
                    batch,
                    needed: copy_peak,
                });
            }
            Err(err) => return Err(err),
        }
        #[cfg(test)]
        TEST_STAGE_DETACH_COUNT.fetch_add(1, Ordering::Relaxed);
        let detached = batch.detach_rows_direct(0, batch.num_rows())?;
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::transfer(
            "staging",
            &batch.batch,
            batch.weights.as_ref(),
            &detached.batch,
            detached.weights.as_ref(),
        );
        // Drop source batch AFTER copy completes (releasing source groups) and BEFORE shrinking
        // `copy_res` to the exact detached footprint.
        drop(batch);
        let actual = exec_batch_memory_bytes(&detached);
        if actual <= copy_res.reserved() {
            copy_res.shrink(copy_res.reserved() - actual);
        } else {
            // Defensive: our peak formula covers every supported Arrow type + alignment + struct
            // overhead, so this branch is unreachable for standard types. If an exotic type ever
            // exceeds the estimate, grow strictly or propagate the error (dropping `detached`
            // and `copy_res` together).
            copy_res.try_grow(actual - copy_res.reserved())?;
        }
        let pressure = if copy_res.should_spill() {
            MemoryPressure::ShouldSpill
        } else {
            MemoryPressure::Ok
        };
        Ok(PrepareStage::Ready {
            staged: StagedBatch {
                batch: detached,
                reservation: copy_res,
            },
            pressure,
        })
    }

    /// Strictly prepare `batch`, turning capacity refusal into [`Error::MemoryLimitExceeded`].
    pub(crate) fn prepare_strict(
        batch: ExecBatch,
        template: &MemoryReservation,
    ) -> Result<(StagedBatch, MemoryPressure)> {
        match Self::prepare(batch, template, 0, None)? {
            PrepareStage::Ready { staged, pressure } => Ok((staged, pressure)),
            PrepareStage::NeedCapacity { needed, .. } => Err(template.manager().refusal(needed)),
        }
    }

    /// Construct a [`StagedBatch`] directly from an uncharged payload and an already-admitted
    /// exact reservation.
    #[inline]
    pub(crate) fn from_parts(batch: ExecBatch, reservation: MemoryReservation) -> Self {
        debug_assert!(!batch.is_charged_or_pinned());
        Self { batch, reservation }
    }

    #[inline]
    pub(crate) fn batch(&self) -> &ExecBatch {
        &self.batch
    }

    #[inline]
    pub(crate) fn reserved_bytes(&self) -> usize {
        self.reservation.reserved()
    }

    #[inline]
    pub(crate) fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    /// Convert back into an [`ExecBatch`] carrying this staged batch's exact [`MemoryReservation`]
    /// with zero copies and zero global churn.
    #[inline]
    pub(crate) fn into_charged_batch(self) -> ExecBatch {
        self.batch.attach_reservation(self.reservation)
    }

    /// Atomically absorb this staged batch's exact reservation into `dst` and return
    /// `(uncharged_batch, exact_absorbed_bytes)`.
    #[inline]
    pub(crate) fn absorb_into(mut self, dst: &mut MemoryReservation) -> (ExecBatch, usize) {
        let bytes = self.reservation.reserved();
        dst.absorb(&mut self.reservation);
        (self.batch, bytes)
    }
}

/// Outcome of [`StagedBatch::prepare`].
#[derive(Debug)]
pub(crate) enum PrepareStage {
    /// Batch is owned and accounted for in `staged`.
    Ready {
        staged: StagedBatch,
        pressure: MemoryPressure,
    },
    /// Destination could not admit the batch; `batch` is returned completely untouched with its
    /// original ownership intact for retry after spilling or splitting.
    NeedCapacity { batch: ExecBatch, needed: usize },
}

/// Universal columnar batch flowing through vectorized OLAP pipelines and DBSP circuits.
///
/// Invariant: when `weights` is `Some(w)`, `w.len() == batch.num_rows()` and `w.null_count() == 0`.
#[derive(Debug, Clone)]
pub struct ExecBatch {
    /// Columnar Arrow 60 batch matching the operator's output schema.
    pub batch: RecordBatch,
    /// `None` => implicit weight +1 for every row (OLAP zero-overhead fast path).
    /// `Some(w)` => signed DBSP Z-set multiplicity per row (`w.len() == batch.num_rows()`).
    pub weights: Option<Int64Array>,
    /// Memory-accounting ownership of this batch's buffers.
    #[doc(hidden)]
    pub ownership: BatchOwnership,
}

impl ExecBatch {
    /// Wrap an unweighted `RecordBatch` (implicit weight +1 per row).
    #[inline]
    pub fn new(batch: RecordBatch) -> Self {
        Self {
            batch,
            weights: None,
            ownership: BatchOwnership::Uncharged,
        }
    }

    /// Wrap a `RecordBatch` with explicit per-row Z-set weights.
    ///
    /// Fails if `weights.len() != batch.num_rows()` or `weights` contains nulls.
    pub fn with_weights(batch: RecordBatch, weights: Int64Array) -> Result<Self> {
        Self::validate_weights(&batch, &weights)?;
        Ok(Self {
            batch,
            weights: Some(weights),
            ownership: BatchOwnership::Uncharged,
        })
    }

    /// Construct from validated parts with explicit memory-accounting ownership.
    #[inline]
    #[doc(hidden)]
    pub fn from_parts(
        batch: RecordBatch,
        weights: Option<Int64Array>,
        ownership: BatchOwnership,
    ) -> Self {
        Self {
            batch,
            weights,
            ownership,
        }
    }

    /// Construct from optional weights without duplicating validation boilerplate.
    #[inline]
    pub(crate) fn from_optional_weights(
        batch: RecordBatch,
        weights: Option<Int64Array>,
    ) -> Result<Self> {
        match weights {
            Some(w) => Self::with_weights(batch, w),
            None => Ok(Self::new(batch)),
        }
    }

    /// Attach an exclusively owned [`MemoryReservation`] covering `batch` + `weights`.
    #[inline]
    pub(crate) fn attach_reservation(mut self, reservation: MemoryReservation) -> Self {
        if reservation.reserved() == 0 {
            self.ownership = BatchOwnership::Uncharged;
        } else {
            self.ownership = BatchOwnership::Charged(Arc::new(reservation));
        }
        self
    }

    /// Attach a shared [`MemoryReservation`] (e.g., when projecting or slicing an upstream batch).
    #[inline]
    pub(crate) fn attach_shared_reservation(
        mut self,
        reservation: Arc<MemoryReservation>,
        derived: bool,
    ) -> Self {
        if reservation.reserved() == 0 {
            self.ownership = BatchOwnership::Uncharged;
        } else if !derived {
            self.ownership = BatchOwnership::Charged(reservation);
        } else {
            let ptrs = collect_batch_backing_ptrs(&self.batch, self.weights.as_ref());
            self.ownership = BatchOwnership::Composite {
                groups: vec![OwnerGroup {
                    reservation,
                    pinned_external: false,
                    backing_ptrs: ptrs.into(),
                }],
                partial: true,
                has_uncharged: false,
            };
        }
        self
    }

    /// Tag this batch as backed by externally pinned Arrow custom allocations (`MemSpineRun`).
    #[inline]
    pub(crate) fn into_pinned_external(mut self, reservation: Arc<MemoryReservation>) -> Self {
        self.ownership = BatchOwnership::PinnedExternal(reservation);
        self
    }

    #[inline]
    #[doc(hidden)]
    pub fn is_charged_or_pinned(&self) -> bool {
        !matches!(self.ownership, BatchOwnership::Uncharged)
    }

    /// Collect the deduplicated [`OwnerGroup`]s currently backing `self`.
    pub(crate) fn owner_groups(&self) -> Vec<OwnerGroup> {
        match &self.ownership {
            BatchOwnership::Uncharged => Vec::new(),
            BatchOwnership::Charged(reservation) => vec![OwnerGroup {
                reservation: Arc::clone(reservation),
                pinned_external: false,
                backing_ptrs: collect_batch_backing_ptrs(&self.batch, self.weights.as_ref()).into(),
            }],
            BatchOwnership::PinnedExternal(reservation) => vec![OwnerGroup {
                reservation: Arc::clone(reservation),
                pinned_external: true,
                backing_ptrs: collect_batch_backing_ptrs(&self.batch, self.weights.as_ref()).into(),
            }],
            BatchOwnership::Composite { groups, .. } => groups.clone(),
        }
    }

    /// Collect cloned `Arc<MemoryReservation>` handles keeping all source groups of `self` alive
    /// (used by raw gather/merge picks to prevent premature drop while Arrow aliases remain live).
    pub(crate) fn owner_reservations(&self) -> Vec<Arc<MemoryReservation>> {
        match &self.ownership {
            BatchOwnership::Uncharged => Vec::new(),
            BatchOwnership::Charged(res) | BatchOwnership::PinnedExternal(res) => {
                vec![Arc::clone(res)]
            }
            BatchOwnership::Composite { groups, .. } => {
                groups.iter().map(|g| Arc::clone(&g.reservation)).collect()
            }
        }
    }

    /// Unwrap an exclusively owned `Charged` reservation out of `self`, leaving `self`
    /// [`BatchOwnership::Uncharged`]. Returns `None` if uncharged, shared, composite with multiple
    /// groups or uncovered allocations, or externally pinned.
    pub(crate) fn take_exclusive_reservation(&mut self) -> Option<MemoryReservation> {
        let current = std::mem::replace(&mut self.ownership, BatchOwnership::Uncharged);
        match current {
            BatchOwnership::Charged(reservation) => match Arc::try_unwrap(reservation) {
                Ok(res) => Some(res),
                Err(shared) => {
                    self.ownership = BatchOwnership::Charged(shared);
                    None
                }
            },
            BatchOwnership::Composite {
                mut groups,
                partial,
                has_uncharged,
            } if !has_uncharged && groups.len() == 1 && !groups[0].pinned_external => {
                let g = groups.pop().unwrap();
                match Arc::try_unwrap(g.reservation) {
                    Ok(res) => Some(res),
                    Err(shared) => {
                        self.ownership = BatchOwnership::Composite {
                            groups: vec![OwnerGroup {
                                reservation: shared,
                                pinned_external: false,
                                backing_ptrs: g.backing_ptrs,
                            }],
                            partial,
                            has_uncharged,
                        };
                        None
                    }
                }
            }
            other => {
                self.ownership = other;
                None
            }
        }
    }

    #[inline]
    pub(crate) fn into_parts_with_ownership(
        self,
    ) -> (RecordBatch, Option<Int64Array>, BatchOwnership) {
        (self.batch, self.weights, self.ownership)
    }

    /// Construct a batch derived from one or more source [`ExecBatch`]es, retaining ONLY those
    /// source [`OwnerGroup`]s whose backing allocations are actually referenced by `batch` or
    /// `weights` (plus bufferless anchors for non-empty bufferless outputs), deduplicating repeated
    /// references to the same group, and optionally attaching `extra_res` covering newly allocated
    /// buffers.
    pub(crate) fn from_derived(
        batch: RecordBatch,
        weights: Option<Int64Array>,
        sources: &[&ExecBatch],
        extra_res: Option<MemoryReservation>,
    ) -> Self {
        if batch.num_rows() == 0 {
            let empty_weights = weights.map(|_| Int64Array::from(Vec::<i64>::new()));
            return Self {
                batch: RecordBatch::new_empty(batch.schema()),
                weights: empty_weights,
                ownership: BatchOwnership::Uncharged,
            };
        }
        let mut candidates: Vec<OwnerGroup> = Vec::new();
        let mut any_src_partial = false;
        for src in sources {
            if matches!(
                src.ownership,
                BatchOwnership::Composite { partial: true, .. }
            ) {
                any_src_partial = true;
            }
            for g in src.owner_groups() {
                push_unique_owner_group(&mut candidates, g);
            }
        }
        let ownership = compose_ownership_for_output(
            &batch,
            weights.as_ref(),
            candidates,
            any_src_partial,
            extra_res,
        );
        Self {
            batch,
            weights,
            ownership,
        }
    }

    /// Re-derive ownership for a batch derived from `self` (slice/projection/view-sharing filter).
    #[inline]
    pub(crate) fn derived_ownership(&self) -> BatchOwnership {
        match &self.ownership {
            BatchOwnership::Uncharged => BatchOwnership::Uncharged,
            BatchOwnership::Charged(reservation) => BatchOwnership::Composite {
                groups: vec![OwnerGroup {
                    reservation: Arc::clone(reservation),
                    pinned_external: false,
                    backing_ptrs: collect_batch_backing_ptrs(&self.batch, self.weights.as_ref())
                        .into(),
                }],
                partial: true,
                has_uncharged: false,
            },
            BatchOwnership::PinnedExternal(reservation) => BatchOwnership::Composite {
                groups: vec![OwnerGroup {
                    reservation: Arc::clone(reservation),
                    pinned_external: true,
                    backing_ptrs: collect_batch_backing_ptrs(&self.batch, self.weights.as_ref())
                        .into(),
                }],
                partial: true,
                has_uncharged: false,
            },
            BatchOwnership::Composite {
                groups,
                has_uncharged,
                ..
            } => BatchOwnership::Composite {
                groups: groups.clone(),
                partial: true,
                has_uncharged: *has_uncharged,
            },
        }
    }

    /// Consume `self` after producing a projected `RecordBatch`, retaining source groups ONLY for
    /// aliased columns/weights and marking newly computed columns as uncovered until admitted.
    #[doc(hidden)]
    pub fn into_projected(self, projected: RecordBatch) -> Self {
        self.into_projected_with_reservation(projected, None)
    }

    /// Consume `self` after producing a projected `RecordBatch`, retaining source groups for
    /// aliased columns/weights and attaching `new_cols_res` as an independent [`OwnerGroup`] for
    /// newly computed columns.
    pub(crate) fn into_projected_with_reservation(
        self,
        projected: RecordBatch,
        new_cols_res: Option<MemoryReservation>,
    ) -> Self {
        if projected.num_rows() == 0 {
            let empty_weights = self.weights.map(|_| Int64Array::from(Vec::<i64>::new()));
            return Self {
                batch: RecordBatch::new_empty(projected.schema()),
                weights: empty_weights,
                ownership: BatchOwnership::Uncharged,
            };
        }
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::transfer(
            "project",
            &self.batch,
            self.weights.as_ref(),
            &projected,
            self.weights.as_ref(),
        );
        let (src_rb, weights, src_ownership) = self.into_parts_with_ownership();
        let (candidates, any_src_partial) =
            into_owner_groups(src_ownership, &src_rb, weights.as_ref());
        let ownership = compose_ownership_for_output(
            &projected,
            weights.as_ref(),
            candidates,
            any_src_partial,
            new_cols_res,
        );
        Self {
            batch: projected,
            weights,
            ownership,
        }
    }

    /// Compute the backing memory bytes of `candidate_batch` + `candidate_weights` NOT covered by
    /// `self`'s existing [`OwnerGroup`]s (used to pre-admit or resize newly computed columns).
    pub(crate) fn uncovered_output_bytes(
        &self,
        candidate_batch: &RecordBatch,
        candidate_weights: Option<&Int64Array>,
    ) -> usize {
        let groups = self.owner_groups();
        uncovered_batch_bytes(candidate_batch, candidate_weights, &groups)
    }

    fn validate_weights(batch: &RecordBatch, weights: &Int64Array) -> Result<()> {
        if weights.len() != batch.num_rows() {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch weight length {} does not match batch row count {}",
                weights.len(),
                batch.num_rows()
            )));
        }
        if weights.null_count() != 0 {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch weights must not contain NULLs (found {})",
                weights.null_count()
            )));
        }
        Ok(())
    }

    fn validate_for_schema(&self, schema: &SchemaRef) -> Result<()> {
        if self.batch.schema_ref() != schema {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch schema {:?} does not match expected schema {schema:?}",
                self.batch.schema_ref()
            )));
        }
        if let Some(weights) = &self.weights {
            Self::validate_weights(&self.batch, weights)?;
        }
        Ok(())
    }

    /// Create an empty unweighted `ExecBatch` with the given schema.
    #[inline]
    pub fn empty(schema: SchemaRef) -> Self {
        Self {
            batch: RecordBatch::new_empty(schema),
            weights: None,
            ownership: BatchOwnership::Uncharged,
        }
    }

    /// Create a zero-column `ExecBatch` with `row_count` rows (e.g., for `SELECT COUNT(*) FROM t`).
    pub fn new_zero_column(row_count: usize, weights: Option<Int64Array>) -> Result<Self> {
        let schema = Arc::new(Schema::empty());
        let batch = zero_col_record_batch(schema, row_count)?;
        match weights {
            Some(w) => Self::with_weights(batch, w),
            None => Ok(Self::new(batch)),
        }
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    #[inline]
    pub fn num_columns(&self) -> usize {
        self.batch.num_columns()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.batch.num_rows() == 0
    }

    #[inline]
    pub fn schema(&self) -> SchemaRef {
        self.batch.schema()
    }

    #[inline]
    pub fn into_record_batch(self) -> RecordBatch {
        self.batch
    }

    /// Borrow the underlying non-null weight slice if weighted.
    #[inline]
    pub fn weights_slice(&self) -> Option<&[i64]> {
        self.weights.as_ref().map(|w| w.values().as_ref())
    }

    /// Zero-copy slice of rows `[offset .. offset + length)`.
    ///
    /// Slices can retain the original batch's allocations. Use [`Self::compact_views`] or
    /// [`Self::detach_if_oversized`] before retaining a sparse slice.
    ///
    /// # Panics
    ///
    /// Panics if the requested range is outside the batch.
    pub fn slice(&self, offset: usize, length: usize) -> Self {
        let rows = self.num_rows();
        assert!(
            offset <= rows && length <= rows - offset,
            "ExecBatch slice range is out of bounds"
        );
        if length == 0 {
            // Return fresh empty arrays so an empty slice never pins parent buffers (F-004).
            return Self {
                batch: RecordBatch::new_empty(self.batch.schema()),
                weights: self
                    .weights
                    .as_ref()
                    .map(|_| Int64Array::from(Vec::<i64>::new())),
                ownership: BatchOwnership::Uncharged,
            };
        }
        let ownership = if offset == 0 && length == rows {
            self.ownership.clone()
        } else {
            self.derived_ownership()
        };
        Self {
            batch: self.batch.slice(offset, length),
            weights: self.weights.as_ref().map(|w| w.slice(offset, length)),
            ownership,
        }
    }

    /// Consume `self` and return a zero-copy slice of rows `[offset .. offset + length)`,
    /// preserving exclusive `Arc` ownership without bumping the reservation refcount.
    pub(crate) fn slice_owned(self, offset: usize, length: usize) -> Self {
        let rows = self.num_rows();
        assert!(
            offset <= rows && length <= rows - offset,
            "ExecBatch slice range is out of bounds"
        );
        if offset == 0 && length == rows {
            return self;
        }
        if length == 0 {
            let weights = self.weights.map(|_| Int64Array::from(Vec::<i64>::new()));
            return Self {
                batch: RecordBatch::new_empty(self.batch.schema()),
                weights,
                ownership: BatchOwnership::Uncharged,
            };
        }
        let ownership = match self.ownership {
            BatchOwnership::Uncharged => BatchOwnership::Uncharged,
            BatchOwnership::Charged(reservation) => BatchOwnership::Composite {
                groups: vec![OwnerGroup {
                    reservation,
                    pinned_external: false,
                    backing_ptrs: collect_batch_backing_ptrs(&self.batch, self.weights.as_ref())
                        .into(),
                }],
                partial: true,
                has_uncharged: false,
            },
            BatchOwnership::PinnedExternal(reservation) => BatchOwnership::Composite {
                groups: vec![OwnerGroup {
                    reservation,
                    pinned_external: true,
                    backing_ptrs: collect_batch_backing_ptrs(&self.batch, self.weights.as_ref())
                        .into(),
                }],
                partial: true,
                has_uncharged: false,
            },
            BatchOwnership::Composite {
                groups,
                has_uncharged,
                ..
            } => BatchOwnership::Composite {
                groups,
                partial: true,
                has_uncharged,
            },
        };
        Self {
            batch: self.batch.slice(offset, length),
            weights: self.weights.map(|w| w.slice(offset, length)),
            ownership,
        }
    }

    /// Conservative upper bound on the memory bytes of [`Self::detach_rows_direct`] for rows
    /// `[offset .. offset + length)`, covering exact output buffer capacities, 64-byte Arrow
    /// alignment padding, null bitmaps, weights, and per-array struct overhead.
    #[doc(hidden)]
    pub fn exact_detached_peak_bytes(&self, offset: usize, length: usize) -> usize {
        if length == 0 {
            return 0;
        }
        let end = offset.saturating_add(length).min(self.num_rows());
        let len = end.saturating_sub(offset);
        if len == 0 {
            return 0;
        }
        let align64 = |n: usize| n.saturating_add(63) & !63;
        let null_bitmap_bytes = |arr: &dyn Array| -> usize {
            if arr.null_count() == 0 {
                0
            } else {
                align64(len.div_ceil(8))
            }
        };

        let mut total = 0usize;
        for col in self.batch.columns() {
            let nulls = null_bitmap_bytes(col.as_ref());
            let col_bytes = match col.data_type() {
                ArrowDataType::Null => 128,
                ArrowDataType::Boolean => align64(len.div_ceil(8)).saturating_add(nulls),
                ArrowDataType::Int32 | ArrowDataType::Float32 => {
                    align64(len.saturating_mul(4)).saturating_add(nulls)
                }
                ArrowDataType::Int64
                | ArrowDataType::UInt64
                | ArrowDataType::Float64
                | ArrowDataType::Timestamp(_, _) => {
                    align64(len.saturating_mul(8)).saturating_add(nulls)
                }
                ArrowDataType::Utf8View => {
                    let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
                    let payload = byte_view_range_payload_bytes(arr, offset, end);
                    align64(len.saturating_mul(size_of::<u128>()))
                        .saturating_add(align64(payload))
                        .saturating_add(nulls)
                }
                ArrowDataType::BinaryView => {
                    let arr = col.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                    let payload = byte_view_range_payload_bytes(arr, offset, end);
                    align64(len.saturating_mul(size_of::<u128>()))
                        .saturating_add(align64(payload))
                        .saturating_add(nulls)
                }
                _ => {
                    // Fallback take path includes UInt32 index scratch.
                    logical_array_bytes(col.as_ref())
                        .saturating_add(align64(len.saturating_mul(4)))
                        .saturating_add(nulls)
                }
            };
            // Generous per-column Arrow `ArrayData` / `Buffer` struct & alignment allowance.
            total = total.saturating_add(col_bytes).saturating_add(512);
        }
        if total == 0 {
            total = len.saturating_mul(8).max(64);
        }
        if self.weights.is_some() {
            total = total
                .saturating_add(align64(len.saturating_mul(8)))
                .saturating_add(256);
        }
        total.max(64)
    }

    /// Single-pass copy of rows `[offset .. offset + length)` into completely independent,
    /// right-sized owned Arrow buffers (no `UInt32Array` index scratch, no `.gc()` second pass,
    /// no retained source buffer aliases).
    pub(crate) fn detach_rows_direct(&self, offset: usize, length: usize) -> Result<Self> {
        let rows = self.num_rows();
        let end = offset
            .checked_add(length)
            .filter(|&end| end <= rows)
            .ok_or_else(|| Error::SqlExec("ExecBatch detach range is out of bounds".into()))?;
        if length == 0 {
            return Ok(Self {
                batch: RecordBatch::new_empty(self.schema()),
                weights: self
                    .weights
                    .as_ref()
                    .map(|_| Int64Array::from(Vec::<i64>::new())),
                ownership: BatchOwnership::Uncharged,
            });
        }
        let batch = if self.batch.num_columns() == 0 {
            zero_col_record_batch(self.schema(), length)?
        } else {
            let mut cols = Vec::with_capacity(self.batch.num_columns());
            for col in self.batch.columns() {
                cols.push(detach_array_range_direct(col.as_ref(), offset, end)?);
            }
            let options = RecordBatchOptions::new().with_row_count(Some(length));
            RecordBatch::try_new_with_options(self.schema(), cols, &options)?
        };
        let weights = self
            .weights
            .as_ref()
            .map(|w| Int64Array::from(w.values()[offset..end].to_vec()));
        let out = Self {
            batch,
            weights,
            ownership: BatchOwnership::Uncharged,
        };
        #[cfg(any(test, feature = "test-hooks"))]
        record_batch_copy(exec_batch_memory_bytes(&out));
        Ok(out)
    }

    /// Copy rows `[offset .. offset + length)` into right-sized owned buffers.
    pub(crate) fn detach_rows(&self, offset: usize, length: usize) -> Result<Self> {
        self.detach_rows_direct(offset, length)
    }

    /// Copy all rows into completely independent buffers (zero shared buffers or custom
    /// allocations).
    pub(crate) fn detach_fully(&self) -> Result<Self> {
        self.detach_rows_direct(0, self.num_rows())
    }

    /// Compact sparse byte views and detach oversized fixed-width/boolean/weight slices when
    /// retained buffer capacity exceeds 2× the logical row bytes (and > 4 KiB).
    pub(crate) fn detach_if_oversized(self) -> Result<Self> {
        if self.is_empty() {
            let weights = self.weights.map(|_| Int64Array::from(Vec::<i64>::new()));
            return Ok(Self {
                batch: RecordBatch::new_empty(self.batch.schema()),
                weights,
                ownership: BatchOwnership::Uncharged,
            });
        }
        let retained = exec_batch_memory_bytes(&self);
        let logical = logical_exec_batch_bytes(&self);
        if retained > 4096 && retained > logical.saturating_mul(2) {
            self.detach_fully()
        } else {
            self.compact_sparse_views()
        }
    }

    /// Filter rows by a boolean mask (SQL NULLs treated as false), keeping `weights` in lockstep.
    ///
    /// View columns can share their payload buffers with the original batch. Use
    /// [`Self::compact_views`] before retaining a sparse result.
    pub fn filter(&self, mask: &BooleanArray) -> Result<Self> {
        let n = self.num_rows();
        if mask.len() != n {
            return Err(Error::InvalidSchema(format!(
                "filter mask length {} does not match batch row count {n}",
                mask.len()
            )));
        }
        let kept = mask.true_count();
        if kept == n && mask.null_count() == 0 {
            return Ok(self.clone());
        }
        if kept == 0 {
            return Ok(Self {
                batch: RecordBatch::new_empty(self.schema()),
                weights: self
                    .weights
                    .as_ref()
                    .map(|_| Int64Array::from(Vec::<i64>::new())),
                ownership: BatchOwnership::Uncharged,
            });
        }
        let batch = if self.num_columns() == 0 {
            zero_col_record_batch(self.schema(), kept)?
        } else {
            filter::filter_record_batch(&self.batch, mask)?
        };
        let weights = match &self.weights {
            Some(w) => {
                let filtered = filter::filter(w, mask)?;
                let arr = filtered
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone();
                Some(arr)
            }
            None => None,
        };
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::transfer(
            "output_filter",
            &self.batch,
            self.weights.as_ref(),
            &batch,
            weights.as_ref(),
        );
        // Retain source groups ONLY if actual backing buffers (e.g. out-of-line ByteView
        // data_buffers) are still referenced by `batch` (F-004).
        Ok(Self::from_derived(batch, weights, &[self], None))
    }

    /// Consume `self` and filter rows by `mask`, preserving exclusive ownership when all rows pass
    /// and releasing upstream charges immediately when no source backing buffer is actually shared.
    #[doc(hidden)]
    pub fn into_filtered(self, mask: &BooleanArray) -> Result<Self> {
        self.into_filtered_with_reservation(mask, None)
    }

    /// Consume `self` and filter rows by `mask`, retaining only actually shared source groups and
    /// attaching `new_bufs_res` for newly allocated output buffers.
    pub(crate) fn into_filtered_with_reservation(
        self,
        mask: &BooleanArray,
        new_bufs_res: Option<MemoryReservation>,
    ) -> Result<Self> {
        let n = self.num_rows();
        if mask.len() != n {
            return Err(Error::InvalidSchema(format!(
                "filter mask length {} does not match batch row count {n}",
                mask.len()
            )));
        }
        let kept = mask.true_count();
        if kept == n && mask.null_count() == 0 {
            return Ok(self);
        }
        if kept == 0 {
            let weights = self.weights.map(|_| Int64Array::from(Vec::<i64>::new()));
            return Ok(Self {
                batch: RecordBatch::new_empty(self.batch.schema()),
                weights,
                ownership: BatchOwnership::Uncharged,
            });
        }
        let batch = if self.num_columns() == 0 {
            zero_col_record_batch(self.schema(), kept)?
        } else {
            filter::filter_record_batch(&self.batch, mask)?
        };
        let weights = match &self.weights {
            Some(w) => {
                let filtered = filter::filter(w, mask)?;
                let arr = filtered
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone();
                Some(arr)
            }
            None => None,
        };
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::transfer(
            "output_filter",
            &self.batch,
            self.weights.as_ref(),
            &batch,
            weights.as_ref(),
        );
        let (src_rb, src_weights, src_ownership) = self.into_parts_with_ownership();
        let (candidates, any_src_partial) =
            into_owner_groups(src_ownership, &src_rb, src_weights.as_ref());
        let ownership = compose_ownership_for_output(
            &batch,
            weights.as_ref(),
            candidates,
            any_src_partial || true,
            new_bufs_res,
        );
        Ok(Self {
            batch,
            weights,
            ownership,
        })
    }

    /// Gather rows at `indices`, keeping `weights` in lockstep.
    ///
    /// If `self.weights` is `Some`, `indices` must not contain nulls (weights are always non-null).
    /// Non-null indices outside the batch return an error.
    pub fn take(&self, indices: &UInt32Array) -> Result<Self> {
        if let Some(weights) = &self.weights {
            Self::validate_weights(&self.batch, weights)?;
            if indices.null_count() != 0 {
                return Err(Error::InvalidSchema(
                    "cannot take from weighted ExecBatch with nullable indices".into(),
                ));
            }
        }
        if indices.is_empty() {
            return Ok(Self {
                batch: RecordBatch::new_empty(self.schema()),
                weights: self
                    .weights
                    .as_ref()
                    .map(|_| Int64Array::from(Vec::<i64>::new())),
                ownership: BatchOwnership::Uncharged,
            });
        }
        // Arrow checks all non-null indices against the row count, including zero-column batches.
        let batch = super::stop::take_batch(&self.batch, indices)?;
        let weights = match &self.weights {
            Some(w) => {
                let taken = super::stop::take(w, indices)?;
                let arr = taken.as_any().downcast_ref::<Int64Array>().unwrap().clone();
                Some(arr)
            }
            None => None,
        };
        Ok(Self::from_derived(batch, weights, &[self], None))
    }

    /// Gather rows at `indices` into completely detached, independent Arrow buffers (`Uncharged`,
    /// zero retained aliases to `self`).
    #[doc(hidden)]
    pub fn take_detached(&self, indices: &UInt32Array) -> Result<Self> {
        let taken = self.take(indices)?;
        if taken.is_empty() {
            return Ok(taken);
        }
        let batch = compact_owned_byte_view_record_batch(taken.batch)?;
        let out = Self {
            batch,
            weights: taken.weights,
            ownership: BatchOwnership::Uncharged,
        };
        #[cfg(any(test, feature = "test-hooks"))]
        record_batch_copy(exec_batch_memory_bytes(&out));
        Ok(out)
    }

    /// Negate Z-set weights (`-A`). For unweighted batches (implicit +1), produces `-1` weights.
    pub fn negate(&self) -> Result<Self> {
        let weights = build_negated_weights(self.num_rows(), self.weights.as_ref())?;
        Ok(Self::from_derived(
            self.batch.clone(),
            Some(weights),
            &[self],
            None,
        ))
    }

    /// Consume `self` and negate Z-set weights, attaching `weights_res` as an independent
    /// [`OwnerGroup`] for the newly allocated weight vector.
    pub(crate) fn negate_owned_with_reservation(
        self,
        weights_res: Option<MemoryReservation>,
    ) -> Result<Self> {
        let weights = build_negated_weights(self.num_rows(), self.weights.as_ref())?;
        let (rb, old_weights, src_ownership) = self.into_parts_with_ownership();
        let (candidates, any_src_partial) =
            into_owner_groups(src_ownership, &rb, old_weights.as_ref());
        let ownership = compose_ownership_for_output(
            &rb,
            Some(&weights),
            candidates,
            any_src_partial,
            weights_res,
        );
        Ok(Self {
            batch: rb,
            weights: Some(weights),
            ownership,
        })
    }

    /// Remove rows whose Z-set weight is 0 (no-op when unweighted or all weights are non-zero).
    pub fn drop_zero_weights(&self) -> Result<Self> {
        let Some(w) = &self.weights else {
            return Ok(self.clone());
        };
        if w.is_empty() || w.values().iter().all(|&v| v != 0) {
            return Ok(self.clone());
        }
        let mask = BooleanArray::new(
            BooleanBuffer::collect_bool(w.len(), |i| w.value(i) != 0),
            None,
        );
        self.filter(&mask)
    }

    /// Consume this batch, removing any rows whose Z-set weight is 0 and compacting sparse
    /// byte-view buffers if rows were dropped.
    ///
    /// Returns `Ok(None)` if the batch is empty or all rows had weight 0. Scans `weights` in a
    /// single pass without cloning on the common non-zero / unweighted paths.
    pub fn into_nonzero_weights(self) -> Result<Option<Self>> {
        if self.is_empty() {
            return Ok(None);
        }
        let Some(w) = &self.weights else {
            return Ok(Some(self));
        };
        Self::validate_weights(&self.batch, w)?;
        let vals = w.values();
        let Some(first_zero) = vals.iter().position(|&v| v == 0) else {
            return Ok(Some(self));
        };
        let mut nonzero_count = first_zero;
        let mask = BooleanArray::new(
            BooleanBuffer::collect_bool(vals.len(), |i| {
                if i < first_zero {
                    true
                } else {
                    let nz = vals[i] != 0;
                    if nz {
                        nonzero_count += 1;
                    }
                    nz
                }
            }),
            None,
        );
        if nonzero_count == 0 {
            return Ok(None);
        }
        let filtered = self.into_filtered(&mask)?.compact_sparse_views()?;
        if filtered.is_empty() {
            Ok(None)
        } else {
            Ok(Some(filtered))
        }
    }

    /// Compact `Utf8View`/`BinaryView` payloads and detach oversized view and validity buffers.
    pub fn compact_views(&self) -> Result<Self> {
        let compacted = compact_byte_view_record_batch(&self.batch)?;
        if !self.is_charged_or_pinned() {
            return Ok(Self {
                batch: compacted,
                weights: self.weights.clone(),
                ownership: BatchOwnership::Uncharged,
            });
        }
        Ok(Self::from_derived(
            compacted,
            self.weights.clone(),
            &[self],
            None,
        ))
    }

    /// A copy whose buffers contain nothing but the values of its rows. The buffers of `self` can
    /// also hold rows that a filter removed, or what is behind a `NULL`. The values do not show that,
    /// but buffers can be written out as a whole, for example as Arrow IPC or into shared memory.
    ///
    /// What a session or a source with a user returns is already a copy like this.
    pub fn detached(&self) -> Result<Self> {
        let columns = self.batch.columns().iter().map(detached_array);
        let columns = columns.collect::<Result<_>>()?;
        let weights = self.weights.as_ref();
        let weights = weights.map(|weights| Int64Array::from(weights.values().to_vec()));
        let options = RecordBatchOptions::new().with_row_count(Some(self.num_rows()));
        let batch = RecordBatch::try_new_with_options(self.schema(), columns, &options)?;
        if !self.is_charged_or_pinned() {
            return Ok(Self {
                batch,
                weights,
                ownership: BatchOwnership::Uncharged,
            });
        }
        Ok(Self::from_derived(batch, weights, &[self], None))
    }

    /// Compact view columns when keeping this batch would retain disproportionately large buffers.
    #[doc(hidden)]
    pub fn compact_sparse_views(self) -> Result<Self> {
        if !has_byte_view_columns(&self.batch) {
            return Ok(self);
        }
        let (src_rb, weights, src_ownership) = self.into_parts_with_ownership();
        if matches!(src_ownership, BatchOwnership::Uncharged) {
            return Ok(Self {
                batch: compact_sparse_byte_view_record_batch(src_rb)?,
                weights,
                ownership: BatchOwnership::Uncharged,
            });
        }
        let (candidates, any_src_partial) =
            into_owner_groups(src_ownership, &src_rb, weights.as_ref());
        let compacted = compact_sparse_byte_view_record_batch(src_rb)?;
        let ownership = compose_ownership_for_output(
            &compacted,
            weights.as_ref(),
            candidates,
            any_src_partial,
            None,
        );
        Ok(Self {
            batch: compacted,
            weights,
            ownership,
        })
    }

    /// Concatenate multiple `ExecBatch`es sharing `schema`.
    ///
    /// If any input batch carries explicit `weights`, unweighted batches are promoted to `+1`
    /// so Z-set multiplicities are preserved across mixed streams.
    /// Sparse view columns are compacted to avoid retaining oversized backing buffers.
    pub fn concat(schema: &SchemaRef, batches: &[ExecBatch]) -> Result<Self> {
        let total_rows = batches.iter().try_fold(0usize, |rows, batch| {
            batch.validate_for_schema(schema)?;
            rows.checked_add(batch.num_rows())
                .ok_or_else(|| Error::SqlExec("ExecBatch concat row count overflow".into()))
        })?;
        if batches.is_empty() {
            return Ok(Self::empty(Arc::clone(schema)));
        }
        if batches.len() == 1 {
            return batches[0].clone().compact_sparse_views();
        }
        let batch = if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), total_rows)?
        } else {
            concat::concat_batches(schema, batches.iter().map(|b| &b.batch))?
        };
        let weights = if batches.iter().any(|b| b.weights.is_some()) {
            let mut merged = Vec::new();
            merged.try_reserve_exact(total_rows).map_err(|err| {
                Error::SqlExec(format!(
                    "cannot allocate concatenated ExecBatch weights: {err}"
                ))
            })?;
            for b in batches {
                match &b.weights {
                    Some(w) => merged.extend_from_slice(w.values().as_ref()),
                    None => merged.resize(merged.len() + b.num_rows(), 1),
                }
            }
            Some(Int64Array::from(merged))
        } else {
            None
        };
        let detach_views =
            has_byte_view_columns(&batch) && batches.iter().any(ExecBatch::is_charged_or_pinned);
        let batch = if detach_views {
            compact_owned_byte_view_record_batch(batch)?
        } else {
            compact_sparse_byte_view_record_batch(batch)?
        };
        Ok(Self {
            batch,
            weights,
            ownership: BatchOwnership::Uncharged,
        })
    }

    /// Append all rows of this batch as `Vec<Value>` into `out`.
    pub fn append_rows(&self, out: &mut Vec<Vec<Value>>) -> Result<()> {
        append_record_batch_rows(&self.batch, out)
    }
}

/// Accumulates small or irregular `ExecBatch`es into chunks bounded by `target_batch_size` rows
/// and `target_batch_bytes` logical bytes.
///
/// Handles 0-column batches and weighted Z-set batches cleanly alongside normal Arrow batches.
pub struct ExecBatchCoalescer {
    schema: SchemaRef,
    target_batch_size: usize,
    target_batch_bytes: usize,
    /// Fast path when unweighted and schema has >= 1 column.
    arrow_coalescer: Option<BatchCoalescer>,
    arrow_buffered_bytes: usize,
    /// Row buffer used when weighted or 0-column (or once weights appear in the stream).
    pending: VecDeque<ExecBatch>,
    pending_rows: usize,
    pending_bytes: usize,
    completed: VecDeque<ExecBatch>,
    state: CoalescerState,
}

enum CoalescerState {
    Open,
    Finished,
    Failed(String),
}

impl ExecBatchCoalescer {
    pub fn new(schema: SchemaRef, target_batch_size: usize) -> Self {
        Self::with_byte_limit(schema, target_batch_size, DEFAULT_TARGET_BATCH_BYTES)
    }

    pub fn with_byte_limit(
        schema: SchemaRef,
        target_batch_size: usize,
        target_batch_bytes: usize,
    ) -> Self {
        let target_batch_size = target_batch_size.max(1);
        let target_batch_bytes = target_batch_bytes.max(1);
        let arrow_coalescer = (!schema.fields().is_empty())
            .then(|| BatchCoalescer::new(Arc::clone(&schema), target_batch_size));
        Self {
            schema,
            target_batch_size,
            target_batch_bytes,
            arrow_coalescer,
            arrow_buffered_bytes: 0,
            pending: VecDeque::new(),
            pending_rows: 0,
            pending_bytes: 0,
            completed: VecDeque::new(),
            state: CoalescerState::Open,
        }
    }

    #[inline]
    pub fn target_batch_size(&self) -> usize {
        self.target_batch_size
    }

    #[inline]
    pub fn target_batch_bytes(&self) -> usize {
        self.target_batch_bytes
    }

    /// Whether the coalescer holds neither completed nor buffered rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.completed.is_empty()
            && self.pending_rows == 0
            && self
                .arrow_coalescer
                .as_ref()
                .is_none_or(|ac| ac.get_buffered_rows() == 0)
    }

    /// Whether no completed batch is waiting to be popped.
    #[inline]
    pub fn completed_is_empty(&self) -> bool {
        self.completed.is_empty()
    }

    /// Push a batch into the coalescer. Valid empty batches are ignored.
    ///
    /// Invalid inputs leave the coalescer unchanged. A successful finish closes it
    /// to all further input. An internal coalescing error ends the stream.
    pub fn push(&mut self, batch: ExecBatch) -> Result<()> {
        match &self.state {
            CoalescerState::Open => {}
            CoalescerState::Finished => {
                return Err(Error::SqlExec(
                    "ExecBatchCoalescer push after finish".into(),
                ));
            }
            CoalescerState::Failed(reason) => {
                return Err(Self::failed_error(reason));
            }
        }
        batch.validate_for_schema(&self.schema)?;
        if batch.is_empty() {
            return Ok(());
        }
        self.push_validated(batch).map_err(|err| self.fail(err))
    }

    fn push_validated(&mut self, batch: ExecBatch) -> Result<()> {
        // If we were on the unweighted Arrow fast path and a weighted batch arrives,
        // flush any buffered unweighted rows into the general buffer first.
        if batch.weights.is_some()
            && let Some(mut ac) = self.arrow_coalescer.take()
        {
            ac.finish_buffered_batch()?;
            self.arrow_buffered_bytes = 0;
            while let Some(rb) = ac.next_completed_batch() {
                if rb.num_rows() > 0 {
                    let eb = ExecBatch::new(rb).compact_sparse_views()?;
                    self.pending_rows += eb.num_rows();
                    self.pending_bytes = self
                        .pending_bytes
                        .saturating_add(logical_exec_batch_bytes(&eb));
                    self.pending.push_back(eb);
                }
            }
        }

        if let Some(ac) = &mut self.arrow_coalescer {
            let detach_views = batch.is_charged_or_pinned() && has_byte_view_columns(&batch.batch);
            let rb = if detach_views {
                compact_owned_byte_view_record_batch(batch.batch)?
            } else {
                batch.batch
            };
            let sizer = BatchRowSizer::from_record_batch(&rb, false);
            let total_rows = rb.num_rows();
            let mut offset = 0usize;
            while offset < total_rows {
                let first_row_bytes = sizer.row_bytes(offset);
                let buffered_rows = ac.get_buffered_rows();
                if buffered_rows > 0
                    && self.arrow_buffered_bytes.saturating_add(first_row_bytes)
                        > self.target_batch_bytes
                {
                    ac.finish_buffered_batch()?;
                    self.arrow_buffered_bytes = 0;
                    while let Some(done) = ac.next_completed_batch() {
                        if done.num_rows() > 0 {
                            self.completed
                                .push_back(ExecBatch::new(done).compact_sparse_views()?);
                        }
                    }
                }

                let rem_rows = self.target_batch_size - ac.get_buffered_rows();
                let rem_bytes = self
                    .target_batch_bytes
                    .saturating_sub(self.arrow_buffered_bytes);
                let (take_rows, take_bytes) = sizer.next_chunk(offset, rem_rows, rem_bytes);
                debug_assert!(take_rows >= 1);

                // If `ac` is currently empty and this chunk already fills a full output chunk
                // (by row count or byte target), emit it directly in right-sized buffers without
                // routing through `BatchCoalescer` (zero double-copy and exact skewed splitting).
                if ac.get_buffered_rows() == 0
                    && (take_rows >= self.target_batch_size
                        || take_bytes >= self.target_batch_bytes
                        || (offset == 0 && take_rows < total_rows && take_bytes > rem_bytes / 2))
                    && (take_rows >= self.target_batch_size
                        || take_bytes >= self.target_batch_bytes
                        || offset + take_rows < total_rows)
                {
                    let emitted = if offset == 0 && take_rows == total_rows {
                        ExecBatch::new(rb.clone()).detach_if_oversized()?
                    } else {
                        ExecBatch::new(rb.slice(offset, take_rows))
                            .detach_rows_direct(0, take_rows)?
                    };
                    self.completed.push_back(emitted);
                    offset += take_rows;
                    continue;
                }

                let slice_rb = if offset == 0 && take_rows == total_rows {
                    rb.clone()
                } else {
                    let s = rb.slice(offset, take_rows);
                    if has_byte_view_columns(&s) {
                        compact_sparse_byte_view_record_batch(s)?
                    } else {
                        s
                    }
                };
                #[cfg(any(test, feature = "test-hooks"))]
                super::profile::event("coalescer_input", take_bytes);
                ac.push_batch(slice_rb)?;
                let mut drained = false;
                while let Some(done) = ac.next_completed_batch() {
                    drained = true;
                    if done.num_rows() > 0 {
                        self.completed
                            .push_back(ExecBatch::new(done).compact_sparse_views()?);
                    }
                }
                if ac.get_buffered_rows() == 0 {
                    self.arrow_buffered_bytes = 0;
                } else if drained {
                    self.arrow_buffered_bytes = take_bytes;
                } else {
                    self.arrow_buffered_bytes =
                        self.arrow_buffered_bytes.saturating_add(take_bytes);
                }
                if ac.get_buffered_rows() > 0
                    && self.arrow_buffered_bytes >= self.target_batch_bytes
                {
                    ac.finish_buffered_batch()?;
                    self.arrow_buffered_bytes = 0;
                    while let Some(done) = ac.next_completed_batch() {
                        if done.num_rows() > 0 {
                            self.completed
                                .push_back(ExecBatch::new(done).compact_sparse_views()?);
                        }
                    }
                }
                offset += take_rows;
            }
            return Ok(());
        }

        // General path: weighted or 0-column batches. Uses exact per-row widths so skewed
        // weighted batches respect `target_batch_bytes` identically to the unweighted path (F-014).
        let batch_bytes = logical_exec_batch_bytes(&batch);
        let pending_rows = self
            .pending_rows
            .checked_add(batch.num_rows())
            .ok_or_else(|| Error::SqlExec("ExecBatchCoalescer row count overflow".into()))?;
        let batch = if pending_rows < self.target_batch_size {
            batch.compact_sparse_views()?
        } else {
            batch
        };
        self.pending_rows = pending_rows;
        self.pending_bytes = self.pending_bytes.saturating_add(batch_bytes);
        self.pending.push_back(batch);
        while self.pending_rows >= self.target_batch_size
            || self.pending_bytes >= self.target_batch_bytes
        {
            let rows = self.next_pending_chunk_rows();
            if rows == 0 {
                break;
            }
            // Only emit if we hit row target, byte target, or more rows remain after this chunk
            // (so a single sub-target partial batch stays buffered until more rows or `finish`).
            let chunk_fills = rows >= self.target_batch_size
                || rows < self.pending_rows
                || self.pending_bytes >= self.target_batch_bytes;
            if !chunk_fills {
                break;
            }
            self.flush_pending(rows)?;
        }
        Ok(())
    }

    /// Compute the exact row prefix from `self.pending` fitting within `target_batch_size` and
    /// `target_batch_bytes` using actual row widths (always taking at least 1 row for an
    /// unavoidable oversized singleton).
    fn next_pending_chunk_rows(&self) -> usize {
        if self.pending_rows == 0 {
            return 0;
        }
        let mut rows = 0usize;
        let mut bytes = 0usize;
        for batch in &self.pending {
            let sizer = BatchRowSizer::from_exec_batch(batch);
            for r in 0..batch.num_rows() {
                let rb = sizer.row_bytes(r);
                if rows > 0
                    && (rows >= self.target_batch_size
                        || bytes.saturating_add(rb) > self.target_batch_bytes)
                {
                    return rows;
                }
                rows += 1;
                bytes = bytes.saturating_add(rb);
                if rows >= self.target_batch_size {
                    return rows;
                }
            }
        }
        rows
    }

    fn flush_pending(&mut self, rows: usize) -> Result<()> {
        let mut remaining = rows;
        let mut parts = Vec::new();
        let mut tail = None;
        for batch in &self.pending {
            let taken = remaining.min(batch.num_rows());
            if taken < batch.num_rows() {
                parts.push(batch.slice(0, taken));
                let tail_rows = batch.num_rows() - taken;
                let remainder = batch.slice(taken, tail_rows);
                // Compact only the final retained remainder. Larger tails will be
                // split again by this push, so copying them here would repeat work.
                tail = Some(if tail_rows < self.target_batch_size {
                    remainder.compact_sparse_views()?
                } else {
                    remainder
                });
            } else {
                parts.push(batch.clone());
            }
            remaining -= taken;
            if remaining == 0 {
                break;
            }
        }
        debug_assert_eq!(remaining, 0);
        // Keep the accepted rows and counters intact until the chunk is ready.
        let chunk = ExecBatch::concat(&self.schema, &parts)?;
        self.pending.drain(..parts.len());
        if let Some(tail) = tail {
            self.pending.push_front(tail);
        }
        self.pending_rows -= rows;
        self.pending_bytes = self.pending.iter().fold(0usize, |acc, b| {
            acc.saturating_add(logical_exec_batch_bytes(b))
        });
        self.completed.push_back(chunk);
        Ok(())
    }

    /// Pop the next completed coalesced batch, if available.
    ///
    /// After an internal coalescing error, further output is unavailable and
    /// `finish()` will continue to return an error.
    #[inline]
    pub fn next_completed(&mut self) -> Option<ExecBatch> {
        if matches!(self.state, CoalescerState::Failed(_)) {
            return None;
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(out) = self.completed.front() {
            super::profile::observe(|p| {
                *p.bytes.entry("coalesced_output").or_default() += logical_exec_batch_bytes(out)
            });
        }
        self.completed.pop_front()
    }

    /// Flush any remaining buffered rows as a final partial batch, closing input.
    ///
    /// Repeated calls after success are no-ops. An internal error stays visible
    /// on subsequent calls.
    pub fn finish(&mut self) -> Result<()> {
        match &self.state {
            CoalescerState::Open => {}
            CoalescerState::Finished => return Ok(()),
            CoalescerState::Failed(reason) => return Err(Self::failed_error(reason)),
        }
        self.finish_buffered().map_err(|err| self.fail(err))?;
        self.state = CoalescerState::Finished;
        Ok(())
    }

    fn finish_buffered(&mut self) -> Result<()> {
        if let Some(ac) = &mut self.arrow_coalescer {
            ac.finish_buffered_batch()?;
            while let Some(rb) = ac.next_completed_batch() {
                if rb.num_rows() > 0 {
                    self.completed
                        .push_back(ExecBatch::new(rb).compact_sparse_views()?);
                }
            }
        } else {
            while self.pending_rows > 0 {
                let rows = self.next_pending_chunk_rows();
                self.flush_pending(rows)?;
            }
        }
        Ok(())
    }

    fn fail(&mut self, err: Error) -> Error {
        self.state = CoalescerState::Failed(err.to_string());
        err
    }

    fn failed_error(reason: &str) -> Error {
        Error::SqlExec(format!("ExecBatchCoalescer failed: {reason}"))
    }

    /// Flush buffered rows and return all remaining completed batches.
    pub fn finish_and_drain(&mut self) -> Result<Vec<ExecBatch>> {
        self.finish()?;
        Ok(self.completed.drain(..).collect())
    }
}

/// Collect sorted, deduplicated base allocation pointers of every non-empty Arrow backing buffer
/// in `batch` and optional `weights`.
pub(crate) fn collect_batch_backing_ptrs(
    batch: &RecordBatch,
    weights: Option<&Int64Array>,
) -> Vec<usize> {
    let mut ptrs = Vec::with_capacity(batch.num_columns().saturating_mul(2) + 2);
    fn visit_array(arr: &dyn Array, ptrs: &mut Vec<usize>) {
        let data = arr.to_data();
        for buf in data.buffers() {
            if let Some((base, _, _)) = buffer_backing_allocation(buf) {
                ptrs.push(base);
            }
        }
        if let Some(nulls) = data.nulls()
            && let Some((base, _, _)) = buffer_backing_allocation(nulls.buffer())
        {
            ptrs.push(base);
        }
        for child in data.child_data() {
            visit_array(arrow_array::make_array(child.clone()).as_ref(), ptrs);
        }
    }
    for col in batch.columns() {
        visit_array(col.as_ref(), &mut ptrs);
    }
    if let Some(w) = weights {
        visit_array(w, &mut ptrs);
    }
    ptrs.sort_unstable();
    ptrs.dedup();
    ptrs
}

/// Sum deduplicated backing bytes of buffers in `batch` + `weights` whose base pointer is NOT
/// covered by any [`OwnerGroup`] in `groups`.
pub(crate) fn uncovered_batch_bytes(
    batch: &RecordBatch,
    weights: Option<&Int64Array>,
    groups: &[OwnerGroup],
) -> usize {
    let mut seen: Vec<(usize, usize)> = Vec::new();
    fn visit_array(arr: &dyn Array, groups: &[OwnerGroup], seen: &mut Vec<(usize, usize)>) {
        let is_covered = |base: usize| {
            groups
                .iter()
                .any(|g| g.backing_ptrs.binary_search(&base).is_ok())
        };
        let data = arr.to_data();
        for buf in data.buffers() {
            if let Some((base, _, retained)) = buffer_backing_allocation(buf)
                && !is_covered(base)
                && !seen.iter().any(|&(b, _)| b == base)
            {
                seen.push((base, retained));
            }
        }
        if let Some(nulls) = data.nulls()
            && let Some((base, _, retained)) = buffer_backing_allocation(nulls.buffer())
            && !is_covered(base)
            && !seen.iter().any(|&(b, _)| b == base)
        {
            seen.push((base, retained));
        }
        for child in data.child_data() {
            visit_array(
                arrow_array::make_array(child.clone()).as_ref(),
                groups,
                seen,
            );
        }
    }
    for col in batch.columns() {
        visit_array(col.as_ref(), groups, &mut seen);
    }
    if let Some(w) = weights {
        visit_array(w, groups, &mut seen);
    }
    seen.into_iter()
        .fold(0usize, |acc, (_, b)| acc.saturating_add(b))
}

fn push_unique_owner_group(dst: &mut Vec<OwnerGroup>, group: OwnerGroup) {
    let ptr = Arc::as_ptr(&group.reservation);
    if let Some(existing) = dst.iter_mut().find(|g| Arc::as_ptr(&g.reservation) == ptr) {
        existing.pinned_external |= group.pinned_external;
        if existing.backing_ptrs != group.backing_ptrs {
            let mut merged: Vec<usize> = existing
                .backing_ptrs
                .iter()
                .chain(group.backing_ptrs.iter())
                .copied()
                .collect();
            merged.sort_unstable();
            merged.dedup();
            existing.backing_ptrs = merged.into();
        }
        return;
    }
    dst.push(group);
}

fn into_owner_groups(
    ownership: BatchOwnership,
    batch: &RecordBatch,
    weights: Option<&Int64Array>,
) -> (Vec<OwnerGroup>, bool) {
    match ownership {
        BatchOwnership::Uncharged => (Vec::new(), false),
        BatchOwnership::Charged(reservation) => (
            vec![OwnerGroup {
                reservation,
                pinned_external: false,
                backing_ptrs: collect_batch_backing_ptrs(batch, weights).into(),
            }],
            false,
        ),
        BatchOwnership::PinnedExternal(reservation) => (
            vec![OwnerGroup {
                reservation,
                pinned_external: true,
                backing_ptrs: collect_batch_backing_ptrs(batch, weights).into(),
            }],
            false,
        ),
        BatchOwnership::Composite {
            groups, partial, ..
        } => (groups, partial),
    }
}

fn compose_ownership_for_output(
    out_batch: &RecordBatch,
    out_weights: Option<&Int64Array>,
    candidates: Vec<OwnerGroup>,
    any_src_partial: bool,
    extra_res: Option<MemoryReservation>,
) -> BatchOwnership {
    let out_ptrs = collect_batch_backing_ptrs(out_batch, out_weights);
    let mut surviving: Vec<OwnerGroup> = Vec::with_capacity(candidates.len() + 1);
    let mut partial = any_src_partial;

    for g in candidates {
        if g.backing_ptrs.is_empty() {
            // Bufferless anchor (0-col or NullArray): keep while non-empty output is also
            // bufferless.
            if out_ptrs.is_empty() && out_batch.num_rows() > 0 {
                push_unique_owner_group(&mut surviving, g);
            }
            continue;
        }
        let mut matched = 0usize;
        for &p in g.backing_ptrs.iter() {
            if out_ptrs.binary_search(&p).is_ok() {
                matched += 1;
            }
        }
        if matched > 0 {
            if matched < g.backing_ptrs.len() {
                partial = true;
            }
            push_unique_owner_group(&mut surviving, g);
        }
    }

    let mut uncovered_ptrs: Vec<usize> = Vec::new();
    for &p in &out_ptrs {
        if !surviving
            .iter()
            .any(|g| g.backing_ptrs.binary_search(&p).is_ok())
        {
            uncovered_ptrs.push(p);
        }
    }

    let has_uncharged = if let Some(res) = extra_res {
        if res.reserved() > 0 {
            push_unique_owner_group(
                &mut surviving,
                OwnerGroup {
                    reservation: Arc::new(res),
                    pinned_external: false,
                    backing_ptrs: uncovered_ptrs.into(),
                },
            );
            false
        } else {
            !uncovered_ptrs.is_empty()
        }
    } else {
        !uncovered_ptrs.is_empty()
    };

    if surviving.is_empty() {
        return BatchOwnership::Uncharged;
    }
    if surviving.len() == 1 && !partial && !has_uncharged {
        let g = surviving.pop().unwrap();
        return if g.pinned_external {
            BatchOwnership::PinnedExternal(g.reservation)
        } else {
            BatchOwnership::Charged(g.reservation)
        };
    }
    BatchOwnership::Composite {
        groups: surviving,
        partial,
        has_uncharged,
    }
}

fn build_negated_weights(num_rows: usize, weights: Option<&Int64Array>) -> Result<Int64Array> {
    match weights {
        None => Ok(Int64Array::from(vec![-1i64; num_rows])),
        Some(w) => {
            let mut negated = Vec::with_capacity(w.len());
            for &v in w.values().iter() {
                let nv = v
                    .checked_neg()
                    .ok_or_else(|| Error::SqlExec("Z-set weight negation overflow".into()))?;
                negated.push(nv);
            }
            Ok(Int64Array::from(negated))
        }
    }
}

fn byte_view_range_payload_bytes<T: ByteViewType>(
    arr: &GenericByteViewArray<T>,
    offset: usize,
    end: usize,
) -> usize {
    let views = arr.views();
    let mut bytes = 0usize;
    if arr.null_count() == 0 {
        for &raw in &views[offset..end] {
            let len = (raw as u32) as usize;
            if len > 12 {
                bytes = bytes.saturating_add(len);
            }
        }
    } else {
        for i in offset..end {
            if arr.is_valid(i) {
                let len = (views[i] as u32) as usize;
                if len > 12 {
                    bytes = bytes.saturating_add(len);
                }
            }
        }
    }
    bytes
}

fn copy_range_nulls(arr: &dyn Array, offset: usize, length: usize) -> Option<NullBuffer> {
    if arr.null_count() == 0 {
        return None;
    }
    let mut any_null = false;
    let bb = BooleanBuffer::collect_bool(length, |i| {
        let valid = arr.is_valid(offset + i);
        if !valid {
            any_null = true;
        }
        valid
    });
    any_null.then(|| NullBuffer::new(bb))
}

fn detach_byte_view_range_direct<T: ByteViewType>(
    arr: &GenericByteViewArray<T>,
    offset: usize,
    end: usize,
) -> Result<ArrayRef>
where
    T::Native: AsRef<[u8]>,
{
    let len = end - offset;
    let nulls = copy_range_nulls(arr, offset, len);
    let total_payload = byte_view_range_payload_bytes(arr, offset, end);
    let mut views: Vec<u128> = Vec::with_capacity(len);
    let mut data_buffers: Vec<Buffer> = Vec::new();
    if total_payload == 0 {
        let src_views = arr.views();
        for i in offset..end {
            if nulls.as_ref().is_some_and(|n| n.is_null(i - offset)) {
                views.push(0);
            } else {
                views.push(src_views[i]);
            }
        }
    } else {
        const MAX_BUF_BYTES: usize = i32::MAX as usize;
        let first_cap = total_payload.min(MAX_BUF_BYTES);
        let mut cur_buf: Vec<u8> = Vec::with_capacity(first_cap);
        let mut buf_idx: u32 = 0;
        let src_views = arr.views();
        for i in offset..end {
            if nulls.as_ref().is_some_and(|n| n.is_null(i - offset)) {
                views.push(0);
                continue;
            }
            let raw = src_views[i];
            let vlen = (raw as u32) as usize;
            if vlen <= 12 {
                views.push(raw);
            } else {
                let bytes: &[u8] = arr.value(i).as_ref();
                if cur_buf.len().saturating_add(bytes.len()) > MAX_BUF_BYTES && !cur_buf.is_empty()
                {
                    data_buffers.push(Buffer::from_vec(std::mem::take(&mut cur_buf)));
                    buf_idx += 1;
                }
                let off = cur_buf.len() as u32;
                cur_buf.extend_from_slice(bytes);
                let prefix = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
                let packed = ((off as u128) << 96)
                    | ((buf_idx as u128) << 64)
                    | ((prefix as u128) << 32)
                    | (vlen as u128);
                views.push(packed);
            }
        }
        if !cur_buf.is_empty() {
            data_buffers.push(Buffer::from_vec(cur_buf));
        }
    }
    let array = GenericByteViewArray::<T>::try_new(
        ScalarBuffer::from(views),
        Arc::from(data_buffers),
        nulls,
    )?;
    Ok(Arc::new(array))
}

fn detach_array_range_direct(col: &dyn Array, offset: usize, end: usize) -> Result<ArrayRef> {
    let len = end - offset;
    macro_rules! detach_prim {
        ($array:ty) => {{
            let arr = col.as_any().downcast_ref::<$array>().unwrap();
            let nulls = copy_range_nulls(arr, offset, len);
            let vals = arr.values()[offset..end].to_vec();
            Ok(Arc::new(<$array>::new(ScalarBuffer::from(vals), nulls)) as ArrayRef)
        }};
    }
    match col.data_type() {
        ArrowDataType::Null => Ok(new_null_array(&ArrowDataType::Null, len)),
        ArrowDataType::Boolean => {
            let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            let nulls = copy_range_nulls(arr, offset, len);
            let bb = BooleanBuffer::collect_bool(len, |i| arr.value(offset + i));
            Ok(Arc::new(BooleanArray::new(bb, nulls)))
        }
        ArrowDataType::Int32 => detach_prim!(Int32Array),
        ArrowDataType::Int64 => detach_prim!(Int64Array),
        ArrowDataType::UInt64 => detach_prim!(UInt64Array),
        ArrowDataType::Float32 => detach_prim!(Float32Array),
        ArrowDataType::Float64 => detach_prim!(Float64Array),
        ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None) => {
            detach_prim!(TimestampMicrosecondArray)
        }
        ArrowDataType::Utf8View => {
            let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            detach_byte_view_range_direct(arr, offset, end)
        }
        ArrowDataType::BinaryView => {
            let arr = col.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            detach_byte_view_range_direct(arr, offset, end)
        }
        ArrowDataType::List(field) => {
            let list = col.as_any().downcast_ref::<ListArray>().unwrap();
            let nulls = copy_range_nulls(list, offset, len);
            let src_offsets = list.value_offsets();
            let child_start = if len == 0 {
                0
            } else {
                src_offsets[offset] as usize
            };
            let child_end = if len == 0 {
                0
            } else {
                src_offsets[end] as usize
            };
            let mut new_offsets = Vec::with_capacity(len + 1);
            let base = if len == 0 { 0 } else { src_offsets[offset] };
            for &off in &src_offsets[offset..=end] {
                new_offsets.push(off - base);
            }
            let detached_child =
                detach_array_range_direct(list.values().as_ref(), child_start, child_end)?;
            let offset_buf = OffsetBuffer::new(ScalarBuffer::from(new_offsets));
            Ok(Arc::new(ListArray::try_new(
                Arc::clone(field),
                offset_buf,
                detached_child,
                nulls,
            )?))
        }
        _ => {
            if let (Ok(start), Ok(stop)) = (u32::try_from(offset), u32::try_from(end)) {
                Ok(take::take(
                    col,
                    &UInt32Array::from_iter_values(start..stop),
                    None,
                )?)
            } else {
                Ok(take::take(
                    col,
                    &UInt64Array::from_iter_values(offset as u64..end as u64),
                    None,
                )?)
            }
        }
    }
}

/// Rows that [`BatchRowSizer::next_chunk`] sizes at once.
const SIZER_BLOCK: usize = 64;

/// Exact per-row logical byte width sizer shared across PAX selection, coalescing, joins,
/// expansion, DBSP stateless streaming, and spill chunking (F-014 / A1.1 unified chunking policy).
///
/// - For purely fixed-width batches, `next_chunk` runs in $O(1)$.
/// - For batches with `Utf8View`/`BinaryView` columns, scans only the inline `u128` view lengths
///   (one 32-bit load per row per byte-view column).
#[doc(hidden)]
pub struct BatchRowSizer<'a> {
    num_rows: usize,
    fixed_row_bytes: usize,
    var_views: VarViews<'a>,
    list_cols: Vec<&'a ListArray>,
}

/// Views of a batch's byte-view columns, held inline for up to [`VarViews::INLINE`] columns so
/// building a sizer does not allocate (sizing runs before admission on refusal paths, `F-008`).
struct VarViews<'a> {
    inline: [(&'a [u128], Option<&'a NullBuffer>); VarViews::INLINE],
    len: usize,
    overflow: Vec<(&'a [u128], Option<&'a NullBuffer>)>,
}

impl<'a> VarViews<'a> {
    const INLINE: usize = 8;

    fn new() -> Self {
        Self {
            inline: [(&[], None); Self::INLINE],
            len: 0,
            overflow: Vec::new(),
        }
    }

    fn push(&mut self, view: (&'a [u128], Option<&'a NullBuffer>)) {
        if self.len < Self::INLINE {
            self.inline[self.len] = view;
            self.len += 1;
        } else {
            self.overflow.push(view);
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn iter(&self) -> impl Iterator<Item = &(&'a [u128], Option<&'a NullBuffer>)> {
        self.inline[..self.len].iter().chain(self.overflow.iter())
    }
}

impl<'a> BatchRowSizer<'a> {
    #[doc(hidden)]
    pub fn from_exec_batch(batch: &'a ExecBatch) -> Self {
        Self::from_record_batch(&batch.batch, batch.weights.is_some())
    }

    pub(crate) fn from_record_batch(batch: &'a RecordBatch, has_weights: bool) -> Self {
        let mut fixed = 0usize;
        let mut var_views = VarViews::new();
        let mut list_cols = Vec::new();
        for col in batch.columns() {
            let null_extra = usize::from(col.null_count() > 0);
            match col.data_type() {
                ArrowDataType::Null => fixed += 1,
                ArrowDataType::Boolean => fixed += 1 + null_extra,
                ArrowDataType::Int32 | ArrowDataType::Float32 => fixed += 4 + null_extra,
                ArrowDataType::Int64
                | ArrowDataType::UInt64
                | ArrowDataType::Float64
                | ArrowDataType::Timestamp(_, _) => fixed += 8 + null_extra,
                ArrowDataType::Utf8View => {
                    fixed += size_of::<u128>() + null_extra;
                    let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
                    var_views.push((arr.views().as_ref(), arr.nulls()));
                }
                ArrowDataType::BinaryView => {
                    fixed += size_of::<u128>() + null_extra;
                    let arr = col.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                    var_views.push((arr.views().as_ref(), arr.nulls()));
                }
                ArrowDataType::List(_) => {
                    fixed += 4 + null_extra;
                    list_cols.push(col.as_any().downcast_ref::<ListArray>().unwrap());
                }
                _ => {
                    let avg = logical_array_bytes(col.as_ref()) / batch.num_rows().max(1);
                    fixed += avg.max(8);
                }
            }
        }
        if batch.num_columns() == 0 {
            fixed = 8;
        }
        if has_weights {
            fixed += 8;
        }
        Self {
            num_rows: batch.num_rows(),
            fixed_row_bytes: fixed.max(1),
            var_views,
            list_cols,
        }
    }

    #[inline]
    #[doc(hidden)]
    pub fn row_bytes(&self, row: usize) -> usize {
        let mut bytes = self.fixed_row_bytes;
        for &(views, nulls) in self.var_views.iter() {
            if nulls.is_none_or(|n| n.is_valid(row)) {
                let len = (views[row] as u32) as usize;
                if len > 12 {
                    bytes = bytes.saturating_add(len);
                }
            }
        }
        for list in &self.list_cols {
            bytes = bytes.saturating_add(list_row_logical_bytes(list, row));
        }
        bytes
    }

    /// Compute `(chunk_rows, chunk_bytes)` starting at `offset` fitting within `max_rows` and
    /// `max_bytes`. Always returns at least 1 row when `offset < num_rows` so callers can handle
    /// an oversized singleton explicitly against the hard memory limit.
    pub(crate) fn next_chunk(
        &self,
        offset: usize,
        max_rows: usize,
        max_bytes: usize,
    ) -> (usize, usize) {
        if offset >= self.num_rows {
            return (0, 0);
        }
        let max_rows = max_rows.max(1).min(self.num_rows - offset);
        if self.var_views.is_empty() && self.list_cols.is_empty() {
            let rows = (max_bytes / self.fixed_row_bytes).clamp(1, max_rows);
            return (rows, rows.saturating_mul(self.fixed_row_bytes));
        }
        let (mut count, mut bytes) = (0usize, 0usize);
        // Whole blocks that fit are added column by column. The row loop then places the limit
        // inside the first block that does not, so an offset never sizes more than one block that
        // it cannot use.
        while self.list_cols.is_empty() && max_rows - count >= SIZER_BLOCK {
            let next = bytes.saturating_add(self.block_bytes(offset + count));
            if next > max_bytes {
                break;
            }
            bytes = next;
            count += SIZER_BLOCK;
        }
        while count < max_rows {
            let next = bytes.saturating_add(self.row_bytes(offset + count));
            if next > max_bytes && count > 0 {
                break;
            }
            bytes = next;
            count += 1;
        }
        (count, bytes)
    }

    /// Sum of [`Self::row_bytes`] over the [`SIZER_BLOCK`] rows from `start`.
    fn block_bytes(&self, start: usize) -> usize {
        let mut bytes = self.fixed_row_bytes.saturating_mul(SIZER_BLOCK);
        for &(views, nulls) in self.var_views.iter() {
            let views = &views[start..start + SIZER_BLOCK];
            let long = |view: u128| match view as u32 {
                len @ 13.. => u64::from(len),
                _ => 0,
            };
            let payload: u64 = match nulls {
                None => views.iter().map(|&view| long(view)).sum(),
                Some(nulls) => (views.iter().enumerate())
                    .map(|(i, &view)| match nulls.is_valid(start + i) {
                        true => long(view),
                        false => 0,
                    })
                    .sum(),
            };
            bytes = bytes.saturating_add(payload as usize);
        }
        bytes
    }
}

fn list_row_logical_bytes(list: &ListArray, row: usize) -> usize {
    if list.is_null(row) {
        return 0;
    }
    let offsets = list.value_offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    let count = end - start;
    if count == 0 {
        return 0;
    }
    let child = list.values().as_ref();
    match child.data_type() {
        ArrowDataType::Boolean => count.div_ceil(8).saturating_add(count.div_ceil(8)),
        ArrowDataType::Int32 | ArrowDataType::Float32 => count.saturating_mul(5),
        ArrowDataType::Int64
        | ArrowDataType::UInt64
        | ArrowDataType::Float64
        | ArrowDataType::Timestamp(_, _) => count.saturating_mul(9),
        ArrowDataType::Utf8View => {
            let arr = child.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut total = count.saturating_mul(size_of::<u128>());
            for i in start..end {
                if arr.is_valid(i) {
                    let len = (arr.views()[i] as u32) as usize;
                    if len > 12 {
                        total = total.saturating_add(len);
                    }
                }
            }
            total
        }
        ArrowDataType::BinaryView => {
            let arr = child.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            let mut total = count.saturating_mul(size_of::<u128>());
            for i in start..end {
                if arr.is_valid(i) {
                    let len = (arr.views()[i] as u32) as usize;
                    if len > 12 {
                        total = total.saturating_add(len);
                    }
                }
            }
            total
        }
        ArrowDataType::List(_) => {
            let inner = child.as_any().downcast_ref::<ListArray>().unwrap();
            let mut total = count.saturating_mul(4);
            for i in start..end {
                total = total.saturating_add(list_row_logical_bytes(inner, i));
            }
            total
        }
        _ => count.saturating_mul(16),
    }
}

/// Construct a 0-column `RecordBatch` with an explicit `row_count`.
#[inline]
pub fn zero_col_record_batch(schema: SchemaRef, row_count: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    Ok(RecordBatch::try_new_with_options(
        schema,
        Vec::new(),
        &options,
    )?)
}

/// See [`ExecBatch::detached`].
fn detached_array(array: &ArrayRef) -> Result<ArrayRef> {
    // For an index that is null and out of bounds, `take` writes a default value. If the index were
    // in bounds, it would copy what is behind the `NULL`.
    let indices: UInt32Array = match array.nulls().filter(|nulls| nulls.null_count() > 0) {
        None => UInt32Array::from_iter_values(0..array.len() as u32),
        Some(nulls) => UInt32Array::new(
            (0..array.len())
                .map(|row| match nulls.is_valid(row) {
                    true => row as u32,
                    false => u32::MAX,
                })
                .collect(),
            Some(nulls.clone()),
        ),
    };
    let taken = take::take(array, &indices, None)?;
    let compacted = match taken.data_type() {
        // `take` still shares the texts.
        ArrowDataType::Utf8View => {
            let views = taken.as_any().downcast_ref::<StringViewArray>();
            compact_byte_view_array(views.expect("the type says so"), true)?
        }
        ArrowDataType::BinaryView => {
            let views = taken.as_any().downcast_ref::<BinaryViewArray>();
            compact_byte_view_array(views.expect("the type says so"), true)?
        }
        ArrowDataType::List(field) => {
            let lists = taken.as_any().downcast_ref::<ListArray>();
            let (_, offsets, values, nulls) = lists.expect("the type says so").clone().into_parts();
            let values = detached_array(&values)?;
            let lists = ListArray::try_new(Arc::clone(field), offsets, values, nulls)?;
            Some(Arc::new(lists) as ArrayRef)
        }
        _ => None,
    };
    Ok(compacted.unwrap_or(taken))
}

/// Compact `Utf8View`/`BinaryView` columns of a `RecordBatch` via `.gc()`.
pub fn compact_byte_view_record_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    compact_owned_byte_view_record_batch(batch.clone())
}

/// Compact view payloads even when dense, for callers detaching from source pages.
#[doc(hidden)]
pub fn compact_owned_byte_view_record_batch(batch: RecordBatch) -> Result<RecordBatch> {
    compact_byte_views(batch, true)
}

/// Compact sparse view columns before retaining a batch.
#[doc(hidden)]
pub fn compact_sparse_byte_view_record_batch(batch: RecordBatch) -> Result<RecordBatch> {
    compact_byte_views(batch, false)
}

pub(crate) fn has_byte_view_columns(batch: &RecordBatch) -> bool {
    batch.schema_ref().fields().iter().any(|f| {
        matches!(
            f.data_type(),
            ArrowDataType::Utf8View | ArrowDataType::BinaryView
        )
    })
}

fn compact_byte_views(batch: RecordBatch, force_payload: bool) -> Result<RecordBatch> {
    let is_list = |f: &Arc<Field>| matches!(f.data_type(), ArrowDataType::List(_));
    let has_lists = force_payload && batch.schema_ref().fields().iter().any(is_list);
    if !has_lists && !has_byte_view_columns(&batch) {
        return Ok(batch);
    }
    let (schema, mut columns, row_count) = batch.into_parts();
    // A projection may repeat the same view. Compact it only once and
    // preserve that alias in the output.
    let mut replaced: Vec<(ArrayRef, ArrayRef)> = Vec::new();
    for column in &mut columns {
        if let Some((_, replacement)) = replaced.iter().find(|(old, _)| Arc::ptr_eq(old, column)) {
            *column = Arc::clone(replacement);
            continue;
        }
        let compacted = match column.data_type() {
            ArrowDataType::Utf8View => compact_byte_view_array(
                column.as_any().downcast_ref::<StringViewArray>().unwrap(),
                force_payload,
            )?,
            ArrowDataType::BinaryView => compact_byte_view_array(
                column.as_any().downcast_ref::<BinaryViewArray>().unwrap(),
                force_payload,
            )?,
            ArrowDataType::List(_) if force_payload => compact_list_texts(column)?,
            _ => None,
        };
        if let Some(compacted) = compacted {
            replaced.push((Arc::clone(column), Arc::clone(&compacted)));
            *column = compacted;
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

/// Compact the texts and blobs inside of arrays, which `take` shares with its input like others.
/// `None` for arrays of anything else.
fn compact_list_texts(array: &ArrayRef) -> Result<Option<ArrayRef>> {
    let lists = array.as_any().downcast_ref::<ListArray>();
    let lists = lists.expect("the type says so");
    let ArrowDataType::List(field) = lists.data_type() else {
        unreachable!("the type of a list")
    };
    // A slice shares all values.
    let offsets = lists.value_offsets();
    let (first, last) = (offsets[0], offsets[lists.len()]);
    let values = (lists.values()).slice(first as usize, (last - first) as usize);
    let values = match values.data_type() {
        ArrowDataType::Utf8View => {
            let views = values.as_any().downcast_ref::<StringViewArray>();
            compact_byte_view_array(views.expect("the type says so"), true)?
        }
        ArrowDataType::BinaryView => {
            let views = values.as_any().downcast_ref::<BinaryViewArray>();
            compact_byte_view_array(views.expect("the type says so"), true)?
        }
        ArrowDataType::List(_) => compact_list_texts(&values)?,
        _ => None,
    };
    let Some(values) = values else {
        return Ok(None);
    };
    let offsets = OffsetBuffer::new(offsets.iter().map(|offset| offset - first).collect());
    let nulls = lists.nulls().cloned();
    let lists = ListArray::try_new(Arc::clone(field), offsets, values, nulls)?;
    Ok(Some(Arc::new(lists)))
}

/// [`GenericByteViewArray::gc`], which ends early if the work of this thread is stopped.
fn copy_byte_views<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
) -> Result<GenericByteViewArray<T>> {
    /// Below this, the copy takes less than a millisecond.
    const QUICK: usize = 1 << 20;
    const MAX_BUFFER: usize = i32::MAX as usize;
    let mut left = array.total_buffer_bytes_used();
    if left <= QUICK || !super::stop::is_polling() {
        return Ok(array.gc());
    }
    let mut poller = super::stop::Poller::default();
    let mut buffers: Vec<Buffer> = Vec::new();
    let mut current: Vec<u8> = Vec::with_capacity(left.min(MAX_BUFFER));
    let mut views: Vec<u128> = Vec::with_capacity(array.len());
    for (row, &view) in array.views().iter().enumerate() {
        // The length is in the low 32 bits. Up to 12 bytes are in the view itself.
        if view as u32 <= 12 || array.is_null(row) {
            views.push(if array.is_null(row) { 0 } else { view });
            continue;
        }
        let value: &[u8] = array.value(row).as_ref();
        if current.len() + value.len() > MAX_BUFFER {
            buffers.push(std::mem::take(&mut current).into());
            current.reserve_exact(left.min(MAX_BUFFER));
        }
        views.push(make_view(value, buffers.len() as u32, current.len() as u32));
        for piece in value.chunks(QUICK) {
            poller.spend(piece.len())?;
            current.extend_from_slice(piece);
        }
        left -= value.len();
    }
    if !current.is_empty() {
        buffers.push(current.into());
    }
    Ok(GenericByteViewArray::try_new(
        views.into(),
        buffers,
        array.nulls().cloned(),
    )?)
}

fn compact_byte_view_array<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    force_payload: bool,
) -> Result<Option<ArrayRef>> {
    fn retained_bytes(buffer: &Buffer) -> usize {
        // Externally owned buffers may report a capacity of zero.
        buffer
            .capacity()
            .max(buffer.ptr_offset().saturating_add(buffer.len()))
    }

    let payload_bytes = array
        .data_buffers()
        .iter()
        .map(retained_bytes)
        .fold(0usize, usize::saturating_add);
    // Match Arrow's two-to-one cost threshold. The metadata floor avoids copying small
    // validity and view buffers just because of allocator rounding.
    let compact_payload = payload_bytes > 0
        && (force_payload || payload_bytes > array.total_buffer_bytes_used().saturating_mul(2));
    let view_bytes_limit = array.len().saturating_mul(size_of::<u128>() * 2).max(64);
    let null_bytes_limit = array.len().div_ceil(8).saturating_mul(2).max(64);
    let compact_nulls = array
        .nulls()
        .filter(|nulls| retained_bytes(nulls.buffer()) > null_bytes_limit);

    let compacted = if compact_payload {
        let gc_arr = copy_byte_views(array)?;
        #[cfg(any(test, feature = "test-hooks"))]
        {
            record_batch_copy(gc_arr.get_array_memory_size());
            super::profile::event(
                if force_payload {
                    "view_detach"
                } else {
                    "view_compact"
                },
                gc_arr.total_buffer_bytes_used(),
            );
        }
        Some(gc_arr)
    } else {
        None
    };
    let source = compacted.as_ref().unwrap_or(array);
    let compact_views = retained_bytes(source.views().inner()) > view_bytes_limit;
    if !compact_views && compact_nulls.is_none() {
        return Ok(compacted.map(|array| Arc::new(array) as ArrayRef));
    }

    // Arrow GC can reuse inline view descriptors and the validity bitmap. Detach
    // these separately when their original allocation is much larger than the slice.
    let views = if compact_views {
        ScalarBuffer::from(source.views().as_ref().to_vec())
    } else {
        source.views().clone()
    };
    let nulls = if let Some(nulls) = compact_nulls {
        Some(NullBuffer::new(BooleanBuffer::collect_bool(
            array.len(),
            |i| nulls.is_valid(i),
        )))
    } else {
        source.nulls().cloned()
    };
    Ok(Some(Arc::new(GenericByteViewArray::<T>::try_new(
        views,
        Arc::clone(source.data_buffers()),
        nulls,
    )?)))
}

/// Whether a value of `batch` can have any length.
pub(crate) fn has_long_columns(batch: &RecordBatch) -> bool {
    batch.schema_ref().fields().iter().any(|field| {
        matches!(
            field.data_type(),
            ArrowDataType::Utf8View | ArrowDataType::BinaryView | ArrowDataType::List(_)
        )
    })
}

/// About how many bytes the texts, blobs and arrays of a row have.
pub(crate) fn row_long_bytes(batch: &RecordBatch, row: usize) -> usize {
    let columns = batch.columns().iter();
    columns.map(|c| array_long_bytes(c.as_ref(), row)).sum()
}

/// About how many bytes the text, blob or array in `row` of `column` has.
pub(crate) fn array_long_bytes(column: &dyn Array, row: usize) -> usize {
    if let Some(texts) = column.as_any().downcast_ref::<StringViewArray>() {
        // The length is in the low 32 bits.
        texts.views()[row] as u32 as usize
    } else if let Some(blobs) = column.as_any().downcast_ref::<BinaryViewArray>() {
        blobs.views()[row] as u32 as usize
    } else if let Some(lists) = column.as_any().downcast_ref::<ListArray>() {
        lists.value_length(row) as usize * 16
    } else {
        0
    }
}

/// Build an Arrow `SchemaRef` from `(name, DataType, nullable)` triples.
pub fn arrow_schema_from_types(cols: &[(&str, DataType, bool)]) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|&(name, dt, nullable)| Field::new(name, dt.to_arrow_type(), nullable))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Build an Arrow `SchemaRef` from SQL output `ColumnMeta` descriptors.
pub fn arrow_schema_from_metas(cols: &[ColumnMeta]) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|c| Field::new(&c.name, c.data_type.to_arrow_type(), c.nullable))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Map an Arrow `DataType` back to `fdb`'s `DataType`.
pub fn arrow_type_to_fdb(dt: &ArrowDataType) -> Result<DataType> {
    DataType::from_arrow_type(dt).ok_or_else(|| {
        Error::Unsupported(format!("unsupported Arrow data type in fdb executor: {dt}"))
    })
}

/// Broadcast a single scalar `Value` to an Arrow `ArrayRef` of `len` elements of `target_type`.
pub fn value_to_array(val: &Value, target_type: DataType, len: usize) -> Result<ArrayRef> {
    if matches!(val, Value::Null) {
        return Ok(new_null_array(&target_type.to_arrow_type(), len));
    }
    let coerced = coerce_value(val.clone(), target_type)?;
    Ok(match coerced {
        Value::Null => new_null_array(&target_type.to_arrow_type(), len),
        Value::Bool(b) => {
            let bb = if b {
                BooleanBuffer::new_set(len)
            } else {
                BooleanBuffer::new_unset(len)
            };
            Arc::new(BooleanArray::new(bb, None))
        }
        Value::Int32(v) => Arc::new(Int32Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Int64(v) => Arc::new(Int64Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::UInt64(v) => Arc::new(UInt64Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Float32(v) => Arc::new(Float32Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Float64(v) => Arc::new(Float64Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Timestamp(v) => Arc::new(TimestampMicrosecondArray::new(
            ScalarBuffer::from(vec![v; len]),
            None,
        )),
        Value::VarChar(s) => {
            let mut builder = StringViewBuilder::with_capacity(len);
            for _ in 0..len {
                builder.append_value(&s);
            }
            Arc::new(builder.finish())
        }
        Value::VarBytes(b) => {
            let mut builder = BinaryViewBuilder::with_capacity(len);
            for _ in 0..len {
                builder.append_value(&b);
            }
            Arc::new(builder.finish())
        }
        list_val @ Value::List { .. } => {
            let vals = vec![list_val; len];
            values_to_arrow_array(&vals, target_type)?
        }
    })
}

/// Build an Arrow `ArrayRef` of `target_type` from a slice of `Value`s (supporting nested `List`).
#[doc(hidden)]
pub fn values_to_arrow_array(values: &[Value], target_type: DataType) -> Result<ArrayRef> {
    let n = values.len();
    match target_type {
        DataType::Bool => {
            let mut out = Vec::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => out.push(None),
                    Value::Bool(b) => out.push(Some(*b)),
                    other => match coerce_value(other.clone(), DataType::Bool)? {
                        Value::Bool(b) => out.push(Some(b)),
                        Value::Null => out.push(None),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(BooleanArray::from(out)))
        }
        DataType::Int32 => {
            let mut out = Vec::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => out.push(None),
                    Value::Int32(x) => out.push(Some(*x)),
                    other => match coerce_value(other.clone(), DataType::Int32)? {
                        Value::Int32(x) => out.push(Some(x)),
                        Value::Null => out.push(None),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(Int32Array::from(out)))
        }
        DataType::Int64 => {
            let mut out = Vec::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => out.push(None),
                    Value::Int64(x) => out.push(Some(*x)),
                    other => match coerce_value(other.clone(), DataType::Int64)? {
                        Value::Int64(x) => out.push(Some(x)),
                        Value::Null => out.push(None),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(Int64Array::from(out)))
        }
        DataType::UInt64 => {
            let mut out = Vec::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => out.push(None),
                    Value::UInt64(x) => out.push(Some(*x)),
                    other => match coerce_value(other.clone(), DataType::UInt64)? {
                        Value::UInt64(x) => out.push(Some(x)),
                        Value::Null => out.push(None),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(UInt64Array::from(out)))
        }
        DataType::Float32 => {
            let mut out = Vec::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => out.push(None),
                    Value::Float32(x) => out.push(Some(*x)),
                    other => match coerce_value(other.clone(), DataType::Float32)? {
                        Value::Float32(x) => out.push(Some(x)),
                        Value::Null => out.push(None),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(Float32Array::from(out)))
        }
        DataType::Float64 => {
            let mut out = Vec::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => out.push(None),
                    Value::Float64(x) => out.push(Some(*x)),
                    other => match coerce_value(other.clone(), DataType::Float64)? {
                        Value::Float64(x) => out.push(Some(x)),
                        Value::Null => out.push(None),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(Float64Array::from(out)))
        }
        DataType::Timestamp => {
            let mut out = Vec::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => out.push(None),
                    Value::Timestamp(x) => out.push(Some(*x)),
                    other => match coerce_value(other.clone(), DataType::Timestamp)? {
                        Value::Timestamp(x) => out.push(Some(x)),
                        Value::Null => out.push(None),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(TimestampMicrosecondArray::from(out)))
        }
        DataType::VarChar => {
            let mut builder = StringViewBuilder::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => builder.append_null(),
                    Value::VarChar(s) => builder.append_value(s),
                    other => match coerce_value(other.clone(), DataType::VarChar)? {
                        Value::VarChar(s) => builder.append_value(&s),
                        Value::Null => builder.append_null(),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::VarBytes => {
            let mut builder = BinaryViewBuilder::with_capacity(n);
            for v in values {
                match v {
                    Value::Null => builder.append_null(),
                    Value::VarBytes(b) => builder.append_value(b),
                    other => match coerce_value(other.clone(), DataType::VarBytes)? {
                        Value::VarBytes(b) => builder.append_value(&b),
                        Value::Null => builder.append_null(),
                        _ => unreachable!(),
                    },
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::List { .. } => {
            let elem_dt = target_type.element_type().unwrap();
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0i32);
            let mut valid = Vec::with_capacity(n);
            let mut has_nulls = false;
            let mut flat_elems = Vec::new();
            let mut total_elems: i32 = 0;
            for v in values {
                match v {
                    Value::Null => {
                        has_nulls = true;
                        valid.push(false);
                        offsets.push(total_elems);
                    }
                    Value::List { values: items, .. }
                        if crate::sql::types::value_data_type(v) == Some(target_type) =>
                    {
                        valid.push(true);
                        let add = i32::try_from(items.len()).map_err(|_| {
                            Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                        })?;
                        total_elems = total_elems.checked_add(add).ok_or_else(|| {
                            Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                        })?;
                        flat_elems.extend(items.iter().cloned());
                        offsets.push(total_elems);
                    }
                    other => match coerce_value(other.clone(), target_type)? {
                        Value::Null => {
                            has_nulls = true;
                            valid.push(false);
                            offsets.push(total_elems);
                        }
                        Value::List { values: items, .. } => {
                            valid.push(true);
                            let add = i32::try_from(items.len()).map_err(|_| {
                                Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                            })?;
                            total_elems = total_elems.checked_add(add).ok_or_else(|| {
                                Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                            })?;
                            flat_elems.extend(items);
                            offsets.push(total_elems);
                        }
                        _ => unreachable!(),
                    },
                }
            }
            let child_arr = values_to_arrow_array(&flat_elems, elem_dt)?;
            let field = Arc::new(Field::new("item", elem_dt.to_arrow_type(), true));
            let nulls = has_nulls.then(|| NullBuffer::from(valid));
            let offset_buf = OffsetBuffer::new(ScalarBuffer::from(offsets));
            Ok(Arc::new(ListArray::try_new(
                field, offset_buf, child_arr, nulls,
            )?))
        }
    }
}

/// Convert row-oriented `Vec<Vec<Value>>` into a columnar Arrow `RecordBatch` matching `schema`.
///
/// Used at row boundaries (`ValuesSource`, `IndexScanSource`, and tests).
pub fn rows_to_record_batch(schema: &SchemaRef, rows: &[Vec<Value>]) -> Result<RecordBatch> {
    let n_rows = rows.len();
    let n_cols = schema.fields().len();
    for (r_idx, row) in rows.iter().enumerate() {
        if row.len() != n_cols {
            return Err(Error::InvalidSchema(format!(
                "row {r_idx} has {} values, expected {n_cols}",
                row.len()
            )));
        }
    }

    if n_cols == 0 {
        return zero_col_record_batch(Arc::clone(schema), n_rows);
    }
    if n_rows == 0 {
        for field in schema.fields() {
            arrow_type_to_fdb(field.data_type())?;
        }
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(n_cols);
    for (col_idx, field) in schema.fields().iter().enumerate() {
        super::stop::check()?;
        let target_type = arrow_type_to_fdb(field.data_type())?;
        let arr: ArrayRef = match target_type {
            DataType::Bool => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Bool(b) => vals.push(Some(*b)),
                        other => match coerce_value(other.clone(), DataType::Bool)? {
                            Value::Bool(b) => vals.push(Some(b)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(BooleanArray::from(vals))
            }
            DataType::Int32 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Int32(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Int32)? {
                            Value::Int32(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Int32Array::from(vals))
            }
            DataType::Int64 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Int64(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Int64)? {
                            Value::Int64(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Int64Array::from(vals))
            }
            DataType::UInt64 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::UInt64(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::UInt64)? {
                            Value::UInt64(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(UInt64Array::from(vals))
            }
            DataType::Float32 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Float32(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Float32)? {
                            Value::Float32(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Float32Array::from(vals))
            }
            DataType::Float64 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Float64(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Float64)? {
                            Value::Float64(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Float64Array::from(vals))
            }
            DataType::Timestamp => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Timestamp(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Timestamp)? {
                            Value::Timestamp(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(TimestampMicrosecondArray::from(vals))
            }
            DataType::VarChar => {
                let mut builder = StringViewBuilder::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => builder.append_null(),
                        Value::VarChar(s) => builder.append_value(s),
                        other => match coerce_value(other.clone(), DataType::VarChar)? {
                            Value::VarChar(s) => builder.append_value(&s),
                            Value::Null => builder.append_null(),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::VarBytes => {
                let mut builder = BinaryViewBuilder::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => builder.append_null(),
                        Value::VarBytes(b) => builder.append_value(b),
                        other => match coerce_value(other.clone(), DataType::VarBytes)? {
                            Value::VarBytes(b) => builder.append_value(&b),
                            Value::Null => builder.append_null(),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::List { .. } => {
                let col_vals: Vec<Value> = rows.iter().map(|r| r[col_idx].clone()).collect();
                values_to_arrow_array(&col_vals, target_type)?
            }
        };
        columns.push(arr);
    }

    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// Extract a single `Value` at `row` from any supported `fdb` Arrow array.
pub fn extract_value_at(array: &dyn Array, row: usize) -> Result<Value> {
    if row >= array.len() {
        return Err(Error::SqlExec(format!(
            "row index {row} out of bounds for array of length {}",
            array.len()
        )));
    }
    if array.is_null(row) || array.data_type() == &ArrowDataType::Null {
        return Ok(Value::Null);
    }
    Ok(ColumnReader::from_array(array)?.get(row))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schema() -> SchemaRef {
        arrow_schema_from_types(&[
            ("b", DataType::Bool, true),
            ("i32", DataType::Int32, true),
            ("i64", DataType::Int64, true),
            ("u64", DataType::UInt64, true),
            ("f32", DataType::Float32, true),
            ("f64", DataType::Float64, true),
            ("ts", DataType::Timestamp, true),
            ("s", DataType::VarChar, true),
            ("bin", DataType::VarBytes, true),
        ])
    }

    #[test]
    fn rows_roundtrip_all_types_and_nulls_and_long_views() {
        let schema = sample_schema();
        let long_str = "a".repeat(2048);
        let long_bytes = vec![0xABu8; 1500];
        let input_rows = vec![
            vec![
                Value::Bool(true),
                Value::Int32(i32::MIN),
                Value::Int64(i64::MAX),
                Value::UInt64(u64::MAX),
                Value::Float32(-0.0),
                Value::Float64(f64::NAN),
                Value::Timestamp(1_700_000_000_123_456),
                Value::VarChar(long_str.clone()),
                Value::VarBytes(long_bytes.clone()),
            ],
            vec![Value::Null; 9],
            vec![
                Value::Bool(false),
                Value::Int32(42),
                Value::Int64(-99),
                Value::UInt64(0),
                Value::Float32(0.0),
                Value::Float64(-0.0),
                Value::Timestamp(-1_000_000),
                Value::VarChar("short".into()),
                Value::VarBytes(b"hi".to_vec()),
            ],
        ];
        let rb = rows_to_record_batch(&schema, &input_rows).unwrap();
        let eb = ExecBatch::new(rb);
        let mut out_rows = Vec::new();
        eb.append_rows(&mut out_rows).unwrap();
        assert_eq!(out_rows.len(), 3);
        assert_eq!(out_rows[1], input_rows[1]);
        assert_eq!(out_rows[2], input_rows[2]);
        // Bit-exact float check for -0.0 and NaN
        match (&out_rows[0][4], &out_rows[0][5]) {
            (Value::Float32(f32v), Value::Float64(f64v)) => {
                assert_eq!(f32v.to_bits(), (-0.0f32).to_bits());
                assert!(f64v.is_nan());
            }
            other => panic!("unexpected float values: {other:?}"),
        }
        assert_eq!(out_rows[0][7], Value::VarChar(long_str));
        assert_eq!(out_rows[0][8], Value::VarBytes(long_bytes));

        for (row, values) in out_rows.iter().enumerate() {
            for (col, expected) in values.iter().enumerate() {
                let actual = extract_value_at(eb.batch.column(col).as_ref(), row).unwrap();
                match (actual, expected) {
                    (Value::Float32(actual), Value::Float32(expected)) => {
                        assert_eq!(actual.to_bits(), expected.to_bits());
                    }
                    (Value::Float64(actual), Value::Float64(expected)) => {
                        assert_eq!(actual.to_bits(), expected.to_bits());
                    }
                    (actual, expected) => assert_eq!(&actual, expected),
                }
            }
        }
    }

    #[test]
    fn row_conversion_checks_schema_and_width_for_empty_shapes() {
        let schema = sample_schema();
        let unsupported = Arc::new(Schema::new(vec![Field::new(
            "date",
            ArrowDataType::Date32,
            true,
        )]));
        let no_fields = Arc::new(Schema::empty());
        assert!(matches!(
            rows_to_record_batch(&unsupported, &[]),
            Err(Error::Unsupported(_))
        ));
        assert!(matches!(
            rows_to_record_batch(&unsupported, &[vec![Value::Null]]),
            Err(Error::Unsupported(_))
        ));
        assert!(matches!(
            rows_to_record_batch(&schema, &[vec![Value::Null]]),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            rows_to_record_batch(&no_fields, &[vec![Value::Int64(1)]]),
            Err(Error::InvalidSchema(_))
        ));
        assert_eq!(rows_to_record_batch(&schema, &[]).unwrap().schema(), schema);
        assert_eq!(
            rows_to_record_batch(&no_fields, &[vec![], vec![]])
                .unwrap()
                .num_rows(),
            2
        );
    }

    #[test]
    fn scalar_extraction_handles_nulls_and_rejects_invalid_access() {
        let null = new_null_array(&ArrowDataType::Null, 1);
        assert_eq!(extract_value_at(null.as_ref(), 0).unwrap(), Value::Null);
        assert!(matches!(
            extract_value_at(null.as_ref(), 1),
            Err(Error::SqlExec(_))
        ));
        let unsupported = arrow_array::Date32Array::from(vec![Some(1), None]);
        assert!(matches!(
            extract_value_at(&unsupported, 0),
            Err(Error::Unsupported(_))
        ));
        assert_eq!(extract_value_at(&unsupported, 1).unwrap(), Value::Null);
    }

    #[test]
    fn schema_metadata_and_weighted_batch_accessors() {
        let schema = arrow_schema_from_metas(&[
            ColumnMeta::new("id", DataType::Int64, false),
            ColumnMeta::new("text", DataType::VarChar, true),
        ]);
        assert_eq!(
            schema,
            arrow_schema_from_types(&[
                ("id", DataType::Int64, false),
                ("text", DataType::VarChar, true),
            ])
        );
        let batch = ExecBatch::empty(schema.clone()).negate().unwrap();
        assert_eq!(batch.num_columns(), 2);
        assert!(batch.weights_slice().unwrap().is_empty());
        assert_eq!(batch.into_record_batch().schema(), schema);
        assert!(matches!(
            ExecBatch::new_zero_column(2, Some(Int64Array::from(vec![1]))),
            Err(Error::InvalidSchema(_))
        ));
    }

    #[test]
    fn weighted_filter_take_slice_negate_drop_zero_and_concat() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let rb = rows_to_record_batch(
            &schema,
            &[
                vec![Value::Int64(10)],
                vec![Value::Int64(20)],
                vec![Value::Int64(30)],
                vec![Value::Int64(40)],
            ],
        )
        .unwrap();

        // Invariant validation
        assert!(ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![1, 2])).is_err());
        assert!(
            ExecBatch::with_weights(
                rb.clone(),
                Int64Array::from(vec![Some(1), None, Some(1), Some(1)])
            )
            .is_err()
        );

        let eb = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![2, 0, -3, 5])).unwrap();
        let nonzero = eb.drop_zero_weights().unwrap();
        assert_eq!(nonzero.num_rows(), 3);
        assert_eq!(nonzero.weights_slice(), Some(&[2, -3, 5][..]));

        // Filter with nullable mask (NULL treated as false)
        let mask = BooleanArray::from(vec![Some(true), None, Some(true)]);
        let filtered = nonzero.filter(&mask).unwrap();
        assert_eq!(filtered.num_rows(), 2);
        assert_eq!(filtered.weights_slice(), Some(&[2, 5][..]));
        let mut rows = Vec::new();
        filtered.append_rows(&mut rows).unwrap();
        assert_eq!(rows, vec![vec![Value::Int64(10)], vec![Value::Int64(40)]]);

        // Take
        let taken = filtered.take(&UInt32Array::from(vec![1, 0, 1])).unwrap();
        assert_eq!(taken.weights_slice(), Some(&[5, 2, 5][..]));
        assert!(
            filtered
                .take(&UInt32Array::from(vec![Some(0), None]))
                .is_err()
        );

        // Slice & Negate
        let sliced = taken.slice(1, 2);
        assert_eq!(sliced.weights_slice(), Some(&[2, 5][..]));
        let neg = sliced.negate().unwrap();
        assert_eq!(neg.weights_slice(), Some(&[-2, -5][..]));

        // Negate unweighted -> all -1
        let unwt = ExecBatch::new(rb.slice(0, 2));
        let unwt_neg = unwt.negate().unwrap();
        assert_eq!(unwt_neg.weights_slice(), Some(&[-1, -1][..]));

        // Negate i64::MIN -> overflow error
        let min_w =
            ExecBatch::with_weights(rb.slice(0, 1), Int64Array::from(vec![i64::MIN])).unwrap();
        assert!(min_w.negate().is_err());

        // Concat mixed unweighted (+1) and weighted
        let merged = ExecBatch::concat(&schema, &[unwt, neg]).unwrap();
        assert_eq!(merged.num_rows(), 4);
        assert_eq!(merged.weights_slice(), Some(&[1, 1, -2, -5][..]));
    }

    #[test]
    fn zero_column_batches_preserve_row_counts_everywhere() {
        let eb = ExecBatch::new_zero_column(5, None).unwrap();
        assert_eq!(eb.num_columns(), 0);
        assert_eq!(eb.num_rows(), 5);

        let mask = BooleanArray::from(vec![Some(true), Some(false), None, Some(true), Some(true)]);
        let filtered = eb.filter(&mask).unwrap();
        assert_eq!(filtered.num_columns(), 0);
        assert_eq!(filtered.num_rows(), 3);

        let taken = filtered.take(&UInt32Array::from(vec![0, 2])).unwrap();
        assert_eq!(taken.num_columns(), 0);
        assert_eq!(taken.num_rows(), 2);

        let sliced = taken.slice(1, 1);
        assert_eq!(sliced.num_rows(), 1);

        let neg = sliced.negate().unwrap();
        assert_eq!(neg.weights_slice(), Some(&[-1][..]));

        let merged = ExecBatch::concat(&eb.schema(), &[filtered, neg]).unwrap();
        assert_eq!(merged.num_columns(), 0);
        assert_eq!(merged.num_rows(), 4);
        assert_eq!(merged.weights_slice(), Some(&[1, 1, 1, -1][..]));
    }

    #[test]
    fn take_checks_bounds_with_or_without_columns_or_weights() {
        let one_column = ExecBatch::new(
            rows_to_record_batch(
                &arrow_schema_from_types(&[("v", DataType::Int64, true)]),
                &[vec![Value::Int64(8)]],
            )
            .unwrap(),
        );
        let no_columns = ExecBatch::new_zero_column(1, None).unwrap();
        let nullable_indices = UInt32Array::from(vec![Some(0), None]);
        let out_of_bounds = UInt32Array::from(vec![1]);
        for batch in [one_column, no_columns] {
            let taken = batch.take(&nullable_indices).unwrap();
            assert_eq!(taken.num_columns(), batch.num_columns());
            assert_eq!(taken.num_rows(), 2);
            assert!(taken.weights.is_none());
            assert!(batch.take(&out_of_bounds).is_err());
            let weighted = batch.negate().unwrap();
            assert!(weighted.take(&out_of_bounds).is_err());
            assert!(weighted.take(&nullable_indices).is_err());
            let taken = weighted.take(&UInt32Array::from(vec![0, 0])).unwrap();
            assert_eq!(taken.weights_slice(), Some(&[-1, -1][..]));
        }
    }

    #[test]
    #[should_panic(expected = "ExecBatch slice range is out of bounds")]
    fn slice_rejects_ranges_that_overflow_usize() {
        ExecBatch::new_zero_column(1, None)
            .unwrap()
            .slice(1, usize::MAX);
    }

    #[test]
    fn concat_requires_matching_schema_and_valid_weights_before_shortcuts() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let metadata_schema = Arc::new(
            schema
                .as_ref()
                .clone()
                .with_metadata([("unit".to_string(), "count".to_string())]),
        );
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(8)]]).unwrap());
        let empty_schema = Arc::new(Schema::empty());
        for inputs in [vec![batch.clone()], vec![batch.clone(), batch.clone()]] {
            assert!(matches!(
                ExecBatch::concat(&empty_schema, &inputs),
                Err(Error::InvalidSchema(_))
            ));
            assert!(matches!(
                ExecBatch::concat(&metadata_schema, &inputs),
                Err(Error::InvalidSchema(_))
            ));
        }
        let malformed = ExecBatch::from_parts(
            batch.batch.clone(),
            Some(Int64Array::from(vec![None])),
            BatchOwnership::Uncharged,
        );
        assert!(matches!(
            ExecBatch::concat(&schema, &[malformed]),
            Err(Error::InvalidSchema(_))
        ));
        let empty = ExecBatch::concat(&metadata_schema, &[]).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.schema(), metadata_schema);
    }

    #[test]
    fn coalescer_rejects_invalid_input_without_changing_buffered_rows() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let other_schema = arrow_schema_from_types(&[("other", DataType::Int64, false)]);
        let other =
            ExecBatch::new(rows_to_record_batch(&other_schema, &[vec![Value::Int64(7)]]).unwrap());
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(8)]]).unwrap());
        for accepted in [batch.clone(), batch.negate().unwrap()] {
            let mut c = ExecBatchCoalescer::new(Arc::clone(&schema), 2);
            let weights = accepted.weights.clone();
            c.push(accepted).unwrap();
            assert!(matches!(
                c.push(other.clone()),
                Err(Error::InvalidSchema(_))
            ));
            assert!(matches!(
                c.push(ExecBatch::empty(Arc::clone(&other_schema))),
                Err(Error::InvalidSchema(_))
            ));
            let malformed = ExecBatch::from_parts(
                batch.batch.clone(),
                Some(Int64Array::from(vec![1, 1])),
                BatchOwnership::Uncharged,
            );
            assert!(matches!(c.push(malformed), Err(Error::InvalidSchema(_))));
            assert!(c.next_completed().is_none());
            let out = c.finish_and_drain().unwrap();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].batch, batch.batch);
            assert_eq!(out[0].weights, weights);
        }
    }

    #[test]
    fn coalescer_stays_failed_and_preserves_pending_rows_on_assembly_error() {
        let accepted = ExecBatch::new_zero_column(1, None).unwrap();
        let mut c = ExecBatchCoalescer::new(accepted.schema(), 2);
        c.push(accepted.clone()).unwrap();

        // Force a failure in the private chunk assembly step after valid input.
        c.schema =
            Arc::new(Schema::empty().with_metadata([("unit".to_string(), "count".to_string())]));
        assert!(matches!(c.finish(), Err(Error::InvalidSchema(_))));
        assert_eq!(c.pending_rows, 1);
        assert_eq!(c.pending[0].batch, accepted.batch);
        assert!(c.next_completed().is_none());
        assert!(c.finish_and_drain().is_err());
        assert!(c.push(accepted).is_err());
    }

    #[test]
    fn coalescer_finish_closes_input_and_can_only_drain_once() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(8)]]).unwrap());
        for batch in [
            batch.clone(),
            batch.negate().unwrap(),
            ExecBatch::new_zero_column(1, None).unwrap(),
        ] {
            let mut c = ExecBatchCoalescer::new(batch.schema(), 2);
            c.push(batch.clone()).unwrap();
            c.finish().unwrap();
            c.finish().unwrap();
            assert!(c.push(batch.clone()).is_err());
            assert!(c.push(ExecBatch::empty(batch.schema())).is_err());
            let out = c.finish_and_drain().unwrap();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].batch, batch.batch);
            assert_eq!(out[0].weights, batch.weights);
            assert!(c.finish_and_drain().unwrap().is_empty());
        }
    }

    #[test]
    fn coalescer_clamps_zero_target_and_emits_full_general_chunks_immediately() {
        let batch = ExecBatch::new_zero_column(1, Some(Int64Array::from(vec![-2]))).unwrap();
        let mut c = ExecBatchCoalescer::new(batch.schema(), 0);
        assert_eq!(c.target_batch_size(), 1);
        c.push(batch).unwrap();
        let completed = c.next_completed().unwrap();
        assert_eq!(completed.num_rows(), 1);
        assert_eq!(completed.weights_slice(), Some(&[-2][..]));
        assert!(c.finish_and_drain().unwrap().is_empty());
    }

    #[test]
    fn coalescer_handles_unweighted_weighted_and_zero_column_streams() {
        // Unweighted multi-column
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let mut c = ExecBatchCoalescer::new(Arc::clone(&schema), 4);
        for chunk in [
            vec![vec![Value::Int64(1)], vec![Value::Int64(2)]],
            vec![
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
                vec![Value::Int64(5)],
            ],
            vec![vec![Value::Int64(6)]],
        ] {
            c.push(ExecBatch::new(
                rows_to_record_batch(&schema, &chunk).unwrap(),
            ))
            .unwrap();
        }
        let mut out = Vec::new();
        while let Some(b) = c.next_completed() {
            out.push(b);
        }
        out.extend(c.finish_and_drain().unwrap());
        let sizes: Vec<usize> = out.iter().map(ExecBatch::num_rows).collect();
        assert_eq!(sizes, vec![4, 2]);
        let mut vals = Vec::new();
        for b in &out {
            assert!(b.weights.is_none());
            b.append_rows(&mut vals).unwrap();
        }
        assert_eq!(
            vals,
            (1..=6).map(|v| vec![Value::Int64(v)]).collect::<Vec<_>>()
        );

        // Mixed unweighted -> weighted switch preserves exact weights and chunk sizes
        let mut wc = ExecBatchCoalescer::new(Arc::clone(&schema), 3);
        wc.push(ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![Value::Int64(10)], vec![Value::Int64(20)]])
                .unwrap(),
        ))
        .unwrap();
        wc.push(
            ExecBatch::with_weights(
                rows_to_record_batch(
                    &schema,
                    &[
                        vec![Value::Int64(30)],
                        vec![Value::Int64(40)],
                        vec![Value::Int64(50)],
                    ],
                )
                .unwrap(),
                Int64Array::from(vec![-1, 2, -3]),
            )
            .unwrap(),
        )
        .unwrap();
        let mut wout = Vec::new();
        while let Some(b) = wc.next_completed() {
            wout.push(b);
        }
        wout.extend(wc.finish_and_drain().unwrap());
        assert_eq!(wout.len(), 2);
        assert_eq!(wout[0].weights_slice(), Some(&[1, 1, -1][..]));
        assert_eq!(wout[1].weights_slice(), Some(&[2, -3][..]));

        // Zero-column coalescer
        let mut zc = ExecBatchCoalescer::new(Arc::new(Schema::empty()), 3);
        zc.push(ExecBatch::new_zero_column(2, None).unwrap())
            .unwrap();
        zc.push(ExecBatch::new_zero_column(5, None).unwrap())
            .unwrap();
        let mut zout = Vec::new();
        while let Some(b) = zc.next_completed() {
            zout.push(b.num_rows());
        }
        for b in zc.finish_and_drain().unwrap() {
            zout.push(b.num_rows());
        }
        assert_eq!(zout, vec![3, 3, 1]);
    }

    /// All bytes that `array` refers to, also those that are not part of a value.
    fn buffer_bytes(array: &ArrayRef) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut parts = vec![array.to_data()];
        while let Some(part) = parts.pop() {
            for buffer in part.buffers() {
                bytes.extend_from_slice(buffer);
            }
            parts.extend_from_slice(part.child_data());
        }
        bytes
    }

    #[test]
    fn a_detached_batch_has_no_bytes_of_other_rows_or_behind_nulls() {
        const NUMBER: i64 = 0x5EC2_E75E_C2E7;
        let secret = "secret of another row";
        let has = |array: &ArrayRef, bytes: &[u8]| {
            let all = buffer_bytes(array);
            all.windows(bytes.len()).any(|window| window == bytes)
        };
        let texts: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("the text of a row"),
            Some(secret),
            None,
            Some("short"),
        ]));
        // `NULL` in the third row, but the number is still there.
        let nulls = NullBuffer::from(vec![true, true, false, true]);
        let numbers = ScalarBuffer::from(vec![1, NUMBER, NUMBER, 4]);
        let numbers: ArrayRef = Arc::new(Int64Array::new(numbers, Some(nulls.clone())));
        let lists = |values: &ArrayRef| -> ArrayRef {
            let field = Arc::new(Field::new("item", values.data_type().clone(), true));
            let offsets = OffsetBuffer::new(vec![0, 1, 3, 4, 4].into());
            let nulls = Some(nulls.clone());
            Arc::new(ListArray::new(field, offsets, Arc::clone(values), nulls))
        };
        let nested = lists(&lists(&texts).slice(0, 4));
        let flags = vec![Some(true), None, None, Some(false)];
        let columns = [
            ("texts", Arc::clone(&texts)),
            ("numbers", Arc::clone(&numbers)),
            ("lists of texts", lists(&texts)),
            ("lists of numbers", lists(&numbers)),
            ("nested lists", nested),
            ("flags", Arc::new(BooleanArray::from(flags)) as ArrayRef),
        ];
        let schema = columns
            .iter()
            .map(|(name, column)| Field::new(*name, column.data_type().clone(), true));
        let schema = Arc::new(Schema::new(schema.collect::<Vec<_>>()));
        let arrays = columns.iter().map(|(_, column)| Arc::clone(column));
        let batch = RecordBatch::try_new(schema, arrays.collect()).unwrap();
        let weights = Int64Array::from(vec![1, NUMBER, 2, 3]);
        let all = ExecBatch::with_weights(batch, weights).unwrap();

        // The first row and the last two, without and with a copy by `take`.
        let first = all.slice(0, 1);
        let last = all.slice(2, 2);
        let mask = BooleanArray::from(vec![true, false, true, true]);
        for rows in [first, last, all.filter(&mask).unwrap()] {
            let detached = rows.detached().unwrap();
            let values = |batch: &ExecBatch| {
                let mut values = Vec::new();
                batch.append_rows(&mut values).unwrap();
                values
            };
            assert_eq!(values(&detached), values(&rows));
            assert_eq!(detached.weights_slice(), rows.weights_slice());
            assert_eq!(detached.schema(), rows.schema());
            for column in detached.batch.columns() {
                assert!(!has(column, secret.as_bytes()), "{:?}", column.data_type());
                assert!(!has(column, &NUMBER.to_le_bytes()), "{column:?}");
            }
        }
        // Otherwise the test would show nothing.
        let shared = all.slice(0, 1);
        assert!(has(shared.batch.column(0), secret.as_bytes()));
        assert!(has(shared.batch.column(2), secret.as_bytes()));
        assert!(has(all.slice(2, 2).batch.column(1), &NUMBER.to_le_bytes()));

        let none = ExecBatch::new_zero_column(3, None).unwrap();
        assert_eq!(none.detached().unwrap().num_rows(), 3);
        assert_eq!(all.slice(0, 0).detached().unwrap().num_rows(), 0);
    }

    fn view_batch(tag: u8) -> ExecBatch {
        let schema = arrow_schema_from_types(&[
            ("text", DataType::VarChar, true),
            ("bytes", DataType::VarBytes, true),
        ]);
        let mut text = StringViewBuilder::with_capacity(1025).with_fixed_block_size(196_608);
        let mut bytes = BinaryViewBuilder::with_capacity(1025).with_fixed_block_size(196_608);
        text.append_value("inline");
        bytes.append_value([tag]);
        text.append_null();
        bytes.append_null();
        for i in 2u32..1025 {
            text.append_value(format!("{tag}-{i:04}-{}", "x".repeat(150)));
            let mut value = [tag; 160];
            value[..4].copy_from_slice(&i.to_le_bytes());
            bytes.append_value(value);
        }
        ExecBatch::new(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(text.finish()), Arc::new(bytes.finish())],
            )
            .unwrap(),
        )
    }

    fn view_columns(batch: &ExecBatch) -> (&StringViewArray, &BinaryViewArray) {
        let text = batch.batch.column(0).as_any().downcast_ref().unwrap();
        let bytes = batch.batch.column(1).as_any().downcast_ref().unwrap();
        (text, bytes)
    }

    fn retained_view_payloads(batch: &ExecBatch) -> [usize; 2] {
        let (text, bytes) = view_columns(batch);
        [text.data_buffers(), bytes.data_buffers()]
            .map(|buffers| buffers.iter().map(|buffer| buffer.capacity()).sum())
    }

    #[test]
    fn compact_views_reduces_pinned_buffer_size() {
        let batch = view_batch(b'a');
        let mask = BooleanArray::new(
            BooleanBuffer::collect_bool(batch.num_rows(), |i| i < 3),
            None,
        );
        let filtered = batch.filter(&mask).unwrap();
        let compacted = filtered.compact_views().unwrap();
        assert_eq!(compacted.batch, filtered.batch);
        assert!(
            retained_view_payloads(&filtered)
                .iter()
                .all(|&n| n > 65_536)
        );
        assert!(retained_view_payloads(&compacted).iter().all(|&n| n < 1024));

        let inline = batch.slice(0, 2);
        let compacted = inline.clone().compact_sparse_views().unwrap();
        assert_eq!(compacted.batch, inline.batch);
        assert_eq!(retained_view_payloads(&compacted), [0, 0]);
        let (text, bytes) = view_columns(&compacted);
        assert!(text.views().inner().capacity() <= 64);
        assert!(bytes.views().inner().capacity() <= 64);
        assert!(text.nulls().unwrap().buffer().capacity() <= 64);
        assert!(bytes.nulls().unwrap().buffer().capacity() <= 64);

        let dense = batch.clone().compact_sparse_views().unwrap();
        for (old, new) in batch.batch.columns().iter().zip(dense.batch.columns()) {
            assert!(Arc::ptr_eq(old, new));
        }
    }

    #[test]
    fn concat_compacts_independent_sparse_view_allocations() {
        let left = view_batch(b'a').slice(50, 1);
        let right = view_batch(b'b').slice(51, 1);
        let (left_text, left_bytes) = view_columns(&left);
        let (right_text, right_bytes) = view_columns(&right);
        assert_ne!(
            left_text.data_buffers()[0].as_ptr(),
            right_text.data_buffers()[0].as_ptr()
        );
        assert_ne!(
            left_bytes.data_buffers()[0].as_ptr(),
            right_bytes.data_buffers()[0].as_ptr()
        );
        let schema = left.schema();
        for inputs in [&[left.clone()][..], &[left, right][..]] {
            let mut expected = Vec::new();
            for input in inputs {
                input.append_rows(&mut expected).unwrap();
            }
            let output = ExecBatch::concat(&schema, inputs).unwrap();
            let mut actual = Vec::new();
            output.append_rows(&mut actual).unwrap();
            assert_eq!(actual, expected);
            assert!(retained_view_payloads(&output).iter().all(|&n| n < 1024));
        }
    }

    #[test]
    fn coalescer_bounds_view_retention_for_full_and_partial_chunks() {
        for weighted in [false, true] {
            let batch = view_batch(b'a');
            let batch = if weighted {
                batch.negate().unwrap()
            } else {
                batch
            };
            let mut coalescer = ExecBatchCoalescer::new(batch.schema(), 128);
            coalescer.push(batch.clone()).unwrap();

            for offset in (0..1024).step_by(128) {
                let full = coalescer.next_completed().unwrap();
                let input = batch.slice(offset, 128);
                assert_eq!(full.batch, input.batch);
                assert_eq!(full.weights, input.weights);
                assert!(retained_view_payloads(&full).iter().all(|&n| n < 46_000));
            }
            assert!(coalescer.next_completed().is_none());
            if weighted {
                let tail = coalescer.pending.front().unwrap();
                assert!(retained_view_payloads(tail).iter().all(|&n| n < 1024));
            }

            let partial = coalescer.finish_and_drain().unwrap().pop().unwrap();
            let input = batch.slice(1024, 1);
            assert_eq!(partial.batch, input.batch);
            assert_eq!(partial.weights, input.weights);
            assert!(retained_view_payloads(&partial).iter().all(|&n| n < 1024));
        }
    }

    #[test]
    fn value_to_array_broadcasts_scalars_and_nulls() {
        let a = value_to_array(&Value::Int64(7), DataType::Int64, 4).unwrap();
        let ints = a.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ints.values().as_ref(), &[7, 7, 7, 7]);

        let n = value_to_array(&Value::Null, DataType::VarChar, 3).unwrap();
        assert_eq!(n.len(), 3);
        assert_eq!(n.null_count(), 3);
        assert_eq!(n.data_type(), &ArrowDataType::Utf8View);
    }

    /// Probe 1(a): aliased buffers count once in an independent live-allocation report, and the
    /// `MemoryManager` charge of a sole-owner batch covers exactly those live allocations.
    #[test]
    fn live_allocation_report_deduplicates_aliased_buffers() {
        use crate::exec::spill::memory::inspect_live_allocations;
        let batch = view_batch(b'a');
        let alone = inspect_live_allocations(&[&batch], &[]);
        assert!(alone.distinct_allocations > 0);

        // Slices and clones alias the same backing allocations.
        let slice = batch.slice(10, 100);
        let clone = batch.clone();
        let aliased = inspect_live_allocations(&[&batch, &slice, &clone], &[]);
        assert_eq!(aliased.distinct_allocations, alone.distinct_allocations);
        assert_eq!(aliased.total_backing_bytes, alone.total_backing_bytes);
        assert!(aliased.total_logical_bytes > alone.total_logical_bytes);

        // A detached copy owns new allocations.
        let detached = batch.detach_rows(10, 100).unwrap();
        let both = inspect_live_allocations(&[&batch, &detached], &[]);
        assert!(both.distinct_allocations > alone.distinct_allocations);
        assert!(both.total_backing_bytes > alone.total_backing_bytes);

        // The charge on a retained batch covers its independently measured footprint, plus at
        // most per-array bookkeeping (never an under-charge).
        let charge = exec_batch_memory_bytes(&batch);
        assert!(charge >= alone.total_backing_bytes);
        assert!(charge - alone.total_backing_bytes <= 64 * batch.num_columns().max(1) * 2);
    }

    #[test]
    fn aliased_backing_scratch_and_unused_credit_reconcile_after_a_loan() {
        use crate::exec::spill::memory::{
            MemoryManager, QueryMemoryAccount, ReservationKind, inspect_live_allocations,
        };
        use crate::exec::spill::workspace::SpillWorkspace;
        let batch = view_batch(b'r');
        let backing = inspect_live_allocations(&[&batch], &[]).total_backing_bytes;
        let charge = exec_batch_memory_bytes(&batch);
        let overhead = charge.checked_sub(backing).unwrap();
        let limit = charge + 1234 + 97;
        let mgr = Arc::new(MemoryManager::new(limit, 1.0));
        let producer = Arc::new(QueryMemoryAccount::new());
        let consumer = Arc::new(QueryMemoryAccount::new());
        let template = mgr.reserve("operator", Some(Arc::clone(&producer)));
        let mut ws = SpillWorkspace::new(&template, "protected");
        assert!(ws.ensure(limit).unwrap());
        let last = ws.drain(|| {
            let mut input = template.sibling("input");
            input.try_grow(charge).unwrap();
            let mut reader = mgr.reserve_with_kind(
                "reader",
                ReservationKind::Spine,
                Some(Arc::clone(&consumer)),
            );
            reader.absorb(&mut input);
            let batch = batch.attach_reservation(reader);
            let slice = batch.slice(1, 900);
            let live = inspect_live_allocations(&[&batch, &slice], &[]);
            assert_eq!(live.total_backing_bytes, backing);
            let mut scratch = template.sibling("scratch");
            scratch.try_grow(1234).unwrap();
            assert_eq!(ws.protected_bytes(), 97);
            assert_eq!(
                mgr.used_bytes(),
                live.total_backing_bytes + overhead + scratch.reserved() + ws.protected_bytes()
            );
            assert_eq!(mgr.spine_used_bytes(), consumer.used_bytes());
            assert_eq!(mgr.olap_used_bytes(), producer.used_bytes());
            assert_eq!(
                mgr.used_bytes(),
                consumer.used_bytes() + producer.used_bytes()
            );
            slice
        });
        let empty = last.slice(1, 0);
        assert_eq!(ws.protected_bytes(), limit - charge);
        drop(last);
        assert_eq!(consumer.used_bytes(), 0);
        assert_eq!(ws.protected_bytes(), limit);
        drop(ws);
        assert_eq!(empty.num_rows(), 0);
        assert_eq!((mgr.used_bytes(), producer.used_bytes()), (0, 0));
    }

    /// Stage `batch` strictly into `dst`, returning it uncharged with its bytes absorbed by `dst`.
    fn stage_into(
        batch: ExecBatch,
        dst: &mut MemoryReservation,
    ) -> Result<(ExecBatch, MemoryPressure)> {
        let (staged, pressure) = StagedBatch::prepare_strict(batch, dst)?;
        let (batch, _) = staged.absorb_into(dst);
        Ok((batch, pressure))
    }

    #[test]
    fn stage_into_absorbs_sole_owner_charged_batch_zero_copy_and_detaches_shared_or_pinned() {
        let mgr = Arc::new(crate::exec::spill::MemoryManager::new(
            4 * 1024 * 1024,
            0.75,
        ));
        let raw = view_batch(b'z');
        let orig_bytes = exec_batch_memory_bytes(&raw);
        let orig_ptr = view_columns(&raw).0.data_buffers()[0].as_ptr();

        // 1. Sole-owner `Charged` batch transfers directly into `sink_res` with zero copy and
        //    zero peak double-counting.
        let mut producer = mgr.reserve("producer", None);
        producer.try_grow(orig_bytes).unwrap();
        let charged = raw.attach_reservation(producer);
        let mut sink_res = mgr.reserve("sink", None);
        let (staged, pressure) = stage_into(charged, &mut sink_res).unwrap();
        assert_eq!(pressure, MemoryPressure::Ok);
        assert_eq!(view_columns(&staged).0.data_buffers()[0].as_ptr(), orig_ptr);
        assert_eq!(sink_res.reserved(), orig_bytes);
        assert_eq!(mgr.used_bytes(), orig_bytes);
        assert_eq!(mgr.peak_bytes(), orig_bytes);
        drop(staged);
        drop(sink_res);
        assert_eq!(mgr.used_bytes(), 0);

        // 2. Shared `Charged` batch (Arc refcount > 1) detaches cleanly without double-counting.
        reset_stage_detach_count();
        let raw2 = view_batch(b'q');
        let b2 = exec_batch_memory_bytes(&raw2);
        let p2 = view_columns(&raw2).0.data_buffers()[0].as_ptr();
        let mut prod2 = mgr.reserve("producer_shared", None);
        prod2.try_grow(b2).unwrap();
        let shared_a = raw2.attach_reservation(prod2);
        let shared_b = shared_a.clone();
        let detaches_before = stage_detach_count();
        let mut sink2 = mgr.reserve("sink2", None);
        let copies_before = total_batch_copy_count();
        let (detached, _) = stage_into(shared_b, &mut sink2).unwrap();
        assert!(stage_detach_count() > detaches_before);
        assert!(total_batch_copy_count() > copies_before);
        assert!(total_batch_copied_bytes() > 0);
        assert_ne!(view_columns(&detached).0.data_buffers()[0].as_ptr(), p2);
        drop(shared_a);
        assert_eq!(mgr.used_bytes(), sink2.reserved());
        drop(detached);
        drop(sink2);
        assert_eq!(mgr.used_bytes(), 0);

        // 3. `PinnedExternal` batch always detaches cleanly and drops upstream ref.
        let raw3 = view_batch(b'p');
        let b3 = exec_batch_memory_bytes(&raw3);
        let p3 = view_columns(&raw3).0.data_buffers()[0].as_ptr();
        let mut prod3 = mgr.reserve("pinned", None);
        prod3.try_grow(b3).unwrap();
        let pinned = raw3.into_pinned_external(Arc::new(prod3));
        let mut sink3 = mgr.reserve("sink3", None);
        let (detached3, _) = stage_into(pinned, &mut sink3).unwrap();
        assert_ne!(view_columns(&detached3).0.data_buffers()[0].as_ptr(), p3);
        assert_eq!(mgr.used_bytes(), sink3.reserved());
        drop(detached3);
        drop(sink3);
        assert_eq!(mgr.used_bytes(), 0);
    }

    #[test]
    fn zero_col_charged_batch_preserves_reservation_until_drop() {
        let mgr = Arc::new(crate::exec::spill::MemoryManager::new(1024 * 1024, 0.75));
        let schema = Arc::new(Schema::empty());
        let rb = zero_col_record_batch(Arc::clone(&schema), 128).unwrap();
        let eb = ExecBatch::new(rb);
        let mut res = mgr.reserve("zero_col", None);
        res.try_grow(4096).unwrap();
        let charged = eb.attach_reservation(res);
        assert_eq!(mgr.used_bytes(), 4096);

        let mut sink_res = mgr.reserve("sink", None);
        let (staged, _) = stage_into(charged, &mut sink_res).unwrap();
        assert_eq!(staged.num_rows(), 128);
        assert_eq!(sink_res.reserved(), 4096);
        assert_eq!(mgr.used_bytes(), 4096);
        drop(staged);
        drop(sink_res);
        assert_eq!(mgr.used_bytes(), 0);
    }

    #[test]
    fn coalescer_with_byte_limit_splits_wide_batches() {
        let batch = view_batch(b'w');
        let mut coalescer = ExecBatchCoalescer::with_byte_limit(batch.schema(), 1024, 32 * 1024);
        coalescer.push(batch.clone()).unwrap();
        let mut chunks = Vec::new();
        while let Some(c) = coalescer.next_completed() {
            chunks.push(c);
        }
        chunks.extend(coalescer.finish_and_drain().unwrap());
        assert!(
            chunks.len() > 4,
            "byte-limited coalescer must split wide batches well below 1024-row cap, got {} chunks",
            chunks.len()
        );
        let total_rows: usize = chunks.iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total_rows, batch.num_rows());
    }

    /// Block sizing cuts where the row-by-row rule cuts: take the first row, then every row that
    /// still fits.
    #[test]
    fn next_chunk_cuts_where_single_rows_would() {
        let rows = 700usize;
        for wide_every in [usize::MAX, 97, 3] {
            let text = |i: usize, salt: usize| {
                let len = match (i + salt) % wide_every {
                    0 if wide_every != usize::MAX => 3_000,
                    _ => (i * 7 + salt) % 30,
                };
                (!(i + salt).is_multiple_of(5)).then(|| "x".repeat(len))
            };
            let plain = StringViewArray::from_iter_values((0..rows).map(|i| "y".repeat(i % 27)));
            let batch = RecordBatch::try_from_iter_with_nullable([
                (
                    "n",
                    Arc::new(Int64Array::from_iter_values(0..rows as i64)) as ArrayRef,
                    true,
                ),
                ("p", Arc::new(plain) as ArrayRef, true),
                (
                    "a",
                    Arc::new(StringViewArray::from_iter((0..rows).map(|i| text(i, 0)))),
                    true,
                ),
                (
                    "b",
                    Arc::new(StringViewArray::from_iter((0..rows).map(|i| text(i, 1)))),
                    true,
                ),
            ])
            .unwrap();
            let sizer = BatchRowSizer::from_record_batch(&batch, true);
            for max_rows in [1, 63, 64, 65, 500, 10_000] {
                for max_bytes in [1, 100, 5_000, 20_000, usize::MAX] {
                    let mut offset = 0;
                    while offset < rows {
                        let (mut count, mut bytes) = (0, 0usize);
                        while count < max_rows && offset + count < rows {
                            let next = bytes.saturating_add(sizer.row_bytes(offset + count));
                            if count > 0 && next > max_bytes {
                                break;
                            }
                            (count, bytes) = (count + 1, next);
                        }
                        let got = sizer.next_chunk(offset, max_rows, max_bytes);
                        assert_eq!(got, (count, bytes), "{wide_every} {max_rows} {max_bytes}");
                        offset += count;
                    }
                }
            }
        }
    }
}
