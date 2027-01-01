use super::*;
use crate::exec::spill::run_file::sum_of_weights;

/// Storage backing for on-disk L2+ runs of a [`ColumnarSpine`].
#[derive(Clone)]
pub enum SpineBacking {
    /// Live spines: ephemeral `.spine` files managed by [`SpillManager`] (unlink-on-drop,
    /// swept on database open).
    Ephemeral {
        spill: Arc<SpillManager>,
        spine_id: u64,
        next_run_id: Arc<AtomicU64>,
    },
    /// View checkpoints: `<db_dir>/views/v_<id>/run_<run_id>.spine`.
    Directory {
        dir: PathBuf,
        next_run_id: Arc<AtomicU64>,
        fd_pool: Arc<RunFdPool>,
    },
}

impl SpineBacking {
    /// Create a fresh ephemeral backing allocating a unique `spine_id` from `spill`.
    pub fn ephemeral(spill: Arc<SpillManager>) -> Self {
        let spine_id = spill.alloc_spine_id();
        Self::Ephemeral {
            spill,
            spine_id,
            next_run_id: Arc::new(AtomicU64::new(1)),
        }
    }

    /// Whether [`Self::create_writer`] always fails, because the state must stay in RAM.
    pub(super) fn is_refusing(&self) -> bool {
        matches!(self, Self::Ephemeral { spill, .. } if spill.is_refusing())
    }

    pub(super) fn create_writer(
        &self,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<RunFileWriter> {
        match self {
            SpineBacking::Ephemeral {
                spill,
                spine_id,
                next_run_id,
            } => {
                let run_id = next_run_id.fetch_add(1, Ordering::Relaxed);
                RunFileWriter::create_spine(spill, *spine_id, run_id, schema, options, reservation)
            }
            SpineBacking::Directory {
                dir,
                next_run_id,
                fd_pool,
            } => {
                let run_id = next_run_id.fetch_add(1, Ordering::Relaxed);
                let path = dir.join(format!("run_{run_id}.spine"));
                RunFileWriter::create_directory_spine_in_pool(
                    path,
                    Arc::clone(fd_pool),
                    schema,
                    options,
                    reservation,
                )
            }
        }
    }
}

/// Immutable in-memory sorted and consolidated weighted run held in L0/L1.
#[derive(Debug)]
pub struct MemSpineRun {
    pub(super) batch: ExecBatch,
    pub(super) keys: Arc<EncodedKeys>,
    pub(super) min_key: Vec<u8>,
    pub(super) max_key: Vec<u8>,
    pub(super) mem_bytes: usize,
    pub(super) has_split_pieces: bool,
    /// Cached [`Self::key_weight_bound`], computed once at construction.
    key_weight_bound: u128,
    net_weight: i128,
    /// Charge for `batch`, `keys`, and this struct. Shared with every Arrow buffer of `batch`
    /// (see [`retain_shared_batch_reservation`]) and with merge cursors reading `keys`, so the
    /// bytes stay charged while any alias outlives this run (e.g. after compaction or DROP).
    pub(super) reservation: Arc<MemoryReservation>,
}

/// Upper bound on `|sum of weights|` of any single key in a sorted, consolidated run: the
/// largest `|weight|` when every key occupies one row, else (overflow-split pieces of one key
/// share several rows) the sum of all `|weight|`s.
fn mem_run_key_weight_bound(eb: &ExecBatch, has_split_pieces: bool) -> u128 {
    match eb.weights_slice() {
        None if has_split_pieces => eb.num_rows() as u128,
        None => u128::from(!eb.is_empty()),
        Some(ws) if has_split_pieces => ws.iter().fold(0u128, |acc, &w| {
            acc.saturating_add(u128::from(w.unsigned_abs()))
        }),
        Some(ws) => ws
            .iter()
            .map(|&w| u128::from(w.unsigned_abs()))
            .max()
            .unwrap_or(0),
    }
}

impl MemSpineRun {
    /// Build a [`MemSpineRun`] directly from an already-sorted, consolidated `(batch, keys)` pair
    /// without re-encoding or re-sorting (used by zero-re-sort `DeltaConsolidator::finish`).
    pub(crate) fn from_sorted_consolidated(
        batch: ExecBatch,
        keys: EncodedKeys,
        has_split_pieces: bool,
        res: MemoryReservation,
    ) -> Result<Arc<Self>> {
        Self::new_charged(batch, keys, has_split_pieces, res)
    }

    /// Build a run whose charge `res` (grown to the live footprint) is co-owned by every Arrow
    /// buffer of `batch`, so slices and clones handed out by scans keep it charged.
    pub(super) fn new_charged(
        mut batch: ExecBatch,
        keys: EncodedKeys,
        has_split_pieces: bool,
        mut res: MemoryReservation,
    ) -> Result<Arc<Self>> {
        // Absorb any exclusive `Charged` reservation carried by `batch` and detach shared,
        // foreign-manager, or externally pinned aliases so buffers are NEVER double-charged or
        // nested in two custom allocations.
        if batch.is_charged_or_pinned() {
            let (staged, _) = crate::exec::batch::StagedBatch::prepare_strict(batch, &res)?;
            let (b, _) = staged.absorb_into(&mut res);
            batch = b;
        }
        let min_key = keys.key_at(0).to_vec();
        let max_key = keys.key_at(keys.len() - 1).to_vec();
        let live_bytes = exec_batch_memory_bytes(&batch)
            .saturating_add(keys.memory_bytes())
            .saturating_add(min_key.capacity())
            .saturating_add(max_key.capacity())
            .saturating_add(size_of::<MemSpineRun>())
            .saturating_add(batch_reservation_overhead(
                batch.num_columns(),
                batch.weights.is_some(),
            ));
        res.resize(live_bytes)?;
        let reservation = Arc::new(res);
        let batch = retain_shared_batch_reservation(batch, Arc::clone(&reservation))?;
        let key_weight_bound = mem_run_key_weight_bound(&batch, has_split_pieces);
        let net_weight = sum_of_weights(batch.weights_slice(), batch.num_rows());
        Ok(Arc::new(MemSpineRun {
            batch,
            keys: Arc::new(keys),
            min_key,
            max_key,
            mem_bytes: live_bytes,
            has_split_pieces,
            key_weight_bound,
            net_weight,
            reservation,
        }))
    }

    #[inline]
    pub fn row_count(&self) -> usize {
        self.batch.num_rows()
    }

    #[inline]
    pub fn mem_bytes(&self) -> usize {
        self.mem_bytes
    }

    #[inline]
    pub fn batch(&self) -> &ExecBatch {
        &self.batch
    }

    #[inline]
    pub fn keys(&self) -> &Arc<EncodedKeys> {
        &self.keys
    }

    #[inline]
    pub fn min_key(&self) -> &[u8] {
        &self.min_key
    }

    #[inline]
    pub fn max_key(&self) -> &[u8] {
        &self.max_key
    }

    /// Maximum absolute weight across rows in this run (for optimistic headroom checks).
    pub fn max_abs_weight(&self) -> u128 {
        self.batch
            .weights_slice()
            .map_or(if self.batch.is_empty() { 0 } else { 1 }, |ws| {
                ws.iter()
                    .map(|&w| u128::from(w.unsigned_abs()))
                    .max()
                    .unwrap_or(0)
            })
    }

    /// Upper bound on the absolute combined weight of any single key in this run (the largest
    /// row `|weight|`, or the total `|weight|` if overflow-split pieces share a key). O(1).
    #[inline]
    pub fn key_weight_bound(&self) -> u128 {
        self.key_weight_bound
    }

    /// Sum of absolute weights across rows in this run.
    pub fn total_abs_weight(&self) -> u128 {
        self.batch
            .weights_slice()
            .map_or(self.batch.num_rows() as u128, |ws| {
                ws.iter().fold(0u128, |acc, &w| {
                    acc.saturating_add(u128::from(w.unsigned_abs()))
                })
            })
    }
}

/// One immutable sorted run inside a [`ColumnarSpine`] or [`SpineSnapshot`].
#[derive(Debug, Clone)]
pub enum SpineRun {
    InMemory(Arc<MemSpineRun>),
    OnDisk(Arc<RunFileReader>),
}

impl SpineRun {
    #[inline]
    pub fn row_count(&self) -> u64 {
        match self {
            SpineRun::InMemory(r) => r.batch.num_rows() as u64,
            SpineRun::OnDisk(r) => r.row_count(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.row_count() == 0
    }

    /// The sum of the weights of all rows: how many rows the run adds or removes. O(1).
    #[inline]
    pub fn net_weight(&self) -> i128 {
        match self {
            SpineRun::InMemory(r) => r.net_weight,
            SpineRun::OnDisk(r) => r.net_weight(),
        }
    }

    /// Upper bound on the absolute combined weight of any single key within this run. O(1).
    ///
    /// Both in-memory and on-disk runs (including reopened `.spine` files) carry persisted
    /// exact per-key weight bounds.
    #[inline]
    pub(crate) fn key_weight_bound(&self) -> u128 {
        match self {
            SpineRun::InMemory(r) => r.key_weight_bound(),
            SpineRun::OnDisk(r) => r.key_weight_bound(),
        }
    }

    #[inline]
    pub fn min_key(&self) -> Option<&[u8]> {
        match self {
            SpineRun::InMemory(r) => (!r.batch.is_empty()).then_some(r.min_key.as_slice()),
            SpineRun::OnDisk(r) => r.min_key(),
        }
    }

    #[inline]
    pub fn max_key(&self) -> Option<&[u8]> {
        match self {
            SpineRun::InMemory(r) => (!r.batch.is_empty()).then_some(r.max_key.as_slice()),
            SpineRun::OnDisk(r) => r.max_key(),
        }
    }

    #[inline]
    pub fn mem_bytes(&self) -> usize {
        match self {
            SpineRun::InMemory(r) => r.mem_bytes,
            SpineRun::OnDisk(_) => 0,
        }
    }

    #[inline]
    pub fn disk_bytes(&self) -> u64 {
        match self {
            SpineRun::InMemory(_) => 0,
            SpineRun::OnDisk(r) => r.file_bytes(),
        }
    }

    #[inline]
    pub fn may_contain_key(&self, full_key: &[u8]) -> bool {
        match self {
            SpineRun::InMemory(r) => {
                !r.batch.is_empty()
                    && full_key >= r.min_key.as_slice()
                    && full_key <= r.max_key.as_slice()
            }
            SpineRun::OnDisk(r) => r.may_contain_key(full_key),
        }
    }

    #[inline]
    pub fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
        match self {
            SpineRun::InMemory(r) => {
                if r.batch.is_empty() || r.max_key.as_slice() < prefix {
                    return false;
                }
                if let Some(succ) = prefix_successor(prefix)
                    && r.min_key.as_slice() >= succ.as_slice()
                {
                    return false;
                }
                true
            }
            SpineRun::OnDisk(r) => r.may_contain_prefix(prefix),
        }
    }

    #[inline]
    pub fn may_overlap_range(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
    ) -> bool {
        if let Some(hi) = hi
            && lo >= hi
        {
            return false;
        }
        match self {
            SpineRun::InMemory(r) => {
                if r.batch.is_empty() || r.max_key.as_slice() < lo {
                    return false;
                }
                if let Some(hi) = hi
                    && r.min_key.as_slice() >= hi
                {
                    return false;
                }
                true
            }
            SpineRun::OnDisk(r) => r.may_overlap_range(lo, hi, bloom_prefix),
        }
    }

    pub fn to_merge_source(&self) -> MergeRunSource {
        match self {
            SpineRun::InMemory(r) => MergeRunSource::InMemoryShared {
                batch: r.batch.clone(),
                keys: Arc::clone(&r.keys),
                owner: Arc::clone(&r.reservation),
            },
            SpineRun::OnDisk(r) => MergeRunSource::OnDisk(Arc::clone(r)),
        }
    }
}

/// Telemetry counters for a single [`ColumnarSpine`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpineStats {
    pub total_mem_bytes: usize,
    pub total_disk_bytes: u64,
    pub mem_runs: usize,
    pub disk_runs: usize,
    pub compactions: u64,
    /// Total `MemoryManager` bytes reserved by this spine (in-memory runs + disk run metadata +
    /// snapshot run-list charge).
    pub(crate) total_reserved_bytes: usize,
}

/// Run vector behind a [`SpineRunList`], co-owning the memory charge for its own allocation.
///
/// The charge lives inside the shared allocation so it is released only when the last
/// [`SpineRunList`] alias (the live spine, any [`SpineSnapshot`], or retired resources) drops,
/// never while an older snapshot still holds the list.
#[derive(Debug, Default)]
pub struct SpineRuns {
    runs: Vec<SpineRun>,
    charge: Option<MemoryReservation>,
}

impl SpineRuns {
    /// Wrap `runs` together with the reservation charged for their allocation.
    pub(crate) fn charged(runs: Vec<SpineRun>, charge: MemoryReservation) -> Self {
        Self {
            runs,
            charge: Some(charge),
        }
    }

    /// Bind `charge` to this list, releasing any previously bound charge. Allocation-free.
    pub(crate) fn set_charge(&mut self, charge: MemoryReservation) {
        self.charge = Some(charge);
    }

    /// Bytes charged for this list's allocation (0 when uncharged).
    pub fn charged_bytes(&self) -> usize {
        self.charge.as_ref().map_or(0, MemoryReservation::reserved)
    }
}

impl From<Vec<SpineRun>> for SpineRuns {
    fn from(runs: Vec<SpineRun>) -> Self {
        Self { runs, charge: None }
    }
}

impl std::ops::Deref for SpineRuns {
    type Target = Vec<SpineRun>;

    #[inline]
    fn deref(&self) -> &Vec<SpineRun> {
        &self.runs
    }
}

impl std::ops::DerefMut for SpineRuns {
    #[inline]
    fn deref_mut(&mut self) -> &mut Vec<SpineRun> {
        &mut self.runs
    }
}

/// Shared immutable run list behind a [`SpineSnapshot`].
///
/// A `Vec` rather than a slice so a uniquely owned buffer sized and charged before WAL
/// submission can be filled in place at Stage 3 (via [`Arc::get_mut`]) without any allocation,
/// even when the final run count is only known at publication time.
pub type SpineRunList = Arc<SpineRuns>;

/// Conversion into a [`SpineRunList`] for [`SpineSnapshot::from_runs`].
pub trait IntoSpineRunList {
    fn into_spine_run_list(self) -> SpineRunList;
}

impl IntoSpineRunList for SpineRunList {
    #[inline]
    fn into_spine_run_list(self) -> SpineRunList {
        self
    }
}

impl IntoSpineRunList for Vec<SpineRun> {
    #[inline]
    fn into_spine_run_list(self) -> SpineRunList {
        Arc::new(SpineRuns::from(self))
    }
}
