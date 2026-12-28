//! Copying one spine's state into a durable run, and installing such a run into a fresh spine.

use super::*;

/// One spine's immutable contents and the settings needed to write them elsewhere. Holds no
/// reference to the live spine, so it can be exported while the spine keeps changing.
#[doc(hidden)]
pub struct SpineCapture {
    #[doc(hidden)]
    pub partial: bool,
    snapshot: SpineSnapshot,
    key_spec: SpineKeySpec,
    enable_bloom: bool,
    mem_budget_bytes: usize,
    target_batch_size: usize,
    cancel: Arc<AtomicBool>,
    version: u64,
}

impl SpineCapture {
    /// Look at `cancel` while exporting, instead of the flag of the live spine, which also stops
    /// single steps.
    #[doc(hidden)]
    pub fn set_cancellation(&mut self, cancel: Arc<AtomicBool>) {
        self.cancel = cancel;
    }

    /// Differs between two captures of one spine if its contents may have changed in between.
    /// Compactions and flushes alone leave it as it was.
    #[doc(hidden)]
    pub fn version(&self) -> u64 {
        self.version
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.snapshot.is_physically_empty()
    }

    /// Consolidate the capture into the single file `<dir>/run_<run_id>.spine`, synced together
    /// with its directory entry. Intermediate merge passes go to `spill`, so a spine with many
    /// runs never leaves partial results in `dir`.
    ///
    /// Returns `None`, with no file left behind, when every row cancels.
    #[doc(hidden)]
    pub fn export(
        &self,
        spill: &Arc<SpillManager>,
        dir: &std::path::Path,
        run_id: u64,
    ) -> Result<Option<Arc<RunFileReader>>> {
        if self.is_empty() {
            return Ok(None);
        }
        let mut spine = ColumnarSpine::new(
            Arc::clone(self.snapshot.schema()),
            self.key_spec.clone(),
            self.mem_budget_bytes,
            Arc::clone(self.snapshot.memory()),
            SpineBacking::ephemeral(Arc::clone(spill)),
            self.target_batch_size,
            None,
        )?;
        spine.set_enable_bloom(self.enable_bloom);
        spine.set_cancellation(Arc::clone(&self.cancel));
        let backing = SpineBacking::Directory {
            dir: dir.to_path_buf(),
            next_run_id: Arc::new(AtomicU64::new(run_id)),
            fd_pool: Arc::clone(spill.fd_pool()),
        };
        spine.compact_runs_to_disk_inner(self.snapshot.runs().to_vec(), true, true, Some(&backing))
    }
}

impl ColumnarSpine {
    pub(crate) fn capture(&self) -> SpineCapture {
        SpineCapture {
            partial: false,
            snapshot: self.snapshot(),
            key_spec: self.key_spec.clone(),
            enable_bloom: self.enable_bloom,
            mem_budget_bytes: self.mem_budget_bytes,
            target_batch_size: self.target_batch_size,
            cancel: Arc::clone(&self.cancel),
            version: self.content_version,
        }
    }

    pub(crate) fn bloom_enabled(&self) -> bool {
        self.enable_bloom
    }

    /// Why `run` cannot hold this spine's state, judged by its descriptor alone. Block contents
    /// stay covered by their own checksums and are verified when they are read.
    pub(crate) fn restored_run_mismatch(&self, run: &RunFileReader) -> Option<String> {
        if !run.is_sorted() || !run.has_weights() {
            return Some("the run is not a sorted, weighted spine run".into());
        }
        if run.schema() != &self.schema {
            return Some(format!(
                "the run has columns {:?}, expected {:?}",
                run.schema().fields(),
                self.schema.fields()
            ));
        }
        if run.sort_dirs() != self.key_spec.sort_dirs(&self.schema).as_slice() {
            return Some("the run has a different sort order".into());
        }
        if run.bloom_extractor() != &self.key_spec.bloom_extractor() {
            return Some("the run has a different key policy".into());
        }
        None
    }

    /// Make `run` the whole state of this spine, which must never have held any. It goes to the
    /// first disk level, as a flushed run does.
    pub(crate) fn install_restored_run(&mut self, run: Arc<RunFileReader>) -> Result<()> {
        if let Some(reason) = self.restored_run_mismatch(&run) {
            return Err(crate::exec::spill::spill_corrupt(run.path(), reason));
        }
        if self.content_version != 0 || !self.published_runs.is_empty() {
            return Err(Error::InvalidSchema(
                "a checkpoint run can only be installed into an empty spine".into(),
            ));
        }
        let mut charge =
            self.memory
                .reserve_with_kind("spine_published_runs", ReservationKind::Spine, None);
        charge.try_grow(size_of::<SpineRun>())?;
        let run = SpineRun::OnDisk(run);
        self.published_runs = Arc::new(SpineRuns::charged(vec![run.clone()], charge));
        self.levels[2].push(run);
        Ok(())
    }
}
