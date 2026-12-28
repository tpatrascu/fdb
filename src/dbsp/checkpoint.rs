//! Durable checkpoints of materialized views: `<db_dir>/views/v_<id>/`.
//!
//! A checkpoint is one file per non-empty spine of the view's circuit (`run_<n>.spine`) and a
//! manifest that names them (`manifest.current`). Only the manifest decides what is current.
//! It is replaced by a rename after everything it names has been synced, so a crash leaves
//! either the old checkpoint or the new one, plus files nobody names that the next open
//! removes. Which views exist is not decided here: the catalog alone says that.
//!
//! The manifest also carries the view's catalog entry and the layout of its circuit
//! ([`DbspCircuit::describe_layout`]). Recovery rebuilds both from the catalog and compares, so
//! saved rows are never read under a plan that would give them another meaning. If only the layout
//! differs, another build has planned the view in another way, and it is computed again.
//!
//! [`DbspCircuit::describe_layout`]: crate::dbsp::circuit::DbspCircuit::describe_layout

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::cdc::manifest::sync_dir;
use crate::checksum::crc32c;
use crate::dbsp::circuit::SlotId;
use crate::dbsp::ops::SlotRole;
use crate::error::{Error, Result};
use crate::exec::spill::{MemoryManager, RunFdPool, RunFileReader, SpillManager, SpineCapture};
use crate::private_fs;
use crate::types::{ViewId, read_slice, read_u8, read_u32, read_u64};

pub(crate) const VIEW_MANIFEST_MAGIC: [u8; 4] = *b"FDBV";
pub(crate) const VIEW_MANIFEST_VERSION: u32 = 1;
const MANIFEST_CURRENT: &str = "manifest.current";
/// Bytes up to and including the checkpoint cut.
const HEADER_LEN: usize = 36;
/// Operator, role, aggregate flag and ordinal, run count.
const SLOT_LEN: usize = 4 + 1 + 1 + 4 + 4 + 1;
const RUN_LEN: usize = 8 + 8 + 8;
/// A manifest holds one catalog entry, one plan description and a record per spine. Anything
/// larger is damage, and is refused before it is read into memory.
const MAX_MANIFEST_LEN: u64 = 64 * 1024 * 1024;

/// One saved run as the manifest records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunRecord {
    pub run_id: u64,
    pub file_len: u64,
    pub row_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ViewManifest {
    pub partial: HashSet<SlotId>,
    pub view_id: ViewId,
    /// The catalog entry's creation cut.
    pub created_at: u64,
    /// Every commit up to here is in the saved state, and none after it.
    pub checkpoint_ts: u64,
    /// The encoded catalog entry.
    pub definition: Vec<u8>,
    pub layout: Vec<u8>,
    /// Every slot of the circuit in address order. An empty spine has no run.
    pub slots: Vec<(SlotId, Option<RunRecord>)>,
}

impl ViewManifest {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&VIEW_MANIFEST_MAGIC);
        out.extend_from_slice(&VIEW_MANIFEST_VERSION.to_le_bytes());
        out.extend_from_slice(&0u64.to_le_bytes());
        out.extend_from_slice(&self.view_id.0.to_le_bytes());
        out.extend_from_slice(&self.created_at.to_le_bytes());
        out.extend_from_slice(&self.checkpoint_ts.to_le_bytes());
        debug_assert_eq!(out.len(), HEADER_LEN);
        for bytes in [&self.definition, &self.layout] {
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        out.extend_from_slice(&(self.slots.len() as u32).to_le_bytes());
        for (id, run) in &self.slots {
            out.extend_from_slice(&id.op.to_le_bytes());
            out.push(id.role as u8);
            out.push(u8::from(id.agg.is_some()));
            out.extend_from_slice(&id.agg.unwrap_or(0).to_le_bytes());
            out.extend_from_slice(&u32::from(run.is_some()).to_le_bytes());
            out.push(u8::from(self.partial.contains(id)));
            if let Some(run) = run {
                for v in [run.run_id, run.file_len, run.row_count] {
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
        }
        let len = out.len() as u64 + 4;
        out[8..16].copy_from_slice(&len.to_le_bytes());
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// The error is the reason alone; the caller knows the view and the path.
    pub(crate) fn decode(bytes: &[u8]) -> std::result::Result<Self, String> {
        if bytes.len() < HEADER_LEN + 8 + 8 + 4 + 4 {
            return Err(format!("the manifest has only {} bytes", bytes.len()));
        }
        if bytes[..4] != VIEW_MANIFEST_MAGIC {
            return Err("the manifest does not start with FDBV".into());
        }
        let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
        if version != VIEW_MANIFEST_VERSION {
            return Err(format!(
                "manifest version {version} is not {VIEW_MANIFEST_VERSION}"
            ));
        }
        let len = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        if len != bytes.len() as u64 {
            return Err(format!(
                "the manifest records {len} bytes but has {}",
                bytes.len()
            ));
        }
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        let expected = u32::from_le_bytes(crc.try_into().unwrap());
        let actual = crc32c(body);
        if expected != actual {
            return Err(format!(
                "manifest CRC32C mismatch (expected 0x{expected:08x}, got 0x{actual:08x})"
            ));
        }
        Self::decode_body(&mut &body[16..]).map_err(|e| match e {
            Error::InvalidSchema(reason) => reason,
            other => other.to_string(),
        })
    }

    fn decode_body(input: &mut &[u8]) -> Result<Self> {
        let bad = |reason: String| Error::InvalidSchema(reason);
        let view_id = ViewId(read_u32(input)?);
        let created_at = read_u64(input)?;
        let checkpoint_ts = read_u64(input)?;
        if checkpoint_ts < created_at {
            return Err(bad(format!(
                "checkpoint cut {checkpoint_ts} precedes the creation cut {created_at}"
            )));
        }
        let blob = |input: &mut &[u8]| -> Result<Vec<u8>> {
            let len = usize::try_from(read_u64(input)?)
                .map_err(|_| bad("descriptor length overflow".into()))?;
            Ok(read_slice(input, len)?.to_vec())
        };
        let definition = blob(input)?;
        let layout = blob(input)?;
        let count = read_u32(input)? as usize;
        if count > input.len() / SLOT_LEN {
            return Err(bad(format!(
                "slot count {count} exceeds the {} bytes remaining",
                input.len()
            )));
        }
        let mut slots: Vec<(SlotId, Option<RunRecord>)> = Vec::with_capacity(count);
        let mut partial = HashSet::new();
        let mut run_ids = HashSet::new();
        for _ in 0..count {
            let op = read_u32(input)?;
            let role = read_u8(input)?;
            let role = SlotRole::from_u8(role)
                .ok_or_else(|| bad(format!("unknown slot role tag {role}")))?;
            let has_agg = read_u8(input)?;
            let agg = read_u32(input)?;
            let agg = match has_agg {
                0 if agg == 0 => None,
                1 => Some(agg),
                _ => return Err(bad("invalid aggregate ordinal in a slot".into())),
            };
            let id = SlotId { op, role, agg };
            if slots.last().is_some_and(|(prev, _)| *prev >= id) {
                return Err(bad(format!("slot {id} is duplicated or out of order")));
            }
            let runs = read_u32(input)?;
            match read_u8(input)? {
                0 => {}
                1 if role == SlotRole::TopK && runs == 1 => {
                    partial.insert(id);
                }
                _ => return Err(bad("invalid partial LIMIT slot".into())),
            }
            let run = match runs {
                0 => None,
                1 if input.len() >= RUN_LEN => {
                    let run = RunRecord {
                        run_id: read_u64(input)?,
                        file_len: read_u64(input)?,
                        row_count: read_u64(input)?,
                    };
                    if !run_ids.insert(run.run_id) {
                        return Err(bad(format!("run {} is named twice", run.run_id)));
                    }
                    if run.row_count == 0 {
                        return Err(bad(format!("run {} has no rows", run.run_id)));
                    }
                    Some(run)
                }
                n => return Err(bad(format!("slot {id} has an invalid run count {n}"))),
            };
            slots.push((id, run));
        }
        if !input.is_empty() {
            return Err(bad(format!(
                "{} unexpected bytes after the last slot",
                input.len()
            )));
        }
        Ok(Self {
            view_id,
            created_at,
            checkpoint_ts,
            definition,
            layout,
            partial,
            slots,
        })
    }
}

/// Points at which tests make a checkpoint fail, as a crash or an I/O error would.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckpointStep {
    WriteRun,
    WriteManifest,
    Publish,
    SyncDir,
}

#[cfg(test)]
type StepHook = Box<dyn FnOnce() -> Result<()>>;

#[cfg(test)]
thread_local! {
    static STEP_HOOK: std::cell::RefCell<Option<(CheckpointStep, StepHook)>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `hook` the next time this thread reaches `step`. Its error fails the checkpoint there.
#[cfg(test)]
pub(crate) fn at_checkpoint_step(
    step: CheckpointStep,
    hook: impl FnOnce() -> Result<()> + 'static,
) {
    STEP_HOOK.set(Some((step, Box::new(hook))));
}

fn reached(step: CheckpointStep) -> Result<()> {
    #[cfg(test)]
    {
        let hook = STEP_HOOK.with_borrow_mut(|h| h.take_if(|(at, _)| *at == step));
        if let Some((_, hook)) = hook {
            hook()?;
        }
    }
    let _ = step;
    Ok(())
}

/// A view's state at one cut, independent of the live view.
pub(crate) struct ViewCapture {
    pub checkpoint_ts: u64,
    pub slots: Vec<(SlotId, SpineCapture)>,
}

/// A run some manifest on disk names, with whatever still reads it.
struct SavedRun {
    record: RunRecord,
    reader: Weak<RunFileReader>,
}

/// The published checkpoint.
struct Published {
    checkpoint_ts: u64,
    /// Per slot: the content version the run was copied at, and the run.
    slots: HashMap<SlotId, (u64, Option<RunRecord>)>,
}

#[derive(Default)]
struct StoreState {
    next_run_id: u64,
    published: Option<Published>,
    /// Every run that `manifest.current` might name after a crash now. More than the published
    /// set only while the last rename has not been confirmed by a directory sync.
    runs: HashMap<u64, SavedRun>,
    dropped: bool,
}

/// What one checkpoint attempt did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CheckpointOutcome {
    pub checkpoint_ts: u64,
    pub bytes_written: u64,
    pub runs_written: u64,
    pub runs_reused: u64,
}

/// What [`ViewStore::load`] finds.
#[derive(Debug)]
pub(crate) enum Saved {
    /// The view was never checkpointed.
    Nothing,
    /// The state of another circuit for the same definition, which this one cannot use. The checksum
    /// of the manifest is right, so it is not damaged.
    OtherLayout,
    State(ViewManifest),
}

/// The checkpoint directory of one view. All writes go through [`Self::begin`], which admits
/// one writer at a time.
pub(crate) struct ViewStore {
    view_id: ViewId,
    view_name: String,
    dir: PathBuf,
    definition: Vec<u8>,
    layout: Vec<u8>,
    created_at: u64,
    state: Mutex<StoreState>,
    /// Cut of the published checkpoint plus one; zero when there is none.
    durable: AtomicU64,
}

fn run_path(dir: &Path, run_id: u64) -> PathBuf {
    dir.join(format!("run_{run_id}.spine"))
}

/// `(run ID, is a staging file)` of a file this module names.
fn parse_run_name(name: &str) -> Option<(u64, bool)> {
    let rest = name.strip_prefix("run_")?;
    let (digits, staged) = match rest.strip_suffix(".spine.tmp") {
        Some(digits) => (digits, true),
        None => (rest.strip_suffix(".spine")?, false),
    };
    let id: u64 = digits.parse().ok()?;
    (id.to_string() == digits).then_some((id, staged))
}

fn is_manifest_tmp(name: &str) -> bool {
    name.strip_prefix("manifest.")
        .and_then(|rest| rest.strip_suffix(".tmp"))
        .is_some_and(|ts| !ts.is_empty() && ts.bytes().all(|b| b.is_ascii_digit()))
}

pub(crate) fn views_root(db_dir: &Path) -> PathBuf {
    db_dir.join("views")
}

/// Create `dir` for its owner alone and make the new entry durable. An existing real directory
/// is fine; anything else under that name is refused.
fn ensure_dir(dir: &Path) -> Result<()> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) if meta.is_dir() => return Ok(()),
        Ok(_) => {
            return Err(Error::Io(std::io::Error::new(
                ErrorKind::AlreadyExists,
                format!("'{}' is not a directory", dir.display()),
            )));
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    match private_fs::create_dir(dir) {
        // The first two views of a database can get here together. The other one may not have
        // synced the entry yet.
        Err(e) if e.kind() == ErrorKind::AlreadyExists && dir.symlink_metadata()?.is_dir() => {}
        created => created?,
    }
    sync_dir(dir.parent().expect("a view directory has a parent"))
}

impl ViewStore {
    pub(crate) fn new(
        db_dir: &Path,
        view_id: ViewId,
        view_name: &str,
        created_at: u64,
        definition: Vec<u8>,
        layout: Vec<u8>,
    ) -> Self {
        Self {
            view_id,
            view_name: view_name.to_string(),
            dir: views_root(db_dir).join(format!("v_{}", view_id.0)),
            definition,
            layout,
            created_at,
            state: Mutex::new(StoreState {
                next_run_id: 1,
                ..StoreState::default()
            }),
            durable: AtomicU64::new(0),
        }
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// Cut of the checkpoint that a crash now would leave behind.
    pub(crate) fn durable_ts(&self) -> Option<u64> {
        self.durable.load(Ordering::Acquire).checked_sub(1)
    }

    fn lock(&self) -> MutexGuard<'_, StoreState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn corrupt(&self, path: &Path, reason: impl Into<String>) -> Error {
        Error::ViewCheckpointCorrupt {
            view: self.view_name.clone(),
            path: path.to_path_buf(),
            reason: reason.into(),
        }
    }

    /// Names in the view directory, or `None` when there is no directory.
    fn file_names(&self) -> Result<Option<Vec<String>>> {
        match std::fs::symlink_metadata(&self.dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(self.corrupt(&self.dir, "the view directory is not a directory")),
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(Some(names))
    }

    /// Read `manifest.current` and check that it belongs to this view and definition. Staging files
    /// are not consulted.
    ///
    /// Must run before the first [`Self::begin`] of a reopened view, so that new runs never
    /// take the name of one already there.
    pub(crate) fn load(&self) -> Result<Saved> {
        let Some(names) = self.file_names()? else {
            return Ok(Saved::Nothing);
        };
        let highest = names
            .iter()
            .filter_map(|name| parse_run_name(name))
            .map(|(id, _)| id)
            .max()
            .unwrap_or(0);
        self.lock().next_run_id = highest
            .checked_add(1)
            .ok_or_else(|| self.corrupt(&self.dir, "run IDs are exhausted"))?;

        let path = self.dir.join(MANIFEST_CURRENT);
        let file = match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() => File::open(&path)?,
            Ok(_) => return Err(self.corrupt(&path, "the manifest is not a regular file")),
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Saved::Nothing),
            Err(e) => return Err(e.into()),
        };
        let mut bytes = Vec::new();
        file.take(MAX_MANIFEST_LEN + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_MANIFEST_LEN {
            return Err(self.corrupt(&path, "the manifest is implausibly large"));
        }
        let manifest =
            ViewManifest::decode(&bytes).map_err(|reason| self.corrupt(&path, reason))?;
        if manifest.view_id != self.view_id {
            return Err(self.corrupt(
                &path,
                format!(
                    "the manifest belongs to view ID {}, not {}",
                    manifest.view_id.0, self.view_id.0
                ),
            ));
        }
        if manifest.created_at != self.created_at || manifest.definition != self.definition {
            return Err(self.corrupt(&path, "the manifest was written for another definition"));
        }
        if manifest.layout != self.layout {
            return Ok(Saved::OtherLayout);
        }
        Ok(Saved::State(manifest))
    }

    /// Open every run `manifest` names. `expected` lists the circuit's slots in address order.
    ///
    /// Each reader keeps `lease`, the lock on the database directory, for as long as it lives. A
    /// snapshot that outlives the database can then still reopen its files by path, because no
    /// other handle can open the directory and remove them.
    pub(crate) fn open_runs(
        &self,
        manifest: &ViewManifest,
        expected: &[SlotId],
        memory: &Arc<MemoryManager>,
        fd_pool: &Arc<RunFdPool>,
        lease: &Arc<File>,
    ) -> Result<HashMap<SlotId, Arc<RunFileReader>>> {
        let manifest_path = self.dir.join(MANIFEST_CURRENT);
        if !manifest.slots.iter().map(|(id, _)| id).eq(expected) {
            return Err(self.corrupt(
                &manifest_path,
                "the manifest lists other state slots than the view's circuit has",
            ));
        }
        let mut runs = HashMap::new();
        for &(id, record) in &manifest.slots {
            let Some(record) = record else { continue };
            let path = run_path(&self.dir, record.run_id);
            let damaged = |reason: String| self.corrupt(&path, format!("{id}: {reason}"));
            match std::fs::symlink_metadata(&path) {
                Ok(meta) if !meta.is_file() => {
                    return Err(damaged("the run is not a regular file".into()));
                }
                Ok(meta) if meta.len() != record.file_len => {
                    return Err(damaged(format!(
                        "the run has {} bytes, the manifest records {}",
                        meta.len(),
                        record.file_len
                    )));
                }
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    return Err(damaged("the run is missing".into()));
                }
                Err(e) => return Err(e.into()),
            }
            let run =
                RunFileReader::open_managed(path.clone(), memory, fd_pool).map_err(
                    |e| match e {
                        Error::SpillCorrupt { reason, .. } => damaged(reason),
                        other => other,
                    },
                )?;
            if run.row_count() != record.row_count {
                return Err(damaged(format!(
                    "the run has {} rows, the manifest records {}",
                    run.row_count(),
                    record.row_count
                )));
            }
            run.hold_lease(Arc::clone(lease));
            runs.insert(id, run);
        }
        Ok(runs)
    }

    /// Take over the checkpoint found on disk. `readers` are the restored runs. Their spines
    /// start at content version zero, so a slot that does not change again keeps its file.
    /// Without `readers` the circuit was computed anew and shares nothing with the files, which
    /// only stay until a new checkpoint replaces them.
    pub(crate) fn adopt(
        &self,
        manifest: &ViewManifest,
        readers: Option<&HashMap<SlotId, Weak<RunFileReader>>>,
    ) {
        let mut st = self.lock();
        st.published = Some(Published {
            checkpoint_ts: manifest.checkpoint_ts,
            slots: readers
                .iter()
                .flat_map(|_| &manifest.slots)
                .map(|&(id, run)| (id, (0, run)))
                .collect(),
        });
        st.runs = manifest
            .slots
            .iter()
            .filter_map(|&(id, run)| {
                let record = run?;
                let reader = readers
                    .and_then(|r| r.get(&id))
                    .cloned()
                    .unwrap_or_default();
                Some((record.run_id, SavedRun { record, reader }))
            })
            .collect();
        self.durable
            .store(manifest.checkpoint_ts + 1, Ordering::Release);
    }

    /// Remove what interrupted checkpoints left in the directory: staging files, and runs the
    /// current manifest does not name. Only for a store whose state was loaded and accepted.
    pub(crate) fn sweep(&self) -> Result<()> {
        let st = self.lock();
        let mut removed = false;
        for name in self.file_names()?.unwrap_or_default() {
            let orphan = match parse_run_name(&name) {
                Some((_, true)) => true,
                Some((id, false)) => !st.runs.contains_key(&id),
                None => is_manifest_tmp(&name),
            };
            if orphan {
                removed |= remove_regular_file(&self.dir.join(&name))?;
            }
        }
        if removed {
            sync_dir(&self.dir)?;
        }
        Ok(())
    }

    /// Write `capture` next to the current checkpoint without changing which one is current.
    /// Waits for another checkpoint of this view to finish first.
    pub(crate) fn begin(
        &self,
        capture: ViewCapture,
        spill: &Arc<SpillManager>,
    ) -> Result<StagedCheckpoint<'_>> {
        let mut st = self.lock();
        if st.dropped {
            return Err(Error::Cancelled);
        }
        if let Some(published) = &st.published
            && capture.checkpoint_ts < published.checkpoint_ts
        {
            return Err(Error::InvalidSchema(format!(
                "a checkpoint at commit_ts {} cannot replace the one at {}",
                capture.checkpoint_ts, published.checkpoint_ts
            )));
        }
        let mut outcome = CheckpointOutcome {
            checkpoint_ts: capture.checkpoint_ts,
            ..CheckpointOutcome::default()
        };
        ensure_dir(self.dir.parent().expect("views root"))?;
        ensure_dir(&self.dir)?;
        let mut staged = StagedRuns::default();
        let mut slots = Vec::with_capacity(capture.slots.len());
        let mut partial = HashSet::new();
        for (id, spine) in capture.slots {
            if spine.partial {
                partial.insert(id);
            }
            crate::exec::stop::check()?;
            let version = spine.version();
            let kept = st
                .published
                .as_ref()
                .and_then(|p| p.slots.get(&id))
                .filter(|(saved, _)| *saved == version);
            let run = if let Some(&(_, run)) = kept {
                outcome.runs_reused += u64::from(run.is_some());
                run
            } else {
                reached(CheckpointStep::WriteRun)?;
                let run_id = st.next_run_id;
                st.next_run_id = run_id
                    .checked_add(1)
                    .ok_or_else(|| self.corrupt(&self.dir, "run IDs are exhausted"))?;
                let path = run_path(&self.dir, run_id);
                if path.symlink_metadata().is_ok() {
                    return Err(Error::Io(std::io::Error::new(
                        ErrorKind::AlreadyExists,
                        format!("'{}' already exists", path.display()),
                    )));
                }
                spine.export(spill, &self.dir, run_id)?.map(|reader| {
                    let record = RunRecord {
                        run_id,
                        file_len: reader.file_bytes(),
                        row_count: reader.row_count(),
                    };
                    staged.0.push(path);
                    outcome.bytes_written += record.file_len;
                    outcome.runs_written += 1;
                    record
                })
            };
            slots.push((id, version, run));
        }
        let manifest = ViewManifest {
            partial,
            view_id: self.view_id,
            created_at: self.created_at,
            checkpoint_ts: capture.checkpoint_ts,
            definition: self.definition.clone(),
            layout: self.layout.clone(),
            slots: slots.iter().map(|&(id, _, run)| (id, run)).collect(),
        };
        reached(CheckpointStep::WriteManifest)?;
        let bytes = manifest.encode();
        outcome.bytes_written += bytes.len() as u64;
        if bytes.len() as u64 > MAX_MANIFEST_LEN {
            return Err(Error::InvalidSchema(format!(
                "the checkpoint manifest of view '{}' needs {} bytes, more than the limit of \
                 {MAX_MANIFEST_LEN}",
                self.view_name,
                bytes.len()
            )));
        }
        let tmp = self
            .dir
            .join(format!("manifest.{}.tmp", capture.checkpoint_ts));
        // Only this store writes here, so a file of that name is what an earlier failure left.
        remove_regular_file(&tmp)?;
        let _growth = spill.fd_pool().grow_view_file(bytes.len() as u64)?;
        let mut file = private_fs::create_new(&tmp)?;
        staged.0.push(tmp.clone());
        private_fs::keep_mode(&file, self.dir.join(MANIFEST_CURRENT))?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(StagedCheckpoint {
            store: self,
            st,
            staged,
            tmp,
            slots,
            outcome,
        })
    }

    /// Delete the checkpoint of a dropped view. A run that a reader still holds goes with that
    /// reader. Best effort: the view is gone from the catalog, so the next open removes the rest.
    pub(crate) fn destroy(&self) {
        let mut st = self.lock();
        st.dropped = true;
        self.discard_locked(&mut st);
    }

    /// Delete the checkpoint of a view that stays, as if it never had one.
    pub(crate) fn discard(&self) {
        self.discard_locked(&mut self.lock());
    }

    fn discard_locked(&self, st: &mut StoreState) {
        st.published = None;
        self.durable.store(0, Ordering::Release);
        let runs = std::mem::take(&mut st.runs);
        let _ = remove_regular_file(&self.dir.join(MANIFEST_CURRENT));
        for run in runs.into_values() {
            match run.reader.upgrade() {
                Some(reader) => reader.unlink_with_dir_on_drop(),
                None => {
                    let _ = remove_regular_file(&run_path(&self.dir, run.record.run_id));
                }
            }
        }
        for name in self.file_names().ok().flatten().unwrap_or_default() {
            if is_manifest_tmp(&name) || matches!(parse_run_name(&name), Some((_, true))) {
                let _ = remove_regular_file(&self.dir.join(&name));
            }
        }
        let _ = std::fs::remove_dir(&self.dir);
    }
}

/// Files of a checkpoint that nothing names yet. Removed unless the checkpoint is published.
#[derive(Default)]
struct StagedRuns(Vec<PathBuf>);

impl Drop for StagedRuns {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// A complete, synced checkpoint that is not current yet. Dropping it discards it.
pub(crate) struct StagedCheckpoint<'a> {
    store: &'a ViewStore,
    /// Before `st`, so that the files are gone when a waiting [`ViewStore::destroy`] gets the
    /// lock and removes the directory.
    staged: StagedRuns,
    st: MutexGuard<'a, StoreState>,
    tmp: PathBuf,
    slots: Vec<(SlotId, u64, Option<RunRecord>)>,
    outcome: CheckpointOutcome,
}

impl StagedCheckpoint<'_> {
    /// Make this checkpoint current. The caller has made the WAL durable through its cut.
    ///
    /// After an error the rename may or may not have survived, so every file of both
    /// checkpoints stays and [`ViewStore::durable_ts`] keeps reporting the older cut. The next
    /// successful checkpoint settles it.
    pub(crate) fn publish(self) -> Result<CheckpointOutcome> {
        let Self {
            store,
            mut st,
            mut staged,
            tmp,
            slots,
            outcome,
        } = self;
        reached(CheckpointStep::Publish)?;
        std::fs::rename(&tmp, store.dir.join(MANIFEST_CURRENT))?;
        staged.0.clear();
        let named: HashSet<u64> = slots
            .iter()
            .filter_map(|(_, _, run)| run.map(|r| r.run_id))
            .collect();
        for record in slots.iter().filter_map(|&(_, _, run)| run) {
            st.runs.entry(record.run_id).or_insert_with(|| SavedRun {
                record,
                reader: Weak::new(),
            });
        }
        reached(CheckpointStep::SyncDir)?;
        sync_dir(&store.dir)?;
        st.published = Some(Published {
            checkpoint_ts: outcome.checkpoint_ts,
            slots: slots
                .into_iter()
                .map(|(id, version, run)| (id, (version, run)))
                .collect(),
        });
        store
            .durable
            .store(outcome.checkpoint_ts + 1, Ordering::Release);
        st.runs.retain(|&id, run| {
            if named.contains(&id) {
                return true;
            }
            match run.reader.upgrade() {
                Some(reader) => {
                    DEFERRED_UNLINKS.fetch_add(1, Ordering::Relaxed);
                    reader.unlink_on_drop();
                }
                None => {
                    let _ = remove_regular_file(&run_path(&store.dir, id));
                }
            }
            false
        });
        Ok(outcome)
    }
}

/// Replaced runs whose deletion had to wait for a reader, over the life of the process.
pub(crate) static DEFERRED_UNLINKS: AtomicU64 = AtomicU64::new(0);

/// Remove `path` if it is a regular file. Returns whether it was.
fn remove_regular_file(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => {
            std::fs::remove_file(path)?;
            Ok(true)
        }
        Ok(_) => Ok(false),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Read only the `checkpoint_ts` of a stored view's `manifest.current` without building its
/// circuit or validating layout. Returns `None` if no valid manifest exists.
pub(crate) fn peek_view_checkpoint_ts(db_dir: &Path, view_id: ViewId) -> Option<u64> {
    let path = views_root(db_dir)
        .join(format!("v_{}", view_id.0))
        .join(MANIFEST_CURRENT);
    let bytes = std::fs::read(path).ok()?;
    ViewManifest::decode(&bytes).ok().map(|m| m.checkpoint_ts)
}

/// Remove the checkpoint and view-CDC files of a single view directory (`<db_dir>/views/v_<id>`)
/// when dropping a blocked view that has no live [`ViewStore`].
pub(crate) fn destroy_view_dir(db_dir: &Path, view_id: ViewId) {
    let dir = views_root(db_dir).join(format!("v_{}", view_id.0));
    let _ = crate::cdc::view_log::sweep_epochs(&dir.join("cdc"), None);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name == MANIFEST_CURRENT || is_manifest_tmp(&name) || parse_run_name(&name).is_some() {
            let _ = remove_regular_file(&entry.path());
        }
    }
    let _ = std::fs::remove_dir(&dir);
    let _ = sync_dir(&views_root(db_dir));
}

/// Remove the checkpoint directories of views the catalog does not have: those of a DROP or a
/// CREATE that a crash interrupted. Only files this module writes are touched, so a directory
/// that holds anything else stays.
pub(crate) fn sweep_dropped_views(db_dir: &Path, live: &HashSet<ViewId>) -> Result<()> {
    let root = views_root(db_dir);
    let entries = match std::fs::symlink_metadata(&root) {
        Ok(meta) if meta.is_dir() => std::fs::read_dir(&root)?,
        Ok(_) => return Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let mut removed = false;
    for entry in entries {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Some(id) = name
            .strip_prefix("v_")
            .and_then(|digits| Some((digits, digits.parse::<u32>().ok()?)))
            .filter(|(digits, id)| id.to_string() == *digits)
            .map(|(_, id)| ViewId(id))
        else {
            continue;
        };
        // `file_type` does not follow a symlink.
        if live.contains(&id) || !entry.file_type()?.is_dir() {
            continue;
        }
        let dir = entry.path();
        crate::cdc::view_log::sweep_epochs(&dir.join("cdc"), None)?;
        for file in std::fs::read_dir(&dir)? {
            let file = file?;
            let Ok(name) = file.file_name().into_string() else {
                continue;
            };
            if name == MANIFEST_CURRENT || is_manifest_tmp(&name) || parse_run_name(&name).is_some()
            {
                remove_regular_file(&file.path())?;
            }
        }
        match std::fs::remove_dir(&dir) {
            Ok(()) => removed = true,
            Err(e) if e.kind() == ErrorKind::DirectoryNotEmpty => {}
            Err(e) => return Err(e.into()),
        }
    }
    if removed {
        sync_dir(&root)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slot(op: u32, role: SlotRole, agg: Option<u32>) -> SlotId {
        SlotId { op, role, agg }
    }

    fn sample() -> ViewManifest {
        let run = |run_id, file_len, row_count| {
            Some(RunRecord {
                run_id,
                file_len,
                row_count,
            })
        };
        ViewManifest {
            partial: HashSet::new(),
            view_id: ViewId(7),
            created_at: 5,
            checkpoint_ts: 9,
            definition: b"def".to_vec(),
            layout: b"plan!".to_vec(),
            slots: vec![
                (slot(1, SlotRole::GroupState, None), run(2, 300, 4)),
                (slot(1, SlotRole::Extremum, Some(1)), None),
                (slot(2, SlotRole::Output, None), run(3, 200, 1)),
            ],
        }
    }

    fn reseal(mut body: Vec<u8>) -> Vec<u8> {
        let len = body.len() as u64 + 4;
        body[8..16].copy_from_slice(&len.to_le_bytes());
        let crc = crc32c(&body);
        body.extend_from_slice(&crc.to_le_bytes());
        body
    }

    /// The layout documented in `docs/STORAGE_FORMAT.md`, byte for byte.
    #[test]
    fn the_manifest_layout_is_fixed() {
        #[rustfmt::skip]
        let mut expected = vec![
            b'F', b'D', b'B', b'V', 1, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0,
            7, 0, 0, 0,
            5, 0, 0, 0, 0, 0, 0, 0,
            9, 0, 0, 0, 0, 0, 0, 0,
            3, 0, 0, 0, 0, 0, 0, 0, b'd', b'e', b'f',
            5, 0, 0, 0, 0, 0, 0, 0, b'p', b'l', b'a', b'n', b'!',
            3, 0, 0, 0,
            1, 0, 0, 0, 5, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0,
            2, 0, 0, 0, 0, 0, 0, 0, 44, 1, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0,
            1, 0, 0, 0, 6, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0,
            2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0,
            3, 0, 0, 0, 0, 0, 0, 0, 200, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
        ];
        expected = reseal(expected);
        let manifest = sample();
        assert_eq!(manifest.encode(), expected);
        assert_eq!(ViewManifest::decode(&expected).unwrap(), manifest);
    }

    #[test]
    fn damaged_manifests_are_rejected() {
        let good = sample().encode();
        for len in 0..good.len() {
            assert!(ViewManifest::decode(&good[..len]).is_err(), "{len} bytes");
        }
        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 0x10;
            assert!(ViewManifest::decode(&bad).is_err(), "byte {at}");
        }
        // The same with a valid length and checksum, so that only the content is wrong.
        let body = &good[..good.len() - 4];
        let definition_len = HEADER_LEN;
        let slots = HEADER_LEN + 8 + 3 + 8 + 5;
        let first = slots + 4;
        let second = first + SLOT_LEN + RUN_LEN;
        let third = second + SLOT_LEN;
        let cases: &[(&str, usize, &[u8])] = &[
            ("creation after checkpoint", 20, &[10]),
            ("descriptor length", definition_len, &[0xff; 8]),
            ("slot count", slots, &[0xff; 4]),
            ("one slot too few", slots, &[2]),
            ("unknown role", first + 4, &[10]),
            ("aggregate without flag", first + 6, &[1]),
            ("flag out of range", second + 5, &[2]),
            ("partial non-LIMIT slot", first + 14, &[1]),
            ("two runs", first + 10, &[2]),
            ("slots out of order", second, &[0]),
            ("no rows", first + SLOT_LEN + 16, &[0]),
            ("run named twice", third + SLOT_LEN, &[2]),
        ];
        for (what, at, bytes) in cases {
            let mut bad = body.to_vec();
            bad[*at..at + bytes.len()].copy_from_slice(bytes);
            assert!(ViewManifest::decode(&reseal(bad)).is_err(), "{what}");
        }
        let mut long = body.to_vec();
        long.push(0);
        assert!(ViewManifest::decode(&reseal(long)).is_err());
        assert!(ViewManifest::decode(&reseal(body.to_vec())).is_ok());
    }

    #[test]
    fn only_exact_names_are_recognized() {
        assert_eq!(parse_run_name("run_12.spine"), Some((12, false)));
        assert_eq!(parse_run_name("run_0.spine.tmp"), Some((0, true)));
        for other in [
            "run_012.spine",
            "run_+1.spine",
            "run_.spine",
            "run_1.run",
            "xrun_1.spine",
        ] {
            assert_eq!(parse_run_name(other), None, "{other}");
        }
        assert!(is_manifest_tmp("manifest.17.tmp"));
        for other in [
            "manifest.tmp",
            "manifest..tmp",
            "manifest.x.tmp",
            MANIFEST_CURRENT,
        ] {
            assert!(!is_manifest_tmp(other), "{other}");
        }
    }

    /// The sweep removes what a crashed DROP left, and nothing that is not its own.
    #[cfg(unix)]
    #[test]
    fn sweeping_dropped_views_leaves_foreign_files_and_links() {
        let root = std::env::temp_dir().join(format!("fdb_view_sweep_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let views = views_root(&root);
        for dir in ["v_1", "v_2", "v_3", "v_04", "other"] {
            std::fs::create_dir_all(views.join(dir)).unwrap();
            std::fs::write(views.join(dir).join("run_1.spine"), b"x").unwrap();
            std::fs::write(views.join(dir).join(MANIFEST_CURRENT), b"x").unwrap();
        }
        std::fs::write(views.join("v_3/keep.me"), b"x").unwrap();
        let outside = root.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("run_1.spine"), b"x").unwrap();
        std::os::unix::fs::symlink(&outside, views.join("v_9")).unwrap();
        sweep_dropped_views(&root, &HashSet::from([ViewId(1)])).unwrap();
        assert!(views.join("v_1/run_1.spine").exists());
        assert!(!views.join("v_2").exists());
        assert!(views.join("v_3/keep.me").exists());
        assert!(!views.join("v_3/run_1.spine").exists());
        assert!(views.join("v_04/run_1.spine").exists());
        assert!(views.join("other/run_1.spine").exists());
        assert!(outside.join("run_1.spine").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
