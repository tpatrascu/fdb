use super::codec::{Buffer, Window};
use super::*;
use crate::private_fs;
use crate::storage::usage::may_use_reserve;
use crate::types::{read_u32, read_u64};

const MAX_MANIFEST: usize = 64 * 1024 * 1024;
const FIXED: usize = 24 + 3 * 8 + 4;
const PER_SEGMENT: usize = 6 * 8;
/// Distance between entries of the in-memory index. A seek skips at most this much plus one
/// commit, reading only headers.
const INDEX_STRIDE: u64 = 64 * 1024;

/// Keep the pathname valid across descriptor eviction until the last read finishes.
pub(super) struct Lease {
    pub path: PathBuf,
    /// Remove the file on drop. Set for files no manifest names (yet or any more).
    unlink: AtomicBool,
    bytes: AtomicU64,
    leased: Arc<AtomicU64>,
}

impl Lease {
    /// A manifest that may already be on disk names the file.
    pub fn keep(&self) {
        self.unlink.store(false, Ordering::Release);
    }

    pub fn retire(&self, bytes: u64) {
        self.bytes.store(bytes, Ordering::Release);
        self.leased.fetch_add(bytes, Ordering::Relaxed);
        self.unlink.store(true, Ordering::Release);
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if *self.unlink.get_mut() {
            let _ = fs::remove_file(&self.path);
            remove_empty_dirs(self.path.parent().unwrap());
        }
        self.leased
            .fetch_sub(*self.bytes.get_mut(), Ordering::Relaxed);
    }
}

/// Remove the directory of an epoch, and the one of the view's output, if nothing is left in it.
/// A live epoch always has its manifest there.
pub(super) fn remove_empty_dirs(epoch: &Path) {
    if fs::remove_dir(epoch).is_ok() {
        let _ = fs::remove_dir(epoch.parent().unwrap());
    }
}

#[derive(Clone)]
pub(super) struct Segment {
    pub file: Arc<Lease>,
    pub first: u64,
    pub last: u64,
    pub commits: u64,
    /// Committed extent. The file can be longer while the next group is staged.
    pub bytes: u64,
    /// Earliest and latest commit wall-clock timestamps (UTC ms) in this segment.
    pub min_wall_time_ms: u64,
    pub max_wall_time_ms: u64,
    /// Timestamp and offset of some commits, always including the first.
    index: Arc<Vec<(u64, u64)>>,
}

impl Segment {
    /// A file that does not exist yet. It is removed unless a manifest is going to name it.
    pub fn new(binding: &Binding, first: u64) -> Self {
        Self {
            file: Arc::new(Lease {
                path: binding.path(first),
                unlink: AtomicBool::new(true),
                bytes: AtomicU64::new(0),
                leased: binding.leased.clone(),
            }),
            first,
            last: 0,
            commits: 0,
            bytes: 0,
            min_wall_time_ms: 0,
            max_wall_time_ms: 0,
            index: Arc::default(),
        }
    }

    pub fn push(&mut self, ts: u64, wall_time_ms: u64, len: u64) {
        if self
            .index
            .last()
            .is_none_or(|e| self.bytes - e.1 >= INDEX_STRIDE)
        {
            Arc::make_mut(&mut self.index).push((ts, self.bytes));
        }
        if self.commits == 0 {
            self.min_wall_time_ms = wall_time_ms;
            self.max_wall_time_ms = wall_time_ms;
        } else {
            self.min_wall_time_ms = self.min_wall_time_ms.min(wall_time_ms);
            self.max_wall_time_ms = self.max_wall_time_ms.max(wall_time_ms);
        }
        self.last = ts;
        self.commits += 1;
        self.bytes += len;
    }

    /// Offset of an indexed commit at or before the first one at `ts` or later.
    pub fn seek(&self, ts: u64) -> u64 {
        let i = self.index.partition_point(|e| e.0 <= ts);
        self.index[i.saturating_sub(1)].1
    }

    pub fn window<'a>(&'a self, binding: &'a Binding, buf: &'a mut Buffer) -> Window<'a> {
        Window {
            binding,
            path: &self.file.path,
            len: self.bytes,
            buf,
        }
    }
}

#[derive(Clone)]
pub(super) struct Manifest {
    pub initial: u64,
    pub floor: u64,
    pub durable: u64,
    pub segments: Vec<Segment>,
}

impl Manifest {
    pub fn bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.bytes).sum()
    }

    /// Memory the segment list and its index use.
    pub fn metadata_bytes(&self) -> usize {
        self.segments
            .iter()
            .map(|s| 256 + 2 * size_of::<(u64, u64)>() * s.index.len())
            .sum()
    }

    pub fn check(&self, slot: &CdcSlot) -> Result<()> {
        if slot.acked_commit_ts + 1 < self.floor {
            return Err(Error::CdcSlotExpired {
                slot: slot.name.clone(),
                requested_ts: slot.acked_commit_ts + 1,
                min_available_ts: self.floor,
            });
        }
        if slot.acked_commit_ts > self.durable {
            return Err(Error::CdcInvalidSubscription(
                "view start beyond durable output".into(),
            ));
        }
        Ok(())
    }
}

impl Binding {
    /// Atomically replace the manifest. After an error either version can be on disk.
    /// Publishing the same one again is harmless and settles that.
    pub(super) fn publish(&self, m: &Manifest) -> Result<()> {
        let len = FIXED + PER_SEGMENT * m.segments.len() + 4;
        if len > MAX_MANIFEST {
            return Err(Error::Unsupported("view output manifest too large".into()));
        }
        let _charge = self.charge(len)?;
        let mut v = Vec::with_capacity(len);
        v.extend(self.identity(b"FVDM"));
        for cut in [m.initial, m.floor, m.durable] {
            v.extend(cut.to_le_bytes());
        }
        v.extend((m.segments.len() as u32).to_le_bytes());
        for s in &m.segments {
            for n in [
                s.first,
                s.last,
                s.commits,
                s.bytes,
                s.min_wall_time_ms,
                s.max_wall_time_ms,
            ] {
                v.extend(n.to_le_bytes());
            }
        }
        v.extend(crc32c(&v).to_le_bytes());
        let tmp = self.dir.join("manifest.tmp");
        reached(&self.dir, Step::ManifestWrite)?;
        // It is small, and after an acknowledgement it makes room.
        let _reserve = may_use_reserve();
        let _growth = self.pool.grow_view_file(v.len() as u64)?;
        self.pool.with_permit(|| {
            let mut f = private_fs::create(&tmp)?;
            private_fs::keep_mode(&f, self.current())?;
            f.write_all(&v)?;
            f.sync_all()?;
            Ok(())
        })?;
        reached(&self.dir, Step::ManifestRename)?;
        fs::rename(tmp, self.current())?;
        reached(&self.dir, Step::ManifestDirSync)?;
        sync_dir(&self.dir)
    }

    /// Read the manifest and verify every commit it names. `decode` also decodes the blocks,
    /// which a reader does before delivery in any case.
    pub(super) fn load(&self, decode: bool) -> Result<Manifest> {
        let path = self.current();
        let bad = |reason: &str| corrupt(&path, 0, reason);
        let len = regular_len(&path)?;
        if !((FIXED + 4) as u64..=MAX_MANIFEST as u64).contains(&len) {
            return Err(bad("invalid output manifest extent"));
        }
        let _charge = self.charge(len as usize)?;
        let bytes = self.pool.with_permit(|| Ok(fs::read(&path)?))?;
        if bytes.len() as u64 != len
            || !bytes.starts_with(&self.identity(b"FVDM"))
            || crc32c(&bytes[..bytes.len() - 4]).to_le_bytes() != bytes[bytes.len() - 4..]
        {
            return Err(bad("view output manifest identity or checksum mismatch"));
        }
        let mut cur = &bytes[24..bytes.len() - 4];
        let initial = read_u64(&mut cur)?;
        let floor = read_u64(&mut cur)?;
        let durable = read_u64(&mut cur)?;
        let count = read_u32(&mut cur)? as usize;
        if initial > durable || durable == u64::MAX || floor <= initial || floor > durable + 1 {
            return Err(bad("invalid view output cuts"));
        }
        if cur.len() != count * PER_SEGMENT {
            return Err(bad("invalid view segment count"));
        }
        let mut index = self.charge(count * 256)?;
        let mut segments = Vec::with_capacity(count);
        let mut last = floor - 1;
        let mut total = 0u64;
        let mut buf = Buffer::default();
        for _ in 0..count {
            let first = read_u64(&mut cur)?;
            let end = read_u64(&mut cur)?;
            let commits = read_u64(&mut cur)?;
            let extent = read_u64(&mut cur)?;
            let min_wall_time_ms = read_u64(&mut cur)?;
            let max_wall_time_ms = read_u64(&mut cur)?;
            if first <= last
                || end < first
                || end > durable
                || commits == 0
                || min_wall_time_ms > max_wall_time_ms
            {
                return Err(bad("unordered view segment"));
            }
            total = total
                .checked_add(extent)
                .ok_or_else(|| bad("view output size overflow"))?;
            let mut seg = Segment::new(self, first);
            seg.file.keep();
            if regular_len(&seg.file.path)? < extent {
                return Err(corrupt(&seg.file.path, 0, "missing committed output"));
            }
            let file = seg.file.clone();
            let mut window = Window {
                binding: self,
                path: &file.path,
                len: extent,
                buf: &mut buf,
            };
            while seg.bytes < extent {
                let hdr = window.header(seg.bytes)?;
                if hdr.ts <= last || (seg.commits == 0 && hdr.ts != first) {
                    return Err(corrupt(&file.path, seg.bytes, "unordered view commit"));
                }
                let mut ignore = |_| Ok(());
                window.commit(seg.bytes, if decode { Some(&mut ignore) } else { None })?;
                seg.push(hdr.ts, hdr.wall_time_ms, hdr.total);
                last = hdr.ts;
            }
            if seg.last != end
                || seg.commits != commits
                || seg.min_wall_time_ms != min_wall_time_ms
                || seg.max_wall_time_ms != max_wall_time_ms
            {
                return Err(corrupt(
                    &file.path,
                    0,
                    "view segment does not match its manifest",
                ));
            }
            buf.clear();
            segments.push(seg);
            index.try_grow(32 * segments.last().unwrap().index.len())?;
        }
        Ok(Manifest {
            initial,
            floor,
            durable,
            segments,
        })
    }
}

fn regular_len(path: &Path) -> Result<u64> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(meta.len()),
        Ok(_) => Err(corrupt(path, 0, "expected regular file")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(corrupt(path, 0, e)),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn sweep_segments(dir: &Path, keep: &[Segment]) -> Result<()> {
    let names: std::collections::HashSet<_> = keep.iter().map(|s| &s.file.path).collect();
    for file in fs::read_dir(dir)? {
        let file = file?;
        if !file.file_type()?.is_file() || names.contains(&file.path()) {
            continue;
        }
        let name = file.file_name();
        let name = name.to_string_lossy();
        if name == "manifest.tmp"
            || name
                .strip_prefix("seg_")
                .and_then(|n| n.strip_suffix(".vclog"))
                .and_then(|n| n.parse::<u64>().ok())
                .is_some_and(|id| name == format!("seg_{id}.vclog"))
        {
            fs::remove_file(file.path())?;
        }
    }
    Ok(())
}

/// Delete the files of every epoch but `keep`. Only while the database opens, when nothing can
/// still read from one.
pub(crate) fn sweep_epochs(root: &Path, keep: Option<u64>) -> Result<()> {
    if !root.try_exists()? {
        return Ok(());
    }
    if !root.symlink_metadata()?.is_dir() {
        return Err(corrupt(root, 0, "invalid output directory"));
    }
    for file in fs::read_dir(root)? {
        let file = file?;
        let name = file.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|n| n.strip_prefix("e_"))
            .and_then(|n| n.parse::<u64>().ok())
        else {
            continue;
        };
        if Some(id) == keep
            || !file.file_type()?.is_dir()
            || name.to_string_lossy() != format!("e_{id}")
        {
            continue;
        }
        sweep_segments(&file.path(), &[])?;
        let manifest = file.path().join("manifest.current");
        if manifest.is_file() {
            fs::remove_file(manifest)?;
        }
        let _ = fs::remove_dir(file.path());
    }
    if keep.is_none() {
        let _ = fs::remove_dir(root);
    }
    Ok(())
}

/// Offline verification for pax-inspect. Returns (floor, durable) in slot order, or None
/// for base and expired slots. Never repairs a tail or promotes staging files.
pub fn verify(db_dir: &Path, slots: &[CdcSlot]) -> Result<Vec<Option<(u64, u64)>>> {
    let mut epochs = std::collections::BTreeMap::<_, Vec<usize>>::new();
    for (i, slot) in slots.iter().enumerate() {
        if let Some(epoch) = slot.view_epoch
            && slot.expired_at.is_none()
        {
            let id = slot
                .view_id()
                .ok_or_else(|| Error::CdcInvalidSubscription("expected a view slot".into()))?;
            epochs.entry((id, epoch)).or_default().push(i);
        }
    }

    // Drop each manifest and its segment indexes before decoding the next epoch.
    let mut cuts = vec![None; slots.len()];
    for ((id, _), indices) in epochs {
        let first = &slots[indices[0]];
        let b = Binding::new(
            &db_dir.join(format!("views/v_{}/cdc", id.0)),
            first,
            Arc::new(MemoryManager::new(1024 * 1024 * 1024, 0.8)),
            RunFdPool::global().clone(),
        );
        let m = b.load(true)?;
        for i in indices {
            let slot = &slots[i];
            if slot.definition != first.definition || slot.schemas != first.schemas {
                return Err(corrupt(&b.current(), 0, "inconsistent view slot binding"));
            }
            m.check(slot)?;
            cuts[i] = Some((m.floor, m.durable));
        }
    }
    Ok(cuts)
}
