//! Append-only `.clog` segment writer, reader, sparse timestamp index, and crash sanitizer.
//!
//! Binary layout (Format v1):
//! ```text
//!   Segment Header (32 B):
//!     [0..4]   magic: "FDBC"
//!     [4..8]   version: u32 (1)
//!     [8..16]  seg_id: u64
//!     [16..24] first_commit_ts: u64
//!     [24..28] reserved: u32 (0)
//!     [28..32] header_crc32c: u32 (CRC32C over [0..28])
//!
//!   Frames (repeated from offset 32..data_end_offset):
//!     [0..4]   frame_magic: "CFRM"
//!     [4..8]   frame_crc32c: u32 (CRC32C over [8 .. 36 + payload_len])
//!     [8..16]  commit_ts: u64
//!     [16..24] txn_id: u64
//!     [24..32] wall_time_ms: u64
//!     [32..36] payload_len: u32
//!     [36..]   payload: [u8; payload_len]
//!
//!   Sealed Trailer (written only when segment is sealed/rotated):
//!     Sparse Index at `index_offset`:
//!       [0..4]   magic: "CIDX"
//!       [4..8]   entry_count: u32
//!       [8..]    entries: [(commit_ts: u64, file_offset: u64); entry_count]
//!     Footer (36 B at EOF):
//!       [0..8]   index_offset: u64
//!       [8..16]  min_commit_ts: u64
//!       [16..24] max_commit_ts: u64
//!       [24..28] frame_count: u32
//!       [28..32] magic: "FDBC"
//!       [32..36] footer_crc32c: u32 (CRC32C over [0..32])
//! ```

use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::cdc::codec::{frame_table_bytes, merge_table_bytes};
use crate::checksum::{crc32c, crc32c_update};
use crate::error::{Error, Result};
use crate::storage::syncs::{Syncs, copy_bytes};
use crate::types::{TableId, TxnId};

pub const SEGMENT_MAGIC: [u8; 4] = *b"FDBC";
pub const SEGMENT_VERSION: u32 = 1;
pub const SEGMENT_HEADER_LEN: u64 = 32;

pub const FRAME_MAGIC: [u8; 4] = *b"CFRM";
pub const FRAME_HEADER_LEN: usize = 36;

pub const INDEX_MAGIC: [u8; 4] = *b"CIDX";
pub const FOOTER_LEN: u64 = 36;

/// Sample sparse timestamp index roughly every 64 KiB of frame data.
pub const SPARSE_INDEX_STRIDE_BYTES: u64 = 64 * 1024;

/// Maximum sane single CDC frame payload (256 MiB) to defend against corrupt length headers.
///
/// This is also the hard per-transaction `.clog` frame ceiling, enforced *before* a commit
/// reaches the WAL (see `CdcConfig::max_txn_frame_bytes`) so an oversized transaction fails
/// cleanly instead of committing durably with no recoverable CDC frame.
pub const MAX_FRAME_PAYLOAD_LEN: usize = 256 * 1024 * 1024;

pub fn segment_filename(seg_id: u64) -> String {
    format!("seg_{seg_id:016}.clog")
}

/// Inverse of [`segment_filename`]: accept `seg_<16 zero-padded decimal digits>.clog` and
/// nothing else.
///
/// The digit test is explicit because `str::parse::<u64>` tolerates a leading `+`, so
/// `seg_+000000000000001.clog` used to be accepted as segment 1 (F-034) -- a second, distinct
/// filename for a `seg_id` the directory already owns, which the orphan sweep and GC would then
/// disagree about. Sixteen ASCII digits cannot overflow `u64` (`u64::MAX` has 20), so the parse
/// below cannot fail once the shape check passes.
pub fn parse_segment_filename(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("seg_")?;
    let digits = rest.strip_suffix(".clog")?;
    if digits.len() != 16 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok()
}

/// A raw decoded frame from a `.clog` segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawCdcFrame {
    pub commit_ts: u64,
    pub txn_id: TxnId,
    pub wall_time_ms: u64,
    pub payload: Vec<u8>,
}

/// Summary returned by [`sanitize_active_segment`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SanitizedSegment {
    pub seg_id: u64,
    pub min_commit_ts: u64,
    pub max_commit_ts: u64,
    pub min_wall_time_ms: u64,
    pub max_wall_time_ms: u64,
    pub data_end_offset: u64,
    pub byte_len: u64,
    pub frame_count: u32,
    pub sealed: bool,
    pub table_bytes: Vec<(TableId, u64)>,
}

fn encode_segment_header(seg_id: u64, first_commit_ts: u64) -> [u8; SEGMENT_HEADER_LEN as usize] {
    let mut hdr = [0u8; SEGMENT_HEADER_LEN as usize];
    hdr[0..4].copy_from_slice(&SEGMENT_MAGIC);
    hdr[4..8].copy_from_slice(&SEGMENT_VERSION.to_le_bytes());
    hdr[8..16].copy_from_slice(&seg_id.to_le_bytes());
    hdr[16..24].copy_from_slice(&first_commit_ts.to_le_bytes());
    // [24..28] reserved = 0
    let crc = crc32c(&hdr[0..28]);
    hdr[28..32].copy_from_slice(&crc.to_le_bytes());
    hdr
}

fn decode_segment_header(
    hdr: &[u8; SEGMENT_HEADER_LEN as usize],
    path: &Path,
) -> Result<(u64, u64)> {
    if hdr[0..4] != SEGMENT_MAGIC {
        return Err(Error::CdcCorrupt {
            path: path.to_path_buf(),
            offset: 0,
            reason: "invalid segment magic".into(),
        });
    }
    let version = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
    if version != SEGMENT_VERSION {
        return Err(Error::UnsupportedFormatVersion {
            found: version,
            expected: SEGMENT_VERSION,
        });
    }
    let expected_crc = u32::from_le_bytes(hdr[28..32].try_into().unwrap());
    let actual_crc = crc32c(&hdr[0..28]);
    if actual_crc != expected_crc {
        return Err(Error::CdcCorrupt {
            path: path.to_path_buf(),
            offset: 0,
            reason: format!(
                "segment header CRC32C mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"
            ),
        });
    }
    let seg_id = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
    let first_commit_ts = u64::from_le_bytes(hdr[16..24].try_into().unwrap());
    Ok((seg_id, first_commit_ts))
}

/// Append-only writer for the currently active `.clog` segment.
pub struct SegmentWriter {
    path: PathBuf,
    file: File,
    seg_id: u64,
    write_offset: u64,
    min_commit_ts: u64,
    max_commit_ts: u64,
    min_wall_time_ms: u64,
    max_wall_time_ms: u64,
    frame_count: u32,
    sparse_index: Vec<(u64, u64)>,
    last_indexed_offset: u64,
    /// Set by any failed `write_all` / `sync_data`. A partial `write_all` persists N bytes and
    /// advances the OS file cursor while `write_offset` stays stale by N, so every later append
    /// would land at the wrong offset and `CdcLog` would record a `data_end_offset` the file
    /// never agrees with. Once poisoned the writer refuses all further writes; only reopening
    /// the database (which re-sanitizes the segment) resumes appends.
    poisoned: bool,
    /// Set once the sparse index + footer have been written. Sealing used to consume `self`;
    /// it now takes `&mut self` so a failure leaves the writer (and the manifest meta) intact,
    /// and this flag preserves the "no appends after sealing" invariant the move gave for free.
    sealed: bool,
    syncs: Arc<Syncs>,
}

impl SegmentWriter {
    /// Share what is known about failed syncs with the other files of a database.
    pub(super) fn with_syncs(mut self, syncs: &Arc<Syncs>) -> Self {
        self.syncs = Arc::clone(syncs);
        self
    }

    /// Create a new `.clog` segment file, write and sync its 32-byte header.
    pub fn create(path: PathBuf, seg_id: u64, first_commit_ts: u64) -> Result<Self> {
        let mut file = crate::private_fs::create(&path)?;
        let hdr = encode_segment_header(seg_id, first_commit_ts);
        file.write_all(&hdr)?;
        file.sync_data()?;
        Ok(Self {
            path,
            file,
            seg_id,
            write_offset: SEGMENT_HEADER_LEN,
            min_commit_ts: 0,
            max_commit_ts: 0,
            min_wall_time_ms: 0,
            max_wall_time_ms: 0,
            frame_count: 0,
            sparse_index: Vec::new(),
            last_indexed_offset: 0,
            poisoned: false,
            sealed: false,
            syncs: Arc::default(),
        })
    }

    /// Reopen an already-sanitized active `.clog` segment for appending.
    pub fn open_existing(path: PathBuf, info: SanitizedSegment) -> Result<Self> {
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        // Rebuild sparse index entries for existing frames so sealing later has a full index.
        let mut sparse_index = Vec::new();
        let mut last_indexed_offset = 0u64;
        let mut pos = SEGMENT_HEADER_LEN;
        file.seek(SeekFrom::Start(pos))?;
        let mut fhdr = [0u8; FRAME_HEADER_LEN];
        while pos < info.data_end_offset {
            file.read_exact(&mut fhdr)?;
            let commit_ts = u64::from_le_bytes(fhdr[8..16].try_into().unwrap());
            let payload_len = u32::from_le_bytes(fhdr[32..36].try_into().unwrap()) as u64;
            if sparse_index.is_empty()
                || pos.saturating_sub(last_indexed_offset) >= SPARSE_INDEX_STRIDE_BYTES
            {
                sparse_index.push((commit_ts, pos));
                last_indexed_offset = pos;
            }
            pos += FRAME_HEADER_LEN as u64 + payload_len;
            file.seek(SeekFrom::Start(pos))?;
        }
        file.seek(SeekFrom::Start(info.data_end_offset))?;
        Ok(Self {
            path,
            file,
            seg_id: info.seg_id,
            write_offset: info.data_end_offset,
            min_commit_ts: info.min_commit_ts,
            max_commit_ts: info.max_commit_ts,
            min_wall_time_ms: info.min_wall_time_ms,
            max_wall_time_ms: info.max_wall_time_ms,
            frame_count: info.frame_count,
            sparse_index,
            last_indexed_offset,
            poisoned: false,
            sealed: false,
            syncs: Arc::default(),
        })
    }

    #[inline]
    pub fn seg_id(&self) -> u64 {
        self.seg_id
    }

    #[inline]
    pub fn write_offset(&self) -> u64 {
        self.write_offset
    }

    #[inline]
    pub fn min_commit_ts(&self) -> u64 {
        self.min_commit_ts
    }

    #[inline]
    pub fn max_commit_ts(&self) -> u64 {
        self.max_commit_ts
    }

    #[inline]
    pub fn min_wall_time_ms(&self) -> u64 {
        self.min_wall_time_ms
    }

    #[inline]
    pub fn max_wall_time_ms(&self) -> u64 {
        self.max_wall_time_ms
    }

    #[inline]
    pub fn frame_count(&self) -> u32 {
        self.frame_count
    }

    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Mark the writer unusable and discard any bytes written past the last known-good
    /// `write_offset`, so the file length again matches what the manifest records.
    ///
    /// Secondary errors from this recovery attempt are deliberately ignored: the original write
    /// failure is the one worth reporting, and the `poisoned` flag already prevents any later
    /// append from trusting the file.
    fn poison_and_discard_partial_write(&mut self) {
        self.poisoned = true;
        if self.file.set_len(self.write_offset).is_ok() {
            let _ = self.file.sync_data();
        }
    }

    /// Reject a write on a writer that can no longer be trusted to append at `write_offset`.
    fn refuse_write(&self, reason: &str) -> Error {
        Error::CdcCorrupt {
            path: self.path.clone(),
            offset: self.write_offset,
            reason: reason.to_string(),
        }
    }

    /// Append a committed frame to the active segment (does not `fdatasync` unless caller invokes `sync_data`).
    pub fn append_frame(
        &mut self,
        commit_ts: u64,
        txn_id: TxnId,
        wall_time_ms: u64,
        payload: &[u8],
    ) -> Result<u64> {
        if self.poisoned {
            return Err(self.refuse_write(
                "CDC segment writer is poisoned by an earlier failed write; reopen the database \
                 to re-sanitize the segment before appending again",
            ));
        }
        if self.sealed {
            return Err(self.refuse_write("CDC segment is already sealed and cannot be appended"));
        }
        if self.frame_count > 0 && commit_ts <= self.max_commit_ts {
            return Err(Error::CdcCorrupt {
                path: self.path.clone(),
                offset: self.write_offset,
                reason: format!(
                    "non-monotonic commit_ts {commit_ts} <= {}",
                    self.max_commit_ts
                ),
            });
        }
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| Error::Unsupported("CDC frame payload exceeds u32::MAX".into()))?;
        if payload.len() > MAX_FRAME_PAYLOAD_LEN {
            return Err(Error::Unsupported(format!(
                "CDC frame payload {} exceeds max {}",
                payload.len(),
                MAX_FRAME_PAYLOAD_LEN
            )));
        }

        let mut buf = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
        buf.extend_from_slice(&FRAME_MAGIC);
        buf.extend_from_slice(&0u32.to_le_bytes()); // crc placeholder
        buf.extend_from_slice(&commit_ts.to_le_bytes());
        buf.extend_from_slice(&txn_id.0.to_le_bytes());
        buf.extend_from_slice(&wall_time_ms.to_le_bytes());
        buf.extend_from_slice(&payload_len.to_le_bytes());
        buf.extend_from_slice(payload);
        let crc = crc32c(&buf[8..]);
        buf[4..8].copy_from_slice(&crc.to_le_bytes());

        let frame_offset = self.write_offset;
        if let Err(err) = self.file.write_all(&buf) {
            // A partial write (ENOSPC/EIO) has already persisted some prefix of `buf` and moved
            // the file cursor; roll the file back to `write_offset` so the manifest stays true.
            self.poison_and_discard_partial_write();
            return Err(err.into());
        }

        if self.sparse_index.is_empty()
            || frame_offset.saturating_sub(self.last_indexed_offset) >= SPARSE_INDEX_STRIDE_BYTES
        {
            self.sparse_index.push((commit_ts, frame_offset));
            self.last_indexed_offset = frame_offset;
        }
        if self.frame_count == 0 {
            self.min_commit_ts = commit_ts;
            self.min_wall_time_ms = wall_time_ms;
        }
        self.max_commit_ts = commit_ts;
        self.max_wall_time_ms = self.max_wall_time_ms.max(wall_time_ms);
        self.frame_count = self
            .frame_count
            .checked_add(1)
            .ok_or_else(|| Error::Unsupported("segment frame_count overflow".into()))?;
        self.write_offset += buf.len() as u64;
        Ok(self.write_offset)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// `fdatasync` the segment. Takes `&mut self` so a failure can poison the writer: an
    /// unreported durability failure must not be followed by appends at a trusted offset.
    /// It is final, because another `fdatasync` would succeed without writing anything.
    pub fn sync_data(&mut self) -> Result<()> {
        let synced = self.syncs.run("a CDC segment", || self.file.sync_data());
        self.poisoned |= synced.is_err();
        synced
    }

    /// Seal the segment by appending the sparse timestamp index + checksummed footer and `sync_data`.
    /// Returns `(data_end_offset, total_byte_len)`.
    ///
    /// Takes `&mut self` rather than consuming the writer: sealing can fail after the segment's
    /// manifest meta still says `sealed = false`, and losing the writer there would make the
    /// next append push a *second* unsealed segment, permanently stalling retention GC.
    /// How much sealing adds to the file.
    pub(crate) fn seal_bytes(&self) -> u64 {
        8 + 16 * self.sparse_index.len() as u64 + FOOTER_LEN
    }

    pub fn seal_and_sync(&mut self) -> Result<(u64, u64)> {
        if self.poisoned {
            return Err(self.refuse_write(
                "CDC segment writer is poisoned by an earlier failed write; reopen the database \
                 to re-sanitize the segment before sealing it",
            ));
        }
        if self.sealed {
            return Err(self.refuse_write("CDC segment is already sealed"));
        }
        let index_offset = self.write_offset;
        let entry_count = u32::try_from(self.sparse_index.len())
            .map_err(|_| Error::Unsupported("sparse index count exceeds u32::MAX".into()))?;

        let mut trailer =
            Vec::with_capacity(8 + self.sparse_index.len() * 16 + FOOTER_LEN as usize);
        trailer.extend_from_slice(&INDEX_MAGIC);
        trailer.extend_from_slice(&entry_count.to_le_bytes());
        for &(ts, off) in &self.sparse_index {
            trailer.extend_from_slice(&ts.to_le_bytes());
            trailer.extend_from_slice(&off.to_le_bytes());
        }

        let footer_start = trailer.len();
        trailer.extend_from_slice(&index_offset.to_le_bytes());
        trailer.extend_from_slice(&self.min_commit_ts.to_le_bytes());
        trailer.extend_from_slice(&self.max_commit_ts.to_le_bytes());
        trailer.extend_from_slice(&self.frame_count.to_le_bytes());
        trailer.extend_from_slice(&SEGMENT_MAGIC);
        let footer_crc = crc32c(&trailer[footer_start..footer_start + 32]);
        trailer.extend_from_slice(&footer_crc.to_le_bytes());

        if let Err(err) = self.file.write_all(&trailer) {
            self.poison_and_discard_partial_write();
            return Err(err.into());
        }
        self.sync_data()?;
        self.sealed = true;
        let total_len = index_offset + trailer.len() as u64;
        Ok((index_offset, total_len))
    }
}

/// Scan an active `.clog` segment during crash recovery, verifying every frame's magic,
/// CRC32C, and strictly increasing `commit_ts`. Truncates any torn or corrupt tail bytes
/// and syncs the file. Also detects cleanly sealed segments whose manifest update raced
/// with a crash.
pub fn sanitize_active_segment(
    path: &Path,
    expected_seg_id: u64,
    prev_max_commit_ts: u64,
) -> Result<SanitizedSegment> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let file_len = file.metadata()?.len();
    if file_len < SEGMENT_HEADER_LEN {
        return Err(Error::CdcCorrupt {
            path: path.to_path_buf(),
            offset: 0,
            reason: format!("segment shorter than header ({file_len} < {SEGMENT_HEADER_LEN})"),
        });
    }

    let mut hdr = [0u8; SEGMENT_HEADER_LEN as usize];
    file.read_exact(&mut hdr)?;
    let (seg_id, _first_ts) = decode_segment_header(&hdr, path)?;
    if seg_id != expected_seg_id {
        return Err(Error::CdcCorrupt {
            path: path.to_path_buf(),
            offset: 8,
            reason: format!("segment id mismatch: expected {expected_seg_id}, got {seg_id}"),
        });
    }

    let mut pos = SEGMENT_HEADER_LEN;
    let mut min_ts = 0u64;
    let mut max_ts = 0u64;
    let mut min_wall_time_ms = 0u64;
    let mut max_wall_time_ms = 0u64;
    let mut last_ts = prev_max_commit_ts;
    let mut frame_count = 0u32;
    let mut table_bytes: Vec<(TableId, u64)> = Vec::new();

    while pos < file_len {
        let remaining = file_len - pos;
        if remaining >= 4 {
            file.seek(SeekFrom::Start(pos))?;
            let mut magic = [0u8; 4];
            file.read_exact(&mut magic)?;
            if magic == INDEX_MAGIC {
                // Check if this segment was cleanly sealed right before a crash!
                if verify_sealed_trailer(&mut file, pos, file_len, min_ts, max_ts, frame_count)? {
                    return Ok(SanitizedSegment {
                        seg_id,
                        min_commit_ts: min_ts,
                        max_commit_ts: max_ts,
                        min_wall_time_ms,
                        max_wall_time_ms,
                        data_end_offset: pos,
                        byte_len: file_len,
                        frame_count,
                        sealed: true,
                        table_bytes,
                    });
                }
                // Torn trailer -> truncate back to last valid frame end.
                break;
            }
            if magic != FRAME_MAGIC {
                // Torn/corrupt tail frame -> truncate at `pos`.
                break;
            }
        } else {
            break;
        }

        if remaining < FRAME_HEADER_LEN as u64 {
            break;
        }
        file.seek(SeekFrom::Start(pos))?;
        let mut fhdr = [0u8; FRAME_HEADER_LEN];
        file.read_exact(&mut fhdr)?;
        let expected_crc = u32::from_le_bytes(fhdr[4..8].try_into().unwrap());
        let commit_ts = u64::from_le_bytes(fhdr[8..16].try_into().unwrap());
        let wall_time_ms = u64::from_le_bytes(fhdr[24..32].try_into().unwrap());
        let payload_len = u32::from_le_bytes(fhdr[32..36].try_into().unwrap()) as usize;
        if payload_len > MAX_FRAME_PAYLOAD_LEN
            || (FRAME_HEADER_LEN as u64 + payload_len as u64) > remaining
        {
            break;
        }
        let mut payload = vec![0u8; payload_len];
        file.read_exact(&mut payload)?;

        let mut check_buf = Vec::with_capacity(FRAME_HEADER_LEN - 8 + payload_len);
        check_buf.extend_from_slice(&fhdr[8..]);
        check_buf.extend_from_slice(&payload);
        let actual_crc = crc32c(&check_buf);
        if actual_crc != expected_crc {
            break;
        }
        if commit_ts <= last_ts {
            break;
        }

        if frame_count == 0 {
            min_ts = commit_ts;
            min_wall_time_ms = wall_time_ms;
        }
        max_ts = commit_ts;
        max_wall_time_ms = max_wall_time_ms.max(wall_time_ms);
        last_ts = commit_ts;
        frame_count += 1;
        if let Ok(tb) = frame_table_bytes(&payload) {
            merge_table_bytes(&mut table_bytes, &tb);
        }
        pos += FRAME_HEADER_LEN as u64 + payload_len as u64;
    }

    if pos < file_len {
        file.set_len(pos)?;
        file.sync_data()?;
    }

    Ok(SanitizedSegment {
        seg_id,
        min_commit_ts: min_ts,
        max_commit_ts: max_ts,
        min_wall_time_ms,
        max_wall_time_ms,
        data_end_offset: pos,
        byte_len: pos,
        frame_count,
        sealed: false,
        table_bytes,
    })
}

/// Write what a segment has after the frames up to `saved` once more, and sync it. If a sync has
/// failed before the crash, only the page cache may have it, see [`Syncs`].
pub(super) fn save_segment(path: &Path, info: &SanitizedSegment, saved: u64) -> Result<()> {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut start = SEGMENT_HEADER_LEN;
    let mut reader = BufReader::new(&file);
    reader.seek(SeekFrom::Start(start))?;
    let mut hdr = [0u8; FRAME_HEADER_LEN];
    while start < info.data_end_offset {
        reader.read_exact(&mut hdr)?;
        if u64::from_le_bytes(hdr[8..16].try_into().unwrap()) > saved {
            break;
        }
        let payload_len = u32::from_le_bytes(hdr[32..36].try_into().unwrap());
        reader.seek_relative(payload_len.into())?;
        start += FRAME_HEADER_LEN as u64 + u64::from(payload_len);
    }
    if start == info.byte_len {
        return Ok(());
    }
    copy_bytes(&file, &file, start..info.byte_len)?;
    file.sync_data()?;
    Ok(())
}

/// Describe the prefix of an already verified segment that holds only frames at or below
/// `through`, as an unsealed segment. Read-only: the caller truncates the file with
/// [`truncate_segment`] once its manifest agrees.
pub(super) fn segment_prefix_through(
    path: &Path,
    seg_id: u64,
    data_end_offset: u64,
    through: u64,
) -> Result<SanitizedSegment> {
    let mut file = File::open(path)?;
    let mut info = SanitizedSegment {
        seg_id,
        min_commit_ts: 0,
        max_commit_ts: 0,
        min_wall_time_ms: 0,
        max_wall_time_ms: 0,
        data_end_offset: SEGMENT_HEADER_LEN,
        byte_len: SEGMENT_HEADER_LEN,
        frame_count: 0,
        sealed: false,
        table_bytes: Vec::new(),
    };
    let mut hdr = [0u8; FRAME_HEADER_LEN];
    while info.data_end_offset < data_end_offset {
        let pos = info.data_end_offset;
        file.seek(SeekFrom::Start(pos))?;
        file.read_exact(&mut hdr)?;
        let commit_ts = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        let wall_time_ms = u64::from_le_bytes(hdr[24..32].try_into().unwrap());
        let payload_len = u32::from_le_bytes(hdr[32..36].try_into().unwrap()) as u64;
        let end = pos + FRAME_HEADER_LEN as u64 + payload_len;
        if hdr[0..4] != FRAME_MAGIC || end > data_end_offset {
            return Err(Error::CdcCorrupt {
                path: path.to_path_buf(),
                offset: pos,
                reason: "invalid frame header inside the verified data range".into(),
            });
        }
        if commit_ts > through {
            break;
        }
        let mut payload = vec![0u8; payload_len as usize];
        file.read_exact(&mut payload)?;
        if info.frame_count == 0 {
            info.min_commit_ts = commit_ts;
            info.min_wall_time_ms = wall_time_ms;
        }
        info.max_commit_ts = commit_ts;
        info.max_wall_time_ms = info.max_wall_time_ms.max(wall_time_ms);
        info.frame_count += 1;
        if let Ok(tb) = frame_table_bytes(&payload) {
            merge_table_bytes(&mut info.table_bytes, &tb);
        }
        info.data_end_offset = end;
        info.byte_len = end;
    }
    Ok(info)
}

/// Durably cut a segment file to `len` bytes.
pub(super) fn truncate_segment(path: &Path, len: u64) -> Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_data()?;
    Ok(())
}

/// Read-only probe: does `path` *provably* hold no valid CDC frame at all?
///
/// `CdcLog::open`'s orphan sweep may only unlink an unreferenced `.clog` file it can prove is
/// not live data (F-006: a missing `manifest.current` used to make the sweep delete the entire
/// CDC history). This answers `true` only when the file is shorter than the 32-byte segment
/// header, holds nothing but a header, or the bytes at the header boundary are not a valid,
/// CRC32C-checked first frame -- an append-only segment with a broken *first* frame has no
/// readable frame at all.
///
/// Deliberately conservative in two ways: any read failure answers `false` (a file we cannot
/// inspect is never treated as empty), and the segment header's own validity is ignored, so a
/// torn header in front of intact frames never makes a file look deletable. Never writes to or
/// truncates the file.
pub fn segment_has_no_valid_frame(path: &Path) -> bool {
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let Ok(meta) = file.metadata() else {
        return false;
    };
    let file_len = meta.len();
    if file_len < SEGMENT_HEADER_LEN + FRAME_HEADER_LEN as u64 {
        return true;
    }
    if file.seek(SeekFrom::Start(SEGMENT_HEADER_LEN)).is_err() {
        return false;
    }
    let mut fhdr = [0u8; FRAME_HEADER_LEN];
    if file.read_exact(&mut fhdr).is_err() {
        return false;
    }
    if fhdr[0..4] != FRAME_MAGIC {
        return true;
    }
    let expected_crc = u32::from_le_bytes(fhdr[4..8].try_into().unwrap());
    let payload_len = u32::from_le_bytes(fhdr[32..36].try_into().unwrap()) as usize;
    if payload_len > MAX_FRAME_PAYLOAD_LEN
        || SEGMENT_HEADER_LEN + FRAME_HEADER_LEN as u64 + payload_len as u64 > file_len
    {
        return true;
    }
    let mut payload = vec![0u8; payload_len];
    if file.read_exact(&mut payload).is_err() {
        return false;
    }
    let mut check_buf = Vec::with_capacity(FRAME_HEADER_LEN - 8 + payload_len);
    check_buf.extend_from_slice(&fhdr[8..]);
    check_buf.extend_from_slice(&payload);
    crc32c(&check_buf) != expected_crc
}

fn verify_sealed_trailer(
    file: &mut File,
    index_offset: u64,
    file_len: u64,
    min_ts: u64,
    max_ts: u64,
    frame_count: u32,
) -> Result<bool> {
    // Checked throughout: `index_offset` comes straight off disk, so a crafted value near
    // `u64::MAX` must not wrap into a bound check that passes. The CRC below gates this, but a
    // bound check is not allowed to depend on a checksum holding.
    let Some(min_len) = index_offset.checked_add(8 + FOOTER_LEN) else {
        return Ok(false);
    };
    if file_len < min_len {
        return Ok(false);
    }
    file.seek(SeekFrom::Start(index_offset))?;
    let mut ihdr = [0u8; 8];
    file.read_exact(&mut ihdr)?;
    if ihdr[0..4] != INDEX_MAGIC {
        return Ok(false);
    }
    let entry_count = u32::from_le_bytes(ihdr[4..8].try_into().unwrap()) as u64;
    let expected_footer_pos = index_offset
        .checked_add(8)
        .and_then(|v| v.checked_add(entry_count.checked_mul(16)?));
    if expected_footer_pos != Some(file_len - FOOTER_LEN) {
        return Ok(false);
    }
    file.seek(SeekFrom::Start(file_len - FOOTER_LEN))?;
    let mut footer = [0u8; FOOTER_LEN as usize];
    file.read_exact(&mut footer)?;
    if footer[28..32] != SEGMENT_MAGIC {
        return Ok(false);
    }
    let expected_crc = u32::from_le_bytes(footer[32..36].try_into().unwrap());
    if crc32c(&footer[0..32]) != expected_crc {
        return Ok(false);
    }
    let f_index_off = u64::from_le_bytes(footer[0..8].try_into().unwrap());
    let f_min = u64::from_le_bytes(footer[8..16].try_into().unwrap());
    let f_max = u64::from_le_bytes(footer[16..24].try_into().unwrap());
    let f_cnt = u32::from_le_bytes(footer[24..28].try_into().unwrap());
    Ok(f_index_off == index_offset && f_min == min_ts && f_max == max_ts && f_cnt == frame_count)
}

/// Read-only reader for a sealed or active `.clog` segment.
pub struct SegmentReader {
    path: PathBuf,
    file: File,
    seg_id: u64,
    sealed: bool,
    pos: u64,
    data_end_offset: u64,
    sparse_index: Vec<(u64, u64)>,
}

impl SegmentReader {
    /// Open a `.clog` segment for reading up to `data_end_offset`.
    /// When `sealed` is true, loads and verifies the footer + sparse timestamp index.
    pub fn open(
        path: PathBuf,
        expected_seg_id: u64,
        sealed: bool,
        data_end_offset: u64,
    ) -> Result<Self> {
        let mut file = File::open(&path)?;
        let file_len = file.metadata()?.len();
        if file_len < SEGMENT_HEADER_LEN {
            return Err(Error::CdcCorrupt {
                path,
                offset: 0,
                reason: "segment shorter than header".into(),
            });
        }
        let mut hdr = [0u8; SEGMENT_HEADER_LEN as usize];
        file.read_exact(&mut hdr)?;
        let (seg_id, _) = decode_segment_header(&hdr, &path)?;
        if seg_id != expected_seg_id {
            return Err(Error::CdcCorrupt {
                path,
                offset: 8,
                reason: format!("segment id mismatch: expected {expected_seg_id}, got {seg_id}"),
            });
        }

        let (actual_data_end, sparse_index) = if sealed {
            if file_len < SEGMENT_HEADER_LEN + 8 + FOOTER_LEN {
                return Err(Error::CdcCorrupt {
                    path,
                    offset: 0,
                    reason: "sealed segment too short for footer".into(),
                });
            }
            file.seek(SeekFrom::Start(file_len - FOOTER_LEN))?;
            let mut footer = [0u8; FOOTER_LEN as usize];
            file.read_exact(&mut footer)?;
            if footer[28..32] != SEGMENT_MAGIC {
                return Err(Error::CdcCorrupt {
                    path,
                    offset: file_len - FOOTER_LEN,
                    reason: "invalid sealed segment footer magic".into(),
                });
            }
            let expected_crc = u32::from_le_bytes(footer[32..36].try_into().unwrap());
            let actual_crc = crc32c(&footer[0..32]);
            if actual_crc != expected_crc {
                return Err(Error::CdcCorrupt {
                    path,
                    offset: file_len - FOOTER_LEN,
                    reason: "sealed segment footer CRC32C mismatch".into(),
                });
            }
            let index_offset = u64::from_le_bytes(footer[0..8].try_into().unwrap());
            // `checked_add`: an `index_offset` near `u64::MAX` would otherwise wrap and pass this
            // bound, then drive the length check below with wrapped arithmetic. Overflow here
            // panics in debug -- where `CdcCorrupt` is the required outcome -- and wraps in
            // release. `verify_sealed_trailer` already computed the same thing with `checked_*`.
            let index_min_end = index_offset.checked_add(8 + FOOTER_LEN);
            if index_offset < SEGMENT_HEADER_LEN || index_min_end.is_none_or(|end| end > file_len) {
                return Err(Error::CdcCorrupt {
                    path,
                    offset: file_len - FOOTER_LEN,
                    reason: format!("invalid index_offset {index_offset}"),
                });
            }
            file.seek(SeekFrom::Start(index_offset))?;
            let mut ihdr = [0u8; 8];
            file.read_exact(&mut ihdr)?;
            if ihdr[0..4] != INDEX_MAGIC {
                return Err(Error::CdcCorrupt {
                    path,
                    offset: index_offset,
                    reason: "invalid sparse index magic".into(),
                });
            }
            let count = u32::from_le_bytes(ihdr[4..8].try_into().unwrap()) as usize;
            // Fully checked: `count` is an untrusted `u32`, so `count * 16` plus `index_offset`
            // can overflow. On overflow the wrapped sum could equal `file_len` and let a crafted
            // `count` through to the `vec![0u8; count * 16]` below -- a 64 GiB allocation.
            let expected_len = (count as u64)
                .checked_mul(16)
                .and_then(|idx_bytes| idx_bytes.checked_add(8 + FOOTER_LEN))
                .and_then(|trailer| index_offset.checked_add(trailer));
            if expected_len != Some(file_len) {
                return Err(Error::CdcCorrupt {
                    path,
                    offset: index_offset,
                    reason: "sparse index length mismatch".into(),
                });
            }
            let mut raw_idx = vec![0u8; count * 16];
            file.read_exact(&mut raw_idx)?;
            let mut idx = Vec::with_capacity(count);
            for chunk in raw_idx.as_chunks::<16>().0 {
                let ts = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
                let off = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
                idx.push((ts, off));
            }
            (index_offset, idx)
        } else {
            (data_end_offset.min(file_len), Vec::new())
        };

        file.seek(SeekFrom::Start(SEGMENT_HEADER_LEN))?;
        Ok(Self {
            path,
            file,
            seg_id,
            sealed,
            pos: SEGMENT_HEADER_LEN,
            data_end_offset: actual_data_end,
            sparse_index,
        })
    }

    #[inline]
    pub fn seg_id(&self) -> u64 {
        self.seg_id
    }

    #[inline]
    pub fn is_sealed(&self) -> bool {
        self.sealed
    }

    /// Refresh the readable end offset for an active segment (or when an active segment gets sealed).
    pub fn update_bounds(&mut self, sealed: bool, data_end_offset: u64) {
        self.sealed = sealed;
        self.data_end_offset = data_end_offset;
    }

    /// Seek to the latest sparse index entry with `entry_ts <= target_commit_ts` in $O(\log B)$.
    pub fn seek_commit_ts(&mut self, target_commit_ts: u64) -> Result<()> {
        let start_offset = if self.sparse_index.is_empty() {
            SEGMENT_HEADER_LEN
        } else {
            let idx = self
                .sparse_index
                .partition_point(|&(ts, _)| ts <= target_commit_ts);
            if idx == 0 {
                SEGMENT_HEADER_LEN
            } else {
                self.sparse_index[idx - 1].1
            }
        };
        self.pos = start_offset;
        self.file.seek(SeekFrom::Start(start_offset))?;
        Ok(())
    }

    /// Validated 28-byte CDC frame header read ahead of allocating the payload buffer.
    #[inline]
    pub(crate) fn set_pos(&mut self, pos: u64) {
        self.pos = pos;
    }

    /// Peek and validate the next frame's 28-byte header without advancing `self.pos` or
    /// allocating any heap payload buffer.
    pub(crate) fn peek_frame_header(&mut self) -> Result<Option<RawFrameHeader>> {
        if self.pos >= self.data_end_offset {
            return Ok(None);
        }
        let frame_offset = self.pos;
        if frame_offset + FRAME_HEADER_LEN as u64 > self.data_end_offset {
            return Err(Error::CdcCorrupt {
                path: self.path.clone(),
                offset: frame_offset,
                reason: "truncated frame header before data_end_offset".into(),
            });
        }
        self.file.seek(SeekFrom::Start(frame_offset))?;
        let mut fhdr = [0u8; FRAME_HEADER_LEN];
        self.file.read_exact(&mut fhdr)?;
        if fhdr[0..4] != FRAME_MAGIC {
            return Err(Error::CdcCorrupt {
                path: self.path.clone(),
                offset: frame_offset,
                reason: "invalid CDC frame magic".into(),
            });
        }
        let expected_crc = u32::from_le_bytes(fhdr[4..8].try_into().unwrap());
        let commit_ts = u64::from_le_bytes(fhdr[8..16].try_into().unwrap());
        let txn_id = TxnId(u64::from_le_bytes(fhdr[16..24].try_into().unwrap()));
        let wall_time_ms = u64::from_le_bytes(fhdr[24..32].try_into().unwrap());
        let payload_len = u32::from_le_bytes(fhdr[32..36].try_into().unwrap()) as usize;
        let frame_end = frame_offset + FRAME_HEADER_LEN as u64 + payload_len as u64;
        if payload_len > MAX_FRAME_PAYLOAD_LEN || frame_end > self.data_end_offset {
            return Err(Error::CdcCorrupt {
                path: self.path.clone(),
                offset: frame_offset,
                reason: format!("invalid payload_len {payload_len}"),
            });
        }
        Ok(Some(RawFrameHeader {
            commit_ts,
            txn_id,
            wall_time_ms,
            payload_len,
            frame_offset,
            frame_end,
            expected_crc,
            header_bytes: fhdr,
        }))
    }

    /// Advance past a peeked frame without reading or allocating its payload.
    #[inline]
    pub(crate) fn skip_frame(&mut self, hdr: &RawFrameHeader) {
        self.pos = hdr.frame_end;
    }

    /// Read and CRC-verify the payload for a previously peeked [`RawFrameHeader`], advancing
    /// `self.pos` only after validation succeeds.
    pub(crate) fn read_frame_body(&mut self, hdr: &RawFrameHeader) -> Result<RawCdcFrame> {
        self.file
            .seek(SeekFrom::Start(hdr.frame_offset + FRAME_HEADER_LEN as u64))?;
        let mut payload = vec![0u8; hdr.payload_len];
        self.file.read_exact(&mut payload)?;

        let actual_crc = crc32c_update(crc32c(&hdr.header_bytes[8..]), &payload);
        if actual_crc != hdr.expected_crc {
            return Err(Error::CdcCorrupt {
                path: self.path.clone(),
                offset: hdr.frame_offset,
                reason: format!(
                    "frame CRC32C mismatch (expected 0x{:08x}, got 0x{actual_crc:08x})",
                    hdr.expected_crc
                ),
            });
        }
        self.pos = hdr.frame_end;
        Ok(RawCdcFrame {
            commit_ts: hdr.commit_ts,
            txn_id: hdr.txn_id,
            wall_time_ms: hdr.wall_time_ms,
            payload,
        })
    }

    /// Read the next valid frame if `pos < data_end_offset`.
    pub fn next_frame(&mut self) -> Result<Option<RawCdcFrame>> {
        let Some(hdr) = self.peek_frame_header()? else {
            return Ok(None);
        };
        self.read_frame_body(&hdr).map(Some)
    }
}

/// Validated CDC frame header returned by [`SegmentReader::peek_frame_header`].
#[derive(Debug, Clone)]
pub(crate) struct RawFrameHeader {
    pub(crate) commit_ts: u64,
    pub(crate) txn_id: TxnId,
    pub(crate) wall_time_ms: u64,
    pub(crate) payload_len: usize,
    pub(crate) frame_offset: u64,
    pub(crate) frame_end: u64,
    pub(crate) expected_crc: u32,
    pub(crate) header_bytes: [u8; FRAME_HEADER_LEN],
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_seg(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("fdb_seg_test_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join(segment_filename(1))
    }

    /// Rewrite a sealed segment's footer `index_offset` and fix up the footer CRC so the
    /// crafted value reaches the arithmetic behind it.
    fn overwrite_footer_index_offset(path: &PathBuf, index_offset: u64) {
        let mut bytes = std::fs::read(path).unwrap();
        let footer_start = bytes.len() - FOOTER_LEN as usize;
        bytes[footer_start..footer_start + 8].copy_from_slice(&index_offset.to_le_bytes());
        let crc = crc32c(&bytes[footer_start..footer_start + 32]);
        bytes[footer_start + 32..].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(path, bytes).unwrap();
    }

    /// Regression for F-032: the sealed-footer bound checks used unchecked `u64` arithmetic, so
    /// an `index_offset` near `u64::MAX` overflowed -- panicking in debug builds, where
    /// `CdcCorrupt` is the required outcome, and wrapping in release. A wrapped sum could also
    /// satisfy the sparse-index length check and reach `vec![0u8; count * 16]`.
    #[test]
    fn a_sealed_footer_with_an_overflowing_index_offset_is_corrupt_not_a_panic() {
        let path = temp_seg("footer_overflow");
        let mut writer = SegmentWriter::create(path.clone(), 1, 1).unwrap();
        for ts in 1..=4u64 {
            writer
                .append_frame(ts, TxnId(ts), ts * 1000, &[7u8; 64])
                .unwrap();
        }
        let (data_end, _) = writer.seal_and_sync().unwrap();
        drop(writer);

        // Sanity: the untouched segment opens.
        SegmentReader::open(path.clone(), 1, true, data_end).unwrap();

        // `index_offset + 8 + FOOTER_LEN` overflows `u64` for every one of these.
        for index_offset in [u64::MAX, u64::MAX - 8, u64::MAX - (8 + FOOTER_LEN) + 1] {
            overwrite_footer_index_offset(&path, index_offset);
            // `SegmentReader::open` is read-only, so the crafted footer survives each iteration.
            match SegmentReader::open(path.clone(), 1, true, data_end).map(|_| ()) {
                Err(Error::CdcCorrupt { reason, .. }) => {
                    assert!(
                        reason.contains("invalid index_offset"),
                        "index_offset {index_offset}: {reason}"
                    );
                }
                other => panic!("index_offset {index_offset} must be CdcCorrupt, got {other:?}"),
            }
        }

        // `verify_sealed_trailer` shares the same computation and is reached through
        // `sanitize_active_segment`, which rewrites the file -- so give it its own copy. It must
        // decline the crafted trailer (truncating back to the last valid frame) rather than
        // overflow.
        let scratch_dir = path.parent().unwrap().join("scratch");
        std::fs::create_dir_all(&scratch_dir).unwrap();
        let scratch = scratch_dir.join(segment_filename(1));
        std::fs::copy(&path, &scratch).unwrap();
        let sanitized = sanitize_active_segment(&scratch, 1, 0).unwrap();
        assert!(
            !sanitized.sealed,
            "a trailer whose index_offset overflows must not be accepted as sealed"
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn segment_write_seal_seek_and_sanitize_torn_tail() {
        let path = temp_seg("seek_and_torn");
        let mut writer = SegmentWriter::create(path.clone(), 1, 1).unwrap();
        for ts in 1..=200u64 {
            let payload = vec![(ts & 0xFF) as u8; 1024];
            writer
                .append_frame(ts, TxnId(ts + 100), ts * 1000, &payload)
                .unwrap();
        }
        let (data_end, _total_len) = writer.seal_and_sync().unwrap();

        let mut reader = SegmentReader::open(path.clone(), 1, true, data_end).unwrap();
        assert!(!reader.sparse_index.is_empty());
        reader.seek_commit_ts(150).unwrap();
        let mut seen = Vec::new();
        while let Some(frame) = reader.next_frame().unwrap() {
            if frame.commit_ts >= 150 {
                seen.push(frame.commit_ts);
            }
        }
        assert_eq!(seen, (150..=200).collect::<Vec<_>>());

        // Test torn tail sanitization on an unsealed segment.
        let path2 = path.parent().unwrap().join(segment_filename(2));
        let mut w2 = SegmentWriter::create(path2.clone(), 2, 201).unwrap();
        w2.append_frame(201, TxnId(1), 201_000, b"frame1").unwrap();
        let good_end = w2.append_frame(202, TxnId(2), 202_000, b"frame2").unwrap();
        w2.sync_data().unwrap();
        drop(w2);

        // Append garbage bytes simulating a torn frame write.
        let mut f = OpenOptions::new().append(true).open(&path2).unwrap();
        f.write_all(b"CFRM\x00\x00\x00\x00broken_partial_frame")
            .unwrap();
        f.sync_data().unwrap();
        drop(f);

        let sanitized = sanitize_active_segment(&path2, 2, 200).unwrap();
        assert!(!sanitized.sealed);
        assert_eq!(sanitized.data_end_offset, good_end);
        assert_eq!(sanitized.min_commit_ts, 201);
        assert_eq!(sanitized.max_commit_ts, 202);
        assert_eq!(sanitized.frame_count, 2);
        assert_eq!(std::fs::metadata(&path2).unwrap().len(), good_end);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// Regression for the missing write-error poisoning: a failed `write_all` used to leave
    /// `write_offset` stale while the OS file cursor had already moved, so every later append
    /// landed at the wrong offset and `CdcLog` recorded a `data_end_offset` the file never
    /// agreed with. A failed write must now poison the writer and leave the file at
    /// `write_offset`.
    #[test]
    fn a_failed_write_poisons_the_segment_writer_and_keeps_the_file_at_write_offset() {
        let path = temp_seg("poisoned_writer");
        let dir = path.parent().unwrap().to_path_buf();
        let mut writer = SegmentWriter::create(path.clone(), 1, 1).unwrap();
        let good_end = writer.append_frame(1, TxnId(1), 1000, b"frame1").unwrap();
        writer.sync_data().unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_end);

        // Reach a real `write_all` failure without a product hook: swap in a read-only handle
        // on the same file, so the append fails with EBADF exactly where ENOSPC/EIO would.
        writer.file = File::open(&path).unwrap();
        let err = writer
            .append_frame(2, TxnId(2), 2000, b"frame2")
            .unwrap_err();
        assert!(matches!(err, Error::Io(_)), "got {err:?}");
        assert!(writer.is_poisoned());
        assert_eq!(
            writer.write_offset(),
            good_end,
            "write_offset must not advance past a failed write"
        );
        assert_eq!(writer.max_commit_ts(), 1);
        assert_eq!(writer.frame_count(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_end);

        // Even with a writable handle restored, every later write is refused up front rather
        // than landing at an offset the manifest no longer agrees with.
        writer.file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let refused = writer
            .append_frame(2, TxnId(2), 2000, b"frame2")
            .unwrap_err();
        assert!(
            matches!(refused, Error::CdcCorrupt { .. }),
            "got {refused:?}"
        );
        let refused_seal = writer.seal_and_sync().unwrap_err();
        assert!(
            matches!(refused_seal, Error::CdcCorrupt { .. }),
            "got {refused_seal:?}"
        );
        assert_eq!(writer.write_offset(), good_end);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_end);

        // The rollback half of poisoning: bytes that a *partial* write would have persisted past
        // `write_offset` are discarded, so the file length matches the manifest again.
        let torn_path = dir.join(segment_filename(2));
        let mut torn = SegmentWriter::create(torn_path.clone(), 2, 1).unwrap();
        let torn_end = torn.append_frame(1, TxnId(1), 1000, b"frame1").unwrap();
        torn.sync_data().unwrap();
        torn.file.write_all(b"CFRM partial frame prefix").unwrap();
        torn.file.sync_data().unwrap();
        assert!(std::fs::metadata(&torn_path).unwrap().len() > torn_end);
        torn.poison_and_discard_partial_write();
        assert!(torn.is_poisoned());
        assert_eq!(torn.write_offset(), torn_end);
        assert_eq!(std::fs::metadata(&torn_path).unwrap().len(), torn_end);

        let _ = std::fs::remove_dir_all(&dir);
    }
    /// F-034: `parse_segment_filename` accepted `seg_+000000000000001.clog` as segment 1,
    /// because `str::parse::<u64>` tolerates a leading sign. Only exactly 16 ASCII digits are
    /// a valid segment name; every expected value here is the literal `segment_filename` round
    /// trip or a hand-written rejection, never a second call to the parser.
    #[test]
    fn parse_segment_filename_accepts_only_sixteen_ascii_digits() {
        for seg_id in [0u64, 1, 42, 9_999_999_999_999_999] {
            let name = segment_filename(seg_id);
            assert_eq!(name.len(), "seg_".len() + 16 + ".clog".len(), "{name}");
            assert_eq!(parse_segment_filename(&name), Some(seg_id), "{name}");
        }
        assert_eq!(
            segment_filename(1),
            "seg_0000000000000001.clog",
            "the canonical spelling moved"
        );

        for bad in [
            // Signed forms: 16 characters, parseable by `u64::from_str`, but not a name this
            // module ever writes.
            "seg_+000000000000001.clog",
            "seg_-000000000000001.clog",
            "seg_+000000000000000.clog",
            // Wrong length.
            "seg_000000000000001.clog",
            "seg_00000000000000001.clog",
            "seg_.clog",
            "seg_0000000000000001000.clog",
            // Non-digits.
            "seg_00000000000000_1.clog",
            "seg_000000000000000a.clog",
            "seg_ 000000000000001.clog",
            "seg_000000000000001 .clog",
            "seg_00000000000000\u{661}.clog",
            // Wrong prefix or suffix.
            "sef_0000000000000001.clog",
            "seg_0000000000000001.log",
            "0000000000000001.clog",
            "seg_0000000000000001.clog.tmp",
        ] {
            assert_eq!(parse_segment_filename(bad), None, "{bad} was accepted");
        }
    }
}
