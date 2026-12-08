//! Atomic, checksummed manifest persistence for the logical CDC log (`cdc/manifest.current`).

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::cdc::CdcSlot;
use crate::checksum::crc32c;
use crate::error::{Error, Result};
use crate::types::{TableId, decode_str, encode_str, read_slice, read_u8, read_u32, read_u64};

pub const MANIFEST_MAGIC: [u8; 4] = *b"FDBM";
pub const MANIFEST_FORMAT_VERSION: u32 = 1;
pub const MANIFEST_CURRENT_FILE: &str = "manifest.current";

/// Persistent metadata for a single `.clog` segment in `manifest.current`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcSegmentMeta {
    pub seg_id: u64,
    pub min_commit_ts: u64,
    pub max_commit_ts: u64,
    /// End offset of frame payload data (equals `byte_len` while active; equals `index_offset` once sealed).
    pub data_end_offset: u64,
    /// Total file size in bytes (including sparse index + footer once sealed).
    pub byte_len: u64,
    pub frame_count: u32,
    pub sealed: bool,
}

/// Persistent state of the `cdc/` directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcManifest {
    pub format_version: u32,
    pub seq: u64,
    pub next_seg_id: u64,
    pub flushed_commit_ts: u64,
    /// Lower bound (inclusive) of commit_ts available in `cdc/` after any segment eviction/GC.
    /// `0` means no committed segments have been pruned from the start of history.
    pub min_available_commit_ts: u64,
    pub segments: Vec<CdcSegmentMeta>,
    pub slots: Vec<CdcSlot>,
}

impl CdcManifest {
    pub fn initial() -> Self {
        Self {
            format_version: MANIFEST_FORMAT_VERSION,
            seq: 0,
            next_seg_id: 1,
            flushed_commit_ts: 0,
            min_available_commit_ts: 0,
            segments: Vec::new(),
            slots: Vec::new(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.seq.to_le_bytes());
        body.extend_from_slice(&self.next_seg_id.to_le_bytes());
        body.extend_from_slice(&self.flushed_commit_ts.to_le_bytes());
        body.extend_from_slice(&self.min_available_commit_ts.to_le_bytes());

        body.extend_from_slice(&(self.segments.len() as u32).to_le_bytes());
        for seg in &self.segments {
            body.extend_from_slice(&seg.seg_id.to_le_bytes());
            body.extend_from_slice(&seg.min_commit_ts.to_le_bytes());
            body.extend_from_slice(&seg.max_commit_ts.to_le_bytes());
            body.extend_from_slice(&seg.data_end_offset.to_le_bytes());
            body.extend_from_slice(&seg.byte_len.to_le_bytes());
            body.extend_from_slice(&seg.frame_count.to_le_bytes());
            body.push(u8::from(seg.sealed));
        }

        body.extend_from_slice(&(self.slots.len() as u32).to_le_bytes());
        for slot in &self.slots {
            encode_str(&slot.name, &mut body);
            body.extend_from_slice(&slot.acked_commit_ts.to_le_bytes());
            match &slot.table_filter {
                None => body.push(0),
                Some(tables) => {
                    body.push(1);
                    body.extend_from_slice(&(tables.len() as u32).to_le_bytes());
                    for tid in tables {
                        body.extend_from_slice(&tid.0.to_le_bytes());
                    }
                }
            }
        }

        let crc = crc32c(&body);
        let mut out = Vec::with_capacity(12 + body.len());
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&self.format_version.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    pub fn decode(bytes: &[u8], path: &Path) -> Result<Self> {
        let mut cur = bytes;
        let corrupt = |reason: String| Error::CdcCorrupt {
            path: path.to_path_buf(),
            offset: (bytes.len() - cur.len()) as u64,
            reason,
        };
        if bytes.len() < 12 {
            return Err(corrupt("manifest shorter than 12-byte header".into()));
        }
        let magic = read_slice(&mut cur, 4).map_err(|e| corrupt(e.to_string()))?;
        if magic != MANIFEST_MAGIC {
            return Err(corrupt("invalid manifest magic".into()));
        }
        let format_version = read_u32(&mut cur).map_err(|e| corrupt(e.to_string()))?;
        if format_version != MANIFEST_FORMAT_VERSION {
            return Err(Error::UnsupportedFormatVersion {
                found: format_version,
                expected: MANIFEST_FORMAT_VERSION,
            });
        }
        let expected_crc = read_u32(&mut cur).map_err(|e| corrupt(e.to_string()))?;
        let actual_crc = crc32c(cur);
        if actual_crc != expected_crc {
            return Err(corrupt(format!(
                "manifest CRC32C mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"
            )));
        }

        let seq = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
        let next_seg_id = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
        let flushed_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
        let min_available_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;

        let seg_count = read_u32(&mut cur).map_err(|e| corrupt(e.to_string()))? as usize;
        let mut segments = Vec::with_capacity(seg_count);
        for _ in 0..seg_count {
            let seg_id = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let min_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let max_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let data_end_offset = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let byte_len = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let frame_count = read_u32(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let sealed_byte = read_u8(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            if sealed_byte > 1 {
                return Err(corrupt(format!("invalid sealed flag {sealed_byte}")));
            }
            segments.push(CdcSegmentMeta {
                seg_id,
                min_commit_ts,
                max_commit_ts,
                data_end_offset,
                byte_len,
                frame_count,
                sealed: sealed_byte == 1,
            });
        }

        let slot_count = read_u32(&mut cur).map_err(|e| corrupt(e.to_string()))? as usize;
        let mut slots = Vec::with_capacity(slot_count);
        for _ in 0..slot_count {
            let name = decode_str(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let acked_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let has_filter = read_u8(&mut cur).map_err(|e| corrupt(e.to_string()))?;
            let table_filter = match has_filter {
                0 => None,
                1 => {
                    let count = read_u32(&mut cur).map_err(|e| corrupt(e.to_string()))? as usize;
                    let mut tables = Vec::with_capacity(count);
                    for _ in 0..count {
                        tables.push(TableId(
                            read_u32(&mut cur).map_err(|e| corrupt(e.to_string()))?,
                        ));
                    }
                    Some(tables)
                }
                other => return Err(corrupt(format!("invalid table_filter tag {other}"))),
            };
            slots.push(CdcSlot {
                name,
                acked_commit_ts,
                table_filter,
            });
        }

        if !cur.is_empty() {
            return Err(corrupt(format!(
                "manifest has {} trailing bytes",
                cur.len()
            )));
        }

        Ok(Self {
            format_version,
            seq,
            next_seg_id,
            flushed_commit_ts,
            min_available_commit_ts,
            segments,
            slots,
        })
    }
}

/// Atomically persist `manifest.current` via temp file + `sync_all` + `rename` + directory `fsync`.
pub fn write_manifest_atomic(cdc_dir: &Path, manifest: &mut CdcManifest) -> Result<()> {
    manifest.seq = manifest.seq.saturating_add(1);
    let bytes = manifest.encode();
    let tmp_path = cdc_dir.join(format!("manifest.{}.tmp", manifest.seq));
    let current_path = cdc_dir.join(MANIFEST_CURRENT_FILE);

    {
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, &current_path)?;
    sync_dir(cdc_dir)?;
    Ok(())
}

/// Clean up any leftover `manifest.*.tmp` files and load `manifest.current` if present.
pub fn load_manifest(cdc_dir: &Path) -> Result<CdcManifest> {
    if cdc_dir.exists() {
        for entry in std::fs::read_dir(cdc_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(s) = name.to_str()
                && s.starts_with("manifest.")
                && s.ends_with(".tmp")
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }

    let current_path = cdc_dir.join(MANIFEST_CURRENT_FILE);
    if !current_path.exists() {
        return Ok(CdcManifest::initial());
    }
    let bytes = std::fs::read(&current_path)?;
    CdcManifest::decode(&bytes, &current_path)
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir)?;
    dir_file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_atomic_write_and_orphan_tmp_cleanup() {
        let dir = std::env::temp_dir().join(format!("fdb_manifest_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut m = CdcManifest::initial();
        m.next_seg_id = 3;
        m.flushed_commit_ts = 42;
        m.min_available_commit_ts = 10;
        m.segments.push(CdcSegmentMeta {
            seg_id: 2,
            min_commit_ts: 10,
            max_commit_ts: 42,
            data_end_offset: 1234,
            byte_len: 1500,
            frame_count: 33,
            sealed: true,
        });
        m.slots.push(CdcSlot {
            name: "downstream".into(),
            acked_commit_ts: 25,
            table_filter: Some(vec![TableId(1), TableId(3)]),
        });

        write_manifest_atomic(&dir, &mut m).unwrap();
        // Plant torn temp manifest simulating Crash Case C5
        let torn = dir.join("manifest.999.tmp");
        std::fs::write(&torn, b"partial_garbage").unwrap();

        let loaded = load_manifest(&dir).unwrap();
        assert_eq!(loaded, m);
        assert!(!torn.exists(), "torn .tmp manifest must be swept on load");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
