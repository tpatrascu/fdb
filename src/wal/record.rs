//! Write-Ahead Log (WAL) record definitions and CRC32C binary framing.

use crate::checksum::{crc32c, crc32c_update};
use crate::error::{Error, Result};
use crate::types::{
    IndexId, Lsn, PageId, RowId, TableId, TxnId, Value, decode_bytes, decode_values, encode_bytes,
    encode_values, read_u8, read_u16, read_u32, read_u64,
};
use crate::wal::old_bytes::OldBytes;

pub const WAL_MAGIC: u32 = 0x5741_4C32; // "WAL2"
pub const WAL_FRAME_HEADER_SIZE: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WalRecordType {
    InsertSlot = 1,
    UpdateColumns = 2,
    MarkDeleted = 3,
    ClearSlot = 4,
    PageImage = 5,
    LeafCompaction = 6,
    TreeSplit = 7,
    DropTable = 8,
    IndexInsert = 9,
    IndexDelete = 10,
    IndexTreeSplit = 11,
    DropIndex = 12,
    IndexBuildBegin = 13,
    LogicalDeltaChunk = 14,
    LogicalDdl = 15,
    TxnCommit = 16,
    TxnAbort = 17,
    Checkpoint = 18,
    TruncateTable = 19,
    TreeUnlink = 20,
    FreePages = 21,
    IndexTreeUnlink = 22,
    IndexInsertMany = 23,
}

impl WalRecordType {
    pub fn from_u8(v: u8, offset: u64) -> Result<Self> {
        match v {
            1 => Ok(WalRecordType::InsertSlot),
            2 => Ok(WalRecordType::UpdateColumns),
            3 => Ok(WalRecordType::MarkDeleted),
            4 => Ok(WalRecordType::ClearSlot),
            5 => Ok(WalRecordType::PageImage),
            6 => Ok(WalRecordType::LeafCompaction),
            7 => Ok(WalRecordType::TreeSplit),
            8 => Ok(WalRecordType::DropTable),
            9 => Ok(WalRecordType::IndexInsert),
            10 => Ok(WalRecordType::IndexDelete),
            11 => Ok(WalRecordType::IndexTreeSplit),
            12 => Ok(WalRecordType::DropIndex),
            13 => Ok(WalRecordType::IndexBuildBegin),
            14 => Ok(WalRecordType::LogicalDeltaChunk),
            15 => Ok(WalRecordType::LogicalDdl),
            16 => Ok(WalRecordType::TxnCommit),
            17 => Ok(WalRecordType::TxnAbort),
            18 => Ok(WalRecordType::Checkpoint),
            19 => Ok(WalRecordType::TruncateTable),
            20 => Ok(WalRecordType::TreeUnlink),
            21 => Ok(WalRecordType::FreePages),
            22 => Ok(WalRecordType::IndexTreeUnlink),
            23 => Ok(WalRecordType::IndexInsertMany),
            _ => Err(Error::CorruptWal {
                offset,
                reason: format!("unknown WAL record type {v}"),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum WalRecord {
    // The records that change a part of a leaf also have what these bytes were before, in `old`.
    InsertSlot {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
        row_id: RowId,
        values: Vec<Value>,
        old: OldBytes,
    },
    MarkDeleted {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
        xmax: TxnId,
        old: OldBytes,
    },
    ClearSlot {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
    },
    PageImage {
        page_id: PageId,
        image: Vec<u8>,
    },
    /// A compacted PAX leaf image together with every overflow page it stops referencing.
    ///
    /// Compaction drops the overflow references of the slots it reclaims, so the image and the
    /// retirement of those chains have to reach the log as one record: an image that installs
    /// without naming them leaves the pages allocated with nothing referencing them and nothing
    /// able to reclaim them. `retired_overflow` enumerates whole chains (not just their heads),
    /// because an eager in-memory reclamation overwrites the `next` links recovery would
    /// otherwise have to walk.
    LeafCompaction {
        table_id: TableId,
        page_id: PageId,
        image: Vec<u8>,
        /// Ascending and unique; the pages of the chains the image abandons. If the image
        /// replaces a whole tree by one leaf, the other pages of that tree.
        retired_overflow: Vec<PageId>,
    },
    TreeSplit {
        table_id: TableId,
        new_root: PageId,
        pages: Vec<(PageId, Vec<u8>)>,
    },
    /// Empty leaves taken out of a tree: the pages that led to them as they are without them, and
    /// the leaves themselves, together with internal pages that led nowhere else. One record,
    /// because a page that is free must not be reachable, and one that is neither is lost.
    TreeUnlink {
        table_id: TableId,
        pages: Vec<(PageId, Vec<u8>)>,
        /// Ascending and unique.
        retired: Vec<PageId>,
    },
    /// A batch of abandoned leaves or free pages relinked during recovery.
    FreePages {
        /// Zero when the pages were already free.
        table_id: TableId,
        /// Ascending and unique.
        pages: Vec<PageId>,
    },
    UpdateColumns {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
        updates: Vec<(u16, Value)>,
        old: OldBytes,
    },
    DropTable {
        table_id: TableId,
        /// Unique data pages in ascending order.
        pages: Vec<PageId>,
        catalog_image: Vec<u8>,
    },
    /// Atomic unwatched `TRUNCATE TABLE`: installs fresh empty table/index roots via
    /// `catalog_image` and retires all pre-truncate table/index/overflow `pages`.
    TruncateTable {
        table_id: TableId,
        /// Unique pre-truncate pages in ascending order.
        pages: Vec<PageId>,
        catalog_image: Vec<u8>,
    },
    IndexInsert {
        table_id: TableId,
        index_id: IndexId,
        page_id: PageId,
        key: Vec<u8>,
        old: OldBytes,
    },
    /// Entries that were added to one leaf at once, by `CREATE INDEX`.
    IndexInsertMany {
        table_id: TableId,
        index_id: IndexId,
        page_id: PageId,
        /// Those that the leaf did not have, in the order in which they were added: ascending and
        /// unique. At least one.
        keys: Vec<Vec<u8>>,
        old: OldBytes,
    },
    IndexDelete {
        table_id: TableId,
        index_id: IndexId,
        page_id: PageId,
        key: Vec<u8>,
        old: OldBytes,
    },
    IndexTreeSplit {
        table_id: TableId,
        index_id: IndexId,
        new_root: PageId,
        pages: Vec<(PageId, Vec<u8>)>,
    },
    /// Like `TreeUnlink`, for an index.
    IndexTreeUnlink {
        table_id: TableId,
        index_id: IndexId,
        pages: Vec<(PageId, Vec<u8>)>,
        /// Ascending and unique.
        retired: Vec<PageId>,
    },
    DropIndex {
        table_id: TableId,
        index_id: IndexId,
        /// Unique index pages in ascending order.
        pages: Vec<PageId>,
        catalog_image: Vec<u8>,
    },
    /// Durable reservation of an `IndexId` and its root page, logged *before* the root page's
    /// image and therefore before any page of a new secondary index becomes durable. (The root
    /// page id is allocated from the in-memory allocator just before this record is appended,
    /// so an append failure can still leave that one page unreferenced until recovery or the
    /// next checkpoint rebuilds the free list.) Recovery uses it to keep the `next_index_id`
    /// watermark past every identity that was ever emitted (so a later index can never
    /// inherit an earlier incarnation's split records) and to reclaim the pages of a build
    /// that never reached the durable catalog.
    IndexBuildBegin {
        table_id: TableId,
        index_id: IndexId,
        root_page_id: PageId,
    },
    /// Bounded columnar Z-set delta chunk for a committing transaction (projected into `cdc/`
    /// on Stage 3 publish or during WAL crash recovery if `TxnCommit` is durable).
    LogicalDeltaChunk {
        seq: u32,
        is_last: bool,
        payload: Vec<u8>,
    },
    /// Durable DDL event recorded in commit-timestamp order alongside catalog persistence.
    LogicalDdl {
        commit_ts: u64,
        payload: Vec<u8>,
    },
    TxnCommit {
        txn_id: TxnId,
        commit_ts: u64,
    },
    TxnAbort {
        txn_id: TxnId,
    },
    Checkpoint {
        checkpoint_lsn: Lsn,
        next_txn_id: TxnId,
        next_commit_ts: u64,
        committed_head: u64,
        cdc_flushed_commit_ts: u64,
        /// Every transaction before this one has committed, unless it is in `aborted_txns`.
        settled_before: TxnId,
        /// Those that have committed since.
        committed_txns: Vec<(TxnId, u64)>,
        aborted_txns: Vec<TxnId>,
    },
}

#[derive(Debug, Clone)]
pub struct WalFrame {
    pub lsn: Lsn,
    pub txn_id: TxnId,
    pub record: WalRecord,
    /// Byte offset of this frame's header within `wal.log`. Carried so later recovery passes
    /// can report a real file position in [`Error::CorruptWal`] instead of a placeholder
    /// `offset: 0` (F-033); `decode_wal_frame` already knows it.
    pub byte_offset: u64,
}

impl WalRecord {
    pub fn record_type(&self) -> WalRecordType {
        match self {
            WalRecord::InsertSlot { .. } => WalRecordType::InsertSlot,
            WalRecord::UpdateColumns { .. } => WalRecordType::UpdateColumns,
            WalRecord::MarkDeleted { .. } => WalRecordType::MarkDeleted,
            WalRecord::ClearSlot { .. } => WalRecordType::ClearSlot,
            WalRecord::PageImage { .. } => WalRecordType::PageImage,
            WalRecord::LeafCompaction { .. } => WalRecordType::LeafCompaction,
            WalRecord::TreeSplit { .. } => WalRecordType::TreeSplit,
            WalRecord::TreeUnlink { .. } => WalRecordType::TreeUnlink,
            WalRecord::FreePages { .. } => WalRecordType::FreePages,
            WalRecord::DropTable { .. } => WalRecordType::DropTable,
            WalRecord::TruncateTable { .. } => WalRecordType::TruncateTable,
            WalRecord::IndexInsert { .. } => WalRecordType::IndexInsert,
            WalRecord::IndexInsertMany { .. } => WalRecordType::IndexInsertMany,
            WalRecord::IndexDelete { .. } => WalRecordType::IndexDelete,
            WalRecord::IndexTreeSplit { .. } => WalRecordType::IndexTreeSplit,
            WalRecord::IndexTreeUnlink { .. } => WalRecordType::IndexTreeUnlink,
            WalRecord::DropIndex { .. } => WalRecordType::DropIndex,
            WalRecord::IndexBuildBegin { .. } => WalRecordType::IndexBuildBegin,
            WalRecord::LogicalDeltaChunk { .. } => WalRecordType::LogicalDeltaChunk,
            WalRecord::LogicalDdl { .. } => WalRecordType::LogicalDdl,
            WalRecord::TxnCommit { .. } => WalRecordType::TxnCommit,
            WalRecord::TxnAbort { .. } => WalRecordType::TxnAbort,
            WalRecord::Checkpoint { .. } => WalRecordType::Checkpoint,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            WalRecord::InsertSlot { .. } => "InsertSlot",
            WalRecord::UpdateColumns { .. } => "UpdateColumns",
            WalRecord::MarkDeleted { .. } => "MarkDeleted",
            WalRecord::ClearSlot { .. } => "ClearSlot",
            WalRecord::PageImage { .. } => "PageImage",
            WalRecord::LeafCompaction { .. } => "LeafCompaction",
            WalRecord::TreeSplit { .. } => "TreeSplit",
            WalRecord::TreeUnlink { .. } => "TreeUnlink",
            WalRecord::FreePages { .. } => "FreePages",
            WalRecord::DropTable { .. } => "DropTable",
            WalRecord::TruncateTable { .. } => "TruncateTable",
            WalRecord::IndexInsert { .. } => "IndexInsert",
            WalRecord::IndexInsertMany { .. } => "IndexInsertMany",
            WalRecord::IndexDelete { .. } => "IndexDelete",
            WalRecord::IndexTreeSplit { .. } => "IndexTreeSplit",
            WalRecord::IndexTreeUnlink { .. } => "IndexTreeUnlink",
            WalRecord::DropIndex { .. } => "DropIndex",
            WalRecord::IndexBuildBegin { .. } => "IndexBuildBegin",
            WalRecord::LogicalDeltaChunk { .. } => "LogicalDeltaChunk",
            WalRecord::LogicalDdl { .. } => "LogicalDdl",
            WalRecord::TxnCommit { .. } => "TxnCommit",
            WalRecord::TxnAbort { .. } => "TxnAbort",
            WalRecord::Checkpoint { .. } => "Checkpoint",
        }
    }

    pub fn encode_payload(&self, out: &mut Vec<u8>) {
        match self {
            WalRecord::InsertSlot {
                table_id,
                page_id,
                slot,
                row_id,
                values,
                old,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&page_id.0.to_le_bytes());
                out.extend_from_slice(&slot.to_le_bytes());
                out.extend_from_slice(&row_id.0.to_le_bytes());
                encode_values(values, out);
                old.encode(out);
            }
            WalRecord::MarkDeleted {
                table_id,
                page_id,
                slot,
                xmax,
                old,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&page_id.0.to_le_bytes());
                out.extend_from_slice(&slot.to_le_bytes());
                out.extend_from_slice(&xmax.0.to_le_bytes());
                old.encode(out);
            }
            WalRecord::ClearSlot {
                table_id,
                page_id,
                slot,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&page_id.0.to_le_bytes());
                out.extend_from_slice(&slot.to_le_bytes());
            }
            WalRecord::PageImage { page_id, image } => {
                out.extend_from_slice(&page_id.0.to_le_bytes());
                encode_bytes(image, out);
            }
            WalRecord::LeafCompaction {
                table_id,
                page_id,
                image,
                retired_overflow,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&page_id.0.to_le_bytes());
                encode_bytes(image, out);
                encode_drop_page_list(retired_overflow, out);
            }
            WalRecord::TreeSplit {
                table_id,
                new_root,
                pages,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&new_root.0.to_le_bytes());
                out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
                for (page_id, image) in pages {
                    out.extend_from_slice(&page_id.0.to_le_bytes());
                    encode_bytes(image, out);
                }
            }
            WalRecord::TreeUnlink {
                table_id,
                pages,
                retired,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
                for (page_id, image) in pages {
                    out.extend_from_slice(&page_id.0.to_le_bytes());
                    encode_bytes(image, out);
                }
                encode_drop_page_list(retired, out);
            }
            WalRecord::FreePages { table_id, pages } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                encode_drop_page_list(pages, out)
            }
            WalRecord::UpdateColumns {
                table_id,
                page_id,
                slot,
                updates,
                old,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&page_id.0.to_le_bytes());
                out.extend_from_slice(&slot.to_le_bytes());
                out.extend_from_slice(&(updates.len() as u32).to_le_bytes());
                for (col, value) in updates {
                    out.extend_from_slice(&col.to_le_bytes());
                    value.encode(out);
                }
                old.encode(out);
            }
            WalRecord::DropTable {
                table_id,
                pages,
                catalog_image,
            }
            | WalRecord::TruncateTable {
                table_id,
                pages,
                catalog_image,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                encode_bytes(catalog_image, out);
                encode_drop_page_list(pages, out);
            }
            WalRecord::IndexInsert {
                table_id,
                index_id,
                page_id,
                key,
                old,
            }
            | WalRecord::IndexDelete {
                table_id,
                index_id,
                page_id,
                key,
                old,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&index_id.0.to_le_bytes());
                out.extend_from_slice(&page_id.0.to_le_bytes());
                encode_bytes(key, out);
                old.encode(out);
            }
            WalRecord::IndexInsertMany {
                table_id,
                index_id,
                page_id,
                keys,
                old,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&index_id.0.to_le_bytes());
                out.extend_from_slice(&page_id.0.to_le_bytes());
                out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
                for key in keys {
                    // An entry is shorter than a page, which has at most 64 KiB.
                    out.extend_from_slice(&(key.len() as u16).to_le_bytes());
                    out.extend_from_slice(key);
                }
                old.encode(out);
            }
            WalRecord::IndexTreeSplit {
                table_id,
                index_id,
                new_root,
                pages,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&index_id.0.to_le_bytes());
                out.extend_from_slice(&new_root.0.to_le_bytes());
                out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
                for (page_id, image) in pages {
                    out.extend_from_slice(&page_id.0.to_le_bytes());
                    encode_bytes(image, out);
                }
            }
            WalRecord::IndexTreeUnlink {
                table_id,
                index_id,
                pages,
                retired,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&index_id.0.to_le_bytes());
                out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
                for (page_id, image) in pages {
                    out.extend_from_slice(&page_id.0.to_le_bytes());
                    encode_bytes(image, out);
                }
                encode_drop_page_list(retired, out);
            }
            WalRecord::DropIndex {
                table_id,
                index_id,
                pages,
                catalog_image,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&index_id.0.to_le_bytes());
                encode_bytes(catalog_image, out);
                encode_drop_page_list(pages, out);
            }
            WalRecord::IndexBuildBegin {
                table_id,
                index_id,
                root_page_id,
            } => {
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&index_id.0.to_le_bytes());
                out.extend_from_slice(&root_page_id.0.to_le_bytes());
            }
            WalRecord::LogicalDeltaChunk {
                seq,
                is_last,
                payload,
            } => {
                out.extend_from_slice(&seq.to_le_bytes());
                out.push(u8::from(*is_last));
                encode_bytes(payload, out);
            }
            WalRecord::LogicalDdl { commit_ts, payload } => {
                out.extend_from_slice(&commit_ts.to_le_bytes());
                encode_bytes(payload, out);
            }
            WalRecord::TxnCommit { txn_id, commit_ts } => {
                out.extend_from_slice(&txn_id.0.to_le_bytes());
                out.extend_from_slice(&commit_ts.to_le_bytes());
            }
            WalRecord::TxnAbort { txn_id } => {
                out.extend_from_slice(&txn_id.0.to_le_bytes());
            }
            WalRecord::Checkpoint {
                checkpoint_lsn,
                next_txn_id,
                next_commit_ts,
                committed_head,
                cdc_flushed_commit_ts,
                settled_before,
                committed_txns,
                aborted_txns,
            } => {
                out.extend_from_slice(&checkpoint_lsn.0.to_le_bytes());
                out.extend_from_slice(&next_txn_id.0.to_le_bytes());
                out.extend_from_slice(&next_commit_ts.to_le_bytes());
                out.extend_from_slice(&committed_head.to_le_bytes());
                out.extend_from_slice(&cdc_flushed_commit_ts.to_le_bytes());
                out.extend_from_slice(&settled_before.0.to_le_bytes());
                out.extend_from_slice(&(committed_txns.len() as u32).to_le_bytes());
                for &(tid, ts) in committed_txns {
                    out.extend_from_slice(&tid.0.to_le_bytes());
                    out.extend_from_slice(&ts.to_le_bytes());
                }
                out.extend_from_slice(&(aborted_txns.len() as u32).to_le_bytes());
                for &tid in aborted_txns {
                    out.extend_from_slice(&tid.0.to_le_bytes());
                }
            }
        }
    }

    pub fn decode_payload(rtype: WalRecordType, mut input: &[u8], offset: u64) -> Result<Self> {
        let map_err = |e: Error| Error::CorruptWal {
            offset,
            reason: format!("payload decode error: {e}"),
        };
        match rtype {
            WalRecordType::InsertSlot => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let slot = read_u16(&mut input).map_err(map_err)?;
                let row_id = RowId(read_u64(&mut input).map_err(map_err)?);
                let values = decode_values(&mut input).map_err(map_err)?;
                let old = OldBytes::decode(&mut input).map_err(map_err)?;
                Ok(WalRecord::InsertSlot {
                    table_id,
                    page_id,
                    slot,
                    row_id,
                    values,
                    old,
                })
            }
            WalRecordType::MarkDeleted => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let slot = read_u16(&mut input).map_err(map_err)?;
                let xmax = TxnId(read_u64(&mut input).map_err(map_err)?);
                let old = OldBytes::decode(&mut input).map_err(map_err)?;
                Ok(WalRecord::MarkDeleted {
                    table_id,
                    page_id,
                    slot,
                    xmax,
                    old,
                })
            }
            WalRecordType::ClearSlot => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let slot = read_u16(&mut input).map_err(map_err)?;
                Ok(WalRecord::ClearSlot {
                    table_id,
                    page_id,
                    slot,
                })
            }
            WalRecordType::PageImage => {
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let image = decode_bytes(&mut input).map_err(map_err)?;
                Ok(WalRecord::PageImage { page_id, image })
            }
            WalRecordType::LeafCompaction => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let image = decode_bytes(&mut input).map_err(map_err)?;
                let retired_overflow = decode_drop_page_list(input, offset)?;
                if table_id.0 == 0 || page_id.is_none() {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "missing compacted leaf owner or page id".into(),
                    });
                }
                Ok(WalRecord::LeafCompaction {
                    table_id,
                    page_id,
                    image,
                    retired_overflow,
                })
            }
            WalRecordType::TreeSplit => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let new_root = PageId(read_u32(&mut input).map_err(map_err)?);
                let count = read_u32(&mut input).map_err(map_err)? as usize;
                if count < 2 || count > input.len() / 8 {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "invalid split page count".into(),
                    });
                }
                let mut pages = Vec::new();
                for _ in 0..count {
                    let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                    let image = decode_bytes(&mut input).map_err(map_err)?;
                    pages.push((page_id, image));
                }
                Ok(WalRecord::TreeSplit {
                    table_id,
                    new_root,
                    pages,
                })
            }
            WalRecordType::TreeUnlink => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let count = read_u32(&mut input).map_err(map_err)? as usize;
                // At least the parent and the neighbour that takes over the keys.
                if count < 2 || count > input.len() / 8 {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "invalid unlink page count".into(),
                    });
                }
                let mut pages = Vec::new();
                for _ in 0..count {
                    let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                    let image = decode_bytes(&mut input).map_err(map_err)?;
                    pages.push((page_id, image));
                }
                let retired = decode_drop_page_list(input, offset)?;
                Ok(WalRecord::TreeUnlink {
                    table_id,
                    pages,
                    retired,
                })
            }
            WalRecordType::FreePages => Ok(WalRecord::FreePages {
                table_id: TableId(read_u32(&mut input).map_err(map_err)?),
                pages: decode_drop_page_list(input, offset)?,
            }),
            WalRecordType::UpdateColumns => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let slot = read_u16(&mut input).map_err(map_err)?;
                let count = read_u32(&mut input).map_err(map_err)? as usize;
                if count > input.len() / 3 {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "invalid update column count".into(),
                    });
                }
                let mut updates = Vec::new();
                for _ in 0..count {
                    let col = read_u16(&mut input).map_err(map_err)?;
                    let value = Value::decode(&mut input).map_err(map_err)?;
                    updates.push((col, value));
                }
                let old = OldBytes::decode(&mut input).map_err(map_err)?;
                Ok(WalRecord::UpdateColumns {
                    table_id,
                    page_id,
                    slot,
                    updates,
                    old,
                })
            }
            WalRecordType::DropTable => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let catalog_image = decode_bytes(&mut input).map_err(map_err)?;
                let pages = decode_drop_page_list(input, offset)?;
                if table_id.0 == 0 || pages.is_empty() {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "missing drop table or page ids".into(),
                    });
                }
                Ok(WalRecord::DropTable {
                    table_id,
                    pages,
                    catalog_image,
                })
            }
            WalRecordType::TruncateTable => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let catalog_image = decode_bytes(&mut input).map_err(map_err)?;
                let pages = decode_drop_page_list(input, offset)?;
                if table_id.0 == 0 || pages.is_empty() {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "missing truncate table or page ids".into(),
                    });
                }
                Ok(WalRecord::TruncateTable {
                    table_id,
                    pages,
                    catalog_image,
                })
            }
            WalRecordType::IndexInsert => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let index_id = IndexId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let key = decode_bytes(&mut input).map_err(map_err)?;
                let old = OldBytes::decode(&mut input).map_err(map_err)?;
                Ok(WalRecord::IndexInsert {
                    table_id,
                    index_id,
                    page_id,
                    key,
                    old,
                })
            }
            WalRecordType::IndexInsertMany => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let index_id = IndexId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let count = read_u32(&mut input).map_err(map_err)? as usize;
                let invalid = |reason: &str| Error::CorruptWal {
                    offset,
                    reason: reason.into(),
                };
                // Each key has a length.
                if count == 0 || count > input.len() / size_of::<u16>() {
                    return Err(invalid("invalid number of index entries"));
                }
                let mut keys: Vec<Vec<u8>> = Vec::with_capacity(count);
                for _ in 0..count {
                    let len = read_u16(&mut input).map_err(map_err)? as usize;
                    let Some((key, rest)) = input.split_at_checked(len) else {
                        return Err(invalid("an index entry is cut off"));
                    };
                    if keys.last().is_some_and(|last| last.as_slice() >= key) {
                        return Err(invalid("index entries are not in order"));
                    }
                    keys.push(key.to_vec());
                    input = rest;
                }
                let old = OldBytes::decode(&mut input).map_err(map_err)?;
                Ok(WalRecord::IndexInsertMany {
                    table_id,
                    index_id,
                    page_id,
                    keys,
                    old,
                })
            }
            WalRecordType::IndexDelete => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let index_id = IndexId(read_u32(&mut input).map_err(map_err)?);
                let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                let key = decode_bytes(&mut input).map_err(map_err)?;
                let old = OldBytes::decode(&mut input).map_err(map_err)?;
                Ok(WalRecord::IndexDelete {
                    table_id,
                    index_id,
                    page_id,
                    key,
                    old,
                })
            }
            WalRecordType::IndexTreeSplit => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let index_id = IndexId(read_u32(&mut input).map_err(map_err)?);
                let new_root = PageId(read_u32(&mut input).map_err(map_err)?);
                let count = read_u32(&mut input).map_err(map_err)? as usize;
                if count < 2 || count > input.len() / 8 {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "invalid index split page count".into(),
                    });
                }
                let mut pages = Vec::new();
                for _ in 0..count {
                    let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                    let image = decode_bytes(&mut input).map_err(map_err)?;
                    pages.push((page_id, image));
                }
                Ok(WalRecord::IndexTreeSplit {
                    table_id,
                    index_id,
                    new_root,
                    pages,
                })
            }
            WalRecordType::IndexTreeUnlink => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let index_id = IndexId(read_u32(&mut input).map_err(map_err)?);
                let count = read_u32(&mut input).map_err(map_err)? as usize;
                // At least the parent and the neighbour that takes over the keys.
                if count < 2 || count > input.len() / 8 {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "invalid index unlink page count".into(),
                    });
                }
                let mut pages = Vec::new();
                for _ in 0..count {
                    let page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                    let image = decode_bytes(&mut input).map_err(map_err)?;
                    pages.push((page_id, image));
                }
                let retired = decode_drop_page_list(input, offset)?;
                Ok(WalRecord::IndexTreeUnlink {
                    table_id,
                    index_id,
                    pages,
                    retired,
                })
            }
            WalRecordType::DropIndex => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let index_id = IndexId(read_u32(&mut input).map_err(map_err)?);
                let catalog_image = decode_bytes(&mut input).map_err(map_err)?;
                let pages = decode_drop_page_list(input, offset)?;
                if table_id.0 == 0 || index_id.0 == 0 || pages.is_empty() {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "missing drop index or page ids".into(),
                    });
                }
                Ok(WalRecord::DropIndex {
                    table_id,
                    index_id,
                    pages,
                    catalog_image,
                })
            }
            WalRecordType::IndexBuildBegin => {
                let table_id = TableId(read_u32(&mut input).map_err(map_err)?);
                let index_id = IndexId(read_u32(&mut input).map_err(map_err)?);
                let root_page_id = PageId(read_u32(&mut input).map_err(map_err)?);
                if table_id.0 == 0 || index_id.0 == 0 || root_page_id.is_none() {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "missing index build owner or root page".into(),
                    });
                }
                Ok(WalRecord::IndexBuildBegin {
                    table_id,
                    index_id,
                    root_page_id,
                })
            }
            WalRecordType::LogicalDeltaChunk => {
                let seq = read_u32(&mut input).map_err(map_err)?;
                let is_last_raw = read_u8(&mut input).map_err(map_err)?;
                if is_last_raw > 1 {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: format!("invalid LogicalDeltaChunk is_last flag {is_last_raw}"),
                    });
                }
                let payload = decode_bytes(&mut input).map_err(map_err)?;
                Ok(WalRecord::LogicalDeltaChunk {
                    seq,
                    is_last: is_last_raw != 0,
                    payload,
                })
            }
            WalRecordType::LogicalDdl => {
                let commit_ts = read_u64(&mut input).map_err(map_err)?;
                let payload = decode_bytes(&mut input).map_err(map_err)?;
                Ok(WalRecord::LogicalDdl { commit_ts, payload })
            }
            WalRecordType::TxnCommit => {
                let txn_id = TxnId(read_u64(&mut input).map_err(map_err)?);
                let commit_ts = read_u64(&mut input).map_err(map_err)?;
                Ok(WalRecord::TxnCommit { txn_id, commit_ts })
            }
            WalRecordType::TxnAbort => {
                let txn_id = TxnId(read_u64(&mut input).map_err(map_err)?);
                Ok(WalRecord::TxnAbort { txn_id })
            }
            WalRecordType::Checkpoint => {
                let checkpoint_lsn = Lsn(read_u64(&mut input).map_err(map_err)?);
                let next_txn_id = TxnId(read_u64(&mut input).map_err(map_err)?);
                let next_commit_ts = read_u64(&mut input).map_err(map_err)?;
                let committed_head = read_u64(&mut input).map_err(map_err)?;
                let cdc_flushed_commit_ts = read_u64(&mut input).map_err(map_err)?;
                let settled_before = TxnId(read_u64(&mut input).map_err(map_err)?);
                // Check the counts before reserving memory for them.
                let invalid = |reason: &str| Error::CorruptWal {
                    offset,
                    reason: reason.into(),
                };
                let c_len = read_u32(&mut input).map_err(map_err)? as usize;
                if c_len > input.len() / 16 {
                    return Err(invalid("invalid checkpoint committed transaction count"));
                }
                let mut committed_txns = Vec::with_capacity(c_len);
                for _ in 0..c_len {
                    let tid = TxnId(read_u64(&mut input).map_err(map_err)?);
                    let ts = read_u64(&mut input).map_err(map_err)?;
                    committed_txns.push((tid, ts));
                }
                let a_len = read_u32(&mut input).map_err(map_err)? as usize;
                if a_len > input.len() / 8 {
                    return Err(invalid("invalid checkpoint aborted transaction count"));
                }
                let mut aborted_txns = Vec::with_capacity(a_len);
                for _ in 0..a_len {
                    aborted_txns.push(TxnId(read_u64(&mut input).map_err(map_err)?));
                }
                Ok(WalRecord::Checkpoint {
                    checkpoint_lsn,
                    next_txn_id,
                    next_commit_ts,
                    committed_head,
                    cdc_flushed_commit_ts,
                    settled_before,
                    committed_txns,
                    aborted_txns,
                })
            }
        }
    }
}

/// `pages` have to be in ascending order.
fn encode_drop_page_list(pages: &[PageId], out: &mut Vec<u8>) {
    debug_assert!(pages.is_sorted());
    // A bitmap bounds the frame size for dense drops even when a
    // fixed-width page list would exceed the u32 WAL payload length.
    let max_page = pages.last().map_or(0, |id| id.0 as usize);
    let bitmap_len = max_page / 8 + 1;
    if pages.len() <= bitmap_len / 4 {
        out.push(0);
        out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
        for page_id in pages {
            out.extend_from_slice(&page_id.0.to_le_bytes());
        }
    } else {
        out.push(1);
        let start = out.len();
        out.resize(start + bitmap_len, 0);
        for page_id in pages {
            let id = page_id.0 as usize;
            out[start + id / 8] |= 1 << (id % 8);
        }
    }
}

fn decode_drop_page_list(input: &[u8], offset: u64) -> Result<Vec<PageId>> {
    let map_err = |e: Error| Error::CorruptWal {
        offset,
        reason: format!("payload decode error: {e}"),
    };
    let invalid = |reason: &str| Error::CorruptWal {
        offset,
        reason: reason.into(),
    };
    let (&encoding, mut page_bytes) = input
        .split_first()
        .ok_or_else(|| invalid("missing drop page encoding"))?;
    let mut pages = Vec::new();
    match encoding {
        0 => {
            let count = read_u32(&mut page_bytes).map_err(map_err)? as usize;
            if !page_bytes.len().is_multiple_of(4) || count != page_bytes.len() / 4 {
                return Err(invalid("invalid drop page count"));
            }
            let mut previous = PageId::CATALOG;
            for _ in 0..count {
                let page_id = PageId(read_u32(&mut page_bytes).map_err(map_err)?);
                if page_id <= previous {
                    return Err(invalid("drop page ids must be ascending and unique"));
                }
                pages.push(page_id);
                previous = page_id;
            }
        }
        1 => {
            if page_bytes.len() > u32::MAX as usize / 8 + 1
                || page_bytes.first().is_none_or(|first| first & 0b11 != 0)
            {
                return Err(invalid("invalid drop page bitmap"));
            }
            for (index, &byte) in page_bytes.iter().enumerate() {
                let mut remaining = byte;
                while remaining != 0 {
                    let bit = remaining.trailing_zeros();
                    pages.push(PageId((index as u32) * 8 + bit));
                    remaining &= remaining - 1;
                }
            }
        }
        _ => return Err(invalid("unknown drop page encoding")),
    }
    Ok(pages)
}

// Test-only override of `max_frame_payload_len`. Thread-local so lowering it inside one
// `#[test]` can never leak into tests running in parallel on other threads. It exists because
// the real ceiling (`u32::MAX`) cannot be reached without a 4 GiB allocation.
#[cfg(test)]
thread_local! {
    static TEST_MAX_FRAME_PAYLOAD_LEN: std::cell::Cell<usize> =
        const { std::cell::Cell::new(u32::MAX as usize) };
}

/// Override the frame payload ceiling for the current thread (tests only).
#[cfg(test)]
pub(crate) fn set_test_max_frame_payload_len(limit: usize) {
    TEST_MAX_FRAME_PAYLOAD_LEN.with(|cell| cell.set(limit));
}

/// Largest payload the frame header's `u32` `payload_len` field can describe.
#[inline]
fn max_frame_payload_len() -> usize {
    #[cfg(test)]
    {
        TEST_MAX_FRAME_PAYLOAD_LEN.with(|cell| cell.get())
    }
    #[cfg(not(test))]
    {
        u32::MAX as usize
    }
}

/// Encode a complete checksummed WAL frame into `out`.
///
/// A payload that does not fit the frame header's `u32` `payload_len` is **rejected** rather
/// than encoded with a truncated length: a truncated length would still pass its own CRC check
/// over the short byte range it claims, so recovery would classify the frame as a torn tail and
/// silently discard the whole WAL suffix. On failure `out` is truncated back to its entry length
/// so no partial frame is left behind in a shared append buffer.
pub fn encode_wal_frame(
    lsn: Lsn,
    txn_id: TxnId,
    record: &WalRecord,
    out: &mut Vec<u8>,
) -> Result<()> {
    let start = out.len();
    out.resize(start + WAL_FRAME_HEADER_SIZE, 0);
    record.encode_payload(out);
    let true_payload_len = out.len() - start - WAL_FRAME_HEADER_SIZE;
    let limit = max_frame_payload_len();
    let payload_len = match u32::try_from(true_payload_len) {
        Ok(len) if true_payload_len <= limit => len,
        _ => {
            out.truncate(start);
            return Err(Error::Unsupported(format!(
                "WAL record {:?} payload is {true_payload_len} bytes, which exceeds the \
                 {limit} byte WAL frame payload limit",
                record.record_type(),
            )));
        }
    };

    out[start..start + 4].copy_from_slice(&WAL_MAGIC.to_le_bytes());
    out[start + 8..start + 16].copy_from_slice(&lsn.0.to_le_bytes());
    out[start + 16..start + 24].copy_from_slice(&txn_id.0.to_le_bytes());
    out[start + 24] = record.record_type() as u8;
    out[start + 25..start + 28].copy_from_slice(&[0u8; 3]);
    out[start + 28..start + 32].copy_from_slice(&payload_len.to_le_bytes());

    let csum = crc32c(&out[start + 8..]);
    out[start + 4..start + 8].copy_from_slice(&csum.to_le_bytes());
    Ok(())
}

/// Fields of a WAL frame header whose magic and record type have been validated.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WalFrameHeader {
    stored_csum: u32,
    lsn: Lsn,
    txn_id: TxnId,
    rtype: WalRecordType,
    payload_len: usize,
}

impl WalFrameHeader {
    #[inline]
    pub(crate) fn payload_len(&self) -> usize {
        self.payload_len
    }
}

/// Validate and parse a [`WAL_FRAME_HEADER_SIZE`]-byte header found at file offset `at`.
pub(crate) fn decode_wal_frame_header(header: &[u8], at: u64) -> Result<WalFrameHeader> {
    if header.len() < WAL_FRAME_HEADER_SIZE {
        return Err(Error::CorruptWal {
            offset: at,
            reason: "truncated WAL frame header".into(),
        });
    }
    let magic = u32::from_le_bytes(header[0..4].try_into().unwrap());
    if magic != WAL_MAGIC {
        return Err(Error::CorruptWal {
            offset: at,
            reason: format!("invalid WAL magic 0x{magic:08x}"),
        });
    }
    Ok(WalFrameHeader {
        stored_csum: u32::from_le_bytes(header[4..8].try_into().unwrap()),
        lsn: Lsn(u64::from_le_bytes(header[8..16].try_into().unwrap())),
        txn_id: TxnId(u64::from_le_bytes(header[16..24].try_into().unwrap())),
        rtype: WalRecordType::from_u8(header[24], at)?,
        payload_len: u32::from_le_bytes(header[28..32].try_into().unwrap()) as usize,
    })
}

/// The error for a frame at `at` whose payload extends `have` bytes short of `payload_len`.
pub(crate) fn truncated_wal_payload(at: u64, payload_len: usize, have: usize) -> Error {
    Error::CorruptWal {
        offset: at,
        reason: format!("truncated WAL payload: need {payload_len} bytes, have {have}"),
    }
}

/// Check the CRC over `header[8..] || payload` and decode the record of a frame at `at`.
pub(crate) fn decode_wal_frame_body(
    header: &[u8],
    parsed: &WalFrameHeader,
    payload: &[u8],
    at: u64,
) -> Result<WalFrame> {
    let computed_csum = crc32c_update(crc32c(&header[8..WAL_FRAME_HEADER_SIZE]), payload);
    if computed_csum != parsed.stored_csum {
        return Err(Error::CorruptWal {
            offset: at,
            reason: format!(
                "WAL CRC32C mismatch: stored 0x{:08x}, computed 0x{computed_csum:08x}",
                parsed.stored_csum
            ),
        });
    }
    let record = WalRecord::decode_payload(parsed.rtype, payload, at)?;
    Ok(WalFrame {
        lsn: parsed.lsn,
        txn_id: parsed.txn_id,
        record,
        byte_offset: at,
    })
}

/// Decode one WAL frame from `bytes` starting at `offset`, returning `(frame, next_offset)`.
/// Returns `Ok(None)` if `offset == bytes.len()`.
pub fn decode_wal_frame(bytes: &[u8], offset: usize) -> Result<Option<(WalFrame, usize)>> {
    if offset >= bytes.len() {
        return Ok(None);
    }
    let at = offset as u64;
    let header = &bytes[offset..bytes.len().min(offset + WAL_FRAME_HEADER_SIZE)];
    let parsed = decode_wal_frame_header(header, at)?;
    let payload_start = offset + WAL_FRAME_HEADER_SIZE;
    let frame_end = payload_start + parsed.payload_len;
    if frame_end > bytes.len() {
        return Err(truncated_wal_payload(
            at,
            parsed.payload_len,
            bytes.len() - payload_start,
        ));
    }
    let frame = decode_wal_frame_body(header, &parsed, &bytes[payload_start..frame_end], at)?;
    Ok(Some((frame, frame_end)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `encode_wal_frame` must reject a payload that cannot be described by the frame header's
    /// `u32` `payload_len` instead of silently storing a truncated length. A truncated length
    /// still passes its own CRC over the shorter range it claims, so recovery would classify the
    /// frame as a torn tail and discard the entire WAL suffix.
    #[test]
    fn encode_wal_frame_rejects_oversized_payload_and_leaves_the_buffer_untouched() {
        let record = WalRecord::LogicalDeltaChunk {
            seq: 3,
            is_last: true,
            payload: vec![0xA5; 4096],
        };
        // The true ceiling is `u32::MAX`; reaching it needs a 4 GiB allocation, so the limit is
        // lowered for this thread only. The rejection logic under test is identical.
        set_test_max_frame_payload_len(1024);

        // A frame already buffered ahead of the failing one must survive untouched: `out` is the
        // shared `WalManager` append buffer in production.
        let mut out = Vec::new();
        encode_wal_frame(
            Lsn(1),
            TxnId(7),
            &WalRecord::TxnAbort { txn_id: TxnId(7) },
            &mut out,
        )
        .unwrap();
        let prefix = out.clone();

        let err = encode_wal_frame(Lsn(2), TxnId(7), &record, &mut out).unwrap_err();
        match &err {
            Error::Unsupported(msg) => {
                assert!(msg.contains("LogicalDeltaChunk"), "{msg}");
                assert!(msg.contains("1024"), "{msg}");
                // The *true* payload length, not a truncated one.
                assert!(msg.contains("4105"), "{msg}");
            }
            other => panic!("expected Error::Unsupported, got {other:?}"),
        }
        assert_eq!(out, prefix, "failed encode must leave no partial frame");

        // Restore the real ceiling: the same record now encodes and round-trips.
        set_test_max_frame_payload_len(u32::MAX as usize);
        encode_wal_frame(Lsn(2), TxnId(7), &record, &mut out).unwrap();
        let (first, next) = decode_wal_frame(&out, 0).unwrap().unwrap();
        assert!(matches!(first.record, WalRecord::TxnAbort { .. }));
        let (second, end) = decode_wal_frame(&out, next).unwrap().unwrap();
        assert_eq!(second.record, record);
        assert_eq!(end, out.len());
    }

    /// `u32::MAX` bytes is the largest payload the header can describe, so it must be accepted
    /// while `u32::MAX + 1` must not. Asserted through the configurable ceiling to avoid a
    /// multi-gigabyte allocation.
    #[test]
    fn frame_payload_length_boundary_is_u32_max() {
        let record = WalRecord::LogicalDeltaChunk {
            seq: 0,
            is_last: true,
            payload: vec![0u8; 64],
        };
        let mut encoded = Vec::new();
        encode_wal_frame(Lsn(1), TxnId::NONE, &record, &mut encoded).unwrap();
        let exact = encoded.len() - WAL_FRAME_HEADER_SIZE;

        set_test_max_frame_payload_len(exact);
        let mut at_limit = Vec::new();
        encode_wal_frame(Lsn(1), TxnId::NONE, &record, &mut at_limit).unwrap();
        assert_eq!(at_limit, encoded);

        set_test_max_frame_payload_len(exact - 1);
        let mut over = Vec::new();
        assert!(matches!(
            encode_wal_frame(Lsn(1), TxnId::NONE, &record, &mut over),
            Err(Error::Unsupported(_))
        ));
        assert!(over.is_empty());
        set_test_max_frame_payload_len(u32::MAX as usize);
    }

    /// The counts are only as good as the checksum, so a damaged one must not reserve memory for
    /// billions of transactions.
    #[test]
    fn checkpoint_counts_are_checked_before_memory_is_reserved() {
        let record = WalRecord::Checkpoint {
            checkpoint_lsn: Lsn(9),
            next_txn_id: TxnId(8),
            next_commit_ts: 7,
            committed_head: 6,
            cdc_flushed_commit_ts: 5,
            settled_before: TxnId(4),
            committed_txns: vec![(TxnId(4), 5), (TxnId(6), 6)],
            aborted_txns: vec![TxnId(5), TxnId(7), TxnId(3)],
        };
        let mut bytes = Vec::new();
        encode_wal_frame(Lsn(9), TxnId::NONE, &record, &mut bytes).unwrap();
        let (decoded, end) = decode_wal_frame(&bytes, 0).unwrap().unwrap();
        assert_eq!((decoded.record, end), (record, bytes.len()));

        let committed_at = WAL_FRAME_HEADER_SIZE + 6 * 8;
        let aborted_at = committed_at + 4 + 2 * 16;
        // Behind the committed transactions are 28 more bytes, enough for one more.
        for (at, stored, too_many, list) in [
            (committed_at, 2, 4, "committed"),
            (aborted_at, 3, 4, "aborted"),
        ] {
            let field = at..at + 4;
            assert_eq!(bytes[field.clone()], u32::to_le_bytes(stored));
            for count in [too_many, 0x7a00_0000, u32::MAX] {
                let mut damaged = bytes.clone();
                damaged[field.clone()].copy_from_slice(&count.to_le_bytes());
                let checksum = crc32c(&damaged[8..]);
                damaged[4..8].copy_from_slice(&checksum.to_le_bytes());
                match decode_wal_frame(&damaged, 0) {
                    Err(Error::CorruptWal { offset: 0, reason }) => assert_eq!(
                        reason,
                        format!("invalid checkpoint {list} transaction count")
                    ),
                    other => panic!("{list} {count}: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn drop_wal_round_trips_dense_and_sparse_page_ids() {
        let catalog = vec![0; 8192];
        for (pages, encoding) in [
            (vec![PageId(2), PageId(3), PageId(4)], 1),
            (vec![PageId(2), PageId(u32::MAX - 1)], 0),
        ] {
            let record = WalRecord::DropTable {
                table_id: TableId(42),
                pages,
                catalog_image: catalog.clone(),
            };
            let mut bytes = Vec::new();
            encode_wal_frame(Lsn(7), TxnId::NONE, &record, &mut bytes).unwrap();
            assert_eq!(bytes[WAL_FRAME_HEADER_SIZE + 8 + catalog.len()], encoding);
            let (decoded, end) = decode_wal_frame(&bytes, 0).unwrap().unwrap();
            assert_eq!(decoded.record, record);
            assert_eq!(end, bytes.len());
        }
    }

    #[test]
    fn truncate_wal_round_trips_dense_and_sparse_page_ids() {
        let catalog = vec![0x5A; 4096];
        for (pages, encoding) in [
            (vec![PageId(2), PageId(3), PageId(4)], 1),
            (vec![PageId(2), PageId(u32::MAX - 1)], 0),
        ] {
            let record = WalRecord::TruncateTable {
                table_id: TableId(42),
                pages,
                catalog_image: catalog.clone(),
            };
            let mut bytes = Vec::new();
            encode_wal_frame(Lsn(8), TxnId::NONE, &record, &mut bytes).unwrap();
            assert_eq!(bytes[WAL_FRAME_HEADER_SIZE + 8 + catalog.len()], encoding);
            let (decoded, end) = decode_wal_frame(&bytes, 0).unwrap().unwrap();
            assert_eq!(decoded.record, record);
            assert_eq!(end, bytes.len());
        }
    }

    #[test]
    fn leaf_compaction_round_trips_with_and_without_retired_chains() {
        let image = vec![0xCD; 8192];
        for retired_overflow in [
            vec![],
            vec![PageId(4), PageId(5), PageId(6)],
            vec![PageId(3), PageId(u32::MAX - 1)],
        ] {
            let record = WalRecord::LeafCompaction {
                table_id: TableId(3),
                page_id: PageId(2),
                image: image.clone(),
                retired_overflow,
            };
            let mut bytes = Vec::new();
            encode_wal_frame(Lsn(9), TxnId::NONE, &record, &mut bytes).unwrap();
            let (decoded, end) = decode_wal_frame(&bytes, 0).unwrap().unwrap();
            assert_eq!(decoded.record, record);
            assert_eq!(end, bytes.len());
        }
    }

    #[test]
    fn tree_unlink_round_trips_and_needs_two_images() {
        let image = |id: u32| (PageId(id), vec![id as u8; 64]);
        for (pages, valid) in [
            (vec![image(3), image(4)], true),
            (vec![image(3), image(4), image(9)], true),
            (vec![image(3)], false),
        ] {
            let record = WalRecord::TreeUnlink {
                table_id: TableId(3),
                pages,
                retired: vec![PageId(5), PageId(6), PageId(1000)],
            };
            let mut bytes = Vec::new();
            encode_wal_frame(Lsn(9), TxnId::NONE, &record, &mut bytes).unwrap();
            match decode_wal_frame(&bytes, 0) {
                Ok(Some((decoded, end))) => {
                    assert!(valid);
                    assert_eq!((decoded.record, end), (record, bytes.len()));
                }
                other => assert!(!valid, "{other:?}"),
            }
        }
    }

    #[test]
    fn counts_and_order_of_index_entries_are_checked() {
        let record = |keys: &[&[u8]]| WalRecord::IndexInsertMany {
            table_id: TableId(2),
            index_id: IndexId(5),
            page_id: PageId(11),
            keys: keys.iter().map(|key| key.to_vec()).collect(),
            old: OldBytes::default(),
        };
        let decode =
            |bytes: &[u8]| WalRecord::decode_payload(WalRecordType::IndexInsertMany, bytes, 0);
        let mut bytes = Vec::new();
        record(&[b"", b"a", b"bc"]).encode_payload(&mut bytes);
        assert_eq!(decode(&bytes).unwrap(), record(&[b"", b"a", b"bc"]));
        assert_eq!(bytes[12..16], 3u32.to_le_bytes());
        for count in [0, 4, 5, 1 << 20, u32::MAX] {
            bytes[12..16].copy_from_slice(&count.to_le_bytes());
            assert!(
                matches!(decode(&bytes), Err(Error::CorruptWal { .. })),
                "{count}"
            );
        }
        for keys in [[&b"b"[..], b"a"], [b"a", b"a"]] {
            bytes.clear();
            record(&keys).encode_payload(&mut bytes);
            assert!(matches!(decode(&bytes), Err(Error::CorruptWal { .. })));
        }
        for len in 0..bytes.len() {
            assert!(decode(&bytes[..len]).is_err());
        }
    }

    #[test]
    fn index_wal_records_round_trip() {
        let records = vec![
            WalRecord::IndexInsertMany {
                table_id: TableId(2),
                index_id: IndexId(5),
                page_id: PageId(11),
                keys: vec![vec![1, 2, 3], vec![1, 2, 4, 5], vec![9; 300]],
                old: OldBytes::default(),
            },
            WalRecord::IndexInsert {
                table_id: TableId(2),
                index_id: IndexId(5),
                page_id: PageId(11),
                key: vec![1, 2, 3, 4, 5, 6, 7, 8, 9],
                old: OldBytes::default(),
            },
            WalRecord::IndexDelete {
                table_id: TableId(2),
                index_id: IndexId(5),
                page_id: PageId(11),
                key: vec![1, 2, 3, 4, 5, 6, 7, 8, 9],
                old: OldBytes::default(),
            },
            WalRecord::IndexTreeSplit {
                table_id: TableId(2),
                index_id: IndexId(5),
                new_root: PageId(14),
                pages: vec![(PageId(11), vec![0xAA; 64]), (PageId(14), vec![0xBB; 64])],
            },
            WalRecord::IndexTreeUnlink {
                table_id: TableId(2),
                index_id: IndexId(5),
                pages: vec![(PageId(11), vec![0xAA; 64]), (PageId(14), vec![0xBB; 64])],
                retired: vec![PageId(12), PageId(13)],
            },
            WalRecord::FreePages {
                table_id: TableId(42),
                pages: vec![PageId(3), PageId(9)],
            },
            WalRecord::DropIndex {
                table_id: TableId(2),
                index_id: IndexId(5),
                pages: vec![PageId(11), PageId(12), PageId(14)],
                catalog_image: vec![0; 128],
            },
            WalRecord::IndexBuildBegin {
                table_id: TableId(2),
                index_id: IndexId(5),
                root_page_id: PageId(11),
            },
        ];
        for (i, record) in records.into_iter().enumerate() {
            let mut bytes = Vec::new();
            encode_wal_frame(Lsn(i as u64 + 1), TxnId::NONE, &record, &mut bytes).unwrap();
            let (decoded, end) = decode_wal_frame(&bytes, 0).unwrap().unwrap();
            assert_eq!(decoded.record, record);
            assert_eq!(end, bytes.len());
        }
    }
}
