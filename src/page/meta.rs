//! MetaPage (Page 0 superblock) and CatalogPage (Page 1 table, index & schema directory).

use crate::error::{Error, Result};
use crate::page::{
    PAGE_HEADER_SIZE, PageHeader, PageType, stamp_page_checksum, verify_page_checksum,
};
use crate::types::{
    IndexDef, Lsn, PageId, RowId, TableId, TableSchema, TxnId, ViewId, decode_str, encode_str,
    read_u8, read_u32, read_u64,
};

pub const FILE_MAGIC: &[u8; 8] = b"PAXDB001";
/// On-disk format version (Format v1: pure relational PAX B+ tree, IEEE-754 total-order
/// secondary indexes, durable view catalog, and logical Z-set CDC metadata).
/// Read paths require exact equality in both directions; there is no in-place migration or
/// downgrade (see `docs/STORAGE_FORMAT.md`).
pub const FORMAT_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaPageData {
    pub page_size: u32,
    pub next_page_id: u32,
    pub free_list_head: PageId,
    pub catalog_page_id: PageId,
    pub next_table_id: u32,
    pub next_index_id: u32,
    pub next_view_id: u32,
    pub checkpoint_lsn: Lsn,
    pub next_txn_id: TxnId,
    pub next_commit_ts: u64,
    pub cdc_flushed_commit_ts: u64,
    pub lsn: Lsn,
}

impl MetaPageData {
    pub fn new(page_size: usize) -> Self {
        Self {
            page_size: page_size as u32,
            next_page_id: 2, // Page 0 = Meta, Page 1 = Catalog
            free_list_head: PageId::NONE,
            catalog_page_id: PageId::CATALOG,
            next_table_id: 1,
            next_index_id: 1,
            next_view_id: 1,
            checkpoint_lsn: Lsn::ZERO,
            next_txn_id: TxnId(1),
            next_commit_ts: 1,
            cdc_flushed_commit_ts: 0,
            lsn: Lsn::ZERO,
        }
    }

    pub fn write_to(&self, buf: &mut [u8]) {
        buf.fill(0);
        PageHeader {
            page_type: PageType::Meta,
            flags: 0,
            checksum: 0,
            page_id: PageId::META,
            table_id: TableId(0),
            lsn: self.lsn,
            schema_version: FORMAT_VERSION,
        }
        .write_to(buf);
        buf[32..40].copy_from_slice(FILE_MAGIC);
        buf[40..44].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        buf[44..48].copy_from_slice(&self.page_size.to_le_bytes());
        buf[48..52].copy_from_slice(&self.next_page_id.to_le_bytes());
        buf[52..56].copy_from_slice(&self.free_list_head.0.to_le_bytes());
        buf[56..60].copy_from_slice(&self.catalog_page_id.0.to_le_bytes());
        buf[60..64].copy_from_slice(&self.next_table_id.to_le_bytes());
        buf[64..72].copy_from_slice(&self.checkpoint_lsn.0.to_le_bytes());
        buf[72..80].copy_from_slice(&self.next_txn_id.0.to_le_bytes());
        buf[80..88].copy_from_slice(&self.next_commit_ts.to_le_bytes());
        buf[88..92].copy_from_slice(&self.next_index_id.to_le_bytes());
        buf[92..96].copy_from_slice(&self.next_view_id.to_le_bytes());
        buf[96..104].copy_from_slice(&self.cdc_flushed_commit_ts.to_le_bytes());
        stamp_page_checksum(buf);
    }

    pub fn read_from(buf: &[u8]) -> Result<Self> {
        let hdr = verify_page_checksum(buf, Some(PageId::META))?;
        if hdr.page_type != PageType::Meta {
            return Err(Error::CorruptPage {
                page_id: PageId::META,
                reason: format!("expected Meta page, got {:?}", hdr.page_type),
            });
        }
        if &buf[32..40] != FILE_MAGIC {
            return Err(Error::CorruptPage {
                page_id: PageId::META,
                reason: "invalid file magic in MetaPage".into(),
            });
        }
        let format_version = u32::from_le_bytes(buf[40..44].try_into().unwrap());
        if format_version != FORMAT_VERSION {
            return Err(Error::UnsupportedFormatVersion {
                found: format_version,
                expected: FORMAT_VERSION,
            });
        }
        Ok(Self {
            page_size: u32::from_le_bytes(buf[44..48].try_into().unwrap()),
            next_page_id: u32::from_le_bytes(buf[48..52].try_into().unwrap()),
            free_list_head: PageId(u32::from_le_bytes(buf[52..56].try_into().unwrap())),
            catalog_page_id: PageId(u32::from_le_bytes(buf[56..60].try_into().unwrap())),
            next_table_id: u32::from_le_bytes(buf[60..64].try_into().unwrap()),
            next_index_id: u32::from_le_bytes(buf[88..92].try_into().unwrap()),
            next_view_id: u32::from_le_bytes(buf[92..96].try_into().unwrap()),
            checkpoint_lsn: Lsn(u64::from_le_bytes(buf[64..72].try_into().unwrap())),
            next_txn_id: TxnId(u64::from_le_bytes(buf[72..80].try_into().unwrap())),
            next_commit_ts: u64::from_le_bytes(buf[80..88].try_into().unwrap()),
            cdc_flushed_commit_ts: u64::from_le_bytes(buf[96..104].try_into().unwrap()),
            lsn: hdr.lsn,
        })
    }
}

/// Persistent catalog entry for one table.
#[derive(Debug, Clone, PartialEq)]
pub struct TableCatalogEntry {
    pub schema: TableSchema,
    pub root_page_id: PageId,
    pub next_row_id: RowId,
    pub avg_varlen_budget: u32,
}

/// Persistent catalog entry for one secondary index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexCatalogEntry {
    pub def: IndexDef,
    pub root_page_id: PageId,
}

/// Maintenance mode for a durable DBSP materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum ViewRefreshMode {
    /// Updated synchronously in Stage 3 commit order (default; read-your-writes consistent).
    #[default]
    Sync = 0,
    /// Updated asynchronously by a background worker tailing `CdcReader`.
    Async = 1,
}

impl ViewRefreshMode {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Sync),
            1 => Ok(Self::Async),
            _ => Err(Error::InvalidSchema(format!(
                "unknown ViewRefreshMode tag {v}"
            ))),
        }
    }
}

/// Persistent catalog entry for one durable DBSP materialized view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewCatalogEntry {
    pub view_id: ViewId,
    pub name: String,
    pub sql_definition: String,
    pub refresh_mode: ViewRefreshMode,
    pub source_table_ids: Vec<TableId>,
    pub created_at_commit_ts: u64,
}

impl ViewCatalogEntry {
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.view_id.0.to_le_bytes());
        encode_str(&self.name, out);
        encode_str(&self.sql_definition, out);
        out.push(self.refresh_mode as u8);
        out.extend_from_slice(&(self.source_table_ids.len() as u32).to_le_bytes());
        for tid in &self.source_table_ids {
            out.extend_from_slice(&tid.0.to_le_bytes());
        }
        out.extend_from_slice(&self.created_at_commit_ts.to_le_bytes());
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let view_id = ViewId(read_u32(input)?);
        let name = decode_str(input)?;
        let sql_definition = decode_str(input)?;
        let refresh_mode = ViewRefreshMode::from_u8(read_u8(input)?)?;
        let src_count = read_u32(input)? as usize;
        let mut source_table_ids = Vec::with_capacity(src_count);
        for _ in 0..src_count {
            source_table_ids.push(TableId(read_u32(input)?));
        }
        let created_at_commit_ts = read_u64(input)?;
        Ok(Self {
            view_id,
            name,
            sql_definition,
            refresh_mode,
            source_table_ids,
            created_at_commit_ts,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct CatalogData {
    pub tables: Vec<TableCatalogEntry>,
    pub indexes: Vec<IndexCatalogEntry>,
    pub views: Vec<ViewCatalogEntry>,
    pub lsn: Lsn,
}

impl CatalogData {
    pub fn write_to(&self, buf: &mut [u8]) -> Result<()> {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());
        for entry in &self.tables {
            entry.schema.encode(&mut payload);
            payload.extend_from_slice(&entry.root_page_id.0.to_le_bytes());
            payload.extend_from_slice(&entry.next_row_id.0.to_le_bytes());
            payload.extend_from_slice(&entry.avg_varlen_budget.to_le_bytes());
        }
        payload.extend_from_slice(&(self.indexes.len() as u32).to_le_bytes());
        for entry in &self.indexes {
            entry.def.encode(&mut payload);
            payload.extend_from_slice(&entry.root_page_id.0.to_le_bytes());
        }
        payload.extend_from_slice(&(self.views.len() as u32).to_le_bytes());
        for entry in &self.views {
            entry.encode(&mut payload);
        }
        let max_payload = buf.len() - PAGE_HEADER_SIZE - 4;
        if payload.len() > max_payload {
            return Err(Error::PageFull {
                page_id: PageId::CATALOG,
            });
        }
        buf.fill(0);
        PageHeader {
            page_type: PageType::Catalog,
            flags: 0,
            checksum: 0,
            page_id: PageId::CATALOG,
            table_id: TableId(0),
            lsn: self.lsn,
            schema_version: FORMAT_VERSION,
        }
        .write_to(buf);
        buf[32..36].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        buf[36..36 + payload.len()].copy_from_slice(&payload);
        stamp_page_checksum(buf);
        Ok(())
    }

    pub fn read_from(buf: &[u8]) -> Result<Self> {
        let hdr = verify_page_checksum(buf, Some(PageId::CATALOG))?;
        if hdr.page_type != PageType::Catalog {
            return Err(Error::CorruptPage {
                page_id: PageId::CATALOG,
                reason: format!("expected Catalog page, got {:?}", hdr.page_type),
            });
        }
        let payload_len = u32::from_le_bytes(buf[32..36].try_into().unwrap()) as usize;
        if 36 + payload_len > buf.len() {
            return Err(Error::CorruptPage {
                page_id: PageId::CATALOG,
                reason: "catalog payload length exceeds page size".into(),
            });
        }
        let mut slice = &buf[36..36 + payload_len];
        let count = read_u32(&mut slice)? as usize;
        let mut tables = Vec::with_capacity(count);
        for _ in 0..count {
            let schema = TableSchema::decode(&mut slice)?;
            let root_page_id = PageId(read_u32(&mut slice)?);
            let next_row_id = RowId(read_u64(&mut slice)?);
            let avg_varlen_budget = read_u32(&mut slice)?;
            tables.push(TableCatalogEntry {
                schema,
                root_page_id,
                next_row_id,
                avg_varlen_budget,
            });
        }
        let index_count = read_u32(&mut slice)? as usize;
        let mut indexes = Vec::with_capacity(index_count);
        for _ in 0..index_count {
            let def = IndexDef::decode(&mut slice)?;
            let root_page_id = PageId(read_u32(&mut slice)?);
            indexes.push(IndexCatalogEntry { def, root_page_id });
        }
        let view_count = read_u32(&mut slice)? as usize;
        let mut views = Vec::with_capacity(view_count);
        for _ in 0..view_count {
            views.push(ViewCatalogEntry::decode(&mut slice)?);
        }
        Ok(Self {
            tables,
            indexes,
            views,
            lsn: hdr.lsn,
        })
    }
}
