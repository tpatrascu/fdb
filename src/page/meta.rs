//! MetaPage (Page 0 superblock) and CatalogPage (Page 1 table, index & schema directory).

use crate::cdc::{CdcCaptureMode, CdcConfig};
use crate::error::{Error, Result};
use crate::exec::udf::FunctionId;
use crate::ingest::subscription::{MIN_ENCODED_SUBSCRIPTION_LEN, SubscriptionEntry};
use crate::page::{
    PAGE_HEADER_SIZE, PageHeader, PageType, stamp_page_checksum, verify_page_checksum,
};
use crate::sql::types::ColumnMeta;
use crate::types::{
    DataType, DatabaseId, IndexDef, IndexId, Lsn, PageId, RowId, SubscriptionId, TableId,
    TableSchema, TxnId, UserId, ViewId, decode_str, encode_str, read_u8, read_u32, read_u64,
};
pub use crate::types::{ViewRefreshMode, ViewTableBinding};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub const FILE_MAGIC: &[u8; 8] = b"PAXDB004";
/// Historical magics that must fail closed, never be reinterpreted: `format_version` numbers
/// have been reused across mutually incompatible layouts, so file identity -- not the version
/// number -- is what distinguishes an older on-disk format from this one.
const LEGACY_FILE_MAGICS: &[&[u8; 8]] = &[b"PAXDB001", b"PAXDB002", b"PAXDB003"];
/// On-disk format version (Format v1: pure relational PAX B+ tree, IEEE-754 total-order
/// secondary indexes, durable view catalog, and logical Z-set CDC metadata).
/// Read paths require exact equality in both directions; there is no in-place migration or
/// downgrade (see `docs/STORAGE_FORMAT.md`). The version number alone does not identify the
/// format: identity is enforced by `FILE_MAGIC`, and every magic in `LEGACY_FILE_MAGICS` fails
/// closed with `Error::UnsupportedFileFormat`.
pub const FORMAT_VERSION: u32 = 1;

/// Smallest on-disk size of one encoded `TableCatalogEntry`, used to bound an untrusted entry
/// count before reserving for it: `TableSchema` at its minimum (`table_id` u32 + `version` u32 +
/// an empty `name`'s u32 length prefix + `columns` u16 count = 14) + `root_page_id` (u32) +
/// `next_row_id` (u64) + `avg_varlen_budget` (u32) + `owner` (u32) + `creator` (u32). A real entry
/// is larger, so this is a true lower bound.
const MIN_ENCODED_TABLE_ENTRY_LEN: usize = 14 + 4 + 8 + 4 + 4 + 4;

/// Smallest on-disk size of one encoded `IndexCatalogEntry`: `IndexDef` at its minimum
/// (`index_id` u32 + `table_id` u32 + an empty `name`'s u32 length prefix + `column_indices` u16
/// count + `unique` u8 + `is_primary` u8 = 16) + `root_page_id` (u32).
const MIN_ENCODED_INDEX_ENTRY_LEN: usize = 16 + 4;

/// Smallest on-disk size of one encoded `ViewCatalogEntry`: `view_id` (u32) + empty `name` and
/// `sql_definition` (their u32 length prefixes) + `refresh_mode` (u8) + `source_table_ids` u32
/// count + `created_at_commit_ts` (u64) + the u32 counts of `output_names`, `source_view_ids`,
/// `table_bindings` and `function_ids`.
const MIN_ENCODED_VIEW_ENTRY_LEN: usize = 4 + 4 + 4 + 1 + 4 + 8 + 4 + 4 + 4 + 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaPageData {
    pub page_size: u32,
    pub next_page_id: u32,
    pub free_list_head: PageId,
    /// The length of the free list.
    pub free_pages: u32,
    pub catalog_page_id: PageId,
    pub next_table_id: u32,
    pub next_index_id: u32,
    pub next_view_id: u32,
    pub checkpoint_lsn: Lsn,
    pub next_txn_id: TxnId,
    pub next_commit_ts: u64,
    pub committed_head: u64,
    pub cdc_flushed_commit_ts: u64,
    pub database_id: DatabaseId,
    pub lsn: Lsn,
}

impl MetaPageData {
    pub fn new(page_size: usize, database_id: DatabaseId) -> Self {
        Self {
            page_size: page_size as u32,
            next_page_id: 2, // Page 0 = Meta, Page 1 = Catalog
            free_list_head: PageId::NONE,
            free_pages: 0,
            catalog_page_id: PageId::CATALOG,
            next_table_id: 1,
            next_index_id: 1,
            next_view_id: 1,
            checkpoint_lsn: Lsn::ZERO,
            next_txn_id: TxnId(1),
            next_commit_ts: 1,
            committed_head: 0,
            cdc_flushed_commit_ts: 0,
            database_id,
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
        buf[104..112].copy_from_slice(&self.committed_head.to_le_bytes());
        buf[96..104].copy_from_slice(&self.cdc_flushed_commit_ts.to_le_bytes());
        buf[112..128].copy_from_slice(&self.database_id.0);
        buf[128..132].copy_from_slice(&self.free_pages.to_le_bytes());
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
        let magic: [u8; 8] = buf[32..40].try_into().unwrap();
        if &magic != FILE_MAGIC {
            // A known historical magic is a compatibility failure, not corruption: reject it
            // before any field below is interpreted under this build's layout.
            if LEGACY_FILE_MAGICS.contains(&&magic) {
                return Err(Error::UnsupportedFileFormat {
                    found: magic,
                    expected: FILE_MAGIC,
                });
            }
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
        let database_id = DatabaseId(buf[112..128].try_into().unwrap());
        if database_id.is_zero() {
            return Err(Error::CorruptPage {
                page_id: PageId::META,
                reason: "the database has no ID; if an earlier build created it, create it again"
                    .into(),
            });
        }
        Ok(Self {
            page_size: u32::from_le_bytes(buf[44..48].try_into().unwrap()),
            next_page_id: u32::from_le_bytes(buf[48..52].try_into().unwrap()),
            free_list_head: PageId(u32::from_le_bytes(buf[52..56].try_into().unwrap())),
            free_pages: u32::from_le_bytes(buf[128..132].try_into().unwrap()),
            catalog_page_id: PageId(u32::from_le_bytes(buf[56..60].try_into().unwrap())),
            next_table_id: u32::from_le_bytes(buf[60..64].try_into().unwrap()),
            next_index_id: u32::from_le_bytes(buf[88..92].try_into().unwrap()),
            next_view_id: u32::from_le_bytes(buf[92..96].try_into().unwrap()),
            checkpoint_lsn: Lsn(u64::from_le_bytes(buf[64..72].try_into().unwrap())),
            next_txn_id: TxnId(u64::from_le_bytes(buf[72..80].try_into().unwrap())),
            next_commit_ts: u64::from_le_bytes(buf[80..88].try_into().unwrap()),
            committed_head: u64::from_le_bytes(buf[104..112].try_into().unwrap()),
            cdc_flushed_commit_ts: u64::from_le_bytes(buf[96..104].try_into().unwrap()),
            database_id,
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
    /// The subscription that fills this table. Stored as `0` for any other table.
    pub owner: Option<SubscriptionId>,
    /// The user who created the table, `None` for the host. The user may be dropped by now.
    pub creator: Option<UserId>,
}

/// Persistent catalog entry for one secondary index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexCatalogEntry {
    pub def: IndexDef,
    pub root_page_id: PageId,
}

/// Where a materialized view keeps its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewStorage {
    /// Checkpoints and history on disk bring the view back when the database opens.
    Durable,
    /// In RAM only, up to `limit_bytes`. The view is gone once the database closes.
    InMemory {
        limit_bytes: usize,
        /// Computing time that the view may use in one commit.
        limit_step: Option<Duration>,
        /// Whether the view keeps its rows. Without them it can only be followed.
        contents: bool,
    },
}

impl ViewStorage {
    /// Whether the view keeps its rows, see [`Self::InMemory`].
    pub fn has_contents(self) -> bool {
        !matches!(
            self,
            Self::InMemory {
                contents: false,
                ..
            }
        )
    }
}

/// The storage a statement asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RequestedStorage {
    #[default]
    Durable,
    InMemory {
        /// `None` takes `exec.in_memory_view_default_limit_bytes`.
        limit_bytes: Option<usize>,
        /// `None` takes `exec.in_memory_view_default_limit_step_ms`, and zero is no limit.
        limit_step_ms: Option<u32>,
        /// `false` for `contents = none`.
        contents: bool,
    },
}

impl RequestedStorage {
    pub fn is_in_memory(self) -> bool {
        matches!(self, Self::InMemory { .. })
    }

    /// See [`ViewStorage::has_contents`].
    pub fn has_contents(self) -> bool {
        !matches!(
            self,
            Self::InMemory {
                contents: false,
                ..
            }
        )
    }
}

/// Options for creating an in-memory materialized view via
/// [`SqlSession::create_in_memory_view_params`](crate::sql::SqlSession::create_in_memory_view_params)
/// or [`Database::create_in_memory_view_params`](crate::db::Database::create_in_memory_view_params).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InMemoryViewOptions {
    pub refresh_mode: ViewRefreshMode,
    /// `None` uses `exec.in_memory_view_default_limit_bytes`.
    pub limit_bytes: Option<usize>,
    /// `None` uses `exec.in_memory_view_default_limit_step_ms`; `Some(0)` disables the limit on
    /// host sessions (user sessions remain capped by the default).
    pub limit_step_ms: Option<u32>,
    /// `false` for `contents = none` (deltas only, no materialized snapshot).
    pub contents: bool,
}

impl Default for InMemoryViewOptions {
    fn default() -> Self {
        Self {
            refresh_mode: ViewRefreshMode::Sync,
            limit_bytes: None,
            limit_step_ms: None,
            contents: true,
        }
    }
}

impl From<InMemoryViewOptions> for ViewOptions {
    fn from(options: InMemoryViewOptions) -> Self {
        Self {
            refresh_mode: options.refresh_mode,
            ttl_secs: None,
            storage: RequestedStorage::InMemory {
                limit_bytes: options.limit_bytes,
                limit_step_ms: options.limit_step_ms,
                contents: options.contents,
            },
        }
    }
}

/// How `CREATE MATERIALIZED VIEW` was asked to maintain a view, apart from its query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewOptions {
    pub refresh_mode: ViewRefreshMode,
    /// Drop the view after this many seconds without use.
    pub ttl_secs: Option<u32>,
    pub storage: RequestedStorage,
}

impl From<ViewRefreshMode> for ViewOptions {
    fn from(refresh_mode: ViewRefreshMode) -> Self {
        Self {
            refresh_mode,
            ttl_secs: None,
            storage: RequestedStorage::Durable,
        }
    }
}

/// Persistent catalog entry for one durable DBSP materialized view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewCatalogEntry {
    pub view_id: ViewId,
    pub name: String,
    /// The defining query alone, without `CREATE MATERIALIZED VIEW ... AS`.
    pub sql_definition: String,
    pub refresh_mode: ViewRefreshMode,
    /// Base tables the circuit reads or must be protected for, ascending and unique. An async
    /// view includes the tables of the async views inlined into it.
    pub source_table_ids: Vec<TableId>,
    /// The cut the view was first seeded at. Never advanced.
    pub created_at_commit_ts: u64,
    /// Resolved output names. `sql_definition` does not carry `CREATE ... v(a, b)` aliases.
    pub output_names: Vec<String>,
    /// Views the query names directly, ascending and unique.
    pub source_view_ids: Vec<ViewId>,
    /// Tables the query names directly, ascending by table and unique.
    pub table_bindings: Vec<ViewTableBinding>,
    /// Native scalar functions the query names directly, ascending and unique.
    pub function_ids: Vec<FunctionId>,
}

/// Read a `u32` count of items that each take at least `min_len` bytes, rejecting one the rest
/// of `input` cannot hold before anything is allocated for it.
pub(crate) fn read_bounded_count(input: &mut &[u8], min_len: usize, what: &str) -> Result<usize> {
    let count = read_u32(input)? as usize;
    if count > input.len() / min_len {
        return Err(Error::InvalidSchema(format!(
            "{what} count {count} exceeds the {} bytes remaining",
            input.len()
        )));
    }
    Ok(count)
}

pub(crate) fn check_ascending<T: Ord>(items: &[T], what: &str) -> Result<()> {
    if items.windows(2).any(|w| w[0] >= w[1]) {
        return Err(Error::InvalidSchema(format!(
            "{what} are not ascending and unique"
        )));
    }
    Ok(())
}

fn encode_view_dependencies(
    out: &mut Vec<u8>,
    views: &[ViewId],
    tables: &[ViewTableBinding],
    functions: &[FunctionId],
) {
    out.extend_from_slice(&(views.len() as u32).to_le_bytes());
    for vid in views {
        out.extend_from_slice(&vid.0.to_le_bytes());
    }
    out.extend_from_slice(&(tables.len() as u32).to_le_bytes());
    for b in tables {
        out.extend_from_slice(&b.table_id.0.to_le_bytes());
        out.extend_from_slice(&b.schema_version.to_le_bytes());
        out.extend_from_slice(&b.visible_columns.to_le_bytes());
    }
    out.extend_from_slice(&(functions.len() as u32).to_le_bytes());
    for fid in functions {
        out.extend_from_slice(&fid.0.to_le_bytes());
    }
}

fn decode_view_dependencies(
    input: &mut &[u8],
) -> Result<(Vec<ViewId>, Vec<ViewTableBinding>, Vec<FunctionId>)> {
    let count = read_bounded_count(input, 4, "view source_view_ids")?;
    let mut source_view_ids = Vec::with_capacity(count);
    for _ in 0..count {
        source_view_ids.push(ViewId(read_u32(input)?));
    }
    check_ascending(&source_view_ids, "view source_view_ids")?;
    let count = read_bounded_count(input, 12, "view table_bindings")?;
    let mut table_bindings = Vec::with_capacity(count);
    for _ in 0..count {
        table_bindings.push(ViewTableBinding {
            table_id: TableId(read_u32(input)?),
            schema_version: read_u32(input)?,
            visible_columns: read_u32(input)?,
        });
    }
    if table_bindings
        .windows(2)
        .any(|w| w[0].table_id >= w[1].table_id)
    {
        return Err(Error::InvalidSchema(
            "view table_bindings are not ascending and unique".into(),
        ));
    }
    let count = read_bounded_count(input, 8, "view function_ids")?;
    let mut function_ids = Vec::with_capacity(count);
    for _ in 0..count {
        let raw = read_u64(input)?;
        if raw == 0 || raw > crate::udf::MAX_FUNCTION_ID {
            return Err(Error::InvalidSchema(format!(
                "invalid view function ID {raw}"
            )));
        }
        function_ids.push(FunctionId(raw));
    }
    check_ascending(&function_ids, "view function_ids")?;
    Ok((source_view_ids, table_bindings, function_ids))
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
        out.extend_from_slice(&(self.output_names.len() as u32).to_le_bytes());
        for name in &self.output_names {
            encode_str(name, out);
        }
        encode_view_dependencies(
            out,
            &self.source_view_ids,
            &self.table_bindings,
            &self.function_ids,
        );
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let view_id = ViewId(read_u32(input)?);
        let name = decode_str(input)?;
        let sql_definition = decode_str(input)?;
        let refresh_mode = ViewRefreshMode::from_u8(read_u8(input)?)?;
        let count = read_bounded_count(input, 4, "view source_table_ids")?;
        let mut source_table_ids = Vec::with_capacity(count);
        for _ in 0..count {
            source_table_ids.push(TableId(read_u32(input)?));
        }
        check_ascending(&source_table_ids, "view source_table_ids")?;
        let created_at_commit_ts = read_u64(input)?;
        let count = read_bounded_count(input, 4, "view output_names")?;
        let mut output_names = Vec::with_capacity(count);
        for _ in 0..count {
            output_names.push(decode_str(input)?);
        }
        let (source_view_ids, table_bindings, function_ids) = decode_view_dependencies(input)?;
        Ok(Self {
            view_id,
            name,
            sql_definition,
            refresh_mode,
            source_table_ids,
            created_at_commit_ts,
            output_names,
            source_view_ids,
            table_bindings,
            function_ids,
        })
    }
}

/// Which filters a new row written through a view must satisfy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum ViewCheckOption {
    #[default]
    None = 0,
    /// The view's own filter, and whatever the views below it ask for themselves.
    Local = 1,
    /// The view's own filter and every filter below it.
    Cascaded = 2,
}

/// The statement an `INSTEAD OF` trigger replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum TriggerEvent {
    Insert = 0,
    Update = 1,
    Delete = 2,
}

impl TriggerEvent {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

/// One statement of a trigger body and the part of its target table it was bound against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerAction {
    pub sql: String,
    pub table_id: TableId,
    pub schema_version: u32,
    pub visible_columns: u32,
    /// Columns an `INSERT` supplies or an `UPDATE` assigns, in statement order. A positional
    /// `INSERT` keeps its meaning after `ADD COLUMN` because of them.
    pub target_ordinals: Vec<u32>,
}

/// An `INSTEAD OF` trigger, stored in the entry of the view that owns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewTrigger {
    pub name: String,
    pub event: TriggerEvent,
    /// The `WHEN` predicate without its parentheses.
    pub condition: Option<String>,
    pub actions: Vec<TriggerAction>,
}

impl ViewTrigger {
    fn encode(&self, out: &mut Vec<u8>) {
        encode_str(&self.name, out);
        out.push(self.event as u8);
        out.push(u8::from(self.condition.is_some()));
        if let Some(condition) = &self.condition {
            encode_str(condition, out);
        }
        out.extend_from_slice(&(self.actions.len() as u32).to_le_bytes());
        for action in &self.actions {
            encode_str(&action.sql, out);
            out.extend_from_slice(&action.table_id.0.to_le_bytes());
            out.extend_from_slice(&action.schema_version.to_le_bytes());
            out.extend_from_slice(&action.visible_columns.to_le_bytes());
            out.extend_from_slice(&(action.target_ordinals.len() as u32).to_le_bytes());
            for ordinal in &action.target_ordinals {
                out.extend_from_slice(&ordinal.to_le_bytes());
            }
        }
    }

    fn decode(input: &mut &[u8]) -> Result<Self> {
        let invalid = |what: &str| Error::InvalidSchema(format!("invalid view trigger {what}"));
        let name = decode_str(input)?;
        if name.is_empty() {
            return Err(invalid("name"));
        }
        let event = match read_u8(input)? {
            0 => TriggerEvent::Insert,
            1 => TriggerEvent::Update,
            2 => TriggerEvent::Delete,
            _ => return Err(invalid("event")),
        };
        let condition = match read_u8(input)? {
            0 => None,
            1 => Some(decode_str(input)?),
            _ => return Err(invalid("condition")),
        };
        let count = read_bounded_count(input, 5 * 4, "view trigger actions")?;
        if count == 0 {
            return Err(invalid("body"));
        }
        let mut actions = Vec::with_capacity(count);
        for _ in 0..count {
            let sql = decode_str(input)?;
            let table_id = TableId(read_u32(input)?);
            let schema_version = read_u32(input)?;
            let visible_columns = read_u32(input)?;
            let count = read_bounded_count(input, 4, "view trigger target_ordinals")?;
            let mut target_ordinals = Vec::with_capacity(count);
            for _ in 0..count {
                target_ordinals.push(read_u32(input)?);
            }
            let distinct: BTreeSet<_> = target_ordinals.iter().collect();
            if distinct.len() != count || target_ordinals.iter().any(|&o| o >= visible_columns) {
                return Err(invalid("target columns"));
            }
            actions.push(TriggerAction {
                sql,
                table_id,
                schema_version,
                visible_columns,
                target_ordinals,
            });
        }
        Ok(Self {
            name,
            event,
            condition,
            actions,
        })
    }
}

/// A stored SQL query. Ordinary views share the durable view ID allocator,
/// but have no refresh state, CDC retention or checkpoint directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrdinaryViewEntry {
    pub view_id: ViewId,
    pub name: String,
    /// The query alone, without a check clause.
    pub sql_definition: String,
    pub columns: Vec<ColumnMeta>,
    pub source_view_ids: Vec<ViewId>,
    pub table_bindings: Vec<ViewTableBinding>,
    /// Native scalar functions the query names directly, ascending and unique.
    pub function_ids: Vec<FunctionId>,
    pub check_option: ViewCheckOption,
    /// At most one per event, with distinct names.
    pub triggers: Vec<ViewTrigger>,
    /// The user who created the view, `None` for the host.
    pub creator: Option<UserId>,
}

impl OrdinaryViewEntry {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.view_id.0.to_le_bytes());
        encode_str(&self.name, out);
        encode_str(&self.sql_definition, out);
        out.extend_from_slice(&(self.columns.len() as u32).to_le_bytes());
        for col in &self.columns {
            encode_str(&col.name, out);
            col.data_type.encode(out);
            out.push(u8::from(col.nullable));
        }
        encode_view_dependencies(
            out,
            &self.source_view_ids,
            &self.table_bindings,
            &self.function_ids,
        );
        out.push(self.check_option as u8);
        out.extend_from_slice(&(self.triggers.len() as u32).to_le_bytes());
        for trigger in &self.triggers {
            trigger.encode(out);
        }
        encode_creator(self.creator, out);
    }

    pub(crate) fn trigger(&self, event: TriggerEvent) -> Option<&ViewTrigger> {
        self.triggers.iter().find(|t| t.event == event)
    }

    fn decode(input: &mut &[u8]) -> Result<Self> {
        let view_id = ViewId(read_u32(input)?);
        let name = decode_str(input)?;
        let sql_definition = decode_str(input)?;
        let count = read_bounded_count(input, 6, "view columns")?;
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            let column = decode_str(input)?;
            let ty = DataType::decode(input)?;
            let nullable = match read_u8(input)? {
                0 => false,
                1 => true,
                _ => {
                    return Err(Error::InvalidSchema(
                        "invalid view column nullability".into(),
                    ));
                }
            };
            columns.push(ColumnMeta::new(column, ty, nullable));
        }
        let (source_view_ids, table_bindings, function_ids) = decode_view_dependencies(input)?;
        let check_option = match read_u8(input)? {
            0 => ViewCheckOption::None,
            1 => ViewCheckOption::Local,
            2 => ViewCheckOption::Cascaded,
            _ => return Err(Error::InvalidSchema("invalid view check option".into())),
        };
        // Name length, event, condition tag and action count.
        let count = read_bounded_count(input, 4 + 1 + 1 + 4, "view triggers")?;
        let mut triggers: Vec<ViewTrigger> = Vec::with_capacity(count);
        for _ in 0..count {
            let trigger = ViewTrigger::decode(input)?;
            if triggers
                .iter()
                .any(|t| t.name == trigger.name || t.event == trigger.event)
                || (check_option != ViewCheckOption::None && trigger.event != TriggerEvent::Delete)
            {
                return Err(Error::InvalidSchema(format!(
                    "conflicting trigger '{}' on view '{name}'",
                    trigger.name
                )));
            }
            triggers.push(trigger);
        }
        let creator = decode_creator(input)?;
        Ok(Self {
            view_id,
            name,
            sql_definition,
            columns,
            source_view_ids,
            table_bindings,
            function_ids,
            check_option,
            triggers,
            creator,
        })
    }
}

fn encode_creator(creator: Option<UserId>, out: &mut Vec<u8>) {
    out.extend_from_slice(&creator.map_or(0, |id| id.0).to_le_bytes());
}

fn decode_creator(input: &mut &[u8]) -> Result<Option<UserId>> {
    Ok(Some(UserId(read_u32(input)?)).filter(|id| id.0 != 0))
}

/// Who created a materialized view, and a hash of the rights it was built with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewCreator {
    pub user: UserId,
    pub rights_hash: u64,
}

/// Durable promise for a view's direct base timestamp columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventTimeFloor {
    pub micros: i64,
    pub cut: u64,
    pub sources: Vec<(TableId, u32)>,
}

/// Kind of tree awaiting deferred physical page reclamation after a drop performed while read
/// snapshots were active.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingDropKind {
    /// Secondary or primary B+ tree index identified by `(table_id, index_id)`.
    Index {
        table_id: TableId,
        index_id: IndexId,
    },
    /// PAX B+ tree table identified by `table_id`, its variable-length column indices (for
    /// locating overflow chains), and the `(index_id, root_page_id)` pairs of its indexes.
    Table {
        table_id: TableId,
        varlen_columns: Vec<u16>,
        indexes: Vec<(IndexId, PageId)>,
    },
}

/// On-disk catalog record of a dropped table or index whose physical pages cannot be freed yet
/// because read snapshots active at the drop may still reference them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingDropEntry {
    pub root_page_id: PageId,
    pub kind: PendingDropKind,
}

impl PendingDropEntry {
    /// Minimum encoded byte length: 1-byte tag + 4-byte root + 4-byte table_id + 4 bytes payload.
    const MIN_ENCODED_LEN: usize = 13;

    pub fn encode(&self, out: &mut Vec<u8>) {
        match &self.kind {
            PendingDropKind::Index { table_id, index_id } => {
                out.push(0);
                out.extend_from_slice(&self.root_page_id.0.to_le_bytes());
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&index_id.0.to_le_bytes());
            }
            PendingDropKind::Table {
                table_id,
                varlen_columns,
                indexes,
            } => {
                out.push(1);
                out.extend_from_slice(&self.root_page_id.0.to_le_bytes());
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&(varlen_columns.len() as u16).to_le_bytes());
                for &col in varlen_columns {
                    out.extend_from_slice(&col.to_le_bytes());
                }
                out.extend_from_slice(&(indexes.len() as u16).to_le_bytes());
                for &(iid, root) in indexes {
                    out.extend_from_slice(&iid.0.to_le_bytes());
                    out.extend_from_slice(&root.0.to_le_bytes());
                }
            }
        }
    }

    pub fn decode(slice: &mut &[u8]) -> Result<Self> {
        let corrupt = |reason: String| Error::CorruptPage {
            page_id: PageId::CATALOG,
            reason,
        };
        if slice.is_empty() {
            return Err(corrupt("truncated pending drop entry".into()));
        }
        let tag = slice[0];
        *slice = &slice[1..];
        let root_page_id = PageId(read_u32(slice)?);
        let table_id = TableId(read_u32(slice)?);
        if root_page_id.0 < 2 {
            return Err(corrupt(format!(
                "invalid pending drop root page {}",
                root_page_id.0
            )));
        }
        match tag {
            0 => {
                let index_id = IndexId(read_u32(slice)?);
                Ok(Self {
                    root_page_id,
                    kind: PendingDropKind::Index { table_id, index_id },
                })
            }
            1 => {
                if slice.len() < 2 {
                    return Err(corrupt("truncated pending drop varlen column count".into()));
                }
                let varlen_count = u16::from_le_bytes(slice[..2].try_into().unwrap()) as usize;
                *slice = &slice[2..];
                if varlen_count > slice.len() / 2 {
                    return Err(corrupt("pending drop varlen count exceeds payload".into()));
                }
                let mut varlen_columns = Vec::with_capacity(varlen_count);
                for _ in 0..varlen_count {
                    let col = u16::from_le_bytes(slice[..2].try_into().unwrap());
                    *slice = &slice[2..];
                    varlen_columns.push(col);
                }
                if slice.len() < 2 {
                    return Err(corrupt("truncated pending drop index count".into()));
                }
                let index_count = u16::from_le_bytes(slice[..2].try_into().unwrap()) as usize;
                *slice = &slice[2..];
                if index_count > slice.len() / 8 {
                    return Err(corrupt("pending drop index count exceeds payload".into()));
                }
                let mut indexes = Vec::with_capacity(index_count);
                for _ in 0..index_count {
                    let iid = IndexId(read_u32(slice)?);
                    let root = PageId(read_u32(slice)?);
                    if root.0 < 2 {
                        return Err(corrupt(format!(
                            "invalid pending drop index root page {}",
                            root.0
                        )));
                    }
                    indexes.push((iid, root));
                }
                Ok(Self {
                    root_page_id,
                    kind: PendingDropKind::Table {
                        table_id,
                        varlen_columns,
                        indexes,
                    },
                })
            }
            other => Err(corrupt(format!("unknown pending drop tag {other}"))),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct CatalogData {
    pub tables: Vec<TableCatalogEntry>,
    pub indexes: Vec<IndexCatalogEntry>,
    pub views: Vec<ViewCatalogEntry>,
    pub ordinary_views: Vec<OrdinaryViewEntry>,
    /// One past the highest view ID ever assigned, so a dropped view's ID stays retired even
    /// when no checkpoint wrote the meta page since. Zero in a catalog that never had a view.
    pub next_view_id: u32,
    /// Durable internal CDC configuration object (capture scope, tuning limits, and per-object
    /// retention overrides).
    pub cdc_config: CdcConfig,
    pub event_time: BTreeMap<ViewId, EventTimeFloor>,
    /// Seconds without use after which a view is dropped. Not part of [`ViewCatalogEntry`],
    /// whose encoding every view checkpoint and durable slot is compared with.
    pub view_ttl: BTreeMap<ViewId, u32>,
    /// Every view that a user created. Not part of [`ViewCatalogEntry`] either.
    pub view_creators: BTreeMap<ViewId, ViewCreator>,
    /// Ascending by ID.
    pub subscriptions: Vec<SubscriptionEntry>,
    /// One past the highest subscription ID ever assigned. Zero if there never was one.
    pub next_subscription_id: u32,
    /// Dropped tables and indexes awaiting deferred physical page reclamation.
    pub pending_drops: Vec<PendingDropEntry>,
    /// Durable materialized views blocked after a native-function recovery failure (NU-27).
    /// Encoded as one fixed status byte (`0` or `1`) per entry in `views` so toggling a view's
    /// blocked status never grows the catalog page (`PageFull` impossible), and kept outside
    /// [`ViewCatalogEntry`] so checkpoints and durable CDC slots never observe it.
    pub blocked_views: BTreeSet<ViewId>,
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
            payload.extend_from_slice(&entry.owner.map_or(0, |id| id.0).to_le_bytes());
            encode_creator(entry.creator, &mut payload);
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
        payload.extend_from_slice(&self.next_view_id.to_le_bytes());
        self.cdc_config.encode(&mut payload);
        payload.extend_from_slice(&(self.event_time.len() as u32).to_le_bytes());
        for (id, f) in &self.event_time {
            payload.extend_from_slice(&id.0.to_le_bytes());
            payload.extend_from_slice(&f.micros.to_le_bytes());
            payload.extend_from_slice(&f.cut.to_le_bytes());
            payload.extend_from_slice(&(f.sources.len() as u32).to_le_bytes());
            for (table, col) in &f.sources {
                payload.extend_from_slice(&table.0.to_le_bytes());
                payload.extend_from_slice(&col.to_le_bytes());
            }
        }
        payload.extend_from_slice(&(self.view_ttl.len() as u32).to_le_bytes());
        for (id, secs) in &self.view_ttl {
            payload.extend_from_slice(&id.0.to_le_bytes());
            payload.extend_from_slice(&secs.to_le_bytes());
        }
        payload.extend_from_slice(&(self.view_creators.len() as u32).to_le_bytes());
        for (id, creator) in &self.view_creators {
            payload.extend_from_slice(&id.0.to_le_bytes());
            payload.extend_from_slice(&creator.user.0.to_le_bytes());
            payload.extend_from_slice(&creator.rights_hash.to_le_bytes());
        }
        payload.extend_from_slice(&(self.ordinary_views.len() as u32).to_le_bytes());
        for entry in &self.ordinary_views {
            entry.encode(&mut payload);
        }
        payload.extend_from_slice(&(self.subscriptions.len() as u32).to_le_bytes());
        for entry in &self.subscriptions {
            entry.encode(&mut payload);
        }
        payload.extend_from_slice(&self.next_subscription_id.to_le_bytes());
        payload.extend_from_slice(&(self.pending_drops.len() as u32).to_le_bytes());
        for entry in &self.pending_drops {
            entry.encode(&mut payload);
        }
        // Reserve one fixed byte per stored view so marking a view blocked during recovery can
        // never overflow a full catalog page (N8c.3).
        for entry in &self.views {
            payload.push(u8::from(self.blocked_views.contains(&entry.view_id)));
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
        // `write_to` stamps `schema_version: FORMAT_VERSION`; a foreign catalog page must be
        // reported as a compatibility failure, not decoded into a misleading `InvalidSchema`.
        if hdr.schema_version != FORMAT_VERSION {
            return Err(Error::UnsupportedFormatVersion {
                found: hdr.schema_version,
                expected: FORMAT_VERSION,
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
        let too_many = |kind: &str, count: usize, remaining: usize, min_len: usize| {
            Error::CorruptPage {
                page_id: PageId::CATALOG,
                reason: format!(
                    "{kind} count {count} exceeds the {remaining} bytes remaining                      (at least {min_len} bytes each)"
                ),
            }
        };
        if count > slice.len() / MIN_ENCODED_TABLE_ENTRY_LEN {
            return Err(too_many(
                "table",
                count,
                slice.len(),
                MIN_ENCODED_TABLE_ENTRY_LEN,
            ));
        }
        let mut tables = Vec::with_capacity(count);
        for _ in 0..count {
            let schema = TableSchema::decode(&mut slice)?;
            let root_page_id = PageId(read_u32(&mut slice)?);
            let next_row_id = RowId(read_u64(&mut slice)?);
            let avg_varlen_budget = read_u32(&mut slice)?;
            let owner = match read_u32(&mut slice)? {
                0 => None,
                id => Some(SubscriptionId(id)),
            };
            let creator = decode_creator(&mut slice)?;
            tables.push(TableCatalogEntry {
                schema,
                root_page_id,
                next_row_id,
                avg_varlen_budget,
                owner,
                creator,
            });
        }
        let index_count = read_u32(&mut slice)? as usize;
        if index_count > slice.len() / MIN_ENCODED_INDEX_ENTRY_LEN {
            return Err(too_many(
                "index",
                index_count,
                slice.len(),
                MIN_ENCODED_INDEX_ENTRY_LEN,
            ));
        }
        let mut indexes = Vec::with_capacity(index_count);
        for _ in 0..index_count {
            let def = IndexDef::decode(&mut slice)?;
            let root_page_id = PageId(read_u32(&mut slice)?);
            indexes.push(IndexCatalogEntry { def, root_page_id });
        }
        let view_count = read_u32(&mut slice)? as usize;
        if view_count > slice.len() / MIN_ENCODED_VIEW_ENTRY_LEN {
            return Err(too_many(
                "view",
                view_count,
                slice.len(),
                MIN_ENCODED_VIEW_ENTRY_LEN,
            ));
        }
        let mut views = Vec::with_capacity(view_count);
        for _ in 0..view_count {
            views.push(ViewCatalogEntry::decode(&mut slice)?);
        }
        let next_view_id = read_u32(&mut slice)?;
        let corrupt = |reason: String| Error::CorruptPage {
            page_id: PageId::CATALOG,
            reason,
        };
        let cdc_config = CdcConfig::decode(&mut slice).map_err(|e| corrupt(e.to_string()))?;
        let mut event_time = BTreeMap::new();
        let count = read_u32(&mut slice)? as usize;
        if count > views.len() || count > slice.len() / 32 {
            return Err(corrupt("invalid event-time floor count".into()));
        }
        for _ in 0..count {
            let id = ViewId(read_u32(&mut slice)?);
            let micros = read_u64(&mut slice)? as i64;
            let cut = read_u64(&mut slice)?;
            let n = read_u32(&mut slice)? as usize;
            let view = views
                .iter()
                .find(|v| v.view_id == id)
                .ok_or_else(|| corrupt("unknown event-time view".into()))?;
            if cut < view.created_at_commit_ts
                || n == 0
                || n > slice.len() / 8
                || event_time
                    .last_key_value()
                    .is_some_and(|(prev, _)| *prev >= id)
            {
                return Err(corrupt("invalid event-time floor".into()));
            }
            let mut sources = Vec::new();
            for _ in 0..n {
                let table = TableId(read_u32(&mut slice)?);
                let col = read_u32(&mut slice)?;
                if sources.last().is_some_and(|p| *p >= (table, col))
                    || !view.source_table_ids.contains(&table)
                    || !tables
                        .iter()
                        .find(|t| t.schema.table_id == table)
                        .and_then(|t| t.schema.columns.get(col as usize))
                        .is_some_and(|c| {
                            !c.nullable && c.data_type == crate::types::DataType::Timestamp
                        })
                {
                    return Err(corrupt("invalid event-time source".into()));
                }
                sources.push((table, col));
            }
            event_time.insert(
                id,
                EventTimeFloor {
                    micros,
                    cut,
                    sources,
                },
            );
        }
        let count = read_u32(&mut slice)? as usize;
        if count > views.len() || count > slice.len() / 8 {
            return Err(corrupt("invalid view TTL count".into()));
        }
        let mut view_ttl: BTreeMap<ViewId, u32> = BTreeMap::new();
        for _ in 0..count {
            let id = ViewId(read_u32(&mut slice)?);
            let secs = read_u32(&mut slice)?;
            if secs == 0
                || !views.iter().any(|v| v.view_id == id)
                || view_ttl
                    .last_key_value()
                    .is_some_and(|(prev, _)| *prev >= id)
            {
                return Err(corrupt(format!("invalid TTL of view ID {}", id.0)));
            }
            view_ttl.insert(id, secs);
        }
        let count = read_u32(&mut slice)? as usize;
        if count > views.len() || count > slice.len() / 16 {
            return Err(corrupt("invalid view creator count".into()));
        }
        let mut view_creators: BTreeMap<ViewId, ViewCreator> = BTreeMap::new();
        for _ in 0..count {
            let id = ViewId(read_u32(&mut slice)?);
            let user = UserId(read_u32(&mut slice)?);
            let rights_hash = read_u64(&mut slice)?;
            if user.0 == 0
                || !views.iter().any(|v| v.view_id == id)
                || view_creators
                    .last_key_value()
                    .is_some_and(|(prev, _)| *prev >= id)
            {
                return Err(corrupt(format!("invalid creator of view ID {}", id.0)));
            }
            view_creators.insert(id, ViewCreator { user, rights_hash });
        }
        // ID, two string lengths, the column and three dependency counts, the check option, the
        // trigger count and the creator.
        const MIN_ORDINARY_VIEW_BYTES: usize = 9 * 4 + 1;
        let count = read_u32(&mut slice)? as usize;
        if count > slice.len() / MIN_ORDINARY_VIEW_BYTES {
            return Err(too_many(
                "ordinary view",
                count,
                slice.len(),
                MIN_ORDINARY_VIEW_BYTES,
            ));
        }
        let mut ordinary_views: Vec<OrdinaryViewEntry> = Vec::with_capacity(count);
        for _ in 0..count {
            let entry = OrdinaryViewEntry::decode(&mut slice)?;
            let id = entry.view_id;
            // Direct dependencies always predate their owner. This also excludes cycles.
            if id.0 == 0
                || id.is_in_memory()
                || id.0 >= next_view_id
                || entry.name.is_empty()
                || ordinary_views.last().is_some_and(|v| v.view_id >= id)
                || ordinary_views.iter().any(|v| v.name == entry.name)
                || tables
                    .iter()
                    .any(|t| t.schema.name == entry.name && !t.schema.table_id.is_system())
                || views
                    .iter()
                    .any(|v| v.name == entry.name || v.view_id == id)
                || entry
                    .source_view_ids
                    .iter()
                    .any(|dep| !ordinary_views.iter().any(|v| v.view_id == *dep))
                || entry
                    .triggers
                    .iter()
                    .flat_map(|t| &t.actions)
                    .any(|a| !tables.iter().any(|t| t.schema.table_id == a.table_id))
            {
                return Err(corrupt(format!("invalid ordinary view '{}'", entry.name)));
            }
            ordinary_views.push(entry);
        }
        let count = read_u32(&mut slice)? as usize;
        if count > slice.len() / MIN_ENCODED_SUBSCRIPTION_LEN {
            return Err(too_many(
                "subscription",
                count,
                slice.len(),
                MIN_ENCODED_SUBSCRIPTION_LEN,
            ));
        }
        let mut subscriptions = Vec::with_capacity(count);
        for _ in 0..count {
            subscriptions.push(SubscriptionEntry::decode(&mut slice)?);
        }
        let next_subscription_id = read_u32(&mut slice)?;
        check_subscriptions(&subscriptions, next_subscription_id, &tables).map_err(corrupt)?;
        let pending_count = read_u32(&mut slice)? as usize;
        if pending_count > slice.len() / PendingDropEntry::MIN_ENCODED_LEN {
            return Err(too_many(
                "pending drop",
                pending_count,
                slice.len(),
                PendingDropEntry::MIN_ENCODED_LEN,
            ));
        }
        let mut pending_drops = Vec::with_capacity(pending_count);
        for _ in 0..pending_count {
            let entry = PendingDropEntry::decode(&mut slice)?;
            match &entry.kind {
                PendingDropKind::Index { index_id, .. } => {
                    if indexes.iter().any(|i| i.def.index_id == *index_id) {
                        return Err(corrupt(format!(
                            "pending drop references live index ID {}",
                            index_id.0
                        )));
                    }
                }
                PendingDropKind::Table {
                    table_id,
                    indexes: drop_indexes,
                    ..
                } => {
                    if tables.iter().any(|t| t.schema.table_id == *table_id) {
                        return Err(corrupt(format!(
                            "pending drop references live table ID {}",
                            table_id.0
                        )));
                    }
                    for &(iid, _) in drop_indexes {
                        if indexes.iter().any(|i| i.def.index_id == iid) {
                            return Err(corrupt(format!(
                                "pending table drop references live index ID {}",
                                iid.0
                            )));
                        }
                    }
                }
            }
            if pending_drops
                .iter()
                .any(|p: &PendingDropEntry| p.root_page_id == entry.root_page_id)
            {
                return Err(corrupt(format!(
                    "duplicate pending drop root page {}",
                    entry.root_page_id.0
                )));
            }
            pending_drops.push(entry);
        }
        if slice.len() < views.len() {
            return Err(corrupt("truncated view blocked status bytes".into()));
        }
        let mut blocked_views = BTreeSet::new();
        for view in &views {
            match read_u8(&mut slice)? {
                0 => {}
                1 => {
                    blocked_views.insert(view.view_id);
                }
                other => {
                    return Err(corrupt(format!(
                        "invalid blocked status byte {other} for view ID {}",
                        view.view_id.0
                    )));
                }
            }
        }
        if !slice.is_empty() {
            return Err(corrupt(format!(
                "{} unexpected bytes after the catalog payload",
                slice.len()
            )));
        }
        if let Some(view) = views.iter().find(|v| v.view_id.0 >= next_view_id) {
            return Err(corrupt(format!(
                "view ID {} is not below the recorded high-water mark {next_view_id}",
                view.view_id.0
            )));
        }
        if let CdcCaptureMode::Tables(ids) = &cdc_config.capture {
            for &tid in ids {
                if !tables.iter().any(|t| t.schema.table_id == tid) {
                    return Err(corrupt(format!(
                        "CDC capture references unknown table ID {}",
                        tid.0
                    )));
                }
            }
        }
        for &tid in cdc_config.table_retention.keys() {
            if !tables.iter().any(|t| t.schema.table_id == tid) {
                return Err(corrupt(format!(
                    "CDC table_retention references unknown table ID {}",
                    tid.0
                )));
            }
        }
        for &vid in cdc_config.view_retention.keys() {
            if !views.iter().any(|v| v.view_id == vid) {
                return Err(corrupt(format!(
                    "CDC view_retention references unknown view ID {}",
                    vid.0
                )));
            }
        }
        Ok(Self {
            tables,
            indexes,
            views,
            ordinary_views,
            next_view_id,
            cdc_config,
            event_time,
            view_ttl,
            view_creators,
            subscriptions,
            next_subscription_id,
            pending_drops,
            blocked_views,
            lsn: hdr.lsn,
        })
    }
}

/// Every table with an owner is the copy of exactly one relation of that subscription, and every
/// copy has the subscription as its owner.
fn check_subscriptions(
    subscriptions: &[SubscriptionEntry],
    next_id: u32,
    tables: &[TableCatalogEntry],
) -> std::result::Result<(), String> {
    let mut names = BTreeSet::new();
    let mut previous = SubscriptionId(0);
    let mut copies = BTreeMap::new();
    for entry in subscriptions {
        if entry.id <= previous || entry.id.0 >= next_id || !names.insert(&entry.name) {
            return Err(format!(
                "invalid ID or name of subscription '{}'",
                entry.name
            ));
        }
        previous = entry.id;
        for relation in &entry.relations {
            if copies.insert(relation.local_table, entry.id).is_some() {
                return Err(format!(
                    "table ID {} is the copy of two relations",
                    relation.local_table.0
                ));
            }
        }
    }
    for table in tables {
        let id = table.schema.table_id;
        if copies.remove(&id) != table.owner || (id.is_system() && table.owner.is_some()) {
            return Err(format!("table ID {} has a wrong owner", id.0));
        }
    }
    match copies.first_key_value() {
        Some((id, _)) => Err(format!(
            "a subscription references unknown table ID {}",
            id.0
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a real, checksum-valid catalog page, then patch one payload count and re-stamp the
    /// page checksum -- exactly what a crafted on-disk page looks like, so the count reaches the
    /// allocation behind the checksum gate.
    fn catalog_page_with_patched_count(offset: usize, count: u32) -> Vec<u8> {
        let mut buf = vec![0u8; 4096];
        CatalogData::default().write_to(&mut buf).unwrap();
        buf[offset..offset + 4].copy_from_slice(&count.to_le_bytes());
        // The payload must be long enough for the patched field to be inside it.
        let payload_len = (offset + 4 - 36) as u32;
        buf[32..36].copy_from_slice(&payload_len.to_le_bytes());
        stamp_page_checksum(&mut buf);
        buf
    }

    /// Regression for F-011: the catalog page's `tables`, `indexes` and `views` counts were read
    /// straight off disk and used to size allocations before any check that the remaining payload
    /// could hold that many entries. A `u32::MAX` count requested tens of GiB and aborted the
    /// process instead of returning `CorruptPage`.
    #[test]
    fn catalog_entry_counts_are_bounded_by_the_payload_before_allocating() {
        // Payload layout: [36] tables count, then entries; with zero tables the indexes count
        // follows at 40, and with zero indexes the views count at 44.
        for (offset, kind) in [(36usize, "table"), (40, "index"), (44, "view")] {
            let buf = catalog_page_with_patched_count(offset, u32::MAX);
            match CatalogData::read_from(&buf) {
                Err(Error::CorruptPage { reason, .. }) => {
                    assert!(
                        reason.contains(kind),
                        "expected a {kind} count error: {reason}"
                    );
                    assert!(reason.contains("4294967295"), "{reason}");
                    assert!(reason.contains("bytes remaining"), "{reason}");
                }
                other => panic!("{kind} count must be CorruptPage, got {other:?}"),
            }
        }
    }

    /// A view entry's `source_table_ids` count is read inside `ViewCatalogEntry::decode`, which
    /// has no page context, so it reports `InvalidSchema`.
    #[test]
    fn view_source_table_count_is_bounded_before_allocating() {
        let mut input = Vec::new();
        input.extend_from_slice(&1u32.to_le_bytes()); // view_id
        input.extend_from_slice(&0u32.to_le_bytes()); // empty name
        input.extend_from_slice(&0u32.to_le_bytes()); // empty sql_definition
        input.push(ViewRefreshMode::Sync as u8);
        input.extend_from_slice(&u32::MAX.to_le_bytes()); // src_count
        match ViewCatalogEntry::decode(&mut input.as_slice()) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("source_table_ids count 4294967295"), "{msg}");
            }
            other => panic!("expected a bounded source count error, got {other:?}"),
        }
    }

    /// The bounds must not reject a legitimate catalog page: every per-entry size used is a true
    /// lower bound, so a populated catalog still round-trips.
    #[test]
    fn bounding_the_counts_does_not_reject_a_real_catalog_page() {
        let cat = CatalogData {
            tables: vec![TableCatalogEntry {
                schema: TableSchema {
                    table_id: TableId(1),
                    name: "t".into(),
                    version: 1,
                    columns: vec![crate::ColumnDef::new(
                        "c",
                        crate::types::DataType::Int64,
                        false,
                    )],
                },
                root_page_id: PageId(5),
                next_row_id: RowId(9),
                avg_varlen_budget: 16,
                owner: None,
                creator: None,
            }],
            indexes: Vec::new(),
            views: Vec::new(),
            ordinary_views: Vec::new(),
            next_view_id: 7,
            cdc_config: CdcConfig::default(),
            event_time: Default::default(),
            view_ttl: Default::default(),
            view_creators: Default::default(),
            subscriptions: Vec::new(),
            next_subscription_id: 0,
            pending_drops: Vec::new(),
            blocked_views: BTreeSet::new(),
            lsn: Lsn(3),
        };
        let mut buf = vec![0u8; 4096];
        cat.write_to(&mut buf).unwrap();
        let back = CatalogData::read_from(&buf).unwrap();
        assert_eq!(back.tables.len(), 1);
        assert_eq!(back.tables[0].schema.name, "t");
        assert_eq!(back.next_view_id, 7);
    }

    #[test]
    fn ordinary_views_require_distinct_names_and_older_dependencies() {
        let view = OrdinaryViewEntry {
            view_id: ViewId(1),
            name: "v".into(),
            sql_definition: "SELECT 1 AS n".into(),
            columns: vec![ColumnMeta::new("n", DataType::Int32, false)],
            source_view_ids: vec![],
            table_bindings: vec![],
            function_ids: vec![],
            check_option: ViewCheckOption::None,
            triggers: vec![],
            creator: None,
        };
        let mut cat = CatalogData {
            ordinary_views: vec![
                view.clone(),
                OrdinaryViewEntry {
                    view_id: ViewId(2),
                    name: "w".into(),
                    sql_definition: "SELECT * FROM v".into(),
                    source_view_ids: vec![ViewId(1)],
                    ..view
                },
            ],
            next_view_id: 3,
            ..CatalogData::default()
        };
        let mut buf = vec![0; 4096];
        cat.write_to(&mut buf).unwrap();
        assert_eq!(
            CatalogData::read_from(&buf).unwrap().ordinary_views,
            cat.ordinary_views
        );
        cat.ordinary_views[0].source_view_ids = vec![ViewId(2)];
        cat.write_to(&mut buf).unwrap();
        assert!(CatalogData::read_from(&buf).is_err());
        cat.ordinary_views[0].source_view_ids.clear();
        cat.ordinary_views[1].name = "v".into();
        cat.write_to(&mut buf).unwrap();
        assert!(CatalogData::read_from(&buf).is_err());
    }

    #[test]
    fn damaged_ordinary_view_records_are_refused() {
        type Damage = fn(&mut CatalogData);
        let cases: [(&str, Damage); 9] = [
            ("zero ID", |c| c.ordinary_views[0].view_id = ViewId(0)),
            ("in-memory ID", |c| {
                c.ordinary_views[1].view_id = ViewId(1 | crate::types::TEMP_ID_BIT)
            }),
            ("ID past the high-water mark", |c| c.next_view_id = 2),
            ("duplicate ID", |c| c.ordinary_views[1].view_id = ViewId(1)),
            ("descending IDs", |c| c.ordinary_views.swap(0, 1)),
            ("empty name", |c| c.ordinary_views[0].name.clear()),
            ("missing dependency", |c| {
                c.ordinary_views.remove(0);
            }),
            ("self-reference", |c| {
                c.ordinary_views[1].source_view_ids = vec![ViewId(2)]
            }),
            ("unsorted dependencies", |c| {
                c.ordinary_views[1].source_view_ids = vec![ViewId(1), ViewId(1)]
            }),
        ];
        let entry = |id: u32, name: &str, sources: Vec<ViewId>| OrdinaryViewEntry {
            view_id: ViewId(id),
            name: name.into(),
            sql_definition: "SELECT 1 AS n".into(),
            columns: vec![ColumnMeta::new("n", DataType::Int32, true)],
            source_view_ids: sources,
            table_bindings: vec![],
            function_ids: vec![],
            check_option: ViewCheckOption::None,
            triggers: vec![],
            creator: None,
        };
        let cat = CatalogData {
            ordinary_views: vec![entry(1, "v", vec![]), entry(2, "w", vec![ViewId(1)])],
            next_view_id: 3,
            ..CatalogData::default()
        };
        let mut buf = vec![0; 4096];
        cat.write_to(&mut buf).unwrap();
        CatalogData::read_from(&buf).unwrap();
        for (what, damage) in cases {
            let mut cat = cat.clone();
            damage(&mut cat);
            cat.write_to(&mut buf).unwrap();
            assert!(CatalogData::read_from(&buf).is_err(), "{what}");
        }

        // Damage one record's counts and its nullability tag. The record ends with the
        // nullability byte, three empty dependency lists, the check option, no triggers
        // and no creator.
        let mut record = Vec::new();
        cat.ordinary_views[0].encode(&mut record);
        let end = record.len();
        let columns = end - 4 - 5 - 12 - 1 - 1 - (4 + 1) - 4;
        assert_eq!(record[columns..columns + 4], 1u32.to_le_bytes());
        for at in [columns, end - 21, end - 17, end - 13, end - 8] {
            let mut bad = record.clone();
            bad[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert!(OrdinaryViewEntry::decode(&mut bad.as_slice()).is_err());
        }
        for (at, tag) in [(end - 22, 2), (end - 9, 3)] {
            let mut bad = record.clone();
            bad[at] = tag;
            assert!(OrdinaryViewEntry::decode(&mut bad.as_slice()).is_err());
        }
        for len in 0..end {
            assert!(OrdinaryViewEntry::decode(&mut &record[..len]).is_err());
        }
        assert_eq!(
            OrdinaryViewEntry::decode(&mut record.as_slice()).unwrap(),
            cat.ordinary_views[0]
        );
    }

    #[test]
    fn view_triggers_round_trip_and_damage_is_refused() {
        let action = TriggerAction {
            sql: "INSERT INTO t VALUES (NEW.n)".into(),
            table_id: TableId(1),
            schema_version: 1,
            visible_columns: 2,
            target_ordinals: vec![1, 0],
        };
        let trigger = |name: &str, event, condition: Option<&str>| ViewTrigger {
            name: name.into(),
            event,
            condition: condition.map(Into::into),
            actions: vec![action.clone(), action.clone()],
        };
        let entry = OrdinaryViewEntry {
            view_id: ViewId(1),
            name: "v".into(),
            sql_definition: "SELECT 1 AS n".into(),
            columns: vec![ColumnMeta::new("n", DataType::Int32, true)],
            source_view_ids: vec![],
            table_bindings: vec![],
            function_ids: vec![],
            check_option: ViewCheckOption::None,
            triggers: vec![
                trigger("a", TriggerEvent::Insert, Some("NEW.n > 0")),
                trigger("b", TriggerEvent::Update, None),
                trigger("c", TriggerEvent::Delete, None),
            ],
            creator: Some(UserId(7)),
        };
        let decode = |entry: &OrdinaryViewEntry| {
            let mut record = Vec::new();
            entry.encode(&mut record);
            for len in 0..record.len() {
                assert!(OrdinaryViewEntry::decode(&mut &record[..len]).is_err());
            }
            OrdinaryViewEntry::decode(&mut record.as_slice())
        };
        assert_eq!(decode(&entry).unwrap(), entry);
        let mut checked = entry.clone();
        checked.check_option = ViewCheckOption::Local;
        checked.triggers.drain(..2);
        assert_eq!(decode(&checked).unwrap(), checked);

        type Damage = fn(&mut OrdinaryViewEntry);
        let cases: [(&str, Damage); 7] = [
            ("empty name", |v| v.triggers[0].name.clear()),
            ("duplicate name", |v| v.triggers[1].name = "a".into()),
            ("duplicate event", |v| {
                v.triggers[1].event = TriggerEvent::Insert
            }),
            ("no action", |v| v.triggers[0].actions.clear()),
            ("ordinal past the table", |v| {
                v.triggers[0].actions[0].target_ordinals[0] = 2
            }),
            ("duplicate ordinal", |v| {
                v.triggers[0].actions[1].target_ordinals[0] = 0
            }),
            ("checked view", |v| {
                v.check_option = ViewCheckOption::Cascaded
            }),
        ];
        for (what, damage) in cases {
            let mut bad = entry.clone();
            damage(&mut bad);
            assert!(decode(&bad).is_err(), "{what}");
        }

        // The action's table is not in this catalog.
        let cat = CatalogData {
            ordinary_views: vec![entry],
            next_view_id: 2,
            ..CatalogData::default()
        };
        let mut buf = vec![0; 4096];
        cat.write_to(&mut buf).unwrap();
        assert!(CatalogData::read_from(&buf).is_err());
    }

    #[test]
    fn view_ttls_round_trip_and_damage_is_refused() {
        let mut cat = CatalogData {
            views: vec![
                view_entry(3, ViewRefreshMode::Sync),
                view_entry(5, ViewRefreshMode::Async),
            ],
            next_view_id: 6,
            ..CatalogData::default()
        };
        cat.view_ttl = BTreeMap::from([(ViewId(3), 60), (ViewId(5), u32::MAX)]);
        let mut buf = vec![0u8; 4096];
        cat.write_to(&mut buf).unwrap();
        assert_eq!(CatalogData::read_from(&buf).unwrap().view_ttl, cat.view_ttl);
        for bad in [
            BTreeMap::from([(ViewId(3), 0)]),
            BTreeMap::from([(ViewId(4), 60)]),
        ] {
            cat.view_ttl = bad;
            cat.write_to(&mut buf).unwrap();
            assert!(CatalogData::read_from(&buf).is_err(), "{:?}", cat.view_ttl);
        }
        // The same ID twice.
        cat.view_ttl = BTreeMap::from([(ViewId(3), 60), (ViewId(5), 61)]);
        cat.write_to(&mut buf).unwrap();
        let at = buf
            .windows(8)
            .rposition(|w| w == [5, 0, 0, 0, 61, 0, 0, 0])
            .unwrap();
        buf[at] = 3;
        crate::page::stamp_page_checksum(&mut buf);
        assert!(CatalogData::read_from(&buf).is_err());
    }

    #[test]
    fn creators_round_trip_and_damage_is_refused() {
        let creator = |user, rights_hash| ViewCreator {
            user: UserId(user),
            rights_hash,
        };
        let mut cat = CatalogData {
            views: vec![
                view_entry(3, ViewRefreshMode::Sync),
                view_entry(5, ViewRefreshMode::Async),
            ],
            next_view_id: 6,
            ..CatalogData::default()
        };
        for (id, user) in [(1, None), (2, Some(UserId(9)))] {
            cat.tables.push(TableCatalogEntry {
                schema: TableSchema {
                    table_id: TableId(id),
                    name: format!("t{id}"),
                    version: 1,
                    columns: vec![crate::ColumnDef::new("c", DataType::Int64, false)],
                },
                root_page_id: PageId(5),
                next_row_id: RowId(9),
                avg_varlen_budget: 16,
                owner: None,
                creator: user,
            });
        }
        cat.view_creators =
            BTreeMap::from([(ViewId(3), creator(1, 60)), (ViewId(5), creator(1, 61))]);
        let mut buf = vec![0u8; 4096];
        cat.write_to(&mut buf).unwrap();
        let back = CatalogData::read_from(&buf).unwrap();
        assert_eq!(back.tables, cat.tables);
        assert_eq!(back.view_creators, cat.view_creators);
        // The same ID twice.
        let last = [5, 0, 0, 0, 1, 0, 0, 0, 61, 0, 0, 0, 0, 0, 0, 0];
        let at = buf.windows(16).rposition(|w| w == last).unwrap();
        buf[at] = 3;
        crate::page::stamp_page_checksum(&mut buf);
        assert!(CatalogData::read_from(&buf).is_err());
        for (id, user) in [(3, 0), (4, 1)] {
            cat.view_creators = BTreeMap::from([(ViewId(id), creator(user, 0))]);
            cat.write_to(&mut buf).unwrap();
            assert!(CatalogData::read_from(&buf).is_err(), "{id} {user}");
        }
    }

    fn view_entry(id: u32, mode: ViewRefreshMode) -> ViewCatalogEntry {
        ViewCatalogEntry {
            view_id: ViewId(id),
            name: format!("v \"{id}\""),
            sql_definition: "SELECT a AS \"A b\" FROM t".into(),
            refresh_mode: mode,
            source_table_ids: vec![TableId(1), TableId(4)],
            created_at_commit_ts: 42,
            output_names: vec!["A b".into(), String::new()],
            source_view_ids: vec![ViewId(2)],
            table_bindings: vec![ViewTableBinding {
                table_id: TableId(1),
                schema_version: 3,
                visible_columns: 2,
            }],
            function_ids: vec![FunctionId(1), FunctionId(7)],
        }
    }

    #[test]
    fn view_entries_and_the_id_high_water_mark_round_trip() {
        let mut empty = view_entry(6, ViewRefreshMode::Sync);
        empty.source_table_ids.clear();
        empty.source_view_ids.clear();
        empty.table_bindings.clear();
        let cat = CatalogData {
            views: vec![
                view_entry(3, ViewRefreshMode::Sync),
                view_entry(5, ViewRefreshMode::Async),
                empty,
            ],
            next_view_id: 9,
            ..Default::default()
        };
        let mut buf = vec![0u8; 4096];
        cat.write_to(&mut buf).unwrap();
        let back = CatalogData::read_from(&buf).unwrap();
        assert_eq!(back.views, cat.views);
        assert_eq!(back.next_view_id, 9);
    }

    #[test]
    fn malformed_view_catalog_payloads_are_rejected() {
        let write = |cat: &CatalogData| {
            let mut buf = vec![0u8; 4096];
            cat.write_to(&mut buf).unwrap();
            buf
        };
        let mut cat = CatalogData {
            views: vec![view_entry(3, ViewRefreshMode::Sync)],
            next_view_id: 4,
            ..Default::default()
        };
        // Trailing bytes inside the declared payload.
        let mut buf = write(&cat);
        let len = u32::from_le_bytes(buf[32..36].try_into().unwrap());
        buf[32..36].copy_from_slice(&(len + 1).to_le_bytes());
        stamp_page_checksum(&mut buf);
        let err = CatalogData::read_from(&buf).unwrap_err().to_string();
        assert!(err.contains("1 unexpected bytes"), "{err}");

        cat.next_view_id = 3;
        let err = CatalogData::read_from(&write(&cat)).unwrap_err();
        assert!(err.to_string().contains("high-water mark 3"), "{err}");

        let mut entry = view_entry(3, ViewRefreshMode::Sync);
        entry.source_table_ids = vec![TableId(4), TableId(4)];
        let mut bytes = Vec::new();
        entry.encode(&mut bytes);
        let err = ViewCatalogEntry::decode(&mut bytes.as_slice()).unwrap_err();
        assert!(err.to_string().contains("source_table_ids"), "{err}");

        for bad_funcs in [
            vec![FunctionId(0)],
            vec![FunctionId(crate::udf::MAX_FUNCTION_ID + 1)],
            vec![FunctionId(3), FunctionId(3)],
            vec![FunctionId(5), FunctionId(2)],
        ] {
            let mut entry = view_entry(3, ViewRefreshMode::Sync);
            entry.function_ids = bad_funcs;
            let mut bytes = Vec::new();
            entry.encode(&mut bytes);
            assert!(ViewCatalogEntry::decode(&mut bytes.as_slice()).is_err());
        }

        // Every truncation of a valid entry is an error, never a panic or a short entry.
        let mut bytes = Vec::new();
        view_entry(3, ViewRefreshMode::Async).encode(&mut bytes);
        for len in 0..bytes.len() {
            assert!(ViewCatalogEntry::decode(&mut &bytes[..len]).is_err());
        }
    }

    #[test]
    fn blocked_view_flags_reserve_fixed_space_and_reject_damage() {
        let mut cat = CatalogData {
            views: vec![
                view_entry(3, ViewRefreshMode::Sync),
                view_entry(5, ViewRefreshMode::Async),
            ],
            next_view_id: 6,
            ..Default::default()
        };
        let mut buf_unblocked = vec![0u8; 4096];
        cat.write_to(&mut buf_unblocked).unwrap();
        let len_unblocked = u32::from_le_bytes(buf_unblocked[32..36].try_into().unwrap());

        cat.blocked_views.insert(ViewId(5));
        let mut buf_blocked = vec![0u8; 4096];
        cat.write_to(&mut buf_blocked).unwrap();
        let len_blocked = u32::from_le_bytes(buf_blocked[32..36].try_into().unwrap());
        assert_eq!(
            len_unblocked, len_blocked,
            "toggling blocked flag must add zero catalog bytes"
        );

        let back = CatalogData::read_from(&buf_blocked).unwrap();
        assert_eq!(back.blocked_views, BTreeSet::from([ViewId(5)]));

        // Corrupt the last blocked flag byte to 2 -> must be rejected.
        let end = 36 + len_blocked as usize;
        buf_blocked[end - 1] = 2;
        stamp_page_checksum(&mut buf_blocked);
        assert!(CatalogData::read_from(&buf_blocked).is_err());

        // Truncate the blocked status bytes -> must be rejected.
        buf_blocked[32..36].copy_from_slice(&(len_blocked - 1).to_le_bytes());
        stamp_page_checksum(&mut buf_blocked);
        assert!(CatalogData::read_from(&buf_blocked).is_err());
    }
}
