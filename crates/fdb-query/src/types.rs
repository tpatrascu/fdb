use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::num::NonZeroU8;
use std::sync::Arc;

use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema, SchemaRef, TimeUnit};

use crate::error::{Error, Result};

/// Logical page identifier inside `data.pax`. `PageId(0)` is always the MetaPage
/// and also serves as the `NONE` sentinel in sibling/overflow/free-list links.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PageId(pub u32);

impl PageId {
    pub const META: PageId = PageId(0);
    pub const CATALOG: PageId = PageId(1);
    pub const NONE: PageId = PageId(0);

    #[inline]
    pub fn is_none(self) -> bool {
        self.0 == 0
    }
}

/// Monotonic Write-Ahead Log Sequence Number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Lsn(pub u64);

impl Lsn {
    pub const ZERO: Lsn = Lsn(0);
}

/// Monotonic Transaction Identifier. `TxnId(0)` denotes "no transaction".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TxnId(pub u64);

impl TxnId {
    pub const NONE: TxnId = TxnId(0);

    #[inline]
    pub fn is_none(self) -> bool {
        self.0 == 0
    }
}

/// Stable clustered primary row identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct RowId(pub u64);

/// Table identifier in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TableId(pub u32);

#[doc(hidden)]
pub const TEMP_ID_BIT: u32 = 1 << 31;

impl TableId {
    /// The table of durable positions, see `ingest/positions.rs`.
    #[doc(hidden)]
    pub const POSITIONS: TableId = TableId(TEMP_ID_BIT - 1);
    /// The table of users and rights, see `rights/store.rs`.
    #[doc(hidden)]
    pub const RIGHTS: TableId = TableId(TEMP_ID_BIT - 2);
    /// The table of native scalar functions, see `udf/store.rs`. The lowest ID of a system table.
    #[doc(hidden)]
    pub const FUNCTIONS: TableId = TableId(TEMP_ID_BIT - 3);

    /// Whether this is a table of the engine itself. Such a table has a fixed ID and is stored in
    /// the catalog like any other, but names, public methods and CDC do not reach it.
    pub fn is_system(self) -> bool {
        self == Self::POSITIONS || self == Self::RIGHTS || self == Self::FUNCTIONS
    }

    pub fn is_temp(self) -> bool {
        self.0 & TEMP_ID_BIT != 0
    }
}

/// Tells databases apart. Drawn at random when a database is created and never changed, so a
/// copy of the files has the ID of the original.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(pub [u8; 16]);

impl DatabaseId {
    /// Draw an ID from the random numbers of the operating system.
    #[doc(hidden)]
    pub fn random() -> Result<Self> {
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(|err| {
            Error::Io(std::io::Error::other(format!(
                "no random database ID from the operating system: {err}"
            )))
        })?;
        Ok(Self(id))
    }

    /// Zero marks a file without an ID.
    #[doc(hidden)]
    pub fn is_zero(self) -> bool {
        self.0 == [0; 16]
    }

    #[doc(hidden)]
    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let id = Self(read_exact(input)?);
        if id.is_zero() {
            return Err(Error::InvalidSchema("database ID is zero".into()));
        }
        Ok(id)
    }
}

impl std::fmt::Display for DatabaseId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl std::fmt::Debug for DatabaseId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DatabaseId({self})")
    }
}

/// A subscription of this database to another one. IDs start at 1 and are never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(pub u32);

/// A database user. IDs start at 1 and are never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UserId(pub u32);

/// View identifier. Ordinary and durable materialized views share a catalog allocator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ViewId(pub u32);

impl ViewId {
    /// Whether this ID belongs to an in-memory view. Such IDs are never written to disk.
    pub fn is_in_memory(self) -> bool {
        self.0 & TEMP_ID_BIT != 0
    }
}

/// A table or a materialized view of a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RelationId {
    Table(TableId),
    View(ViewId),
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

/// The part of a base table a view definition was bound against.
///
/// `ALTER TABLE ... ADD COLUMN` only appends columns, so the first `visible_columns` columns of
/// the current schema are exactly the ones the definition saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewTableBinding {
    pub table_id: TableId,
    pub schema_version: u32,
    pub visible_columns: u32,
}

/// What a statement does, see `SqlSession::set_allowed` of `fdb`.
/// `EXPLAIN` has the kind of the statement that it explains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StatementKind {
    /// `SELECT`, `VALUES` and `TABLE`.
    Query,
    /// `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `TRUNCATE`.
    Write,
    /// `BEGIN`, `COMMIT` and `ROLLBACK`.
    Transaction,
    /// `SHOW` and `DESCRIBE`.
    Show,
    /// Creates, changes or drops a table, a view, an index or a trigger, also with the result of a
    /// query.
    Schema,
    /// Everything about the operation of the database: settings, users and rights, what the CDC log
    /// keeps, how long a view lives, `VACUUM` and `CHECKPOINT`.
    Admin,
}

impl StatementKind {
    pub const ALL: [Self; 6] = [
        Self::Query,
        Self::Write,
        Self::Transaction,
        Self::Show,
        Self::Schema,
        Self::Admin,
    ];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Write => "write",
            Self::Transaction => "transaction",
            Self::Show => "show",
            Self::Schema => "schema",
            Self::Admin => "admin",
        }
    }
}

/// Secondary index identifier in the catalog. `IndexId(0)` denotes "no index".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct IndexId(pub u32);

impl IndexId {
    pub fn is_temp(self) -> bool {
        self.0 & TEMP_ID_BIT != 0
    }

    pub const NONE: IndexId = IndexId(0);

    #[inline]
    pub fn is_none(self) -> bool {
        self.0 == 0
    }
}

/// Secondary B+ tree index definition persisted in the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    pub index_id: IndexId,
    pub table_id: TableId,
    pub name: String,
    pub column_indices: Vec<usize>,
    pub unique: bool,
    pub is_primary: bool,
}

impl IndexDef {
    pub fn validate(&self, schema: &TableSchema) -> Result<()> {
        if self.name.is_empty() {
            return Err(Error::InvalidSchema("index name cannot be empty".into()));
        }
        if self.column_indices.is_empty() {
            return Err(Error::InvalidSchema(
                "index must reference at least one column".into(),
            ));
        }
        if self.column_indices.len() > u16::MAX as usize {
            return Err(Error::InvalidSchema("too many index columns".into()));
        }
        if self.is_primary && !self.unique {
            return Err(Error::InvalidSchema(
                "primary key index must be unique".into(),
            ));
        }
        for (i, &col_idx) in self.column_indices.iter().enumerate() {
            let col = schema.columns.get(col_idx).ok_or_else(|| {
                Error::InvalidSchema(format!(
                    "index '{}' column index {col_idx} out of bounds for table '{}'",
                    self.name, schema.name
                ))
            })?;
            if self.column_indices[..i].contains(&col_idx) {
                return Err(Error::InvalidSchema(format!(
                    "duplicate column '{}' in index '{}'",
                    col.name, self.name
                )));
            }
            if col.data_type.is_list() {
                return Err(Error::InvalidSchema(format!(
                    "cannot index array column '{}' in table '{}'",
                    col.name, schema.name
                )));
            }
            if self.is_primary && col.nullable {
                return Err(Error::InvalidSchema(format!(
                    "primary key column '{}' in table '{}' must be NOT NULL",
                    col.name, schema.name
                )));
            }
        }
        Ok(())
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.index_id.0.to_le_bytes());
        out.extend_from_slice(&self.table_id.0.to_le_bytes());
        encode_str(&self.name, out);
        out.extend_from_slice(&(self.column_indices.len() as u16).to_le_bytes());
        for &col_idx in &self.column_indices {
            out.extend_from_slice(&(col_idx as u16).to_le_bytes());
        }
        out.push(u8::from(self.unique));
        out.push(u8::from(self.is_primary));
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let index_id = IndexId(read_u32(input)?);
        let table_id = TableId(read_u32(input)?);
        let name = decode_str(input)?;
        let col_count = read_u16(input)? as usize;
        let mut column_indices = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            column_indices.push(usize::from(read_u16(input)?));
        }
        let unique = read_u8(input)? != 0;
        let is_primary = read_u8(input)? != 0;
        Ok(Self {
            index_id,
            table_id,
            name,
            column_indices,
            unique,
            is_primary,
        })
    }
}

/// Append the ordinals of primary key columns, none for a table without a primary key.
#[doc(hidden)]
pub fn encode_key_columns(columns: &[usize], out: &mut Vec<u8>) {
    out.extend_from_slice(&(columns.len() as u16).to_le_bytes());
    for &column in columns {
        out.extend_from_slice(&(column as u16).to_le_bytes());
    }
}

/// Read what [`encode_key_columns`] wrote for a relation with these columns.
#[doc(hidden)]
pub fn decode_key_columns(input: &mut &[u8], columns: &[ColumnDef]) -> Result<Vec<usize>> {
    let count = read_u16(input)? as usize;
    if count > input.len() / 2 {
        return Err(Error::InvalidSchema("truncated primary key columns".into()));
    }
    let mut key = Vec::with_capacity(count);
    let mut seen = vec![false; columns.len()];
    for _ in 0..count {
        let ordinal = usize::from(read_u16(input)?);
        let valid = columns
            .get(ordinal)
            .is_some_and(|column| !column.nullable && !column.data_type.is_list());
        if !valid || std::mem::replace(&mut seen[ordinal], true) {
            return Err(Error::InvalidSchema(format!(
                "invalid primary key column {ordinal}"
            )));
        }
        key.push(ordinal);
    }
    Ok(key)
}

/// Signed multiplicity weight for DBSP Z-sets (`+1` insert, `-1` delete, `0` absent).
pub type Weight = i64;

/// Maximum supported nested array depth (`T[]` = 1 up to `T[][][][]` = 4).
pub const MAX_LIST_DEPTH: u8 = 4;

/// Maximum total elements across all nesting levels in a single array value.
pub const MAX_ARRAY_ELEMENTS: usize = 1 << 24;

/// Scalar element types supported directly and as bounded-depth array leaf elements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ScalarType {
    Bool = 1,
    Int32 = 2,
    Int64 = 3,
    UInt64 = 4,
    Float32 = 5,
    Float64 = 6,
    Timestamp = 7,
    VarChar = 8,
    VarBytes = 9,
}

impl ScalarType {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Bool),
            2 => Ok(Self::Int32),
            3 => Ok(Self::Int64),
            4 => Ok(Self::UInt64),
            5 => Ok(Self::Float32),
            6 => Ok(Self::Float64),
            7 => Ok(Self::Timestamp),
            8 => Ok(Self::VarChar),
            9 => Ok(Self::VarBytes),
            _ => Err(Error::InvalidSchema(format!("unknown ScalarType tag {v}"))),
        }
    }

    #[inline]
    pub const fn to_data_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Bool,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::UInt64 => DataType::UInt64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Timestamp => DataType::Timestamp,
            Self::VarChar => DataType::VarChar,
            Self::VarBytes => DataType::VarBytes,
        }
    }

    #[inline]
    pub const fn from_data_type(dt: DataType) -> Option<Self> {
        match dt {
            DataType::Bool => Some(Self::Bool),
            DataType::Int32 => Some(Self::Int32),
            DataType::Int64 => Some(Self::Int64),
            DataType::UInt64 => Some(Self::UInt64),
            DataType::Float32 => Some(Self::Float32),
            DataType::Float64 => Some(Self::Float64),
            DataType::Timestamp => Some(Self::Timestamp),
            DataType::VarChar => Some(Self::VarChar),
            DataType::VarBytes => Some(Self::VarBytes),
            DataType::List { .. } => None,
        }
    }

    #[inline]
    pub const fn is_numeric(self) -> bool {
        matches!(
            self,
            Self::Int32 | Self::Int64 | Self::UInt64 | Self::Float32 | Self::Float64
        )
    }
}

/// Supported column data types in Arrow-native PAX column arrays and query execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataType {
    Bool,
    Int32,
    Int64,
    UInt64,
    Float32,
    Float64,
    Timestamp,
    VarChar,
    VarBytes,
    /// Bounded-depth nested array (`1 <= depth <= MAX_LIST_DEPTH`).
    List {
        elem: ScalarType,
        depth: NonZeroU8,
    },
}

impl DataType {
    /// Construct a `List` type wrapping `inner`, incrementing nesting depth up to `MAX_LIST_DEPTH`.
    pub fn list_of(inner: DataType) -> Result<Self> {
        match inner {
            DataType::List { elem, depth } => {
                let next = depth.get().saturating_add(1);
                if next > MAX_LIST_DEPTH {
                    return Err(Error::SqlPlan(format!(
                        "array nesting depth exceeds maximum of {MAX_LIST_DEPTH}"
                    )));
                }
                Ok(DataType::List {
                    elem,
                    depth: NonZeroU8::new(next).unwrap(),
                })
            }
            scalar => Ok(DataType::List {
                elem: ScalarType::from_data_type(scalar).expect("non-list is scalar"),
                depth: NonZeroU8::new(1).unwrap(),
            }),
        }
    }

    /// Construct a `List` type directly from `(elem, depth)` validating `1 <= depth <= MAX_LIST_DEPTH`.
    pub fn list(elem: ScalarType, depth: u8) -> Result<Self> {
        if depth == 0 || depth > MAX_LIST_DEPTH {
            return Err(Error::InvalidSchema(format!(
                "invalid array nesting depth {depth} (expected 1..={MAX_LIST_DEPTH})"
            )));
        }
        Ok(DataType::List {
            elem,
            depth: NonZeroU8::new(depth).unwrap(),
        })
    }

    /// Peel one outer `List` layer, returning the element `DataType` if `self` is a `List`.
    #[inline]
    pub const fn element_type(self) -> Option<DataType> {
        match self {
            DataType::List { elem, depth } => {
                let d = depth.get();
                if d == 1 {
                    Some(elem.to_data_type())
                } else {
                    match NonZeroU8::new(d - 1) {
                        Some(inner_depth) => Some(DataType::List {
                            elem,
                            depth: inner_depth,
                        }),
                        None => None,
                    }
                }
            }
            _ => None,
        }
    }

    #[inline]
    pub const fn is_list(self) -> bool {
        matches!(self, DataType::List { .. })
    }

    #[inline]
    pub const fn list_parts(self) -> Option<(ScalarType, NonZeroU8)> {
        match self {
            DataType::List { elem, depth } => Some((elem, depth)),
            _ => None,
        }
    }

    /// Wire byte length: 1 byte for scalars (`1..=9`), 2 bytes for `List` (`10..=13` + elem tag).
    #[inline]
    pub const fn encoded_len(self) -> usize {
        if self.is_list() { 2 } else { 1 }
    }

    /// Encode `DataType` into the V1 variable-width tag format (1B scalar, 2B list).
    pub fn encode(self, out: &mut Vec<u8>) {
        match self {
            DataType::Bool => out.push(ScalarType::Bool as u8),
            DataType::Int32 => out.push(ScalarType::Int32 as u8),
            DataType::Int64 => out.push(ScalarType::Int64 as u8),
            DataType::UInt64 => out.push(ScalarType::UInt64 as u8),
            DataType::Float32 => out.push(ScalarType::Float32 as u8),
            DataType::Float64 => out.push(ScalarType::Float64 as u8),
            DataType::Timestamp => out.push(ScalarType::Timestamp as u8),
            DataType::VarChar => out.push(ScalarType::VarChar as u8),
            DataType::VarBytes => out.push(ScalarType::VarBytes as u8),
            DataType::List { elem, depth } => {
                debug_assert!(depth.get() <= MAX_LIST_DEPTH);
                out.push(9 + depth.get());
                out.push(elem as u8);
            }
        }
    }

    /// Decode `DataType` from the V1 variable-width tag format (1B scalar, 2B list).
    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let tag = read_u8(input)?;
        match tag {
            1..=9 => Ok(ScalarType::from_u8(tag)?.to_data_type()),
            10..=13 => {
                let depth = NonZeroU8::new(tag - 9).unwrap();
                let elem = ScalarType::from_u8(read_u8(input)?)?;
                Ok(DataType::List { elem, depth })
            }
            _ => Err(Error::InvalidSchema(format!("unknown DataType tag {tag}"))),
        }
    }

    /// Byte size of the column array for `slot_capacity` slots (before 16-byte alignment padding).
    /// - `Bool` is 1-bit packed (`ceil(N / 64) * 8` bytes, native Arrow `BooleanArray`).
    /// - `VarChar` / `VarBytes` / `List` store 16-byte Arrow `ByteView` / `VarSlot` slots (`16 * N` bytes).
    #[inline]
    pub const fn array_byte_len(self, slot_capacity: usize) -> usize {
        match self {
            DataType::Bool => slot_capacity.div_ceil(64) * 8,
            DataType::Int32 | DataType::Float32 => slot_capacity * 4,
            DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => {
                slot_capacity * 8
            }
            DataType::VarChar | DataType::VarBytes | DataType::List { .. } => slot_capacity * 16,
        }
    }

    #[inline]
    pub const fn is_varlen(self) -> bool {
        matches!(
            self,
            DataType::VarChar | DataType::VarBytes | DataType::List { .. }
        )
    }

    pub const fn name(self) -> &'static str {
        match self {
            DataType::Bool => "BOOL",
            DataType::Int32 => "INT32",
            DataType::Int64 => "INT64",
            DataType::UInt64 => "UINT64",
            DataType::Float32 => "FLOAT32",
            DataType::Float64 => "FLOAT64",
            DataType::Timestamp => "TIMESTAMP",
            DataType::VarChar => "VARCHAR",
            DataType::VarBytes => "VARBYTES",
            DataType::List { elem, depth } => match (elem, depth.get()) {
                (ScalarType::Bool, 1) => "BOOL[]",
                (ScalarType::Bool, 2) => "BOOL[][]",
                (ScalarType::Bool, 3) => "BOOL[][][]",
                (ScalarType::Bool, 4) => "BOOL[][][][]",
                (ScalarType::Int32, 1) => "INT32[]",
                (ScalarType::Int32, 2) => "INT32[][]",
                (ScalarType::Int32, 3) => "INT32[][][]",
                (ScalarType::Int32, 4) => "INT32[][][][]",
                (ScalarType::Int64, 1) => "INT64[]",
                (ScalarType::Int64, 2) => "INT64[][]",
                (ScalarType::Int64, 3) => "INT64[][][]",
                (ScalarType::Int64, 4) => "INT64[][][][]",
                (ScalarType::UInt64, 1) => "UINT64[]",
                (ScalarType::UInt64, 2) => "UINT64[][]",
                (ScalarType::UInt64, 3) => "UINT64[][][]",
                (ScalarType::UInt64, 4) => "UINT64[][][][]",
                (ScalarType::Float32, 1) => "FLOAT32[]",
                (ScalarType::Float32, 2) => "FLOAT32[][]",
                (ScalarType::Float32, 3) => "FLOAT32[][][]",
                (ScalarType::Float32, 4) => "FLOAT32[][][][]",
                (ScalarType::Float64, 1) => "FLOAT64[]",
                (ScalarType::Float64, 2) => "FLOAT64[][]",
                (ScalarType::Float64, 3) => "FLOAT64[][][]",
                (ScalarType::Float64, 4) => "FLOAT64[][][][]",
                (ScalarType::Timestamp, 1) => "TIMESTAMP[]",
                (ScalarType::Timestamp, 2) => "TIMESTAMP[][]",
                (ScalarType::Timestamp, 3) => "TIMESTAMP[][][]",
                (ScalarType::Timestamp, 4) => "TIMESTAMP[][][][]",
                (ScalarType::VarChar, 1) => "VARCHAR[]",
                (ScalarType::VarChar, 2) => "VARCHAR[][]",
                (ScalarType::VarChar, 3) => "VARCHAR[][][]",
                (ScalarType::VarChar, 4) => "VARCHAR[][][][]",
                (ScalarType::VarBytes, 1) => "VARBYTES[]",
                (ScalarType::VarBytes, 2) => "VARBYTES[][]",
                (ScalarType::VarBytes, 3) => "VARBYTES[][][]",
                (ScalarType::VarBytes, 4) => "VARBYTES[][][][]",
                _ => "LIST",
            },
        }
    }

    pub fn to_arrow_type(self) -> ArrowDataType {
        match self {
            DataType::Bool => ArrowDataType::Boolean,
            DataType::Int32 => ArrowDataType::Int32,
            DataType::Int64 => ArrowDataType::Int64,
            DataType::UInt64 => ArrowDataType::UInt64,
            DataType::Float32 => ArrowDataType::Float32,
            DataType::Float64 => ArrowDataType::Float64,
            DataType::Timestamp => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::VarChar => ArrowDataType::Utf8View,
            DataType::VarBytes => ArrowDataType::BinaryView,
            DataType::List { elem, depth } => {
                let mut cur = elem.to_data_type().to_arrow_type();
                for _ in 0..depth.get() {
                    cur = ArrowDataType::List(Arc::new(Field::new("item", cur, true)));
                }
                cur
            }
        }
    }

    #[doc(hidden)]
    pub fn from_arrow_type(data_type: &ArrowDataType) -> Option<Self> {
        let mut depth: u8 = 0;
        let mut cur = data_type;
        while let ArrowDataType::List(field) = cur {
            depth = depth.checked_add(1)?;
            if depth > MAX_LIST_DEPTH {
                return None;
            }
            cur = field.data_type();
        }
        let scalar = match cur {
            ArrowDataType::Boolean => ScalarType::Bool,
            ArrowDataType::Int32 => ScalarType::Int32,
            ArrowDataType::Int64 => ScalarType::Int64,
            ArrowDataType::UInt64 => ScalarType::UInt64,
            ArrowDataType::Float32 => ScalarType::Float32,
            ArrowDataType::Float64 => ScalarType::Float64,
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => ScalarType::Timestamp,
            ArrowDataType::Utf8View => ScalarType::VarChar,
            ArrowDataType::BinaryView => ScalarType::VarBytes,
            _ => return None,
        };
        match NonZeroU8::new(depth) {
            None => Some(scalar.to_data_type()),
            Some(depth) => Some(Self::List {
                elem: scalar,
                depth,
            }),
        }
    }
}

/// Column definition inside a `TableSchema`.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub default: Option<Value>,
}

impl ColumnDef {
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
            default: None,
        }
    }

    pub fn with_default(mut self, value: Value) -> Self {
        self.default = Some(value);
        self
    }

    pub fn to_arrow_field(&self) -> Field {
        Field::new(&self.name, self.data_type.to_arrow_type(), self.nullable)
    }

    #[doc(hidden)]
    pub fn encode(&self, out: &mut Vec<u8>) {
        encode_str(&self.name, out);
        self.data_type.encode(out);
        out.push(u8::from(self.nullable));
        match &self.default {
            None => out.push(0),
            Some(v) => {
                out.push(1);
                v.encode(out);
            }
        }
    }

    #[doc(hidden)]
    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let name = decode_str(input)?;
        let data_type = DataType::decode(input)?;
        let nullable = read_u8(input)? != 0;
        let has_default = read_u8(input)? != 0;
        let default = if has_default {
            Some(Value::decode(input)?)
        } else {
            None
        };
        Ok(Self {
            name,
            data_type,
            nullable,
            default,
        })
    }
}

/// Identifiers fdb refuses to accept as *user-supplied* column names (R24).
///
/// `_row_id` is also a readable virtual column on base-table scans. `_weight` is **not** a
/// column at all: the Phase 4A cutover removed the virtual weight column and Z-set weights now
/// travel out of band in the CDC weights array. It stays reserved here so a `CREATE TABLE` /
/// `ALTER TABLE ADD COLUMN` cannot mint an ordinary user column whose name a CDC consumer
/// keying on `_weight` would mistake for the Z-set weight. Reserving the *name* deliberately
/// does not resurrect it as something readable -- `SELECT _weight` remains an unknown column.
///
/// This list is only consulted where a *new* name is being introduced. The sites that resolve
/// an identifier against an existing schema (`CREATE INDEX`, `INSERT` target list, `UPDATE` /
/// `ON CONFLICT DO UPDATE` assignment targets) keep testing `_row_id` alone: that one really is
/// a system column there, whereas `_weight` names nothing, so those sites correctly fall
/// through to their "unknown column" error rather than claiming `_weight` is a system column.
#[doc(hidden)]
pub const RESERVED_COLUMN_NAMES: [&str; 2] = ["_row_id", "_weight"];

/// Versioned relational table schema.
#[derive(Debug, Clone, PartialEq)]
pub struct TableSchema {
    pub table_id: TableId,
    pub name: String,
    pub version: u32,
    pub columns: Vec<ColumnDef>,
}

impl TableSchema {
    pub fn validate(&self) -> Result<()> {
        if self.name.is_empty() {
            return Err(Error::InvalidSchema("table name cannot be empty".into()));
        }
        if self.columns.is_empty() {
            return Err(Error::InvalidSchema(
                "table must have at least one column".into(),
            ));
        }
        if self.columns.len() > u16::MAX as usize {
            return Err(Error::InvalidSchema("too many columns".into()));
        }
        for (i, col) in self.columns.iter().enumerate() {
            if let DataType::List { depth, .. } = col.data_type
                && depth.get() > MAX_LIST_DEPTH
            {
                return Err(Error::InvalidSchema("invalid array depth".into()));
            }
            if col.name.is_empty() {
                return Err(Error::InvalidSchema(format!("column {i} has empty name")));
            }
            for other in &self.columns[..i] {
                if other.name == col.name {
                    return Err(Error::InvalidSchema(format!(
                        "duplicate column name '{}'",
                        col.name
                    )));
                }
            }
            if let Some(ref def) = col.default {
                def.validate_for_column(col)?;
            }
        }
        Ok(())
    }

    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    pub fn validate_row(&self, values: &[Value]) -> Result<()> {
        if values.len() != self.columns.len() {
            return Err(Error::InvalidSchema(format!(
                "row has {} values, expected {} for table '{}'",
                values.len(),
                self.columns.len(),
                self.name
            )));
        }
        for (col, val) in self.columns.iter().zip(values.iter()) {
            val.validate_for_column(col)?;
        }
        Ok(())
    }

    /// Build an Apache Arrow `SchemaRef` for a projection of this table.
    pub fn to_arrow_schema(&self, projection: Option<&[usize]>, include_row_id: bool) -> SchemaRef {
        let mut fields = Vec::new();
        if include_row_id {
            fields.push(Field::new("_row_id", ArrowDataType::UInt64, false));
        }
        match projection {
            Some(cols) => {
                for &idx in cols {
                    fields.push(self.columns[idx].to_arrow_field());
                }
            }
            None => {
                for col in &self.columns {
                    fields.push(col.to_arrow_field());
                }
            }
        }
        Arc::new(ArrowSchema::new(fields))
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.table_id.0.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
        encode_str(&self.name, out);
        out.extend_from_slice(&(self.columns.len() as u16).to_le_bytes());
        for col in &self.columns {
            col.encode(out);
        }
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let table_id = TableId(read_u32(input)?);
        let version = read_u32(input)?;
        let name = decode_str(input)?;
        let col_count = read_u16(input)? as usize;
        if col_count > input.len() / 7 {
            return Err(Error::InvalidSchema("truncated column definitions".into()));
        }
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            columns.push(ColumnDef::decode(input)?);
        }
        Ok(TableSchema {
            table_id,
            name,
            version,
            columns,
        })
    }
}

/// Dynamic typed value used in row-oriented OLTP APIs and WAL records.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Timestamp(i64),
    VarChar(String),
    VarBytes(Vec<u8>),
    /// Self-describing bounded-depth array (`1 <= depth <= MAX_LIST_DEPTH`).
    List {
        elem: ScalarType,
        depth: NonZeroU8,
        values: Vec<Value>,
    },
}

/// Count total nested element slots across all list depths, aborting with `Error::SqlExec`
/// as soon as `MAX_ARRAY_ELEMENTS` is exceeded.
pub fn validate_list_element_count(values: &[Value]) -> Result<usize> {
    fn visit(values: &[Value], total: &mut usize) -> Result<()> {
        *total = total.saturating_add(values.len());
        if *total > MAX_ARRAY_ELEMENTS {
            return Err(Error::SqlExec(format!(
                "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
            )));
        }
        for v in values {
            if let Value::List { values: inner, .. } = v {
                visit(inner, total)?;
            }
        }
        Ok(())
    }
    let mut total = 0usize;
    visit(values, &mut total)?;
    Ok(total)
}

/// Approximate bytes of a row held as a `Vec<Value>`.
#[doc(hidden)]
pub fn row_bytes<'v>(values: impl IntoIterator<Item = &'v Value>) -> usize {
    values
        .into_iter()
        .map(|v| size_of::<Value>() + value_heap_bytes(v))
        .sum::<usize>()
        + size_of::<Vec<Value>>()
}

/// Approximate heap bytes owned by a `Value` (recursive for `Value::List`).
#[doc(hidden)]
pub fn value_heap_bytes(v: &Value) -> usize {
    match v {
        Value::VarChar(s) => s.capacity(),
        Value::VarBytes(b) => b.capacity(),
        Value::List { values, .. } => {
            let mut bytes = values
                .capacity()
                .saturating_mul(std::mem::size_of::<Value>());
            for item in values {
                bytes = bytes.saturating_add(value_heap_bytes(item));
            }
            bytes
        }
        _ => 0,
    }
}

impl Value {
    pub const fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "NULL",
            Value::Bool(_) => "BOOL",
            Value::Int32(_) => "INT32",
            Value::Int64(_) => "INT64",
            Value::UInt64(_) => "UINT64",
            Value::Float32(_) => "FLOAT32",
            Value::Float64(_) => "FLOAT64",
            Value::Timestamp(_) => "TIMESTAMP",
            Value::VarChar(_) => "VARCHAR",
            Value::VarBytes(_) => "VARBYTES",
            Value::List { elem, depth, .. } => DataType::List {
                elem: *elem,
                depth: *depth,
            }
            .name(),
        }
    }

    pub fn validate_for_column(&self, col: &ColumnDef) -> Result<()> {
        match (self, col.data_type) {
            (Value::Null, _) => {
                if col.nullable {
                    Ok(())
                } else {
                    Err(Error::NotNullViolation {
                        column: col.name.clone(),
                    })
                }
            }
            (Value::Bool(_), DataType::Bool)
            | (Value::Int32(_), DataType::Int32)
            | (Value::Int64(_), DataType::Int64)
            | (Value::UInt64(_), DataType::UInt64)
            | (Value::Float32(_), DataType::Float32)
            | (Value::Float64(_), DataType::Float64)
            | (Value::Timestamp(_), DataType::Timestamp)
            | (Value::VarChar(_), DataType::VarChar)
            | (Value::VarBytes(_), DataType::VarBytes) => Ok(()),
            (
                Value::List {
                    elem,
                    depth,
                    values,
                },
                DataType::List {
                    elem: col_elem,
                    depth: col_depth,
                },
            ) if *elem == col_elem && *depth == col_depth => {
                validate_list_element_count(values)?;
                let child_dt = col.data_type.element_type().unwrap();
                let child_col = ColumnDef::new(&col.name, child_dt, true);
                for item in values {
                    item.validate_for_column(&child_col)?;
                }
                Ok(())
            }
            _ => Err(Error::TypeMismatch {
                column: col.name.clone(),
                expected: col.data_type.name(),
                actual: self.type_name(),
            }),
        }
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Value::Null => out.push(0),
            Value::Bool(v) => {
                out.push(1);
                out.push(u8::from(*v));
            }
            Value::Int32(v) => {
                out.push(2);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::Int64(v) => {
                out.push(3);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::UInt64(v) => {
                out.push(4);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::Float32(v) => {
                out.push(5);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::Float64(v) => {
                out.push(6);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::Timestamp(v) => {
                out.push(7);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::VarChar(s) => {
                out.push(8);
                encode_bytes(s.as_bytes(), out);
            }
            Value::VarBytes(b) => {
                out.push(9);
                encode_bytes(b, out);
            }
            Value::List {
                elem,
                depth,
                values,
            } => {
                debug_assert!(depth.get() <= MAX_LIST_DEPTH);
                out.push(9 + depth.get());
                out.push(*elem as u8);
                out.extend_from_slice(&(values.len() as u32).to_le_bytes());
                for item in values {
                    item.encode(out);
                }
            }
        }
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let mut remaining_elements = MAX_ARRAY_ELEMENTS;
        Self::decode_checked(input, &mut remaining_elements, None)
    }

    fn decode_checked(
        input: &mut &[u8],
        remaining_elements: &mut usize,
        expected: Option<DataType>,
    ) -> Result<Self> {
        let tag = read_u8(input)?;
        let val = match tag {
            0 => Value::Null,
            1 => Value::Bool(read_u8(input)? != 0),
            2 => Value::Int32(i32::from_le_bytes(read_exact::<4>(input)?)),
            3 => Value::Int64(i64::from_le_bytes(read_exact::<8>(input)?)),
            4 => Value::UInt64(u64::from_le_bytes(read_exact::<8>(input)?)),
            5 => Value::Float32(f32::from_le_bytes(read_exact::<4>(input)?)),
            6 => Value::Float64(f64::from_le_bytes(read_exact::<8>(input)?)),
            7 => Value::Timestamp(i64::from_le_bytes(read_exact::<8>(input)?)),
            8 => {
                let b = decode_bytes(input)?;
                let s = String::from_utf8(b)
                    .map_err(|e| Error::InvalidSchema(format!("invalid utf8 in VarChar: {e}")))?;
                Value::VarChar(s)
            }
            9 => Value::VarBytes(decode_bytes(input)?),
            10..=13 => {
                let depth = NonZeroU8::new(tag - 9).unwrap();
                let elem = ScalarType::from_u8(read_u8(input)?)?;
                let list_dt = DataType::List { elem, depth };
                if let Some(exp) = expected
                    && exp != list_dt
                {
                    return Err(Error::InvalidSchema(format!(
                        "nested Value::List type mismatch: expected {}, got {}",
                        exp.name(),
                        list_dt.name()
                    )));
                }
                let len = read_u32(input)? as usize;
                if len > *remaining_elements {
                    return Err(Error::InvalidSchema(format!(
                        "decoded array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
                    )));
                }
                if len > input.len() {
                    return Err(Error::InvalidSchema("truncated Value::List payload".into()));
                }
                *remaining_elements -= len;
                let child_dt = list_dt.element_type().unwrap();
                let mut values = Vec::with_capacity(len);
                for _ in 0..len {
                    values.push(Self::decode_checked(
                        input,
                        remaining_elements,
                        Some(child_dt),
                    )?);
                }
                return Ok(Value::List {
                    elem,
                    depth,
                    values,
                });
            }
            _ => return Err(Error::InvalidSchema(format!("unknown Value tag {tag}"))),
        };
        if let Some(exp) = expected
            && !matches!(val, Value::Null)
        {
            let actual = match &val {
                Value::Bool(_) => DataType::Bool,
                Value::Int32(_) => DataType::Int32,
                Value::Int64(_) => DataType::Int64,
                Value::UInt64(_) => DataType::UInt64,
                Value::Float32(_) => DataType::Float32,
                Value::Float64(_) => DataType::Float64,
                Value::Timestamp(_) => DataType::Timestamp,
                Value::VarChar(_) => DataType::VarChar,
                Value::VarBytes(_) => DataType::VarBytes,
                Value::Null | Value::List { .. } => unreachable!(),
            };
            if actual != exp {
                return Err(Error::InvalidSchema(format!(
                    "Value::List element type mismatch: expected {}, got {}",
                    exp.name(),
                    actual.name()
                )));
            }
        }
        Ok(val)
    }

    #[inline]
    pub fn as_ord(&self) -> OrdValue {
        OrdValue(self.clone())
    }
}

/// Total-ordering wrapper around `Value` (using IEEE-754 `total_cmp` for floats)
/// so typed rows and column values can serve as keys in DBSP `ZSet`s and `IndexedZSet`s.
#[derive(Debug, Clone)]
pub struct OrdValue(pub Value);

impl OrdValue {
    fn tag_of(v: &Value) -> u8 {
        match v {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int32(_) => 2,
            Value::Int64(_) => 3,
            Value::UInt64(_) => 4,
            Value::Float32(_) => 5,
            Value::Float64(_) => 6,
            Value::Timestamp(_) => 7,
            Value::VarChar(_) => 8,
            Value::VarBytes(_) => 9,
            Value::List { depth, .. } => 9 + depth.get(),
        }
    }

    pub(crate) fn cmp_value(lhs: &Value, rhs: &Value) -> Ordering {
        match (lhs, rhs) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Int32(a), Value::Int32(b)) => a.cmp(b),
            (Value::Int64(a), Value::Int64(b)) => a.cmp(b),
            (Value::UInt64(a), Value::UInt64(b)) => a.cmp(b),
            (Value::Float32(a), Value::Float32(b)) => a.total_cmp(b),
            (Value::Float64(a), Value::Float64(b)) => a.total_cmp(b),
            (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
            (Value::VarChar(a), Value::VarChar(b)) => a.cmp(b),
            (Value::VarBytes(a), Value::VarBytes(b)) => a.cmp(b),
            (
                Value::List {
                    elem: e1,
                    depth: d1,
                    values: a,
                },
                Value::List {
                    elem: e2,
                    depth: d2,
                    values: b,
                },
            ) => {
                if d1 != d2 {
                    return d1.cmp(d2);
                }
                if e1 != e2 {
                    return (*e1 as u8).cmp(&(*e2 as u8));
                }
                for (x, y) in a.iter().zip(b.iter()) {
                    // Inside a list, NULL elements sort AFTER non-NULL elements.
                    let ord = match (x, y) {
                        (Value::Null, Value::Null) => Ordering::Equal,
                        (Value::Null, _) => Ordering::Greater,
                        (_, Value::Null) => Ordering::Less,
                        (x, y) => Self::cmp_value(x, y),
                    };
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                a.len().cmp(&b.len())
            }
            _ => Self::tag_of(lhs).cmp(&Self::tag_of(rhs)),
        }
    }

    fn hash_value<H: Hasher>(v: &Value, state: &mut H) {
        Self::tag_of(v).hash(state);
        match v {
            Value::Null => {}
            Value::Bool(v) => v.hash(state),
            Value::Int32(v) => v.hash(state),
            Value::Int64(v) => v.hash(state),
            Value::UInt64(v) => v.hash(state),
            Value::Float32(v) => v.to_bits().hash(state),
            Value::Float64(v) => v.to_bits().hash(state),
            Value::Timestamp(v) => v.hash(state),
            Value::VarChar(v) => v.hash(state),
            Value::VarBytes(v) => v.hash(state),
            Value::List {
                elem,
                depth,
                values,
            } => {
                (*elem as u8).hash(state);
                depth.get().hash(state);
                values.len().hash(state);
                for item in values {
                    Self::hash_value(item, state);
                }
            }
        }
    }
}

impl From<Value> for OrdValue {
    fn from(v: Value) -> Self {
        Self(v)
    }
}

impl PartialEq for OrdValue {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for OrdValue {}

impl PartialOrd for OrdValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdValue {
    fn cmp(&self, other: &Self) -> Ordering {
        Self::cmp_value(&self.0, &other.0)
    }
}

impl Hash for OrdValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Self::hash_value(&self.0, state);
    }
}

/// Ordered tuple of values used as a key in DBSP Z-sets.
pub type RowTuple = Vec<OrdValue>;

/// Whether two rows are equal under [`OrdValue`]: `NULL` equals `NULL`, `-0.0` differs from `0.0`.
#[doc(hidden)]
pub fn same_values(lhs: &[Value], rhs: &[Value]) -> bool {
    lhs.len() == rhs.len()
        && lhs
            .iter()
            .zip(rhs)
            .all(|(l, r)| OrdValue::cmp_value(l, r) == Ordering::Equal)
}

pub fn values_to_tuple(values: &[Value]) -> RowTuple {
    values.iter().map(|v| OrdValue(v.clone())).collect()
}

pub fn encode_values(values: &[Value], out: &mut Vec<u8>) {
    out.extend_from_slice(&(values.len() as u16).to_le_bytes());
    for v in values {
        v.encode(out);
    }
}

pub fn decode_values(input: &mut &[u8]) -> Result<Vec<Value>> {
    let n = read_u16(input)? as usize;
    let mut vals = Vec::with_capacity(n);
    for _ in 0..n {
        vals.push(Value::decode(input)?);
    }
    Ok(vals)
}

/// Materialized row returned by point reads.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub row_id: RowId,
    pub values: Vec<Value>,
}

// --- Compact binary encoding helpers shared across catalog & WAL ---

#[doc(hidden)]
pub fn encode_str(s: &str, out: &mut Vec<u8>) {
    encode_bytes(s.as_bytes(), out);
}

#[doc(hidden)]
pub fn encode_bytes(b: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

#[doc(hidden)]
pub fn decode_str(input: &mut &[u8]) -> Result<String> {
    let b = decode_bytes(input)?;
    String::from_utf8(b).map_err(|e| Error::InvalidSchema(format!("invalid utf8 string: {e}")))
}

#[doc(hidden)]
pub fn decode_bytes(input: &mut &[u8]) -> Result<Vec<u8>> {
    let len = read_u32(input)? as usize;
    if input.len() < len {
        return Err(Error::InvalidSchema("unexpected EOF decoding bytes".into()));
    }
    let out = input[..len].to_vec();
    *input = &input[len..];
    Ok(out)
}

#[doc(hidden)]
pub fn read_u8(input: &mut &[u8]) -> Result<u8> {
    if input.is_empty() {
        return Err(Error::InvalidSchema("unexpected EOF reading u8".into()));
    }
    let v = input[0];
    *input = &input[1..];
    Ok(v)
}

#[doc(hidden)]
pub fn read_u16(input: &mut &[u8]) -> Result<u16> {
    Ok(u16::from_le_bytes(read_exact::<2>(input)?))
}

#[doc(hidden)]
pub fn read_u32(input: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(read_exact::<4>(input)?))
}

#[doc(hidden)]
pub fn read_u64(input: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(read_exact::<8>(input)?))
}

pub(crate) fn read_i64(input: &mut &[u8]) -> Result<i64> {
    Ok(i64::from_le_bytes(read_exact::<8>(input)?))
}

#[doc(hidden)]
pub fn read_exact<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    if input.len() < N {
        return Err(Error::InvalidSchema(format!(
            "unexpected EOF reading {N} bytes"
        )));
    }
    let mut arr = [0u8; N];
    arr.copy_from_slice(&input[..N]);
    *input = &input[N..];
    Ok(arr)
}

#[doc(hidden)]
pub fn read_slice<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if input.len() < len {
        return Err(Error::InvalidSchema(format!(
            "unexpected EOF reading {len} bytes"
        )));
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}
