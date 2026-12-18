use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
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

/// Durable materialized view identifier in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ViewId(pub u32);

/// Secondary index identifier in the catalog. `IndexId(0)` denotes "no index".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct IndexId(pub u32);

impl IndexId {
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

/// Signed multiplicity weight for DBSP Z-sets (`+1` insert, `-1` delete, `0` absent).
pub type Weight = i64;

/// Supported column data types in Arrow-native PAX column arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum DataType {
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

impl DataType {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(DataType::Bool),
            2 => Ok(DataType::Int32),
            3 => Ok(DataType::Int64),
            4 => Ok(DataType::UInt64),
            5 => Ok(DataType::Float32),
            6 => Ok(DataType::Float64),
            7 => Ok(DataType::Timestamp),
            8 => Ok(DataType::VarChar),
            9 => Ok(DataType::VarBytes),
            _ => Err(Error::InvalidSchema(format!("unknown DataType tag {v}"))),
        }
    }

    /// Byte size of the column array for `slot_capacity` slots (before 16-byte alignment padding).
    /// - `Bool` is 1-bit packed (`ceil(N / 64) * 8` bytes, native Arrow `BooleanArray`).
    /// - `VarChar` / `VarBytes` store 16-byte Arrow `ByteView` slots (`16 * N` bytes).
    #[inline]
    pub const fn array_byte_len(self, slot_capacity: usize) -> usize {
        match self {
            DataType::Bool => slot_capacity.div_ceil(64) * 8,
            DataType::Int32 | DataType::Float32 => slot_capacity * 4,
            DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => {
                slot_capacity * 8
            }
            DataType::VarChar | DataType::VarBytes => slot_capacity * 16,
        }
    }

    #[inline]
    pub const fn is_varlen(self) -> bool {
        matches!(self, DataType::VarChar | DataType::VarBytes)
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
        }
    }

    pub(crate) fn from_arrow_type(data_type: &ArrowDataType) -> Option<Self> {
        Some(match data_type {
            ArrowDataType::Boolean => Self::Bool,
            ArrowDataType::Int32 => Self::Int32,
            ArrowDataType::Int64 => Self::Int64,
            ArrowDataType::UInt64 => Self::UInt64,
            ArrowDataType::Float32 => Self::Float32,
            ArrowDataType::Float64 => Self::Float64,
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => Self::Timestamp,
            ArrowDataType::Utf8View => Self::VarChar,
            ArrowDataType::BinaryView => Self::VarBytes,
            _ => return None,
        })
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

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        encode_str(&self.name, out);
        out.push(self.data_type as u8);
        out.push(u8::from(self.nullable));
        match &self.default {
            None => out.push(0),
            Some(v) => {
                out.push(1);
                v.encode(out);
            }
        }
    }

    pub(crate) fn decode(input: &mut &[u8]) -> Result<Self> {
        let name = decode_str(input)?;
        let data_type = DataType::from_u8(read_u8(input)?)?;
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
        }
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let tag = read_u8(input)?;
        match tag {
            0 => Ok(Value::Null),
            1 => Ok(Value::Bool(read_u8(input)? != 0)),
            2 => Ok(Value::Int32(i32::from_le_bytes(read_exact::<4>(input)?))),
            3 => Ok(Value::Int64(i64::from_le_bytes(read_exact::<8>(input)?))),
            4 => Ok(Value::UInt64(u64::from_le_bytes(read_exact::<8>(input)?))),
            5 => Ok(Value::Float32(f32::from_le_bytes(read_exact::<4>(input)?))),
            6 => Ok(Value::Float64(f64::from_le_bytes(read_exact::<8>(input)?))),
            7 => Ok(Value::Timestamp(i64::from_le_bytes(read_exact::<8>(
                input,
            )?))),
            8 => {
                let b = decode_bytes(input)?;
                let s = String::from_utf8(b)
                    .map_err(|e| Error::InvalidSchema(format!("invalid utf8 in VarChar: {e}")))?;
                Ok(Value::VarChar(s))
            }
            9 => Ok(Value::VarBytes(decode_bytes(input)?)),
            _ => Err(Error::InvalidSchema(format!("unknown Value tag {tag}"))),
        }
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
    fn tag(&self) -> u8 {
        match &self.0 {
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
        match (&self.0, &other.0) {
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
            _ => self.tag().cmp(&other.tag()),
        }
    }
}

impl Hash for OrdValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.tag().hash(state);
        match &self.0 {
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
        }
    }
}

/// Ordered tuple of values used as a key in DBSP Z-sets.
pub type RowTuple = Vec<OrdValue>;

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

pub(crate) fn encode_str(s: &str, out: &mut Vec<u8>) {
    encode_bytes(s.as_bytes(), out);
}

pub(crate) fn encode_bytes(b: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

pub(crate) fn decode_str(input: &mut &[u8]) -> Result<String> {
    let b = decode_bytes(input)?;
    String::from_utf8(b).map_err(|e| Error::InvalidSchema(format!("invalid utf8 string: {e}")))
}

pub(crate) fn decode_bytes(input: &mut &[u8]) -> Result<Vec<u8>> {
    let len = read_u32(input)? as usize;
    if input.len() < len {
        return Err(Error::InvalidSchema("unexpected EOF decoding bytes".into()));
    }
    let out = input[..len].to_vec();
    *input = &input[len..];
    Ok(out)
}

pub(crate) fn read_u8(input: &mut &[u8]) -> Result<u8> {
    if input.is_empty() {
        return Err(Error::InvalidSchema("unexpected EOF reading u8".into()));
    }
    let v = input[0];
    *input = &input[1..];
    Ok(v)
}

pub(crate) fn read_u16(input: &mut &[u8]) -> Result<u16> {
    Ok(u16::from_le_bytes(read_exact::<2>(input)?))
}

pub(crate) fn read_u32(input: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(read_exact::<4>(input)?))
}

pub(crate) fn read_u64(input: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(read_exact::<8>(input)?))
}

pub(crate) fn read_i64(input: &mut &[u8]) -> Result<i64> {
    Ok(i64::from_le_bytes(read_exact::<8>(input)?))
}

pub(crate) fn read_exact<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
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

pub(crate) fn read_slice<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if input.len() < len {
        return Err(Error::InvalidSchema(format!(
            "unexpected EOF reading {len} bytes"
        )));
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}
