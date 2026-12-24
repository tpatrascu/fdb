//! `FDBZ` frames: deltas, snapshots and commits as bytes for another process.
//!
//! ```text
//! [0..4]   magic "FDBZ"
//! [4..8]   format version: u32
//! [8]      kind: u8
//! [9..12]  zero
//! [12..16] payload length: u32
//! [16..20] CRC32C of [4..16] and the payload: u32
//! [20..]   payload
//! ```
//!
//! The decoder trusts nothing, also if the checksum is correct. It compares every count with the
//! bytes that are left and reserves the memory for decoded rows before it allocates it.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::Int64Array;

use super::IngestDelta;
use super::subscription::{RELATION_ID_LEN, RelationId, decode_relation_id, encode_relation_id};
use crate::cdc::codec::{
    ENTRY_TAG_DDL, ENTRY_TAG_VIEW_ROWS, ENTRY_TAG_ZSET_DELTA, MIN_CDC_ENTRY_ENCODED_LEN,
    check_weights, decode_cdc_ddl, decode_zset_block, encode_cdc_ddl, untrusted_zset_block_bound,
};
use crate::cdc::{CdcBatch, CdcDdlEvent, CdcEntry, MAX_FRAME_PAYLOAD_LEN};
use crate::checksum::{crc32c, crc32c_update};
use crate::db::Database;
use crate::error::{Error, Result};
use crate::exec::block::{encode_exec_batch, keyed_exec_batch_len};
use crate::exec::spill::run_file::{batch_reservation_overhead, retain_shared_batch_reservation};
use crate::exec::spill::{
    MemoryManager, MemoryReservation, ReservationKind, exec_batch_memory_bytes,
};
use crate::exec::{ExecBatch, stop};
use crate::types::{
    ColumnDef, DatabaseId, TableId, TableSchema, TxnId, Value, ViewId, decode_key_columns,
    decode_str, encode_key_columns, encode_str, read_u8, read_u16, read_u32, read_u64,
};

const MAGIC: [u8; 4] = *b"FDBZ";
const VERSION: u32 = 1;
/// Bytes before the payload of a frame.
pub const FRAME_HEADER_LEN: usize = 20;
const CHECKSUM_AT: usize = 16;

const KIND_PUSH: u8 = 1;
const KIND_SNAPSHOT_BEGIN: u8 = 2;
const KIND_SNAPSHOT_ROWS: u8 = 3;
const KIND_SNAPSHOT_END: u8 = 4;
const KIND_COMMIT_PART: u8 = 5;
const KIND_PROGRESS: u8 = 6;

/// Most bytes that the schemas of a frame may take. A catalog has to fit in one page, so real
/// schemas are smaller. Decoded default values need many times their encoded size.
const MAX_SCHEMA_LEN: usize = 256 * 1024;

/// One self-contained message. See [`FrameDecoder`] for the way back.
#[derive(Debug, Clone)]
pub enum Frame {
    /// A numbered batch for an ingest stream.
    Push(PushBatch),
    /// The start of the initial copy of a CDC slot.
    SnapshotBegin {
        source_id: DatabaseId,
        slot_generation: u64,
        /// The snapshot contains all commits up to this timestamp.
        cut: u64,
        relations: Vec<RelationShape>,
    },
    /// Rows of one relation of the snapshot, all with positive weights.
    SnapshotRows {
        relation: RelationId,
        rows: ExecBatch,
    },
    SnapshotEnd {
        /// The sum of the weights of each relation, also of the empty ones.
        rows: Vec<(RelationId, u64)>,
    },
    CommitPart(CommitPart),
    /// No subscribed relation changed up to this timestamp.
    Progress {
        through_commit_ts: u64,
    },
}

/// The arguments of [`crate::IngestStream::push`], with the epoch of the handle.
#[derive(Debug, Clone)]
pub struct PushBatch {
    pub stream: String,
    pub epoch: u64,
    pub seq: u64,
    pub deltas: Vec<PushDelta>,
}

/// Row changes for a table or view that is identified by its name.
#[derive(Debug, Clone)]
pub struct PushDelta {
    pub relation: String,
    /// Rows of a batch without weights count as `+1`.
    pub rows: ExecBatch,
}

impl PushBatch {
    /// Find the targets by name. Applying the deltas then compares the names and types of all
    /// columns.
    pub fn resolve(&self, db: &Database) -> Result<Vec<IngestDelta>> {
        self.deltas
            .iter()
            .map(|delta| {
                Ok(IngestDelta {
                    target: db.ingest_target(&delta.relation)?,
                    rows: delta.rows.clone(),
                })
            })
            .collect()
    }
}

/// The columns of a relation of the source.
#[derive(Debug, Clone, PartialEq)]
pub struct RelationShape {
    pub relation: RelationId,
    pub name: String,
    /// The schema version of a table, `1` for a view.
    pub version: u32,
    pub columns: Vec<ColumnDef>,
    /// Ordinals of the primary key columns in key order. Empty without a primary key.
    pub primary_key: Vec<usize>,
}

impl RelationShape {
    /// Bytes of a shape without name, columns and key.
    const MIN_ENCODED_LEN: usize = RELATION_ID_LEN + 4 + 4 + 2 + 2;

    pub fn of_table(schema: &TableSchema, primary_key: &[usize]) -> Self {
        Self {
            relation: RelationId::Table(schema.table_id),
            name: schema.name.clone(),
            version: schema.version,
            columns: schema.columns.clone(),
            primary_key: primary_key.to_vec(),
        }
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        encode_relation_id(self.relation, out);
        encode_str(&self.name, out);
        out.extend_from_slice(&self.version.to_le_bytes());
        out.extend_from_slice(&column_count(self.columns.len())?.to_le_bytes());
        for column in &self.columns {
            column.encode(out);
        }
        encode_key_columns(&self.primary_key, out);
        Ok(())
    }

    fn decode(input: &mut &[u8]) -> Result<Self> {
        let relation = decode_relation_id(input)?;
        let name = decode_str(input)?;
        let version = read_u32(input)?;
        let count = read_u16(input)? as usize;
        let mut columns = Vec::with_capacity(bounded(count, 7, input, "columns")?);
        for _ in 0..count {
            columns.push(ColumnDef::decode(input)?);
        }
        let primary_key = decode_key_columns(input, &columns)?;
        Ok(Self {
            relation,
            name,
            version,
            columns,
            primary_key,
        })
    }
}

/// A part of one source commit. The parts of a commit are numbered from 0.
#[derive(Debug, Clone)]
pub struct CommitPart {
    pub commit_ts: u64,
    pub txn_id: TxnId,
    pub part: u32,
    pub last: bool,
    pub entries: Vec<FrameEntry>,
}

/// One change within a [`CommitPart`]. The columns of decoded rows are named `c0`, `c1` and so on.
/// Their real names are in the [`RelationShape`] and in later DDL events.
#[derive(Debug, Clone)]
pub enum FrameEntry {
    Table {
        table_id: TableId,
        schema_version: u32,
        delta: ExecBatch,
    },
    View {
        view_id: ViewId,
        delta: ExecBatch,
    },
    Ddl(CdcDdlEvent),
}

impl FrameEntry {
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        let delta = match self {
            Self::Table {
                table_id,
                schema_version,
                delta,
            } => {
                out.push(ENTRY_TAG_ZSET_DELTA);
                out.extend_from_slice(&table_id.0.to_le_bytes());
                out.extend_from_slice(&schema_version.to_le_bytes());
                delta
            }
            Self::View { view_id, delta } => {
                out.push(ENTRY_TAG_VIEW_ROWS);
                out.extend_from_slice(&view_id.0.to_le_bytes());
                delta
            }
            Self::Ddl(event) => {
                out.push(ENTRY_TAG_DDL);
                let start = out.len();
                encode_cdc_ddl(event, out)?;
                return check_schema_len(out.len() - start);
            }
        };
        check_weights(delta)?;
        encode_exec_batch(delta, out)
    }
}

/// Bytes of an entry with rows before its block, at most.
const ENTRY_PREFIX_LEN: usize = 1 + 4 + 4;
/// Bytes of a [`CommitPart`] before its entries.
const PART_PREFIX_LEN: usize = 8 + 8 + 4 + 1 + 4;

fn corrupt(reason: impl Into<String>) -> Error {
    Error::IngestFrameCorrupt(reason.into())
}

fn check_schema_len(len: usize) -> Result<()> {
    if len > MAX_SCHEMA_LEN {
        return Err(Error::Unsupported(format!(
            "a frame with {len} bytes of schemas exceeds {MAX_SCHEMA_LEN}"
        )));
    }
    Ok(())
}

fn column_count(count: usize) -> Result<u16> {
    u16::try_from(count).map_err(|_| Error::InvalidSchema("too many columns".into()))
}

/// `count`, if that many items of at least `min_len` bytes fit in the rest of `input`.
fn bounded(count: usize, min_len: usize, input: &[u8], what: &str) -> Result<usize> {
    if count > input.len() / min_len {
        return Err(corrupt(format!(
            "{count} {what} do not fit in {} bytes",
            input.len()
        )));
    }
    Ok(count)
}

/// The batch with explicit weights.
pub(super) fn weighted(rows: &ExecBatch) -> Result<Cow<'_, ExecBatch>> {
    if rows.weights.is_some() {
        return Ok(Cow::Borrowed(rows));
    }
    let weights = Int64Array::from_value(1, rows.num_rows());
    ExecBatch::with_weights(rows.batch.clone(), weights).map(Cow::Owned)
}

fn check_snapshot_weights(rows: &ExecBatch) -> Result<()> {
    if rows
        .weights_slice()
        .is_some_and(|w| w.iter().any(|&w| w < 0))
    {
        return Err(Error::InvalidSchema(
            "a snapshot contains a retraction".into(),
        ));
    }
    Ok(())
}

/// Room for the header, which [`finish`] fills in.
fn start_frame() -> Vec<u8> {
    vec![0; FRAME_HEADER_LEN]
}

fn finish(kind: u8, mut frame: Vec<u8>) -> Result<Vec<u8>> {
    let len = frame.len() - FRAME_HEADER_LEN;
    if len > MAX_FRAME_PAYLOAD_LEN {
        return Err(Error::Unsupported(format!(
            "a frame with {len} bytes exceeds {MAX_FRAME_PAYLOAD_LEN}, use several"
        )));
    }
    frame[..4].copy_from_slice(&MAGIC);
    frame[4..8].copy_from_slice(&VERSION.to_le_bytes());
    frame[8] = kind;
    frame[12..16].copy_from_slice(&(len as u32).to_le_bytes());
    let checksum = checksum(&frame);
    frame[CHECKSUM_AT..FRAME_HEADER_LEN].copy_from_slice(&checksum.to_le_bytes());
    Ok(frame)
}

fn checksum(frame: &[u8]) -> u32 {
    crc32c_update(crc32c(&frame[4..CHECKSUM_AT]), &frame[FRAME_HEADER_LEN..])
}

impl Frame {
    /// Encode one frame. Fails with [`Error::Unsupported`] if the payload is longer than
    /// [`MAX_FRAME_PAYLOAD_LEN`]. [`encode_commit`] and [`encode_snapshot_rows`] use as many
    /// frames as necessary.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = start_frame();
        let kind = match self {
            Self::Push(push) => {
                encode_str(&push.stream, &mut out);
                out.extend_from_slice(&push.epoch.to_le_bytes());
                out.extend_from_slice(&push.seq.to_le_bytes());
                out.extend_from_slice(&(push.deltas.len() as u32).to_le_bytes());
                for delta in &push.deltas {
                    encode_str(&delta.relation, &mut out);
                    let schema = delta.rows.batch.schema_ref();
                    let count = column_count(schema.fields().len())?;
                    out.extend_from_slice(&count.to_le_bytes());
                    for field in schema.fields() {
                        encode_str(field.name(), &mut out);
                    }
                    let rows = weighted(&delta.rows)?;
                    check_weights(&rows)?;
                    encode_exec_batch(&rows, &mut out)?;
                }
                KIND_PUSH
            }
            Self::SnapshotBegin {
                source_id,
                slot_generation,
                cut,
                relations,
            } => {
                out.extend_from_slice(&source_id.0);
                out.extend_from_slice(&slot_generation.to_le_bytes());
                out.extend_from_slice(&cut.to_le_bytes());
                out.extend_from_slice(&(relations.len() as u32).to_le_bytes());
                for shape in relations {
                    shape.encode(&mut out)?;
                }
                check_schema_len(out.len() - FRAME_HEADER_LEN)?;
                KIND_SNAPSHOT_BEGIN
            }
            Self::SnapshotRows { relation, rows } => {
                encode_relation_id(*relation, &mut out);
                check_weights(rows)?;
                check_snapshot_weights(rows)?;
                encode_exec_batch(rows, &mut out)?;
                KIND_SNAPSHOT_ROWS
            }
            Self::SnapshotEnd { rows } => {
                out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
                for (relation, count) in rows {
                    encode_relation_id(*relation, &mut out);
                    out.extend_from_slice(&count.to_le_bytes());
                }
                check_schema_len(out.len() - FRAME_HEADER_LEN)?;
                KIND_SNAPSHOT_END
            }
            Self::CommitPart(part) => {
                encode_part_prefix(part.commit_ts, part.txn_id, part.part, &mut out);
                for entry in &part.entries {
                    entry.encode(&mut out)?;
                }
                return finish_part(out, part.last, part.entries.len());
            }
            Self::Progress { through_commit_ts } => {
                out.extend_from_slice(&through_commit_ts.to_le_bytes());
                KIND_PROGRESS
            }
        };
        finish(kind, out)
    }
}

/// The last flag and the number of entries are known only at the end, see [`finish_part`].
fn encode_part_prefix(commit_ts: u64, txn_id: TxnId, part: u32, out: &mut Vec<u8>) {
    out.extend_from_slice(&commit_ts.to_le_bytes());
    out.extend_from_slice(&txn_id.0.to_le_bytes());
    out.extend_from_slice(&part.to_le_bytes());
    out.extend_from_slice(&[0; 1 + 4]);
}

fn finish_part(mut frame: Vec<u8>, last: bool, entries: usize) -> Result<Vec<u8>> {
    let entries = u32::try_from(entries)
        .map_err(|_| Error::Unsupported("too many entries in one frame".into()))?;
    let at = FRAME_HEADER_LEN + PART_PREFIX_LEN - 5;
    frame[at] = u8::from(last);
    frame[at + 1..at + 5].copy_from_slice(&entries.to_le_bytes());
    finish(KIND_COMMIT_PART, frame)
}

/// Pass on `rows` in slices that encode to at most `room` bytes, or that have a single row.
fn split_rows(
    rows: &ExecBatch,
    room: usize,
    emit: &mut dyn FnMut(&ExecBatch) -> Result<()>,
) -> Result<()> {
    let count = rows.num_rows();
    if count == 0 {
        return Ok(());
    }
    if count == 1 || keyed_exec_batch_len(rows, None)? <= room {
        return emit(rows);
    }
    let half = count / 2;
    split_rows(&rows.slice(0, half), room, emit)?;
    split_rows(&rows.slice(half, count - half), room, emit)
}

/// Collects the entries of a commit into frames.
struct PartWriter<'a> {
    commit_ts: u64,
    txn_id: TxnId,
    part: u32,
    frame: Vec<u8>,
    entries: usize,
    max_bytes: usize,
    emit: &'a mut dyn FnMut(Vec<u8>) -> Result<()>,
}

impl PartWriter<'_> {
    fn start(&mut self) {
        self.frame = start_frame();
        self.entries = 0;
        encode_part_prefix(self.commit_ts, self.txn_id, self.part, &mut self.frame);
    }

    fn end(&mut self, last: bool) -> Result<()> {
        let frame = finish_part(std::mem::take(&mut self.frame), last, self.entries)?;
        (self.emit)(frame)
    }

    fn add(&mut self, entry: &FrameEntry) -> Result<()> {
        let mut bytes = Vec::new();
        entry.encode(&mut bytes)?;
        if self.entries > 0 && self.frame.len() + bytes.len() > self.max_bytes {
            self.end(false)?;
            self.part = self
                .part
                .checked_add(1)
                .ok_or_else(|| Error::Unsupported("too many parts in one commit".into()))?;
            self.start();
        }
        self.frame.extend_from_slice(&bytes);
        self.entries += 1;
        Ok(())
    }

    fn add_rows(
        &mut self,
        rows: &ExecBatch,
        entry: impl Fn(ExecBatch) -> FrameEntry,
    ) -> Result<()> {
        let room = self
            .max_bytes
            .saturating_sub(FRAME_HEADER_LEN + PART_PREFIX_LEN + ENTRY_PREFIX_LEN);
        split_rows(rows, room, &mut |rows| self.add(&entry(rows.clone())))
    }
}

/// The largest frame a caller may ask for.
fn clamp_frame_len(max_bytes: usize) -> usize {
    max_bytes.min(FRAME_HEADER_LEN + MAX_FRAME_PAYLOAD_LEN)
}

/// Encode one event of a CDC reader as one or more [`CommitPart`] frames of up to `max_bytes`
/// each, header included. Only a frame with a single row or DDL event can be longer.
///
/// The changes of a view are read piece by piece, so they do not have to fit in memory. If `emit`
/// or reading them fails, the receiver has an incomplete commit and must discard it.
pub fn encode_commit(
    batch: &CdcBatch,
    max_bytes: usize,
    mut emit: impl FnMut(Vec<u8>) -> Result<()>,
) -> Result<()> {
    let mut writer = PartWriter {
        commit_ts: batch.commit_ts,
        txn_id: batch.txn_id,
        part: 0,
        frame: Vec::new(),
        entries: 0,
        max_bytes: clamp_frame_len(max_bytes),
        emit: &mut emit,
    };
    writer.start();
    for entry in &batch.entries {
        match entry {
            CdcEntry::ZSetDelta {
                table_id,
                schema_version,
                delta,
            } => writer.add_rows(delta, |delta| FrameEntry::Table {
                table_id: *table_id,
                schema_version: *schema_version,
                delta,
            })?,
            CdcEntry::Ddl(event) => writer.add(&FrameEntry::Ddl(event.clone()))?,
            CdcEntry::ViewZSetDelta { view_id, delta, .. } => {
                let cancelled = stop::flag();
                let mut scan = delta.scan_all(&cancelled)?;
                while let Some(rows) = scan.next_payload_batch()? {
                    writer.add_rows(weighted(&rows)?.as_ref(), |delta| FrameEntry::View {
                        view_id: *view_id,
                        delta,
                    })?;
                }
            }
        }
    }
    writer.end(true)
}

/// Encode rows of a snapshot as [`Frame::SnapshotRows`] of up to `max_bytes` each, header
/// included. Only a frame with a single row can be longer.
pub fn encode_snapshot_rows(
    relation: RelationId,
    rows: &ExecBatch,
    max_bytes: usize,
    mut emit: impl FnMut(Vec<u8>) -> Result<()>,
) -> Result<()> {
    let room = clamp_frame_len(max_bytes).saturating_sub(FRAME_HEADER_LEN + RELATION_ID_LEN);
    split_rows(weighted(rows)?.as_ref(), room, &mut |rows| {
        let rows = rows.clone();
        emit(Frame::SnapshotRows { relation, rows }.encode()?)
    })
}

/// The length of a frame in bytes, read from its first [`FRAME_HEADER_LEN`] bytes.
///
/// Use it to cut a stream of bytes into frames. The checksum is not checked yet. The length is at
/// most [`FRAME_HEADER_LEN`] + [`MAX_FRAME_PAYLOAD_LEN`], but do not allocate that much for a
/// sender that has not sent it.
pub fn frame_len(header: &[u8]) -> Result<usize> {
    let Some(header) = header.first_chunk::<FRAME_HEADER_LEN>() else {
        return Err(corrupt(format!("only {} bytes", header.len())));
    };
    let mut fields = &header[4..];
    let version = read_u32(&mut fields)?;
    let [kind, reserved @ ..] = read_u32(&mut fields)?.to_le_bytes();
    let len = read_u32(&mut fields)? as usize;
    if header[..4] != MAGIC {
        return Err(corrupt("wrong magic"));
    }
    if version != VERSION {
        return Err(corrupt(format!("unknown format version {version}")));
    }
    if !(KIND_PUSH..=KIND_PROGRESS).contains(&kind) || reserved != [0; 3] {
        return Err(corrupt(format!("unknown kind {kind} {reserved:?}")));
    }
    if len > MAX_FRAME_PAYLOAD_LEN {
        return Err(corrupt(format!("payload length {len}")));
    }
    Ok(FRAME_HEADER_LEN + len)
}

/// Decodes the frames of one connection in order.
///
/// It accepts the parts of a commit only without gaps and without other frames in between. After a
/// reconnect, start with a new decoder.
///
/// The memory of decoded rows is reserved with the given manager until the rows are dropped.
/// [`Error::MemoryLimitExceeded`] says that it is not available now. The same frame can be decoded
/// again later. All other errors are [`Error::IngestFrameCorrupt`].
pub struct FrameDecoder {
    memory: Arc<MemoryManager>,
    /// The commit whose last part is missing, and the number of the next part.
    open_commit: Option<(u64, TxnId, u32)>,
}

impl FrameDecoder {
    pub fn new(memory: &Arc<MemoryManager>) -> Self {
        Self {
            memory: Arc::clone(memory),
            open_commit: None,
        }
    }

    /// Decode `bytes`, which must be exactly one frame.
    pub fn decode(&mut self, bytes: &[u8]) -> Result<Frame> {
        self.decode_checked(bytes).map_err(|err| match err {
            Error::IngestFrameCorrupt(_) | Error::MemoryLimitExceeded { .. } => err,
            other => corrupt(other.to_string()),
        })
    }

    fn decode_checked(&mut self, bytes: &[u8]) -> Result<Frame> {
        let len = frame_len(bytes)?;
        if bytes.len() != len {
            return Err(corrupt(format!(
                "{} bytes instead of the declared {len}",
                bytes.len()
            )));
        }
        let expected = u32::from_le_bytes(bytes[CHECKSUM_AT..FRAME_HEADER_LEN].try_into().unwrap());
        if checksum(bytes) != expected {
            return Err(corrupt("checksum mismatch"));
        }
        let mut input = &bytes[FRAME_HEADER_LEN..];
        let frame = self.decode_payload(bytes[8], &mut input)?;
        if !input.is_empty() {
            return Err(corrupt(format!("{} trailing bytes", input.len())));
        }
        self.open_commit = match (&frame, self.open_commit) {
            (Frame::CommitPart(part), open) => {
                let (commit_ts, txn_id, next) = open.unwrap_or((part.commit_ts, part.txn_id, 0));
                if (part.commit_ts, part.txn_id, part.part) != (commit_ts, txn_id, next) {
                    return Err(corrupt(format!(
                        "part {} of commit {} instead of part {next} of commit {commit_ts}",
                        part.part, part.commit_ts
                    )));
                }
                match (part.last, next.checked_add(1)) {
                    (true, _) => None,
                    (false, Some(next)) => Some((commit_ts, txn_id, next)),
                    (false, None) => return Err(corrupt("too many parts")),
                }
            }
            (_, None) => None,
            (_, Some((commit_ts, _, next))) => {
                return Err(corrupt(format!(
                    "part {next} of commit {commit_ts} is missing"
                )));
            }
        };
        Ok(frame)
    }

    fn decode_payload(&self, kind: u8, input: &mut &[u8]) -> Result<Frame> {
        // Memory for everything but rows. It is small compared with the received bytes or limited
        // by `MAX_SCHEMA_LEN`, and only reserved while it is decoded.
        let mut scratch = self.reservation();
        Ok(match kind {
            KIND_PUSH => {
                let stream = decode_str(input)?;
                let epoch = read_u64(input)?;
                let seq = read_u64(input)?;
                let count = read_u32(input)? as usize;
                let count = bounded(count, 4 + 2 + 24, input, "deltas")?;
                scratch.try_grow(count.saturating_mul(size_of::<PushDelta>()))?;
                let mut deltas = Vec::with_capacity(count);
                for _ in 0..count {
                    let relation = decode_str(input)?;
                    let columns = bounded(read_u16(input)? as usize, 4, input, "columns")?;
                    scratch.try_grow(columns * size_of::<String>())?;
                    let names = (0..columns)
                        .map(|_| decode_str(input))
                        .collect::<Result<Vec<_>>>()?;
                    let rows = self.decode_rows(input, Some(&names))?;
                    if rows.num_columns() != columns {
                        return Err(corrupt(format!(
                            "{columns} column names for {} columns",
                            rows.num_columns()
                        )));
                    }
                    deltas.push(PushDelta { relation, rows });
                }
                Frame::Push(PushBatch {
                    stream,
                    epoch,
                    seq,
                    deltas,
                })
            }
            KIND_SNAPSHOT_BEGIN => with_schemas(input, true, &mut scratch, |input| {
                let source_id = DatabaseId::decode(input)?;
                let slot_generation = read_u64(input)?;
                let cut = read_u64(input)?;
                let count = read_u32(input)? as usize;
                let count = bounded(count, RelationShape::MIN_ENCODED_LEN, input, "relations")?;
                let mut relations = Vec::with_capacity(count);
                for _ in 0..count {
                    relations.push(RelationShape::decode(input)?);
                }
                Ok(Frame::SnapshotBegin {
                    source_id,
                    slot_generation,
                    cut,
                    relations,
                })
            })?,
            KIND_SNAPSHOT_ROWS => {
                let relation = decode_relation_id(input)?;
                let rows = self.decode_rows(input, None)?;
                check_snapshot_weights(&rows)?;
                Frame::SnapshotRows { relation, rows }
            }
            KIND_SNAPSHOT_END => with_schemas(input, true, &mut scratch, |input| {
                let count = read_u32(input)? as usize;
                let count = bounded(count, RELATION_ID_LEN + 8, input, "relations")?;
                let mut rows = Vec::with_capacity(count);
                for _ in 0..count {
                    rows.push((decode_relation_id(input)?, read_u64(input)?));
                }
                Ok(Frame::SnapshotEnd { rows })
            })?,
            KIND_COMMIT_PART => {
                let commit_ts = read_u64(input)?;
                let txn_id = TxnId(read_u64(input)?);
                let part = read_u32(input)?;
                let last = match read_u8(input)? {
                    0 => false,
                    1 => true,
                    flag => return Err(corrupt(format!("last-part flag {flag}"))),
                };
                let count = read_u32(input)? as usize;
                let count = bounded(count, MIN_CDC_ENTRY_ENCODED_LEN, input, "entries")?;
                scratch.try_grow(count.saturating_mul(size_of::<FrameEntry>()))?;
                let mut entries = Vec::with_capacity(count);
                for _ in 0..count {
                    entries.push(self.decode_entry(input)?);
                }
                Frame::CommitPart(CommitPart {
                    commit_ts,
                    txn_id,
                    part,
                    last,
                    entries,
                })
            }
            KIND_PROGRESS => Frame::Progress {
                through_commit_ts: read_u64(input)?,
            },
            _ => unreachable!("frame_len checked the kind"),
        })
    }

    fn decode_entry(&self, input: &mut &[u8]) -> Result<FrameEntry> {
        Ok(match read_u8(input)? {
            ENTRY_TAG_ZSET_DELTA => FrameEntry::Table {
                table_id: TableId(read_u32(input)?),
                schema_version: read_u32(input)?,
                delta: self.decode_rows(input, None)?,
            },
            ENTRY_TAG_VIEW_ROWS => FrameEntry::View {
                view_id: ViewId(read_u32(input)?),
                delta: self.decode_rows(input, None)?,
            },
            ENTRY_TAG_DDL => {
                let mut scratch = self.reservation();
                FrameEntry::Ddl(with_schemas(input, false, &mut scratch, decode_cdc_ddl)?)
            }
            tag => return Err(corrupt(format!("unknown entry tag {tag}"))),
        })
    }

    /// Decode a block of rows that keep their memory reserved.
    fn decode_rows(&self, input: &mut &[u8], names: Option<&[String]>) -> Result<ExecBatch> {
        let (_, bound) = untrusted_zset_block_bound(input)?;
        let mut memory = self.reservation();
        memory.try_grow(bound)?;
        let rows = decode_zset_block(input, names)?;
        memory.resize(
            exec_batch_memory_bytes(&rows)
                .saturating_add(batch_reservation_overhead(rows.num_columns(), true)),
        )?;
        retain_shared_batch_reservation(rows, Arc::new(memory))
    }

    fn reservation(&self) -> MemoryReservation {
        self.memory
            .reserve_with_kind("ingest_frame", ReservationKind::ViewCdc, None)
    }
}

/// Decode something with schemas from the next bytes of `input`, at most [`MAX_SCHEMA_LEN`]. If
/// they are the `whole` rest, it must not be longer than that.
fn with_schemas<T>(
    input: &mut &[u8],
    whole: bool,
    scratch: &mut MemoryReservation,
    decode: impl FnOnce(&mut &[u8]) -> Result<T>,
) -> Result<T> {
    if whole && input.len() > MAX_SCHEMA_LEN {
        return Err(corrupt(format!("{} bytes of schemas", input.len())));
    }
    let len = input.len().min(MAX_SCHEMA_LEN);
    // The worst case is an array default, where one byte becomes one `Value`.
    scratch.try_grow(len * size_of::<Value>())?;
    let mut window = &input[..len];
    let decoded = decode(&mut window)?;
    *input = &input[len - window.len()..];
    Ok(decoded)
}
