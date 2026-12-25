//! `FDBZ` frames: every kind survives a round trip, and no input makes the decoder panic or
//! allocate much more than it received. Commits and snapshots of a database arrive complete.

mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::Int64Array;
use fdb::cdc::codec::{BLOCK_HEADER_LEN, BLOCK_MAGIC, FLAG_HAS_WEIGHTS};
use fdb::checksum::{crc32c, crc32c_update};
use fdb::dbsp::AbelianGroup;
use fdb::exec::batch::rows_to_record_batch;
use fdb::ingest::{
    CommitPart, FRAME_HEADER_LEN, FrameEntry, PushBatch, PushDelta, RelationId, RelationShape,
    encode_commit, encode_snapshot_rows, frame_len,
};
use fdb::{
    ArrowZSetBatch, CdcBatch, CdcCaptureMode, CdcDdlEvent, CdcReadEvent, CdcSubscription,
    ColumnDef, DataType, DatabaseId, Error, ExecBatch, Frame, FrameDecoder, MemoryManager,
    PushOutcome, RowTuple, ScalarType, TableId, TableSchema, TxnId, Value, ViewId, ViewRefreshMode,
    ZSet,
};
use support::*;

/// Remembers the largest allocation of each thread.
struct Peak;

thread_local! {
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}

fn note(size: usize) {
    let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(size)));
}

// SAFETY: every call goes to `System` unchanged. `note` neither allocates nor unwinds.
unsafe impl GlobalAlloc for Peak {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        note(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static PEAK: Peak = Peak;

fn memory() -> Arc<MemoryManager> {
    Arc::new(MemoryManager::new(64 << 20, 1.0))
}

/// Decode one frame with a new decoder and check the size of the allocations.
fn decode(bytes: &[u8]) -> fdb::Result<Frame> {
    thread_local! {
        static MEMORY: Arc<MemoryManager> = memory();
    }
    let memory = MEMORY.with(Arc::clone);
    assert_eq!(memory.used_bytes(), 0);
    let mut decoder = FrameDecoder::new(&memory);
    LARGEST.set(0);
    let frame = decoder.decode(bytes);
    let limit = 64 * bytes.len() + 4096;
    let largest = LARGEST.get();
    assert!(largest <= limit, "{largest} bytes for {}", bytes.len());
    frame
}

fn corrupt(bytes: &[u8], reason: &str) {
    match decode(bytes) {
        Err(Error::IngestFrameCorrupt(got)) => assert!(got.contains(reason), "{got}: {reason}"),
        other => panic!("{reason}: {other:?}"),
    }
}

fn batch(columns: &[ColumnDef], rows: &[Vec<Value>], weights: &[i64]) -> ExecBatch {
    let schema = shape_schema(columns).to_arrow_schema(None, false);
    let rows = rows_to_record_batch(&schema, rows).unwrap();
    ExecBatch::with_weights(rows, Int64Array::from(weights.to_vec())).unwrap()
}

fn shape_schema(columns: &[ColumnDef]) -> TableSchema {
    TableSchema {
        table_id: TableId(7),
        name: "täble".into(),
        version: 3,
        columns: columns.to_vec(),
    }
}

/// One column of every type, the last one with a default.
fn columns() -> Vec<ColumnDef> {
    let list = |elem| DataType::List {
        elem,
        depth: 1.try_into().unwrap(),
    };
    let types = [
        DataType::Int64,
        DataType::Bool,
        DataType::Int32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::Timestamp,
        DataType::VarChar,
        DataType::VarBytes,
        list(ScalarType::Int64),
        list(ScalarType::VarChar),
    ];
    let mut columns: Vec<_> = types
        .into_iter()
        .enumerate()
        .map(|(i, data_type)| ColumnDef::new(format!("col {i}"), data_type, i > 0))
        .collect();
    columns[10].default = Some(Value::List {
        elem: ScalarType::VarChar,
        depth: 1.try_into().unwrap(),
        values: vec![text("a"), Value::Null],
    });
    columns
}

fn all_types() -> ExecBatch {
    let list = |elem, values| Value::List {
        elem,
        depth: 1.try_into().unwrap(),
        values,
    };
    let full = vec![
        int(1),
        Value::Bool(true),
        Value::Int32(-2),
        Value::UInt64(u64::MAX),
        Value::Float32(1.5),
        Value::Float64(-0.0),
        Value::Timestamp(17),
        text("longer than twelve bytes"),
        Value::VarBytes(vec![0, 255]),
        list(ScalarType::Int64, vec![int(4), Value::Null]),
        list(ScalarType::VarChar, vec![text("x"), text("")]),
    ];
    let mut nulls = vec![Value::Null; full.len()];
    nulls[0] = int(2);
    batch(&columns(), &[full, nulls], &[1, 5])
}

fn small(weights: &[i64]) -> ExecBatch {
    let columns = [ColumnDef::new("n", DataType::Int64, false)];
    let rows: Vec<_> = (0..weights.len()).map(|n| ints(&[n as i64])).collect();
    batch(&columns, &rows, weights)
}

fn part(part: u32, last: bool, entries: Vec<FrameEntry>) -> Frame {
    Frame::CommitPart(CommitPart {
        commit_ts: 90,
        txn_id: TxnId(80),
        part,
        last,
        entries,
    })
}

/// Every kind and every entry of a commit. All can be decoded on their own.
fn samples() -> Vec<Frame> {
    let table = RelationId::Table(TableId(7));
    let view = RelationId::View(ViewId(7));
    let schema = shape_schema(&columns());
    let ddl = [
        CdcDdlEvent::CreateTable {
            table_id: TableId(7),
            schema: schema.clone(),
            primary_key: vec![0],
        },
        CdcDdlEvent::AddColumn {
            table_id: TableId(7),
            schema_version: 4,
            column: columns().pop().unwrap(),
        },
        CdcDdlEvent::RenameTable {
            table_id: TableId(7),
            schema_version: 5,
            old_name: "täble".into(),
            new_name: "t".into(),
        },
        CdcDdlEvent::DropTable {
            table_id: TableId(7),
        },
    ];
    let mut entries = vec![
        FrameEntry::Table {
            table_id: TableId(7),
            schema_version: 3,
            delta: all_types(),
        },
        FrameEntry::View {
            view_id: ViewId(9),
            delta: small(&[-3, 2]),
        },
    ];
    entries.extend(ddl.into_iter().map(FrameEntry::Ddl));
    vec![
        Frame::Push(PushBatch {
            stream: "app".into(),
            epoch: 3,
            seq: u64::MAX,
            deltas: vec![
                PushDelta {
                    relation: "täble".into(),
                    rows: all_types(),
                },
                PushDelta {
                    relation: "u".into(),
                    rows: small(&[-1]),
                },
            ],
        }),
        Frame::SnapshotBegin {
            source_id: DatabaseId([5; 16]),
            slot_generation: 4,
            cut: 77,
            relations: vec![
                RelationShape::of_table(&schema, &[0]),
                RelationShape {
                    relation: view,
                    name: "v".into(),
                    version: 1,
                    columns: columns(),
                    primary_key: vec![],
                },
            ],
        },
        Frame::SnapshotRows {
            relation: table,
            rows: all_types(),
        },
        Frame::SnapshotEnd {
            rows: vec![(table, 6), (view, 0)],
        },
        part(0, true, entries),
        part(0, false, vec![]),
        Frame::Progress {
            through_commit_ts: 91,
        },
    ]
}

#[test]
fn every_kind_survives_a_round_trip() {
    for frame in samples() {
        let bytes = frame.encode().unwrap();
        assert_eq!(frame_len(&bytes[..FRAME_HEADER_LEN]).unwrap(), bytes.len());
        let decoded = decode(&bytes).unwrap();
        // The encoding has one form per value, so equal bytes mean equal frames.
        assert_eq!(decoded.encode().unwrap(), bytes, "{frame:?}");
        match (&frame, &decoded) {
            (Frame::Push(sent), Frame::Push(got)) => {
                for (sent, got) in sent.deltas.iter().zip(&got.deltas) {
                    assert_eq!(content(&got.rows), content(&sent.rows));
                    let names = |rows: &ExecBatch| -> Vec<String> {
                        let schema = rows.batch.schema();
                        schema.fields().iter().map(|f| f.name().clone()).collect()
                    };
                    assert_eq!(names(&got.rows), names(&sent.rows));
                }
            }
            (
                Frame::SnapshotBegin { relations: a, .. },
                Frame::SnapshotBegin { relations: b, .. },
            ) => assert_eq!(a, b),
            (Frame::SnapshotRows { rows: a, .. }, Frame::SnapshotRows { rows: b, .. }) => {
                assert_eq!(content(a), content(b));
            }
            _ => {}
        }
    }
    let Frame::SnapshotRows { rows, .. } = &samples()[2] else {
        unreachable!()
    };
    let unweighted = ExecBatch::new(rows.batch.clone());
    let push = Frame::Push(PushBatch {
        stream: "s".into(),
        epoch: 1,
        seq: 1,
        deltas: vec![PushDelta {
            relation: "t".into(),
            rows: unweighted,
        }],
    });
    let Frame::Push(push) = decode(&push.encode().unwrap()).unwrap() else {
        unreachable!()
    };
    assert_eq!(push.deltas[0].rows.weights_slice(), Some(&[1, 1][..]));
}

fn content(rows: &ExecBatch) -> ZSet<RowTuple> {
    ArrowZSetBatch::new(rows.batch.clone(), rows.weights.clone().unwrap())
        .unwrap()
        .to_zset()
        .unwrap()
}

/// Make all checksums correct again, first those of the blocks at `blocks`.
fn fix_checksums(bytes: &mut [u8], blocks: &[usize]) {
    for &at in blocks {
        let block = &mut bytes[at..];
        let len = u32::from_le_bytes(block[16..20].try_into().unwrap()) as usize;
        if let Some(payload) = block[BLOCK_HEADER_LEN..].get(..len) {
            let crc = crc32c_update(crc32c(&block[4..20]), payload);
            block[20..24].copy_from_slice(&crc.to_le_bytes());
        }
    }
    let crc = crc32c_update(crc32c(&bytes[4..16]), &bytes[FRAME_HEADER_LEN..]);
    bytes[16..20].copy_from_slice(&crc.to_le_bytes());
}

fn blocks(bytes: &[u8]) -> Vec<usize> {
    let starts = 0..bytes.len() - BLOCK_MAGIC.len();
    starts
        .filter(|&at| bytes[at..].starts_with(&BLOCK_MAGIC))
        .collect()
}

#[test]
fn damaged_frames_fail_without_a_panic_or_a_large_allocation() {
    for frame in samples() {
        let bytes = frame.encode().unwrap();
        let blocks = blocks(&bytes);
        for len in 0..bytes.len() {
            corrupt(&bytes[..len], "");
            if len >= FRAME_HEADER_LEN {
                // A sender that knows the format.
                let mut cut = bytes[..len].to_vec();
                cut[12..16].copy_from_slice(&((len - FRAME_HEADER_LEN) as u32).to_le_bytes());
                fix_checksums(&mut cut, &[]);
                corrupt(&cut, "");
            }
        }
        let mut longer = bytes.clone();
        longer.push(0);
        corrupt(&longer, "instead of the declared");
        let len = (longer.len() - FRAME_HEADER_LEN) as u32;
        longer[12..16].copy_from_slice(&len.to_le_bytes());
        fix_checksums(&mut longer, &[]);
        corrupt(&longer, "trailing");
        for bit in 0..bytes.len() * 8 {
            let mut flipped = bytes.clone();
            flipped[bit / 8] ^= 1 << (bit % 8);
            corrupt(&flipped, "");
            // With correct checksums the result can be another valid frame.
            for blocks in [&[][..], &blocks] {
                fix_checksums(&mut flipped, blocks);
                match decode(&flipped) {
                    Ok(_) | Err(Error::IngestFrameCorrupt(_)) => {}
                    Err(err) => panic!("bit {bit}: {err}"),
                }
            }
        }
    }
}

/// Every aligned or unaligned 32-bit field with values that a careless decoder would trust.
#[test]
fn extreme_counts_fail_without_a_panic_or_a_large_allocation() {
    for frame in samples() {
        let bytes = frame.encode().unwrap();
        let blocks = blocks(&bytes);
        for at in 0..bytes.len() - 3 {
            for value in [0, 0xff, 0xffff, 0x00ff_ffff, i32::MAX as u32, u32::MAX] {
                let mut changed = bytes.clone();
                changed[at..at + 4].copy_from_slice(&value.to_le_bytes());
                fix_checksums(&mut changed, &blocks);
                match decode(&changed) {
                    Ok(_) | Err(Error::IngestFrameCorrupt(_)) => {}
                    Err(err) => panic!("{value:#x} at {at}: {err}"),
                }
            }
        }
    }
}

/// A frame around a payload that the encoder would refuse.
fn raw(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = b"FDBZ\x01\0\0\0".to_vec();
    bytes.extend_from_slice(&[kind, 0, 0, 0]);
    bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(payload);
    let blocks = blocks(&bytes);
    fix_checksums(&mut bytes, &blocks);
    bytes
}

#[test]
fn the_decoder_names_what_is_wrong() {
    let progress = raw(6, &[0; 8]);
    decode(&progress).unwrap();
    let with = |at: usize, value: u8| {
        let mut bytes = progress.clone();
        bytes[at] = value;
        fix_checksums(&mut bytes, &[]);
        bytes
    };
    corrupt(&with(0, b'X'), "magic");
    corrupt(&with(4, 2), "version 2");
    corrupt(&with(8, 0), "kind 0");
    corrupt(&with(8, 7), "kind 7");
    for reserved in 9..12 {
        corrupt(&with(reserved, 1), "kind");
    }
    corrupt(&with(15, 0x11), "payload length");
    corrupt(&progress[..10], "only 10 bytes");

    // The weights are the last bytes of a block, and this block ends the frame.
    let rows = Frame::SnapshotRows {
        relation: RelationId::Table(TableId(1)),
        rows: small(&[1, 1]),
    };
    let rows = rows.encode().unwrap();
    for (weight, reason) in [(0i64, "zero-weight"), (-1, "retraction")] {
        let mut bytes = rows.clone();
        let at = bytes.len() - 8;
        bytes[at..].copy_from_slice(&weight.to_le_bytes());
        let blocks = blocks(&bytes);
        fix_checksums(&mut bytes, &blocks);
        corrupt(&bytes, reason);
    }
    let mut no_weights = rows.clone();
    let at = blocks(&rows)[0];
    no_weights[at + 12..at + 16].copy_from_slice(&(!FLAG_HAS_WEIGHTS).to_le_bytes());
    fix_checksums(&mut no_weights, &[at]);
    corrupt(&no_weights, "flags");

    for rows in [small(&[1, 0]), small(&[-1])] {
        let relation = RelationId::Table(TableId(1));
        assert!(Frame::SnapshotRows { relation, rows }.encode().is_err());
    }
    // Schemas beyond the limit are refused on both sides.
    let ddl = CdcDdlEvent::RenameTable {
        table_id: TableId(1),
        schema_version: 2,
        old_name: "x".repeat(256 * 1024),
        new_name: "y".into(),
    };
    let err = part(0, true, vec![FrameEntry::Ddl(ddl)]).encode();
    assert!(matches!(err, Err(Error::Unsupported(_))), "{err:?}");
    corrupt(&raw(2, &[1; 300 * 1024]), "bytes of schemas");
}

#[test]
fn parts_of_a_commit_must_arrive_in_order() {
    let bytes = |frame: Frame| frame.encode().unwrap();
    let other = Frame::CommitPart(CommitPart {
        commit_ts: 91,
        txn_id: TxnId(80),
        part: 1,
        last: true,
        entries: vec![],
    });
    let progress = Frame::Progress {
        through_commit_ts: 1,
    };
    let mut decoder = FrameDecoder::new(&memory());
    assert!(decoder.decode(&bytes(part(1, true, vec![]))).is_err());
    decoder.decode(&bytes(part(0, false, vec![]))).unwrap();
    for wrong in [
        part(0, false, vec![]),
        part(2, true, vec![]),
        other,
        progress.clone(),
    ] {
        let err = decoder.decode(&bytes(wrong)).unwrap_err();
        assert!(matches!(err, Error::IngestFrameCorrupt(_)), "{err}");
    }
    decoder.decode(&bytes(part(1, false, vec![]))).unwrap();
    decoder.decode(&bytes(part(2, true, vec![]))).unwrap();
    decoder.decode(&bytes(progress)).unwrap();
    decoder.decode(&bytes(part(0, true, vec![]))).unwrap();
}

#[test]
fn decoded_rows_hold_their_memory_until_they_are_dropped() {
    let rows = small(&vec![1; 10_000]);
    let relation = RelationId::Table(TableId(1));
    let bytes = Frame::SnapshotRows { relation, rows }.encode().unwrap();
    let memory = Arc::new(MemoryManager::new(bytes.len() * 3 / 2, 1.0));
    let mut decoder = FrameDecoder::new(&memory);
    let Frame::SnapshotRows { rows, .. } = decoder.decode(&bytes).unwrap() else {
        unreachable!()
    };
    let column = Arc::clone(rows.batch.column(0));
    drop(rows);
    assert!(memory.used_bytes() >= 80_000, "{}", memory.used_bytes());
    let err = decoder.decode(&bytes).unwrap_err();
    assert!(matches!(err, Error::MemoryLimitExceeded { .. }), "{err}");
    drop(column);
    assert_eq!(memory.used_bytes(), 0);
    drop(decoder.decode(&bytes).unwrap());
    assert_eq!(memory.used_bytes(), 0);
}

/// Cut a stream of frames as a connection would and decode it.
fn receive(stream: &[u8]) -> Vec<Frame> {
    let mut decoder = FrameDecoder::new(&memory());
    let mut frames = Vec::new();
    let mut rest = stream;
    while !rest.is_empty() {
        let (frame, tail) = rest.split_at(frame_len(rest).unwrap());
        frames.push(decoder.decode(frame).unwrap());
        rest = tail;
    }
    frames
}

/// The commit in frames of at most `max` bytes, and the number of frames.
fn sent(commit: &CdcBatch, max: usize) -> (Vec<FrameEntry>, usize) {
    let mut stream = Vec::new();
    encode_commit(commit, max, |frame| {
        assert!(frame.len() <= max, "{} > {max}", frame.len());
        stream.extend(frame);
        Ok(())
    })
    .unwrap();
    let frames = receive(&stream);
    let count = frames.len();
    let mut entries = Vec::new();
    for (i, frame) in frames.into_iter().enumerate() {
        let Frame::CommitPart(part) = frame else {
            panic!("{frame:?}")
        };
        assert_eq!((part.part as usize, part.last), (i, i + 1 == count));
        assert_eq!(
            (part.commit_ts, part.txn_id),
            (commit.commit_ts, commit.txn_id)
        );
        entries.extend(part.entries);
    }
    (entries, count)
}

#[test]
fn a_snapshot_and_large_commits_of_a_database_arrive_complete() {
    let db = TestDb::new("frame_source");
    db.update_cdc_config(|cdc| cdc.capture = CdcCaptureMode::AllTables)
        .unwrap();
    db.sql(
        "CREATE TABLE t (b VARCHAR NOT NULL, a INT NOT NULL, PRIMARY KEY (a, b));
         CREATE TABLE plain (n BIGINT);
         INSERT INTO t SELECT 'old', g FROM generate_series(1, 500) AS s(g);",
    );
    db.create_materialized_view("v", "SELECT a FROM t", ViewRefreshMode::Sync)
        .unwrap();
    let (slot, snapshot) = db
        .create_cdc_slot_with_snapshot("s", CdcSubscription::AllTables)
        .unwrap();
    assert_eq!(snapshot.primary_keys(), [vec![1, 0], vec![]]);
    let relations: Vec<_> = snapshot
        .schemas()
        .iter()
        .zip(snapshot.primary_keys())
        .map(|(schema, key)| RelationShape::of_table(schema, key))
        .collect();
    let begin = Frame::SnapshotBegin {
        source_id: db.database_id(),
        slot_generation: slot.generation,
        cut: snapshot.read_ts(),
        relations: relations.clone(),
    };
    let mut stream = begin.encode().unwrap();
    let scanned = snapshot.scan(|table, rows| {
        encode_snapshot_rows(RelationId::Table(table), &rows, 1000, |frame| {
            assert!(frame.len() <= 1000);
            stream.extend(frame);
            Ok(())
        })
    });
    drop(scanned.unwrap());
    let frames = receive(&stream);
    assert!(matches!(&frames[0], Frame::SnapshotBegin { relations: got, .. } if *got == relations));
    let mut copy = ZSet::new();
    for frame in &frames[1..] {
        let Frame::SnapshotRows { relation, rows } = frame else {
            panic!("{frame:?}")
        };
        assert_eq!(*relation, relations[0].relation);
        copy.add_assign(&content(rows));
    }
    assert_eq!(copy, db.rows("t"));
    assert!(frames.len() > 10);

    // The consumer lost its handle, so it completes the slot by name.
    db.complete_cdc_bootstrap("s", slot.generation).unwrap();
    let (_, view) = db.create_view_cdc_slot_with_snapshot("vs", "v").unwrap();
    let view = view.scan(|_| Ok(())).unwrap();
    view.complete().unwrap();
    let mut tables = db.open_cdc_slot("s").unwrap();
    let mut views = db.open_cdc_slot("vs").unwrap();
    db.sql(
        "UPDATE t SET b = 'new';
         CREATE TABLE u (x INT, id INT PRIMARY KEY);
         DELETE FROM t WHERE a > 100;",
    );
    let mut commits = Vec::new();
    while let Some(event) = tables.next_event().unwrap() {
        if let CdcReadEvent::Batch(commit) = event {
            commits.push(commit);
        }
    }
    let [update, create, _] = &commits[..] else {
        panic!("{commits:?}")
    };
    let sum = |entries: &[FrameEntry]| {
        let mut sum = ZSet::new();
        for entry in entries {
            match entry {
                FrameEntry::Table { delta, .. } | FrameEntry::View { delta, .. } => {
                    sum.add_assign(&content(delta));
                }
                FrameEntry::Ddl(_) => panic!("{entry:?}"),
            }
        }
        sum
    };
    let (whole, one) = sent(update, usize::MAX);
    let (split, many) = sent(update, 600);
    assert_eq!((one, whole.len()), (1, 1));
    assert!(many > 20, "{many}");
    assert_eq!(sum(&split), sum(&whole));
    assert_eq!(sum(&whole).len(), 1000);
    let (ddl, _) = sent(create, 600);
    let [FrameEntry::Ddl(CdcDdlEvent::CreateTable { primary_key, .. })] = &ddl[..] else {
        panic!("{ddl:?}")
    };
    assert_eq!(primary_key, &[1]);

    let mut deleted = ZSet::new();
    let mut parts = 0;
    while deleted.len() < 400 {
        // Another thread writes the output of the view, possibly after the commit.
        let event = views.next_event_blocking(Some(Duration::from_secs(30)));
        let event = event.unwrap().expect("the output of the view is missing");
        if let CdcReadEvent::Batch(commit) = event {
            let (entries, count) = sent(&commit, 500);
            assert!(entries.iter().all(|e| matches!(e, FrameEntry::View { .. })));
            deleted.add_assign(&sum(&entries));
            parts += count;
        }
    }
    assert_eq!(deleted.len(), 400);
    assert!(deleted.iter().all(|(_, weight)| weight == -1));
    assert!(parts > 5, "{parts}");

    // An error of the connection reaches the caller.
    let failed = encode_commit(update, 600, |_| Err(Error::InvalidSchema("closed".into())));
    assert!(matches!(failed, Err(Error::InvalidSchema(_))));
}

#[test]
fn a_decoded_push_finds_its_targets_by_name() {
    let db = TestDb::new("frame_push");
    db.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, s VARCHAR)");
    let mut stream = db.open_ingest_stream("app").unwrap();
    let delta = db.delta("t", &[(vec![int(1), text("one")], 1)]);
    let receive = |relation: &str, rows: &ExecBatch| {
        let push = Frame::Push(PushBatch {
            stream: "app".into(),
            epoch: 1,
            seq: 1,
            deltas: vec![PushDelta {
                relation: relation.into(),
                rows: rows.clone(),
            }],
        });
        let Frame::Push(push) = decode(&push.encode().unwrap()).unwrap() else {
            unreachable!()
        };
        push
    };
    assert!(receive("missing", &delta.rows).resolve(&db).is_err());
    // The rows of another table shape are not mistaken for rows of `t`.
    db.sql("CREATE TABLE other (id BIGINT, name VARCHAR); CREATE TABLE types (id BIGINT, s INT);");
    let other = db.delta("other", &[(vec![int(1), text("one")], 1)]);
    let types = db.delta("types", &[(vec![int(1), Value::Null], 1)]);
    for wrong in [&other.rows, &types.rows] {
        let push = receive("t", wrong).resolve(&db).unwrap();
        let err = stream.push(1, &push).unwrap_err();
        assert!(matches!(err, Error::IngestRejected { .. }), "{err}");
    }
    let push = receive("t", &delta.rows);
    let outcome = stream.push(push.seq, &push.resolve(&db).unwrap()).unwrap();
    assert!(matches!(outcome, PushOutcome::Applied { .. }));
    assert_eq!(db.rows("t"), zset(&[(vec![int(1), text("one")], 1)]));
}
