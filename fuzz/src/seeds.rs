//! The first inputs of the targets, taken from a small database with every kind of object.

use std::path::Path;
use std::sync::Arc;

use fdb::ingest::{CommitPart, FrameEntry, PushBatch, PushDelta, RelationId, RelationShape};
use fdb::wal::manager::WalManager;
use fdb::{CdcDdlEvent, Database, DatabaseId, ExecBatch, Frame, SqlSession, TxnId, ViewId};

use crate::scratch;
use crate::targets::{PAGE, config, files_below, write_database};

/// Write the first inputs of a target into the directory `FDB_FUZZ_SEEDS`, if that is set.
pub fn seed(target: &str) {
    let Some(corpus) = std::env::var_os("FDB_FUZZ_SEEDS") else {
        return;
    };
    let dir = scratch().join("seeds");
    write_database(&dir);
    let seeds = match target {
        "frame" => frames(&dir),
        "sql" => statements(),
        "wal" => records(&dir),
        "catalog" => pages(&dir).into_iter().take(2).collect(),
        "leaf" => pages(&dir)
            .into_iter()
            .skip(2)
            .flat_map(|page| [0, 1].map(|table| [&[table], page.as_slice()].concat()))
            .collect(),
        "cdc" => files(&dir.join("cdc")),
        "view" => files(&dir.join("views")),
        "open" => damages(),
        _ => unreachable!("unknown target {target}"),
    };
    assert!(!seeds.is_empty());
    for (number, seed) in seeds.iter().enumerate() {
        std::fs::write(Path::new(&corpus).join(format!("seed-{number}")), seed).unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
}

fn files(dir: &Path) -> Vec<Vec<u8>> {
    let files = files_below(dir).into_iter();
    files.map(|file| std::fs::read(file).unwrap()).collect()
}

fn pages(dir: &Path) -> Vec<Vec<u8>> {
    let data = std::fs::read(dir.join("data.pax")).unwrap();
    data.chunks(PAGE).map(<[u8]>::to_vec).collect()
}

/// A few of each type, because many are alike.
fn records(dir: &Path) -> Vec<Vec<u8>> {
    let (frames, _) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    let mut seen = [0; 256];
    let mut records = Vec::new();
    for frame in frames {
        let kind = frame.record.record_type() as u8;
        seen[usize::from(kind)] += 1;
        if seen[usize::from(kind)] <= 3 {
            let mut record = vec![kind];
            frame.record.encode_payload(&mut record);
            records.push(record);
        }
    }
    records
}

fn statements() -> Vec<Vec<u8>> {
    let mut all: Vec<_> = crate::targets::OBJECTS.split(';').collect();
    all.extend([
        "SELECT * FROM items i JOIN lists l ON i.id = l.space WHERE i.name LIKE 'a%' ORDER BY 1 LIMIT 3",
        "SELECT n, COUNT(*), SUM(id) FROM items GROUP BY n HAVING COUNT(*) > 1",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 9) SELECT * FROM r",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY n ORDER BY id) FROM items",
        "SELECT * FROM items WHERE id IN (SELECT space FROM lists) AND NOT EXISTS (SELECT 1 FROM lists)",
        "SELECT secret_a FROM hidden_a WHERE id = 1",
        "SELECT * FROM hidden_a_v",
        "INSERT INTO lists VALUES (1, 'a', 'b') ON CONFLICT DO NOTHING RETURNING space",
        "UPDATE lists SET title = 'x' WHERE space = 1",
        "DELETE FROM hidden_a",
        "CREATE VIEW mine AS SELECT id FROM items",
        "DESCRIBE items",
        "SHOW INDEXES ON hidden_a",
        "SELECT CAST('1' AS BIGINT), CASE WHEN TRUE THEN 1 ELSE 2 END, [1, 2], x'00ff' UNION SELECT 1, 2, NULL, NULL",
    ]);
    all.into_iter().map(|sql| sql.trim().into()).collect()
}

/// Nothing, then small changes at the start and in the middle of some pages and records.
fn damages() -> Vec<Vec<u8>> {
    let mut all = vec![vec![0, 0, 0, 0, 0]];
    for kind in [0, 1] {
        for number in (0..40).step_by(3) {
            for at in [1u16, 36, 60, 200, 4000] {
                let [low, high] = at.to_le_bytes();
                all.push(vec![kind, number, 0, low, high, 1, 0]);
            }
        }
    }
    all
}

fn frames(dir: &Path) -> Vec<Vec<u8>> {
    let db = Arc::new(Database::open(dir, config()).unwrap());
    let schema = crate::targets::schema(&db, "items");
    let rows = |sql: &str| {
        let session = SqlSession::new(Arc::clone(&db));
        let mut rows = session.execute_stream(sql).unwrap();
        let batch = rows.next_batch().unwrap().unwrap().batch.clone();
        let weights = (0..batch.num_rows() as i64).map(|n| n % 3 * 2 - 1);
        ExecBatch::with_weights(batch, weights.collect::<Vec<_>>().into()).unwrap()
    };
    let items = rows("SELECT * FROM items ORDER BY id DESC LIMIT 4");
    let table = RelationId::Table(schema.table_id);
    let entries = vec![
        FrameEntry::Table {
            table_id: schema.table_id,
            schema_version: 1,
            delta: items.clone(),
        },
        FrameEntry::View {
            view_id: ViewId(1),
            delta: rows("SELECT * FROM per_n LIMIT 2"),
        },
        FrameEntry::Ddl(CdcDdlEvent::CreateTable {
            table_id: schema.table_id,
            schema: schema.clone(),
            primary_key: vec![0],
        }),
        FrameEntry::Ddl(CdcDdlEvent::DropTable {
            table_id: schema.table_id,
        }),
    ];
    let part = |part, last, entries| {
        Frame::CommitPart(CommitPart {
            commit_ts: 9,
            txn_id: TxnId(8),
            part,
            last,
            entries,
        })
    };
    let frames = [
        Frame::Push(PushBatch {
            stream: "app".into(),
            epoch: 1,
            seq: 2,
            deltas: vec![PushDelta {
                relation: "items".into(),
                rows: items.clone(),
            }],
        }),
        Frame::SnapshotBegin {
            source_id: DatabaseId([5; 16]),
            slot_generation: 4,
            cut: 7,
            relations: vec![RelationShape::of_table(&schema, &[0])],
        },
        Frame::SnapshotRows {
            relation: table,
            rows: ExecBatch::with_weights(
                items.batch.clone(),
                vec![1; items.batch.num_rows()].into(),
            )
            .unwrap(),
        },
        Frame::SnapshotEnd {
            rows: vec![(table, 4)],
        },
        part(0, true, entries),
        Frame::Progress {
            through_commit_ts: 10,
        },
    ];
    let mut all: Vec<_> = frames.iter().map(|frame| frame.encode().unwrap()).collect();
    all.push(all.concat());
    all.push(
        [part(0, false, vec![]), part(1, true, vec![])]
            .map(|f| f.encode().unwrap())
            .concat(),
    );
    all
}
