//! What each fuzz target does with an input. `tests/fuzz_findings_tests.rs` includes this file, so it
//! only uses public functions of `fdb`.
//!
//! A panic is a failure, and so is one large allocation. Checksums are put in here, because nearly
//! every input would end at the first one otherwise.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use fdb::cdc::codec::{BLOCK_HEADER_LEN, BLOCK_MAGIC, unpack_frame_entries};
use fdb::cdc::manifest::CdcManifest;
use fdb::cdc::segment::{FRAME_HEADER_LEN as CDC_FRAME_LEN, SEGMENT_HEADER_LEN, SegmentReader};
use fdb::checksum::{crc32c, crc32c_update};
use fdb::ingest::{FRAME_HEADER_LEN, frame_len};
use fdb::page::btree_internal::BTreeInternalRef;
use fdb::page::index_page::{IndexInternalRef, IndexLeafRef};
use fdb::page::meta::{CatalogData, MetaPageData};
use fdb::page::pax_leaf::{NoOverflowReader, PaxLeafRef};
use fdb::page::{PageBuf, stamp_page_checksum};
use fdb::storage::disk::DiskManager;
use fdb::types::PageId;
use fdb::wal::record::{WalRecord, WalRecordType};
use fdb::{Database, DbConfig, FrameDecoder, MemoryManager, SqlResult, SqlSession, TableSchema};

/// More than any input needs.
const MAX_ALLOCATION: usize = 512 << 20;
pub const PAGE: usize = 8192;

/// Ends the process if somebody wants too much memory at once. The limit of libFuzzer for this only
/// works with AddressSanitizer.
struct Limited;

fn check(size: usize) {
    if size > MAX_ALLOCATION {
        // Printing must not allocate.
        let _ = std::io::Write::write_all(&mut std::io::stderr(), b"an allocation is too large\n");
        std::process::abort();
    }
}

// SAFETY: every call goes to `System` unchanged. `check` neither allocates nor unwinds.
unsafe impl GlobalAlloc for Limited {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        check(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        check(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        check(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static LIMITED: Limited = Limited;

/// A database with every kind of object. The names of the hidden ones begin with [`HIDDEN`].
pub const OBJECTS: &str = "
    CREATE TABLE items (id BIGINT PRIMARY KEY, name VARCHAR, n INTEGER, x DOUBLE, ok BOOLEAN,
        at TIMESTAMP, raw VARBINARY, tags VARCHAR[]);
    CREATE INDEX items_n ON items (n, name);
    CREATE UNIQUE INDEX items_name ON items (name, id);
    CREATE TABLE lists (space BIGINT NOT NULL, title VARCHAR NOT NULL DEFAULT 'new',
        PRIMARY KEY (space, title));
    CREATE TABLE hidden_a (id BIGINT PRIMARY KEY, secret_a VARCHAR);
    CREATE INDEX hidden_a_i ON hidden_a (secret_a);
    INSERT INTO items (id, name, n, x, ok, at, tags) SELECT g, 'item ' || g, g % 7, g / 3.0,
        g % 2 = 0, NULL, NULL FROM generate_series(1, 400) AS s(g);
    INSERT INTO items (id, name) VALUES (1000, 'a name that does not fit into its slot'), (1001, NULL);
    INSERT INTO lists VALUES (1, 'one'), (1, 'two'), (2, 'three');
    INSERT INTO hidden_a VALUES (1, 'x'), (2, 'y');
    CREATE VIEW short AS SELECT id, name FROM items WHERE n < 3;
    CREATE VIEW hidden_a_v AS SELECT * FROM hidden_a;
    CREATE MATERIALIZED VIEW per_n AS SELECT n, COUNT(*) AS c, SUM(x) AS s FROM items GROUP BY n;
    CREATE MATERIALIZED VIEW top AS SELECT id, n FROM items WHERE n > 1 ORDER BY n, id LIMIT 5;
    CREATE USER app;
    GRANT SELECT, INSERT ON lists TO app;
    GRANT SELECT (id, name, n) ON items TO app WHERE n < 5;
    GRANT CREATE VIEW, CREATE TABLE ON DATABASE TO app;
    CHECKPOINT;
    UPDATE items SET name = 'changed', n = n + 1 WHERE id < 40;
    DELETE FROM items WHERE id BETWEEN 100 AND 180;
    CREATE INDEX items_x ON items (x);
    ALTER TABLE lists ADD COLUMN note VARCHAR DEFAULT 'none';
    INSERT INTO lists VALUES (3, 'four', 'a note');
    DROP INDEX items_x;
    CREATE TABLE gone (id BIGINT);
    INSERT INTO gone VALUES (1), (2);
    DROP TABLE gone;
    VACUUM items;";
const HIDDEN: &str = "hidden_a";
/// Does not exist, and sorts and looks like [`HIDDEN`].
const MISSING: &str = "hidden_b";

pub fn config() -> DbConfig {
    DbConfig {
        page_size: PAGE,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        ..DbConfig::default()
    }
}

/// Write a database with [`OBJECTS`]. Its log still has records, because closing makes no checkpoint.
pub fn write_database(dir: &Path) {
    let db = Arc::new(Database::open(dir, config()).unwrap());
    for sql in OBJECTS.split_inclusive(';') {
        let done = SqlSession::new(Arc::clone(&db)).execute_batch(sql);
        done.unwrap_or_else(|err| panic!("{sql}: {err}"));
    }
}

pub fn schema(db: &Database, table: &str) -> TableSchema {
    db.table_schema(db.table_id(table).unwrap()).unwrap()
}

fn copy_files(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_files(&entry.path(), &to);
        } else if entry.file_name() != "fdb.lock" {
            // `copy` does not go on after a signal, and libFuzzer has a timer that sends one.
            while let Err(err) = std::fs::copy(entry.path(), &to) {
                assert_eq!(err.kind(), ErrorKind::Interrupted, "{err}");
            }
        }
    }
}

pub fn files_below(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(files_below(&path));
        } else {
            files.push(path);
        }
    }
    files.sort();
    files
}

/// Put in the checksums of all blocks of rows, wherever they are.
fn stamp_blocks(bytes: &mut [u8]) {
    let mut at = 0;
    while let Some(found) = bytes[at..]
        .windows(4)
        .position(|magic| magic == BLOCK_MAGIC)
    {
        at += found;
        let Some(field) = bytes.get(at + 16..at + 20) else {
            return;
        };
        let payload = u32::from_le_bytes(field.try_into().unwrap()) as usize;
        let start = at + BLOCK_HEADER_LEN;
        if let Some(payload) = bytes.get(start..start.saturating_add(payload)) {
            let end = start + payload.len();
            let crc = crc32c_update(crc32c(&bytes[at + 4..at + 20]), payload);
            bytes[at + 20..at + 24].copy_from_slice(&crc.to_le_bytes());
            at = end;
        } else {
            at += 4;
        }
    }
}

/// Frames of a connection, one after the other.
pub fn frame(mut input: &[u8]) {
    let memory = Arc::new(MemoryManager::new(64 << 20, 1.0));
    let mut decoder = FrameDecoder::new(&memory);
    let mut again = FrameDecoder::new(&memory);
    while let Ok(len) = frame_len(input) {
        let Some((frame, rest)) = input.split_at_checked(len) else {
            return;
        };
        let mut frame = frame.to_vec();
        stamp_blocks(&mut frame[FRAME_HEADER_LEN..]);
        let crc = crc32c_update(crc32c(&frame[4..16]), &frame[FRAME_HEADER_LEN..]);
        frame[16..20].copy_from_slice(&crc.to_le_bytes());
        let Ok(decoded) = decoder.decode(&frame) else {
            return;
        };
        let encoded = decoded.encode().unwrap();
        let decoded = again.decode(&encoded).unwrap();
        assert_eq!(decoded.encode().unwrap(), encoded);
        input = rest;
    }
}

/// The type of a record and its payload.
pub fn wal(input: &[u8]) {
    let Some((&kind, payload)) = input.split_first() else {
        return;
    };
    let Ok(kind) = WalRecordType::from_u8(kind, 0) else {
        return;
    };
    let Ok(record) = WalRecord::decode_payload(kind, payload, 0) else {
        return;
    };
    assert_eq!(record.record_type(), kind);
    let mut encoded = Vec::new();
    record.encode_payload(&mut encoded);
    let decoded = WalRecord::decode_payload(kind, &encoded, 0).unwrap();
    // The bytes and not the records, because `NaN` differs from itself.
    let mut again = Vec::new();
    decoded.encode_payload(&mut again);
    assert_eq!(encoded, again);
}

fn page(input: &[u8]) -> Option<PageBuf> {
    let mut page = input.get(..PAGE)?.to_vec();
    stamp_page_checksum(&mut page);
    Some(PageBuf::from_bytes(&page))
}

/// The catalog or meta page.
pub fn catalog(input: &[u8]) {
    let Some(page) = page(input) else { return };
    let mut out = PageBuf::new(PAGE);
    if let Ok(meta) = MetaPageData::read_from(&page) {
        out.with_mut(|out| meta.write_to(out));
        MetaPageData::read_from(&out).unwrap();
    }
    if let Ok(catalog) = CatalogData::read_from(&page) {
        out.with_mut(|out| catalog.write_to(out)).unwrap();
        let mut again = PageBuf::new(PAGE);
        let written = CatalogData::read_from(&out).unwrap();
        again.with_mut(|again| written.write_to(again)).unwrap();
        assert_eq!(out[..], again[..]);
    }
}

/// The tables of [`OBJECTS`], whose columns say how to read a leaf.
fn schemas(scratch: &Path) -> &'static [TableSchema] {
    static SCHEMAS: OnceLock<Vec<TableSchema>> = OnceLock::new();
    SCHEMAS.get_or_init(|| {
        let dir = scratch.join("schemas");
        write_database(&dir);
        let db = Database::open(&dir, config()).unwrap();
        let schemas = ["items", "lists"].map(|name| schema(&db, name));
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
        schemas.into()
    })
}

/// The number of a table and a page: a leaf of the table, or a page of an index or above the leaves.
pub fn leaf(input: &[u8], scratch: &Path) {
    let Some((&table, input)) = input.split_first() else {
        return;
    };
    let schemas = schemas(scratch);
    let schema = &schemas[usize::from(table) % schemas.len()];
    let Some(bytes) = page(input) else { return };
    // As a file, because reading it from there is what checks it.
    let file = scratch.join("leaf");
    let id = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) % 4;
    let mut data = vec![0; (id as usize + 1) * PAGE];
    let mut bytes = bytes.to_vec();
    bytes[8..12].copy_from_slice(&id.to_le_bytes());
    stamp_page_checksum(&mut bytes);
    data[id as usize * PAGE..].copy_from_slice(&bytes);
    std::fs::write(&file, data).unwrap();
    let disk = DiskManager::open_readonly(&file, PAGE).unwrap();
    let Ok(page) = disk.read_page(PageId(id)) else {
        return;
    };
    if let Ok(leaf) = PaxLeafRef::new(&page) {
        let mut slots = Vec::new();
        for slot in 0..leaf.slot_capacity() {
            if leaf.is_occupied(slot) {
                let _ = (leaf.xmins()[slot], leaf.xmaxs()[slot]);
                let _ = leaf.read_row(schema, slot, None, &NoOverflowReader);
                leaf.find_slots_for_row_id(fdb::RowId(leaf.row_ids()[slot]), &mut slots);
                assert!(slots.contains(&(slot as u16)));
            }
        }
        let rows = page.arrow_buffer();
        // The leaf has to be opened on the buffer that is given.
        if let Ok(leaf) = PaxLeafRef::new(rows.as_slice()) {
            let _ = leaf.to_arrow_record_batch(&rows, schema, None, true, &NoOverflowReader);
        }
    }
    if let Ok(node) = BTreeInternalRef::new(&page) {
        let _ = node.find_child(node.min_key());
        let _ = node.find_child(node.max_key());
        let _ = node.entries();
    }
    if let Ok(leaf) = IndexLeafRef::new(&page) {
        let _ = leaf.high_key().map(|key| leaf.lower_bound(key));
        for slot in 0..leaf.entry_count() {
            let _ = leaf.search(leaf.key_at(slot));
        }
        let _ = leaf.build_compacted(fdb::Lsn(1));
    }
    if let Ok(node) = IndexInternalRef::new(&page) {
        let _ = node.high_key().map(|key| node.find_child(key));
        for slot in 0..node.entry_count() {
            let _ = node.nth_child(node.child_index(node.key_at(slot)));
        }
    }
}

/// A manifest or segment of the CDC log.
pub fn cdc(input: &[u8], scratch: &Path) {
    let path = scratch.join("cdc");
    let mut bytes = input.to_vec();
    let len = bytes.len();
    if len < 12 {
        return;
    }
    if !bytes.starts_with(b"FDBC") {
        let crc = crc32c(&bytes[12..]);
        bytes[8..12].copy_from_slice(&crc.to_le_bytes());
        if let Ok(manifest) = CdcManifest::decode(&bytes, &path) {
            let encoded = manifest.encode();
            let again = CdcManifest::decode(&encoded, &path).unwrap();
            assert_eq!(again.encode(), encoded);
        }
        return;
    }
    let header = SEGMENT_HEADER_LEN as usize;
    if len < header {
        return;
    }
    let crc = crc32c(&bytes[..header - 4]);
    bytes[header - 4..header].copy_from_slice(&crc.to_le_bytes());
    stamp_blocks(&mut bytes[header..]);
    let mut at = header;
    while at + CDC_FRAME_LEN <= len {
        let payload = u32::from_le_bytes(bytes[at + 32..at + 36].try_into().unwrap()) as usize;
        let end = (at + CDC_FRAME_LEN).saturating_add(payload);
        if end > len {
            break;
        }
        let crc = crc32c(&bytes[at + 8..end]);
        bytes[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
        at = end;
    }
    let sealed = len >= header + 36 && bytes[len - 8..len - 4] == *b"FDBC";
    if sealed {
        let crc = crc32c(&bytes[len - 36..len - 4]);
        bytes[len - 4..].copy_from_slice(&crc.to_le_bytes());
    }
    let id = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    std::fs::write(&path, bytes).unwrap();
    for sealed in [false, sealed] {
        let Ok(mut segment) = SegmentReader::open(path.clone(), id, sealed, len as u64) else {
            continue;
        };
        while let Ok(Some(frame)) = segment.next_frame() {
            let _ = unpack_frame_entries(&frame.payload, |_, _| None);
        }
        let _ = segment.seek_commit_ts(u64::from(input[len - 1]));
    }
}

/// Plan a statement as a user who sees only a part of the database.
pub fn sql(input: &[u8], scratch: &Path) {
    let Ok(sql) = std::str::from_utf8(input) else {
        return;
    };
    static DATABASE: OnceLock<Arc<Database>> = OnceLock::new();
    let db = DATABASE.get_or_init(|| {
        let dir = scratch.join("sql");
        write_database(&dir);
        Arc::new(Database::open(&dir, config()).unwrap())
    });
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(Some("app")).unwrap();
    let plan = |sql: &str| match session.prepare(sql) {
        Ok(prepared) => (true, prepared.plan().explain()),
        Err(err) => (false, err.to_string()),
    };
    let (planned, text) = plan(sql);
    // Whoever does not know the name must not learn it, and whoever guesses it must get the same
    // answer as for a name that does not exist.
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("hidden_") && !lower.contains("secret") {
        assert!(
            !text.contains("hidden_") && !text.contains("secret"),
            "{text}"
        );
    } else if !lower.contains(MISSING) {
        // In any case, as SQL and some messages change it.
        let rename = |text: &str| {
            let mut renamed = text.as_bytes().to_vec();
            for (at, _) in text.to_ascii_lowercase().match_indices(HIDDEN) {
                // From `a` to `b`, or from `A` to `B`.
                renamed[at + HIDDEN.len() - 1] += 1;
            }
            String::from_utf8(renamed).unwrap()
        };
        let (other_planned, other) = plan(&rename(sql));
        assert_eq!((planned, rename(&text)), (other_planned, other));
    }
}

/// Damage one page or one record of a database, with the right checksum, and open it. The input is
/// what to damage, the number of the page or record, a position in it, and the new bytes.
pub fn open(input: &[u8], scratch: &Path) {
    let Some((&[kind, n0, n1, at0, at1], new)) = input.split_first_chunk::<5>() else {
        return;
    };
    let number = usize::from(u16::from_le_bytes([n0, n1]));
    let at = usize::from(u16::from_le_bytes([at0, at1]));
    static FILES: OnceLock<PathBuf> = OnceLock::new();
    let whole = FILES.get_or_init(|| {
        let dir = scratch.join("whole");
        write_database(&dir);
        dir
    });
    let dir = scratch.join("damaged");
    let _ = std::fs::remove_dir_all(&dir);
    copy_files(whole, &dir);
    let damage = |place: &mut [u8]| {
        let at = at % place.len();
        let len = new.len().min(place.len() - at);
        place[at..at + len].copy_from_slice(&new[..len]);
    };
    if kind % 2 == 0 {
        let file = dir.join("data.pax");
        let mut data = std::fs::read(&file).unwrap();
        let pages = data.as_chunks_mut::<PAGE>().0;
        let number = number % pages.len();
        let page = &mut pages[number];
        damage(page);
        stamp_page_checksum(page);
        std::fs::write(&file, data).unwrap();
    } else {
        let file = dir.join("wal.log");
        let mut log = std::fs::read(&file).unwrap();
        let mut frames = Vec::new();
        let mut start = 0;
        while let Some(len) = log.get(start + 28..start + 32) {
            let end = start + 32 + u32::from_le_bytes(len.try_into().unwrap()) as usize;
            if end > log.len() {
                break;
            }
            frames.push(start..end);
            start = end;
        }
        let frame = &mut log[frames[number % frames.len()].clone()];
        // Everything behind the checksum: numbers, type, length and payload.
        damage(&mut frame[8..]);
        stamp_blocks(&mut frame[32..]);
        let crc = crc32c(&frame[8..]);
        frame[4..8].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&file, log).unwrap();
    }
    // Twice, because the first time may repair something.
    for _ in 0..2 {
        let Ok(db) = Database::open(&dir, config()) else {
            return;
        };
        read_everything(Arc::new(db));
    }
}

/// Errors are fine, because a leaf can be damaged.
fn read_everything(db: Arc<Database>) {
    let mut session = SqlSession::new(db);
    for sql in [
        "SHOW TABLES",
        "SHOW INDEXES",
        "SHOW GRANTS",
        "SELECT * FROM items",
        "SELECT id FROM items WHERE n = 3 ORDER BY name",
        "SELECT * FROM items WHERE id = 20",
        "SELECT * FROM lists WHERE space > 0",
        "SELECT * FROM hidden_a WHERE secret_a = 'x'",
        "SELECT * FROM short",
        "SELECT * FROM per_n",
        "SELECT * FROM top",
        "UPDATE items SET n = 1 WHERE id = 7",
        "DELETE FROM items WHERE n = 1",
        "VACUUM items",
        "INSERT INTO items (id, name, n) VALUES (2000, 'new', 2)",
        "CREATE INDEX another ON items (n)",
        "CHECKPOINT",
    ] {
        if let Ok(SqlResult::Query { rows, .. }) = session.execute(sql) {
            std::hint::black_box(rows);
        }
    }
}
