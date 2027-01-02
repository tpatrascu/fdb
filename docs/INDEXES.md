# Secondary Indexes

`fdb` stores base-table rows in a `RowId`-clustered PAX B+ tree ([`src/btree/mod.rs`](../src/btree/mod.rs)) and supports **secondary B+ tree indexes** ([`src/index/mod.rs`](../src/index/mod.rs)) for `PRIMARY KEY`, `UNIQUE`, and non-unique lookups. Every secondary index maps an order-preserving binary encoding of `(col_0, ..., col_{k-1}, RowId)` to the row's stable `RowId`.

Because secondary entries point to logical `RowId`s rather than physical `(PageId, slot)` addresses and carry no MVCC transaction headers:
- PAX leaf compactions, clustered B+ tree splits, lazy `ALTER TABLE ADD COLUMN` schema upgrades, and `UPDATE`s that do not change indexed columns require **zero** secondary index writes.
- Every index read treats matched `RowId`s as **candidates** and performs a projected PAX point lookup to check MVCC visibility and recheck the live key/predicates.
- Stale index entries left behind by `UPDATE`s, `DELETE`s, or aborted `UPDATE`s are harmless to readers and are reclaimed asynchronously by `VACUUM`.

See also: [On-disk storage format](STORAGE_FORMAT.md), [SQL reference](SQL.md), [SQL internals](SQL_INTERNALS.md), [Query execution](EXECUTION.md), [Transactions & MVCC](TRANSACTIONS.md), [Errors](ERRORS.md), [Operations](OPERATIONS.md), and [Rust API](RUST_API.md).

---

## 1. Create, inspect, and drop indexes

### 1.1 SQL syntax and auto-naming

Secondary B+ tree indexes are created either inline with `CREATE TABLE` (`PRIMARY KEY` / `UNIQUE`) or on an existing table with `CREATE [UNIQUE] INDEX` ([`src/sql/statement/ddl.rs`](../src/sql/statement/ddl.rs)):

```sql
CREATE TABLE users (
    id BIGINT PRIMARY KEY,
    email VARCHAR UNIQUE,
    country VARCHAR NOT NULL,
    tier INT NOT NULL
);

CREATE INDEX idx_users_country_tier ON users (country, tier);
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_country_id ON users (country, id);

CREATE TABLE orders (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    status VARCHAR NOT NULL,
    amount DOUBLE NOT NULL
);

-- Index name is optional; auto-generated as orders_user_id_status_idx.
CREATE INDEX ON orders (user_id, status);
```

When a constraint or index name is omitted, the binder generates a deterministic default name:

| Construct | Default generated name | `unique` | `is_primary` |
| :--- | :--- | :--- | :--- |
| Column or table `PRIMARY KEY` | `<table>_pkey` | `true` | `true` |
| Column `UNIQUE` | `<table>_<col>_key` | `true` | `false` |
| Table `UNIQUE (c1, c2, ...)` | `<table>_<c1>_<c2>_..._key` | `true` | `false` |
| Unnamed `CREATE [UNIQUE] INDEX ON t (c1, c2, ...)` | `<table>_<c1>_<c2>_..._idx` | per `UNIQUE` | `false` |

Inspect indexes in SQL with `SHOW INDEXES [ON <table>]` (or `.indexes [table]` in `fdb-sql`), and remove secondary indexes with `DROP INDEX [IF EXISTS] <name>`:

```sql
SHOW INDEXES;
DROP INDEX idx_users_country_id;
SHOW INDEXES ON users;
```

Example output from `SHOW INDEXES` on the schema above:

```text
+---------------------------+------------+-----------------+--------+---------+
| index_name                | table_name | columns         | unique | primary |
+---------------------------+------------+-----------------+--------+---------+
| users_pkey                | users      | id              | true   | true    |
| users_email_key           | users      | email           | true   | false   |
| idx_users_country_tier    | users      | country, tier   | false  | false   |
| idx_users_country_id      | users      | country, id     | true   | false   |
| orders_pkey               | orders     | order_id        | true   | true    |
| orders_user_id_status_idx | orders     | user_id, status | false  | false   |
+---------------------------+------------+-----------------+--------+---------+
```

### 1.2 Supported vs. rejected index clauses

`fdb` rejects clauses it cannot honor rather than silently ignoring them ([`src/sql/statement/ddl.rs`](../src/sql/statement/ddl.rs), [`IndexDef::validate`](../crates/fdb-query/src/types.rs)):

| Feature / clause | Status | Behavior / error |
| :--- | :--- | :--- |
| Plain column lists `(c1, c2, ...)` (up to `u16::MAX` columns, no duplicates) | Supported | Ascending `NULLS LAST` B+ tree |
| `USING BTREE` (before or after column list) | Supported | Explicit default; every `fdb` index is a B+ tree |
| `USING HASH`, `GIN`, `GIST`, etc. | Rejected | `Error::SqlPlan` ("every fdb index is a B+ tree") |
| `ASC` / `NULLS LAST` | Supported | Matches on-disk key order |
| `DESC` or `NULLS FIRST` | Rejected | `Error::SqlPlan` |
| Expression indexes (e.g., `(LOWER(email))`) | Rejected | `Error::SqlPlan` ("specify plain column names") |
| Operator classes | Rejected | `Error::SqlPlan` |
| Partial indexes (`WHERE ...`) | Rejected | `Error::SqlPlan` |
| Covering columns (`INCLUDE (...)`) on `CREATE INDEX`, `PRIMARY KEY`, or `UNIQUE` | Rejected | `Error::SqlPlan` |
| `UNIQUE NULLS NOT DISTINCT` / `CREATE UNIQUE INDEX ... NULLS NOT DISTINCT` | Rejected | `Error::SqlPlan` (SQL `NULL`s are always distinct) |
| `CREATE INDEX CONCURRENTLY` | Rejected | `Error::SqlPlan` (`CREATE INDEX` never blocks writers, so leave the word out) |
| `DEFERRABLE`, `INITIALLY DEFERRED`, `NOT ENFORCED` on `PRIMARY KEY`/`UNIQUE` | Rejected | `Error::SqlPlan` (`NOT DEFERRABLE` and `INITIALLY IMMEDIATE` are accepted) |
| Indexing system column `_row_id` | Rejected | `Error::SqlPlan` (`_row_id` is already the clustered B+ tree key) |
| `PRIMARY KEY` on nullable column | Coerced / Rejected | SQL `CREATE TABLE` forces `NOT NULL` on PK columns; Rust `IndexDef::validate` rejects nullable PK columns |
| `DROP INDEX` on a `PRIMARY KEY` index | Rejected | `Error::SqlExec` (primary-key indexes are dropped only with `DROP TABLE`) |
| `DROP INDEX a, b` (multiple names) | Rejected | `Error::SqlPlan` ("exactly one object name at a time") |

### 1.3 Operational and concurrency rules for index DDL

- **No open explicit transaction:** `CREATE INDEX` and `DROP INDEX` write directly to the catalog page and commit immediately, so the SQL executor rejects them inside `BEGIN ... COMMIT` ([`src/sql/executor.rs`](../src/sql/executor.rs)).
- **`CREATE INDEX` lets others go on:** Transactions can stay open and commit while `Database::create_index` runs. It takes `checkpoint_gate.write()` only for a moment, at most four times: to register the index, to let writers check a unique index, and to publish it or take it back. See [how an index is built](#14-how-an-index-is-built).
- **Refused meanwhile:** `DROP TABLE`, `ALTER TABLE`, and a second index with the same name fail with `Error::IndexBeingBuilt`. `TRUNCATE` deletes the rows one by one, as if a view read the table. `DROP INDEX` does not find the new index yet.
- **`DROP INDEX` needs a quiesced database:** `Database::drop_index` acquires `checkpoint_gate.write()`, `commit_ddl_gate.write()`, and `catalog_persist_lock`, and fails with `Error::TransactionsActive` if `txn_mgr.has_active_txns()` is true ([`src/db/catalog.rs`](../src/db/catalog.rs)).
- **If `CREATE INDEX` fails:** Two rows with the same non-NULL key (`Error::UniqueViolation`), a key above the size limit (`Error::IndexKeyTooLarge`), or a cancel end the build. The index is taken from the writers, all its pages go back to the free list ([for a large index that was cancelled, a little later](#14-how-an-index-is-built)), and the stored catalog never contains it. Columns that were added later count with their default in rows that do not store them yet.
- **Prepared statements are planned again** at their next execution when an index of one of their tables is created or dropped ([`src/sql/prepared.rs`](../src/sql/prepared.rs)). `ON CONFLICT` fails with `Error::StatementInvalidated` while its unique index is missing. See [how the plan is replaced](SQL_INTERNALS.md#plan-caching-and-catalog-stamp-validation).

### 1.4 How an index is built

`Database::create_index` ([`src/db/index_build.rs`](../src/db/index_build.rs)) works in steps:

1. **Register.** Reserve the `IndexId`, log `IndexBuildBegin`, and add the index to `CatalogState::building`. From now on, writers and `VACUUM` maintain it. The planner, `SHOW INDEXES`, and the stored catalog do not know it.
2. **Fill.** Read the table leaf by leaf and collect an entry for every row version that a snapshot can see, also for those of open transactions. When the entries need 64 MiB of memory, sort them, add them in their order, and go on with the next portion. Entries for the same leaf are added together, with one record in the log. Adding takes `checkpoint_gate.read()` for at most 16 changed pages or 256 KiB of entries at a time, and reading and sorting do not take it.
3. **Check, only for a unique index.** Writers begin to check the index. Then go through it once and look for two rows with the same key. Where that depends on a transaction that wrote before writers began to check, wait for it to end, without a lock. Other open transactions do not matter.
4. **Publish.** Log the catalog with the index and install it.

After an error or a cancel, the index is first taken from the writers, and then its pages are freed. If it was cancelled and has more than 256 leaves, the statement ends first, and the next `CHECKPOINT` or `CREATE INDEX` frees the pages. After a crash or a reopen, recovery frees them.

- **Do not call `create_index(.., unique = true)` on the thread that has to end an open transaction** which wrote to the table. If it has written a duplicate, the build waits for it forever, or until it is cancelled.
- **Writers can fail because of an unfinished index:** with `IndexKeyTooLarge` from the start, and with `UniqueViolation` or `WriteConflict` from step 3 on.
- **Older transactions:** a transaction that began before a unique index was published can still see two rows with the same key. For it, the planner treats the index as not unique. A prepared statement whose plan may rely on the index is planned at each execution in such a transaction, and the others keep their plan.
- **Why entries are sorted:** the keys of neighbouring rows usually lie anywhere in the index. Without sorting, nearly every entry belongs to another page, and once the index is larger than the buffer pool, its pages are written again and again. Each portion goes through the whole index once, so what is written still grows faster than the table.
- **Entries without a row:** rows can be deleted and vacuumed after they were read and before their entries are added. Queries check every row that an index finds, and the next `VACUUM` removes these entries.
- **Checkpoints during a build** start a new `wal.log` as usual. The stored catalog has the root of the unfinished index as a [pending drop](STORAGE_FORMAT.md#catalog-page-pageid1-pagetypecatalog), so recovery finds its pages without the older log. Only a split that was logged, but whose pages could not be installed, keeps the log.

### 1.5 Rust API

Embedders can manage and query secondary indexes directly via `Database`, `Transaction`, and `OwnedTransaction` ([`src/db/mod.rs`](../src/db/mod.rs), [`src/lib.rs`](../src/lib.rs)):

- **Catalog & DDL on `Database`:** `create_table_with_indexes`, `create_index`, `drop_index`, `index_exists`, `index_by_name`, `index_def`, `list_indexes`, `all_indexes`, `vacuum`.
- **Lookups on `Transaction` / `OwnedTransaction`:** `index_get`, `index_scan_range`, `find_unique_conflict`.
- **Key helpers in `fdb::index::key`:** `encode_key_prefix`, `encode_scan_bounds`, `max_index_key_len`.

```rust
use std::collections::HashSet;
use std::sync::Arc;

use fdb::index::key::encode_scan_bounds;
use fdb::{ColumnDef, DataType, Database, DbConfig, RowId, Value};

fn main() -> fdb::Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh database directory");
    let db = Arc::new(Database::open(path, DbConfig::default())?);

    // Atomically create a table with a primary key and a secondary index.
    let (table_id, index_ids) = db.create_table_with_indexes(
        "items",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("category", DataType::VarChar, false),
            ColumnDef::new("price", DataType::Int64, false),
        ],
        vec![
            ("items_pkey".into(), vec![0], true, true),
            ("idx_cat_price".into(), vec![1, 2], false, false),
        ],
    )?;
    let cat_price_idx = index_ids[1];

    let mut w = db.begin_txn();
    w.insert(table_id, vec![Value::Int64(1), Value::VarChar("book".into()), Value::Int64(20)])?;
    w.insert(table_id, vec![Value::Int64(2), Value::VarChar("book".into()), Value::Int64(45)])?;
    w.commit()?;

    // Range lookup: category = 'book' AND price >= 15 AND price < 35.
    let lo_price = Value::Int64(15);
    let hi_price = Value::Int64(35);
    let (lower, upper) = encode_scan_bounds(
        &[Value::VarChar("book".into())],
        Some((&lo_price, true)),
        Some((&hi_price, false)),
    )
    .expect("satisfiable bounds");

    let r = db.begin_txn();
    let mut seen = HashSet::<RowId>::new();
    let mut matched = Vec::new();
    r.index_scan_range(cat_price_idx, &lower, upper.as_deref(), |rid| {
        if !seen.insert(rid) {
            return Ok(true);
        }
        // Always fetch from the base table and recheck MVCC visibility + predicate.
        if let Some(row) = r.get_projected(table_id, rid, Some(&[0, 1, 2]))? {
            if row.values[1] == Value::VarChar("book".into())
                && matches!(row.values[2], Value::Int64(p) if (15..35).contains(&p))
            {
                matched.push(row);
            }
        }
        Ok(true)
    })?;
    assert_eq!(matched.len(), 1);
    Ok(())
}
```

> **Caller responsibility on raw Rust index APIs:** `index_get` and `index_scan_range` return raw candidate `RowId`s directly from the index leaves. Unlike the SQL `IndexScanSource`, they do **not** check MVCC visibility, deduplicate `RowId`s, or recheck whether the row's current visible version still matches the key prefix. Always validate each candidate with `get` / `get_projected` and recheck the predicate.

---

## 2. Order-preserving key encoding and size limits

All secondary index key encoding lives in [`crates/fdb-query/src/index/key.rs`](../crates/fdb-query/src/index/key.rs). A physical leaf entry concatenates the self-delimiting encodings of each indexed column in definition order followed by the 8-byte big-endian `RowId`:

```text
physical_entry = encode_value(col_0) || encode_value(col_1) || ... || encode_value(col_{k-1}) || row_id.to_be_bytes()
```

Appending `RowId` makes every physical leaf entry globally unique, even in non-unique indexes or for rows sharing identical indexed values. Plain unsigned byte comparison (`&[u8]::cmp`) matches exact SQL ascending order with `NULLS LAST`.

### 2.1 Encoding by `DataType`

Every encoded column value starts with a 1-byte nullability tag: `TAG_NON_NULL = 0x01` for any non-null value and `TAG_NULL = 0x02` for `NULL` (sorting strictly after all non-null values). (`TAG_NULL_FIRST = 0x00` is also defined for sort keys in `encode_value_ordered` / `encode_sort_key_column`, but secondary indexes always use `NULLS LAST`.)

| `Value` / `DataType` | Tag byte | Payload encoding | Encoded size |
| :--- | :--- | :--- | :--- |
| `Value::Null` | `0x02` | *(none)* | 1 B |
| `Bool` | `0x01` | `0x00` (`false`) or `0x01` (`true`) | 2 B |
| `Int32` | `0x01` | `((v as u32) ^ 0x8000_0000).to_be_bytes()` (sign-bit flip) | 5 B |
| `Int64` | `0x01` | `((v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes()` (sign-bit flip) | 9 B |
| `Timestamp` | `0x01` | Same as `Int64` (signed µs since Unix epoch, sign-bit flip) | 9 B |
| `UInt64` | `0x01` | `v.to_be_bytes()` | 9 B |
| `Float32` | `0x01` | `bits = v.to_bits()`; if sign bit set `!bits` else `bits ^ 0x8000_0000`, big-endian | 5 B |
| `Float64` | `0x01` | `bits = v.to_bits()`; if sign bit set `!bits` else `bits ^ 0x8000_0000_0000_0000`, big-endian | 9 B |
| `VarChar` | `0x01` | UTF-8 bytes with `0x00 -> 0x00 0xFF`, terminated by `0x00 0x00` | `1 + len + nuls + 2` B |
| `VarBytes` | `0x01` | Raw bytes with `0x00 -> 0x00 0xFF`, terminated by `0x00 0x00` | `1 + len + nuls + 2` B |

### 2.2 IEEE-754 total-order float contract

`encode_value` does **not** canonicalize `-0.0` to `+0.0` or collapse NaN payloads. Its byte order matches `f32::total_cmp` / `f64::total_cmp` — the exact comparator used across the rest of the engine (`OrdValue`, SQL `=`/`<`/`>`, `ORDER BY`, DBSP keys, and Arrow scan pushdown):

```text
-NaN (by bit pattern) < -inf < ... < -0.0 < +0.0 < ... < +inf < +NaN (by bit pattern) < NULL
```

Consequences:
- `-0.0` sorts strictly before `+0.0`, and `UNIQUE` indexes accept both `-0.0` and `+0.0` because SQL `=` reports them as distinct.
- An exclusive bound `< +0.0` includes `-0.0` and excludes `+0.0`.
- The maximum positive NaN (`0x7FFF_FFFF_FFFF_FFFF`) encodes to `[0x01, 0xFF, ..., 0xFF]`, whose `prefix_successor` is `[0x02]` (`TAG_NULL`), cleanly stopping before `NULL` without overflowing.

### 2.3 Prefix-free variable-length strings and composite keys

`encode_ordered_bytes` escapes every embedded `0x00` byte as `0x00 0xFF` and appends the 2-byte terminator `0x00 0x00`. Because `0x00 0x00 < 0x00 0xFF < 0x01..=0xFF`, a shorter prefix string always sorts before any longer extension, even when strings contain embedded NUL bytes:

| Raw bytes | Encoded payload (after `0x01` tag) |
| :--- | :--- |
| `""` (empty) | `00 00` |
| `"\x00"` | `00 FF 00 00` |
| `"\x00\x00"` | `00 FF 00 FF 00 00` |
| `"a"` | `61 00 00` |
| `"a\x00"` | `61 00 FF 00 00` |
| `"aa"` | `61 61 00 00` |

Because every fixed-width type has a constant length and every variable-length type is self-delimiting, composite keys simply concatenate `encode_value(col_0) || encode_value(col_1) || ...` with no column separators needed. For a 2-column index `(a, b)`:
- `(5, 10, rid=1)` < `(5, 20, rid=2)` < `(5, NULL, rid=3)` < `(6, 1, rid=4)`.

### 2.4 Half-open scan bounds (`encode_scan_bounds`)

Secondary index scans operate on half-open byte ranges `[lower, upper)` computed by `encode_scan_bounds(eq_prefix, range_lower, range_upper)` and `prefix_successor(prefix)` ([`crates/fdb-query/src/index/key.rs`](../crates/fdb-query/src/index/key.rs)):

- **`prefix_successor(prefix)`** finds the rightmost byte `< 0xFF`, increments it by 1, and truncates trailing bytes (returning `None` for `+inf` if empty or all `0xFF`). It yields the smallest byte string strictly greater than every key starting with `prefix`.
- **Equality prefix only (`a = 5`):** `lower = enc(5)`, `upper = prefix_successor(enc(5))`. Matches `(5, 10)`, `(5, 20)`, and `(5, NULL)`, stopping before `(6, ...)`.
- **Prefix + lower bound (`a = 5 AND b > 10`):**
  - Inclusive lower (`>=`): `lower = enc(5) || enc(10)`.
  - Exclusive lower (`>`): `lower = prefix_successor(enc(5) || enc(10))`.
  - When no upper bound is given, `upper = enc(5) || [TAG_NULL]` (`0x02`), which **automatically excludes** rows where `b IS NULL`.
- **Prefix + upper bound (`a = 5 AND b <= 10`):**
  - When no lower bound is given, `lower = enc(5) || [TAG_NON_NULL]` (`0x01`).
  - Inclusive upper (`<=`): `upper = prefix_successor(enc(5) || enc(10))`.
  - Exclusive upper (`<`): `upper = enc(5) || enc(10)`.
- **Unsatisfiable bounds:** If any bound is `Value::Null`, if an exclusive lower bound has no successor (e.g., `> u64::MAX`), or if `lower >= upper`, `encode_scan_bounds` returns `None` and the scan emits zero rows without touching the B+ tree.

### 2.5 Maximum key size (`Error::IndexKeyTooLarge`)

Every physical entry (all encoded columns **plus** the 8-byte `RowId` suffix) must satisfy:

```text
entry.len() <= max_index_key_len(page_size) = (page_size - 128) / 4
```

where `INDEX_KEY_HEADROOM = 128` reserves space for the 64-byte headers and minimum slot directory ([`crates/fdb-query/src/index/key.rs`](../crates/fdb-query/src/index/key.rs)). This bound guarantees that every `IndexLeaf` and `IndexInternal` page fits at least **3 max-sized entries plus a max-sized `high_key`**, ensuring non-degenerate splits even in the worst case (`all.len() >= 4` on overflow).

| Configured `page_size` | `max_index_key_len` (incl. 8 B `RowId`) | Max encoded column bytes |
| ---: | ---: | ---: |
| 8,192 B (8 KiB) | 2,016 B | 2,008 B |
| 16,384 B (16 KiB) | 4,064 B | 4,056 B |
| 32,768 B (32 KiB, default) | 8,160 B | 8,152 B |
| 65,536 B (64 KiB) | 16,352 B | 16,344 B |

Exceeding this limit during `INSERT`, `UPDATE`, or `CREATE INDEX` returns `Error::IndexKeyTooLarge { len, max }` before mutating any storage page. Note that embedded `0x00` bytes in `VarChar` / `VarBytes` double in length when escaped, so an adversarial all-NUL `VarBytes` value hits the limit at half the raw byte length.

---

## 3. Index page structure and B+ tree operations

Secondary indexes live in `data.pax` as variable-length slotted B+ tree pages of type `PageType::IndexInternal = 6` and `PageType::IndexLeaf = 7` ([`src/page/index_page.rs`](../src/page/index_page.rs)). For exact byte offsets and field sizes, see [STORAGE_FORMAT.md §6](STORAGE_FORMAT.md#6-secondary-index-b-tree-pages-pagetypeindexinternal--6-pagetypeindexleaf--7).

### 3.1 Conceptual page layout

```text
+----------------------------------------------------------------------+
| Common PageHeader (32 B): type=IndexLeaf|IndexInternal, table_id,    |
|                           page_id, lsn, crc32c                       |
+----------------------------------------------------------------------+
| Index Page Header (32 B): index_id, entry_count, level,              |
|   prev_leaf / leftmost_child, next_leaf, free_end, dead_bytes,       |
|   high_key (offset, len, flags)                                      |
+----------------------------------------------------------------------+
| Sorted Slot Directory (grows upward from offset 64):                 |
|   IndexLeafSlot     (4 B): { offset: u16, len: u16 }                 |
|   IndexInternalSlot (8 B): { offset: u16, len: u16, child: u32 }     |
+----------------------------------------------------------------------+
|                FREE SPACE  (free_start ---> <--- free_end)           |
+----------------------------------------------------------------------+
| Variable-Length Key Heap (grows downward from page_size):            |
|   high_key bytes + live key bytes + dead bytes from deleted slots    |
+----------------------------------------------------------------------+
```

Key design invariants:
- **Sorted slot directory:** Slots are maintained in strict ascending lexicographic order of their key bytes, enabling binary search (`IndexLeafRef::search`, `IndexInternalRef::find_child`).
- **`high_key` fence invariant:** Every non-rightmost page stores an exclusive `high_key` (`high_key_flags = 1`) in its heap; the rightmost page at each level has `high_key_flags = 0` (`+inf`). Every key on a page satisfies `key < high_key`, and on leaves `left.high_key` equals the inclusive lower fence of `left.next_leaf`.
- **Lazy space reclamation on delete:** `IndexLeafMut::delete_key` shifts the slot directory left and adds the deleted key's byte length to `dead_bytes`, leaving the key bytes in the heap until compaction (`IndexLeafRef::build_compacted`) rewrites the page cleanly with `dead_bytes = 0`.
- **Idempotency:** `IndexLeafMut::insert_key` returns `Ok(false)` if the exact `(cols || RowId)` bytes are already present, and `delete_key` returns `Ok(false)` if absent.

### 3.2 Concurrency, compaction, and split protocol

Each live index is represented by an `IndexHandle` ([`src/index/mod.rs`](../src/index/mod.rs)) containing its `IndexDef`, atomic `root_page_id`, a per-index `smo_lock: RwLock<()>`, and a `structure_failed: AtomicBool` latch.

```mermaid
flowchart TD
    START["index_insert(entry_key)"] --> CHECK["Validate len <= max_index_key_len"]
    CHECK --> FAST["Acquire index.smo_lock.read()"]
    FAST --> DESC1["descend_to_leaf + fetch_write(leaf)"]
    DESC1 --> INS1{"IndexLeafMut::insert_key"}
    INS1 -- "Ok(false) already present" --> RET_NOOP["Return inserted=false"]
    INS1 -- "Ok(true)" --> WAL1["Log WalRecord::IndexInsert + set_lsn"]
    WAL1 --> RET_OK["Return inserted=true"]
    INS1 -- "Err(PageFull)" --> SLOW["Drop read lock; acquire index.smo_lock.write()"]
    SLOW --> DESC2["Re-descend with internal path"]
    DESC2 --> RETRY{"Retry insert_key"}
    RETRY -- "Ok" --> WAL2["Log IndexInsert (if true)"]
    RETRY -- "Err(PageFull)" --> DEAD{"dead_bytes > 0?"}
    DEAD -- "Yes" --> COMP["build_compacted + log PageImage + retry insert"]
    COMP -- "Fits" --> WAL3["Log IndexInsert"]
    COMP -- "Still PageFull" --> SPLIT
    DEAD -- "No" --> SPLIT["Allocate right leaf; leaf.split_with_insert"]
    SPLIT --> NEXT["Update old_next_leaf.prev_leaf if present"]
    NEXT --> PARENT["plan_parent_insert up path (split internals / new root)"]
    PARENT --> WAL_S["Log atomic WalRecord::IndexTreeSplit"]
    WAL_S --> INSTALL["bp.replace_page for all pages; update root_page_id"]
```

- **Optimistic fast path:** Non-splitting inserts, deletes, and range scans take `index.smo_lock.read()` and short per-page latches, so reads and writes on distinct leaves proceed concurrently.
- **Compaction before split:** Under `smo_lock.write()`, if `dead_bytes > 0`, the leaf is compacted in place (logged as a `WalRecord::PageImage`) and insertion is retried before allocating a sibling page.
- **Adaptive leaf split ratio (`IndexLeafRef::split_with_insert`):**
  - **Right-edge sequential append** (`insert_pos == all.len() - 1 && all.len() >= 4`): **80/20** left-heavy byte split, keeping leaves ~80% full on monotonic keys (e.g., timestamps or sequential IDs).
  - **Interior / random insert:** **50/50** balanced byte split.
- **Atomic multi-level split:** All modified pages (left leaf, right leaf, old right sibling if `prev_leaf` changed, parent/ancestor splits, and new root if height grew) are assembled in memory and logged in a single `WalRecord::IndexTreeSplit` frame before installing them via `bp.replace_page`. If `bp.replace_page` fails partway through, `index.structure_failed` is set to `true` and all subsequent operations on that index return `Error::RecoveryRequired(RecoveryCause::Table(table_id))` until reopen/recovery.

### 3.3 Bounded range scanning (`IndexRangeCursor`)

`IndexRangeCursor` ([`src/index/mod.rs`](../src/index/mod.rs)) scans a half-open range `[lower, upper)` without ever holding `index.smo_lock` or page latches across caller callbacks or PAX base-table lookups:

1. Each call to `next_keys` acquires `index.smo_lock.read()`, descends from the current root to the leaf covering its resume key (`At(key)` or `After(key)`), copies at most one leaf's worth of matching keys capped at `ENTRY_BUDGET = 256`, and releases all locks before returning.
2. When a leaf finishes, the cursor advances using `leaf.high_key()` as the next `At(fence)` resume key (as long as `fence < upper`). Because `high_key` is preserved even when `VACUUM` prunes every entry off a leaf, scans advance safely across empty leaves and across concurrent splits without losing position or needing latch-coupled sibling walks.

A scan reads its ranges with `OrderedKeys`, in the [`IndexOrder`](../crates/fdb-query/src/sql/index_keys.rs) that the plan asks for:

- **Backwards (`reverse`):** the cursor remembers the key below which all others are still to come. Each step descends from the root to the leaf with the last keys below it. The last separator on the left of that path is where the leaf begins, and the next step looks for keys below it. The links between leaves are not used, because the leaf before can be split or removed between two steps.
- **Merged (`after`):** several ranges that fix the first `after` columns come in the order of the columns after them, for example the ranges of `space IN (1, 2)` ordered by the next column `id`. Up to 32 keys are read ahead for each range.

Rows that exist all the time are found exactly once, also if other threads split and remove pages meanwhile.

With `groups`, a scan needs one row for each combination of values in the first columns. `OwnedTransaction::first_index_row` finds the first visible one in a range, and the next range begins at `prefix_successor` of its values.

### 3.4 Inspecting index trees on disk

`pax-inspect` ([`src/bin/pax-inspect.rs`](../src/bin/pax-inspect.rs)) supports inspecting and verifying secondary index B+ trees directly on disk:

```bash
pax-inspect /path/to/db tree idx_users_country_tier
pax-inspect /path/to/db verify
```

Real output after updating one row, deleting another, running `VACUUM users`, and checkpointing:

```text
=== Secondary Index B+ Tree for 'idx_users_country_tier' (root=Page 5) ===
[IndexLeaf Page 5 | index_id=3 | entries=3 | free=32602B dead=36B | prev=0 next=0 | high_key=+inf]
Verifying 9 pages in .../demo_db...
  [OK] All 9 pages passed CRC32C verification.
  [OK] Table 'users' B+ tree verified (1 leaves, fence keys & sibling links intact).
  [OK] Table 'orders' B+ tree verified (1 leaves, fence keys & sibling links intact).
  [OK] Index 'users_pkey' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Index 'users_email_key' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Index 'idx_users_country_tier' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Index 'orders_pkey' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Index 'orders_user_id_status_idx' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Free list verified (0 free pages).
  [OK] WAL verified (2 frames, all CRC32C valid).
  [OK] Index page ownership verified (5 pages across 5 indexes, no orphans).
  [OK] CDC log verified (1/1 manifest segment(s) read, 6 frames, all CRC32C valid, 0 slot(s)).
Verification PASSED.
```

`pax-inspect verify` validates sorted/unique leaf keys, `high_key` and parent separator bounds, doubly-linked leaf sibling chains, and disjoint page ownership across every index in the catalog.

---

## 4. MVCC visibility and index recheck

Secondary index leaves store **only** `(encoded_cols || RowId)` — no `xmin`, no `xmax`, and no commit timestamps. All transactional visibility lives on the base table's PAX leaf slots ([TRANSACTIONS.md](TRANSACTIONS.md)).

### 4.1 Why index entries are candidates

Because older snapshots may still need to see a row's previous indexed values while newer snapshots see its updated values:
- Updating an indexed column from `A` to `B` **adds** `(B, row_id)` while **keeping** `(A, row_id)` in the index.
- Deleting a row leaves `(A, row_id)` in the index.
- An in-flight transaction inserts `(A, row_id)` before committing; concurrent readers see that candidate in the index, look up `row_id` in the PAX leaf, and skip it because `xmin` is uncommitted.
- **No index-only scans:** Even when a query selects only indexed columns (e.g., `SELECT country FROM users WHERE country = 'US'`), `fdb` must still read the PAX leaf to determine whether the row is visible in the reader's snapshot.

### 4.2 Candidate recheck and deduplication on reads

The SQL engine enforces exact MVCC semantics in two ways:
1. **`IndexScanSource` -> `OwnedTransaction::next_owned_index_rows`** ([`src/db/mod.rs`](../src/db/mod.rs), [`src/exec/storage/scan.rs`](../src/exec/storage/scan.rs)):
   - `open_owned_index_scan` appends any unprojected indexed columns to `fetch_projection` strictly for recheck.
   - For each candidate `(key_prefix || row_id)` returned by `OrderedKeys`, `next_owned_index_rows` calls `point_get_within` under the transaction's `Snapshot` and checks:
     ```rust
     encode_row_key_prefix(&row.values, &scan.key_slots) == strip_row_id(&key)
     ```
   - Because each visible row has **at most one** visible version in a snapshot, its current visible indexed columns match **at most one** key prefix in the index. Stale entries (pointing to deleted rows or old versions with a different key prefix) are discarded immediately, and a range scan covering both old and new keys emits the row **at most once** without needing a `HashSet<RowId>`.
   - The scan stops before a row whose long values no longer fit into the batch, and `OrderedKeys::give_back` keeps the entries that are not used yet.
   - After truncating recheck-only columns, `IndexScanSource` still evaluates the full `filters` list vectorially on the resulting `ExecBatch`.
2. **`IndexNestedLoopJoinOp`** ([`src/exec/storage/inlj.rs`](../src/exec/storage/inlj.rs)):
   - Probes via `txn.index_scan_range`, deduplicates candidate `RowId`s per outer row with a local `seen_rids: HashSet<RowId>`, fetches the visible right row via `txn.get_projected`, and evaluates `right_filters` plus `residual_on` (which `lower_index_join` populates with **all** join equality predicates `eq_keys` specifically for MVCC key recheck).

### 4.3 Rollback (`abort_internal`)

When a transaction aborts ([`src/db/mod.rs`](../src/db/mod.rs)):
1. `txn_mgr.abort` logs `TxnAbort` and marks the transaction aborted.
2. `undo_rows` clears slots created by this transaction and clears `xmax` on rows it deleted.
3. For each entry recorded in `self.written_index_entries`, `abort_internal` calls `index_delete_all` **only if `self.inserted_rows.contains(&(table_id, row_id))`**.
   - **Why only inserted rows?** An `INSERT` allocates a brand-new `RowId` that no prior committed version ever owned, so deleting its secondary entries on abort cannot harm any other snapshot. An `UPDATE` modifies a pre-existing `RowId` that might already have owned the same `(key, RowId)` entry from an earlier committed version (e.g., `A -> B -> A` where the second update rolls back); deleting it blindly could break completeness for an older snapshot. Stale entries from aborted `UPDATE`s are therefore left to MVCC recheck and `VACUUM`.

---

## 5. Maintenance on writes and lock ordering

### 5.1 Write-path behavior by operation

| Operation | Base-table mutation | Index maintenance | Locks acquired (for indexed tables) |
| :--- | :--- | :--- | :--- |
| `INSERT` | `insert_row` allocates new `RowId` and writes PAX slot | Pre-encodes all entries (fail-fast `IndexKeyTooLarge`), validates unique indexes, then calls `index_insert` for every index | `checkpoint_gate.read()` -> `index_maintenance_lock.read()` -> `unique_lock` (if any unique index) -> `table.smo_lock` -> `index.smo_lock` |
| `UPDATE` (indexed cols unchanged) | `update_row` (in-place or append-version) | **Skipped (HOT-like):** `old_prefix == new_prefix` for every index; zero index writes | Same lock chain while reading old row and checking prefixes; zero `index_insert` calls |
| `UPDATE` (indexed cols changed) | `update_row` | Validates unique indexes whose prefix changed (excluding `row_id`), then inserts `(new_prefix || row_id)` into changed indexes; old `(old_prefix || row_id)` stays until `VACUUM` | `checkpoint_gate.read()` -> `index_maintenance_lock.read()` -> `unique_lock` (if any unique index) -> `table.smo_lock` -> `index.smo_lock` |
| `DELETE` | `delete_row` stamps `xmax` on PAX slot | **None:** index entries remain for concurrent snapshots until `VACUUM` | `checkpoint_gate.read()` -> `table.smo_lock` (no `index_maintenance_lock` or `unique_lock`) |

If any `insert_row`, `update_row`, or `index_insert` changes a B+ tree root page (`root_changed == true`), the writer immediately calls `db.persist_catalog()` before releasing its locks ([`src/db/mod.rs`](../src/db/mod.rs)).

```mermaid
sequenceDiagram
    participant Txn as "Transaction::update"
    participant Maint as "index_maintenance_lock"
    participant ULock as "unique_lock"
    participant PAX as "Clustered PAX B+ Tree"
    participant Idx as "Secondary Index B+ Tree(s)"

    Txn->>Maint: "Acquire shared (read)"
    Txn->>ULock: "Acquire mutex (if table has any UNIQUE/PK index)"
    Txn->>PAX: "point_get(row_id) under snapshot"
    Txn->>Txn: "Compare old_prefix vs new_prefix per index"
    alt "No indexed column changed"
        Txn->>PAX: "update_row(row_id, updates)"
        Note over Txn,Idx: "Zero secondary index writes (HOT-like skip)"
    else "One or more indexed columns changed"
        Txn->>Idx: "Pre-encode new entries (check max_index_key_len)"
        loop "Each changed unique index (non-null key)"
            Txn->>Idx: "index_lookup_prefix(new_prefix)"
            Txn->>PAX: "check_row_unique_conflict(candidate, exclude=row_id)"
        end
        Txn->>PAX: "update_row(row_id, updates)"
        loop "Each changed index"
            Txn->>Idx: "index_insert(new_prefix || row_id)"
        end
        opt "Any root page changed"
            Txn->>Txn: "persist_catalog()"
        end
    end
    Txn->>ULock: "Release mutex"
    Txn->>Maint: "Release shared (read)"
```

### 5.2 Global lock ordering

All storage and DDL paths obey a strict lock order documented in [`src/btree/mod.rs`](../src/btree/mod.rs) to prevent deadlocks:

```text
Data / maintenance chain:
  Database::checkpoint_gate
    -> TableHandle::index_maintenance_lock   (shared: writers; exclusive: VACUUM prune batches)
      -> TableHandle::unique_lock            (serialized unique check + base write + index insert)
        -> TableHandle::smo_lock             (shared: normal ops; exclusive: PAX split/compaction)
          -> IndexHandle::smo_lock           (shared: normal ops; exclusive: index split/compaction/prune)
            -> BufferPool page latches

DDL chain:
  Database::checkpoint_gate
    -> Database::commit_ddl_gate
      -> Database::catalog_persist_lock
        -> Database::catalog
          -> TableHandle::schema
```

A writer holding `index_maintenance_lock` descends into `catalog_persist_lock` when a root split triggers `persist_catalog()`, while DDL (`create_index`, `drop_index`, `drop_table`) holds `catalog_persist_lock` and descends into SMO locks. This does not form a cycle because every DDL path that touches an SMO lock while it holds `catalog_persist_lock` also holds `checkpoint_gate.write()`, excluding all writers and `VACUUM`. `create_index` fills and checks the index without `catalog_persist_lock`; `rename_table` only takes `checkpoint_gate.read()`, but never acquires `index_maintenance_lock`, `unique_lock`, or any SMO lock.

---

## 6. Unique constraint enforcement under concurrency

Unique constraints (`PRIMARY KEY`, `UNIQUE`, and `CREATE UNIQUE INDEX`) are enforced **immediately on every `INSERT` and `UPDATE`** using Snapshot Isolation plus First-Updater-Wins conflict detection ([`src/db/mod.rs`](../src/db/mod.rs), [`src/btree/mod.rs`](../src/btree/mod.rs), [`src/mvcc/txn.rs`](../src/mvcc/txn.rs)).

### 6.1 Serialization and slot classification

1. **Per-table serialization:** Any `INSERT` or `UPDATE` on a table that has at least one unique index acquires `TableHandle::unique_lock` across uniqueness validation, the PAX base write, and the secondary `index_insert`s. This prevents two concurrent transactions from both passing the uniqueness probe before either inserts its entry into the secondary tree.
2. **SQL `NULL` distinctness:** If `row_key_has_null` is true (any column in the unique index key is `Value::Null`), uniqueness validation is **skipped** — multiple rows with `NULL` in one or more unique key columns are permitted, matching standard SQL `NULLS DISTINCT` semantics. The entry is still inserted into the secondary index under `TAG_NULL` (`0x02`).
3. **Candidate inspection (`check_unique_prefix` -> `check_row_unique_conflict`):**
   - `index_lookup_prefix` returns all candidate `RowId`s whose physical entries begin with `prefix`.
   - For each deduplicated candidate (skipping `exclude_row_id` on `UPDATE` so updating a row does not conflict with itself), `check_row_unique_conflict` descends the clustered B+ tree to the candidate's PAX leaf and inspects **every occupied slot** belonging to that `RowId`.
   - Each slot's `(xmin, xmax)` is classified by `TxnManager::classify_unique_slot(xmin, xmax, &snap)` before comparing its encoded key prefix against `target_prefix`:

| `UniqueSlotState` | When returned by `classify_unique_slot` | Result of `check_unique_prefix` | Error returned to writer |
| :--- | :--- | :--- | :--- |
| `Visible` | Slot is visible in writer's `Snapshot` (committed `<= read_ts` and not deleted in snapshot, or written by writer itself) | `Ok(Some(conflict_rid))` immediately | `Error::UniqueViolation { index, table }` |
| `Concurrent(holder)` | Slot was inserted by another active txn (and not self-deleted), OR committed after `snap.read_ts` (or was active at snapshot start) and not yet committed-deleted | Deferred until loop ends (so a `Visible` conflict takes precedence), then `Err(WriteConflict)` | `Error::WriteConflict { row_id, holder }` |
| `Ignored` | Aborted `xmin`, committed-deleted before conflict, or active txn that deleted its own slot | Continue scanning | None (write allowed if no other slot conflicts) |

Because `Error::UniqueViolation`, `Error::WriteConflict`, and `Error::IndexKeyTooLarge` are checked before modifying storage (and are excluded from `abort_only` in `TxnState::write_row`), catching any of them leaves an explicit transaction active and usable (or cleanly abortable by the caller).

### 6.2 `INSERT ... ON CONFLICT` interaction

For `INSERT ... ON CONFLICT [(cols) | ON CONSTRAINT name] DO NOTHING | DO UPDATE` ([`src/sql/executor.rs`](../src/sql/executor.rs)):
- The executor calls `txn.find_unique_conflict(index_id, &key_vals)` on the target unique index (or across all unique indexes for `ON CONFLICT DO NOTHING` without a target).
- If a **visible** conflicting `RowId` is returned, `DO NOTHING` skips the row and `DO UPDATE` loads the existing row, evaluates the optional `WHERE` filter and `SET` assignments (with `EXCLUDED.*` bound to the proposed row), and calls `txn.update`.
- If a **concurrent** conflict exists (either detected in `find_unique_conflict` or racing between `find_unique_conflict` and `txn.insert`), the statement fails with `Error::WriteConflict` so the application can retry from a fresh snapshot.

---

## 7. `VACUUM` pruning of stale index entries

Because `UPDATE`, `DELETE`, and aborted `UPDATE`s do not remove old entries from secondary indexes, `Database::vacuum(table_id)` ([`src/db/mod.rs`](../src/db/mod.rs)) prunes dead index entries after reclaiming dead PAX versions.

```mermaid
flowchart TD
    V["Database::vacuum(table_id)"] --> P1["Phase 1: vacuum_leaves, in batches\nReclaim PAX slots that no reader sees"]
    P1 --> LOOP["For each secondary index on table"]
    LOOP --> S1["Phase 2a (survey without index_maintenance_lock):\nIndexRangeCursor::next_keys, up to 256 entries"]
    S1 --> S2["For each entry (prefix || row_id):\ncheck row_has_live_key(row_id, prefix)"]
    S2 -- "false (no occupied PAX slot has prefix)" --> CAND["Add to candidates list"]
    S2 -- "true" --> KEEP["Keep entry"]
    CAND --> EXCL["Phase 2b: Acquire TableHandle::index_maintenance_lock.write()"]
    EXCL --> RECHECK["Re-verify row_has_live_key for each entry in batch"]
    RECHECK --> PRUNE["prune_index_entries(dead_keys):\n1. index.smo_lock.write()\n2. delete_key + log WalRecord::IndexDelete\n3. Compact touched leaves with dead_bytes >= page_size / 8"]
    PRUNE --> DROP["Release index_maintenance_lock.write()"]
    DROP --> YIELD["Release checkpoint_gate and sleep for a moment\n(hand off to waiting writers)"]
    YIELD --> NEXT{"More entries?"}
    NEXT -- "Yes" --> S1
    NEXT -- "No" --> DONE["Add count to VacuumStats.index_entries_reclaimed"]
```

### 7.1 Why `row_has_live_key` ignores MVCC visibility

`row_has_live_key` ([`src/btree/mod.rs`](../src/btree/mod.rs)) checks whether `row_id` currently has **any occupied slot** on its PAX leaf whose projected indexed columns encode to `target_prefix` — deliberately ignoring `xmin` and `xmax`. As long as an older snapshot can still see a version (so Phase 1 did not clear its PAX slot), or an uncommitted writer holds an occupied slot with that key, `row_has_live_key` returns `true` and the index entry is preserved. Once Phase 1 clears the dead PAX slot (because all active snapshots are newer than its deletion `commit_ts`), `row_has_live_key` returns `false` and the index entry becomes eligible for pruning.

### 7.2 Preventing the writer-revival race

Without coordination between writers and `VACUUM`, a subtle data-loss race can happen:
1. `VACUUM` checks `row_has_live_key(rid, K)` and observes `false`.
2. A concurrent `UPDATE` updates `rid` back to key `K`, writes the new PAX slot, and calls `index_insert((K, rid))` — which sees the **still-present** stale entry and returns an idempotent no-op.
3. `VACUUM` then deletes `(K, rid)`, permanently losing a live index entry (which MVCC recheck cannot recover and which can even break `UNIQUE` enforcement).

`Database::vacuum` eliminates this race without stalling writers across a full index scan:
- **Phase 2a (Survey):** Reads up to 256 entries and probes `row_has_live_key` **without** holding `index_maintenance_lock`, producing only a hint list of candidate dead keys.
- **Phase 2b (Bounded atomic prune):** Processes these candidates, acquiring `TableHandle::index_maintenance_lock.write()`, **re-checking** `row_has_live_key` under the exclusive lock, calling `prune_index_entries`, and releasing the lock. Then it sleeps for a moment, so queued writers can proceed, and goes on after the last entry it read. The position is a key, so splits in between do not matter.
- **Invariant:** Only `INSERT` and `UPDATE` can flip `row_has_live_key` from `false` to `true`, and both hold `index_maintenance_lock.read()`. `DELETE` (stamps `xmax`), `undo_rows` (clears slots or `xmax`), and base-table `vacuum_table` (clears dead slots or aborted `xmax`) can never introduce a new `(row_id, prefix)` pair, so they need not acquire `index_maintenance_lock`.
- **Leaf compaction threshold:** Inside `prune_index_entries` ([`src/index/mod.rs`](../src/index/mod.rs)), any touched leaf whose `dead_bytes >= page_size / 8` (4,096 B on a 32 KiB page) is immediately compacted via `build_compacted` and logged as a `WalRecord::PageImage`. Smaller amounts of `dead_bytes` remain until either a future vacuum crosses the threshold or an insert hits `PageFull`.
- **Empty leaves** are taken out of the tree, up to 16 adjacent ones with one `WalRecord::IndexTreeUnlink`, and can be used again by any table or index. The leaf after them takes over their keys. The last leaf below an internal page stays, unless all of them are empty. Then the internal page goes too.

---

## 8. Index scans, index-nested-loop joins, and optimizer selection

### 8.1 How the optimizer chooses an `IndexScan`

Access-path extraction runs in Phase 4a of the stratified optimizer (`extract_access_paths` in [`crates/fdb-query/src/sql/opt/access_path.rs`](../crates/fdb-query/src/sql/opt/access_path.rs)) for `SELECT` queries. `UPDATE` and `DELETE` have no such plan, so [`build_mapped_scan_for_dml`](../src/sql/statement_plan.rs) gives their filters to `pick_table_index`, which finds and compares the same indexes.

1. **Exact `_row_id` lookup takes precedence:** If `pushed_filters` contains `_row_id = <const/param>`, `extract_access_paths` suppresses secondary index hints (`index_hint = None`) so target lowering can use the zero-Arrow `PointGet` / `PointUpdate` / `PointDelete` OLTP fast path directly against the clustered B+ tree.
2. **Predicate extraction:** The extractor inspects top-level CNF conjuncts for comparisons between a bare indexed column and a column-free expression (literal, constant expression, or `$n` parameter) whose inferred type is compatible (`mir_expr_compatible_with_index_col`: same type, any numeric-to-numeric pair, or `VarChar` against `Timestamp`).
   - Supported operators: `=`, `<`, `<=`, `>`, `>=` (both `col op expr` and flipped `expr op col`), and non-negated `col BETWEEN low AND high`.
   - Lists of values: `col IN (...)`, `col = ANY(array)`, and `=` or `IN` on the same column joined by `OR`. There is one range of the index for each value.
   - `col IS NULL`, which is one range at the end of the values of the column.
   - `col LIKE pattern` with a `VARCHAR` column: the range of all texts that begin like the pattern does before its first `%` or `_`. A pattern in a parameter is looked at when the statement runs. `ILIKE` and `NOT LIKE` use no index.
   - `(a, b) < (x, y)`, and what the binder makes of it: `a < x OR (a = x AND b < y)`. The range goes up to `a <= x`.
   - Conditions joined by `OR`, if there is an index for each part. See [several indexes](#83-runtime-execution-of-indexscansource).
   - For each column, the first encountered equality, lower bound, and upper bound are recorded, and of several lists the shortest one, unless there is an equality; all original conjuncts remain in `pushed_filters` so residual filtering always enforces the complete predicate set.
3. **Leftmost-prefix matching:** For each index on the table, the optimizer matches a maximal contiguous equality prefix `col_0 = e_0 AND ... AND col_{m-1} = e_{m-1}`, plus optional lower/upper range bounds on the **immediately following** column `col_m` (when `m < index.column_indices.len()`). A list can stand in place of each equality. `space IN (3, 4) AND state = 3` then reads two ranges, and two lists read one for each combination. An index uses no more columns than give 64 ranges (`MAX_KEY_RANGES`), and at most one array.
4. **Cost comparison:** The optimizer estimates how many entries each matching index would visit and compares the cheapest index with a PAX scan of the projected columns. Between indexes, an estimate below one match counts as one, because the table can grow while a prepared statement keeps its plan. An index that matches much of a table that is not resident loses, because it fetches one row at a time. `EXPLAIN` shows both costs. See [SQL_INTERNALS.md](SQL_INTERNALS.md#index-or-pax-scan) for the estimates.
5. **Deterministic ranking (`ScanScore`):** Cost ties, and tables without statistics, use a 7-tuple compared lexicographically (higher wins). All indexes that seem to match at most one row are tied, so a complete unique key always wins:

| Priority | Tuple component | Meaning |
| ---: | :--- | :--- |
| 1 | `u8::from(exact_unique)` | Full equality match on every column of a `PRIMARY KEY` or `UNIQUE` index (`1` beats any non-unique composite index) |
| 2 | columns with `=` | More leading columns with one value, without lists |
| 3 | `u8::from(has_both)` | Both lower and upper range bounds on the next column (`BETWEEN` / closed interval) |
| 4 | `u8::from(has_range)` | At least one range bound (`<`, `<=`, `>`, `>=`) on the next column |
| 5 | `u8::from(idx.unique)` | Unique index preferred over non-unique on a tie |
| 6 | `usize::MAX - idx.column_indices.len()` | Narrower index (fewer total columns) preferred |
| 7 | `u32::MAX - idx.index_id.0` | Older index (lower `IndexId`) breaks final ties deterministically |

### 8.2 Predicates that do *not* use a secondary index

| Pattern | Behavior |
| :--- | :--- |
| `WHERE a = 1 OR b = 2` with an index for `a` only | Needs an index for each part, because the rows of the others are not found otherwise; falls back to `PaxMorselSource` |
| `WHERE col NOT IN (1, 2, 3)`, or `IN` with more than 64 values | Falls back to `PaxMorselSource` |
| `WHERE name LIKE '%foo'`, `ILIKE`, `NOT LIKE` | No common beginning, so the index would be read completely; falls back to `PaxMorselSource` |
| `WHERE LOWER(email) = 'a@b.com'` or `WHERE tier + 1 = 3` | Expressions on columns do not match plain column indexes |
| `WHERE b = 5` on composite index `(a, b)` | Leading column `a` is unconstrained; cannot use index |
| `ORDER BY indexed_col` without `LIMIT` | Reads and sorts the table, because an index fetches each row on its own. With `LIMIT`, an index can give the order, see [SQL_INTERNALS.md](SQL_INTERNALS.md) (section 5.7) |
| `ORDER BY a ASC, b DESC LIMIT 20` on composite index `(a, b)` | The index has the order of `a` only. Rows with the same `a` are sorted |

### 8.3 Runtime execution of `IndexScanSource`

When lowered to `SourceDesc::IndexScan`, `IndexScanSource` ([`src/exec/storage/scan.rs`](../src/exec/storage/scan.rs)) executes as follows:
- **Type coercion of bounds:** `coerce_index_eq_value` and `coerce_index_range_bound` evaluate bound expressions (including `$1` parameters) and map cross-type numeric comparisons onto the column's exact domain via `numeric_comparison_pivot` ([`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)) — for example, `int32_col = 1.5` short-circuits to empty (`Ok(None)`), while `int32_col > 1.5` adjusts the pivot to `> 1` (`Int32(1)`, exclusive). `VarChar` bounds on `Timestamp` columns parse ISO-8601 strings.
- **Several ranges:** [`index_key_ranges`](../src/exec/storage/scan.rs) works out the ranges when the statement runs. It leaves out `NULL`, sorts them, and joins those that are equal or overlap, so that `IN ($1, $2)` returns no row twice. If an array has more than 64 different values, or a value does not fit the column, the scan reads the table instead.
- **Several indexes:** for `a = 1 OR b = 2`, the scan first collects the `RowId`s of all matching entries, sorts them and removes duplicates. Then it reads the rows in the order of the table and checks all conditions. It reads the table instead if it finds more entries than that is worth, or if there is no memory for them. If all parts use the same index, their ranges are joined and read like those of a list.
- **Single-threaded streaming:** `IndexScanSource` inherits `PipelineSource::max_parallelism() == 1` ([`crates/fdb-query/src/exec/pipeline/mod.rs`](../crates/fdb-query/src/exec/pipeline/mod.rs)) and pulls coalesced `ExecBatch`es in ascending index key order via `OwnedTransaction::next_owned_index_rows`.
- **Early stop & cancellation:** Respects `limit_hint` (stopping once enough rows survive residual filters) and `CancelToken`.
- **DML scans:** `ScanUpdate` and `ScanDelete` reuse `SourceDesc::IndexScan` with `serial: true` and `include_row_id: true`, emitting `RETURNING` rows in deterministic index key order.

### 8.4 Index-Nested-Loop Join (`IndexNestedLoopJoin`)

Phase 4b of the optimizer ([`opt/physical/join.rs`](../crates/fdb-query/src/sql/opt/physical/join.rs)) can decide to look up the rows of one side of an equi-join in an index, instead of building a hash table. The planner then adds an `OpDesc::IndexNestedLoopJoin` to the pipeline of the other side:

- **Eligibility:**
  - Optimizer enabled (`optimize_enabled`), at least one non-null-safe equality join key (`!eq_keys.is_empty()` and all `!k.null_safe`), and `kind` in `{Inner, Left, Semi, Anti}`.
  - The inner (probed) side must be a single-consumer `RelNode::Scan` (`ref_counts == 1`).
  - For `Inner` joins, either side can be the probed one. If that is the left one, the join is flipped, so that `right` streams as the outer input.
- **Probe prefix:** `lookup_candidates` combines outer join keys (`eq_keys`) and constant equality predicates from the inner scan's `pushed_filters` into a leading equality prefix on each inner index (requiring at least one column from `eq_keys`). The index with the cheapest lookup wins.
- **Choice:** a lookup is used if it costs less than a hash join and than a lookup in the other direction. The costs are in [Methods of Joins](SQL_INTERNALS.md#56-methods-of-joins-cratesfdb-querysrcsqloptphysical), and `EXPLAIN` prints them. As a rule of thumb, one lookup of a row by its unique key costs as much as reading 100 rows for a hash join. Without statistics for a table, a rule decides, which is also described there.
- **Execution (`IndexNestedLoopJoinOp` in [`src/exec/storage/inlj.rs`](../src/exec/storage/inlj.rs)):**
  - Processes outer batches in tiles of `target_batch_size`, or [smaller ones at first](EXECUTION.md#index-nested-loop-join-indexnestedloopjoinop) below a `LIMIT`, coerces each outer row's probe expressions with `coerce_index_eq_value`, probes `txn.index_scan_range` with exact prefix bounds, deduplicates candidate `RowId`s in `seen_rids`, fetches minimal projected right columns with `txn.get_projected`, and applies `right_filters` plus full `residual_on` (rechecking all `eq_keys` against the MVCC-visible right row).
  - Handles `Inner`, `Left` (NULL-padding unmatched outer rows), `Semi`, and `Anti` (and at the operator level also `Single` and `Mark { is_in: false }`, rejecting `Mark { is_in: true }` and weighted Z-set batches).

### 8.5 Unique keys in optimizer statistics

In [`crates/fdb-query/src/sql/opt/stats.rs`](../crates/fdb-query/src/sql/opt/stats.rs) (`compute_meta`), every `PRIMARY KEY` index and every `UNIQUE` index whose columns are all `NOT NULL` seeds `unique_keys` on `RelNode::Scan` (alongside `_row_id`). Materialized views have no indexes, and get their keys [from their definition](SQL_INTERNALS.md#the-keys-of-a-view). These unique keys propagate through `Filter`, `Project`, and joins to improve filter selectivity and join cardinality estimates (`estimate_filter_selectivity`, `estimate_join_rows`).

### 8.6 Real `EXPLAIN` examples

All plans below were produced by `fdb-sql` against the `users` and `orders` tables from [§1.1](#11-sql-syntax-and-auto-naming).

#### Composite equality prefix + range (`EXPLAIN` and `EXPLAIN LOGICAL`)

```sql
EXPLAIN SELECT id, email FROM users
WHERE country = 'US' AND tier >= 1 AND tier <= 2;
```

```text
IndexScan [table=users, index=idx_users_country_tier, unique=false, eq_prefix=['US'], range=[1,2], projection=[0, 1, 2, 3], row_id=false, filters=[(country = 'US') AND (tier >= 1) AND (tier <= 2)]]
-> Project [cols=2]
```

```sql
EXPLAIN LOGICAL SELECT id, email FROM users
WHERE country = 'US' AND tier >= 1 AND tier <= 2;
```

```text
Output: [c0(id), c1(email)]
n1: Project [exprs=[c0:=c0(id), c1:=c1(email)], est_rows=1.0]
  n0: Scan [table=users, cols=[u0->c0(id), u1->c1(email), u2->c2(country), u3->c3(tier)], index=idx_users_country_tier(eq=1, range=(true,true)), filters=[(c2(country) = 'US') AND (c3(tier) >= 1) AND (c3(tier) <= 2)], est_rows=1.0]
```

(`tier BETWEEN 1 AND 2` produces the same `eq_prefix=['US'], range=[1,2]` index bounds.)

#### Several values of one column

```sql
EXPLAIN SELECT id, email FROM users WHERE country IN ('US', 'DE') AND tier = 2;
```

```text
IndexScan [table=users, index=idx_users_country_tier, unique=false, eq_prefix=[IN ('US', 'DE'), 2], projection=[0, 1, 2, 3], row_id=false, filters=[(country IN ('US', 'DE')) AND (tier = 2)]]
-> Project [cols=2]
```

`country = 'US' OR country = 'DE'` uses the index in the same way. Conditions on different columns read one index each:

```sql
EXPLAIN SELECT id, email FROM users WHERE id = 7 OR email LIKE 'ann%';
```

```text
IndexScan [table=users, index=users_pkey, unique=false, eq_prefix=[7], or index=users_email_key, range=LIKE 'ann%', projection=[0, 1], row_id=false, filters=[((id = 7) OR (email LIKE 'ann%'))]]
```

#### `IndexNestedLoopJoin` on a `PRIMARY KEY` and on a non-unique composite prefix

```sql
-- Selective outer orders -> PK lookup on users
EXPLAIN SELECT o.order_id, u.email, o.amount
FROM orders o JOIN users u ON o.user_id = u.id
WHERE o.status = 'paid';
```

```text
PaxMorselSource [table=orders, projection=[0, 1, 2, 3], row_id=false, filters=[(status = 'paid')]]
-> IndexNestedLoopJoin [Inner, table=users, index=users_pkey, probes=[user_id]]
-> Project [cols=3]
```

```sql
-- IndexScan on selective outer users -> INLJ probing leading prefix of orders_user_id_status_idx
EXPLAIN SELECT u.email, o.order_id
FROM users u JOIN orders o ON u.id = o.user_id
WHERE u.country = 'US';
```

```text
IndexScan [table=users, index=idx_users_country_tier, unique=false, eq_prefix=['US'], projection=[0, 1, 2], row_id=false, filters=[(country = 'US')]]
-> IndexNestedLoopJoin [Inner, table=orders, index=orders_user_id_status_idx, probes=[id]]
-> Project [cols=2]
```

#### Decorrelated `EXISTS` lowered to a `Semi` `IndexNestedLoopJoin`

```sql
EXPLAIN SELECT o.order_id, o.amount
FROM orders o
WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.country = 'US');
```

```text
PaxMorselSource [table=orders, projection=[0, 1, 3], row_id=false]
-> IndexNestedLoopJoin [Semi, table=users, index=users_pkey, probes=[user_id]]
-> Project [cols=2]
```

#### `UPDATE` using `IndexScan`, `_row_id` precedence, `IS NULL`, `LIKE`, and `ORDER BY`

```sql
-- DML using a composite secondary index
EXPLAIN UPDATE users SET tier = 5 WHERE country = 'DE' AND tier = 2;
```

```text
ScanUpdate [table=users, cols=1]
  IndexScan [table=users, index=idx_users_country_tier, unique=false, eq_prefix=['DE', 2], projection=[0, 1, 2, 3], row_id=true, filters=[(country = 'DE') AND (tier = 2)]]
  -> Project [cols=5]
```

```sql
-- Exact _row_id equality suppresses secondary index in favor of PointGet
EXPLAIN SELECT id, email FROM users WHERE _row_id = 1 AND id = 1;
```

```text
PointGet [table=users, row_id=1, projection=[0, 1], filter=(id = 1)]
```

```sql
-- IS NULL and the beginning of a text are ranges of an index
EXPLAIN SELECT id FROM users WHERE email IS NULL;
EXPLAIN SELECT id FROM users WHERE email LIKE 'ann%';
```

```text
IndexScan [table=users, index=users_email_key, unique=true, eq_prefix=[IS NULL], projection=[0, 1], row_id=false, filters=[(email IS NULL)]]
-> Project [cols=1]
```

```text
IndexScan [table=users, index=users_email_key, unique=true, range=LIKE 'ann%', projection=[0, 1], row_id=false, filters=[(email LIKE 'ann%')]]
-> Project [cols=1]
```

```sql
-- IndexScan does not elide ORDER BY: Sort still runs on the pipeline
EXPLAIN SELECT id FROM users WHERE country = 'US' ORDER BY tier;
```

```text
Pipeline #0 [sort_0]:
  IndexScan [table=users, index=idx_users_country_tier, unique=false, eq_prefix=['US'], projection=[0, 2, 3], row_id=false, filters=[(country = 'US')]]
  -> Project [cols=2]
  => Sort [spool=#0, keys=1]
FinalPipeline:
  SpoolSource [spool=#0, ordered=true]
  -> Project [cols=1]
```

---

## 9. WAL logging and crash recovery for indexes

Secondary index mutations are write-ahead logged with CRC32C-checksummed frames in `wal.log` ([`src/wal/record.rs`](../src/wal/record.rs), [`src/wal/recovery.rs`](../src/wal/recovery.rs), [STORAGE_FORMAT.md §7](STORAGE_FORMAT.md#7-write-ahead-log-wallog-framing)).

### 9.1 WAL records for index operations

Every secondary index WAL record is logged under **`TxnId::NONE`** (structural / physiological):

| Record type | Discriminator | Logged when | Recovery action |
| :--- | ---: | :--- | :--- |
| `IndexBuildBegin` | `13` | `begin_index_build` allocates root page (before root `PageImage`) | Advances `next_index_id` watermark; starts `IndexBuildTrace` for orphan cleanup |
| `PageImage` | `5` | New index root page (`begin_index_build`), leaf compaction (`insert_under_smo_write`, `prune_index_entries`), catalog publication | Installed in pass 1 if `page.lsn < frame.lsn`; attributed to owning `(TableId, IndexId)` via `index_page_owner` |
| `IndexInsert` | `9` | Non-splitting `index_insert` on a leaf | Replayed idempotently via `IndexLeafMut::insert_key` in pass 2 if `page.lsn < frame.lsn`. Its [old bytes](TRANSACTIONS.md#a-partly-written-leaf) repair a partly written leaf in pass 1 |
| `IndexInsertMany` | `23` | `index_insert_sorted` during `CREATE INDEX`, for all new entries of a leaf that has room for them | Like `IndexInsert`, for one key after the other |
| `IndexDelete` | `10` | `index_delete` (rollback of inserted row) or `prune_index_entries` (`VACUUM`) | Replayed idempotently via `IndexLeafMut::delete_key` in pass 2 if `page.lsn < frame.lsn`. Its old bytes are used in the same way |
| `IndexTreeUnlink` | `22` | `free_empty_index_leaves` (`VACUUM`) | Page images are replayed in pass 1, and the freed pages go to the free list |
| `FreePages` | `21` | A batch of leaves of a build that was given up, or pages of a long value that could not be written | The pages go to the free list |
| `IndexTreeSplit` | `11` | Multi-level split in `insert_under_smo_write`, or splits of several neighbouring leaves in `index_insert_sorted` | Installs all page images atomically in pass 1; records `(TableId, IndexId) -> new_root` |
| `DropIndex` | `12` | `Database::drop_index`, and the end of a build that was given up | Installs post-drop `CATALOG` image; retires all index pages; skips pre-drop leaf deltas |
| `DropTable` | `8` | `Database::drop_table` | Installs post-drop `CATALOG` image; retires all table + overflow + index pages atomically |

### 9.2 Crash recovery protocol (`src/wal/recovery.rs`)

```mermaid
flowchart TD
    A["Phase 1: Analysis\nScan WAL frames; classify Committed vs Aborted/Uncommitted txns"] --> P1
    P1["Pass 1 (Full Images & Metadata)\nApply PageImage, IndexTreeSplit, DropIndex, DropTable\nTrack IndexBuildTrace(index_id -> pages, max_lsn) and next_index_id"] --> CAT
    CAT["Catalog Reconciliation\nApply index_root_changes to surviving catalog.indexes and pending drops\nONLY if index_page_owner(root) == (table_id, index_id)"] --> P2
    P2["Pass 2 (Leaf Deltas)\nReplay IndexInsert / IndexInsertMany / IndexDelete when page.lsn < frame.lsn\nSkip frames older than DropTable / DropIndex LSN"] --> ORPHAN
    ORPHAN["Interrupted Build Cleanup\nFor any index_id in IndexBuildTrace NOT in surviving_indexes:\nadd all traced pages to retired_pages"] --> FLUSH
    FLUSH["Flush dirty pages to data.pax + recover_free_list\n(skip pages rewritten at a newer LSN)"]
```

Key crash-safety invariants:
1. **Never-reused `IndexId` identities:** `create_index` and `create_table_with_indexes` reserve monotonic `IndexId`s and log `IndexBuildBegin` **before** any index page image is written, and never roll back the reservation on failure. Recovery raises `next_index_id` past every `IndexBuildBegin`, `IndexTreeSplit`, `IndexInsert`, `IndexInsertMany`, `IndexDelete`, `DropIndex`, and surviving catalog entry. Combined with verifying `index_page_owner(root) == (table_id, index_id)` before applying `index_root_changes`, a split record from an abandoned build or dropped index can never redirect a newer index's root pointer.
2. **Automatic reclamation of interrupted builds:** If a crash occurs mid-backfill during `CREATE INDEX` (before the new `CATALOG` page image is logged), `IndexBuildTrace` has attributed every page touched by that build via `IndexBuildBegin`, `PageImage` (`index_page_owner`), `IndexTreeSplit`, and `IndexInsert`/`IndexInsertMany`/`IndexDelete`. Because that `IndexId` is absent from `surviving_indexes`, recovery retires every page in the trace through `recover_free_list` — preventing permanent page leaks. If a checkpoint has started a new log since the build began, the catalog has its root as a pending drop, with later roots from the log. `Database::open` then follows the tree and frees all pages in it.
3. **Logical undo (no physical index undo on crash):** Uncommitted transactions that crashed in flight are marked `Aborted` in `txn_statuses`. Their `IndexInsert` records are still redone physically during Pass 2 (keeping page LSNs consistent), while their PAX rows are invisible to every reader because `xmin` is aborted. Subsequent `VACUUM` prunes those dead index entries cleanly.
4. **Prospective catalog validation:** Before allocating or backfilling pages in `create_index` or `create_table_with_indexes`, `Database` calls `prospective_catalog_page` to verify the serialized `CatalogData` fits within `PageId::CATALOG` (`page_size`), failing deterministically with `Error::PageFull` without publishing partial state.
5. **Failed drop guard (`incomplete_drop`):** If `drop_index` (or `drop_table`) fails after removing the entry from the in-memory catalog and appending the WAL drop record, `catalog.incomplete_drop` remains set and blocks further DDL with `Error::RecoveryRequired` until the database is reopened and recovery finishes free-list reconstruction.
