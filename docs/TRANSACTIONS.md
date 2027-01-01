# Transactions, MVCC, and Durability

`fdb` provides **Snapshot Isolation** with **First-Updater-Wins** conflict detection over append-only in-page MVCC, backed by a double-buffered group-commit Write-Ahead Log (WAL), an Apache Arrow Copy-on-Write (CoW) buffer pool enforcing WAL-before-data, and ARIES-inspired crash recovery integrated with the logical Z-set CDC log.

| Topic | Audience | Key source files |
| --- | --- | --- |
| Transaction handles & read-only lifecycle | Embedders | [db.rs](../src/db/mod.rs), [executor.rs](../src/sql/executor.rs) |
| Snapshot Isolation rules & timelines | Embedders & contributors | [txn.rs](../src/mvcc/txn.rs) |
| In-page MVCC version chains | Contributors | [pax_leaf.rs](../src/page/pax_leaf.rs), [btree/mod.rs](../src/btree/mod.rs) |
| Conflicts, `TxnNeedsAbort`, and rollback | Embedders & contributors | [txn.rs](../src/mvcc/txn.rs), [db.rs](../src/db/mod.rs), [btree/mod.rs](../src/btree/mod.rs) |
| Visibility hint bits & background sweeper | Operators & contributors | [hint_sweeper.rs](../src/mvcc/hint_sweeper.rs), [txn.rs](../src/mvcc/txn.rs) |
| Three-stage commit & group commit WAL | Operators & contributors | [db.rs](../src/db/mod.rs), [manager.rs](../src/wal/manager.rs) |
| Ambiguous & degraded commit outcomes | Embedders & operators | [db.rs](../src/db/mod.rs), [error.rs](../crates/fdb-query/src/error.rs) |
| Crash recovery phases | Operators & contributors | [recovery.rs](../src/wal/recovery.rs), [db.rs](../src/db/mod.rs) |
| Checkpoints, vacuum, and GC horizons | Operators & contributors | [db.rs](../src/db/mod.rs), [btree/mod.rs](../src/btree/mod.rs), [txn.rs](../src/mvcc/txn.rs) |
| Buffer pool CoW, pinning, and WAL-before-data | Contributors | [buffer_pool.rs](../src/storage/buffer_pool.rs), [page/mod.rs](../src/page/mod.rs) |
| Internal latching & lock ordering | Contributors | [btree/mod.rs](../src/btree/mod.rs), [db.rs](../src/db/mod.rs), [manager.rs](../src/wal/manager.rs) |

---

## Choose the right transaction handle

`Database` exposes two transaction handles backed by the same internal `TxnState` ([db.rs](../src/db/mod.rs)). Both take a Snapshot Isolation view on creation, see their own writes, and attempt rollback in `Drop` if left unfinished.

| Capability | `Transaction<'db>` (`Database::begin_txn`) | `OwnedTransaction` (`Database::begin_owned_txn`) |
| --- | --- | --- |
| Ownership | Borrows `&'db Database` | Owns `Arc<Database>` (suitable for sessions, cursors, and structs) |
| Point & scan API | `insert`, `get`, `get_projected`, `update`, `delete`, `pax_cursor`, `scan_arrow`, `scan_arrow_streaming`, `scan_all_arrow`, `index_scan_range`, `index_get`, `find_unique_conflict` | Same public methods plus `db(&self) -> &Arc<Database>` |
| Zero-WAL read-only finish | **Not available** — `abort()` / `Drop` buffers `TxnAbort`; `commit()` logs `TxnCommit` and advances `commit_ts` | `finish_readonly()` removes the transaction from `TxnManager` without writing any WAL frame |
| SQL integration | Not used by `SqlSession` | Used by `SqlSession` for explicit `BEGIN`..`COMMIT`/`ROLLBACK` and wrapped in `ReadOnlyGuard` for autocommit `SELECT` and `SqlBatchStream` |

### Read-only vs. read-write transactions

`fdb` does not distinguish read-only and read-write transactions at `begin()` time—every transaction registers in `TxnManagerState::active` to pin the garbage-collection horizon while it reads. The difference happens at transaction end:

- **Zero-WAL read-only completion:** Call `OwnedTransaction::finish_readonly()` when a transaction performed no mutations. It calls `TxnManager::finish_readonly()` ([txn.rs](../src/mvcc/txn.rs)), which forgets the `TxnId` without appending a WAL record. If any row write was attempted (`!written_rows.is_empty()`), `finish_readonly()` automatically falls back to `abort_internal()`.
- **SQL autocommit reads:** `SqlSession` wraps autocommit queries and `SqlBatchStream` in `ReadOnlyGuard` ([executor.rs](../src/sql/executor.rs)), an RAII guard that guarantees `finish_readonly()` runs on normal completion, error, cancellation, or early drop.
- **Read-write commits:** Calling `commit()` always runs the commit pipeline (`WalRecord::TxnCommit` + monotonic `commit_ts` reservation), even if zero rows were modified.
- **Explicit SQL transactions:** `BEGIN` starts an `OwnedTransaction`; `COMMIT` calls `commit()`; `ROLLBACK` calls `abort()`. Nested `BEGIN` is rejected with `Error::SqlExec`.

### Rust example: borrowed write, conflict retry, and zero-WAL read

```rust
use std::sync::Arc;

use fdb::{ColumnDef, DataType, Database, DbConfig, Error, Value};

fn run_example(dir: &std::path::Path) -> fdb::Result<()> {
    let db = Arc::new(Database::open(dir, DbConfig::default())?);
    let accounts = db.create_table(
        "accounts",
        vec![
            ColumnDef::new("owner", DataType::VarChar, false),
            ColumnDef::new("balance", DataType::Int64, false),
        ],
    )?;

    // Borrowed read-write transaction.
    let mut w = db.begin_txn();
    let alice = w.insert(accounts, vec![Value::VarChar("alice".into()), Value::Int64(500)])?;
    let commit_ts = w.commit()?;

    // Owned read-only transaction finished without writing a WAL frame.
    let r = db.begin_owned_txn();
    assert!(r.read_ts() >= commit_ts);
    let row = r.get(accounts, alice)?.expect("row visible");
    assert_eq!(row.values[1], Value::Int64(500));
    r.finish_readonly()?;

    // Retry pattern for First-Updater-Wins write-write conflicts.
    loop {
        let mut txn = db.begin_txn();
        let Some(current) = txn.get(accounts, alice)? else {
            txn.abort()?;
            break;
        };
        let Value::Int64(bal) = current.values[1] else {
            unreachable!()
        };
        match txn.update(accounts, alice, &[(1, Value::Int64(bal - 50))]) {
            Ok(true) => {
                txn.commit()?;
                break;
            }
            Ok(false) => {
                txn.abort()?;
                break;
            }
            Err(Error::WriteConflict { .. }) => {
                txn.abort()?;
                continue;
            }
            Err(err) => {
                let _ = txn.abort();
                return Err(err);
            }
        }
    }
    Ok(())
}
```

### SQL example: explicit transactions, rollback, vacuum, and checkpoint

```sql
CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL);

BEGIN;
INSERT INTO accounts VALUES (1, 500), (2, 300);
UPDATE accounts SET balance = balance - 100 WHERE id = 1;
UPDATE accounts SET balance = balance + 100 WHERE id = 2;
COMMIT;

SELECT id, balance FROM accounts ORDER BY id;
-- (1, 400), (2, 400)

BEGIN;
UPDATE accounts SET balance = 0 WHERE id = 1;
ROLLBACK;

SELECT id, balance FROM accounts ORDER BY id;
-- (1, 400), (2, 400)

VACUUM accounts;
CHECKPOINT;
```

---

## Session temporary tables

A `SqlSession` uses a local MVCC snapshot and a DDL undo journal alongside its ordinary transaction. Temporary writes share the row and index mutation code. A temporary-only commit or abort changes local transaction status without producing WAL, CDC or checkpoint state. The spill file is disposable even after commit.

- `CREATE TEMP TABLE`, temporary CTAS, `DROP TABLE`, `TRUNCATE`, `ALTER TABLE ... RENAME TO` and index creation or removal on temporary tables may run inside `BEGIN`. A truncate installs fresh empty roots under the same logical IDs. The journal keeps only a table's tree from before the transaction, until the transaction ends. A tree created and then replaced or dropped within the same transaction is freed at once, so a loop of `TRUNCATE` and `INSERT` keeps at most two trees per table.
- On rollback the journal restores names, versions, indexes and roots in reverse order. Then the engine undoes row versions and index insertions on the restored trees. Failed autocommit writes roll back immediately. A partial write in an explicit transaction requires `ROLLBACK`.
- Ending a transaction runs every step even when one fails. The catalog changes cannot fail, so every table is restored. If freeing a retired tree or undoing a temporary row fails, `ROLLBACK` reports the first error, and the permanent side is still aborted. After a permanent commit, a temporary cleanup failure is not reported, because the commit is durable and a client must not retry it. A tree that could not be freed because it was still pinned, or whose pages could not be listed, is retried when a later transaction of the session ends. Any other free failure leaves pages allocated until the session file closes.
- Commit stages `ON COMMIT DELETE ROWS` and `ON COMMIT DROP` before publishing permanent writes, so a failed allocation can still abort the transaction. `PRESERVE ROWS` is the default. After commit, retired pages return to the session free list. The [spill budget](CONFIGURATION.md#executionconfig-vectorized-execution-and-spilling) includes those pages until the file closes.

## Snapshot Isolation and visibility rules

`TxnManager` ([txn.rs](../src/mvcc/txn.rs)) tracks transaction lifecycle states (`TxnStatus::Active`, `TxnStatus::Committed { commit_ts, commit_lsn }`, `TxnStatus::Aborted`, and `TxnStatus::Settled` for those that everybody sees) and issues a `Snapshot` at `TxnManager::begin()`:

```rust
pub struct Snapshot {
    pub own_txn_id: TxnId,
    pub read_ts: u64,
    pub all_visible_ts: u64,
    pub active_txns: HashSet<TxnId>,
}
```

| Field | How `TxnManager::begin()` computes it | Purpose |
| --- | --- | --- |
| `own_txn_id` | Monotonic `next_txn_id` (`TxnId(1)` and up; `TxnId::NONE = TxnId(0)`) | Identifies the transaction's own uncommitted inserts and deletes |
| `read_ts` | `published_commit_ts` (highest contiguously published `commit_ts`) | Anchors snapshot visibility to a hole-free commit prefix |
| `all_visible_ts` | `min(read_ts, min(committing.values()) - 1)` (or `read_ts` if `committing` is empty) | Upper bound on `page.max_commit_ts` guaranteeing no `active_txns` member can commit at or below this timestamp; guards the all-visible fast path |
| `active_txns` | Snapshot of all `TxnId` keys currently in `TxnManagerState::active` (excluding `own_txn_id`) | Excludes concurrent in-flight transactions even if they later commit |

### Exact visibility rules (`is_visible_locked`)

An occupied PAX slot carrying `(xmin, xmax)` is visible to `snap` if and only if **both** conditions hold ([txn.rs](../src/mvcc/txn.rs)):

1. **Visibly created (`xmin`):**
   - `snap.own_txn_id != TxnId::NONE && xmin == snap.own_txn_id` (own insert is immediately visible), **OR**
   - `xmin` is **not** in `snap.active_txns` **AND** `status(xmin)` is `Settled`, or `Committed { commit_ts, .. }` with `commit_ts <= snap.read_ts`.
2. **Not visibly deleted (`xmax`):**
   - `xmax == TxnId::NONE` (never deleted), **OR**
   - `xmax != snap.own_txn_id` (own delete immediately hides the version) **AND** one of:
     - `xmax` is in `snap.active_txns`,
     - `status(xmax)` is `Active` or `Aborted`,
     - `status(xmax) == Committed { commit_ts, .. }` with `commit_ts > snap.read_ts`.

Because `read_ts` is anchored to `published_commit_ts` and commits publish in strict `commit_ts` order, every transaction in `snap.active_txns` either aborts or eventually commits with `commit_ts > snap.read_ts`.

### How transactions are forgotten

A database can have had millions of transactions, and almost all of them committed long ago. One number stands for them, `settled_before`: **every transaction before it has committed and is visible to everybody, unless it is listed.** `TxnManager` asks [outcomes.rs](../src/mvcc/outcomes.rs), which keeps the list to itself, so no other code can take a missing entry for something else.

A checkpoint moves `settled_before` forward and removes the entries of committed transactions before it. It stops at the first transaction that

- is active, or whose [outcome is unknown](#errorcommitoutcomeunknown),
- was committed after the oldest state that is still being read.

Opening the database does the same. Afterwards usually nothing is left, so neither the log nor the memory nor the time to open a database depends on how many transactions there were.

**A transaction that was rolled back stays listed as long as somebody could find one of its row versions.** Otherwise they would count as committed.

| How it ended | When it is forgotten |
| --- | --- |
| The rollback has removed all its versions | At the first checkpoint without a transaction that is older than the end of the rollback. Until then, a reader can have a copy of a page |
| A crash, or a rollback that failed halfway | After a vacuum of every table that began later, without a restart in between, and then as above. Checkpoints take care of the system tables, and new tables need no vacuum |

- **When a settled transaction has committed** is forgotten, but not later than `settled_ts`, which no reader precedes. Where a page needs a limit, such as `max_commit_ts`, it gets this one or keeps a lower one of its own.
- **Debug builds check this.** They remember all transactions that did not commit, and panic if one of them is taken for settled.

### Prefix-consistent visibility under group commit

Under concurrent group commit, transactions reserve monotonic `commit_ts` values in Stage 1 (`TxnManager::reserve_commit_ts`), flush WAL concurrently in Stage 2, and resolve in strict `commit_ts` order in Stage 3 (`TxnManager::publish_commit` / `abort_committing`). `TxnManagerState` maintains two cursors:

- `publish_cursor`: highest `commit_ts` slot contiguously resolved (either committed or failed/aborted in Stage 3). `resolve_commit_slot` asserts `commit_ts == publish_cursor + 1`.
- `published_commit_ts`: highest **actually committed** `commit_ts` at or below `publish_cursor`. When a committing transaction fails WAL I/O and resolves via `abort_committing`, `publish_cursor` advances past the failed slot without advancing `published_commit_ts`.

Anchoring `begin()` to `published_commit_ts` prevents visibility holes—a new reader never observes `commit_ts = 12` before `commit_ts = 11` has published.

### Worked timeline examples

#### Example 1: Snapshot Isolation with concurrent reads, inserts, updates, and aborts

Assume `row 1` exists at `val = 10` (`xmin = T1`, committed at `ts = 1`).

| Step | Actor | Operation | Page slot state `(row_id, xmin, xmax, val)` | `published_commit_ts` | Visible to `T2` (`read_ts=1`, `active={}`) | Visible to `T4` (`read_ts=1`, `active={T2,T3}`) |
| --- | --- | --- | --- | :---: | --- | --- |
| 1 | `T2` | `begin()` | `s0: (1, T1, 0, 10)` | 1 | `row 1 = 10` | — |
| 2 | `T3` | `begin()` (`read_ts=1`, `active={T2}`) | `s0: (1, T1, 0, 10)` | 1 | `row 1 = 10` | — |
| 3 | `T3` | `update(row 1 -> 20)` | `s0: (1, T1, T3, 10)`, `s1: (1, T3, 0, 20)` | 1 | `row 1 = 10` (`T3` active) | — |
| 4 | `T4` | `begin()` (`read_ts=1`, `active={T2,T3}`) | `s0: (1, T1, T3, 10)`, `s1: (1, T3, 0, 20)` | 1 | `row 1 = 10` | `row 1 = 10` (`T3` in `active_txns`) |
| 5 | `T3` | `commit()` -> `ts = 2` | `s0: (1, T1, T3, 10)`, `s1: (1, T3, 0, 20)` | 2 | `row 1 = 10` (`ts 2 > read_ts 1`) | `row 1 = 10` (`T3` in `active_txns` and `ts 2 > 1`) |
| 6 | `T5` | `begin()` (`read_ts=2`, `active={T2,T4}`) | `s0: (1, T1, T3, 10)`, `s1: (1, T3, 0, 20)` | 2 | `row 1 = 10` | `row 1 = 10` (`T5` sees `row 1 = 20`) |
| 7 | `T2` | `insert(row 2 = 99)` | `+ s2: (2, T2, 0, 99)` | 2 | `row 1 = 10`, `row 2 = 99` (own write) | `row 1 = 10` (`T2` active) |
| 8 | `T2` | `abort()` | `s2` cleared by `undo_rows` | 2 | ended | `row 1 = 10` |

#### Example 2: First-Updater-Wins conflict vs. Snapshot Isolation write skew

Assume `row 1 = 100` (`T1`, `ts=1`) and `row 2 = 100` (`T1`, `ts=1`), with an application invariant `row 1 + row 2 >= 100`.

| Step | Actor | Operation | Outcome | Why |
| --- | --- | --- | --- | --- |
| 1 | `T2`, `T3` | Both `begin()` (`read_ts=1`) | Both see `row 1 = 100, row 2 = 100` | Same published frontier |
| 2 | `T2` | `update(row 1 -> 0)` | `Ok(true)` | Sets `s0.xmax = T2`, appends new slot for `row 1` |
| 3 | `T3` | `update(row 1 -> 50)` | `Err(WriteConflict { row_id: 1, holder: T2 })` | `check_modifiable` sees `s0.xmax = T2` (`Active`) |
| 4 | `T3` | `update(row 2 -> 0)` | `Ok(true)` | Disjoint row; no `xmax` conflict on `row 2` |
| 5 | `T2`, `T3` | Both `commit()` | `T2` commits `ts=2`, `T3` commits `ts=3` | **Write skew:** Snapshot Isolation does not track read sets; both commit with `row 1 + row 2 = 0` |

> [!NOTE]
> `fdb` implements **Snapshot Isolation**, not Serializable Snapshot Isolation (SSI). Disjoint writes that depend on each other's read sets can commit concurrently (write skew). Applications requiring cross-row serialization must coordinate updates on a shared row or unique key, or serialize at the application layer.

#### Example 3: Out-of-order group-commit completion (prefix consistency)

Assume `published_commit_ts = 9`, `publish_cursor = 9`. `T10` and `T11` call `commit()` concurrently.

| Step | Event | `committing` | `publish_cursor` | `published_commit_ts` | New `T12::begin()` snapshot |
| --- | --- | --- | :---: | :---: | --- |
| 1 | `T10` reserves `commit_ts = 10` (Stage 1) | `{T10: 10}` | 9 | 9 | `read_ts = 9`, `all_visible_ts = 9` |
| 2 | `T11` reserves `commit_ts = 11` (Stage 1) | `{T10: 10, T11: 11}` | 9 | 9 | `read_ts = 9`, `all_visible_ts = 9` |
| 3 | `T11` finishes WAL sync first, enters Stage 3 | `{T10: 10, T11: 11}` | 9 | 9 | `T11` blocks on `commit_publish_cv` (`next_publish_ts = 10 < 11`) |
| 4 | `T10` WAL sync fails -> `abort_committing(T10, 10)` | `{T11: 11}` | 10 | 9 | `read_ts = 9` (no advance on failed slot) |
| 5 | `T11` wakes, runs `publish_commit(T11, 11)` | `{}` | 11 | 11 | `T13::begin()` gets `read_ts = 11`, `all_visible_ts = 11` |

### Historical snapshots (`TxnManager::snapshot_at`)

Exceptional gated reseeds use `TxnManager::snapshot_at(at_ts)`. Ordinary view creation opens a read-only transaction with `TxnManager::begin`. Its internal pin holds the GC horizon while the scan runs outside the commit gate.

```rust
Snapshot {
    own_txn_id: TxnId::NONE,
    read_ts: at_ts,
    all_visible_ts: at_ts,
    active_txns: HashSet::new(),
}
```

Calling `snapshot_at` alone does not register anything in `TxnManager`—versions already reclaimed by vacuum before the scan begins cannot be recovered. However, when `PaxRangeCursor::with_sweeper` ([exec/cursor.rs](../src/exec/cursor.rs)) opens a cursor using a snapshot with `own_txn_id == TxnId::NONE`, it acquires `table.smo_lock.read()` and calls `TxnManager::retain_history(snap.read_ts)`, inserting `read_ts` into `TxnManagerState::retained_history` until the cursor finishes or drops. That `HistoryRead` RAII guard prevents vacuum or inline compaction from reclaiming versions or overflow chains *between chunks* of the historical scan.

---

## Version chains inside PAX leaves

`fdb` stores all MVCC versions directly inside mutable PAX leaf pages ([pax_leaf.rs](../src/page/pax_leaf.rs)) with **no** out-of-page undo log or version-chain pointer indirection. Every leaf stores three 16-byte-aligned system arrays of length `slot_capacity` (`N`), plus bitmaps and header counters:

| Field / array | Location in `PaxLeaf` | Role in MVCC |
| --- | --- | --- |
| `occupancy_bitmap` | Packed `[u64; ceil(N/64)]` | Marks occupied version slots; free slots found in `O(1)` via `(!word).trailing_zeros()` |
| `xmin_hint_bitmap` | Packed `[u64; ceil(N/64)]` | Bit `s = 1` means `xmin[s]` is known committed (stamped by hint sweeper / vacuum / compaction) |
| `xmax_hint_bitmap` | Packed `[u64; ceil(N/64)]` | Reserved in the page layout and cleared on slot mutations; currently **not** stamped or read by visibility checks |
| `row_ids` | `[u64; N]` | Clustered `RowId` of each slot; **unsorted** within the leaf |
| `xmin` | `[u64; N]` | Creating `TxnId` |
| `xmax` | `[u64; N]` | Deleting or superseding `TxnId` (`0` = live / not deleted) |
| `active_delete_count` | Leaf header (`u32`) | Count of occupied slots with `xmax != 0`; must be `0` for the all-visible fast path |
| `max_commit_ts` | Leaf header (`u64`) | Upper bound on `commit_ts` among committed hinted slots on this page |

### Unsorted slots and single-pass version discovery

Because slots inside a PAX leaf are unsorted, inserting a row avoids shifting `K + 3` column arrays. Multiple MVCC versions of the same `RowId` simply occupy different slots on the **same** PAX leaf page. Point lookups (`point_get_with_sweeper`), updates (`update_row`), deletes (`delete_row`), and unique checks (`check_row_unique_conflict`) call `PaxLeafRef::find_slots_for_row_id` ([pax_leaf.rs](../src/page/pax_leaf.rs)), which scans the contiguous `row_ids` array in one pass and returns every occupied slot index matching the target `RowId`, then filters them via `TxnManager::is_visible` or `check_modifiable`.

### Mutation paths

| Operation | Condition | Page mutation | WAL record(s) |
| --- | --- | --- | --- |
| **Insert** ([btree/mod.rs](../src/btree/mod.rs)) | No overflow values | Allocates free slot, sets `xmin = own_txn_id, xmax = 0` | `InsertSlot { table_id, page_id, slot, row_id, values }` |
| **Insert with overflow** | Any varlen column that [does not stay in the leaf](STORAGE_FORMAT.md#35-free-space--variable-length-heap) | Writes overflow chain (`PageImage` per overflow page), inserts leaf slot | `InsertSlot { values: [] }` (undo anchor with `txn_id`) + `PageImage(leaf)` |
| **Same-txn update** (Fast path A) | `xmin == own_txn_id && xmax == 0`, no overflow in new row, fits in local heap | `PaxLeafMut::update_in_place` overwrites changed columns in the same slot (old heap bytes counted in `heap_dead_bytes`) | `UpdateColumns { table_id, page_id, slot, updates }` |
| **Cross-txn update** (Fast path B) | Different `xmin` (or same-txn that needs overflow/space) and new version fits on same leaf | Under one exclusive leaf latch: `mark_deleted(old_slot, own_txn_id)` then `insert_row` into a free slot on the same leaf | `MarkDeleted` + `InsertSlot` (or anchor + `PageImage` if overflow) |
| **Cross-txn update** (Slow path) | Leaf full after `MarkDeleted` | Drops shared SMO lock, upgrades to `smo_lock.write()`, runs inline vacuum/compaction or leaf split via `insert_row` | `MarkDeleted`, then `LeafCompaction` / `TreeSplit`, then `InsertSlot` |
| **Logical delete** | Visible, uncontested slot | `PaxLeafMut::mark_deleted(slot, own_txn_id)`; column values stay untouched | `MarkDeleted { table_id, page_id, slot, xmax }` |

### Version co-location and `Error::PageVersionChainFull`

Every PAX leaf carries half-open `RowId` fence keys `[min_key, max_key)`. When a leaf splits (`PaxLeafRef::split` in [pax_leaf.rs](../src/page/pax_leaf.rs)), occupied slots are grouped by `RowId` in a `BTreeMap<RowId, Vec<u16>>` before choosing a split point (80/20 right-biased for sequential inserts if the page has at least four rows, or 50/50 byte-weighted otherwise). If less than four rows fill the page and the new one comes after them, they all stay, and the new row gets an empty page. So does a row next to a page that one other row fills. Consequently, **all MVCC versions of a `RowId` always stay together on the same leaf page**—point lookups never need to chase versions across sibling pages.

This invariant has one hard boundary: if a leaf is full of versions of the `RowId` that is written, and somebody can still see them, `PaxLeafRef::split` cannot partition them across two leaves and returns `Error::PageVersionChainFull { page_id, row_id }`.

How often the row changes does not matter. Each open transaction or query needs one version of the row at most, and those that began between the same two changes need the same one. All others are [dead](#which-versions-are-dead) and make room for the next change. So the limit is **the number of open queries that each see a different version of the same row**, and the length of the versions. A page of 32 KiB holds about 800 versions of a row with two numbers, and 230 with a text of 50 bytes added. Ending some of the queries resolves the condition. A transaction that itself changes the row again and again needs no further versions, unless the row has overflow values or no longer fits its slot.

### Secondary indexes and MVCC

Secondary B+ tree indexes ([index/mod.rs](../src/index/mod.rs)) map order-preserving `(indexed_cols || RowId)` keys to stable `RowId`s without storing `xmin`/`xmax` in index leaves:

- Moving a slot during PAX compaction or leaf split never changes `RowId`, so secondary indexes need zero updates.
- `TxnState::update` compares encoded old and new index key prefixes and skips `index_insert` for any index whose indexed columns did not change (HOT-like skip).
- `TxnState::delete` does not remove secondary index entries (old snapshots may still need to find the row); stale entries are pruned later by `Database::vacuum()`.
- Index reads always re-fetch the base PAX row via `point_get_with_sweeper` and verify both MVCC visibility and key-column equality against the index key. See [INDEXES.md](INDEXES.md) for details.

---

## Write conflicts, abort-only state, and rollback

### First-Updater-Wins conflict detection

Before `update_row` or `delete_row` mutates a slot, `TxnManager::check_modifiable` ([txn.rs](../src/mvcc/txn.rs)) evaluates `(xmin, xmax)` against the writer's snapshot under the leaf's exclusive write latch:

| Slot state | `check_modifiable` result | Meaning |
| --- | --- | --- |
| Not visible to `snap` | `Ok(false)` | Skip slot (another version or non-existent row) |
| Visible and `xmax == TxnId::NONE` | `Ok(true)` | Modifiable |
| Visible and `xmax == own_txn_id` | `Ok(false)` | Already deleted by this transaction |
| Visible and `status(xmax)` is `Aborted` or absent | `Ok(true)` | Previous deleter aborted; slot is modifiable |
| Visible and `status(xmax)` is `Active` | `Err(Error::WriteConflict { row_id, holder: xmax })` | Another live transaction already locked this row by writing `xmax` |
| Visible and `status(xmax)` is `Committed { commit_ts }` with `commit_ts > snap.read_ts` | `Err(Error::WriteConflict { row_id, holder: xmax })` | A newer committed version superseded the row since `snap` began |

There are **no** blocking row locks and no lock-wait deadlocks—conflicting writers fail immediately with `Error::WriteConflict`.

### Unique-index conflicts

For tables with `UNIQUE` or `PRIMARY KEY` indexes, `TxnState::insert` and `TxnState::update` hold `TableHandle::unique_lock` and check candidate `RowId`s via `TxnManager::classify_unique_slot` ([txn.rs](../src/mvcc/txn.rs)):

- **`UniqueSlotState::Visible`** -> `Err(Error::UniqueViolation { index, table })` (a live row in the caller's snapshot already holds the key; SQL `ON CONFLICT` can handle this).
- **`UniqueSlotState::Concurrent(holder)`** -> `Err(Error::WriteConflict { row_id, holder })` (another active transaction or a commit newer than `snap.read_ts` holds an un-deleted or uncommitted-delete version with that key).
- **`UniqueSlotState::Ignored`** -> no conflict (aborted, visibly deleted, or committed-and-committed-deleted slot).

Note that `NULL` key components do not conflict under SQL unique semantics (`row_key_has_null` skips the uniqueness check).

### Recoverable errors vs. `TxnNeedsAbort`

`TxnState` maintains an `abort_only: bool` flag ([db.rs](../src/db/mod.rs)). Once set, `TxnState::ensure_active()` rejects every subsequent read, write, scan, or `commit()` with `Error::TxnNeedsAbort(txn_id)`. In an explicit SQL transaction, `execute_plan` ([executor.rs](../src/sql/executor.rs)) calls `txn.ensure_active()?` before every statement **except** `ROLLBACK`, so the only legal exit is `ROLLBACK` (or `abort()` / dropping the handle in Rust).

| Trigger | Where | Sets `abort_only`? | Why |
| --- | --- | :---: | --- |
| `WriteConflict`, `UniqueViolation`, `InvalidSchema`, `TypeMismatch`, `NotNullViolation`, `IndexKeyTooLarge` on a single Rust `insert`/`update`/`delete` | `TxnState::write_row` | **No** | Error occurred cleanly before mutating storage (or before `MarkDeleted` on conflict) |
| Operational error inside `TxnState::write_row` (e.g., `Io`, `BufferPoolFull`, `PageVersionChainFull`, `CorruptPage`) | `TxnState::write_row` | **Yes** | Multi-step write (e.g., `MarkDeleted` succeeded before `insert_row` failed, or base insert succeeded before secondary `index_insert` failed) may be partially applied |
| Exceeding `cdc.max_txn_delta_rows` or `cdc.max_txn_delta_bytes` | `TxnState::push_delta` | **Yes** | Base row was already mutated and an `UPDATE` pushes a `(-1, +1)` delta pair that cannot be half-recorded |
| Consumer registered after transaction dropped its deltas (`Error::CdcConsumerRaced`) | `TxnState::commit` | **Yes** | Transaction cannot emit a complete CDC frame; must abort and retry |
| **Any** error (including `WriteConflict` or `UniqueViolation`) mid-way through a multi-row SQL DML statement in an explicit `BEGIN` block | `OwnedTransaction::write_statement` | **Yes** (if `delta_rows` changed before the error) | Prevents committing a half-applied SQL `INSERT`/`UPDATE`/`DELETE` statement |

### Explicit rollback vs. crash-recovery undo

- **Explicit rollback (`abort()`, SQL `ROLLBACK`, or `Drop` when `!finished`):**
  1. `TxnState::abort_internal` acquires `checkpoint_gate.read()`.
  2. Calls `TxnManager::abort(txn_id, &db.wal)`, marking `TxnStatus::Aborted` in memory and buffering `WalRecord::TxnAbort` (note: not fsynced immediately unless auto-spill or a later flush runs).
  3. Calls `btree::undo_rows` ([btree/mod.rs](../src/btree/mod.rs)) with the `written_rows` of each table. For each leaf that has some of them, it takes `table.smo_lock.write()`, locates the leaf by `RowId` (safe even if splits/compactions moved the slot!), stages a copy of the page, calls `clear_slot` for slots with `xmin == txn_id` and `clear_xmax` for slots with `xmax == txn_id`, and publishes via `publish_compacted_leaf` (`WalRecord::LeafCompaction`, retiring any freed overflow chains and bumping `smo_epoch`).
  4. Iterates `written_index_entries` and calls `index_delete_all`, which visits each index leaf once, for entries belonging to `inserted_rows` (entries from updated existing rows are left for vacuum because another version may still share the key).
  5. If all versions are gone, the next checkpoint can [forget](#how-transactions-are-forgotten) the transaction.
- **Crash recovery undo:** Logical only—aborted transactions remain `RecoveredTxnStatus::Aborted` in `TxnManager` so their inserts are invisible and their deletes are ignored until vacuum/compaction reclaims the slots. They stay listed until [every table was vacuumed](#how-transactions-are-forgotten).

---

## Visibility hint bits and the hint sweeper

Asking for the status of the creator of every slot on every scanned page acquires `TxnManager::state.read()` and performs a `HashMap` lookup per occupied slot. Hint bits eliminate that work on stable leaves.

### The `O(N/64)` all-visible fast path

`TxnManager::build_visibility(leaf, snap)` ([txn.rs](../src/mvcc/txn.rs)) takes a lock-free fast path whenever **all four** conditions hold (or when `occupied_count() == 0`):

1. `leaf.active_delete_count() == 0` (no slot on the page has a nonzero `xmax`),
2. `leaf.max_commit_ts() > 0`,
3. `leaf.max_commit_ts() <= snap.all_visible_ts` (guarantees no transaction in `snap.active_txns` or `committing` can commit at or below `max_commit_ts`),
4. `leaf.all_occupied_xmin_hinted()` (every occupied bit in `occupancy_bitmap` also has its bit set in `xmin_hint_bitmap`, checked in `N/64` word operations).

When all four hold, `build_visibility` copies `occupancy_bitmap` directly as the visibility mask without locking `TxnManager` and increments `visibility_fast_path_hits`. Otherwise it takes `TxnManager::state.read()` once for the whole page, evaluates `is_visible_locked` per occupied slot, increments `visibility_slow_path_scans`, and sets `VisibilityMask::has_unhinted_committed = true` if `active_delete_count == 0` and it observed at least one committed slot missing a hint (or `max_commit_ts == 0`).

### Four hint-stamping paths

```mermaid
flowchart TD
    Commit["Commit Stage 3 or rollback finishes"] -->|"enqueue written_leaf_pages"| Queue["CandidateQueue (dedup FIFO, bounded)"]
    PointGet["OLTP point_get sees unhinted committed slot"] -->|"on_point_read_unhinted_leaf"| Queue
    Scan["Arrow scan finishes leaf and drops Buffer"] -->|"has_unhinted_committed?"| QuietTry{"quiet_read_stamping enabled?"}
    QuietTry -->|"yes: try_stamp_page_if_quiet"| QuietRes{"StampOutcome"}
    QuietRes -->|"Stamped / NoOp"| Done["Leaf ready for O(N/64) fast path"]
    QuietRes -->|"Busy (pinned / shared / checkpoint)"| Queue
    QuietTry -->|"no"| Queue

    Queue --> Worker["Background thread: fdb-hint-sweeper"]
    Timer["Every sweep_interval_ms until all resident pages have nothing to do"] -->|"sample_resident_leaf_pages (clock cursor)"| Worker
    Worker -->|"try_stamp_page_if_quiet (zero-CoW, zero-WAL)"| Done

    Vacuum["Database::vacuum / inline compaction"] -->|"plan_hint_stamps_exact (tightens max_commit_ts)"| Done
    Explicit["Database::sweep_hints / sweep_all_hints"] -->|"blocking fetch_write + plan_hint_stamps"| Done
```

1. **Quiet-read inline stamping (`HintSweeper::on_quiet_scan_leaf`):** After an Arrow scan drops its `arrow_buffer::Buffer` snapshot of a leaf whose `VisibilityMask::has_unhinted_committed` was `true`, it attempts a non-blocking, zero-CoW stamp if `quiet_read_stamping` is enabled. If the page is busy (pinned, shared with another scan, or checkpoint is running), it enqueues the `PageId` for the background thread instead.
2. **Background sweeper thread (`fdb-hint-sweeper`, [hint_sweeper.rs](../src/mvcc/hint_sweeper.rs)):**
   - Wakes when the deduplicated `CandidateQueue` transitions from empty to non-empty (fed by the `written_leaf_pages` of commits and rollbacks, OLTP `point_get` unhinted hits, and busy quiet scans), draining up to `batch_pages_per_tick` candidates per loop.
   - Independently runs a resident buffer-pool clock sweep (`BufferPool::sample_resident_leaf_pages`) every `sweep_interval_ms`, even under continuous queue traffic, recovering busy/overflowed candidates and rows migrated to sibling leaves by splits before their creator committed. It never reads evicted pages from disk.
   - Waits without a time limit once the clock sweep has looked at every frame in a row and found nothing to do, so an idle database causes no wakeups. A page that was busy counts as something to do. Every report of a page starts a new sweep of all frames, also if the queue is full and drops the page. A page that is read from disk without its hints is only noticed if the read reports it, as scans and point reads do, or with the next commit.
   - Stops cleanly in `HintSweeper::drop` (dropped first inside `Database`, before `BufferPool` and `DiskManager`).
3. **Vacuum and inline compaction ([btree/mod.rs](../src/btree/mod.rs)):** While holding `smo_lock.write()` and the leaf's exclusive latch, compaction runs `TxnManager::plan_hint_stamps_exact` across all surviving slots (which can also **tighten** `max_commit_ts` downward after newer dead versions are removed) and clears aborted `xmax` marks so `active_delete_count` can return to `0`. Leaves that need no compaction during `vacuum` still get in-place `plan_hint_stamps` + `bump_wal_lsn`.
4. **Explicit synchronous sweep (`Database::sweep_hints` / `sweep_all_hints`):** Walks every leaf under `smo_lock.read()`, takes blocking `fetch_write`, stamps `plan_hint_stamps`, and advances `bump_wal_lsn` without writing WAL records.

### Zero-WAL and zero-CoW safety invariants

Hint stamping writes **no WAL records** and triggers **zero Arrow CoW clones** on the quiet/background paths:

- **Checkpoint/DDL exclusion:** `try_stamp_page_if_quiet` takes `checkpoint_gate.try_read()`, skipping immediately (`StampOutcome::Busy`) if a checkpoint or `DROP` is active.
- **Unpinned, leaf-only, non-blocking acquisition:** `BufferPool::with_quiet_leaf_for_hint` ([buffer_pool.rs](../src/storage/buffer_pool.rs)) uses `PoolState::try_lock()`, verifies `FrameState::Ready` and `pin_count == 0`, probes the page header with `try_read()` to reject recycled non-leaf pages (e.g., overflow pages), and acquires `frame.data.try_write()` **without** incrementing `pin_count`—so hint sweeping never steals eviction victims from demand reads.
- **Zero-CoW mutation:** `PageWriteGuard::try_apply_xmin_hints` uses `PageBuf::try_with_mut_inplace`, which calls `Buffer::into_mutable()` and returns `None` (`Busy`) if any Arrow scan still shares the `Buffer`.
- **WAL-before-data without perturbing redo:** Even if `sync_on_commit == false`, a hinted page must never hit `data.pax` before every referenced `TxnCommit` is durable in `wal.log`. `try_apply_xmin_hints` calls `guard.bump_wal_lsn(plan.max_commit_lsn)`, advancing only the in-memory `Frame::lsn` watermark while leaving `PageHeader::lsn` untouched so physiological WAL redo remains exact.

### Configuration and metrics

`HintSweeperConfig` ([hint_sweeper.rs](../src/mvcc/hint_sweeper.rs)) is clamped at startup (`HintSweeper::start`):

| Field | Default | Effective bounds | Meaning |
| --- | :---: | --- | --- |
| `enabled` | `true` | `bool` | Spawn the `fdb-hint-sweeper` background worker thread |
| `quiet_read_stamping` | `true` | `bool` | Allow Arrow scans to stamp quiet leaves inline after dropping their snapshot |
| `sweep_interval_ms` | `100` | `>= 1` | Time between two batches of the resident buffer-pool sweep (ms), until nothing is left to do |
| `max_queue_len` | `4096` | `>= 16` | Maximum deduplicated candidate `PageId`s in the queue |
| `batch_pages_per_tick` | `32` | `1..=min(buffer_pool_pages, 4096)` | Max pages inspected per candidate drain or resident sweep tick |

Monitor effectiveness via `Database::stats()`: compare `visibility_fast_path_hits` vs. `visibility_slow_path_scans` and inspect `HintSweeperStats` (`pages_inspected`, `pages_hinted`, `slots_hinted`, `quiet_read_pages_hinted`, `vacuum_pages_hinted`, `bg_pages_hinted`, `explicit_pages_hinted`, `skipped_busy_pages`).

---

## Commit protocol and group commit pipeline

`TxnState::commit` ([db.rs](../src/db/mod.rs)) executes a pre-commit preparation phase followed by a three-stage pipelined commit (`Database::execute_commit_stages`) that batches `fdatasync` syscalls across concurrent transactions while preserving strict `commit_ts` publication order for MVCC visibility, the logical CDC log, and synchronous DBSP materialized views.

### Pre-commit phase (under `checkpoint_gate.read()` + `commit_ddl_gate.read()`)

1. **Per-table consumer-race guard (`CdcConsumerRaced`):** Each transaction latches an immutable `Arc<RecordingPolicy>` once at `begin()` and buffers `pending_deltas` only for tables included in that policy (tracking any unwatched mutated tables in `dropped_delta_tables`). At commit, `prepare_commit_deltas` compares `dropped_delta_tables` against the live policy: if a newly registered slot, materialized view, or `CdcConfig` update enabled one of those tables before `commit()`, `commit()` marks `abort_only = true` and fails closed with `Error::CdcConsumerRaced`. Transactions touching unrelated unwatched tables commit normally, and buffered deltas for tables disabled mid-transaction are dropped before WAL encoding.
2. **Delta consolidation & pre-encoding (`prepare_commit_deltas`):** Consolidates `pending_deltas` per table into net Z-set weights (if all mutations cancel out, zero CDC chunks and no `.clog` frame are emitted). Encodes `CdcEntry::ZSetDelta` payloads split into bounded `WalRecord::LogicalDeltaChunk`s respecting both `cdc.wal_chunk_rows` and `cdc.wal_chunk_bytes`, packs the `.clog` frame, and validates its total length against `effective_cdc_frame_limit` (`cdc.max_txn_frame_bytes.clamp(1, MAX_FRAME_PAYLOAD_LEN)`). Oversized frames fail **pre-commit** before anything enters WAL.
3. **Off-sequencer CDC segment pre-rotation:** Calls `CdcLog::prepare_append(frame.len())` ([cdc/log.rs](../src/cdc/log.rs)) outside all commit locks so a `.clog` segment rotation (seal + create + manifest writes) does not stall the Stage 3 sequencer. Errors here are ignored; Stage 3's `append_committed` remains the correctness backstop.
4. **DBSP view validation:**
   - If `group_commit.enabled` and subscribed synchronous views exist, `ViewRegistry::prepare_for_group_commit` runs the Tier-1 lock-free optimistic path for non-cascading `OptimisticLinear` `MaterializedView`s, evaluating deltas and reserving L0 spine run/weight headroom without holding view circuit locks across WAL `fdatasync`.
   - For stateful or cascading synchronous views (or when headroom is tight / `group_commit.enabled == false`), the committer collects the affected `Sync` views (and their `Sync` dependents) under a brief `ViewRegistry` read lock, takes each view's `fallback_lock` in ascending `ViewId` order and holds them across WAL sync, then runs `ViewRegistry::commit_deltas_with_publish` for exact topological pre-WAL preparation and overflow validation. All retired spine runs and files are dropped strictly after `commit_publish_state` is released.
   - An in-memory view with a [time limit](SQL.md#limit-the-time-of-a-view) that is reached here is evicted when the commit is published. Both paths share the limit of the view. The [limit for all views of a user](CONFIGURATION.md#time-for-the-views-of-a-user) begins again with the exact path. If the commit fails, the view stays as it was.

### Three-stage commit pipeline

```mermaid
sequenceDiagram
    participant T1 as Committer T1
    participant T2 as Committer T2
    participant Assign as commit_assign_lock + TxnManager
    participant WAL as WalManager (append_buf / sync_coord / io_file)
    participant Seq as Stage 3 Sequencer (commit_publish_state)
    participant CDC as CdcLog + DBSP Views

    Note over T1,T2: Both hold checkpoint_gate.read() and commit_ddl_gate.read()
    T1->>Assign: Lock commit_assign_lock
    T1->>Assign: reserve_commit_ts(T1) -> ts=10
    T1->>WAL: buffer_batch_with_tail(chunks1, TxnCommit(T1, 10)) -> lsn=50
    T1->>Assign: Unlock commit_assign_lock (group_commit=true)

    T2->>Assign: Lock commit_assign_lock
    T2->>Assign: reserve_commit_ts(T2) -> ts=11
    T2->>WAL: buffer_batch_with_tail(chunks2, TxnCommit(T2, 11)) -> lsn=52
    T2->>Assign: Unlock commit_assign_lock

    Note over T1,WAL: Stage 2 — Leader-Follower Group Commit Epoch
    T1->>WAL: flush_up_to(lsn=50): elected epoch leader
    T2->>WAL: flush_up_to(lsn=52): joins as follower (sync_cv.wait)
    WAL->>WAL: Swap append_buf.pending and spare, write_all + fdatasync (covers lsn 50..52)
    WAL-->>T1: Epoch done (durable_lsn >= 52)
    WAL-->>T2: Wake via sync_cv (piggybacked_waiters += 1)

    Note over T1,CDC: Stage 3 — Strict commit_ts Publication Order
    T2->>Seq: Lock commit_publish_state (next_publish_ts=10 < 11 -> wait)
    T1->>Seq: Lock commit_publish_state (next_publish_ts == 10)
    T1->>Assign: publish_commit(T1, ts=10, lsn=50)
    Note over T1: finished = true
    T1->>CDC: append_committed(ts=10) + apply_views(T1)
    T1->>Seq: next_publish_ts = 11, notify_all(), unlock

    T2->>Seq: Wakes (next_publish_ts == 11)
    T2->>Assign: publish_commit(T2, ts=11, lsn=52)
    Note over T2: finished = true
    T2->>CDC: append_committed(ts=11) + apply_views(T2)
    T2->>Seq: next_publish_ts = 12, notify_all(), unlock
```

1. **Stage 1 — Assignment & atomic WAL buffering (`commit_assign_lock`):**
   - Calls `TxnManager::reserve_commit_ts(txn_id)` to allocate the next monotonic `commit_ts` and insert `(txn_id, commit_ts)` into `committing`.
   - Constructs a `CommitSlotGuard` whose `Drop` guarantees the slot is resolved even on panic.
   - Calls `WalManager::buffer_batch_with_tail(txn_id, wal_delta_chunks, WalRecord::TxnCommit { txn_id, commit_ts })` ([manager.rs](../src/wal/manager.rs)). Under one brief `append_buf` lock, it encodes all `LogicalDeltaChunk`s by reference (zero deep copy) followed by `TxnCommit`, rolling back `next_lsn`, `pending`, and `pending_commits` completely if encoding fails.
   - Releases `commit_assign_lock` immediately when `group_commit.enabled == true` (holds it through Stage 2 when `group_commit.enabled == false`).
2. **Stage 2 — WAL write & group-commit `fdatasync`:**
   - If Stage 1 crossed `auto_flush_bytes` (minimum 4096 B, default 1 MiB), calls `wal.flush_write_only(target)` outside `commit_assign_lock`.
   - Calls `wal.flush_up_to(lsn)`:
     - When `sync_on_commit == false`, performs write-only `flush_write_only(lsn)` (no `fdatasync`).
     - For a commit that a subscription replicates, calls `wal.flush_commit_unsynced(lsn)` instead, which is write-only whatever `sync_on_commit` says and remembers `lsn` before the commit is published. Whatever gives commits to somebody who may store them calls `wal.sync_commits()` first, which syncs through that LSN: durable CDC slots before each delivery and when they are created, the output of durable view slots, and `drop_subscription` with `OnDrop::Keep`. It does nothing if there was no such commit since the last sync. View checkpoints and database checkpoints sync the whole log anyway.
     - When `sync_on_commit == true` and `group_commit.enabled == true`:
       1. Lock-free fast path checks `durable_lsn >= lsn && !dir_sync_pending` (`fast_path_syncs`).
       2. Otherwise acquires `sync_coord`, increments `waiting_syncers`, and subscribes to `coord.next_error` (`Arc<OnceLock<SyncEpochError>>`).
       3. If no leader is active, this thread becomes the epoch leader. If `max_delay_us > 0`, `waiting_syncers < max_batch_size`, and there is already evidence of concurrent traffic (`waiting_syncers > 1 || current_lsn() > target`), it lingers up to `max_delay_us` with early exit at `max_batch_size`. A lone committer never pays the linger delay.
       4. Drops `sync_coord` (never held across disk I/O), acquires `io_file`, swaps `append_buf.pending` with `spare` (double-buffering so concurrent appenders keep encoding into `pending` during disk I/O), writes to `wal.log` (restoring `pending` and truncating back to `repair_offset` on write error), executes one `fdatasync` (`file.sync_data()`), syncs any `pending_dir_sync` from a prior checkpoint rename, and advances `durable_lsn`.
       5. `LeaderGuard` completes the epoch under `sync_coord` (even on leader panic), recording any `SyncEpochError` for waiting followers and calling `sync_cv.notify_all()`.
     - When `sync_on_commit == true` and `group_commit.enabled == false`: acquires `io_file` directly and runs `sync_epoch_io_locked` serially while `commit_assign_lock` is still held.
3. **Stage 3 — Ordered publication (`commit_publish_state` + `commit_publish_cv`):**
   - Acquires `commit_publish_state` (recovering from mutex poison rather than wedging the database) and waits on `commit_publish_cv` until `pub_st.next_publish_ts == commit_ts`.
   - Inside `catch_unwind`:
     1. Calls `TxnManager::publish_commit(txn_id, commit_ts, lsn)` (moves `txn_id` out of `active`/`committing`, stores `TxnStatus::Committed`, advances `publish_cursor` and `published_commit_ts`).
     2. Immediately sets `*finished = true` so `Transaction`/`OwnedTransaction::drop` can never undo an already-published commit.
     3. Calls `CdcLog::append_committed(commit_ts, txn_id, frame_payload)` if a CDC frame was prepared. If a panic unwinds here after `*finished = true`, marks the CDC log permanently degraded (`retryable: false`) **before** advancing `next_publish_ts` so the next committer cannot write past the gap.
   - Runs `apply_views()` inside `catch_unwind` (skipped only if publication itself unwound before `*finished = true`).
   - Advances `pub_st.next_publish_ts = pub_st.next_publish_ts.max(commit_ts + 1)`, marks `slot_guard.resolved = true`, and wakes waiters via `commit_publish_cv.notify_all()`.
4. **Post-stage bookkeeping:** Clears `pending_deltas`, enqueues `written_leaf_pages` to `HintSweeper`, drops `_ddl_gate` and `_checkpoint`, resumes any captured panic payload outside locks, and returns `Err(Error::CommittedWithDegradedCdc { .. })` if Stage 3 CDC append failed or `Ok(commit_ts)` otherwise.

---

## Handle ambiguous and degraded commit outcomes

Three specialized errors report partial or ambiguous commit states ([error.rs](../crates/fdb-query/src/error.rs), [db.rs](../src/db/mod.rs)):

### `Error::CommitOutcomeUnknown`

When Stage 1 or Stage 2 WAL I/O fails (or unwinds), `wal.log` may already contain a buffered or partially synced `TxnCommit` frame that a later flush or OS writeback could make durable. `CommitSlotGuard::finish_failed_commit` therefore attempts a **durable cancellation**:

1. Buffers `WalRecord::TxnAbort { txn_id }` (`wal.append_buffered`) and forces `wal.sync_up_to(abort_lsn)`.
2. Calls `slot_guard.finish_err()`, which waits for its turn in `commit_publish_state` and calls `TxnManager::abort_committing(txn_id, commit_ts)` (advancing `publish_cursor` without advancing `published_commit_ts`).
3. **If cancellation sync succeeds:** Calls `TxnManager::mark_aborted(txn_id)` and returns the original `commit_error`. Because `*finished` stays `false`, `Drop` runs `abort_internal()` to undo the row versions. Even if the earlier `TxnCommit` survived on disk, the later durable `TxnAbort` overrides it during WAL recovery (`wal/recovery.rs` applies `TxnCommit` and `TxnAbort` in frame order). **Outcome is definitely aborted.**
4. **If cancellation also fails** (always after a [failed sync](#after-a-failed-sync), or if two writes fail): Sets `*finished = true` and returns `Error::CommitOutcomeUnknown { txn_id, commit_error, abort_error }`.
   - `Drop` does **not** physically undo the transaction's row versions (leaving storage intact for recovery).
   - `txn_id` remains in `TxnManagerState::active` with `TxnStatus::Active`: live snapshots continue to treat its writes as uncommitted (invisible to readers; `WriteConflict` to concurrent writers on the same rows), `oldest_active_read_ts()` stays pinned so vacuum cannot reclaim its slots, and `checkpoint()` cannot truncate `wal.log`.
   - **Required recovery action:** Drop all handles to `Database`, reopen the directory to run WAL recovery, and inspect application state (e.g., via an application-generated idempotency key) before deciding whether to retry.

### After a failed sync

If Linux cannot write a page of a file, it reports that with the next `fdatasync`, but only once. Then the page counts as clean although the disk has the old contents. Another `fdatasync` succeeds without writing it, and reading the file returns the new contents as long as they are cached. So nothing that the process does later can show what is on the disk.

A failed sync of `wal.log`, its directory, `data.pax` or a CDC segment is therefore final until the database is opened again. `Syncs` ([syncs.rs](../src/storage/syncs.rs)) remembers it for all of these files:

- Commits that waited for the sync return `CommitOutcomeUnknown` (whose `commit_error` carries `RecoveryRequired(RecoveryCause::SyncFailed { .. })`). A checkpoint, CDC sync, or other non-commit sync returns `Error::RecoveryRequired(RecoveryCause::SyncFailed { file, message })` directly, and `Database::needs_recovery()` becomes `true`.
- Everything later that would write fails with `Error::RecoveryRequired(RecoveryCause::PriorSyncFailure)`: commits, DDL, `VACUUM` and checkpoints. `wal.log` is not written, shortened or replaced any more.
- Reading goes on. A changed page whose records are not durable stays in the buffer pool. If all frames have such pages or are pinned, reading fails with `RecoveryRequired(RecoveryCause::PriorSyncFailure)` too.
- [Recovery](#crash-recovery-phases) writes the log and all pages that it names once more.

Two failures are not final. A failed *write*, for example because the disk is full, is reported before anything relies on it. And if the new log of a checkpoint cannot be synced before it replaces the old one, it is deleted and the old one stays in use.

### `Error::CommittedWithDegradedCdc`

Returned when Stage 3 fails to append the logical CDC frame (`CdcLog::append_committed` returns `Err`) **after** `TxnCommit` is durable in WAL and `TxnManager::publish_commit` has already made the transaction visible—or after a DDL catalog image is durable and published (`txn_id == TxnId::NONE`).

- **The transaction IS committed and durable at `commit_ts`.** Do **not** retry it or you risk applying the business operation twice.
- `CdcLog::append_committed` marks the CDC log degraded and blocks subsequent live CDC appends so `last_commit_ts` does not advance past a silent gap.
- If the underlying error is `Error::Io`, degradation is marked `retryable: true` (`CdcStats::degraded_retryable`), causing `Database::checkpoint()` to take the non-truncating branch so `wal.log` keeps the unprojected logical frames until a reopen heals the stream via WAL-tail projection. See [CDC.md](CDC.md).

### `Error::CdcConsumerRaced`

Returned pre-commit when a transaction mutated an unwatched table (skipping `pending_deltas`) and a CDC consumer, materialized view, or explicit `CdcConfig` update enabled that table before `commit()`. Nothing was written to WAL and nothing is durable; the transaction is marked `abort_only`. Abort (or `ROLLBACK`) and retry—the fresh transaction latches the updated `RecordingPolicy` and records deltas for that table.

### Embedder error-handling summary

| Error returned by `commit()` or DML | Durable? | Safe to retry? | Action |
| --- | :---: | :---: | --- |
| `WriteConflict` | No | Yes (new txn) | Abort/rollback transaction and retry from a fresh snapshot |
| `TxnNeedsAbort` | No | Yes (after abort) | Call `abort()` / SQL `ROLLBACK`; no other operation is permitted on this handle |
| `CdcConsumerRaced` | No | Yes (new txn) | Abort/rollback and retry; new transaction records deltas |
| `Io` / `Unsupported` (from `commit()`, not wrapped) | No (cancellation synced) | Yes (new txn) | Transaction was durably cancelled and rolled back |
| `CommittedWithDegradedCdc { commit_ts, .. }` | **Yes** | **No** | Treat write as committed at `commit_ts`; check `cdc_degradation()` and plan a reopen to heal CDC |
| `CommitOutcomeUnknown { txn_id, .. }` | **Unknown** | **Check first** | Close `Database`, reopen for WAL recovery, verify state before retrying |
| `RecoveryRequired(RecoveryCause::SyncFailed { .. })` / `RecoveryRequired(RecoveryCause::PriorSyncFailure)` | No | Yes, after reopening | A sync has failed (`db.needs_recovery() == true`). Close `Database` and reopen it |

---

## Crash recovery phases

Whenever `Database::open` opens an existing database directory ([db.rs](../src/db/mod.rs)), it acquires an exclusive OS lock on `fdb.lock`, opens and sanitizes `<db_dir>/cdc/`, runs `wal::recovery::recover` ([recovery.rs](../src/wal/recovery.rs)) before initializing `BufferPool`, projects any unprojected WAL logical tail into `CdcLog`, and restores table `next_row_id` counters.

```mermaid
flowchart TD
    Open["Database::open: acquire fdb.lock"] --> CdcOpen["CdcLog::open: truncate torn .clog tail, read cdc_last_ts"]
    CdcOpen --> Identity["Read Page 0 (Meta): fail closed on wrong magic or format version"]
    Identity --> WalRead["WalManager::read_all_frames: stop at corrupt CRC32C"]
    WalRead --> MetaCheck["Restore newer checkpoint PageImage(META) from WAL if disk Meta is older"]
    MetaCheck --> Renew["WalManager::renew: valid frames to a new, synced wal.log"]
    Renew --> P1["Phase 1 — Analysis: rebuild txn_statuses, watermarks, bounded CDC tail"]
    P1 --> P2a["Phase 2a — Redo Images: PageImage, LeafCompaction, TreeSplit, TreeUnlink, IndexTreeSplit, IndexTreeUnlink, Drop*, IndexBuildBegin + catalog roots"]
    P2a --> P2b["Phase 2b — Redo Slots: InsertSlot, UpdateColumns, MarkDeleted, ClearSlot, IndexInsert, IndexInsertMany, IndexDelete (skip frame.lsn <= page.lsn)"]
    P2b --> P3["Phase 3 — Logical Undo: aborted/uncommitted txns stay Aborted in TxnManager"]
    P3 --> P4["Phase 4 — Write dirty pages, rebuild free list, disk.sync()"]
    P4 --> Tail["Database::open: project recovered_cdc_frames > cdc_last_ts into CdcLog + flush_and_sync"]
    Tail --> RowIds["Descend rightmost leaf per table to restore next_row_id"]
```

### Pre-recovery safety checks

1. **Directory lock:** `lock_exclusive` acquires a non-blocking exclusive lock on `<db_dir>/fdb.lock`, failing with `Error::Io(WouldBlock)` if another writable handle is open.
2. **CDC open first:** `CdcLog::open` truncates any torn `.clog` tail and returns the live `cdc_last_ts = cdc.last_commit_ts()`. Recovery uses this live value as `cdc_projected_through`, **never** `MetaPageData::cdc_flushed_commit_ts` (which is diagnostic only and can overstate what survived on disk after a truncated `.clog` tail).
3. **Fail-closed format identity:** `recover` reads `PageId::META` and checks `FILE_MAGIC` / `FORMAT_VERSION` *before* touching `wal.log`, immediately returning `UnsupportedFileFormat` or `UnsupportedFormatVersion` without truncating a foreign WAL. Other meta read errors (torn page, bad checksum) remain recoverable via a checkpoint `PageImage(META)` backup in `wal.log`.
4. **A new log:** `wal.read_all_frames()` verifies the CRC32C checksum of every frame, and a torn or corrupt tail sets `RecoveryResult::truncated_corrupt_tail = true`. Then `wal.renew(valid_len)` copies the valid frames to a new file, syncs it and replaces `wal.log`, before any page is written. What was read may only be in the page cache, because a sync [may have failed](#after-a-failed-sync) before the crash, and syncing the old file would not show that. If there is no room for a copy, the same bytes are written over the old ones.
5. **Checkpoint meta backup:** `checkpoint_meta(&frames)` finds the last `PageImage(META)` in the WAL; if `disk_meta` is missing/corrupt or has `meta.lsn < backup.lsn`, recovery adopts the WAL backup and writes it back to `PageId::META` in Phase 4.

### Phase 1: Analysis

Scans all valid WAL frames once to reconstruct:

- **Transaction outcomes (`txn_statuses`):** Seeds from any `WalRecord::Checkpoint` (`settled_before`, `committed_txns`, `aborted_txns`), then applies every `TxnCommit { txn_id, commit_ts }` and `TxnAbort { txn_id }` in log order. Any `txn_id` observed in WAL frames (`seen_txns`) without a terminal commit or abort record crashed in flight and is marked `RecoveredTxnStatus::Aborted` (counted in `RecoveryResult::undone_txns`).
- **Watermarks:** Tracks `max_lsn`, `next_txn_id`, `next_commit_ts`, `next_table_id`, `next_index_id`, `next_view_id`, and `cdc_flushed_commit_ts`.
- **Bounded CDC tail assembly:** Records frame indices for `LogicalDeltaChunk` and `LogicalDdl` (a `LogicalDdl` is accepted only if the immediately following frame is `PageImage(CATALOG)` or `DropTable`, matching `append_batch` atomicity). For every committed transaction, validates contiguous `seq = 0, 1, ...` ending in `is_last = true` (returning `Error::CorruptWal` with the exact frame `byte_offset` on corruption), but only **moves** payloads into `recovered_cdc_frames` when `commit_ts > cdc_projected_through`, bounding recovery memory to the unprojected tail rather than total WAL size. Sorts `recovered_cdc_frames` by `commit_ts`.

### Phase 2: Two-pass Redo

Redo uses a local `page_cache: HashMap<PageId, PageBuf>` and runs in **two passes** so physiological slot records always replay against the exact page layout that originally received them:

- **Pass 2a (Full page images and structural records):**
  - Replays `PageImage` (skipping `PageId::META`), `LeafCompaction` (recording `retired_overflow` when `frame.lsn > meta.lsn`), `DropTable`, `DropIndex`, `TreeSplit`, `TreeUnlink` and `IndexTreeUnlink` (recording `retired` in the same way), and `IndexTreeSplit` whenever `PageHeader::read_lsn(existing) < frame.lsn`.
  - Records `IndexBuildBegin` and per-page ownership (`IndexBuildTrace`, including bare `PageImage`s via `index_page_owner`) so `next_index_id` never reuses an identity and abandoned builds can be reclaimed.
  - Repairs leaves that were only [partly written](#a-partly-written-leaf): collects the old bytes of all records of a leaf whose checksum is wrong, and puts them back at the end of the pass. An image of the leaf in the log makes that unnecessary.
  - Reloads `PageId::CATALOG`, installs latest `root_changes` for tables and owner-verified `index_root_changes` for surviving indexes and pending drops, and writes the updated `CatalogPage` if needed.
- **Pass 2b (Physiological slot and index records):**
  - Replays `IndexInsert`, `IndexInsertMany`, `IndexDelete`, `InsertSlot` (skipping empty-value overflow undo anchors), `UpdateColumns` (verifying `is_occupied(slot) && xmin == frame.txn_id`), `MarkDeleted`, and `ClearSlot` whenever `PageHeader::read_lsn(page) < frame.lsn`.
  - Skips records whose `frame.lsn < drop_lsn` for a dropped table or index, and slot and index records older than the retirement of their page.
  - Handles lazy `ALTER TABLE ADD COLUMN` by replaying older records against the `page.num_columns()` prefix stored on the leaf.
  - Retires all pages traced to any `index_builds` entry absent from `surviving_indexes` (reclaiming abandoned `CREATE INDEX` trees).

### A partly written leaf

A page has 32 KB by default, but a disk usually guarantees only blocks of 4 KB or even 512 bytes. If the power fails or the operating system crashes while a page is being written, some of its blocks can be new and others old. Records of rows and index entries describe only a part of a leaf, so they need the rest of it from `data.pax`.

Each of these records therefore also has the [old bytes](STORAGE_FORMAT.md#old-bytes) of what it changes ([old_bytes.rs](../src/wal/old_bytes.rs)). A leaf is a mixture of the versions since the log began, and they only differ where something has changed. Recovery puts back the oldest value of every such byte, which gives the leaf as it was when the log began. The first record of a leaf also has a checksum of that state. If it does not match, something else is damaged, and `Database::open` returns `CorruptPage`.

This depends on two rules:

- **Every change of a leaf is logged.** It goes through `PageWriteGuard::change` and `log_change`, or through an image of the whole leaf. A change that fails is taken back. The only exceptions are the stored checksum and the hints (`xmin_hint`, `xmax_hint` and `max_commit_ts`). The checksum in the record leaves them out, and the repair clears them. If only these have changed, no record names the leaf. That is why they are all in the [first 512 bytes](STORAGE_FORMAT.md#32-hints-and-column-directory), which a disk writes as a whole.
- **Replaying a record changes the same bytes as the change itself.** The power can fail during recovery too, and then the leaf also has blocks from there.

Each byte is only logged once for each log. The buffer pool remembers for every frame which ones the log has (`LoggedWords`). If a leaf is evicted, it forgets that, and logs some again.

Not covered is a leaf of which only hints have changed, if the disk does not even write 4 KB as a whole. No record names it.

### Phase 3: Logical Undo

`fdb` performs **zero** backward physical undo during recovery. Replaying old slot addresses backwards could overwrite a newer row version after compaction or split. Because all aborted and crashed transactions are recorded as `TxnStatus::Aborted` in `TxnManager`, their inserts are permanently invisible and their `xmax` delete marks are ignored; subsequent vacuum or compaction reclaims their slots and clears their aborted `xmax` marks.

### Phase 4: Finalization and post-recovery (`Database::open`)

1. Writes all `dirty_pages` from `page_cache` to `data.pax`. These are all pages that a record names, also those that already have the change, because only the page cache may have it. If the log has no checkpoint yet, the meta and catalog pages are written too. Restores `PageId::META` if a newer WAL backup was adopted, and sets `wal.set_next_lsn(Lsn(max_lsn + 1))`.
2. **Free-list reconstruction (`recover_free_list`):** Runs if `retired_pages` is non-empty, if a page that is newer than the last checkpoint is free or was never written completely, or if `meta.free_list_head != PageId::NONE && max_lsn > meta.lsn`. Scans surviving free pages and verified retired pages (skipping any page whose on-disk LSN is newer than `drop_lsn`), relinks them in ascending `PageId` order (logging `FreePages` before rewriting checkpointed free pages that no other record names), syncs WAL, writes the headers of free pages that are newer than the last checkpoint or not linked like this yet, and updates `DiskManager` allocation state.
3. Calls `disk.sync()`.
4. Back in `Database::open`: projects `rec.recovered_cdc_frames` with `commit_ts > cdc_last_ts` into `CdcLog` via `append_recovered` and calls `cdc.flush_and_sync()`. A projection failure never blocks `Database::open`: `Error::Io` marks CDC retryably degraded and stops projection (preserving the tail in `wal.log` for a later reopen); non-I/O errors mark a non-blocking permanent degradation and skip the single defective frame.
5. Descends to each table's rightmost leaf (`find_max_row_id_in_tree`) and initializes `next_row_id = max(catalog_next_row_id, max_existing + 1, 1)`.

---

## Checkpointing, vacuum, and garbage collection horizons

### Checkpoint semantics (`Database::checkpoint`)

`Database::checkpoint()` ([checkpoint.rs](../src/db/checkpoint.rs)) first does most of the writing while everything else goes on (`write_before_checkpoint`): it syncs `wal.log` and the active CDC segment without their locks, and calls `bp.flush_dirty_paced(8 MiB)` up to three times while more than 64 pages are dirty — sorting dirty pages by `PageId` and pipelining chunked kernel writeback (`sync_file_range` on Linux, chunked `fdatasync` elsewhere) so dirty pages do not burst into a multi-second stall. Nothing relies on this part for durability. Everything up to step 5 then runs under `checkpoint_gate.write()`, excluding new transactions, writes, commits, aborts, vacuum, hint sweeps, and DDL:

1. Verifies that no sync has failed and that no table has `incomplete_drop` or `structure_failed` (returns `Error::RecoveryRequired` otherwise).
2. **CDC-first flush:** Calls `self.cdc.flush_and_sync()?` to obtain `cdc_flushed_commit_ts` so logical frames are durable in `<db_dir>/cdc/` before any WAL truncation.
3. Persists `CatalogPage` (`persist_catalog()`), syncs WAL (`wal.flush_sync()`), and flushes + fsyncs every dirty buffer-pool frame (`bp.flush_all()`).
4. [Forgets settled transactions](#how-transactions-are-forgotten) and captures `txn_mgr.checkpoint_snapshot()` (`settled_before`, the transactions that are still listed, `next_txn_id` and `next_commit_ts`), builds `WalRecord::Checkpoint` at `approx_lsn = current_lsn + 1`, and formats `MetaPageData` at `lsn = approx_lsn + 1`.
5. **WAL persistence branch:**
   - **Truncating replacement (`!has_active_writers && !cdc_retryably_degraded && !incomplete_split`):** Calls `WalManager::reset_with_checkpoint` ([manager.rs](../src/wal/manager.rs)), which writes `Checkpoint` + `PageImage(META)` to a temporary file `wal.checkpoint.<pid>.<id>`, calls `sync_all()` on the temp file, sets `dir_sync_pending = true`, atomically renames it over `wal.log`, and calls `sync_all()` on the parent directory (`publish_durable_lsn`) before clearing `dir_sync_pending`. Read-only snapshots read PAX pages and have their MVCC visibility preserved by `Outcomes::settle` and `WalRecord::Checkpoint`, so they do not prevent WAL truncation. If the directory sync fails, that is [final](#after-a-failed-sync): `dir_sync_pending` stays `true`, so that not even an older LSN counts as durable.
   - **Non-truncating append (active write transaction, an index split whose logged pages could not be installed, OR retryable CDC degradation):** Appends `Checkpoint` + `PageImage(META)` to the existing `wal.log` and calls `wal.flush_sync()`. Truncating while retryably degraded would turn a transient CDC I/O failure into a permanent stream gap.
6. Releases `checkpoint_gate`, closes the replaced log, writes `PageId::META` to `data.pax` and calls `disk.sync()`. Commits need not wait for this, because recovery prefers the copy of the page in `wal.log` as long as it is newer.

### Garbage collection horizon (`oldest_active_read_ts`)

`TxnManager::oldest_active_read_ts()` ([txn.rs](../src/mvcc/txn.rs)) computes:

$$\text{gc\_horizon} = \min\big(\{\text{read\_ts} \mid t \in \text{active}\} \cup \{\text{ts} \mid \text{ts} \in \text{retained\_history}\}\big)$$

or `next_commit_ts` when both sets are empty. It controls which MVCC row versions vacuum may reclaim, while `oldest_active_txn_id()` governs when deferred drops (`CatalogData::pending_drops`) may free their physical pages.

### Which versions are dead

`TxnManager::classify_vacuum_slots` looks at all readers, not only at the oldest. These are the timestamps in `active` and `retained_history`. A slot `(xmin, xmax)` is **dead** iff:
- `status(xmin)` is `Aborted` or absent, **OR**
- both are committed, and **no reader is between them**: none has `commit_ts(xmin) <= read_ts < commit_ts(xmax)`. Transactions that begin later see both commits, so they do not need the version either.

An old query therefore keeps the version that it sees, but not those that came and went after it began. Whoever reads history without a transaction has to register its timestamp with `retain_history`, because an older reader does not protect it.

A retained slot whose `xmax` is `Aborted` or absent is classified in `VacuumLeafPlan::aborted_xmax_slots` so its `xmax` can be cleared to `0` (`clear_xmax`), decrementing `active_delete_count` and re-enabling the all-visible fast path.

**What pins the horizon, and keeps the versions of its time:**
- Any open `Transaction` or `OwnedTransaction` (including an explicit SQL `BEGIN` block),
- Any unconsumed, uncancelled `SqlBatchStream` (holds a `ReadOnlyGuard`),
- Any active historical `PaxRangeCursor` (holds a `HistoryRead` entry in `retained_history`),
- Any transaction left in `CommitOutcomeUnknown` (remains in `active` until reopen).

Note that CDC slot lag is governed separately by CDC segment retention ([CDC.md](CDC.md)) and does **not** pin the MVCC `oldest_active_read_ts()` horizon.

### Vacuum execution (`Database::vacuum`)

`Database::vacuum(table_id)` ([checkpoint.rs](../src/db/checkpoint.rs)) has two phases. Both work in small batches, and `checkpoint_gate.read()` is held for one batch only. Otherwise a checkpoint or DDL statement that waits for the gate would keep out all commits until the vacuum is done. `Database::vacuum_step` runs a limited number of batches and remembers the position. If more than 1 MiB of the log is not synced, it is synced before a batch, without a lock.

1. **Clustered PAX table vacuum (`vacuum_table_with_sweeper`, [btree/mod.rs](../src/btree/mod.rs)):**
   - For each batch (`vacuum_leaves`, up to 16 leaves or about 1 ms), acquires `table.smo_lock.write()`, descends to the `RowId` where the last batch stopped, and follows `next_leaf`.
   - If a leaf has `reclaimed > 0 || aborted_xmax_cleared > 0 || heap_dead_bytes >= page_size / 8 || num_columns < schema.columns.len()` (except if the default of a missing column needs overflow pages, because each row would get its own):
     - Stages a copy of the page, clears dead slots (collecting abandoned overflow chain heads) and aborted `xmax` marks, runs `plan_hint_stamps_exact` (tightening `max_commit_ts`), rebuilds with adaptive `slot_capacity` (`build_compacted`), and publishes via `publish_compacted_leaf` (`WalRecord::LeafCompaction`).
     - When `retired_overflow` is non-empty, `publish_compacted_leaf` calls `wal.sync_up_to(lsn)` before installing the image and calling `bp.free_pages(&retired_overflow, lsn)`. When no overflow chains are retired, it avoids forcing an `fdatasync`.
   - Otherwise, stamps any missing `xmin` hints in place (`plan_hint_stamps` + `bump_wal_lsn`) with zero WAL writes.
   - At the end of a batch, `unlink_empty_leaves` takes empty leaves out of the tree. The leaf on the left takes over their `RowId` range. One `WalRecord::TreeUnlink` has the images of all changed pages and the list of freed ones. `smo_epoch` changes, so a scan that remembers a freed leaf as its next one descends from the root instead. The leaf for new rows stays, because recovery finds `next_row_id` there.
   - The pages go to the free list after `smo_lock` was released and the record was synced, but before `checkpoint_gate` is released. A checkpoint in between would forget them.
2. **Secondary index pruning (per index on the table):**
   - **Unlocked survey:** Reads up to 256 index entries and checks `btree::row_has_live_key` (which ignores `xmin`/`xmax` visibility: any occupied slot carrying the encoded key prefix keeps the entry alive).
   - **Re-check & prune:** For the dead candidates among them, acquires `table.index_maintenance_lock.write()`, re-checks `row_has_live_key` (catching any key revived by a concurrent writer during the survey), calls `prune_index_entries`, drops the lock, and sleeps for a moment so indexed writers are not starved.
   - **Empty leaves:** After up to 16 adjacent leaves without entries, the next batch takes them out of the tree (`free_empty_index_leaves`, [index/mod.rs](../src/index/mod.rs)) under `IndexHandle::smo_lock.write()`, with one `WalRecord::IndexTreeUnlink`. Under the lock it looks again which of them are empty. The leaf on the right takes over their keys, so no page needs a longer high key. Readers keep no page IDs without the lock, so nobody finds the freed pages.

### Room in a limited database

With `DbConfig::max_database_bytes`, everything that makes a file grow first asks `DiskUsage::admit` ([usage.rs](../src/storage/usage.rs)) for the most that it can need. It holds the `Room` until the files have grown.

- **A row.** Before a row is written, the transaction gets room for the record, the old bytes and the page images, and for what the row adds to the commit: its delta in the log and in the CDC log. Splits, overflow chains and index entries ask before they change a page.
- **The commit** uses the room that the rows got, so it cannot be refused halfway. `ROLLBACK`, `CHECKPOINT` and `VACUUM` use the [reserve](OPERATIONS.md#a-full-database). If there is no room to undo everything, the rest of an aborted transaction stays invisible until a vacuum removes it, as after a crash.
- **Counting.** `data.pax`, `wal.log` and temporary files are counted exactly. For temporary files and saved views, the spill layer asks through the trait [`SpillAccounting`](../crates/fdb-query/src/exec/spill/accounting.rs). Files in `cdc/` and `views/` are counted when they grow. That some are gone is noticed by looking at the directories, at the latest before something is refused.

### Active-transaction checks in DDL

Permanent `ALTER TABLE ... RENAME TO` takes the checkpoint gate for reading, then the commit/DDL gate for writing, then the catalog persistence lock. It preserves IDs and roots and increments the schema version, invalidating old prepared plans. A dependent materialized view blocks the operation because its persisted SQL references the old name. A watched table emits a [rename event](CDC.md#understand-stream-entries-and-ddl-event-semantics).

`Database::drop_table` and `Database::drop_index` queue before acquiring the checkpoint and commit gates for writing. When only internal view scans block DDL, the caller releases both gates, waits for their pins to drain, then reacquires the gates in order and rechecks admission. New seeds wait behind queued DDL. Active user transactions still cause `Error::SqlExec`, including an unconsumed `SqlBatchStream` until it is drained, cancelled or dropped.

`Database::create_index` waits for no view scan and does not mind active transactions. It takes the checkpoint gate for writing only for a moment at a time ([details](INDEXES.md#14-how-an-index-is-built)). Meanwhile, `DROP TABLE` and `ALTER TABLE` of the table fail with `Error::IndexBeingBuilt`. A unique index waits for transactions that decide whether two rows have the same key.

---

## Buffer pool pinning, Copy-on-Write, and WAL-before-data

`BufferPool` ([buffer_pool.rs](../src/storage/buffer_pool.rs)) manages a fixed array of `capacity_pages.max(16)` frames (default `512`). Each `Frame` holds:

- `data: RwLock<PageBuf>` — 64-byte aligned page backed directly by an `arrow_buffer::Buffer`,
- `page_id: AtomicU32` (`u32::MAX` when unmapped),
- `pin_count: AtomicU32`,
- `dirty: AtomicBool`,
- `ref_bit: AtomicBool` (Clock-Sweep second-chance bit),
- `lsn: AtomicU64` (highest WAL LSN this frame depends on before disk writeback).

### Frame state machine and concurrent I/O

Disk reads and dirty victim writebacks happen **outside** `PoolState` (`BufferPool::state`) so concurrent threads do not stall behind one thread's I/O. Four states in `PoolState::frame_states` coordinate concurrent requests via `io_cv`:

```mermaid
stateDiagram
    [*] --> Free
    Free --> Loading : Miss claims free frame (mapped in page_table)
    Loading --> Ready : disk.read_page or PageBuf::new done + notify_all
    Loading --> Free : disk.read_page failed (unmapped + notify_all)
    Ready --> Loading : Clean victim evicted (old_pid unmapped, new_pid mapped)
    Ready --> Evicting : Dirty victim chosen (old_pid stays mapped)
    Evicting --> Ready : flush_victim failed (rollback to Ready)
    Evicting --> Loading : flush_victim succeeded (old_pid unmapped, new_pid mapped)
    Evicting --> Free : flush_victim succeeded, another thread loaded new_pid
    Ready --> Free : reclaim_pages_locked (free_page or DROP)
```

- **Deduplicated misses:** A second thread requesting a `page_id` in `Loading` or `Evicting` sleeps on `io_cv` instead of issuing duplicate disk I/O.
- **No stale reads during writeback:** A dirty victim stays mapped under `old_pid` in `FrameState::Evicting { seq }` until `flush_victim` finishes writing it to `data.pax`, preventing any concurrent reader from loading older disk bytes. `flush_all()` records `target_evict_seq` at entry and waits for all earlier in-flight `Evicting` frames to finish before calling `disk.sync()`. It also takes the latch of these frames, and writes the page itself if the other write has failed.

### Pinning and Arrow Copy-on-Write

- **Normal pins (`fetch_read`, `fetch_write`, `new_page`):** Increment `pin_count` before acquiring the frame's `RwLock` and return `PageReadGuard` or `PageWriteGuard { pinned: true }`. Any frame with `pin_count > 0` is excluded from eviction and rejected by `free_pages` with `Error::PagePinned(page_id)`.
- **Unpinned quiet latches (`with_quiet_leaf_for_hint`):** Used by `HintSweeper`; sets `pinned = false` so background hint stamping cannot cause `Error::BufferPoolFull` when all other frames are pinned.
- **Wait-free Arrow snapshots (`fetch_arrow_snapshot`):** Briefly acquires the shared latch, clones `arrow_buffer::Buffer` (`O(1)` atomic refcount bump), increments `arrow_snapshots`, and immediately releases both latch and pin.
- **Copy-on-Write mutation (`PageBuf::with_mut_tracked`, [page/mod.rs](../src/page/mod.rs)):** Calls `arrow_buffer::Buffer::into_mutable()`:
  - **Unique owner (strong count == 1):** Mutates the 64-byte aligned buffer **in place** with zero copies (`inplace_mutations += 1`).
  - **Shared with an active scan (strong count > 1):** Allocates one `MutableBuffer` copy of the page (`cow_clones += 1`) and mutates the copy; concurrent Arrow scanners continue reading their immutable snapshot uninterrupted.
  - A `RestorePageBuffer` RAII guard puts the `MutableBuffer` back into `PageBuf::inner` even if the mutation closure panics.
  - `try_with_mut_inplace` returns `None` without copying or dirtying the frame whenever `into_mutable()` sees a shared buffer.

### Eviction policies

| Hint | Used by | Victim selection |
| --- | --- | --- |
| `FetchHint::Oltp` | Point reads, writes, internal B+ tree nodes, overflow reads | Free list first, then Clock-Sweep (up to `2 * capacity` steps: first pass clears `ref_bit`, second pass evicts unpinned `Ready` frame). Sets `ref_bit = true` on hit/load. |
| `FetchHint::BulkScan` | Arrow PAX leaf scans (`PaxRangeCursor`) | Free list first (recording up to `bulk_ring_cap = max(capacity / 8, 2)` frames in `bulk_ring`), then reuses unpinned `ref_bit == false` frames from `bulk_ring` without sweeping hot OLTP pages. Frames promoted by an OLTP hit (`ref_bit == true`) graduate out of `bulk_ring`. Falls back to Clock-Sweep only if all ring frames are pinned. |

If every frame in the pool is pinned (`pin_count > 0` or not `Ready`), `acquire_victim_frame` returns `Error::BufferPoolFull`. After a [failed sync](#after-a-failed-sync), it also passes over changed pages whose records are not durable, and returns `Error::RecoveryRequired(RecoveryCause::PriorSyncFailure)` if nothing else is left. `BufferPool::replace_page` handles `Error::BufferPoolFull` for non-resident pages by falling back to a **write-through** (`wal.sync_up_to(lsn)` + `disk.write_page_prechecksummed`).

### WAL-before-data rule and dual-LSN separation

Every path that writes a dirty page to `data.pax`—`flush_victim`, `flush_all`, `replace_page` write-through, and `reclaim_pages_locked`—calls `wal.sync_up_to(frame.lsn)` **before** calling `disk.write_page` or `disk.free_page`. `sync_up_to` always enforces `fdatasync` (`sync = true`), even when `DbConfig::sync_on_commit == false`.

`BufferPool` separates two LSNs on every resident page:

- **`PageHeader::lsn`** (on-disk page header, updated by `PageWriteGuard::set_lsn` and `replace_buf`): the latest physiological or full-image WAL record applied to the page. Recovery uses this to skip already-applied redo records (`PageHeader::read_lsn >= frame.lsn`).
- **`Frame::lsn`** (in-memory frame watermark, updated monotonically via `fetch_max` in `set_lsn`, `bump_wal_lsn`, and `replace_page`): the highest WAL LSN that must be durable before the frame may be written to `data.pax`. WAL-free hint stamping advances `Frame::lsn` to `max_commit_lsn` without modifying `PageHeader::lsn`, guaranteeing WAL-before-data durability for hints without suppressing redo of later physiological records.

---

## Internal latching and lock ordering model

`fdb` enforces a strictly acyclic lock hierarchy across all subsystems so B+ tree latching, index maintenance, commits, WAL group commit, buffer-pool I/O, and hint sweeping are deadlock-free.

```mermaid
flowchart LR
    CG["Database::checkpoint_gate"] --> IML["TableHandle::index_maintenance_lock"]
    IML --> UL["TableHandle::unique_lock"]
    UL --> TSMO["TableHandle::smo_lock"]
    TSMO --> ISMO["IndexHandle::smo_lock"]
    ISMO --> PL["BufferPool Frame::data latches"]

    CG --> DDL["Database::commit_ddl_gate"]
    DDL --> CPL["Database::catalog_persist_lock"]
    CPL --> CAT["Database::catalog"]
    CAT --> SCH["TableHandle::schema"]

    DDL --> VFL["MaterializedView::fallback_lock (ascending ViewId)"]
    VFL --> CAL["Database::commit_assign_lock"]
    CAL --> TXN["TxnManager::state"]
    CAL --> WAB["WalManager::append_buf"]

    DDL --> WSC["WalManager::sync_coord"]
    WSC --> WIO["WalManager::io_file"]
    WIO --> WAB

    DDL --> CPS["Database::commit_publish_state"]
    CPS --> TXN
    CPS --> CDC["CdcLog::inner"]
    CPS --> VR["ViewRegistry -> View::reservations -> View::inner"]
```

### Lock chains and ordering invariants

| Chain | Exact lock order (outermost -> innermost) | Source & key invariant |
| --- | --- | --- |
| **Storage & DML** | `checkpoint_gate` (R) -> `TableHandle::index_maintenance_lock` (R for writers, W for index vacuum batches) -> `TableHandle::unique_lock` -> `TableHandle::smo_lock` (R for point ops/non-splitting writes, W for compaction/split/vacuum/undo) -> `IndexHandle::smo_lock` -> `Frame::data` page latches | [btree/mod.rs](../src/btree/mod.rs). Optimistic latch coupling upgrades to `smo_lock.write()` only after releasing `smo_lock.read()` and page latches. During leaf split, `left_guard` and `next_guard` stay write-latched from snapshot through installation so a racing `HintSweeper` cannot be overwritten by a stale image. |
| **DDL & Catalog** | `checkpoint_gate` (R or W) -> `commit_ddl_gate` (W) -> `catalog_persist_lock` -> `Database::catalog` -> `TableHandle::schema` | [btree/mod.rs](../src/btree/mod.rs), [db.rs](../src/db/mod.rs). `create_table`, `create_table_with_indexes`, and `rename_table` take `checkpoint_gate.read()`; `alter_table_add_column`, `drop_index`, `drop_table`, and the short first and last step of `create_index` take `checkpoint_gate.write()`. So the columns of a table do not change while a row is written. `drop_view` takes `commit_ddl_gate.write()`. |
| **DML / DDL overlap (why no cycle)** | Writers holding `index_maintenance_lock` call `persist_catalog()` (`catalog_persist_lock`) after a B+ tree or index root split, while DDL holds `catalog_persist_lock` and descends into SMO locks. | [btree/mod.rs](../src/btree/mod.rs). Deadlock-free because **every** `catalog_persist_lock` holder that touches an SMO lock (`create_index`, `drop_index`, `drop_table`, `checkpoint`) also holds `checkpoint_gate.write()`, excluding all writers and vacuum outright. The one DDL path taking `checkpoint_gate.read()` + `catalog_persist_lock` on an existing table (`rename_table`) never takes `index_maintenance_lock`, `unique_lock`, or any `smo_lock`. |
| **Commit pipeline** | `checkpoint_gate` (R) -> `commit_ddl_gate` (R) -> optional per-view `MaterializedView::fallback_lock`s (ascending `ViewId`) -> Stage 1 (`commit_assign_lock` -> `TxnManager::state`, `WalManager::append_buf`) -> Stage 2 (`WalManager` chain) -> Stage 3 (`commit_publish_state` -> `TxnManager::state`, `CdcLog::inner`, `ViewRegistry` -> `View::reservations` -> `View::inner`) | [db.rs](../src/db/mod.rs), [view.rs](../src/dbsp/view.rs), [cdc/log.rs](../src/cdc/log.rs). `CdcLog::prepare_append` runs before Stage 1 with only `checkpoint_gate.read()` + `commit_ddl_gate.read()`, keeping `CdcLog::inner` a leaf. `reserve_ddl_commit_ts_locked` takes `commit_publish_state` before `TxnManager::state`, matching Stage 3. |
| **WAL manager** | `sync_coord` -> `io_file` -> `append_buf` | [manager.rs](../src/wal/manager.rs). `sync_coord` is **never** held across disk I/O (`write_all` / `sync_data`). `append_buf` is a nanosecond leaf lock swapped with `spare` during drains. |
| **Buffer pool** | Normal fetches: `PoolState` is released before acquiring `Frame::data` and never held across disk I/O. Reclamation (`free_pages_with_wal`, `collect_overflow_chain`): holds `PoolState` -> `ensure_unpinned` -> `Frame::data` / `DiskManager::alloc`. | [buffer_pool.rs](../src/storage/buffer_pool.rs). `ensure_unpinned` guarantees no pin holder can hold `Frame::data` while re-entering `PoolState` (e.g., for overflow allocation). |
| **Hint sweeper** | `checkpoint_gate.try_read()` -> `PoolState::try_lock()` -> `Frame::data::try_write()` -> `TxnManager::state.read()` | [hint_sweeper.rs](../src/mvcc/hint_sweeper.rs), [buffer_pool.rs](../src/storage/buffer_pool.rs). Never blocks while holding `PoolState` (try-locks only) and never takes `smo_lock`, preventing any inversion with writers, flushers, or eviction. |

---

## Related documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — High-level system overview across all seven layers.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — Exact binary layouts of `MetaPage`, `PaxLeaf`, `CatalogPage`, WAL frames, and `.clog` segments.
- [CDC.md](CDC.md) — Logical Z-set CDC log, WAL-to-CDC atomicity, durable slots, and retention.
- [INDEXES.md](INDEXES.md) — Secondary B+ tree index layout, unique enforcement, and vacuum pruning.
- [CONFIGURATION.md](CONFIGURATION.md) — Complete `DbConfig`, `GroupCommitConfig`, and `HintSweeperConfig` reference.
- [ERRORS.md](ERRORS.md) — Full `Error` enum catalog and recovery guidance.
- [RUST_API.md](RUST_API.md) — Embedding quickstart for Rust callers.
- [SQL.md](SQL.md) — SQL transaction commands (`BEGIN`, `COMMIT`, `ROLLBACK`, `VACUUM`, `CHECKPOINT`).
- [OPERATIONS.md](OPERATIONS.md) — Runtime metrics, `pax-inspect` verification, and operational procedures.
