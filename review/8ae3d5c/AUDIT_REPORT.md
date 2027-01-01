# Audit report: `8ae3d5c`

**storage**

- **Target:** `8ae3d5cc303f286819a7394d6f7c4156f92229fa` (2026-12-02 14:32:56 +0200), range the whole tree (root commit), without uncommitted changes
- **Plan / spec:** `docs/IMPLEMENTATION_PLAN.md`, `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md`, `docs/DBSP_ZSETS.md` of the same commit
- **Method:** read-only audit in three slices: two by separate read-only reviewers, `dbsp` and the seams by the orchestrator. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `8ae3d5c`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The first version of the engine has the right design: page layout, visibility rules, the order of commits and the log format are sound. But recovery, checkpoints and changes of pages during other work are not reliable. Twelve findings were reproduced with short programs, most of them in a single thread, among them lost and overwritten committed rows. Most were fixed by the following commits. Three findings are still reproducible at HEAD: F-015, F-016 and, in part, F-034.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 13 | 17 | 7 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:page-storage` | `src/page/*`, `src/storage/*`, `src/checksum.rs`, `src/bin/*`, `tests/pax_page_tests.rs`, `docs/STORAGE_FORMAT.md` | R-01 to R-10 |
| `sub:txn-core` | `src/btree/mod.rs`, `src/mvcc/*`, `src/wal/*`, `src/db.rs`, `src/exec/mod.rs`, `src/types.rs`, `src/error.rs`, `src/lib.rs`, the tests for MVCC, recovery, concurrency and scans, `docs/ARCHITECTURE.md`, `docs/IMPLEMENTATION_PLAN.md`, `README.md`, `Cargo.toml` | R-11 to R-22 |
| `sub:dbsp` | `src/dbsp/*`, `tests/dbsp_tests.rs`, `docs/DBSP_ZSETS.md` | R-23 to R-25 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Scans read pages without copying them | `sub:page-storage` | Met | `src/page/mod.rs:127-141`; what is wrong is which values they read | F-021 |
| R-02 | Leaf layout as documented | `sub:page-storage` | Met | `src/page/pax_leaf.rs:124-181` | - |
| R-03 | Short, middle and long strings are stored in three ways | `sub:page-storage` | Broken | the limits are right, but valid rows are refused | F-016, F-021 |
| R-04 | Pages can be compacted and split | `sub:page-storage` | Broken | not after a column was added | F-005 |
| R-05 | Page sizes from 8 to 64 KB | `sub:page-storage` | Met | `src/page/mod.rs:21-28`, `src/db.rs:96-111` | - |
| R-06 | Damage is detected | `sub:page-storage` | Partial | checksums are checked, the structure is not | F-033, F-039 |
| R-07 | The buffer pool loses nothing and writes the log first | `sub:page-storage` | Broken | `src/storage/buffer_pool.rs` | F-010, F-014, F-035 |
| R-08 | Free pages are used again safely | `sub:page-storage` | Broken | `src/storage/disk.rs:147-175` | F-002, F-013, F-022, F-030, F-038 |
| R-09 | `pax-inspect` checks a database | `sub:page-storage` | Partial | the checks exist | F-034 |
| R-10 | Bitmaps and columns can be used by Arrow directly | `sub:page-storage` | Met | `src/page/pax_leaf.rs:154-155, 607-611` | - |
| R-11 | The tree keeps all versions of a row together and finds every row | `sub:txn-core` | Broken | `src/btree/mod.rs` | F-008, F-011, F-003, F-016 |
| R-12 | Snapshot isolation | `sub:txn-core` | Partial | the rules are right | F-011, F-020 |
| R-13 | The first writer wins, the second gets a conflict | `sub:txn-core` | Partial | except while a commit is being synced | F-019 |
| R-14 | Abort restores the state before | `sub:txn-core` | Broken | `src/btree/mod.rs:1068-1195` | F-004, F-023, F-017 |
| R-15 | Vacuum keeps what a reader needs | `sub:txn-core` | Partial | right for transactions, not for older times | F-026 |
| R-16 | A commit is saved when it returns | `sub:txn-core` | Partial | records have checksums, and a torn end is cut off | F-025, F-014, F-029 |
| R-17 | Recovery restores all committed data | `sub:txn-core` | Broken | `src/wal/recovery.rs` | F-001, F-002, F-003, F-009, F-012, F-024 |
| R-18 | Checkpoints are safe | `sub:txn-core` | Broken | `src/db.rs:523-569` | F-006, F-007, F-036 |
| R-19 | `ALTER TABLE ADD COLUMN` without rewriting | `sub:txn-core` | Broken | works for pages with space and without other writers | F-005, F-015, F-017, F-030 |
| R-20 | Changes reach views in the order of commits | `sub:txn-core` | Partial | right under `commit_order_lock` | F-018, F-020, F-026 |
| R-21 | Rows have weights, and weight 0 removes a row | `sub:txn-core` | Partial | the removal is right | F-004, F-009, F-040 |
| R-22 | Scans with predicates and sums | `sub:txn-core` | Partial | ranges and projections are right | F-027, F-032, F-011 |
| R-23 | Views are checked at registration | `sub:dbsp` | Missing | `src/db.rs:443-515` | F-018 |
| R-24 | Views give the same result as a full computation | `sub:dbsp` | Partial | right for positive weights and Int64 or Float64 | F-028, F-031 |
| R-25 | Distinct, join and the algebra of Z-sets | `sub:dbsp` | Met | `src/dbsp/operator.rs`, `src/dbsp/zset.rs`; the join matches NULL with NULL, which the documents do not mention | - |

## 4. Canonical findings

### F-001: Replay of in-place updates runs out of space, and committed rows vanish without an error

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:txn-core` / R-04, R-17
- **Location:** `src/wal/recovery.rs:215-225, 246-255`, `src/btree/mod.rs:703-714`, `src/page/pax_leaf.rs:1309-1333`
- **Issue and failure scenario:** 100 transactions insert a row with a short text and update its number. Replay writes all columns again for each update, also the text, so the page is full too early. The error `PageFull` is dropped by `let _ =`, and the page counts as up to date.
- **Evidence:** the scenario with 16 KB pages: 84 of 100 committed rows are right after reopening.
- **Fix and regression test:** log and replay only the changed columns, and let every replay error stop recovery. Test: this scenario.
- **At HEAD:** fixed by `c2aa358`

### F-002: After a restart, the free list hands out pages that are in use

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:page-storage` / R-08, R-17
- **Location:** `src/wal/recovery.rs:362-369`, `src/storage/disk.rs:147-157`
- **Issue and failure scenario:** A vacuum frees pages and a checkpoint stores the head of the free list. Committed inserts use these pages. After reopening, the old head is used again, and the next insert overwrites them.
- **Evidence:** delete a 20 KB value, vacuum, checkpoint, insert a second value, reopen, insert a third one: the committed second value has changed. `allocate_page` does not check that the page is free.
- **Fix and regression test:** rebuild the list during recovery from the pages in use. Test: this sequence.
- **At HEAD:** fixed. `recover_free_list`

### F-003: New rows get the IDs of existing rows after a restart

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:txn-core` / R-11, R-17
- **Location:** `src/db.rs:163-164, 573-607`
- **Issue and failure scenario:** The next row ID is taken from the catalog, which may be old, and from the last leaf. If a vacuum has emptied that leaf, only the old number remains.
- **Evidence:** insert 2,000 rows, delete the last 800, vacuum, reopen, insert: the new row gets ID 810, which a live row has, and `get` returns the other row's value. `.unwrap_or(0)` also hides read errors.
- **Fix and regression test:** use the lower bound of the leaf, or log the highest ID. Test: this scenario.
- **At HEAD:** fixed for live rows (`src/db/mod.rs:1629`)

### F-004: Abort writes old values into another transaction's committed row

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:txn-core` / R-14, R-21
- **Location:** `src/btree/mod.rs:1143-1191`, `src/page/pax_leaf.rs:777-779`
- **Issue and failure scenario:** Undo remembers page and slot. A vacuum or a full page moves rows to other slots. An abort then restores the old values or weight in a slot that now belongs to someone else, without checking the owner.
- **Evidence:** T1 inserts and updates a row, a vacuum moves it, T2 commits the value 555 in the free slot, T1 aborts: the committed row reads 100.
- **Fix and regression test:** find the row by its ID and transaction. Test: this scenario for values and weights.
- **At HEAD:** fixed by `f3bd07b`

### F-005: Vacuum or a write panics after ADD COLUMN on a full page, and the table stays unusable

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:page-storage` / R-04, R-19
- **Location:** `src/page/pax_leaf.rs:743-761, 1626-1638`, `src/page/mod.rs:217`
- **Issue and failure scenario:** The rows of a well filled page do not fit any more with one more column. The code then uses a layout that is larger than the page. The assertion fails while locks are held, so every later access panics, also after a restart as soon as the page is written.
- **Evidence:** 809 rows in 32 KB pages, add a nullable text column, `vacuum`: panic, and the next `get` panics too.
- **Fix and regression test:** keep the old columns or split if the page is too full, and check in `ALTER` that the schema fits into a page. Test: full pages with fixed, short and long defaults.
- **At HEAD:** the panic is fixed (`rebuild_layout`). Long defaults were not checked

### F-006: A checkpoint deletes the log of transactions that commit while it runs

- **Severity / Confidence / Category:** Critical / Confirmed / concurrency
- **Slice / Req ID:** `sub:txn-core` / R-18
- **Location:** `src/db.rs:523-547`, `src/wal/manager.rs:157-172`
- **Issue and failure scenario:** The checkpoint writes page P. Another thread changes P and commits. The checkpoint finds no active transaction and empties the log, including records still in memory. A crash loses the commit.
- **Evidence:** nothing keeps writers out between `flush_all` and `reset_with_checkpoint`, and the latter clears `pending`.
- **Fix and regression test:** a lock that writers share and the checkpoint takes alone. Test: a commit from a hook between the two steps.
- **At HEAD:** fixed by `8e7e904`, and later made shorter

### F-007: A crash during a checkpoint can lose the state of all transactions

- **Severity / Confidence / Category:** Critical / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-18
- **Location:** `src/wal/manager.rs:167-170`
- **Issue and failure scenario:** The log is cut to length 0 before the new checkpoint record is written. Only the log knows which transactions have committed. After a crash in between, all tables look empty, and the numbers of old transactions are used again.
- **Evidence:** the order of `set_len(0)`, `write_all`, `sync_data`. Status `None` counts as not visible.
- **Fix and regression test:** write a new file, sync it, rename it. Test: stop after `set_len`.
- **At HEAD:** fixed by `a1d3a36`. `replace_file`

### F-008: A crash in the middle of a page split makes committed rows unreachable

- **Severity / Confidence / Category:** Critical / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-11, R-17
- **Location:** `src/btree/mod.rs:486-529, 558-641`, `src/db.rs:667-670`
- **Issue and failure scenario:** A split writes several independent records. If only the first is on disk, the right half is not in its parent, and `get`, `update` and `delete` do not find its rows. The new root is saved even later, outside the lock.
- **Evidence:** `LeafSplit`, the image of the neighbour, the images of the parents and the catalog are appended one by one, and the log flushes itself at 1 MB.
- **Fix and regression test:** one record for the whole split. Test: cut the log after each record.
- **At HEAD:** fixed by `5469c37`

### F-009: Each start undoes old transactions again and can overwrite newer rows

- **Severity / Confidence / Category:** Critical / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-17, R-21
- **Location:** `src/wal/recovery.rs:455-504`
- **Issue and failure scenario:** Recovery undoes a transaction that was open at the crash, but does not log that. The freed slot goes to a new row. At the next start without a checkpoint, the old transaction is undone again, and its old values or weight are written into the new row.
- **Evidence:** the undo of `InsertSlot` and `MarkDeleted` checks the transaction, that of `UpdateInPlace` and `UpdateWeight` does not.
- **Fix and regression test:** check the owner, and log the end of the undo. Test: crash, reopen, insert, reopen.
- **At HEAD:** fixed. Undo is logical since `f3bd07b`

### F-010: One failed read or write makes the buffer pool forget changed pages

- **Severity / Confidence / Category:** Critical / Confirmed / bug
- **Slice / Req ID:** `sub:page-storage` / R-07
- **Location:** `src/storage/buffer_pool.rs:153-165, 264-269, 319-323`
- **Issue and failure scenario:** `dirty` is cleared, and the page is removed from the table, before the write. If the disk is full, the page is never written again, but the next checkpoint succeeds and empties the log. After a failed read, the frame keeps the number of its old page; when it is reused later, it removes the valid entry of that page.
- **Evidence:** `dirty.swap(false)` comes before `write_page(..)?` in three places; `read_page(page_id)?` returns without resetting the frame.
- **Fix and regression test:** change the state only after success, and release the frame on errors. Test: fail each read and write once.
- **At HEAD:** fixed (`src/storage/buffer_pool.rs:500-558, 1186`)

### F-011: A scan misses committed rows if a page is split while it runs

- **Severity / Confidence / Category:** Critical / Confirmed / concurrency
- **Slice / Req ID:** `sub:txn-core` / R-11, R-12, R-22
- **Location:** `src/exec/mod.rs:77-83, 146-151`
- **Issue and failure scenario:** The scan collects all leaf numbers and releases the lock. A split then moves half of a leaf to a new page that is not in the list. Views that are filled at that moment stay wrong.
- **Evidence:** `collect_leaves_in_range` returns before the first page is read.
- **Fix and regression test:** check for splits and search again. Test: split from a hook.
- **At HEAD:** fixed by `aa4f633`, later by an epoch

### F-012: A half written page is skipped during recovery, and its rows are gone

- **Severity / Confidence / Category:** Critical / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-17, R-18
- **Location:** `src/wal/recovery.rs:207, 243, 269, 289, 311`
- **Issue and failure scenario:** Power fails while a page is overwritten, so its checksum is wrong. The log has only small records for it since the last checkpoint. `if let Ok(buf) = load_page(..)` skips them, and the start succeeds.
- **Evidence:** there is no full image at the first change after a checkpoint.
- **Fix and regression test:** log the old content before overwriting, and let the read error stop recovery. Test: replace half of a page with older bytes.
- **At HEAD:** fixed. `src/wal/old_bytes.rs`

### F-013: Freeing an overflow page that is being read or written can give it two owners

- **Severity / Confidence / Category:** Critical / Confirmed / concurrency
- **Slice / Req ID:** `sub:page-storage` / R-08
- **Location:** `src/storage/buffer_pool.rs:311-323, 410-426`
- **Issue and failure scenario:** `free_overflow_chain` leaves a pinned page in the pool but marks it free on disk. The old content can be written over that mark later. Its bytes 32 to 36 are then used as the next free page, which may be in use.
- **Evidence:** the page is freed on disk whether its frame was released or not, and `flush_all` writes without a pin.
- **Fix and regression test:** do not free a page that is in use. Test: scans of long values with vacuum and checkpoint in a small pool.
- **At HEAD:** fixed (`src/storage/buffer_pool.rs:1356-1430`)

### F-014: Pages can reach the disk before their log records

- **Severity / Confidence / Category:** High / Confirmed / concurrency
- **Slice / Req ID:** `sub:page-storage` / R-07, R-16
- **Location:** `src/storage/buffer_pool.rs:297-323`, `src/wal/manager.rs:93`
- **Issue and failure scenario:** `flush_all` flushes the log once and then writes pages that may have changed since. After a crash, the log does not know these changes, and their LSNs and transaction numbers are used again. Later records for the page are skipped, or a row of the lost transaction becomes visible.
- **Evidence:** `max_dirty_lsn` is computed before the loop. With `sync_on_commit = false`, the log is not synced before pages at all.
- **Fix and regression test:** flush up to the LSN of each page while it is latched. Test: a change from a hook between the two steps.
- **At HEAD:** fixed (`src/storage/buffer_pool.rs:1188`)

### F-015: Rows that are written during ADD COLUMN get wrong values in the new column

- **Severity / Confidence / Category:** High / Confirmed / concurrency
- **Slice / Req ID:** `sub:txn-core` / R-19
- **Location:** `src/btree/mod.rs:292-311, 330-331, 434`, `src/db.rs:278-292`
- **Issue and failure scenario:** A writer reads the schema before it has the lock. If a column is added and the page is rebuilt in between, it writes one value too few, and the new column has 0 or the value of an older row instead of its default. On the slow path, it rebuilds the page with the old schema, which drops the new column for all rows of the page.
- **Evidence:** `schema_snapshot()` is called before `smo_lock`, and a page with more columns than the schema is accepted.
- **Fix and regression test:** read the schema under the lock, and let `ALTER` take it alone. Test: a hook after `schema_snapshot`.
- **At HEAD:** **still present, and reproduced.** `src/btree/mod.rs:1017` and `:1410` read the schema before they hold the leaf, and `add_column_as` (`src/db/catalog.rs:698`) holds `checkpoint_gate` only shared, as writers do. `writable_table` and `admit_row` do not keep it out. 6 of 8,781 rows that were inserted during `ALTER TABLE` read 0 instead of the default 7. Since `c2aa358`, a crash at that moment also leaves a database that does not open; see the report of `c2aa358`

### F-016: Valid rows with several long strings are refused

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:page-storage` / R-03, R-11
- **Location:** `src/page/pax_leaf.rs:78-96, 804-810, 918-919, 1258-1263`, `src/btree/mod.rs:476`
- **Issue and failure scenario:** Values up to an eighth of the page stay in the page, however many a row has. If the second row does not fit, the page cannot be split, because it holds only one row. Each attempt also loses a page.
- **Evidence:** 32 KB pages: of 10 rows with 3 strings of 3,400 bytes, 1 is stored. Rows with 2 strings of 3,000 bytes after 600 short rows: none. Rows with 9 strings of 4,000 bytes: none. The error is `cannot split single row … MVCC version chain`.
- **Fix and regression test:** allow a split with an empty right page, lay out the page for the new row, and move the longest values to overflow pages if the row still does not fit. Test: these three cases.
- **At HEAD:** **still present, and reproduced** with the same three results. `docs/OPERATIONS.md` explains the error only with many open transactions

### F-017: Commit panics if a column was added after the write, and the transaction never ends

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:txn-core` / R-14, R-19
- **Location:** `src/db.rs:831-849`, `src/dbsp/zset.rs:402-441`
- **Issue and failure scenario:** `commit` sets `finished` first and then builds the deltas with the new schema, which reads beyond the end of the row. `Drop` does not abort any more, so the rows stay locked, and neither vacuum nor the checkpoint can clean up. Each error in `commit` has the same effect.
- **Evidence:** insert, add a column, commit: panic at `zset.rs:441`.
- **Fix and regression test:** set `finished` at the end, and add defaults for missing columns. Test: this sequence.
- **At HEAD:** fixed by `4317143`

### F-018: A faulty view makes saved commits fail, or all later commits panic

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:dbsp` / R-20, R-23
- **Location:** `src/db.rs:844-850`, `src/dbsp/view.rs:255-288`, `src/dbsp/zset.rs:380`
- **Issue and failure scenario:** Views are updated after the commit is saved. If that fails, the caller gets an error for a transaction that took effect, and repeating it stores the rows twice. Columns are not checked at registration. A wrong one panics while `commit_order_lock` is held.
- **Evidence:** a join on column 7 of a table with one column is accepted; the first commit panics, and so does every later one. A view with a predicate on a timestamp: `commit` returns an error, but the row is there.
- **Fix and regression test:** check views at registration, and do everything that can fail before the commit record. Test: both cases.
- **At HEAD:** fixed by `685ad5a` and `4317143`

### F-019: An update can report a missing row instead of a conflict

- **Severity / Confidence / Category:** High / Confirmed / concurrency
- **Slice / Req ID:** `sub:txn-core` / R-13
- **Location:** `src/mvcc/txn.rs:96, 130-140, 227, 264-268`
- **Issue and failure scenario:** T2 is committing with number N, and its log is being synced. T1 starts and gets N as its read time. It sees the old row, but its update returns `Ok(false)`, as if the row did not exist. The caller loses the update.
- **Evidence:** `is_visible_locked` looks at `active_txns`, `check_modifiable` only at the number.
- **Fix and regression test:** report a conflict if the deleting transaction was active. Test: pause a commit during its sync.
- **At HEAD:** fixed. Transactions read at the last published commit

### F-020: `latest_commit_ts` counts commits that are not finished

- **Severity / Confidence / Category:** High / Confirmed / concurrency
- **Slice / Req ID:** `sub:txn-core` / R-12, R-20
- **Location:** `src/mvcc/txn.rs:108-120, 130-140`
- **Issue and failure scenario:** A reader that fetches changes up to the latest number misses a commit that is still being synced, and starts after it the next time. The change never arrives.
- **Evidence:** `next_commit_ts` is raised before the log is flushed.
- **Fix and regression test:** return the last number up to which all commits are finished. Test: read during a paused commit.
- **At HEAD:** fixed. `published_commit_ts`

### F-021: Scans fail on long values of rows that they cannot see

- **Severity / Confidence / Category:** High / Confirmed / concurrency
- **Slice / Req ID:** `sub:page-storage` / R-01, R-03, R-22
- **Location:** `src/page/pax_leaf.rs:692-698`, `src/exec/mod.rs:81-119`
- **Issue and failure scenario:** The scan reads the overflow pages of all rows of a page, also of deleted and uncommitted ones, without any lock. If an abort or vacuum frees them meanwhile, the scan reports a damaged page although the database is fine.
- **Evidence:** the loop skips only NULL.
- **Fix and regression test:** read only values of visible rows. Test: scans of long values with aborts and vacuum.
- **At HEAD:** fixed (`src/page/pax_leaf.rs:1077-1091`)

### F-022: Overflow pages are freed on disk before the log knows that nothing uses them

- **Severity / Confidence / Category:** High / Confirmed / bug
- **Slice / Req ID:** `sub:page-storage` / R-08, R-16
- **Location:** `src/storage/disk.rs:164-175`, `src/btree/mod.rs:440-456, 1240-1256`
- **Issue and failure scenario:** After a crash, the old page is back, and its rows point to pages that are marked as free. Scans of this column fail until the next vacuum.
- **Evidence:** `free_page` writes at once; no one flushes the log first.
- **Fix and regression test:** flush the log up to the LSN first. Test: a crash after `free_page`.
- **At HEAD:** fixed (`src/storage/buffer_pool.rs:1395-1407`)

### F-023: A failed update can be committed as a deletion

- **Severity / Confidence / Category:** High / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-14
- **Location:** `src/btree/mod.rs:733-796`, `src/db.rs:718-733`
- **Issue and failure scenario:** The update marks the old version as deleted and then fails to write the new one. If the program handles the error and commits, the row is gone.
- **Evidence:** `insert_row(..)?` follows the logged `MarkDeleted`, and nothing forces an abort.
- **Fix and regression test:** allow only an abort after such an error. Test: a page full of versions.
- **At HEAD:** mostly fixed by `e15dc63`. One case remains, see its report

### F-024: Replay with a newer catalog drops inserts

- **Severity / Confidence / Category:** High / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-17, R-19
- **Location:** `src/wal/recovery.rs:105-112, 215-225`
- **Issue and failure scenario:** The catalog page with a new column reaches the disk before the pages with the old number of columns. Replay then uses the new schema, the page refuses the row, and the error is ignored.
- **Evidence:** the schemas come from the page on disk, and `insert_row_at_slot` returns `PageFull` for a page with fewer columns.
- **Fix and regression test:** use the columns of the page. Test: write the catalog early, then crash.
- **At HEAD:** fixed by `c2aa358`

### F-025: Errors while writing the log damage it or are forgotten

- **Severity / Confidence / Category:** High / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-16
- **Location:** `src/wal/manager.rs:104-119`
- **Issue and failure scenario:** If the disk is full, half a record stays in the file, and later commits are written behind it. Recovery stops there and deletes them. If a sync fails, `pending` is already empty, so the next flush reports success.
- **Evidence:** `pending.clear()` comes before `sync_data()?`, and the file is never cut back.
- **Fix and regression test:** cut the file back, and refuse commits after a failed sync. Test: a file that fails once.
- **At HEAD:** fixed. `repair_write_cursor`, and failed syncs are final

### F-026: Inserts remove old versions, so `diff_zset` and `snapshot_zset` are silently wrong

- **Severity / Confidence / Category:** High / Confirmed / missing-req
- **Slice / Req ID:** `sub:txn-core` / R-15, R-20
- **Location:** `src/btree/mod.rs:419-428`, `src/exec/mod.rs:133-172`
- **Issue and failure scenario:** A full page is vacuumed by the next insert. A consumer that asks for the changes since an older time then gets the new version of a row but not the removal of the old one, without an error.
- **Evidence:** the insert path uses only the oldest active transaction as its limit.
- **Fix and regression test:** remember the limit for each table and refuse older ranges. Test: this case.
- **At HEAD:** not applicable. The functions are gone

### F-027: `OR` loses rows if one side is NULL

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:txn-core` / R-22
- **Location:** `src/exec/mod.rs:200-209`
- **Issue and failure scenario:** `cpu > 5 OR ok` must keep a row with `cpu` NULL and `ok` true. It is dropped from scans, sums and views.
- **Evidence:** a view with this predicate has 0 rows instead of 1. `arrow_arith::boolean::or` returns NULL if either side is NULL.
- **Fix and regression test:** `or_kleene` and `and_kleene`. Test: this row.
- **At HEAD:** fixed (`crates/fdb-query/src/exec/mod.rs:681`)

### F-028: Sums silently ignore some number types

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:dbsp` / R-24
- **Location:** `src/dbsp/operator.rs:283-300`
- **Issue and failure scenario:** `SumF64` of an Int32 column and `SumI64` of a UInt64 column are always 0. No error is reported.
- **Evidence:** a view with the values 5 (Int32) and 6 (UInt64) returns `SumF64(0.0)` and `SumI64(0)`.
- **Fix and regression test:** support all number types, and refuse others at registration. Test: each sum with each type.
- **At HEAD:** fixed

### F-029: Two processes can open the same database

- **Severity / Confidence / Category:** High / Confirmed / missing-req
- **Slice / Req ID:** `sub:txn-core` / R-16
- **Location:** `src/db.rs:95-134`, `src/wal/manager.rs:27-44`
- **Issue and failure scenario:** The second one runs recovery on files that are in use, undoes the open transactions of the first, and both write to the log at their own position.
- **Evidence:** no lock is taken.
- **Fix and regression test:** lock a file before reading anything. Test: the second open fails.
- **At HEAD:** fixed by `0519f7b`

### F-030: A table that does not fit into the catalog page blocks all later checkpoints

- **Severity / Confidence / Category:** High / Confirmed / bug
- **Slice / Req ID:** `sub:page-storage` / R-08, R-19
- **Location:** `src/page/meta.rs:123-128`, `src/db.rs:255-269, 286-293`
- **Issue and failure scenario:** `create_table` returns an error but leaves the table in memory. From then on the catalog can never be saved, so each checkpoint fails and the log grows. `ALTER TABLE` has the same order.
- **Evidence:** the table is registered before `persist_catalog_locked()?`.
- **Fix and regression test:** build the catalog page first. Test: create tables until it fails, then run a checkpoint.
- **At HEAD:** fixed. `prospective_catalog_page`

### F-031: A group is dropped although rows with opposite weights remain

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:dbsp` / R-24
- **Location:** `src/dbsp/operator.rs:441-444`
- **Issue and failure scenario:** A group with one row of weight +1 and one of weight -1 has the total weight 0, and its state is deleted. If the negative row is removed later, the sum is wrong for good.
- **Evidence:** values 5 (+1) and 7 (-1), then delete the second: the view has the sum 7, a new view has 5.
- **Fix and regression test:** delete a group only if it has no rows. Test: this case.
- **At HEAD:** the same rule (`crates/fdb-query/src/dbsp/operator.rs:615`), but without effect as far as I can see, because tables no longer have weights

### F-032: Predicates on timestamps always fail

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:txn-core` / R-22
- **Location:** `src/exec/mod.rs:245`
- **Issue and failure scenario:** The value is compared as an Int64, and Arrow refuses to compare different types.
- **Evidence:** a view with `ts > 0` makes the next commit return an error.
- **Fix and regression test:** use a timestamp value. Test: each comparison with each type.
- **At HEAD:** fixed by `4317143`

### F-033: Strings from disk are used without checking their position

- **Severity / Confidence / Category:** Medium / Confirmed / security
- **Slice / Req ID:** `sub:page-storage` / R-06
- **Location:** `src/page/pax_leaf.rs:680-712`
- **Issue and failure scenario:** A page with a valid checksum, for example from a crafted file, can hold a string that points outside the page. Arrow then reads foreign memory, and invalid UTF-8 becomes a `&str`.
- **Evidence:** `new_unchecked` with a comment that the bounds were checked when writing.
- **Fix and regression test:** check the views when a page is loaded. Test: changed views with a new checksum.
- **At HEAD:** fixed. `validate_for_schema` and checks of the views

### F-034: `pax-inspect` panics on damaged files and calls healthy ones damaged

- **Severity / Confidence / Category:** Medium / Confirmed / bug
- **Slice / Req ID:** `sub:page-storage` / R-09
- **Location:** `src/bin/pax-inspect.rs:49-58, 418-436, 529-548`
- **Issue and failure scenario:** A zeroed first page gives the page size 0 and a division by zero. Broken links end in `assert!`, and a cycle in the tree overflows the stack. A page that was allocated but never written counts as damage. The tool stops at the first problem.
- **Evidence:** the page size is used without a check; the tree check has no limit of depth.
- **Fix and regression test:** check the page size, report errors, and go on. Test: changed and zeroed bytes in each page.
- **At HEAD:** **partly present, and reproduced.** With a zeroed first page or a changed page size, all commands panic (`src/storage/disk.rs:197`, `src/page/mod.rs:96`)

### F-035: A frame is visible under its new number before it has the content

- **Severity / Confidence / Category:** Medium / Plausible / concurrency
- **Slice / Req ID:** `sub:page-storage` / R-07
- **Location:** `src/storage/buffer_pool.rs:272-285`
- **Issue and failure scenario:** `replace_page` enters the page into the table first and copies the content afterwards. A scan in between reads the rows of another page.
- **Evidence:** the latch is taken only after the table was changed. It was not shown that the page can really be evicted in that time.
- **Fix and regression test:** copy first. Test: a hook between the steps.
- **At HEAD:** fixed. `FrameState::Loading`

### F-036: The list of transactions and the log grow without limit

- **Severity / Confidence / Category:** Medium / Confirmed / perf
- **Slice / Req ID:** `sub:txn-core` / R-18
- **Location:** `src/mvcc/txn.rs:57, 99, 180-186`, `src/wal/manager.rs:122-128`
- **Issue and failure scenario:** Each transaction, also one that only reads, stays in memory and in every checkpoint. There is no automatic checkpoint, and recovery loads the whole log into memory.
- **Evidence:** nothing removes entries from `statuses`; `std::fs::read` of the log.
- **Fix and regression test:** forget old transactions, and run checkpoints by size. Test: many small transactions.
- **At HEAD:** fixed. `settle` and `frame_iter`

### F-037: The tests do not cover what the plan says they do

- **Severity / Confidence / Category:** Medium / Confirmed / test-gap
- **Slice / Req ID:** `sub:txn-core` / R-12, R-17, R-18
- **Location:** `tests/concurrency_tests.rs:100-122`, `tests/recovery_tests.rs`, `tests/vectorized_scan_tests.rs:131`
- **Issue and failure scenario:** Vacuum and checkpoint run only after all writers have ended, and results of scans are not checked. Recovery has one scenario, without updates, long values, `ALTER` or a second crash. `ALTER` is tested with one row.
- **Evidence:** all 16 tests pass, although twelve findings of this report were reproduced with short programs.
- **Fix and regression test:** the tests of section 6.
- **At HEAD:** much better. Tests with writers during `ALTER TABLE` are still missing

### F-038: Overflow pages of replaced values are never freed

- **Severity / Confidence / Category:** Low / Confirmed / bug
- **Slice / Req ID:** `sub:page-storage` / R-08
- **Location:** `src/page/pax_leaf.rs:1359-1362`, `src/wal/recovery.rs:316-317, 417-418`
- **Issue and failure scenario:** If a transaction replaces its own long value by a short one, only a counter changes. Recovery also forgets the pages of rows that it removes.
- **Evidence:** the freed pages are not returned to the caller.
- **Fix and regression test:** return and free them. Test: count the pages.
- **At HEAD:** not checked

### F-039: A damaged chain of overflow pages can use all memory

- **Severity / Confidence / Category:** Low / Confirmed / perf
- **Slice / Req ID:** `sub:page-storage` / R-06
- **Location:** `src/storage/buffer_pool.rs:374-390`
- **Issue and failure scenario:** Up to 4 GiB are reserved by a length from the page, and a cycle ends only after 1,000,000 pages.
- **Evidence:** `out` is compared with `total_len` only at the end.
- **Fix and regression test:** stop when `out` is longer than `total_len`. Test: a cycle with valid checksums.
- **At HEAD:** still present (`src/storage/buffer_pool.rs:1317-1343`), by reading

### F-040: Adding to a weight can overflow

- **Severity / Confidence / Category:** Low / Confirmed / bug
- **Slice / Req ID:** `sub:txn-core` / R-21
- **Location:** `src/btree/mod.rs:861`
- **Issue and failure scenario:** Near the limit of i64 the weight wraps around in release builds. Debug builds panic while the page is latched.
- **Evidence:** `old_w + delta_w` is not checked.
- **Fix and regression test:** `checked_add`. Test: the limit.
- **At HEAD:** not applicable. The function is gone

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:txn-core`: Replay of in-place updates runs out of space, and committed rows vanish without an error. At HEAD: fixed by `c2aa358`
- F-002 (Critical), `sub:page-storage`: After a restart, the free list hands out pages that are in use. At HEAD: fixed
- F-003 (Critical), `sub:txn-core`: New rows get the IDs of existing rows after a restart. At HEAD: fixed for live rows (`src/db/mod
- F-004 (Critical), `sub:txn-core`: Abort writes old values into another transaction's committed row. At HEAD: fixed by `f3bd07b`
- F-005 (Critical), `sub:page-storage`: Vacuum or a write panics after ADD COLUMN on a full page, and the table stays unusable. At HEAD: the panic is fixed (`rebuild_layout`)
- F-006 (Critical), `dom:concurrency-perf`: A checkpoint deletes the log of transactions that commit while it runs. At HEAD: fixed by `8e7e904`, and later made shorter
- F-007 (Critical), `sub:txn-core`: A crash during a checkpoint can lose the state of all transactions. At HEAD: fixed by `a1d3a36`
- F-008 (Critical), `sub:txn-core`: A crash in the middle of a page split makes committed rows unreachable. At HEAD: fixed by `5469c37`
- F-009 (Critical), `sub:txn-core`: Each start undoes old transactions again and can overwrite newer rows. At HEAD: fixed
- F-010 (Critical), `sub:page-storage`: One failed read or write makes the buffer pool forget changed pages. At HEAD: fixed (`src/storage/buffer_pool
- F-011 (Critical), `dom:concurrency-perf`: A scan misses committed rows if a page is split while it runs. At HEAD: fixed by `aa4f633`, later by an epoch
- F-012 (Critical), `sub:txn-core`: A half written page is skipped during recovery, and its rows are gone. At HEAD: fixed
- F-013 (Critical), `dom:concurrency-perf`: Freeing an overflow page that is being read or written can give it two owners. At HEAD: fixed (`src/storage/buffer_pool
- F-014 (High), `dom:concurrency-perf`: Pages can reach the disk before their log records. At HEAD: fixed (`src/storage/buffer_pool
- F-015 (High), `dom:concurrency-perf`: Rows that are written during ADD COLUMN get wrong values in the new column. At HEAD: still present, and reproduced
- F-016 (High), `sub:page-storage`: Valid rows with several long strings are refused. At HEAD: still present, and reproduced with the same three results
- F-017 (High), `sub:txn-core`: Commit panics if a column was added after the write, and the transaction never ends. At HEAD: fixed by `4317143`
- F-018 (High), `sub:dbsp`: A faulty view makes saved commits fail, or all later commits panic. At HEAD: fixed by `685ad5a` and `4317143`
- F-019 (High), `dom:concurrency-perf`: An update can report a missing row instead of a conflict. At HEAD: fixed
- F-020 (High), `dom:concurrency-perf`: `latest_commit_ts` counts commits that are not finished. At HEAD: fixed
- F-021 (High), `dom:concurrency-perf`: Scans fail on long values of rows that they cannot see. At HEAD: fixed (`src/page/pax_leaf
- F-022 (High), `sub:page-storage`: Overflow pages are freed on disk before the log knows that nothing uses them. At HEAD: fixed (`src/storage/buffer_pool
- F-023 (High), `sub:txn-core`: A failed update can be committed as a deletion. At HEAD: mostly fixed by `e15dc63`
- F-024 (High), `sub:txn-core`: Replay with a newer catalog drops inserts. At HEAD: fixed by `c2aa358`
- F-025 (High), `sub:txn-core`: Errors while writing the log damage it or are forgotten. At HEAD: fixed
- F-026 (High), `sub:txn-core`: Inserts remove old versions, so `diff_zset` and `snapshot_zset` are silently wrong. At HEAD: not applicable
- F-027 (High), `sub:txn-core`: `OR` loses rows if one side is NULL. At HEAD: fixed (`crates/fdb-query/src/exec/mod
- F-028 (High), `sub:dbsp`: Sums silently ignore some number types. At HEAD: fixed
- F-029 (High), `sub:txn-core`: Two processes can open the same database. At HEAD: fixed by `0519f7b`
- F-030 (High), `sub:page-storage`: A table that does not fit into the catalog page blocks all later checkpoints. At HEAD: fixed

**Tier 2: optional or polish (Medium, Low)**

- F-031 (Medium), `sub:dbsp`: A group is dropped although rows with opposite weights remain. At HEAD: the same rule (`crates/fdb-query/src/dbsp/operator
- F-032 (Medium), `sub:txn-core`: Predicates on timestamps always fail. At HEAD: fixed by `4317143`
- F-033 (Medium), `dom:security`: Strings from disk are used without checking their position. At HEAD: fixed
- F-034 (Medium), `sub:page-storage`: `pax-inspect` panics on damaged files and calls healthy ones damaged. At HEAD: partly present, and reproduced
- F-035 (Medium), `dom:concurrency-perf`: A frame is visible under its new number before it has the content. At HEAD: fixed
- F-036 (Medium), `dom:concurrency-perf`: The list of transactions and the log grow without limit. At HEAD: fixed
- F-037 (Medium), `dom:testing`: The tests do not cover what the plan says they do. At HEAD: much better
- F-038 (Low), `sub:page-storage`: Overflow pages of replaced values are never freed. At HEAD: not checked
- F-039 (Low), `sub:page-storage`: A damaged chain of overflow pages can use all memory. At HEAD: still present (`src/storage/buffer_pool
- F-040 (Low), `sub:txn-core`: Adding to a weight can overflow. At HEAD: not applicable

## 6. High-leverage adversarial and differential tests to add

- Cut the log after every record of a random workload (splits, updates, aborts, `ALTER`), open, insert, open again, and compare with a model by `get` and by scan.
- Writers that commit during repeated checkpoints and vacuums. Copy the files at random times, open the copies, and look for every confirmed commit.
- A disk that fails the n-th read or write, for each n, with a pool of 16 frames.
- Pages filled to 80 and 100 %, then 1 to 8 new columns with fixed, short and long defaults, with a transaction open.
- Scans with a known number of rows, with splits, long values and aborts at the same time.
- Random weights, also negative ones, in all views, compared with a full computation.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `8ae3d5c`, debug build | 16 passed, 0 failed, 0 ignored |
| Short programs at `8ae3d5c` (12 findings) and at HEAD (rows written during `ALTER TABLE`, rows with several long strings, `pax-inspect`) | reproduced as described in the findings marked "reproduced" |

**Not verified**

- Findings that are not marked "reproduced" were found by reading. The races and crash windows among them may be rare.
- `pax-bench` was read only for how it uses the engine.
- Whether new files survive a power failure: their directory is never synced.
