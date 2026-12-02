# Review: `src/sql/views.rs`, DBSP view registry, `DROP TABLE` page reclamation, buffer pool

Scope: commit `281ef106a0d68c5ad135d9a1c1a53b01e2ed7058`, files `src/sql/views.rs`, `src/dbsp/view.rs`,
`src/db.rs` (`drop_table`, `register_*_view`), `src/mvcc/txn.rs`, `src/btree/mod.rs` (`free_table_pages`),
`src/storage/buffer_pool.rs` (`free_page`, `free_overflow_chain`).

---

## [high] `BufferPool::free_page` / `free_overflow_chain` free a pinned page on disk while still keeping it live (and cached) in the buffer pool — use-after-free / stale-cache corruption

**Location:** `src/storage/buffer_pool.rs:421-437` (new `free_page`) and `src/storage/buffer_pool.rs:440-467` (pre-existing `free_overflow_chain`, reused by the new `free_table_pages`)

**Code:**
```rust
pub fn free_page(&self, page_id: PageId, lsn: Lsn) -> Result<()> {
    self.wal.flush_sync()?;
    {
        let mut st = self.state.lock().unwrap();
        if let Some(&fid) = st.page_table.get(&page_id)
            && self.frames[fid].pin_count.load(Ordering::Acquire) == 0
        {
            st.page_table.remove(&page_id);
            self.frames[fid].page_id.store(INVALID_PAGE_RAW, Ordering::Release);
            self.frames[fid].dirty.store(false, Ordering::Release);
            st.free_frames.push(fid);
        }
    }
    self.disk.free_page(page_id, lsn)
}
```
The analogous loop body in `free_overflow_chain` (lines 450-463) has the identical shape: the buffer-pool-side eviction is gated on `pin_count == 0`, but `self.disk.free_page(cur, lsn)` is called unconditionally afterward regardless of whether the `if` matched.

**Scenario:**
1. Thread A holds a `PageReadGuard`/`PageWriteGuard` on page `P` (pin_count > 0) — e.g. mid-scan in a streaming `SELECT`, or mid-split in a concurrent B+ tree writer.
2. Thread B calls `Database::drop_table(...)` → `free_table_pages` → eventually `bp.free_page(P, lsn)` (or `free_overflow_chain` for an overflow page).
3. Because `pin_count != 0`, the inner `if` is false: `page_table` still maps `P -> fid`, the frame content, dirty flag, and page_id are untouched. The function falls through to `self.disk.free_page(P, lsn)` anyway, which unconditionally splices `P` onto `DiskManager`'s free list.
4. A subsequent `CREATE TABLE`, `INSERT`, or B+ tree split allocates a new page and gets back the *same* physical `PageId P` from the free list, then writes new content for a different table into it on disk.
5. Thread A (or any later reader) now either (a) keeps reading the buffer pool's **stale cached frame** for `P` forever (since `page_table` was never cleared, `fetch_read(P)` returns the old cached bytes instead of the new owner's data — silent wrong-table data returned to a scan), or (b) if the frame is eventually naturally evicted and re-fetched from disk, Thread A's in-flight read tears against the new owner's concurrent writes to the same physical page — two logically unrelated tables now share one on-disk page, which is full data corruption, not just a stale read.
6. There is no retry, no wait, no error return — the "skip eviction if pinned" branch is silent, so nothing surfaces the problem; the only visible effect is wrong rows coming back from queries or (if page types mismatch) a `PageHeader` checksum/type-tag panic much later, far from the actual cause.

This is reachable purely through `DROP TABLE` (new in this commit) racing an in-flight scan/writer on that table — no multi-table cross-wiring needed, and `free_table_pages`'s own doc comment ("Caller must ensure ... no readers/writers remain") is not actually enforced anywhere (see the next finding), so this is not a theoretical caller-contract violation but a reachable path from SQL.

**Why existing tests miss it:** `tests/sql_tests.rs` only exercises `DROP TABLE` single-threaded with no concurrent readers/writers on the dropped table (grep shows all `DROP TABLE` call sites are sequential `s.execute(...)` calls with nothing else touching the table). `tests/concurrency_tests.rs` never calls `DROP TABLE` at all. So the pinned-page path through `free_page`/`free_overflow_chain` is simply never taken in any test — pin_count is always 0 when these functions run in the suite.

---

## [high] `Database::drop_table` has a TOCTOU gap: a transaction can begin and scan the table *after* the active-transaction check but *before* pages are reclaimed

**Location:** `src/db.rs:344-369` (`drop_table`) vs. `src/db.rs:448-465` (`begin_txn` / `begin_owned_txn`)

**Code:**
```rust
// db.rs:344
pub fn drop_table(&self, name: &str) -> Result<()> {
    let _checkpoint = self.checkpoint_gate.read().unwrap();
    let _commit_order = self.commit_order_lock.lock().unwrap();
    let _persist = self.catalog_persist_lock.lock().unwrap();
    if self.txn_mgr.has_active_txns() {
        return Err(Error::SqlExec(format!(
            "cannot drop table '{name}' while transactions are active"
        )));
    }
    let table_id = self.table_id(name)?;
    if self.views.has_views_for_table(table_id) { /* ... */ }
    let handle = { /* remove from catalog */ };
    let lsn = self.persist_catalog_locked()?;
    free_table_pages(&self.bp, &handle, lsn)?;
    Ok(())
}
```
```rust
// db.rs:448
pub fn begin_txn(&self) -> Transaction<'_> {
    let _checkpoint = self.checkpoint_gate.read().unwrap();   // SHARED lock — does not exclude drop_table
    let snapshot = self.txn_mgr.begin();                       // registers as "active" here
    ...
}
```
`drop_table` takes `checkpoint_gate.read()` (shared) + `commit_order_lock` + `catalog_persist_lock`. `begin_txn`/`begin_owned_txn` take **only** `checkpoint_gate.read()` — the *same shared lock*, which by definition does not exclude another reader. Neither `commit_order_lock` nor `catalog_persist_lock` is acquired anywhere in the begin-transaction path. So nothing stops a new transaction from being registered (`txn_mgr.begin()`) in the window between `drop_table`'s `has_active_txns()` check and the actual page reclamation in `free_table_pages`.

**Scenario:**
1. No transactions are currently active. Session B calls `DROP TABLE t` (autocommit DDL). It acquires `commit_order_lock`/`catalog_persist_lock`, checks `has_active_txns()` → `false`, proceeds.
2. Concurrently, right after that check (but before `free_table_pages` runs), Session A issues `SELECT * FROM t`. Autocommit `SELECT` calls `begin_owned_txn()` (per `docs/SQL.md` §5, every autocommit read opens an `OwnedTransaction` to pin the GC horizon) — this only needs `checkpoint_gate.read()`, which Session B also only holds in shared mode, so it is **not blocked**. `txn_mgr.begin()` now registers Session A as active.
3. Session B's `drop_table` continues unimpeded (it already passed its one-time check): removes `t` from the catalog, persists the catalog, and calls `free_table_pages`, which walks the table's B+ tree and calls `bp.free_page` / `bp.free_overflow_chain` on every page — returning them to `DiskManager`'s free list (see previous finding for what happens if Session A has them pinned; even if not pinned at that exact instant, they are now free-listed).
4. Session A's scan (already holding a `TableHandle`/root `PageId` obtained before step 3, since it resolved the table at parse/plan time) proceeds to `bp.fetch_read` on pages that are now on the free list and may be mid-reallocation to an unrelated table — returning wrong data, or racing a concurrent writer of the new owner table for the same physical page (data corruption), or a page-type/checksum mismatch if the new owner has already overwritten the header.
5. Nothing in this path re-validates that the table still exists once the scan is mid-flight; `has_active_txns()` is a one-shot check with no lock held that also excludes `begin_txn`/`begin_owned_txn`.

The doc comment on `free_table_pages` ("Caller must ensure the table is already removed from the catalog and no readers/writers remain") describes an invariant that `drop_table` does not actually establish — `has_active_txns()` is a snapshot-in-time count, not a barrier.

**Why existing tests miss it:** All `DROP TABLE` tests in `tests/sql_tests.rs` run on a single `SqlSession`/single thread with no concurrent session racing the drop, so `has_active_txns()` is always checked and remains `false` for the whole duration of `drop_table` in practice — the race window is never actually exercised. `tests/concurrency_tests.rs` has multiple writer/scanner threads but never calls `DROP TABLE`, so this interaction between DDL and concurrent autocommit reads is entirely untested.

---

## View delta dispatch ordering / rollback safety — looked correct, no bug found

Traced `TxnState::commit` (`src/db.rs:1004-1033`): `db.views.prepare_commit_deltas(&arrow_deltas)` is computed, then `db.txn_mgr.commit(...)` is called, and only if that succeeds are the prepared deltas actually `apply()`'d — all while holding `commit_order_lock` for the *entire* function body (acquired at `db.rs:1007`, held through `apply()` at the end). Since every commit path (`TxnState::commit`, which both `Transaction::commit` and `OwnedTransaction::commit` delegate to) takes the same `commit_order_lock` and holds it across prepare→commit→apply, concurrent commits are fully serialized and dispatched to views in true commit order; a failed `txn_mgr.commit(...)` returns via `?` before any `apply()` runs, so a rolled-back/conflicting transaction can't leak a delta into a view. This part of the design (new `register_*_view`/`ViewRegistry` plumbing aside) appears sound — not flagging it as a finding.

## `JoinView`/`GroupByView` seeding on `CREATE MATERIALIZED VIEW` — looked correct, no bug found

`register_distinct_view`/`register_group_by_view`/`register_join_view` (`src/db.rs:553-642`) hold `commit_order_lock` for their entire body, read `latest_commit_ts()`, seed the view from `snapshot_zset(...)` as of that timestamp, and only then call `self.views.register_*`. Because ordinary commits also take `commit_order_lock`, no commit can land between "snapshot read" and "register" — so a view created over an already-populated table is correctly seeded with existing rows and will not double-apply or miss the next incoming delta. No bug found here in the scope of this commit's new `src/sql/views.rs` compilation logic (`create_dbsp_materialized_view`, `register_join_mv`); the SQL-level binding of group-by/distinct/join shapes also looked consistent with their corresponding DBSP constructors.

## Buffer-pool page freeing for internal/leaf pages not holding any pages for table B+-tree structural integrity — not separately flagged

`free_table_pages` (`src/btree/mod.rs`) takes `table.smo_lock.write()` for its own traversal, which is correct for serializing against *other structural modifications of the same table*, but this lock is irrelevant to the cross-table/cross-transaction race described above since `drop_table` has already decided to remove and free the table before any reader even looks at `smo_lock` — the actual gap is the TOCTOU already described, not `free_table_pages`'s internal traversal, which is otherwise a correct pre-order walk of internal+leaf+overflow pages.
