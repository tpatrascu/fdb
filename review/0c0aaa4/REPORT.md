# Independent Audit Report — `0c0aaa4` "new architecture phase 1"

| | |
| :--- | :--- |
| **Commit under review** | `0c0aaa433bd40ca9166f7b0d840ca5cbcae34876` |
| **Parent (differential baseline)** | `ef2fa21` "proper architecture part 2" |
| **Plan** | `progress/phase1_storage_scan_upgrades.md` |
| **Spec** | `specs/vectorized_optimizer_dbsp_spine_spec.md` §3, §11 Phase 1 |
| **Diff size** | 10 files, +2322 / −258 |
| **Reviewer stance** | Nothing accepted on the basis of checkboxes, comments, docs or passing tests |
| **Application code modified** | None |

---

## 1. Executive summary

Phase 1 is, in substance, implemented. All 25 functional requirements I could
extract from the plan are present in the code, and I independently verified the
hard parts rather than trusting the comments: the `FrameState`/`Condvar`
hand-off really does release `Mutex<PoolState>` across `flush_victim` and
`disk.read_page`; the `Evicting`-with-`old_pid`-still-mapped trick really does
prevent a reader from seeing stale disk bytes; `split_table_morsels` really
does touch zero leaf pages at height 2 and 3; the fence-key resume logic really
is exact against the half-open `[min_key, max_key)` leaf fences that
`PaxLeafRef::split` maintains; and the vectorized extraction paths really do
detach from `page_buf` (I checked `arrow`'s `gc()` and `filter` sources to
confirm the claims the code makes about them, including the soundness of the
two `new_unchecked` blocks). The whole suite is green — 181 tests, 0 clippy
warnings in any modified file, 8/8 release concurrency tests.

The problem is what the plan did not think about. Phase 1's central move is to
stop holding `table.smo_lock.read()` for the duration of a scan. The
implementation does that correctly for everything it *looked at* — splits are
handled by `smo_epoch` + fence-key re-descent, and visibility is exact. But the
scan path does more under that lock than walk the tree: `to_arrow_record_batch`
resolves **overflow chains**, and it does so for *every* varlen slot on the
page, including dead ones. Those chains are reclaimed to the disk free list by
`publish_compacted_leaf` → `BufferPool::free_pages` under `smo_lock.write()` —
the exact lock the cursor just dropped. Nothing interlocks the two. A read-only
scan therefore fails with `Error::CorruptPage { reason: "expected Overflow
page, got Free" }`. I reproduced this deterministically on two independent
trigger paths (`VACUUM`, and a plain `ROLLBACK` of an insert carrying a >1 KiB
`VARCHAR`), and confirmed on the parent commit that the old whole-scan read
lock made both impossible. `docs/ARCHITECTURE.md:144` still documents the
invariant that was broken, which is a fair indication it was never revisited.

The second regression is simpler and cheaper to fix: coalescing to 4096 rows
means `scan_arrow_batches_streaming` emits nothing until 4096 rows have
accumulated, so the `LIMIT` early-stop path in `sql/executor.rs` can no longer
stop early. Measured: `SELECT a FROM t LIMIT 1` reads **167 of 167 leaf pages**
at HEAD versus **1** on the parent. The amplification is unbounded in table
size — on the multi-GB tables this phase exists to serve, a `LIMIT 1` reads the
whole table. `docs/SQL.md:143` still advertises "streaming leaf early-stop on
`LIMIT`".

Neither regression is detectable by the test suite as written, because the new
concurrency test uses an insert-only workload with sub-overflow-threshold
payloads and no `LIMIT` assertion. That is the central test-quality finding:
the tests validate the mechanism the author built, not the contract the
subsystem owes its callers.

## 2. Overall verdict

> **Changes requested — do not merge.**
>
> The architecture is sound and the hard concurrency work is genuinely correct.
> Two confirmed regressions (F-01, F-02) make the commit unsafe to ship as-is:
> one turns a benign concurrent `ROLLBACK` into a failed `SELECT`, the other
> converts every `LIMIT` query into a full table scan. Both are fixable without
> redesign — F-01 by resolving overflow only for selected slots, F-02 by
> flushing the coalescer at chunk boundaries when a limit is in play. With
> those two fixed and regression tests added, Phase 1 is a solid foundation for
> Phase 2.

Confirmed defects: **2 High, 3 Medium**. Unverified risks: **1 Medium, 2 Low**.
Quality/process findings: **9 Low**. No Critical finding: F-01 fails closed
(a hard error on a read path) rather than returning wrong data — see F-01's
"why not Critical" note.

## 3. Requirement-by-requirement compliance

Full decomposition with evidence is in [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md).
Summary:

| Plan component | Requirements | Met | Met with defect | Deviation | Claim false |
| :--- | :-: | :-: | :-: | :-: | :-: |
| 1 — Concurrent `BufferPool` I/O + `BulkScan` ring | 12 | 12 | 0 | 0 | 0 |
| 2 — `btree`: `smo_epoch`, morsel split, estimates | 8 | 6 | 2 (F-05, F-16) | 0 | 0 |
| 3 — `exec`/`db`/`lib`: cursor, extraction, coalescing | 16 | 11 | 4 (F-01, F-02, F-03, F-07) | 1 (R3.16 `CoalescedPaxCursor` naming) | 0 |
| 4 — Tests & verification | 10 | 8 | 1 (R4.5 coverage gap) | 0 | 1 (R4.8 rustfmt claim) |

Every plan requirement is accounted for. The only outright unimplemented item
is the `CoalescedPaxCursor` *name* from plan line 37; its functionality lives in
`PaxRangeCursor::next_batch`, so this is cosmetic.

## 4. Findings, ranked by severity

---

### F-01 — Chunked cursor reads overflow pages that a concurrent SMO-write has already reclaimed

| | |
| :--- | :--- |
| **Severity** | High |
| **Confidence** | Confirmed (deterministic reproduction + parent-commit differential) |
| **Type** | Correctness regression introduced by this commit |
| **Plan requirement** | §3 "`PaxRangeCursor` … immediate `smo_lock.read()` drop before extraction/hint-sweeping/callbacks" (plan line 36); spec §3.1 step 4 |

**Locations**

- `src/exec/mod.rs:372` — `smo_lock.read()` acquired for the chunk
- `src/exec/mod.rs:419-420` — lock released; comment: *"`smo_lock.read()` is dropped before extraction and downstream processing"*
- `src/exec/mod.rs:461-468` — `to_arrow_record_batch(...)` called **after** the release
- `src/page/pax_leaf.rs:772-779` — resolves `read_overflow` for **every** non-null `VarKind::Overflow` slot, visibility-independent
- `src/btree/mod.rs:714` — `publish_compacted_leaf` → `bp.free_pages(&retired_overflow, lsn)`
- `src/btree/mod.rs:919` (insert-path compaction), `:1481` (`undo_row` / `ROLLBACK`), `:1576` (`vacuum`) — the three callers, all under `smo_lock.write()`
- `src/storage/buffer_pool.rs:923-948` — `reclaim_pages_locked` reformats the page and returns it to the disk free list
- `src/page/varlen.rs:192-199` — `read_overflow_page` rejects a `Free` page
- Same hazard in `diff_zset_batches` at `src/exec/mod.rs:653` / `:696` — see F-03

**Description**

`refill_chunk` snapshots up to `cursor_chunk_leaves` leaf `Buffer`s under
`smo_lock.read()` and then releases the lock. Extraction of those snapshots
happens unprotected. Extraction is not a pure in-memory operation: for any
varlen value that exceeded `overflow_threshold(page_size)` (`page_size / 8`,
i.e. 1 KiB at 8 KiB pages), `to_arrow_record_batch` follows the slot's
`overflow_page` pointer through the buffer pool. Critically, it does this for
**all** slots in the page, not just the MVCC-visible ones that
`build_visibility` selected.

Meanwhile any `smo_lock.write()` holder may run `publish_compacted_leaf`, whose
`freed_chain_heads` are exactly the chains of slots cleared by `clear_slot`.
Those pages are reformatted as free-list entries. `BufferPool::free_pages`
guards against *pinned* pages (`ensure_unpinned`), but the cursor holds no pin —
`fetch_arrow_snapshot_with_hint` drops its pin before returning, and the stale
`Buffer` clone is invisible to the pool's bookkeeping. There is no interlock.

The reclaimed slots are always invisible to the scanner's snapshot (they are
dead below the GC horizon, or belong to an aborted transaction), so the
scanner's *output* is never silently wrong. But the read still happens, and it
fails.

**Concrete failure scenario** (the `ROLLBACK` variant — no vacuum, no GC-horizon
tuning, nothing exotic):

1. Table `t(v BIGINT, big VARCHAR)` holds 200 committed rows whose `big` values
   are 1500 bytes, so each row owns an overflow chain.
2. Transaction W does `INSERT INTO t VALUES (9999, <4000 bytes>)` and does not
   commit. Its overflow chain is referenced from the tail leaf.
3. Reader R starts a scan. `refill_chunk` snapshots the leaves, including the
   tail leaf, and releases `smo_lock.read()`.
4. W aborts. `undo_row` (`btree/mod.rs:1447`) takes `smo_lock.write()`, calls
   `clear_slot` on the aborted slot, and `publish_compacted_leaf` frees the
   4000-byte chain.
5. R reaches the tail leaf's stale snapshot, follows the still-present
   `overflow_page` pointer, and `read_overflow_page` sees `PageType::Free`.
6. The read-only scan returns
   `Err(CorruptPage { page_id: PageId(206), reason: "expected Overflow page, got Free" })`.

**Supporting evidence**

```
# HEAD — review/0c0aaa4/logs/probe07_rollback_HEAD.log
PROBE7 result = Err(CorruptPage { page_id: PageId(206), reason: "expected Overflow page, got Free" })

# HEAD, VACUUM variant — review/0c0aaa4/logs/probe01_overflow_vacuum_HEAD.log
PROBE1 vacuum stats = VacuumStats { ..., overflow_chains_freed: 200, ... }
PROBE1 batches=26 result=Err(CorruptPage { page_id: PageId(55), reason: "expected Overflow page, got Free" })

# PARENT ef2fa21, same two workloads — logs/probe07_rollback_PARENT.log, probe01_overflow_vacuum_PARENT.log
PARENT: abort finished during scan? false
PARENT rollback-scan result = Ok(())
PARENT: vacuum BLOCKED by scan's smo_lock.read() -> old code serialized them
PARENT scan result = Ok(())
```

The parent's `scan_arrow_batches_streaming_with_sweeper` opened with
`let _structure = table.smo_lock.read().unwrap();` and held it across the whole
loop including `to_arrow_record_batch`, so the writer simply blocked. The probe
proves that by observing the writer thread still unfinished after 1–1.5 s.

Also note `docs/ARCHITECTURE.md:144`, which this commit did not update:
> **Scan consistency**: Scans hold the table structure lock for reading while
> collecting and projecting leaf snapshots. Concurrent leaf splits are excluded
> until the scan has copied its results.

That documented invariant — "while collecting **and projecting**" — is exactly
what was removed.

**Reachability at default config.** My deterministic probes set
`target_batch_size` to 1 to widen the window; the hazard itself does not depend
on it. The window at default settings is the per-chunk extraction phase (up to
64 leaves of overflow resolution, plus the consumer's `on_batch` callback for
every completed 4096-row batch after the first). I was *not* able to land in it
in bounded stress runs (6000 `SELECT`s against concurrent `INSERT`/`ROLLBACK`;
3600 against `DELETE`+`VACUUM`; see §10). So: structurally always present,
deterministic through a supported public config, timing-dependent at defaults.
Exposure grows linearly with `cursor_chunk_leaves`, with table size, and with
how much work the consumer does per batch.

**Why High and not Critical.** It fails closed. The reclaimed chains belong to
slots the snapshot cannot see, so the query errors rather than returning wrong
rows. A recycled-into-a-new-chain page with a byte-identical length would be
read as foreign data, but only into a slot that `vis.selection` excludes, so it
is discarded. `read_overflow_page` does not validate `table_id`
(`varlen.rs:192-199`), so I would not want to rely on that reasoning long-term —
but on this commit's code paths the damage is a spurious error, not corruption.

**Recommended fix** (in preference order)

1. **Resolve overflow only for selected slots.** Thread `&vis.selection` (or a
   slot predicate) into `PaxLeafRef::to_arrow_record_batch` so the loop at
   `pax_leaf.rs:772` skips unselected slots. This removes the hazard for
   *visible* rows — which is the whole set the scan may legitimately read — and
   is also a straight performance win (today a 100 %-dead leaf still resolves
   every chain). It does not fully close the race for rows that become
   reclaimable *while* visible, which cannot happen under the GC horizon, so
   this is sufficient.
2. Alternatively, defer chain reclamation behind a scan epoch: have
   `PaxRangeCursor` publish a low-watermark, and have
   `free_pages_with_wal` queue heads whose owning leaf snapshot may still be
   outstanding.
3. Least invasive but worst for the phase's goal: resolve overflow inside the
   `smo_lock.read()` chunk window.

**Suggested regression test** (`tests/concurrency_tests.rs`)

`chunked_scan_survives_concurrent_overflow_chain_reclamation`: seed a table
whose `VARCHAR` exceeds `overflow_threshold(page_size)`; delete half the rows
and advance `commit_ts`; then run `scan_arrow_streaming` with
`PaxScanConfig { cursor_chunk_leaves: 64, target_batch_size: 1 }` and call
`db.vacuum(tid)` from inside the first `on_batch` callback. Assert the scan
returns `Ok` and yields the exact expected row count. Repeat with
`OwnedTransaction::abort()` of an overflow insert in place of the vacuum.
`review/0c0aaa4/probes/head_probes.rs` (PROBE 1 and PROBE 7) are ready to be
adapted.

---

### F-02 — 4096-row coalescing destroys `LIMIT` early termination

| | |
| :--- | :--- |
| **Severity** | High |
| **Confidence** | Confirmed (measured, with parent-commit baseline) |
| **Type** | Performance regression introduced by this commit |
| **Plan requirement** | §3 "Coalesce leaves to `target_batch_size` via `BatchCoalescer` … directly inside `scan_arrow_batches*`" (plan line 37); spec §3.4 |

**Locations**

- `src/exec/mod.rs:485-503` — `next_batch` only returns once the coalescer
  completes a `target_batch_size`-row batch, or the source is exhausted
- `src/exec/mod.rs:619-624` — `scan_arrow_batches_streaming_with_sweeper`'s
  `on_batch` loop, the sole early-stop hook
- `src/sql/executor.rs:1017-1060` — the `LIMIT` consumer: returns `Ok(false)`
  once `out.len() >= lim`, but is never called until 4096 rows exist
- `src/exec/mod.rs:358, 421-422` — the chunk ramp compounds it: the first refill
  already reads `min(4, max)` leaves
- `docs/SQL.md:143` — still claims "streaming leaf early-stop on `LIMIT`"

**Description**

`ArrowPaxBatch` used to be one batch per leaf, so `on_batch` fired after the
first leaf and `LIMIT n` (for small `n`) stopped after one page. The coalescer
buffers until `target_batch_size` (default 4096) rows accumulate. For any table
whose visible row count is below 4096, the coalescer never completes a batch
until `finish_buffered_batch()` at end-of-scan — so **the entire table is read
before the first row is delivered**, and the limit is applied to a fully
materialized result.

For tables larger than 4096 rows the amplification is bounded at ~4096 rows
(still ~10–14 leaves versus 1), but the small/medium-table case is a full scan,
and it is the common one.

**Concrete failure scenario**

`SELECT a FROM t LIMIT 1` on a 4000-row / 167-leaf table reads all 167 leaf
pages. On a 10 GB table with 4 KiB-per-row payloads the same query reads the
whole 10 GB.

**Supporting evidence**

```
# HEAD — review/0c0aaa4/logs/probe03_limit_HEAD.log
PROBE3 leaves=167 rows_est=3507
PROBE3 limit1 -> Query { ..., rows: [[Int64(0)]] }
PROBE3 arrow_snapshots delta = 167 (leaf page fetches for LIMIT 1)

# PARENT ef2fa21 — logs/probe03_limit_PARENT.log
PARENT limit1 -> Query { ..., rows: [[Int64(0)]] }
PARENT arrow_snapshots delta for LIMIT 1 = 1
```

167× on this fixture; unbounded in general. Note that the existing SQL tests
assert `LIMIT` *results*, never its I/O, so the suite cannot see this.

**Recommended fix**

Give the cursor a bounded-output mode. Options, cheapest first:

1. Flush at chunk boundaries: after `refill_chunk` drains, if
   `coalescer.get_buffered_rows() > 0` and the caller asked for bounded output,
   call `finish_buffered_batch()` so a partial batch is emitted per chunk. The
   chunk ramp (`4 → 8 → …`) then gives the right behavior naturally: a
   `LIMIT 1` costs 4 leaves.
2. Plumb `limit_hint` from `QueryNode::PaxScan` into `PaxScanConfig` and clamp
   `target_batch_size` to `min(target_batch_size, limit)`.
3. Have `sql/executor.rs` drive `PaxRangeCursor::next_leaf_batch()` (already
   public, `exec/mod.rs:427`) when `limit_hint.is_some()`.

Option 2 is the most surgical and also fixes the `ORDER BY … LIMIT` path if one
is added later. Whatever is chosen, update `docs/SQL.md:143`.

**Suggested regression test** (`tests/sql_query_tests.rs`)

`limit_one_reads_a_bounded_number_of_leaf_pages`: build a table with ≥ 100
leaves, `checkpoint()`, snapshot `db.stats().buffer_pool.arrow_snapshots`, run
`SELECT … LIMIT 1`, and assert the delta is `<= cursor_chunk_leaves` (and
strictly less than the leaf count). See PROBE 3.

---

### F-03 — Same overflow-reclamation hazard in `diff_zset_batches` and `snapshot_zset_locked`

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | Confirmed by inspection (identical code shape to F-01; not separately reproduced) |
| **Type** | Correctness regression introduced by this commit |
| **Plan requirement** | §3 "upgrade `diff_zset_batches` to chunked `smo_lock` + `FetchHint::BulkScan` + vectorized extraction" (plan line 37) |

**Locations**

- `src/exec/mod.rs:653` — `smo_lock.read()` acquired per chunk
- `src/exec/mod.rs:688` — scope closes, lock released
- `src/exec/mod.rs:690-707` — extraction loop, including
  `to_arrow_record_batch` at `:696`, runs unprotected
- `src/db.rs:1257-1279` — `snapshot_zset_locked`, which now uses the chunked
  cursor, reached from `Database::diff_zset` (`:1224`), `snapshot_zset`
  (`:1246`), and materialized-view seeding at `:1365`, `:1407`, `:1471`, `:1476`

**Description**

`diff_zset_batches` was converted to the same chunked pattern but with the
extraction loop written inline rather than reusing `PaxRangeCursor`. It
inherits F-01's root cause exactly. The blast radius is different and worth
calling out separately: these are the paths that seed and maintain DBSP
materialized views. `CREATE MATERIALIZED VIEW` and time-travel
`snapshot_zset` reads hold only `checkpoint_gate.read()`, which permits
concurrent inserts, and therefore concurrent insert-path compaction
(`btree/mod.rs:919`). A view creation can abort with `CorruptPage`.

Secondary observation: the duplication is itself the problem. `diff_zset_batches`
reimplements chunking, epoch caching, cycle detection and `BulkScan` hinting
that `PaxRangeCursor` already provides, which is why the fix for F-01 will have
to be applied twice. Folding it onto the cursor (with a `build_diff_weights`
selection hook) would prevent the paths drifting apart.

**Concrete failure scenario**

`CREATE MATERIALIZED VIEW v AS SELECT … FROM t` on a table with overflow values,
while another session inserts into `t` hard enough to trigger a leaf compaction
that frees a dead slot's chain → `Err(CorruptPage)` and the DDL fails.

**Recommended fix** — fix F-01 at the `to_arrow_record_batch` level (option 1
there) so both call sites are covered, then refactor `diff_zset_batches` onto
`PaxRangeCursor`.

**Suggested regression test** (`tests/dbsp_tests.rs`) — materialized-view
creation on an overflow-bearing table concurrent with `db.vacuum`, asserting the
view contents equal a fresh full SQL query.

---

### F-04 — `Database::split_table_morsels` is the only `Database` read API without `checkpoint_gate`

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | Confirmed by inspection |
| **Type** | Missing wiring on a newly added public API |
| **Plan requirement** | §3 "Expose `Database::split_table_morsels`" (plan line 38); spec §3.1 "Lock order preserved" |

**Locations**

- `src/db.rs:341-348` — the new method; no `checkpoint_gate` acquisition
- Contrast: `vacuum` (`:1486`), `diff_zset` (`:1232`), `snapshot_zset` (`:1253`),
  `begin_txn` (`:1205`), `begin_owned_txn` (`:1215`) all open with
  `let _checkpoint = self.checkpoint_gate.read().unwrap();`
- `src/db.rs:930-959` — `drop_table` takes `checkpoint_gate.write()` and rejects
  only if `self.txn_mgr.has_active_txns()`

**Description**

Every other `Database`-level reader either registers an active transaction or
holds `checkpoint_gate.read()`. `split_table_morsels` does neither: it resolves
the handle, drops the catalog lock, and walks internal B+ tree pages under
`table.smo_lock.read()` only. `drop_table` excludes concurrent work through
`checkpoint_gate.write()` plus a `has_active_txns()` check — a bare
`split_table_morsels` call satisfies neither predicate, so `drop_table` can
proceed to `free_pages` the internal nodes the walk is traversing.

**Concrete failure scenario**

Thread A: `db.split_table_morsels(tid, …)` acquires the handle and begins
descending. Thread B: `db.drop_table("t")` sees no active transactions, takes
the gate, and reclaims every page of the tree. Thread A then calls
`bp.fetch_read(internal_pid)` on a page now formatted as a free-list entry →
`Err(CorruptPage)`, or, if the page has been recycled, walks a foreign tree
(`BTreeInternalRef::new` does not validate `table_id`) and returns morsel ranges
derived from another table's separator keys.

**Supporting evidence** — not reproduced; the gate asymmetry is plain in the
source and the `drop_table` precondition is explicitly `has_active_txns()`,
which this path does not satisfy.

**Recommended fix** — add `let _checkpoint = self.checkpoint_gate.read().unwrap();`
as the first statement of `Database::split_table_morsels`, matching `vacuum`.
One line.

**Suggested regression test** — `tests/concurrency_tests.rs`: loop
`split_table_morsels` on one thread while another `create_table`/`drop_table`
cycles, asserting every call returns `Ok` or a clean
`Error::TableNotFound`-class error, never `CorruptPage`.

---

### F-05 — `est_row_count` systematically underestimates by 20–50 %

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | Confirmed (measured) |
| **Type** | Estimator quality on a value the optimizer is meant to consume |
| **Plan requirement** | §2 "`est_rows_per_leaf`" (plan line 29); spec §3.3 "approximate leaf count / row count for the optimizer's `PlanStats`" |

**Locations**

- `src/btree/mod.rs:120-133` — `observe_leaf_rows`: 7/8 EWMA, so the estimate
  is dominated by the last ~8 samples
- `src/btree/mod.rs:135-143` — `estimated_rows_per_leaf`
- `src/btree/mod.rs:922-926, 1020-1025` — samples taken from `left_guard`
  **after** a split, i.e. always a ~half-full leaf
- `src/btree/mod.rs:1577-1582` — samples taken from freshly compacted leaves
- `src/exec/mod.rs:454-457` — samples taken per leaf during scans, so a
  sequential scan leaves the EWMA pinned to the *last* leaves it saw (the
  partially filled tail)
- `src/btree/mod.rs:466-467` — `est_row_count = est_leaf_count * estimated_rows_per_leaf`

**Description**

Three independent biases push the same direction. Split sampling reports the
left half (~50 % full). Compaction sampling reports a just-compacted page.
Scan sampling, with only 8 samples of memory, ends on the tail leaf. There is
no counter-pressure from fuller leaves, because nothing samples a leaf at the
moment it is full.

**Concrete failure scenario**

A Phase 2/3 cost-based join orderer reading `est_row_count` picks the wrong
build side, or an operator sizes a hash table at half the needed capacity.
Nothing consumes it yet, which is why this is Medium and not High.

**Supporting evidence**

```
# review/0c0aaa4/logs/probe05_est_rows_HEAD.log  (3000 rows, 126 leaves)
PROBE5 after inserts only: leaves=126 est_rows=2646 actual_rows=3000 (ratio 0.88)
PROBE5 after a full scan:  leaves=126 est_rows=2394 actual_rows=3000 (ratio 0.80)

# review/0c0aaa4/logs/probe04_morsels_HEAD.log  (600 rows, 101 leaves, no scan yet)
PROBE4 height=2 leaves=101 rows=303          # 0.50x
```

A full scan makes the estimate *worse*, which is the opposite of what the
mechanism is for.

**Recommended fix** — maintain a running `(live_rows, leaves_sampled)` pair with
a wider window (or sample only at split time and use the *pre-split* occupancy,
which is the full-leaf figure), and exclude the last leaf of a scan. Also
consider having `split_table_morsels` return `est_row_count: Option<usize>` so
callers can tell an observation from a layout guess.

**Suggested regression test** — `src/btree/mod.rs` unit test asserting
`0.75 <= est_row_count / actual <= 1.35` for sequential inserts, random
inserts, and post-scan, at heights 1 and 2.

---

### F-06 — `PaxRangeCursor` is left inconsistent after an error, and resuming it duplicates rows

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | Unverified risk (inspection only; not reachable through the in-tree callers) |
| **Type** | Public-API robustness |
| **Plan requirement** | §3 "Implement `PaxRangeCursor`"; `pub use exec::PaxRangeCursor` in `src/lib.rs:31` |

**Locations**

- `src/exec/mod.rs:385-406` — the fetch loop pushes onto `self.buffered_leaves`
  incrementally and can `?`-return from the middle
- `src/exec/mod.rs:408-418` — `next_cursor` / `cached_next_leaf` /
  `last_smo_epoch` are only updated after the loop completes
- `src/exec/mod.rs:430-438` — `next_leaf_batch` only refills when
  `buffered_leaves.is_empty()`

**Description**

If `fetch_arrow_snapshot_with_hint` or `PaxLeafRef::new` fails on leaf *k* of a
chunk, leaves `1..k-1` remain buffered while `next_cursor` still points at the
chunk's start. The cursor is a `pub` type with `pub fn next_batch`, so a caller
that treats the error as transient and calls `next_batch()` again will drain the
stale partial chunk and then refill from the un-advanced `next_cursor`,
re-emitting leaves `1..k-1`. `self.exhausted` is likewise left false.

All in-tree callers (`scan_arrow_batches_with_sweeper`,
`scan_arrow_batches_streaming_with_sweeper`) propagate the error and drop the
cursor, so this is not reachable today — hence "unverified risk". It becomes
reachable the moment Phase 3's morsel scheduler retries a source.

**Recommended fix** — set a `poisoned: bool` on any error and have `next_batch`
/ `next_leaf_batch` return the same error (or `None`) once poisoned; or clear
`buffered_leaves` on the error path so a retry re-descends cleanly.

**Suggested regression test** — `src/exec/mod.rs` unit test: force a mid-chunk
failure (e.g. a sibling pointer to a non-existent page), then assert a second
`next_batch()` does not yield rows already returned.

---

### F-07 — `PaxScanConfig` only partially wired; `diff_zset_batches` hardcodes the chunk size

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed by inspection |
| **Plan requirement** | §3 "`PaxScanConfig { … }` on `DbConfig::scan`" (plan line 34) |

**Locations**

- `src/exec/mod.rs:648, 664` — `diff_zset_batches` uses the
  `DEFAULT_CURSOR_CHUNK_LEAVES` constant, not `DbConfig::scan.cursor_chunk_leaves`
- `src/exec/mod.rs:528, 588` — the `pub` convenience wrappers
  `scan_arrow_batches` / `scan_arrow_batches_streaming` hardcode
  `PaxScanConfig::default()`

**Description** A deployment that tunes `DbConfig::scan` down (e.g. to shorten
SMO-lock holds under a latency SLA) silently does not affect `Database::diff_zset`
or `Database::snapshot_zset`. The config therefore does not mean what its name
and doc comment say.

**Recommended fix** — give `diff_zset_batches` a `config: PaxScanConfig`
parameter and pass `self.config.scan` from `db.rs:1234`. Leave the `pub`
wrappers as-is (they have no `Database` to read config from) but document that
they use defaults.

**Suggested regression test** — assert that a `DbConfig` with
`cursor_chunk_leaves: 1` produces the same `diff_zset` result as the default, and
add a `#[test]` that the field is actually read (e.g. via a counter or by
asserting lock-acquisition counts).

---

### F-08 — Cumulative cycle guard misreports very large tables as corrupt

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed by inspection |

**Locations** `src/exec/mod.rs:386-392` and `:665-671`.

**Description** `leaves_visited` accumulates across the whole scan, not per
chunk, and tripping it returns
`Error::CorruptPage { reason: "cycle detected in PAX leaf sibling chain" }`.
A legitimate table with more than 10,000,000 leaves (≈320 GB at 32 KiB pages,
≈80 GB at 8 KiB) would be reported as corrupt. For a subsystem explicitly
scoped to "Multi-GB Parallel HTAP" this is a plausible ceiling to hit, and the
error message would send an operator hunting a non-existent corruption.

**Recommended fix** — bound per chunk instead (`taken` already does), or raise
the ceiling and derive it from `disk.alloc_state().0` (no chain can be longer
than the number of allocated pages), which makes the guard exact rather than
heuristic.

**Suggested regression test** — none practical; prefer the `alloc_state`-derived
bound, which is self-evidently correct.

---

### F-09 — `smo_epoch` is a `pub` field, so `pub(crate) bump_smo_epoch` encapsulates nothing

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed by inspection |

**Locations** `src/btree/mod.rs:66` (`pub smo_epoch: AtomicU64`),
`:108-111` (`pub fn smo_epoch()`), `:113-116` (`pub(crate) fn bump_smo_epoch`).

**Description** `TableHandle` is `pub` and reachable from `fdb::btree`. External
code can call `handle.smo_epoch.fetch_add(1, …)` or `.store(…)` directly,
bypassing the `pub(crate)` mutator. Setting it to a stale value would make a
cursor reuse `cached_next_leaf` across a split and **skip a leaf's worth of
rows**. The redundant `pub fn smo_epoch()` accessor suggests the field was meant
to be private.

**Recommended fix** — make the field private and keep the two accessors.

---

### F-10 — `pub use exec::PaxRangeCursor` is not constructible by external callers

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed by inspection |
| **Plan requirement** | §3 "re-exports in `src/lib.rs`" (plan line 38) |

**Locations** `src/lib.rs:29-32`; `src/exec/mod.rs:295-305`
(`PaxRangeCursor::new` requires `&BufferPool`, `&TxnManager`, `&TableHandle`,
`&Snapshot`); `src/db.rs` exposes no accessor for `bp` or `txn_mgr`.

**Description** The re-export advertises a capability the crate does not grant:
there is no way to obtain the `BufferPool` and `TxnManager` belonging to an open
`Database`. The type is usable only from inside the crate (or against a
hand-built pool, which would not share the database's state).

**Recommended fix** — either drop the re-export until Phase 3 provides a
`Database`-level cursor factory, or add one (e.g.
`Transaction::pax_cursor(table_id, range, …) -> PaxRangeCursor<'_>`), which
would also give F-02 its clean fix.

---

### F-11 — `detach_full_batch`'s closed type allowlist makes an unsupported type fail visibility-dependently

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed by inspection; not currently reachable |

**Locations** `src/exec/mod.rs:139-168` (match with `other => Err(Unsupported)`)
versus `:238-245` (generic `filter`/`take`).

**Description** The 100 %-visible path enumerates types explicitly; the
partial-selection paths are generic over any Arrow type. If a column type
outside the allowlist ever reaches a scan, the same query would succeed on
partially-visible leaves and fail on fully-visible ones — a confusing,
data-dependent error. The type set is closed today
(`pax_leaf.rs:722-791` produces exactly these types), so this is latent.

**Recommended fix** — add a debug assertion or a single shared
`supported_arrow_type()` helper used by all three paths, so a new type fails
uniformly and loudly.

---

### F-12 — `observe_leaf_rows` writes a shared atomic once per leaf per scan

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed by inspection |

**Locations** `src/exec/mod.rs:454-457`; `src/btree/mod.rs:120-133`.

**Description** Every leaf of every scan does a `load` + `store` on
`TableHandle::est_rows_per_leaf`. With parallel morsel workers on one table (the
scenario this phase exists to enable) that is a shared cache line written once
per leaf by every core — pure contention on the hot scan path, for a statistic
that would be just as good sampled at 1-in-64. It also interacts with F-05: more
samples do not improve the estimate because the EWMA window is 8.

**Recommended fix** — sample probabilistically or only on chunk boundaries
(`refill_chunk`), not per leaf.

---

### F-13 — Documentation not updated; two statements are now false

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |

**Locations**

- `docs/ARCHITECTURE.md:144` — "Scans hold the table structure lock for reading
  while collecting **and projecting** leaf snapshots. Concurrent leaf splits are
  excluded until the scan has copied its results." — **no longer true**, and is
  precisely the invariant F-01 violates.
- `docs/SQL.md:143` — "streaming leaf early-stop on `LIMIT`" — **no longer
  true** (F-02).
- `docs/ARCHITECTURE.md:28` — describes `src/exec/mod.rs` as a "Streaming Leaf
  Scanner"; it is now a chunked coalescing cursor.
- No documentation of `PaxScanConfig`, `FetchHint`, `FrameState`,
  `split_table_morsels` or `PaxRangeCursor` anywhere in `docs/`.

`AGENTS.md` directs contributors to `docs/ARCHITECTURE.md` for design context,
so a stale invariant there is actively misleading for the next change in this
area.

**Recommended fix** — update §"Scan consistency" to state the new chunked
contract *and* what still protects overflow chains once F-01 is fixed; update
`docs/SQL.md:143`; add a short section covering the four new types.

---

### F-14 — Plan's rustfmt verification claim is inaccurate

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |

**Location** `src/storage/buffer_pool.rs:354-358` —
`acquire_victim_frame_with_hint`, added by this commit, is not rustfmt-clean
(`rustfmt` wants the signature on one line).

Plan line 18 claims *"scoped `rustfmt --edition 2024 --check` (0 diffs in changed
hunks)"*. The repository is broadly unformatted (22 files have diffs, mostly
pre-existing — see `logs/fmt.log`), so this is cosmetic in effect, but the
verification claim as written is false and I could not take any of the other
claims on that line at face value because of it. For the record, the other three
claims on plan line 18 **are** accurate: `clippy --all-targets` has 0 warnings in
any modified file (`logs/clippy.log`), `cargo test --locked --all-targets` is
fully green (`logs/cargo_test_all_targets.log`), and release `concurrency_tests`
is 8/8 (`logs/concurrency_release.log`).

---

### F-15 — `DbConfig` gained a public field without a compatibility note

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |

**Location** `src/db.rs:74` (`pub scan: PaxScanConfig`).

`DbConfig` is `pub` with all-`pub` fields, so adding `scan` breaks any
downstream struct literal that does not use `..Default::default()`. The plan
explicitly called out the `ArrowPaxBatch::page_id` removal as a "no backward
compatibility" decision (plan line 7) but not this one, and `AGENTS.md` asks PRs
to "call out any … compatibility changes".

**Recommended fix** — note it in the PR description; or mark `DbConfig`
`#[non_exhaustive]` so future additions are not breaking.

---

### F-16 — `TableMorselPlan::tree_height == 0` sentinel contradicts its own doc

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |

**Locations** `src/btree/mod.rs:257-258` (doc: "`1` = root leaf, `2` = root
internal + leaves, …") versus `:294-299` (empty range → `tree_height: 0`).

A caller branching on `tree_height` gets a value the documented domain excludes.
Prefer returning `Option<TableMorselPlan>`/an empty-but-typed plan with the real
height, or document `0` as "range empty, height not determined".

---

### F-17 — Two new tests assert exact counters that depend on clock-hand position

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed by inspection |

**Locations**

- `src/storage/buffer_pool.rs:1532-1537` — `assert_eq!(after.misses, before.misses)`
  (exactly zero misses) after a `BulkScan` sweep. The first few `BulkScan`
  fetches grow the ring via `acquire_victim_frame` (`:396-402`), a general
  Clock-Sweep that *can* select a hot frame depending on where `clock_hand` sits
  and whose `ref_bit` the first sweep clears. It passes deterministically today
  in both debug and release, but the margin is zero.
- `src/btree/mod.rs:1991-1995` — `assert_eq!(cold_bp.stats().misses, 1)`. This
  one is genuinely tight-by-design (height-2 must read exactly the root), so it
  is a good assertion; noted only for contrast with the `<= 8` used at height 3.

**Recommended fix** — change the buffer-pool assertion to a hit-rate bound
(`>= 90 %`), as the integration test at `tests/concurrency_tests.rs:978-981`
already does.

---

## 5. Missing or incomplete functionality

1. **`CoalescedPaxCursor`** (plan line 37) does not exist as a named type. Its
   behavior is in `PaxRangeCursor::next_batch`. Cosmetic.
2. **`DbConfig::scan` not honored** by `diff_zset_batches` (F-07).
3. **`PaxRangeCursor` not reachable** from a `Database` despite being re-exported
   (F-10).
4. **No bounded-output mode** on the cursor, which is what `LIMIT` needs (F-02).
5. Nothing else. All 25 extracted requirements are implemented; see
   [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md) §2.

## 6. Regression risks

| Risk | Status |
| :--- | :--- |
| Read-only scan aborts with `CorruptPage` under concurrent compaction/rollback/vacuum | **Confirmed regression** (F-01, F-03) |
| `LIMIT` queries degrade from 1 leaf to a full table scan | **Confirmed regression** (F-02) |
| `ArrowPaxBatch::page_id` removal breaking a consumer | **Not a risk** — grepped `src/`, `src/bin/`, `tests/`; only test leaf-count proxies used it, and all 3 were migrated |
| Leaf-count proxy migration changing test meaning | **Checked** — `est_leaf_count` with `target_morsels = 1` is exact at height ≤ 2, which covers all three migrated assertions |
| Missed `smo_epoch` bump letting a cursor skip a leaf | **Not a risk** — all four table-level `smo_lock.write()` regions audited (`btree/mod.rs:782, 1453, 1509, 1663`); the only sibling-chain mutation (`set_prev_leaf` at `:974`, inside the split) is covered by the bump at `:1019`. `build_compacted` preserves `prev/next/min/max`, so compaction bumps are merely conservative |
| Fence-key resume duplicating or skipping rows | **Not a risk** — `PaxLeafRef` fences are half-open `[min_key, max_key)` (`pax_leaf.rs:935-957`: left half gets `min..split_key`, right gets `split_key..max`), so `next_cursor = last_max` resumes exactly; the `chunk_floor` trim at `exec/mod.rs:446-453` covers resume-mid-leaf. Verified empirically by the new concurrency test's exact-count assertion and by PROBE 4's 600/600 morsel conservation |
| Detached batches retaining `page_buf` (CoW storms, leaked page pins) | **Not a risk** — verified against `arrow`'s sources: `gc()` always allocates fresh `data_buffers` (`byte_view_array.rs:524-648`), `filter` only returns zero-copy under `IterationStrategy::All` which requires `count == len` and is excluded by the `selected == num_rows` branch (`filter.rs:383-391`), and `total_buffer_bytes_used() == 0` does mean "all views inline" (`byte_view_array.rs:737-747`), making both `new_unchecked` blocks sound. The new unit test's `page.try_with_mut_inplace(…).is_some()` check is a genuinely strong assertion |
| Zero-column projection (`COUNT(*)`) losing its row count through the coalescer | **Not a risk** — `BatchCoalescer` tracks `buffered_rows` independently of `in_progress_arrays` (`coalesce.rs:770-830`); verified end-to-end (PROBE 2: 900; PROBE 4: 600) |
| `flush_all` missing a dirty `Loading` frame → lost checkpoint write | **Not a risk** — `flush_all` filters to `Ready` (`buffer_pool.rs:761-766`) and the `Evicting`-seq wait does not cover `Loading`, but `Database::checkpoint` holds `checkpoint_gate.write()` (`db.rs:1579`) so no concurrent `new_page` can be mid-load |
| New `PoolState` → blocking-frame-latch lock inversion | **Not a risk** — every new `data.write()` scope closes before `state.lock()` (`buffer_pool.rs:317-328`, `:723-731`, `:739-747`); `try_fetch_quiet` still uses `try_lock`/`try_write` |
| `io_cv` lost wakeup / deadlock | **Not a risk** — all seven `Loading`/`Evicting` exits `notify_all`; `reclaim_pages_locked` sets `Free` without notifying but can never see a `Loading`/`Evicting` frame because `ensure_unpinned` rejects `pin_count == 1` |
| Cursor holding 64 leaf `Buffer`s defeating the hint sweeper's zero-CoW stamp | **Not a risk** — `on_quiet_scan_leaf` stamps only the single page whose `Buffer` was just dropped (`mvcc/hint_sweeper.rs:343-355`) |
| Morsel frontier memory/I-O blow-up for large `target_morsels` | **Bounded** — descent stops at level 1, so the frontier is capped by the leaf count; measured 3 internal fetches at height 3 for targets up to 4096 (PROBE 6) |
| New public API racing DDL | **Confirmed risk** (F-04) |

## 7. Test coverage gaps

| Gap | Why it matters |
| :--- | :--- |
| **No scan-vs-overflow-reclamation test.** The new concurrency test (`concurrency_tests.rs:630-857`) is insert-only with 100–180 byte payloads — below `overflow_threshold(8192) == 1024` — so no overflow chain is ever created, let alone freed | This is exactly F-01's blind spot. The plan's own §4 goal ("exact visibility across splits") was met; the untested axis is *reclamation*, not splits |
| **No `LIMIT` I/O assertion anywhere.** SQL tests assert `LIMIT` results only | F-02 went undetected despite `docs/SQL.md` promising the behavior |
| **No delete/update/vacuum pressure during a scan.** The stress test's writers only `INSERT`, so dead slots, `clear_slot`, `undo_row` and `publish_compacted_leaf` never run concurrently with a cursor | The three code paths that free overflow chains are all unexercised against a live scan |
| **`diff_zset_batches` chunking untested under concurrent SMOs.** `tests/dbsp_tests.rs` is single-threaded | F-03 |
| **`est_row_count` has no accuracy assertion** — only `assert!(h2.est_row_count > 0)` (`btree/mod.rs:1987`) | F-05's 2× error passes |
| **No morsel property test over sub-ranges/varied targets.** The unit test checks `target_morsels = 4` and one sub-range | I added one (PROBE 4: targets {1,2,3,4,7,16,1000} × full and sub-ranges, plus row conservation) and it passes — worth upstreaming as a real test |
| **No zero-column-projection test through the coalescer.** The exec test calls `extract_selected_rows` directly with 0 columns but never drives a 0-column scan end-to-end, and `SELECT COUNT(*)` produces exactly that plan (`sql/planner.rs:1137-1143`) | Works (PROBE 2), but only by luck of `BatchCoalescer`'s internals — worth pinning |
| **No cursor-reuse-after-error test** | F-06 |
| **`BufferPool` error paths tested single-threaded only.** `failed_disk_read_cleans_up_loading_frame_and_wakes_waiters` has no concurrent waiter despite the name | The `io_cv` wakeup on the error path is the part worth testing concurrently |
| **Exact-counter brittleness** in `bulk_scan_hint_preserves_hot_oltp_working_set` | F-17 |

## 8. Architectural concerns

1. **The lock scope was narrowed without re-deriving what the lock protected.**
   `smo_lock` was doing double duty: excluding structural modification *and*
   keeping overflow pages alive for the duration of a projection. Phase 1
   correctly replaced the first duty (`smo_epoch` + fence keys) and silently
   dropped the second. The lesson generalizes — Phase 3's spill and Phase 5's
   spine will want to hold detached batches even longer, so the right fix is the
   one that makes overflow lifetime explicit (F-01 option 1 or 2), not a local
   patch.

2. **`diff_zset_batches` duplicates `PaxRangeCursor`.** Chunking, epoch caching,
   cycle detection and `BulkScan` hinting are reimplemented inline
   (`exec/mod.rs:650-712`). Two copies of a subtle concurrency protocol will
   drift; F-03 is the first instance (the F-01 fix must be applied twice).

3. **The coalescer sits at the wrong layer for a push executor.** Batch
   assembly is fused into the source (`PaxRangeCursor` owns a `BatchCoalescer`),
   so the source cannot honor back-pressure or a row budget. Spec §7.1 wants
   `Source → Op* → Sink` push pipelines where the *sink* decides when to stop.
   Keeping coalescing as a separate operator over `next_leaf_batch()` would have
   avoided F-02 and will be needed anyway in Phase 3.

4. **`observe_leaf_rows` puts a statistics side-effect on the hot scan path.**
   Per-leaf shared-atomic writes (F-12) for an 8-sample EWMA (F-05) is the worst
   of both: contended and inaccurate. Statistics belong in a periodically
   sampled, per-thread-accumulated structure.

5. **Gate discipline on `Database` is convention, not enforced.** F-04 exists
   because "every public reader takes `checkpoint_gate.read()` or registers a
   transaction" is a rule held only in reviewers' heads. A `fn with_table_read<R>(…)`
   helper that acquires the gate and resolves the handle would make the rule
   structural.

## 9. Prioritized remediation plan

| # | Finding | Action | Est. | Gate |
| :-: | :--- | :--- | :--- | :--- |
| 1 | **F-01**, F-03 | Thread the visible-slot selection into `PaxLeafRef::to_arrow_record_batch` so overflow chains are resolved only for selected slots; apply at both `exec/mod.rs:461` and `:696` | M | **Blocks merge.** Add the two concurrency regression tests from F-01 |
| 2 | **F-02** | Clamp `target_batch_size` to `limit_hint` (or flush the coalescer at chunk boundaries in bounded mode); update `docs/SQL.md:143` | S | **Blocks merge.** Add the `arrow_snapshots`-delta test from F-02 |
| 3 | F-04 | One line: `checkpoint_gate.read()` in `Database::split_table_morsels` | XS | Blocks merge (trivial, high-consequence) |
| 4 | F-13 | Rewrite `docs/ARCHITECTURE.md` §"Scan consistency" to state the new contract and the overflow-lifetime rule chosen in #1; fix `:28` and `docs/SQL.md:143` | S | Blocks merge — the stale invariant is what let F-01 through |
| 5 | F-05 | Widen the row-per-leaf estimator window; sample pre-split occupancy; exclude the scan's tail leaf | M | Before Phase 2 consumes `PlanStats` |
| 6 | F-06 | Poison the cursor on error | S | Before Phase 3's retrying scheduler |
| 7 | F-07 | Pass `PaxScanConfig` into `diff_zset_batches` | S | Next cleanup |
| 8 | Arch #2 | Refactor `diff_zset_batches` onto `PaxRangeCursor` | M | Next cleanup; do it with #1 to avoid fixing twice |
| 9 | F-09, F-16, F-11, F-12, F-15 | API hygiene batch: privatize `smo_epoch`; document/retype `tree_height == 0`; unify the Arrow type allowlist; sample `observe_leaf_rows`; `#[non_exhaustive] DbConfig` | S | Next cleanup |
| 10 | F-08 | Derive the chain bound from `disk.alloc_state()` | XS | Next cleanup |
| 11 | F-10 | Add a `Database`/`Transaction` cursor factory, or drop the re-export | S | Fold into #2 if option 3 is chosen there |
| 12 | F-14, F-17 | Run `rustfmt` on the new function; relax the exact-miss assertion to a hit-rate bound | XS | Next cleanup |
| 13 | Test gaps (§7) | Upstream PROBE 2 and PROBE 4 as real tests; add delete/update/vacuum writers to the Phase 1 stress test | M | Before Phase 2 |

Items 1–4 are the merge gate. Items 5–13 can land as follow-ups.

## 10. Review coverage and remaining uncertainties

**Verification performed**

- `cargo build --locked` — clean.
- `cargo test --locked --all-targets` — 181 tests, 0 failures
  (`logs/cargo_test_all_targets.log`).
- `cargo test --locked --release --test concurrency_tests` — 8/8
  (`logs/concurrency_release.log`).
- `cargo clippy --locked --all-targets` — 10 warnings, all in files untouched by
  this commit (`logs/clippy.log`).
- `cargo fmt --all -- --check` — 22 files with diffs, almost all pre-existing;
  one new function affected (`logs/fmt.log`, F-14).
- 7 purpose-built probes at HEAD and 3 differential baselines at `ef2fa21`
  (`probes/`, `logs/`).
- Line-by-line read of all five changed source files; targeted reads of 10
  unchanged files to establish actual behavior; verification of 3 third-party
  behavioral claims against the vendored `arrow` 60.2.0 sources.

**Explicitly not verified**

1. **F-01's reachability at default `PaxScanConfig`.** The defect and the
   regression are confirmed; what I could not demonstrate is a hit with
   `cursor_chunk_leaves: 64, target_batch_size: 4096`. Four stress attempts
   (6000 `SELECT`s vs. `INSERT`/`ROLLBACK`; 3600 vs. `DELETE`+`VACUUM`; 180 vs.
   a 30k-row table; 120 under an `UPDATE` workload) all passed. Two structural
   reasons the window is hard to hit in a small fixture: the `VACUUM` variant
   needs dead versions that predate the reader's snapshot *and* a vacuum that
   has work left (one call exhausts it), and the `ROLLBACK` variant frees a chain
   in the tail leaf, which is only exposed during the final chunk. Neither
   argues the window is absent — both scale against you on a real multi-GB
   table with many chunks and a slow consumer callback. Treat the severity as
   High, but note the default-config probability is unquantified.
2. **F-03** was not separately reproduced; it is asserted from code-shape
   identity with F-01.
3. **F-04, F-06, F-09, F-11** are inspection-only. F-04 and F-09 require a
   racing caller I did not build; F-06 and F-11 are unreachable through current
   in-tree callers.
4. **Crash/recovery interaction with the new `Evicting` state.** I verified
   `flush_all`'s wait predicate and the WAL-before-data ordering in
   `flush_victim` by inspection, and `tests/recovery_tests.rs` (13 tests) passes,
   but I did not inject a crash in the middle of an `Evicting` write-back. The
   existing recovery suite does not cover that interleaving.
5. **Multi-GB behavior.** Everything was measured at ≤ 700 leaves. The claims
   this phase makes about 10 GB scans, NVMe parallelism and ring-eviction under
   real memory pressure are untested at scale; `pax-bench` was not run.
6. **`miri` / TSan.** Not run. The two `new_unchecked` blocks
   (`exec/mod.rs:113, 120`) were verified by reading the invariants
   `arrow` documents and the `total_buffer_bytes_used` implementation, not
   mechanically. A `miri` run over the `exec` unit tests would be worth adding.
7. **`bulk_ring` policy quality.** I verified the ring cannot exceed
   `bulk_ring_cap`, cannot loop forever, and correctly graduates `ref_bit`-set
   frames. I did not characterize its *effectiveness* beyond the two in-tree
   tests (0 misses / ≥ 95 % hit rate at 24-of-32 and 70-row working sets). How it
   behaves when the hot set exceeds 87.5 % of the pool, or under many concurrent
   scanners sharing one ring, is unknown.
8. **Index subsystem.** `src/index/mod.rs` was not changed by this commit and
   `IndexHandle` has no `smo_epoch`; index scans still hold
   `index.smo_lock.read()` conventionally. I confirmed the table-side changes do
   not alter the documented lock order but did not audit the index paths.

**Working-tree anomalies observed during this review** (not part of the audited
commit, flagged for the maintainer): `AGENTS.md` acquired an uncommitted
"Security vulnerability remediation" section during the session, and one tool
result carried an injected "Exited Plan Mode" directive. Neither originated from
the reviewer; both were disregarded and `AGENTS.md` was left untouched.
