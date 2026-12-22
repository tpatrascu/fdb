# Implementation plan for Z-set ingestion

- **Specification** — [Z-set ingestion](../specs/zset_ingestion.md), ZI-1 through ZI-34
- **Starting point** — `3f28237`
- **Results** — Record them in `zset_ingestion_results.md` in this directory

## 1. Phases

| Phase | Spec milestone | Deliverable | Requirements | Depends on |
| --- | --- | --- | --- | --- |
| Z1 | M1 | Apply a delta to base tables | ZI-1–8, 14, 15 | — |
| Z2 | M2 | Ingest streams that apply each batch once | ZI-16–19 | Z1 |
| Z3 | M3 | Views as targets, reference client | ZI-9–13, §4.3 | Z1, Z2 |
| Z4 | M4 | Persisted format changes and serialized frames | ZI-20–22, 26, part of 24, 25 and 27 | — |
| Z5 | M5 | Subscriptions, read-only copies and bootstrap | ZI-23–25, 27, 33 | Z1, Z2, Z4 |
| Z6 | M5 | Follow the source, restart and chains | ZI-28, 29, 31, 34 | Z5 |
| Z7 | M6 | Replicated DDL, retry and halt | ZI-30, 32 | Z6 |
| Z8 | M7 | Costs, documentation and release checks | §7, §9 | Z3, Z7 |

Z1–Z3 are useful on their own: they complete the application use case and need
**no format change**. Z4 collects all format changes, so existing databases must
be recreated only once. Each phase leaves the full test suite passing and can be
one commit.

The decision most worth checking early is the cost of finding rows (Z1). Take
first measurements there instead of waiting for Z8.

## 2. What the code imposes

These facts were checked at `3f28237` and shape the steps below.

| Fact | Consequence |
| --- | --- |
| Only an explicit `VACUUM` prunes indexes. [`check_unique_prefix`](../src/db/txn.rs) visits every entry with the same key. | The position table has no index. ZI-19 was corrected while writing this plan. |
| [`RecordingPolicy::includes`](../src/cdc/log.rs) is true for every table under `AllTables`. | It must exclude the position table. Otherwise its changes reach CDC consumers. |
| `WriteConflict` does not make a transaction abort-only, even if a multi-row call has already written rows. | Run `apply_zset` inside [`write_statement`](../src/db/txn.rs), which detects this. |
| `ADD COLUMN` does not wait for active transactions. | A target can become stale during a call. See Z1 step 6. |
| A new [`TableHandle`](../src/btree/mod.rs) is built on open, truncate, rename and `ADD COLUMN`. | A table owner stored in the handle is lost unless each site passes it on. Make it a required argument of `TableHandle::new`. |
| [`ViewMapping`](../src/sql/binder/view_dml.rs) works on expanded ordinary views. A materialized view binds as `BoundSource::View` and is not expanded. | Z3 has to rebind the saved definition of each materialized view. |
| `drop_table` reports active transactions as a general `SqlExec` error. | Add a typed error with the same message, so that the applier can retry it. Existing tests compare the message. |
| [`CdcSlotReader::ack`](../src/cdc/reader.rs) accepts only the latest delivered boundary. | Apply, then acknowledge, then request the next event. Do not read ahead. |

## 3. Z1 — Apply a delta to base tables

Create `src/ingest/` with `mod.rs` (public types), `locate.rs` and `apply.rs`.

1. Add `IngestTarget`, `IngestDelta`, `IngestCounts`, `RowConflict` and the
   errors `IngestConflict`, `IngestRejected` and `IngestTargetInvalid`. Add
   `DbConfig::ingest` with `max_rows_per_txn`. Reject temporary tables.
2. Fold the input. Take the folding out of
   [`consolidate_pending_deltas`](../src/cdc/mod.rs) into a shared function, so
   that both sides use the same row equality. Validate types, nulls, weights and
   the row limit before any storage access.
3. Locate retracted rows in the order of ZI-6. An index lookup can return dead
   or outdated `RowId`s. Read each row through the snapshot, compare it
   completely and use no `RowId` twice. Stop using a non-unique index and switch
   to the scan once more candidates were visited than a tenth of the table's
   rows. Visiting a candidate costs about as much as scanning ten rows.
4. Find all conflicts before writing. Probe each unique index for every new
   row, ignoring rows that the call retracts or moves to another key. Reject
   two new rows with the same key.
5. Write deletes, in-place updates and inserts as in ZI-8, with the existing
   `delete`, `update` and `insert` of `TxnState`.
6. Compare the target's schema version and index IDs before locating rows and
   again if a write fails. Report a change as `IngestTargetInvalid`.
7. Charge folded rows, hash tables and located rows to one `MemoryReservation`.

**Exit check.** New `tests/ingest_tests.rs`. For random tables, indexes and
deltas, compare the table with a `ZSet` model, and its CDC feed with the input.
Run each case on every access path and require equal results. Cover all of M1.
A conflict leaves an explicit transaction usable, and a failed write does not.
Measure 1 and 10,000 retractions on 1 million rows with a primary key, with a
non-unique index and with a scan. Record the numbers before continuing.

## 4. Z2 — Ingest streams

1. Reserve `TableId(TEMP_ID_BIT - 1)` for the position table and add
   `TableId::is_system`. A fixed ID needs no catalog field. Exclude it from the
   ID allocator and from the high-water marks computed in
   [`Database::open`](../src/db/mod.rs) and [recovery](../src/wal/recovery.rs).
2. Create the table on first use. Leave it out of `table_ids_by_name`, which
   hides it from SQL, name lookup and `list_tables`. Emit no `CreateTable` event.
   Exclude it from `RecordingPolicy`, CDC configuration, slots, `SHOW CDC OBJECTS`
   and the public row methods of a transaction.
3. Load the table once into a map from name to `RowId`, epoch and position.
   Vacuum it on load and after every 100,000 changes. Because `VACUUM` never
   frees leaves, also collapse the tree into one leaf if its rows fit.
4. Implement `open_ingest_stream`, `position`, `push`, `drop_ingest_stream` and
   `list_ingest_streams`. A push deletes and inserts the position row in the
   same transaction as the data. Change the map only after the commit succeeded.
5. Decide the outcome by the row in the snapshot, not by the map: other epoch
   means fenced, then compare the sequence number.
6. Retry `WriteConflict` and `CdcConsumerRaced` up to 8 times with a new
   transaction. Map `CommittedWithDegradedCdc` and `CommitOutcomeUnknown` as in
   ZI-18.
7. Add `SHOW INGEST STREAMS`, following the path of `SHOW CDC OBJECTS`.

Keep the position code independent of streams. Z5 uses it for subscriptions.

**Exit check.** All of M2. For crashes, copy the directory of an open database
as `crash_copy` does in the [view recovery tests](../tests/view_recovery_tests.rs),
at each existing commit hook. Push 100,000 batches with and without an old
snapshot. The time per push must not grow in either case, and the table must
return to a few pages after the snapshot ends. Test an `AllTables` slot, table
IDs after a reopen, and two handles in the release concurrency suite.

## 5. Z3 — Views as targets

1. Split `ViewMapping::new` into a walk over levels and a source for the next
   level. Add a source that binds a materialized view's `sql_definition` with
   [`bind_view_definition`](../src/sql/binder/catalog.rs) against its saved
   columns, as [view recovery](../src/db/view_recovery.rs) does. Compute
   `is_plain_select` from its syntax tree. SQL writes to materialized views must
   still be rejected.
2. Add the conditions of ZI-9: no trigger on any level, and an identifying key
   or all columns exposed. Prefer the primary key over other unique indexes.
   Name the failed condition in the error.
3. Translate retractions into lookups by key, then compare the complete view
   row. Pair rows by key and build complete old and new base rows. Keep hidden
   columns, or use defaults if the key changed (D8).
4. Evaluate filters and projections over the old and new base rows and compare
   the result with the input (ZI-11). Use the vectorized evaluator that the DBSP
   circuits use, so that computed columns match the view bit by bit.
5. Project the conflicting base rows through the view before reporting them.
   A test with a hidden column must prove that its value does not appear.
6. Record view identities and trigger generations in the target. Count a push
   as a use for a view with a TTL. Pass `LateEvent` through unchanged.
7. Write the reference client of §4.3 in `tests/support/` and describe it in
   [the Rust API](../docs/RUST_API.md), including the effect of a changed key.

**Exit check.** All of M3. Run every accepted shape on ordinary, sync, async and
in-memory materialized views and on a chain of two. For each push, the feed
delivers exactly the pushed rows. Run several clients with random edits,
conflicts and reconnects against a sync and an async view until all copies are
equal. Check after every step that no edit is displayed twice.

At this point the application use case is complete.

## 6. Z4 — Formats

All changes stay format V1.

| Change | Place | Note |
| --- | --- | --- |
| `database_id`, 16 bytes | [Meta page](../src/page/meta.rs), bytes 112–127 | Random at creation. [`checkpoint`](../src/db/checkpoint.rs) rewrites the page and must copy it. |
| Table owner: none or a subscription ID | `TableCatalogEntry` | Raise `MIN_ENCODED_TABLE_ENTRY_LEN`. |
| Subscriptions and their next ID | `CatalogData`, `CatalogChange` | Limit counts by the remaining bytes, as other entries do. |
| Primary key columns | `CdcDdlEvent::CreateTable`, `CdcSnapshot` | Empty for a table without one. |
| `FDBZ` frames | New `src/ingest/frame.rs` | Reuse the [CDC codec](../src/cdc/codec.rs). View rows get an entry tag that `.clog` files keep rejecting. |

1. Take the random ID from the operating system. Fail the creation of the
   database if that is not possible.
2. Add `Database::complete_cdc_bootstrap(slot, generation)`. Completing a
   completed generation succeeds. Any other generation fails.
3. Limit allocations in the decoder by the bytes received and by a memory
   reservation, not by lengths in the frame.
4. Let `pax-inspect` show the database ID, owners and subscriptions. Update
   [the format reference](../docs/STORAGE_FORMAT.md).

**Exit check.** All of M4, plus damaged catalog entries on open. The ID survives
a reopen, a checkpoint and a meta page restored from the WAL. Two new databases
get different IDs. The existing CDC tests pass with the extended event.

## 7. Z5 — Subscriptions and bootstrap

Create `src/ingest/subscription.rs` and `src/ingest/source.rs`.

1. Define `ReplicationSource` and its types. Implement `DatabaseSource` on the
   existing table and view slots. Add a test source that sends every event
   through the encoder and decoder of Z4.
2. Enforce read-only copies in `TxnState::insert`, `update` and `delete` and in
   the DDL functions of [the catalog](../src/db/catalog.rs). The applier marks
   its transaction with the subscription ID. Only the crate can set this mark.
   Add an early check in the binder.
3. Give the DDL functions an internal argument that says who calls them and
   which subscription entry to store in the same catalog image. Public functions
   pass "local". Z7 needs this to store `ddl_applied_ts` with the DDL.
4. Refuse reads of tables that are still loading, in relation binding and in the
   transaction's read methods. Also refuse new local views and `Tables` slots
   on them.
5. Implement the six steps of ZI-27 and the restart after a crash. Load in
   transactions limited by rows and bytes.
6. Check identity and cycles (ZI-25).
7. Implement `drop_subscription` with both options. `Keep` clears all owners in
   one catalog image. `Drop` removes one table at a time, so it must continue
   after a crash in the middle.

**Exit check.** The bootstrap part of M5. Crash the copy, the source and both
after every step. After the restart, exactly one slot exists on the source and
the copy equals the snapshot. Try every kind of write and DDL of ZI-24 through
SQL, a view, a trigger, a stream and the Rust API. Fill the catalog page during
a bootstrap: it must fail cleanly.

## 8. Z6 — Follow the source

1. Implement `step`: read one event, skip it if it is at or below the position,
   apply it, store the position, then acknowledge. Apply all tables of a commit
   in one transaction. Use the Z1 code without its retry on `IngestConflict`: a
   missing row means that the copies differ.
2. Compare source schema version and column count with the stored mapping before
   applying rows.
3. Sync the WAL before acknowledging if `sync_on_commit` is off. Limit
   acknowledgements to one per second, and one when idle. Store progress events
   before acknowledging them.
4. Run the checks of ZI-31 on attach. Finish an incomplete
   `complete_snapshot` call.
5. Implement `spawn`. The thread holds the database only while it works, so that
   closing the database ends it. Take no lock of one database while calling the
   other.
6. Add `wait_for_source_commit`, `list_subscriptions` and `SHOW SUBSCRIPTIONS`.

**Exit check.** The rest of M5. A random workload with updates, deletes,
duplicates and multi-table commits gives equal tables at every source commit,
not only at the end. Cover row predicates, view copies with and without `key`,
three instances in a row, and a crash between commit and acknowledgement. In
the release concurrency suite, run writers on the source, readers and vacuum on
the copy, and checkpoints on both. Let two instances in one process follow each
other's tables and check that neither blocks.

## 9. Z7 — DDL and failures

1. Apply the four schema events through the functions prepared in Z5. Store the
   new mapping and `ddl_applied_ts` in the catalog image of the DDL. For
   `DropTable`, this is the image inside the
   [`DropTable` WAL record](../src/wal/record.rs).
2. Add the typed error for active transactions and retry it. Hold no local
   transaction while running DDL.
3. Classify every `Error` variant as "retry" or "halt" in one `match` without a
   wildcard, so that the compiler asks about each new variant. Implement the
   delays of ZI-32 so that `step` and closing the database stay responsive.
4. Keep the state, the source commit and the error in the status. Clear them
   after success.

**Exit check.** All of M6. Crash before and after every DDL event. The event is
applied once and the position is correct. Run each halt case of ZI-31 and ZI-32,
remove the cause and continue. Close the database during a retry delay and
during a blocked drop.

## 10. Z8 — Costs and release checks

1. Add `src/bin/ingest-bench.rs`, modeled on
   [`view-cdc-bench`](../src/bin/view-cdc-bench.rs). Measure the cases of M7,
   pushes from several streams, and catching up after 100,000 source commits.
   Keep the data small and report the disk space used.
2. Decide with these numbers whether D7, one local commit per source commit, is
   fast enough. If not, propose a change to the specification first.
3. Measure SQL and commit costs without streams or subscriptions against
   `3f28237`. The new checks must not be measurable.
4. Update the CDC, Rust API, SQL, configuration, errors, operations and storage
   documentation. Operations needs: indexes for copies, vacuum, abandoned slots,
   promoting a copy, and recreating subscriptions after restoring a source.
5. Run a code review of the whole change and record the results.

## 11. Checks for every phase

The repository is on NFS, so keep build output and test databases on local disk:

```sh
export CARGO_TARGET_DIR=/var/tmp/fdb-ingest/target TMPDIR=/var/tmp/fdb-ingest/tmp
mkdir -p "$TMPDIR"
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests   # Z2, Z3, Z5, Z6, Z7
```

Print the seed of every random test, so that a failure can be repeated. Delete
`/var/tmp/fdb-ingest` after the last phase.

## 12. Main risks

| Risk | Where it shows | Response |
| --- | --- | --- |
| Retractions from tables without an index are slow | Z1 measurements | Document it. A hidden index over a row hash would be a separate proposal. |
| Repeated delete and insert of the same key leaves index entries until `VACUUM` | Z6 workloads | Prefer in-place updates (ZI-8). Document vacuum for copies. |
| The one-page catalog is too small for many copied tables | Z5, Z7 | Fail cleanly with `PageFull`. A larger catalog is outside this plan. |
| A write path misses the read-only check | Z5 | Check at the lowest level. The test lists every path. |
| Slow catch-up with one sync per commit | Z8 | Decide with numbers (D7). |
