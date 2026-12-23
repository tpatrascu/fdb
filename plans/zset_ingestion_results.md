# Z-set ingestion — implementation results

- **Snapshot** — 2026-12-23. Z1 is commit `11333a1`, Z2 is `16df024`, Z3 is `d5911a5`, Z4 is `ed41fa5`, Z5 is `5865624`, Z6 is `b01b069`, Z7 is `dc7b1a1`, Z8 is the working tree based on it
- **Specification** — [Z-set ingestion](../specs/zset_ingestion.md)
- **Plan** — [Phases Z1–Z8](zset_ingestion_plan.md)

**Current status.** Z1 to Z8 are implemented, and so is [section 11 of the specification](../specs/zset_ingestion.md#11-replicated-commits-do-not-wait-for-a-sync), which was decided after Z8. See [section 23](#23-replicated-commits-without-waiting-for-a-sync).

## 1. Z1 — Apply a delta to base tables

| Step | Place |
| --- | --- |
| Public types, target resolution | [`ingest/mod.rs`](../src/ingest/mod.rs) |
| Folding, checks, conflicts and writes | [`ingest/apply.rs`](../src/ingest/apply.rs) |
| Finding retracted rows | [`ingest/locate.rs`](../src/ingest/locate.rs) |
| Shared folding | `fold_weighted_rows` in [`cdc/mod.rs`](../src/cdc/mod.rs) |
| Uniqueness check that ignores a set of rows | `unique_key_holder` in [`db/txn.rs`](../src/db/txn.rs) |

No persisted format changed.

### Details the specification leaves open

- **One conflict per edit.** If a retracted row changed, the insertion with the same key is not reported as a second conflict.
- **`WriteConflict` against real conflicts.** If a call finds both, it returns `IngestConflict`. If a concurrent transaction only holds a unique key, the call returns `WriteConflict` before writing, and the transaction stays usable.
- **`TooFewCopies`** reports the row itself as `current`.
- **Limit.** `max_rows_per_txn` applies to each call, not to the sum of several calls in one transaction. `0` means no limit.
- **Index choice.** Among several non-unique indexes, the one with the fewest estimated entries for the row's key is used.
- **Lookups are grouped by key.** Rows with the same index key are found in one pass over its entries, so many equal keys do not cost quadratic time.
- **Stale targets.** `CREATE INDEX` and `DROP INDEX` are refused while a transaction is active. During a call, only `ADD COLUMN` and a rename can make a target stale.

## 2. Z1 — Measurements

One million rows `(id, grp, name, n)`, 32 KiB pages, 4,096 buffer pages, `sync_on_commit` on,
local ext4, Intel i7-1165G7. Median time of `apply_zset` over 7 runs, without the commit.

| Access path | Delete 1 row | Delete 10,000 rows | Update 10,000 rows |
| --- | --- | --- | --- |
| Primary key on `id` | 21.8 µs | 57.7 ms | 112.1 ms |
| Non-unique index on `grp`, 10 rows per key | 41.9 µs | 146.0 ms | 166.3 ms |
| No index, one scan | 126.3 ms | 180.3 ms | 213.3 ms |
| Index on `n`, almost all rows with the same key | 293.1 ms | 336.3 ms | 379.3 ms |

- The shapes ran one after another on an otherwise idle machine. The build was a release build with LTO off, while the release profile of the repository uses thin LTO.
- The median commit took 1.1–15.9 ms. For comparison, 10,000 deletes by known `RowId` took 16–17 ms.
- 10,000 deletes through the index on `grp` varied from 61.9 to 319.3 ms between runs.
- **Switch from an index to the scan.** Visiting one index candidate costs about as much as scanning ten rows. The first version switched only after as many candidates as the table has rows, as the plan said. The last shape then took 1.62–1.65 s, about 11 times as long as without an index. The call now switches after a tenth of the table's rows, which limits the loss to about one extra scan.

## 3. Z1 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 36 binaries, four at a time | 1,356 passed, 1 failed, 6 ignored |
| Full rerun of the library tests with 5 threads | 860 passed |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 21 passed |
| Doc tests | Passed |

- **The failure** was `one_delta_larger_than_the_queue_is_replayed_async`, which gives up after 20 seconds. It is not related to Z1: next to unmodified `7bd1973` under the same load, both take about 5.5 s on an idle machine and about 22 s on a busy one.
- The random tests in [`ingest_tests.rs`](../tests/ingest_tests.rs) use fixed seeds and print them: 11–13 without a key, 21–23 with a primary key, 31–32 and 41–42 with nullable and several unique keys. Each delta runs on every access path. The tables must equal a `ZSet` model, and the CDC feed must equal the input.

## 4. `ADD COLUMN` on full leaves

Z6 and Z7 replicate `ADD COLUMN`, so this bug from before Z1 was fixed here.

- **Problem.** After `ADD COLUMN`, updates failed with "invalid PAX system array or heap bounds" if the rows of a leaf did not fit in one page with the added columns. With long text defaults, updates, inserts and `VACUUM` failed with `PageFull`. Compaction and splitting did not check that the new layout fits.
- **Fix.** Both now check the layout, including the space for defaults. Rows that do not fit keep the columns of their leaf, which readers and recovery already support. An insert or update splits such a leaf until the added columns fit. `VACUUM` leaves it alone.
- **Tests.** `rows_of_full_leaves_stay_writable_after_columns_are_added` and `a_leaf_without_room_for_added_columns_keeps_its_own` in [`pax_page_tests.rs`](../tests/pax_page_tests.rs). They cover three page sizes, up to 30 added columns, defaults, old snapshots, log replay and checkpoints. The `ADD COLUMN` race in the ingest tests uses full leaves too.

## 5. Open points

- **Very long defaults.** A default longer than an eighth of the page (4 KiB with 32 KiB pages) still makes older rows of the table impossible to update, and `VACUUM` fails with `Unsupported`. Compaction cannot write overflow pages. This also predates Z1.

## 6. Z2 — Ingest streams that apply each batch once

| Step | Place |
| --- | --- |
| Streams, numbers, fencing | [`ingest/stream.rs`](../src/ingest/stream.rs) |
| Stored positions, retries, vacuum. Knows nothing about streams, for Z5 | [`ingest/positions.rs`](../src/ingest/positions.rs) |
| Reserved table ID and hiding the table | `TableId::POSITIONS` in [`types.rs`](../src/types.rs), [`db/catalog.rs`](../src/db/catalog.rs), [`db/cdc.rs`](../src/db/cdc.rs), [`cdc/log.rs`](../src/cdc/log.rs) |
| Row access for the engine itself | `insert_system` and others in [`db/txn.rs`](../src/db/txn.rs) |
| Giving back empty leaves | `collapse_tree` in [`btree/mod.rs`](../src/btree/mod.rs) |

No persisted layout changed. The meaning of the retired pages in `LeafCompaction` was extended to the leaves of a collapsed tree.

### Different from the plan

- **`VACUUM` does not shrink a table.** It never frees empty leaves, so the table could not return to a few pages. After the vacuum, `collapse_tree` now replaces the tree by one leaf and frees the other pages. Recovery skips older changes to the freed pages, because a crash can tear them.
- **Limit.** This only works if all remaining rows fit in one page. With many streams or long names, leaves emptied after a long-running query stay behind.

### Details the specification leaves open

- **Number 0** fails with `IngestSequence`. It is never `AlreadyApplied`.
- **Retries.** The first retry is immediate. The others wait 1 to 64 ms, 127 ms in total.
- **Names** have 1 to 255 bytes, so that no page size needs overflow pages for them.
- **Unknown outcome.** The stream fails with `RecoveryRequired` until the database is reopened, and so does the list of all streams. The same holds after a panic during the commit. Other streams keep working.
- **Dropped streams** start again with epoch 1. Older handles stay invalid because they hold the old entry in memory.

### A bug from before Z2

After a crash, a table could hand out `RowId`s that were already in use. The next ID was derived from the rows of the last leaf only, and a vacuum can empty that leaf. It now also uses the lower bound of the leaf. Test: `row_ids_are_not_reused_after_the_last_leaf_was_emptied`.

## 7. Z2 — Measurements

100,000 pushes with one inserted row each, 8 KiB pages, 512 buffer pages, `sync_on_commit` off, local ext4,
Intel i7-1165G7, release build with LTO off. Mean time per push in each fifth of the run, from six runs.
The test is `push_time_does_not_grow_with_the_number_of_pushes` in [`ingest_streams.rs`](../src/db/tests/ingest_streams.rs).

| Old snapshot | First fifth | Last fifth | Pages of the table, then after the snapshot ended |
| --- | --- | --- | --- |
| No | 10.2–11.1 µs | 10.8–11.9 µs | 1, 1 |
| Yes | 10.7–12.6 µs | 12.8–14.4 µs | 1,014, 1 |

With an old snapshot, the last fifth was 14–26 % slower than the first in every run. Longer runs of 400,000 pushes show that the table of positions is not the reason:

| 400,000 pushes with an old snapshot | Runs | First eighth | Last eighth |
| --- | --- | --- | --- |
| Position only, empty batches, 512 buffer pages | 1 | 10.6 µs | 11.4 µs |
| With a row, 512 buffer pages | 1 | 12.3 µs | 24.9 µs |
| With a row, 4,096 buffer pages | 2 | 13.0 and 16.2 µs | 18.1 and 18.7 µs |
| With a row, 16,384 buffer pages, enough for all pages | 2 | 12.5 and 14.5 µs | 14.3 and 15.5 µs |

- The slowdown started after about 250,000 pushes and only when the buffer pool was too small for all pages. Why it starts there with both 512 and 4,096 pages was not examined.
- Without an old snapshot, single eighths took up to 72 µs per push. This also happened to commits without a stream. The cause was not examined.
- These longer runs used a temporary test that is not in the repository.

## 8. Z2 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 36 binaries, four at a time | 1,376 passed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 22 passed |
| Doc tests | Passed |

- **Crashes.** The directory of the open database is copied at each of the four commit hooks and opened again. The same batch is then pushed again and must be there once.
- **Tests that fail without their fix.** This was checked for the reused `RowId`s and for torn pages of a collapsed tree.
- **Races.** Six threads take two streams from each other while slots, checkpoints and conflicting inserts interfere. Another test vacuums and collapses the table next to pushes and long queries.

## 9. Z3 — Views as targets

| Step | Place |
| --- | --- |
| Conditions, pairing by key, hidden columns, check of the new rows | [`ingest/view.rs`](../src/ingest/view.rs) |
| Walk from a view to its table, also through materialized views | `ViewMapping` and `resolve_view_chain` in [`sql/binder/view_dml.rs`](../src/sql/binder/view_dml.rs) |
| Binding a saved definition with the columns of its time | `SavedCatalog::of_view` in [`sql/binder/catalog.rs`](../src/sql/binder/catalog.rs) |
| Reference client | [`tests/support/view_client.rs`](../tests/support/view_client.rs), described in the [Rust API](../docs/RUST_API.md#keeping-a-local-copy-of-a-view-in-sync) |

No persisted format changed. `IngestTarget::schema()` is a new public method. It returns the columns that a delta for the table or view must have.

### Different from the plan

- **Saved columns of in-memory views.** These views have no catalog entry to bind their definition with. Every `MaterializedView` now keeps the bindings of its tables in memory.

### Details the specification leaves open

- **One conflict per edit.** As for tables, the insertion that belongs to a conflicting retraction is not reported again.
- **Failing expressions.** If an expression of the view fails for a row of the delta, the call returns `IngestRejected` without the cause, because the cause could contain a hidden value. If it fails for a stored row, which only happens with ordinary views, the call returns `SqlExec`, also without the cause.
- **Views without a key.** The rows they show contain the whole stored row. A retraction that the view could never show is a `RowMissing` conflict.
- **`ADD COLUMN`.** A view that shows all columns but no key can no longer be a target after a column is added.
- **TTL.** Resolving a target is not a use of the view. Applying a delta is one, even an empty delta.

### A bug from before Z3

Dropping a view while its checkpoint was being written could leave an empty `views/v_<id>` directory until the next open. The checkpoint released its lock before it deleted its files, so the drop could not remove the directory. `StagedCheckpoint` now deletes the files first. The test `drop_wins_over_a_checkpoint_in_progress` found this. With eight copies running at once, it failed in 41 of 473 runs on unmodified `16df024`, in 98 of 973 with Z3, and in none of 937 after the fix.

## 10. Z3 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 37 binaries, four at a time | 1,390 passed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 23 passed |
| Doc tests | Passed |

- **Views.** [`ingest_view_tests.rs`](../tests/ingest_view_tests.rs) runs the example of the specification on ordinary, sync, async and in-memory views, each directly on the table and as a chain of two. The feed of each materialized view must deliver exactly the pushed rows.
- **Random deltas.** Seeds 51–55, one for each kind of view, 120 deltas each. An independent model decides whether a delta fits. An accepted delta must change the view and its feed by exactly its rows, and hidden columns must keep their values or get their defaults.
- **Hidden values.** Tests check that they do not appear in conflicts, or in the error when an expression fails for a stored row.
- **Clients.** Three clients per view with random edits, conflicts, lost answers and reconnects, seeds 61–66, on sync, async and in-memory views. Sync and async views also run with durable slots. After every step each client checks that it shows no edit twice, and in the end all copies equal the view.
- **Threads.** `clients_of_views_converge_while_others_write` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs) runs four clients on a sync and an async view next to SQL updates, `VACUUM` and checkpoints, seeds 71–75.

## 11. Z4 — Formats

**Existing databases have to be created again.** All formats keep version 1. Opening an older database fails with `the database has no ID; if an earlier build created it, create it again`.

| Step | Place |
| --- | --- |
| `database_id`, `Database::database_id()` | Bytes 112–127 of the meta page, [`page/meta.rs`](../src/page/meta.rs) |
| Table owner | `TableCatalogEntry` and `TableHandle` |
| Subscriptions and their next ID | [`ingest/subscription.rs`](../src/ingest/subscription.rs), `CatalogData`, `CatalogChange` |
| Primary key columns | `CdcDdlEvent::CreateTable`, `CdcSnapshot::primary_keys()` |
| `Database::complete_cdc_bootstrap` | [`db/cdc.rs`](../src/db/cdc.rs) |
| Frames, splitting of commits and snapshots | [`ingest/frame.rs`](../src/ingest/frame.rs), described in the [Rust API](../docs/RUST_API.md#frames-for-another-process-ingestframers) and the [storage format](../docs/STORAGE_FORMAT.md#88-frames-for-other-processes-fdbz-format-v1) |

Nothing creates subscriptions or owned tables yet, and nothing enforces ownership. That is Z5.

### Different from the plan

- **New direct dependency.** `getrandom` provides the ID. It was already compiled as a dependency of Arrow.
- **Owner.** The entry stores a subscription ID or `0`. System tables are recognized by their fixed IDs, as before, so they have no owner of their own.

### Details the specification leaves open

- **Checks on open.** The owner of each table and the relations of the subscriptions must agree in both directions. The slot generation is `0` exactly while the state is `Bootstrapping`, because ZI-27 stores both in the same step.
- **Dropped copies.** Dropping an owned table also removes its relation from the subscription. Otherwise the catalog could not be opened again.
- **Schemas in frames** are limited to 256 KiB per DDL event or `SnapshotBegin`. A catalog has to fit in one page of at most 64 KiB. Without this limit, a default value could need 32 times its size in memory.
- **Memory.** Decoded rows keep their memory reserved until they are dropped. `MemoryLimitExceeded` is the only error of the decoder besides `IngestFrameCorrupt`.
- **Part numbers** start at 0. The decoder keeps the state of one connection and rejects other frames between the parts of a commit.
- **Row counts** in `SnapshotEnd` are sums of weights. The receiver compares them in Z5.
- **Oversized rows.** A row that does not fit in the requested frame size gets a frame of its own. Beyond 256 MiB, encoding fails.
- **Push targets.** `PushBatch::resolve` finds the targets by name. `apply_zset` already compared all column names and types, so the frame code does not repeat it.

### Outdated documentation

The hex dump of a CDC frame lacked the field `wall_time_ms`. It was captured again, like those of the meta page and the WAL.

## 12. Z4 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 38 binaries, four at a time | 1,405 passed, 7 ignored |
| Doc tests | Passed |

- **Frames.** [`ingest_frame_tests.rs`](../tests/ingest_frame_tests.rs) takes frames of every kind with all column types and tries every truncation, every single bit flip and six extreme values at every offset. Bit flips run without a correction, with a corrected frame checksum, and with corrected checksums of the blocks inside as well. No single allocation may exceed 64 times the frame plus 4 KiB. With corrected checksums, a flip can give another valid frame, so these cases only require that nothing panics or allocates too much.
- **Real data.** A snapshot, an update of 500 rows, a `CREATE TABLE` and the changes of a view go through small frames and must arrive complete.
- **Database ID.** It survives a reopen, a checkpoint and a meta page that is restored from the WAL. Two new databases get different IDs.
- **Catalog.** Nine kinds of damage to owners and subscriptions are refused on open. Owners and subscriptions survive `ADD COLUMN`, a rename, `TRUNCATE`, `DROP` and a reopen. The entries are written by the test, since nothing creates them yet.
- **Not tested.** The operating system refusing a random number.

## 13. Z5 — Subscriptions, read-only copies and the initial copy

A subscription now copies tables or a view of another database, and only it may change the copies. Later changes follow in Z6.

| Step | Place |
| --- | --- |
| `ReplicationSource` and its types, `DatabaseSource` | [`ingest/source.rs`](../src/ingest/source.rs) |
| Creating, attaching and dropping, loading a snapshot, identity and cycles | [`ingest/subscriber.rs`](../src/ingest/subscriber.rs) |
| Who may read and write, changes of the stored subscriptions | [`db/subscriptions.rs`](../src/db/subscriptions.rs) |
| Checks of rows, applier mark | `writable_table`, `readable_table` and `readable_index` in [`db/txn.rs`](../src/db/txn.rs) |
| Checks of DDL, `DdlCaller` | [`db/catalog.rs`](../src/db/catalog.rs) |
| Early checks | [`sql/binder/`](../src/sql/binder/mod.rs), `apply_zset`, CDC slots |
| Source that sends everything through frames | [`tests/support/source.rs`](../tests/support/source.rs) |

The catalog has a new subscription state. The layout and the version of all formats stay the same.

### Different from the plan

- **Return value.** `drop_subscription` returns `Result<Option<AbandonedSlot>>`. The specification asks to report the name of a slot that is left on the source, but its signature had no place for it.
- **Third state.** `Dropping` is stored before the first table is dropped. Without it, a crash in the middle would leave an active subscription without some of its tables, and attaching it would look correct.
- **More API.** `Database::subscription(name)` and `Subscription::entry()` return the stored entry. Callers need it to see what is left after an error. `list_subscriptions` with the lag follows in Z6.
- **`DdlCaller` for `ADD COLUMN` and renames** is in place but has only local callers until Z7.

### Details the specification leaves open

- **Old snapshots.** A transaction that began before the copy was complete also gets `SubscriptionNotReady`. It would see only the part that was loaded when it began.
- **Failed creation.** `create_subscription` drops the slot, the tables and the entry again. If that fails too, the entry stays, so that attaching or dropping can finish it. A failure after step 5 never removes the copy.
- **Failed attachment.** The entry stays. The new slot is dropped if possible, so that it does not hold back the log of the source.
- **Loads** commit after 16,384 rows or 8 MiB, or earlier if the CDC limits of the copy require it. A single larger row gets its own transaction.
- **Untrusted snapshots.** The receiver checks the source ID, the names and kinds of the relations, column types, positive weights, the order of events and the row counts.
- **Keys of views.** The columns in `key` become `NOT NULL`. A `NULL` or a repeated key fails the copy.
- **Dropping with a reader.** `OnDrop::Drop` has the limits of `DROP TABLE`: it is refused while a view reads a copy or a transaction is active. Both are checked before anything changes. `OnDrop::Keep` has neither limit.
- **Refused before waiting.** `DROP TABLE` and `CREATE UNIQUE INDEX` on a copy report `ReplicatedTableReadOnly` even while transactions are active, because waiting for these would not help.
- **One attachment.** A second `Subscription` for the same entry is refused while the first exists.

## 14. Z5 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 39 binaries, four at a time | 1,433 passed, 7 ignored |
| `cargo test --locked --release`, LTO off: `concurrency_tests`, `subscription_tests` | 23 and 24 passed |
| Doc tests | Passed |

- **Crashes.** [`subscription_tests.rs`](../tests/subscription_tests.rs) stops the initial copy before and after every call to the source and every event of the snapshot, and copies the files of both databases at that point. Then the copy, the source or both continue from these files. The source also changes before the subscription is attached again. Each time there must be exactly one slot, and the copy must equal the old snapshot if step 5 was durable, or a new one if not. One run uses a copy with `sync_on_commit` off. Another fails repeatedly while starting again, each time one point later.
- **Not covered by these points:** a crash between two local steps without a call to the source, for example between two `CREATE TABLE`s of the copy. [`db/tests/subscriptions.rs`](../src/db/tests/subscriptions.rs) reopens a database with partial copies and crashes between two dropped tables.
- **Ownership.** 19 SQL statements, among them writes through a view and a new trigger, and all row and DDL functions of Rust, `apply_zset` on a table and two views, and a stream must fail and change nothing, also after a reopen. `DROP INDEX` on the primary key fails as for any table.
- **Loading.** After every event of the snapshot, queries, views, indexes, CDC slots and Rust reads must fail. A thread that queries the copy all the time must see an error or the sum of a complete snapshot, while another thread writes to the source (generator seed `0x5eed`, but the interleaving is not reproducible).
- **Full catalog page.** An 8 KiB catalog page is filled with tables, which are then dropped one at a time. Every attempt must fail with `PageFull` and leave nothing on either side, until one succeeds.
- **Wrong snapshots.** 19 kinds are refused and leave nothing behind.
- **Changed test.** The test that owners survive every catalog change used local DDL on owned tables, which is now refused. It checks the refusal and changes other tables instead.

## 15. Z6 — Following the source

A subscription now applies the later commits of its source, one local commit for each. **Changes of the schema are not replicated yet.** They halt the subscription until Z7.

| Step | Place |
| --- | --- |
| `step`, `spawn`, acknowledgements, checks on attach, status | [`ingest/follow.rs`](../src/ingest/follow.rs) |
| Deltas in several batches | `TargetRows` in [`ingest/apply.rs`](../src/ingest/apply.rs) |
| Positions of subscriptions | [`ingest/positions.rs`](../src/ingest/positions.rs), in the same table as those of streams |
| `SHOW SUBSCRIPTIONS` | [`sql/`](../src/sql/executor.rs) |

No persisted layout changed. The table of positions has rows for subscriptions now, whose names start with a NUL character. Streams cannot use such names.

### Different from the plan

- **Progress is acknowledged every 5 seconds at most,** not every second. Storing it is a local commit. Two databases that follow each other would answer each other's commits without end.
- **Progress is stored only right before it is acknowledged.** `position` in the status and `wait_for_source_commit` count it at once.
- **A worker acknowledges when it is stopped.** Without this, workers that ran for less than a second never acknowledged anything, and each new one had to skip all earlier commits again. The concurrency test found this.
- **Signatures.** `list_subscriptions` and `spawn` return a `Result`. The first may have to read the table of positions, the second can fail to start a thread.
- **`Retrying`** is not a state yet. Every error halts, and the next step or attachment tries the same commit again. Z7 adds the delays.
- **`Dropping`** is shown as a state, since the catalog has it since Z5.

### Details the specification leaves open

- **After an error,** the next step connects again and repeats the checks of ZI-31.
- **`CommittedWithDegradedCdc`** counts as applied. The message is in `last_error` until the next applied commit.
- **Untrusted changes.** Parts out of order, unknown relations, another schema version and another number of columns are refused.
- **Waiting.** `wait_for_source_commit` fails if the subscription is halted or dropped. While no source is attached, it keeps waiting.
- **Workers.** Dropping the handle stops the thread. One wait for the source takes at most 100 ms, so stopping, dropping the subscription and closing the database take effect soon.
- **Local indexes** are looked up inside the transaction. `CREATE INDEX` is refused while a transaction is active, so on a busy copy it may have to be repeated.

### Open points

- **Long queries on the copy.** If a row changes very often during a long query, the subscription halts with `PageVersionChainFull`. It continues after the query ended and the table was vacuumed. Z7 has to decide whether to retry this.

## 16. Z6 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 40 binaries, four at a time | 1,453 passed, 2 failed, 7 ignored |
| Library tests with 4 threads, next to those of `5865624` | 880 passed, and 879 for `5865624` |
| `cargo test --locked --release`, LTO off: `concurrency_tests`, `follow_tests`, `subscription_tests` | 24, 20 and 24 passed |
| Doc tests | Passed |

- **The failures** were `one_delta_larger_than_the_queue_is_replayed_async`, as in Z1, and `constrained_memory_and_descriptors_only_slow_output_down_async`. Both depend on the load. They passed in the run next to the previous commit.
- **Lighter test.** After the full run, the concurrency test for copies was given fewer commits, because catching up took 82 s on the busy machine. It was then run again with its whole suite, in debug and release builds.
- **Every commit.** [`follow_tests.rs`](../tests/follow_tests.rs) runs random transactions, seeds 81–83, and compares five copies with the source at every position they reach: all tables, row predicates, a view with a key, one without, and an aggregate. Copies fall behind, are attached again and the database is reopened in between.
- **Crashes.** Following stops before and after every call to the source. Then the copy, or both databases, continue from the files of that point, with and without `sync_on_commit`. The rows must be equal, and there must be one slot.
- **Threads.** `copies_follow_a_busy_source_while_they_are_read_and_maintained` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs) has three writers, two copies in a row, readers, a local view, `VACUUM`, checkpoints, and a worker that is replaced every 200 ms.
- **Tests that fail without their safeguard.** Checked in a separate copy of the code for: skipping repeated commits, storing progress before acknowledging it, syncing before acknowledging, noticing lost commits, and the 5 seconds. **Not covered:** that `drop_subscription` gets its turn between two steps of a busy worker. The tests also passed without that code.
- **Changed test.** `a_database_delivers_every_later_change_until_it_is_acknowledged` uses larger frames, because the test source now splits commits into several parts.

## 17. Z7 — Schema changes and failures

A subscription now repeats `CREATE TABLE`, `ADD COLUMN`, a rename and `DROP TABLE` of its source. Failures that pass by themselves are tried again, all others halt it.

| Step | Place |
| --- | --- |
| Applying the four events | [`ingest/ddl.rs`](../src/ingest/ddl.rs) |
| Which failures are temporary, delays | [`ingest/retry.rs`](../src/ingest/retry.rs) |
| Retrying within `step`, status | [`ingest/follow.rs`](../src/ingest/follow.rs) |
| Creating a copy, shared with the initial copy | `create_copy` in [`ingest/subscriber.rs`](../src/ingest/subscriber.rs) |
| `Error::TransactionsActive` | [`db/catalog.rs`](../src/db/catalog.rs), [`db/subscriptions.rs`](../src/db/subscriptions.rs) |

No persisted layout changed.

### Different from the plan

- **`TransactionsActive`** also replaces the general error of `TRUNCATE`, `CREATE INDEX` and `DROP INDEX`. The messages are the same as before.
- **`PageVersionChainFull` is retried.** This was open since Z6. The subscription waits until the long query has ended and somebody has run `VACUUM`. It does not run `VACUUM` itself, because that can take long on a large table and would be repeated during the whole query.
- **Local I/O errors halt.** The specification names only I/O of the source. After a failed write here, the log can be in doubt.
- **Memory.** A request that is larger than the limit by itself halts, since it never fits.
- **Rings.** Before each replicated `CREATE TABLE`, the cycle check of ZI-25 runs again. Three databases could form a ring without any of them noticing on creation, if they subscribed in a certain order. Before Z7 this was harmless, because a new table halted the subscription.

### Details the specification leaves open

- **New outcomes.** `StepOutcome::SchemaChanged` has no local timestamp, because a schema change only gets one if CDC records it. `StepOutcome::Retrying` is returned if the next attempt is not due within the timeout.
- **Names of key indexes.** A renamed copy keeps the name of its index. If `<table>_pkey` is taken, the next copy uses `<table>_pkey1` and so on. This also applies to the initial copy, which failed before. No other name could have helped there, since the subscription chooses it.
- **Listed tables** are followed by their ID. The stored scope keeps the names from the creation.
- **Untrusted events.** A schema version that is not the next one, an unknown or repeated table, a new table outside the scope, and a schema change together with other entries are refused.
- **After a drop that failed halfway,** the subscription reports `RecoveryRequired` until the database is reopened. Without this check, it would have acknowledged a drop that may not be in the log.
- **Synced before every acknowledgement,** also with `sync_on_commit`, for the same reason. This costs nothing if everything is synced already.
- **`attach_subscription` and `create_subscription`** do not retry. They return the error at once.

### Open points

- **A copy that is never idle.** `DROP TABLE` needs a moment without any transaction. If queries overlap without a gap, replication waits until there is one. The specification accepts this. An alternative would be to hold back new transactions for a short time.

## 18. Z7 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 41 binaries, four at a time | 1,474 passed, 7 ignored |
| `cargo test --locked --release`, LTO off: `concurrency_tests`, `replicated_ddl_tests`, `follow_tests`, `subscription_tests` | 25, 16, 19 and 25 passed |
| Doc tests | Passed |

Two tests of `replicated_ddl_tests` were added after the full run. The suite was then run again in debug, where all 17 passed.

- **Every event.** [`replicated_ddl_tests.rs`](../tests/replicated_ddl_tests.rs) compares columns, primary keys and rows of all tables after 16 scripts, among them swapped names, a dropped table whose name is used again, and a taken index name.
- **Random changes.** Seeds 101–104 mix schema changes and rows on five names. The first copy must equal the source at every position it reaches, and a copy of that copy after every round.
- **Crashes.** Following stops before and after every call to the source, which includes the moments right before and after each event is applied. The copy, or both databases, continue from the files of that point, with and without `sync_on_commit`. A crash within one local schema change is not simulated here. It is the same WAL record as for local DDL.
- **Blocked drop.** It waits while a transaction is open, reports `Retrying` and continues afterwards. Stopping the worker, closing the database and dropping the subscription take less than a second meanwhile.
- **Halts.** Dependent views, taken names, a full catalog page, wrong events and a slot that disappears. All except the last continue once the cause is gone. The cases of ZI-31 on attach are in `follow_tests.rs` and `subscription_tests.rs`.
- **Threads.** `copies_follow_changes_of_the_schema_while_they_are_read_and_maintained` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs) changes the schema 25 times over, next to a writer, readers of the copy, `VACUUM` and checkpoints.
- **Tests that fail without their safeguard.** Checked in a separate copy of the code for: the ring check, the check for a half finished drop, storing the position with the schema change, comparing schema versions, free index names, growing delays, retrying `PageVersionChainFull`, the unchanged status between attempts, and noticing during a delay that the database was closed. **Not covered:** that a worker notices `stop` during a delay at once. Without that code it takes up to one second, and the tests also passed.
- **Changed tests.** The test that schema changes halt is gone. The long query is now retried instead of halting. A taken index name no longer fails the initial copy.

## 19. Z8 — Measurements

[`ingest-bench`](../src/bin/ingest-bench.rs), release profile of the repository (thin LTO), 32 KiB pages, 4,096 buffer pages, local ext4, Intel i7-1165G7 (virtual machine with 8 cores), idle desktop. Rows are `(id, grp, name, n)`. All parts take 2:12 minutes and at most 1,103 MiB of disk space. The benchmark checks that every copy has all updates.

### Applying a delta to 1,000,000 rows

`sync_on_commit` on. Median of 21 calls with one row and 7 calls with 10,000 rows, in ms, as `apply_zset` / commit.

| Rows found through | Update 1 | Delete 1 | Insert 1 | Update 10,000 | Delete 10,000 | Insert 10,000 |
| --- | --- | --- | --- | --- | --- | --- |
| Primary key | 0.024 / 1.1 | 0.015 / 1.1 | 0.015 / 1.1 | 86.6 / 3.1 | 42.0 / 2.5 | 66.1 / 5.3 |
| Index, 10 rows per key | 0.033 / 1.1 | 0.034 / 1.1 | 0.010 / 1.1 | 126.5 / 10.6 | 258.1 / 7.4 | 30.5 / 5.6 |
| Scan | 49.9 / 1.8 | 107.9 / 6.9 | 0.029 / 1.5 | 174.3 / 9.7 | 156.8 / 7.4 | 21.3 / 4.6 |

A scan ends once all rows are found. The updated rows are anywhere in the table, so the median is half a scan. The deleted rows had just been updated and are at the end.

### Pushes from several streams

Updates of one of 100,000 rows by primary key, compared with updates by row ID in a plain transaction. Commits per second, median of 3 rounds.

| Threads, one stream each | Row ID, synced | Stream, synced | Row ID, not synced | Stream, not synced |
| --- | --- | --- | --- | --- |
| 1 | 885 | 839 | 89,239 | 46,655 |
| 2 | 1,001 | 897 | 74,663 | 55,951 |
| 4 | 1,752 | 1,715 | 68,225 | 74,284 |
| 8 | 3,376 | 3,297 | 59,650 | 59,968 |

With syncs, streams share them like all other commits: 3.9 commits per sync with 8 threads, against 4.0.

### Catching up

A copy of a table with 100,000 rows that was detached while the source committed updates.

| Rows found through | Source commits × rows | `sync_on_commit` of the copy | Time | Commits/s | WAL syncs |
| --- | --- | --- | --- | --- | --- |
| Primary key | 100,000 × 1 | off | 5.3 s | 18,865 | 5 |
| Primary key | 10,000 × 1 | on | 12.2 s | 818 | 10,000 |
| Primary key | 10,000 × 10 | off | 1.9 s | 5,277 | 1 |
| Primary key | 1,000 × 10 | on | 1.4 s | 708 | 1,000 |
| Index, 10 rows per key | 10,000 × 1 | off | 0.6 s | 17,402 | 0 |
| Scan | 1,000 × 1 | off | 6.1 s | 165 | 5 |

An earlier run with 100,000 synced commits took 140.6 s, or 711 commits per second. The largest case took 137 MiB on the source and 121 MiB on the copy.

### Following a source that is written

The source syncs its commits. Both databases use the same disk. Median of 3 rounds of one second.

| Threads on the source | `sync_on_commit` of the copy | Source commits/s | Applied/s | Commits behind at the end |
| --- | --- | --- | --- | --- |
| 1 | on | 465 | 463 | 2 |
| 1 | off | 849 | 848 | 1 |
| 8 | on | 1,911 | 473 | 1,439 |
| 8 | off | 3,321 | 3,316 | 4 |

### Databases without streams and subscriptions

The new version against `3f28237`, both built with the same profile.

| Operation | Instructions before | Instructions now | Change | Median time, 28 alternating runs |
| --- | --- | --- | --- | --- |
| Empty transaction | 2,165 | 2,166 | 0.0% | +1.3% |
| `get` | 11,223 | 11,258 | +0.3% | +1.8% |
| Update and commit | 56,768 | 57,879 | +2.0% | −0.9% |
| SQL `INSERT` | 93,433 | 93,511 | +0.1% | +2.7% |
| SQL `SELECT` by key | 484,289 | 473,950 | −2.1% | −0.1% |
| SQL `UPDATE` by key | 185,750 | 197,137 | +6.1% | +6.2% |
| SQL `SUM` over 100,000 rows | 6,859,569 | 6,860,240 | 0.0% | +1.7% |

- **The times prove little.** Single runs of the same version differed by 25 to 74%, so changes of a few percent cannot be seen in them. The instruction counts repeat within 2%.
- **The checks cost up to about 0.5%.** With the allocator's cache switched off (`glibc.malloc.tcache_count=0`), SQL `UPDATE` takes 0.5% more instructions than before, and update and commit 0.6%.
- **The remaining difference of `UPDATE` comes from the allocator.** Both versions request the same number of blocks of the same sizes per statement, 325.5. The profile shows the additional instructions in a loop of glibc 2.43 that goes through a list of free large blocks. Its length depends on what the process allocated before. With other cache sizes the difference is between 2% and 168%, always in the same direction. Nothing was changed for this, since fdb does the same work.

## 20. Z8 — Is one commit per source commit fast enough?

**Applying is fast enough, waiting for the disk is not.** Without syncs, a copy applies about 19,000 commits per second. With `sync_on_commit`, it is limited to one commit per WAL sync. A source with several writing threads shares syncs and is faster, so the lag grows without limit.

The plan asks for a proposal before any change. It was to keep one local commit per source commit, but not to wait for a sync, because the position is synced before the source is told anyway. The proposal was accepted, see [section 23](#23-replicated-commits-without-waiting-for-a-sync). The measurements in section 19 are from before.

## 21. Z8 — Code review of the whole change

Reviewed: all changes since `3f28237`, by reading, with tests where something was unclear. No bug that needed a change of the code was found.

- **A chain can show an incomplete table.** If the middle one of three databases starts a new subscription, the last one receives the initial copy in several commits. A probe with 60,000 rows saw 0, 16,384, 32,768 and 49,152 rows there, while the middle one refused to read the table. No data is wrong at the end. Now documented as a limitation in the Rust API and in ZI-34. A fix would need a marker in the CDC log that holds back the table until it is complete.
- **A commit that needs too much memory in total is retried without end.** Only a single request above the limit halts the subscription. The status is `Retrying` with the reason. Operations and Errors now say to raise `exec.memory_limit_bytes`.
- **Checked without findings:** position locking and fencing, finding rows and falling back to a scan, unique keys, translation of view rows, limits of the frame decoder, ownership checks on every write path, catalog images with schema changes, retries, syncing before slots deliver, and `collapse_tree`. There is no new `unsafe` code.

### Documentation

- **Operations:** promoting a copy, a source or copy restored from a backup, slots of a lost copy, commits that need too much memory, and syncs as the reason for a growing lag.
- **Rust API:** costs per access path, speed of subscriptions, chains.
- **Configuration, CDC, Errors, Contributing, Glossary, README files:** the points above and where to find ingestion.
- **SQL and Storage format** already described everything. They were compared with the code and not changed.

## 22. Z8 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 42 binaries, four at a time | 1,475 passed, **1 failed**, 7 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 25 passed |
| Doc tests | Passed |
| `ingest-bench`, all parts | Passed its own checks |

- **The failed test is not related to ingestion.** `g7_variance_and_mode_are_exact_across_threads_and_spills` in [`sql_query_tests.rs`](../tests/sql_query_tests.rs) runs a query with two threads and a limit of 256 KiB, and failed with `execution memory limit exceeded (requested 262264 bytes, limit 262144 bytes)`. Alone it passed 10 of 10 times. With 12 processes at once it failed 2 of 48 times, and 3 of 48 times in `3f28237`, before the first phase. It was not changed then. The cause was in the engine and is fixed since: one batch could grow the table of a worker far past the spill trigger, because its steps did not count the exact sums of new groups.
- **No new tests.** Z8 changes no engine code.

## 23. Replicated commits without waiting for a sync

| Step | Place |
| --- | --- |
| Commit without a sync, and remember it | `flush_commit_unsynced`, `sync_commits` in [`wal/manager.rs`](../src/wal/manager.rs), `CommitSync` in [`db/commit.rs`](../src/db/commit.rs) |
| Only for transactions of an applier | `commit_with_stats` in [`db/txn.rs`](../src/db/txn.rs) |
| Slots and view outputs sync first | [`cdc/reader.rs`](../src/cdc/reader.rs), [`db/cdc.rs`](../src/db/cdc.rs), [`db/view_replication.rs`](../src/db/view_replication.rs) |
| Sync after a failure, on detaching and before promoting | [`ingest/follow.rs`](../src/ingest/follow.rs), [`ingest/subscriber.rs`](../src/ingest/subscriber.rs) |

No persisted layout changed.

### Different from the proposal

- **Promoting a copy** syncs before the slot on the source is dropped. Otherwise a power loss could undo commits that nobody can send again. The proposal had missed this.
- **After a failure and on detaching** the log is synced too. Otherwise the last commits could stay unsynced for as long as the source cannot be reached.
- **Other databases do not pay.** The log remembers the last commit that did not wait. Slots and views sync only up to that one, and do nothing if there is none.

### Measurements

Same benchmark, machine and settings as in section 19. Both rows of each pair now do the same work.

| Case | `sync_on_commit` of the copy | Before | Now |
| --- | --- | --- | --- |
| Catching up, 1 row per commit | on | 818 commits/s | 25,812 commits/s |
| Catching up, 1 row per commit | off | 18,865 commits/s | 25,542 commits/s |
| Catching up, 10 rows per commit | on | 708 commits/s | 5,540 commits/s |
| Catching up, 10 rows per commit | off | 5,277 commits/s | 5,677 commits/s |
| Following 8 writing threads | on | 473 of 1,911 commits/s | 3,126 of 3,126 commits/s |
| Following 8 writing threads | off | 3,316 of 3,321 commits/s | 3,199 of 3,206 commits/s |

Nothing changed for copies with `sync_on_commit` off, so the differences there show how much the machine varies.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 42 binaries, four at a time | 1,483 passed, 7 ignored |
| `cargo test --locked --release`, LTO off: `concurrency_tests`, `replicated_ddl_tests`, `follow_tests`, `subscription_tests` | 25, 17, 19 and 25 passed |
| New tests, 30 runs in debug and release, eight at a time | Passed |
| Doc tests | Passed |

- **Power loss.** [`unsynced_commits.rs`](../src/db/tests/unsynced_commits.rs) copies the files of a database and cuts the log after the last synced record. All other files keep what was written, which is the worst case for the CDC log and view output. The copy then continues from there. The tests cover a chain of three databases, durable slots of both kinds of views, new slots, promotion, a source that fails, and local commits.
- **Tests that fail without their safeguard.** Checked in a separate copy of the code for each sync of ZI-36, the sync before an acknowledgement, the commit without waiting, and that other databases do not sync more than before.
- **The intermittent failure of section 22** did not occur in this run. Nothing was changed about it.
