# Z-set ingestion — implementation results

- **Snapshot** — 2026-12-22, working tree based on `7bd1973`
- **Specification** — [Z-set ingestion](../specs/zset_ingestion.md)
- **Plan** — [Phases Z1–Z8](zset_ingestion_plan.md)

**Current status.** Z1 is implemented. Z2–Z8 are open.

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

## 2. Measurements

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

## 3. Checks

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
