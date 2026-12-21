# Phase G4 session temporary tables remediation

## Verdict

All ten findings of the [audit](AUDIT_REPORT.md) were verified against `8f9dd1e` and fixed in the working tree. The audit itself is unchanged. Each fix has a regression test. The patch is ready for review. Nothing was committed or pushed.

| Original | Verified | Invalid | Already resolved | Blocked | Deferred | Newly discovered |
| --- | --- | --- | --- | --- | --- | --- |
| 10 (6 medium, 4 low) | 10 | 0 | 0 | 0 | 0 | 1 |

The new finding is N-01 below. It has the same pattern as F-02.

**Correction to F-01.** The audit lists `ROLLBACK` and `abort()` as triggers. They are not: `abort` drops the transaction after its failed `rollback`, and the second `rollback` from `Drop` then reaches `abort_internal`, because the temp side is already marked finished. The leak happens only when the first rollback comes from `Drop`, for example when a session or an owned transaction is dropped while a transaction is open. The fix and the test cover that path.

## Requirement compliance

Requirements refer to [phase G4 of the graph plan](../../plans/graph/graph_plan.md#phase-g4-session-temporary-tables-rename-persisted-arrays--spill-cap). "Fails without fix" means the test was run with only that fix disabled and failed as the finding predicts. "By inspection" means it was not run that way.

| Requirement | Finding | Fix | Regression evidence | Status |
| --- | --- | --- | --- | --- |
| G4.2, `SES-3`/`SES-4` | F-01 Medium | `TxnOps::rollback` always runs the permanent `abort_internal` and returns the first error of the two sides. | `dropping_a_session_whose_temp_undo_fails_still_aborts_the_permanent_transaction` pins the temp tree, drops the session with its transaction open, then inserts the same primary key from another session. Fails without fix. | VERIFIED |
| G4.2, `SES-3`/`SES-4` | F-02 Medium | `finish_commit` no longer returns a temp error once the permanent commit is durable. Unfreed trees are kept for a later retry. | `temp_cleanup_failure_after_a_durable_commit_reports_success` pins the dropped tree during `COMMIT`. It expects success, a deferred tree that a later transaction frees, and the row after reopen. Fails without fix. | VERIFIED |
| G4.2, `SES-3`/`SES-4` | F-03 Medium | `TempTxnJournal::finish` only changes the catalog, which cannot fail, and returns the retired trees. Row undo runs next. Pages are freed last, and every free is attempted. A pinned tree, or one whose pages cannot be listed, goes to a per-store deferred list. | `failed_temp_free_on_rollback_is_reported_and_every_table_is_still_restored` runs the audit's `DROP TABLE a; CREATE TEMP TABLE b` example. It expects `PagePinned` from `ROLLBACK` and checks that `a` and its row come back. `rollback_keeps_a_pinned_retired_tree_until_a_later_transaction_ends` checks the retry. By inspection. | VERIFIED |
| G4.2, prepared plans | F-04 Medium | Name-resolved DDL no longer carries schema or index stamps. `PreparedStatement::name_stamps` records whether each name resolved to a temporary object. Execution fails only if that changed. This check replaces the special case for `DROP INDEX`. | `prepared_name_resolved_ddl_survives_its_own_effects_and_unrelated_schema_changes` runs each statement after drops, recreation and `ADD COLUMN`. `prepared_name_resolved_ddl_never_crosses_between_temporary_and_permanent_names` covers both directions for tables and indexes. By inspection. | VERIFIED |
| G4.5, `ENG-12` | F-05 Medium | The async worker passes the database `SpillManager` to its loop. On `SpillLimitExceeded` it rewinds, then waits for spill to drop when others hold some. It fails only when no one else holds spill, or when the step cannot fit beside the view's own runs. | `async_view_waits_for_spill_held_by_others_and_fails_on_its_own_overflow` holds the budget from outside, expects the new `spill` pause and no error, then catch-up. A second database expects a terminal error. Fails without fix. | VERIFIED |
| G4.1/G4.2, `SES-2` | F-06 Medium | `PaxMorselSource` caps workers on a temp table at one per 8 frames of the session pool, with at least 1. Pool size and memory use are unchanged. | `parallel_scans_of_a_temp_table_larger_than_its_pool_do_not_run_out_of_frames` scans and updates a 20,000-row temp table with 32 workers and 4 frames, ten times. Without the fix it failed on all three runs with `BufferPoolFull`. | VERIFIED |
| G4.2, `SES-3` | F-07 Low | A table's first replacement in a transaction is journaled. A tree the same transaction created is freed when it is replaced or dropped. Undo of `Rename`, `CreateIndex` and `DropIndex` skips a table that is gone, and an orphaned dropped index is freed. | `repeated_truncate_in_one_transaction_keeps_at_most_two_trees` fails without the fix, with the file growing from 0.85 MB to 16.6 MB. `temporary_objects_created_and_dropped_in_one_transaction_roll_back_and_commit_cleanly` covers the undo cases on both rollback and commit. | VERIFIED |
| G4.2, plan quality | F-08 Low | The runtime range re-cost takes the estimator from the transaction's `SessionCatalog`. | `bound_range_on_a_temporary_index_switches_to_an_index_scan` scanned 20,000 rows without the fix and fewer than 20 with it. | VERIFIED |
| G4.2 | F-09 Low | `TempIds` is a counter owned by each `SqlSession` and shared with its store. It is never reset, even when the store is released. | `temporary_ids_belong_to_their_session` exhausts one session, releases its store, and checks that another session is unaffected. | VERIFIED |
| G4.2 | F-10 Low | `catalog::take_permanent_id` is the only permanent allocator. It stops below `TEMP_ID_BIT`. | `permanent_table_and_index_ids_stop_below_the_temporary_bit` checks the helper, `create_table`, `create_index`, and that a failed `create_table_with_indexes` reserves no ID. | VERIFIED |
| G4.2 | N-01 (new) | A `TRUNCATE` naming both temp and permanent tables returned a temp cleanup error after the permanent truncate was durable. It now follows the F-02 rule. | Shares the F-02 mechanism. No dedicated test. | FIXED |

## Changes

- `src/db/txn.rs`: `TempTxn::finish`, `finish_commit`, `rollback`. `write_statement` uses `TempTxnJournal::changes`, which counts unjournaled replacements.
- `src/sql/temp_store.rs`: `TempIds`, `Retired`, the deferred list, `free_retired`, `retry_deferred`, the journal rewrite and the unit tests.
- `src/sql/planner.rs`, `src/sql/mod.rs`: `NameStamp`, `PhysicalPlan::resolved_names` and validation. `src/sql/executor.rs`: N-01.
- `src/dbsp/view.rs`, `src/db/{views,view_recovery}.rs`: F-05. `src/exec/pipeline/{scan,plan}.rs` and `BufferPool::capacity_pages`: F-06 and F-08. `src/db/catalog.rs`: F-10.
- Docs: `TRANSACTIONS.md` (end-of-transaction rules and bounded trees), `SQL.md` (prepared DDL, pool and IDs), `ARCHITECTURE.md`, `CONFIGURATION.md` and `DBSP_ZSETS.md` (async views and the spill budget).
- There are no on-disk format, configuration default or public API changes. `PreparedStatement` gains a crate-private field. `SessionTempStore::new` takes the session's `TempIds`.

## Verification

All database files were on local ext4 (`TMPDIR=/var/tmp/fdb-test`). `/tmp` is tmpfs and the checkout is on NFS.

| Command | Result |
| --- | --- |
| `cargo fmt --all -- --check` | PASS |
| `git diff --check` | PASS |
| `cargo clippy --locked --all-targets -- -D warnings` | PASS |
| `cargo test --locked --all-targets`, before the last scan change and the added F-01 test | PASS, 1,188 passed, 6 ignored (793 library tests) |
| `cargo test --locked --test spill_tests --test sql_index_tests --test sql_transaction_tests --test graph_sql_tests` and `--lib temp_store`, rerun after the last scan change | PASS |
| `cargo test --locked --release --test concurrency_tests` | PASS, 18 passed |
| New F-01 test and `--lib temp_store`, after the last test change | PASS |

## Decisions and limitations

- **No error after a durable commit.** Once the permanent side commits, a temp cleanup failure is not reported, so clients do not retry a committed transaction. A pinned tree, or one whose pages could not be listed, is retried when a later transaction of the session ends. A failure partway through `free_pages` may already have freed some pages, so that tree is not retried. Its remaining pages stay allocated until the session file closes. No counter exposes this yet.
- **Namespace rule.** A prepared statement that named nothing at prepare time records the name as permanent. It is then invalidated if a temp table of that name appears later. This matches the existing rule for other statements, which are invalidated when a temp table shadows them.
- **The F-05 wait has no time limit.** Like waits on memory pressure, the worker waits while other holders keep the budget. It ends when they release spill or when the view is stopped. `last_error` stays empty in the meantime.
- **F-06 limits parallelism rather than adding frames.** A larger pool would raise memory use per session under small `memory_limit_bytes`. A serial scan on a 4-frame pool that also writes into another temp table can still run out of frames. That case existed before this change and was not tested here.
- **F-09 only narrows the limit.** One session can still exhaust its own 2^31 IDs. Then only that session fails.
