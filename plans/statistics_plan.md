# Implementation plan for the statistics service

- **Specifications:** [Statistics](../specs/statistics.md), ST-1 to ST-8 and ST-12 to ST-14, and [FI-52](../specs/frt_improvements_9.md#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change), which is the reason for the service
- **Not here:** ST-9 to ST-11, the method of a join and its estimates. They are [part B of the planner plan](planner_plan.md#3-part-b-one-stage-for-reading-and-joining)
- **Starting point:** fdb `ae556d2` with [FI-51](frt_improvements_9_plan.md). See the [order of all plans](implementation_order.md)
- **Policy:** V1 as in [AGENTS.md](../AGENTS.md). Nothing that is stored changes. The Rust API changes: `PreparedStatement::plan` becomes a method, and its public stamps go away
- **Results** go to `plans/statistics_results.md`: commits, checks, measurements and deviations

## 1. Overview

| Step | Main change | Files |
| --- | --- | --- |
| **Part A** | **The service** | |
| [A1](#a1-ask-once-and-only-for-what-is-needed) | Sizes and samples are asked for separately, and each answer is remembered while planning (ST-4, ST-6) | [opt/stats.rs](../crates/fdb-query/src/sql/opt/stats.rs), [sql/stats.rs](../src/sql/stats.rs), [temp_store.rs](../src/sql/temp_store.rs) |
| [A2](#a2-count-check-and-keep) | Count changes, keep samples, number the statistics (ST-1 to ST-3, ST-5, ST-8) | New: `src/db/statistics.rs`. [btree/mod.rs](../src/btree/mod.rs), [txn.rs](../src/db/txn.rs), [catalog.rs](../src/db/catalog.rs) |
| [A3](#a3-the-thread) | The thread, and what a host sees (ST-7, ST-14) | `statistics.rs`, [db/mod.rs](../src/db/mod.rs) |
| **Part B** | **Prepared statements keep up (FI-52)** | |
| [B1](#b1-a-plan-that-can-be-replaced) | The plan of a statement can be replaced. No other change | [statement_plan.rs](../src/sql/statement_plan.rs), [sql/mod.rs](../src/sql/mod.rs) |
| [B2](#b2-follow-the-indexes) | Plan again when an index comes or goes. **Fixes the wrong result** | `sql/mod.rs`, [executor.rs](../src/sql/executor.rs), [index_build.rs](../src/db/index_build.rs) |
| [B3](#b3-follow-the-data) | Plan again for a new edition, for statements on one table | `sql/mod.rs` |
| **Part C** | **Better estimates, and joins** | |
| [C1](#c1-try-filters-on-sampled-rows) | Try filters on sampled rows (ST-12) | `opt/stats.rs`, new: `opt/sample.rs` |
| [C2](#c2-joins-follow-the-data-too) | Statements with joins follow editions, and the rows of views | `sql/mod.rs` |
| [C3](#c3-plans-for-frequent-and-rare-values) | Several plans for one parameter (ST-13) | `sql/mod.rs`, `sql/stats.rs` |

Each step is one commit with its tests and documentation, and all tests pass after each.

**Order**

- **A and B need nothing from the planner plan.** They can come before its part B, and B2 fixes a wrong result. B2 itself only needs A1 and B1. If it comes before A2, it adds `TableStatistics` with nothing but `index_epoch`.
- **C needs step [B4 of the planner plan](planner_plan.md#b4-choose-by-cost).** With better estimates but without a method chosen by cost, queries got slower in the trial, 7.7 instead of 6.2 times the best plan.

### What reading the code showed

These points made the first version of the specs impossible or worse. The specs now say the same as this plan:

| Finding | What the plan does |
| --- | --- |
| **`TRUNCATE` replaces the `TableHandle`.** With numbers in the handle, `index_epoch` would start again at 0 and could later reach the number that an old plan remembers. The plan would then count as current after a unique index was dropped, which is the wrong result of FI-52 again | The numbers are in an `Arc<TableStatistics>`, and the new handle takes over that of the old one. Numbers never go down |
| **A `Weak<TableHandle>` in the queue would be dead after `TRUNCATE`,** and `queued` would stay set for ever | The queue has the `TableId`, and the thread looks up the current handle |
| **The thread must not read temporary tables.** They have their own small buffer pool without a checkpoint gate. A page that somebody reads makes `ROLLBACK` or `COMMIT` fail with `PagePinned`, [as tests show](../src/sql/temp_store.rs) | The session that owns the table checks and samples it, when it plans or runs a statement. Nobody else uses these tables, so this needs no lock |
| **Sessions mix up the statistics of their temporary tables today.** Each session numbers its tables from the same start, and the cache is common to all | Goes away with the cache. The effect was only a wrong estimate |
| **A page may be freed between two pages of a sample,** if the gate is taken anew for each | For each page, look up the handle again under the gate, and stop if it is another one |
| **The first check would always give a new edition,** because there is nothing to compare with. After opening, every statement would be planned twice | The first statement that asks for a table's edition records the basis. A check without a basis only sets it |
| **`refresh_statistics` need not wait for the thread** | It does the same check itself, under the lock that the thread also takes |
| **1,000 joined tables could keep 250 MB of samples** | All sampled rows together may have 16 MB. Above that, a sample has only its five numbers per column |
| Do all writes go through `write_row`? | Yes. Its four callers are the only ones that insert, update or delete rows of tables |

## 2. Part A: The service

### A1. Ask once, and only for what is needed

**Split the question.** In `TableStatsProvider`:

```rust
/// Sizes and indexes. Reads no leaf, except for a table with a single page.
fn table_stats(&self, table_id: TableId) -> Option<TableStats>;

/// What the values of the columns look like in a table of `rows` rows. Can read pages.
fn column_stats(&self, table_id: TableId, rows: f64) -> Option<Arc<Vec<ColumnStats>>> { None }
```

- `TableStats::col_stats` goes away. About ten tests build a `TableStats` and lose that line. `StaticStatsProvider` gets a second map.
- `compute_meta` calls `column_stats` only if the graph contains more than `Scan`, `Filter`, `Project`, `TopK`, limits and boundaries. `estimate_inner` in [recursive.rs](../crates/fdb-query/src/exec/pipeline/recursive.rs) calls it too.
- The choice of an index, `UPDATE` and `DELETE`, and `index_cost` at execution only call `table_stats`. So they no longer sample.

**Remember the answers.** `SessionCatalog` gets `answers: Option<&'a PlanAnswers>`:

```rust
/// What the planner was told about each table while it makes one plan.
#[derive(Default)]
pub(crate) struct PlanAnswers {
    tables: RefCell<BTreeMap<TableId, TableAnswers>>,
    /// Matches by index and key. The key is compared as its text.
    matches: RefCell<HashMap<(IndexId, String), Option<f64>>>,
}

struct TableAnswers {
    /// Read before anything else about the table.
    index_epoch: u64,
    edition: Option<u64>,
    indexes: Option<Vec<IndexDef>>,
    stats: Option<TableStats>,
    columns: Option<Arc<Vec<ColumnStats>>>,
}
```

- `prepare_inner` creates it. An execution, `Database` and `SnapshotTable` have none and ask each time.
- **`SessionCatalog::list_indexes` writes to it as well.** The binder asks there, so also tables count that the optimizer removes later. The two numbers are filled in from A2 and B2 on.

**Tests:** a counter in a test provider shows that each question is answered once for a join. After opening a database, `WHERE id = 5`, an `UPDATE`, a `DELETE` and a prepared range take no sample. The plans of all tests stay the same.

### A2. Count, check and keep

**`src/db/statistics.rs`** has `TableStatistics` as in [ST-1](../specs/statistics.md#31-the-service):

- It is in an `Arc` in the `TableHandle`. If B2 came first, it already exists with `index_epoch`.
- A check holds the lock of `basis` from start to end, including a new sample. So there is one check at a time for each table, whoever does it.
- `check_at` starts at 64. For system tables it is `u64::MAX`, because nobody plans with them.

**One function does all the work,** for the thread, for sessions with temporary tables and for `refresh_statistics`:

```rust
/// Compare the table with the last edition. Replaces a sample that was used, then gives the new number.
fn check(table: &TablePages<'_>, now: Instant, force: bool) -> Result<Checked>;

pub(crate) enum Checked {
    Same,
    NewEdition,
    /// Something has changed, but the last edition is too recent.
    CheckAgain(Instant),
}
```

1. Clear `queued` first and then read `changes`. A write after that wakes again.
2. Estimate the rows with `split_table_morsels`, and set `check_at` to `changes` plus a quarter of the rows, at least 64. Do that also after an error (ST-8).
3. Compare with the basis by the table in [ST-5](../specs/statistics.md#31-the-service). Fewer than 64 rows count as 64.
4. For a new edition: if `sample_used` is set, take a new sample, store it and clear the flag. Otherwise remove the sample. Then set the basis, and only then increase `edition`.

**`TablePages`** hides where a table is: buffer pool, gate and a way to look up the current handle. `sample_table` moves behind it and takes gate and `smo_lock` for each page. It finds each page again from the root by `RowId`, as today.

**The sample** is a `SampleSummary` with five numbers for each column, and `column_stats(rows)` with today's formula. `TableSample` stays as the counter that produces it. The distinct values from indexes are read once and stored as a factor.

**The first sample:** `first_sample` is locked, and the sample looked up again before taking one. If the handle was replaced meanwhile, use the sample but do not store it.

**Where it is called**

| Place | What |
| --- | --- |
| `TxnState::write_row` | Add one to `changes`, compare with `check_at` |
| `SessionCatalog::edition(table)` | Returns the number and records the basis if there is none. For temporary tables it calls `check` if `changes` has reached `check_at` |
| `truncate_unwatched_table`, `TempTxnJournal::replace` and its undo | The new handle takes over the `Arc`. Remove the sample, and add the former rows to `changes` |
| `add_column_as` | Remove the sample |
| `vacuum` and `vacuum_step` when they are done | Set `check_at` to `changes` |

**In this step, statements check permanent tables in the same way as temporary ones.** So the commit is complete without the thread, and A3 only moves the call.

`column_stats_cache`, `table_stats_epoch` and `COLUMN_STATS_CACHE_TABLES` go away.

**Tests** in `src/db/tests/statistics.rs`, with a clock that the test sets:

| Test | What |
| --- | --- |
| `a_doubling_gives_a_new_edition_and_nothing_less_does` | Row by row to 10,000 rows |
| `a_table_that_shrinks_and_grows_gets_one_edition_in_ten_seconds` | Below its largest size |
| `an_early_change_is_not_forgotten` | All rows are updated right after an edition. The clock moves on, and the next check gives a new one |
| `a_sample_that_nobody_used_is_removed` | And is not taken again |
| `a_scaled_sample_gives_todays_numbers` | For several sizes, compared with the old formula |
| `numbers_never_go_down` | `TRUNCATE`, permanent and temporary, also rolled back |
| `two_sessions_keep_their_temporary_tables_apart` | Same number, different values |
| `a_damaged_page_leads_to_a_plan_without_a_sample` | `prepare` succeeds, and `check_at` has moved |

`long_values_count_as_distinct_in_column_statistics` changes only how it asks.

### A3. The thread

**`StatisticsThread`** in the same file, built like [`ViewTtlSweeper`](../src/db/view_ttl.rs):

```rust
struct Control {
    stop: bool,
    queue: VecDeque<TableId>,
    /// Tables whose new edition came too early, and when to check them again.
    later: BTreeMap<TableId, Instant>,
    thread: Option<JoinHandle<()>>,
}
```

- **It holds** the buffer pool, `checkpoint_gate` and the `CatalogState` to find handles, as `ViewDropper` does. It has no reference to the `Database`.
- **Loop:** take a table from the queue, or one from `later` that is due. Without either, wait: with a timeout until the earliest time in `later`, otherwise without one.
- **Between two pages** it looks at `stop`. An atomic flag is enough, so that it does not need the lock of the queue.
- **`write_row` wakes it** if `changes` has reached `check_at` and `queued` was not set. That locks the queue for a moment, while the writer holds the gate and perhaps a table's `index_maintenance_lock`. So the thread may never hold the queue while it takes another lock.
- **A table that is gone** is skipped. A panic is caught for each table, counted, and the thread goes on.
- **Start** at the end of `Database::open`, so that no code before it has to stop it. Writes before that only fill the queue.
- **Stop** in `Drop for Database`, right after `view_ttl.stop()`.

`SessionCatalog::edition` now only reads the number of permanent tables.

**For the host**

- `DatabaseStats::statistics` with `samples_by_statements`, `samples_by_thread`, `sampling_time`, `checks`, `editions`, `sampled_bytes`, `failures` and `last_error`.
- `Database::refresh_statistics(table_id)` calls `check` with `force`, which ignores the 10 seconds.
- `Database::stop_statistics_thread`, `#[doc(hidden)]`, for tests.

**Tests**

| Test | What |
| --- | --- |
| `a_growing_joined_table_is_sampled_a_few_times` | 60,000 rows, a join after every tenth. At most 12 samples, one of them by a statement |
| `the_thread_sleeps_while_nothing_is_written` | 1,000 reads do not change the number of its wakeups. After a delayed edition, it has no timer |
| `dropping_the_database_ends_the_thread` | Idle, in the middle of a sample, and with a delayed edition |
| `tables_can_go_away_while_they_are_sampled` | `DROP TABLE`, `TRUNCATE` and `VACUUM` in a loop next to it |
| `eight_threads_write_read_and_change_tables` | In [concurrency_tests.rs](../tests/concurrency_tests.rs). No deadlock |

**Measure** before and after, in turns: 100,000 inserts in one transaction and with 8 threads, `prepare` of a read by key and of a join, and the time to open and close an empty database. The specs have no number for waking the thread.

**Documentation for part A:** section 5.3 of [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md), the threads in [ARCHITECTURE.md](../docs/ARCHITECTURE.md) and [OPERATIONS.md](../docs/OPERATIONS.md), metrics and methods in [RUST_API.md](../docs/RUST_API.md), "edition" in [GLOSSARY.md](../docs/GLOSSARY.md), the lock order at the top of `btree/mod.rs`, and removed names in [docs_tests.rs](../tests/docs_tests.rs).

**Done when**

- [x] The tests above pass, and those of the spec for the service that do not need FI-52
- [x] Reads by key as SQL text never take more than 1 ms because of a sample, while the table grows to 30,000 rows
- [x] Inserts are at most 2 % slower, which is about the noise of such a measurement
- [x] `concurrency_tests` pass in release mode

## 3. Part B: Prepared statements keep up

### B1. A plan that can be replaced

```rust
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    sql: Arc<str>,
    optimize: bool,
    /// Shared by all clones.
    current: Arc<CurrentPlan>,
}

struct CurrentPlan {
    plan: RwLock<Arc<PlannedStatement>>,
    /// Held while planning again.
    planning: Mutex<()>,
}
```

- **`PlannedStatement`** is today's `PreparedStatement` under a new name, with all its stamps. `validate_prepared`, `stamps_of`, `use_views` and `start_functions` take it instead, so their code stays.
- **An execution takes the `Arc` once** and uses it to the end.
- **`PreparedStatement::plan()`** returns an `Arc<PhysicalPlan>`. About 25 places in tests read the field.
- `plan_statement` and `plan_statement_unoptimized` become private or go away.

This step changes no behaviour. A read by key costs one more lock for reading.

### B2. Follow the indexes

**`index_epoch` goes up** under the same lock as the list of indexes:

| Place | Lock |
| --- | --- |
| `drop_index_if`, both ways | `catalog.write()` |
| `IndexBuild::publish` | `catalog.write()` |
| `create_index`, `drop_index`, `replace` and `finish` of temporary tables | `TempCatalog` |

**A plan remembers** `reads: Vec<TableRead>` from `PlanAnswers`: table, `index_epoch`, edition, and the IDs of its indexes.

**Before each execution,** `current_plan(stmt)` returns the plan to use:

1. `validate_prepared` without the stamps of indexes. Its errors stay as they are.
2. Compare `index_epoch` for each table in `reads`. `validate_stamps` looks up each table already, so do both with one lookup.
3. If one differs, an index of `reads` may be missing. That decides how to go on:

| | All indexes are still there | One is missing |
| --- | --- | --- |
| Another thread is planning | Use the old plan | Wait for it |
| Planning fails | Use the old plan. Remember the new numbers, so that it is not tried each time | `StatementInvalidated`, or `Cancelled` |

4. Plan with `prepare_inner`, compare all stamps except those of indexes, and the columns of the result. If they differ, return the error of `validate_prepared`, or else `StatementInvalidated`.
5. Replace the `Arc`.

**Transactions from before a unique index.** Instead of the error today, plan with the `read_ts` of the transaction and use the result only once. In general, a plan is only stored if the transaction is not older than `Database::unique_from`.

**A drop between the comparison and the snapshot.** `begin_session_txn` compares `index_epoch` once more after it has taken the snapshot. If it differs, it sets a `Cell<bool>` next to `committing` and returns an error, and `execute_prepared_inner` starts again. Nothing has been executed by then. This works because a snapshot takes `checkpoint_gate` for reading, and a drop takes it for writing. The two streams in `execute_session_stream` do the same.

**Streams** keep their plan and check the same stamps as today before each batch.

**Tests**

| Test | What |
| --- | --- |
| `distinct_is_correct_after_its_unique_index_is_dropped` | The statement of the spec. Also dropped by another session, between comparison and snapshot (with a hook), and with a `TRUNCATE` before the drop |
| `a_statement_uses_a_new_index_and_goes_on_without_a_dropped_one` | `SELECT`, `UPDATE`, `DELETE`, a join, a temporary table |
| `on_conflict_without_its_index_still_fails` | And works again when the index is back |
| `an_old_transaction_plans_for_itself` | Correct rows, and the plan of the others stays |
| `errors_for_other_changes_stay` | New column, right, view, trigger, each together with a change of an index |
| `a_cancelled_planning_leaves_a_usable_statement` | |
| `threads_share_a_statement_while_indexes_change` | Eight threads, in `concurrency_tests.rs` |

The four tests that expect an error after `DROP INDEX` or in an old transaction [change as the spec says](../specs/frt_improvements_9.md#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change).

**If FI-52 is put off,** A1, B1 and B2 alone fix the wrong result.

### B3. Follow the data

- Compare the edition of each table in `reads` whose sizes were asked for. If it differs, go on as with a new index: one thread plans, and the others use the old plan.
- **Not for** plans with a join or a recursive query. `PlannedStatement` has `follows_data: bool`, set from the optimized graph before it is lowered.
- `DatabaseStats::statistics` also counts `plans_renewed_for_indexes` and `plans_renewed_for_data`.

**Tests:** the three statements of the spec, an `UPDATE` and a `DELETE` are prepared while the table is empty. Each time the table has four times as many rows, up to 100,000, `refresh_statistics` runs. Then plan and `rows_scanned` are those of a new statement. An `UPDATE` of all rows changes the plan too. `INSERT ... VALUES` is never planned again. While a table grows row by row, there is at most one new plan for each doubling.

**Documentation for part B:** the places listed in the spec, and the note on growing tables that FI-51 added to [SQL.md](../docs/SQL.md).

**Done when**

- [x] The tests of FI-52 pass, except those for joins and views
- [ ] A read by key is at most 0.2 µs slower, measured in turns. It was 0.07 µs in the prototype. Not shown: whole reads were 0.2 to 0.7 µs slower, but [not because of the check](statistics_results.md)
- [x] `state = $1 AND list = $2`, prepared while empty, takes less than 1 ms at 100,000 rows instead of 144

## 4. Part C: Better estimates, and joins

### C1. Try filters on sampled rows

**The rows.** While sampling, choose up to 512 rows by reservoir sampling, with a random number that depends only on the table and its edition. So tests get the same plans each time. `rows_to_record_batch` turns them into a `RecordBatch`.

- **A column with a value that was left out** (more than 64 bytes, or on overflow pages) is marked, and no condition on it is tried. `sample_value` returns a page number for such a value, which must not get into the batch.
- **At most 256 KB** for a table and 16 MB for all. A sample subtracts its size when it is dropped.

**The provider** gets `filter_share(table_id, filters, columns) -> Option<f64>`. The evaluation itself is in a new file `opt/sample.rs` in `fdb-query`:

1. Turn each filter without parameters that passes `is_infallible_pred`, has no native function and does not use `_row_id` into a `VecExpr`, and evaluate them together on the batch.
2. Then the other rules of [ST-12](../specs/statistics.md#32-what-the-planner-does-with-it) in their order. An index is asked with `index_matches`.
3. `PlanAnswers` remembers the result by table and filters.

`estimate_filter_selectivity` stays for circuits, for filters above a scan and for conditions that cannot be tried.

**Tests:** the share of `<>`, `LIKE`, ranges, `IS NULL`, lists and two conditions that belong together, on data with known shares. A rare value with an index, and one without. A division by zero in a filter fails at execution as before, and a native function is not called while planning. Circuits are the same as before.

### C2. Joins follow the data too

- `follows_data` is now also set for joins, but still not for recursive queries.
- **Views have no edition.** `TableRead` gets a variant with the name and the rows of a view, from `view_rows` of [ST-10](../specs/statistics.md#32-what-the-planner-does-with-it). Twice as many rows lead to a new plan at once, half as many at most every 10 seconds. `PlannedStatement` remembers when it was made.

**Tests:** the five joins of the spec, as in B3, and a join with a view that grows.

### C3. Plans for frequent and rare values

- **While planning,** `PlanAnswers` collects a `Probe` for each key of an index with a parameter, unless it is unique and complete: index, types, bounds and the matches that were assumed. `PlannedStatement` keeps them if its plan has a join.
- **Before an execution,** work out the matches of the real values with `index_key_bounds` and `estimate_index_range`. If all are within a factor of 8, use the usual plan.
- **Otherwise** look in `variants: RwLock<Vec<(Vec<u8>, Arc<PlannedStatement>)>>` of the `PlannedStatement`, or make a plan and add it, up to 4. They disappear together with the plan that they belong to.
- **To plan for values,** `PlanAnswers` gets them, and only `index_matches` and `filter_share` read them. The plan itself keeps its parameters. A test runs each variant with the values of the others.
- **`execute_params`** gives its values to the first planning and has no probes.

**Tests:** those of the spec for ST-13, and that a new edition removes the variants.

**Done when**

- [x] `plan-bench` with 100,000 orders: at most 1.5 times the best plan after C1, and no query more than twice as slow as before, unless it takes less than 1 ms
- [x] After C3, the items of a customer with 1,250 orders take at most 6 ms instead of 21.7, and those of one with 5 orders as long as before
- [x] Preparing a join takes at most 0.3 ms longer than before C1
- [x] The joins of FRT are measured before it removes [its workaround](../specs/frt_improvements_9.md#4-impact-on-frt)

## 5. Checks after each step

Set `TMPDIR` to a local disk. Build `fdb-udf-worker` first.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked -- -D warnings
cargo build --locked --bin fdb-udf-worker
cargo test --locked --all-targets
```

After A2, A3, B2 and C2 also `cargo test --locked --release --test concurrency_tests`, and after A3 `recovery_tests`.

## 6. Risks

| Risk | What to do |
| --- | --- |
| The thread and a writer wait for each other | The thread holds at most the gate and `smo_lock` of one page, in the known order, and never the queue at the same time. `basis` and `first_sample` come before both. The test with eight threads runs in release mode |
| Tests become unstable because an edition comes earlier or later | Tests that look at plans call `refresh_statistics` or stop the thread. Existing tests are run three times after A3 |
| Many tests open a database, and each now starts a thread | Measured in A3. If opening gets slower by more than 0.2 ms, start the thread with the first table that is queued |
| A new plan is worse than the old one | Joins wait for C2, recursive queries stay out. `plan-bench` and the tests of B3 compare with a new statement |
| B2 misses a place where indexes change | The epoch is only changed in one helper for each catalog, which also changes the list. Then no place can do one without the other |
| A wrong estimate from a sample with old values | Possible until as many rows have changed as there were. Results stay correct |

## 7. Not part of this plan

- The method of a join, rows of views and joins over keys: [planner plan](planner_plan.md)
- Everything in [section 5 of the spec](../specs/statistics.md#5-not-part-of-this), such as keeping the plans of SQL text
- New plans for recursive queries because of growth
- Circuits of views. They never ask the service

**Nothing in this plan has been tried as described here.** The prototypes had no thread, kept their numbers in the `TableHandle`, and ignored temporary tables, streams and older transactions. The numbers in the specs come from them.
