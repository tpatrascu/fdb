# Plan: Five Estimates of the Planner That Are Still Wrong

Implements steps 6 to 10 of [statistics.md](../specs/statistics.md#6-implementation-and-tests): ST-15 to ST-19 of [section 3.4](../specs/statistics.md#34-estimates-that-are-still-wrong), and queries in `plan-bench` that show them. Results are in [statistics_estimates_results.md](statistics_estimates_results.md). All phases are done. One goal of ST-19 is [not met for every table](statistics_estimates_results.md#the-size-of-a-large-table-can-still-be-wrong-by-a-third).

- **Starting point:** fdb `e230ba5`
- **Policy:** V1 as in [AGENTS.md](../AGENTS.md). Nothing that is stored changes
- **No prototype exists.** The formulas come from simulations outside of fdb, and everything about the code from reading it

## Phases

One commit each, with its tests and documentation. A phase is done when its own tests and [all checks](#checks) pass.

| Phase | Content | Done when |
| --- | --- | --- |
| [**1**](#phase-1-plan-bench) | `plan-bench` shows the five errors | The table has today's times after opening the database again |
| [**2**](#phase-2-st-19-the-size-after-opening) | ST-19: the size of a table after opening | 1,000,000 rows are estimated within a factor of 1.25 by the first join, without a new edition |
| [**3**](#phase-3-st-16-generate_series-and-unnest) | ST-16: the rows of `generate_series` and `unnest` | 40,000 numbers joined over a key take at most twice the time of the hash join |
| [**4**](#phase-4-st-15-the-newest-rows) | ST-15: the newest rows | The newest 0.3, 3 and 12 % are estimated within a factor of 2, as a literal and as a parameter |
| [**5**](#phase-5-st-17-values-that-lie-together) | ST-17: values that lie together | The columns of the simulation get its numbers within a tenth |
| [**6**](#phase-6-st-18-the-keys-of-views) | ST-18: the keys of views | An unused `LEFT JOIN` to a view with `GROUP BY` goes away, and the random queries find no wrong row |
| [**7**](#phase-7-results) | Measure again, documentation, status of the spec | |

**Why this order:**

- **The benchmark comes first,** so that each later phase has a number from before it.
- **ST-19 comes second,** unlike in the spec. From phase 1 on, the benchmark opens the database again, and all later estimates would be measured with a wrong size.
- **ST-17 needs ST-15,** which finds out whether a column follows the order of the rows.
- **ST-18 depends on nothing.** It is the only phase that can make a result wrong, so it is alone in its commit and can wait.

## Decisions

| | Question | Decision |
| --- | --- | --- |
| E1 | Does the last leaf belong to the sample? | **No, this corrects the spec.** It is read as a ninth leaf, and only for the order of the columns. As one of 8, it would make a status that only the newest rows have look like an eighth of the table. The 8 leaves and the sampled rows stay as they are today |
| E2 | What is kept for a column that follows the order? | 16 values of each leaf at equal distances, with the smallest and the largest. With only these two, 4,513 tasks were expected instead of 3,370 in the simulation, and with 16 values 3,481 |
| E3 | What is the position of a row? | Its `RowId`, and for each leaf its rows per `RowId`. An update keeps the `RowId`, and `next_row_id` says without reading a page how much came after the sample. If 9 of 10 old rows were deleted, `RowId`s alone gave half of the newest rows, and with the density it was right |
| E4 | When does a column follow the order? | If none of its 16 values falls from one leaf to the next, and the largest of the first leaf is below the smallest of the last one. So a column like `updated_at` does not count once 1 in 1,000 old rows was updated, and is estimated as today |
| E5 | Which columns? | Numbers and timestamps, as `f64`. Precision does not matter for an estimate |
| E6 | What if values fill several leaves? | **This corrects the spec too.** With fewer changes between neighbours than sampled leaves, today's formula stays. A single change would count as about 390 values, so 20 months became 1,176. If the column has integers in the order of the rows, the new formula stays, limited by `largest - smallest + 1` |
| E7 | And with a single sampled leaf? | Today's formula. One leaf cannot tell whether a value comes back. So the existing unit tests keep their numbers |
| E8 | Who calculates the rows of a series? | The session, through a new question of `TableStatsProvider`. By default it has no answer, so the circuits of views keep 100 and 4 |
| E9 | How does a prepared `generate_series($1, $2)` get the right plan? | Like a filter: as a `Probe` with its own variants. Otherwise a statement as text would be planned again for each new value |
| E10 | Where do the keys of a view come from? | From its `optimized_graph`, without any index, when `MaterializedView` is created. That also covers opening the database. Nothing is stored |
| E11 | Can ST-18 be switched off? | Yes, `PlanRule::ViewKeys`. The random queries compare each result with and without it. The others only change estimates, and need no switch |

## Phase 1: `plan-bench`

**Data** in [plan-bench.rs](../src/bin/plan-bench.rs), for 100,000 orders:

- `events`: 300,000 rows with a key, `at` rising and up to 2,000 rows out of order, a user, and a session for every 4 rows. No index except the key.
- `sessions`: one row for each, with a key.
- The view `spent` exists already, and has one row for each customer.
- Measure the disk and memory for each order again, for `DISK_PER_ORDER` and `RAM_PER_ORDER`.

**Open the database again** between loading and measuring, and print the estimated and the real rows of each table.

**Queries.** The first table forces each method, so its hash join does not depend on an estimate. New there: the newest 0.3, 3 and 12 % of the events with their users, 40,000 numbers with their events, and the events grouped by session with the sessions. "3,000 tasks from `$1` on" moves there, because its version by hand has the same wrong estimate. The second table gets the newest 3 % with a parameter, an unused `LEFT JOIN` to `spent`, `DISTINCT` over its key, and customers of a rare country with `spent` and their orders. By hand, the customers of the last one are computed first, with `MATERIALIZED`.

**Check first whether the forced columns stay forced.** From reading the code, they do not for some queries with parameters: `measure` runs after the method is set back, and an execution with unusual values [plans again](../src/sql/prepared.rs) with the method of that moment. Then all four columns show the same plan. `prepare_for_values` makes a plan without such variants.

## Phase 2: ST-19, the size after opening

- **[btree/mod.rs](../src/btree/mod.rs):** `learn_leaf_occupancy(rows, leaves)` sets `est_rows_per_leaf` only if it is 0. So it never replaces what a split, `VACUUM` or a cursor has measured.
- **[statistics.rs](../src/db/statistics.rs), `take_sample`:** calls it with the rows and the number of the 8 leaves, if the table has more than one leaf and the sample has rows. It then reads the size again before `use_index`, which needs the right one.
- **The last edition:** `Basis::rows` and `check_at` are set again from the new size, under the lock of `basis`. A statement holds `first_sample` at that time and the check never takes that, so the order of the locks is always `first_sample`, then `basis`. In `check` itself, the rows are read again after sampling.
- **The statement with the first sample:** `compute_meta` asks for the size before the sample. A new method of `TableStatsProvider`, `before_size`, is called first if the plan needs columns. The session takes the sample there if the rows per leaf are not known, and then forgets a size that it remembered in `PlanAnswers`. Such a plan takes the sample anyway, so there is no additional one.

**Tests** in [src/db/tests/statistics.rs](../src/db/tests/statistics.rs):

| Test | What |
| --- | --- |
| `a_table_has_its_size_after_opening` | Narrow and wide rows, by the first join. The edition stays the same, also after a check |
| `a_known_occupancy_is_not_replaced_by_a_sample` | After a split and after `VACUUM` |
| `a_sample_of_deleted_rows_does_not_make_a_table_empty` | All rows of the 8 leaves are deleted |
| `each_question_is_answered_once_and_only_plans_that_need_samples_take_them` in [sql/stats.rs](../src/sql/stats.rs) | Exists, and has to pass unchanged: after opening, reads by key, an `UPDATE`, a `DELETE` and a prepared range take no sample |

## Phase 3: ST-16, `generate_series` and `unnest`

- **[table_func.rs](../crates/fdb-query/src/exec/pipeline/table_func.rs):** `known_rows(kind, args, params) -> Option<f64>`. It uses `value_to_series_i128` as the execution does, and counts in `i128`. `None` for a step of 0, for a wrong type and for any other error, so the statement fails when it runs and as it does today.
- **`TableStatsProvider::table_func_rows(kind, args) -> Option<f64>`,** `None` by default. The session answers if the arguments have no column, no native function and nothing random. `Database` and `OwnedTransaction` pass it on, `CatalogStats` does not.
- **[opt/stats.rs](../crates/fdb-query/src/sql/opt/stats.rs):** the `TableFunc` arm uses the answer instead of 100 or 4. The first column of a series gets as many distinct values as rows. It does not become a unique key, because that would also change rewrites.
- **Parameters:** `ProbeOf::Series` in [prepared.rs](../src/sql/prepared.rs) with the kind and the arguments. Without values, it expects the fixed number. One question per plan, remembered in `PlanAnswers` like the matches of an index.

**Tests:** unit tests of `known_rows` for an empty range, a negative step, a step that does not divide the range, `NULL`, both ends of `BIGINT` and `UBIGINT`, timestamps with an interval, and arrays of different lengths. In [prepared_statement_tests.rs](../tests/prepared_statement_tests.rs): `generate_series(1, $1)` gets one plan for 10 and another for 40,000, and both return the right rows. `EXPLAIN DBSP` with a series stays the same.

## Phase 4: ST-15, the newest rows

**New file `crates/fdb-query/src/sql/opt/row_order.rs`,** with an entry in [layer_tests.rs](../tests/layer_tests.rs):

```rust
/// Where the values of those columns are that rise with the rows of a table (ST-15).
pub struct RowOrder {
    leaves: Vec<LeafRows>,
    /// By column: for each leaf, values at equal distances, the smallest first.
    columns: BTreeMap<usize, Vec<[f64; POINTS]>>,
}

struct LeafRows {
    /// The `RowId`s at the same distances.
    rows: [u64; POINTS],
    /// Live rows for each `RowId` between the first and the last one.
    density: f64,
}

impl RowOrder {
    /// The share of the rows below `value`, if the next row gets the number `end`.
    fn share_below(&self, column: usize, value: f64, end: u64) -> Option<f64>;
}
```

- **Between two leaves,** each of the 16 values goes up in proportion to the `RowId`. Each says where it passes `value`, and the share is the average of the 16. **Behind the last leaf,** it goes on at the pace between the last two. Both are weighted with the density.
- **`TableSample`** gets `begin_leaf` and `add_row_at(row_id)`. Without them, as in today's unit tests, there is one leaf and no order. A column with `NULL` on a whole leaf has no order.
- **`take_sample`** reads the leaf of `RowId(u64::MAX)` after the 8 others, unless it is one of them. Without a live row on it, there is no order.
- **Memory:** about 1.2 KB for each column with an order. It counts in the 16 MB of all samples, and goes away together with the rows.
- **`filter_share`** in [sample.rs](../crates/fdb-query/src/sql/opt/sample.rs) takes out the comparisons (`<`, `<=`, `>`, `>=`, `BETWEEN`) of an ordered column with a constant. All of one column together give one range. The other filters are tried as before, and the shares are multiplied. An index that knows fewer matches still wins.
- **Before each execution:** `SampledFilters` has the same comparisons with their parameters. `Probe::steps` passes `next_row_id`, which needs the handle of the table but no page. So "the last hour" has rows before the next edition comes.

**Tests:**

| Test | What |
| --- | --- |
| Unit tests of `RowOrder` | The cases of the simulation: regular, out of order, 9 of 10 old rows deleted, every second deleted, a tenth and a third after the sample, 3 rows on the last leaf |
| `columns_without_an_order_are_estimated_as_before` | Random, one value, only `NULL`, falling, 1 % of the rows updated |
| `the_newest_rows_are_estimated` in [sql_optimizer_tests.rs](../tests/sql_optimizer_tests.rs) | 0.3, 3 and 12 %, as a literal and as a parameter. The newest 20 rows are still looked up. A rare status of the newest rows is estimated as before |
| `rows_after_the_sample_count` in [prepared_statement_tests.rs](../tests/prepared_statement_tests.rs) | A tenth more rows, no new edition, and the filter only matches these |

## Phase 5: ST-17, values that lie together

- **`ColumnSample`** remembers for each value the leaf where it was first seen, and whether it was on another one. Also the changes and pairs of neighbours on a leaf, without `NULL`.
- **`ColumnSummary`** gets `together`, `changes`, `pairs`, and for an ordered integer column the number of values that its range allows. That one is worked out from the sample, and grows with the table.
- **`ColumnSummary::stats`** uses `min(√(N/n) · once + N/n · together + others, N · changes / pairs)`, with `N/n` for `once` if the column has an order, and with E6 and E7.
- **An index still replaces it.** `use_index` keeps the estimate of the sample to follow its growth, so that estimate changes too. The test `distinct_values_of_an_index_grow_like_those_of_the_sample` has to pass unchanged.

**Tests:** the 12 columns of the simulation within a tenth of its numbers, and both text columns in long runs as today. `a_scaled_sample_gives_the_numbers_of_the_estimator`, `column_stats_sample_is_exact_when_it_covers_the_table_and_scales_otherwise` and `long_values_count_as_distinct_in_column_statistics` pass unchanged.

**Watch the other queries of `plan-bench`.** More distinct values make joins and groups smaller or larger in the estimates, and this is the phase that changes the most plans.

## Phase 6: ST-18, the keys of views

- **[view.rs](../src/dbsp/view.rs):** `MaterializedView::new` runs `compute_meta` on its `optimized_graph` with a provider without indexes, and keeps the unique keys of the root as positions of output columns. It also keeps which output column comes unchanged from which column of a table.
- **`TableStatsProvider::view_keys(name, registration_id)`,** `None` by default and for `CatalogStats`. Like `view_rows`, it only answers for the same registration.
- **The `ViewScan` arm of `compute_meta`** translates the positions, and leaves out a key if the scan lacks one of its columns. A key of one column gets as many distinct values as the view has rows. A column from a table gets at most those of the table, if its sample is already there.
- **The rewrites need no change.** [unused_joins.rs](../crates/fdb-query/src/sql/opt/unused_joins.rs), `DISTINCT`, the order of joins and [inside_out.rs](../crates/fdb-query/src/sql/opt/physical/inside_out.rs) all read `unique_keys`.

**A wrong key gives wrong rows,** so these come before the rewrites are allowed to see it:

| Question | How it is answered |
| --- | --- |
| Does the circuit group like a query? | A view grouped by a `DOUBLE` with `0.0`, `-0.0` and `NaN`, and by a column with `NULL`. If it has more rows than the query, such types give no key |
| Does each state have the key? | Asynchronous views after each step, in-memory views, views after a checkpoint and after opening, and while a transaction reads a table as it was before |
| Does a prepared statement notice another view? | Drop the view and create it with another key. The statement returns the right rows, or the same error as today |
| Which definitions have a key? | `GROUP BY` and `DISTINCT` have one. `UNION ALL`, a join that repeats rows, and a projection without the key have none |

**Random queries:** [random_sql_tests.rs](../tests/random_sql_tests.rs) creates views only to compare them with their query. Now two views that stay, one with and one without a key, also belong to the tables that queries read. `PlanRule::ViewKeys` joins `PlanRule::ALL`, and has to be used more than 20 times like the others.

## Phase 7: Results

- **`plan-bench` with 100,000 orders,** before phase 2 and after phase 6, three turns each: the goals in the [spec](../specs/statistics.md#6-implementation-and-tests), and an explanation for each query that got slower.
- **The time to prepare,** with and without a sample in memory, and the time to take a sample with the ninth leaf.
- **The data of the review** with 1,000,000 events, to compare with [its numbers](../specs/statistics.md#34-estimates-that-are-still-wrong).
- **Documentation:** the sections on statistics, sampled rows, cardinality and unique keys in [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md), the status in the spec, the note at PL-8 in [planner.md](../specs/planner.md), and the open point in [planner_rare_results.md](planner_rare_results.md#phase-9-filters-that-no-index-knows).

## What must not change

- The circuits of views, and `EXPLAIN DBSP`. They have no samples, and `CatalogStats` answers none of the new questions.
- `prepare_unoptimized` returns the same rows as every plan.
- The 8 sampled leaves and the rows that are kept from them.
- No page is read before an execution that was not read before. Planning a statement on one table still takes no sample.
- A statement that fails still fails with the same error, and while it runs.

## Risks

| Risk | What the plan does |
| --- | --- |
| A wrong key of a view removes a join that was needed | Phase 6 answers its four questions first, and is a commit of its own that can be reverted alone |
| A column follows the order on the 9 leaves, but not between them | Only the estimate is wrong, and the row counts as before if an index knows better. The old estimate was always wrong for the newest rows |
| Better estimates show another error in the costs, so a query gets slower | `plan-bench` after each of the phases 2 to 6, not only at the end |
| Expected plans in tests change | Look at each one. The sampled rows stay the same, so only estimates of ST-15 to ST-19 may differ |

## Not included

- **Values that come back elsewhere:** random values with more distinct ones than sampled rows stay wrong by 6 to 13 times. That needs more leaves or another kind of sample.
- **Long runs of texts,** such as months as `2027-01`, and **falling columns** are estimated as today.
- **Filters on views** keep their fixed shares, and **a view on a view** knows no keys of the lower one.
- **Parallel scans** still do not correct the size of a table. After phase 2, a statement that only counts rows needs no better one.

## Checks

- `cargo fmt --all -- --check`
- `cargo clippy --locked --all-targets -- -D warnings`, and once without `--all-targets`
- `cargo test --locked --all-targets`
- After phases 2, 4 and 6 also `cargo test --locked --release --test concurrency_tests`
- `plan-bench` with `TMPDIR` on a local disk, alone on the machine. The checkout is on NFS, and the benchmark refuses to start there
