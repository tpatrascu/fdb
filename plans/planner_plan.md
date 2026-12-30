# Implementation plan for the planner, first part

- **Specifications:** [Planner](../specs/planner.md), PL-18, PL-1 and PL-19, and [statistics](../specs/statistics.md), ST-9 to ST-11
- **Starting point:** fdb `ae556d2` with [FI-51](frt_improvements_9_plan.md), which changes `pick_index` and should be merged first. See the [order of all plans](implementation_order.md)
- **Policy:** V1 as in [AGENTS.md](../AGENTS.md). Nothing that is stored changes. The Rust API changes only by the new types in the plan
- **Results** go to `plans/planner_results.md`: commits, checks, measurements and deviations

## 1. Overview

| Step | Main change | Files |
| --- | --- | --- |
| **Part A** | **`UNION` recognises known rows faster (PL-18)** | |
| [A1](#a1-the-set) | A set of numbers in 32 parts | New: `seen.rs` in [pipeline](../crates/fdb-query/src/exec/pipeline/) |
| [A2](#a2-the-recursion-uses-it) | The recursion uses it, and changes to today's store if memory gets short | [recursive.rs](../crates/fdb-query/src/exec/pipeline/recursive.rs) |
| [A3](#a3-the-threshold-tests-and-documentation) | Threshold, tests, documentation | [graph_sql_tests.rs](../tests/graph_sql_tests.rs), [EXECUTION.md](../docs/EXECUTION.md) |
| **Part B** | **One stage chooses how to read and join (PL-1, PL-19, ST-9 to ST-11)** | |
| [B1](#b1-measure-first) | `plan-bench`, and tests that force each method | New: `src/bin/plan-bench.rs` |
| [B2](#b2-decisions-in-the-plan) | A join says in the plan how it is executed | [ir/mod.rs](../crates/fdb-query/src/sql/ir/mod.rs), [validate.rs](../crates/fdb-query/src/sql/ir/validate.rs), [planner.rs](../crates/fdb-query/src/sql/planner.rs) |
| [B3](#b3-better-estimates) | Rows of views, and of joins over keys | [opt/stats.rs](../crates/fdb-query/src/sql/opt/stats.rs), [src/sql/stats.rs](../src/sql/stats.rs) |
| [B4](#b4-choose-by-cost) | The stage chooses the method by its cost | New: `opt/physical/` |
| [B5](#b5-update-and-delete) | `UPDATE` and `DELETE` use the same code | [statement_plan.rs](../src/sql/statement_plan.rs) |
| [B6](#b6-documentation-and-measurements) | Documentation and measurements | [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md) |

Each step is one commit, and all tests pass after each. A and B are independent. **B3 and B4 have to be released together,** because better estimates alone made queries slower in the trial, and costs without the rows of views made joins with views 9 times slower.

### What reading the code showed

| Question | Answer |
| --- | --- |
| Was the trial of PL-18 correct for `NULL`? | Not for all input. A batch with a `NULL` went to the old store as a whole. A row of it that the set already knew was then accepted a second time. A1 therefore separates **rows** and not batches |
| Does the result need the accepted batches? | No. The trial kept them all. The set contains the values, so the result can be made from it. This saves the memory, but has not been measured |
| Does the order of the rows change? | It was never fixed. Today it comes from a `HashMap` with a random seed |
| Can `join_order.rs` move into the new stage as a whole? | No. Circuits of views need the order of the joins, but not the new stage (D7). It stays where it is, and the stage follows it. [Step 1 of the spec](../specs/planner.md#5-implementation-and-tests) keeps the order of the joins as it is anyway |
| Why does `lower_join` hold back "stamps" of indexes? | Because it lowers a side as a trial and may discard it. With a decision made before, nothing is discarded and this code goes away |

## 2. Part A: `UNION` in recursive queries

### A1. The set

New file `seen.rs`, with an entry in [layer_tests.rs](../tests/layer_tests.rs):

```rust
/// Rows of one or two integer columns that a recursion has seen.
pub(super) struct NumberSet {
    parts: [Mutex<Part>; 32],
    kinds: [NumberKind; 2],
    columns: usize,
}

struct Part {
    rows: hashbrown::HashSet<[u64; 2], Mix>,
    /// Grows before the table does.
    charge: MemoryReservation,
}

pub(super) enum Admitted {
    /// `true` for each row that is new.
    Rows(BooleanArray),
    /// A part could not grow. Nothing of the rest of this batch has been added.
    Full { added: BooleanArray },
}
```

- **Which columns:** one or two of `Int32`, `Int64`, `UInt64` and `Timestamp`. Each is widened to 64 bits, which keeps different values different. All other schemas use today's store from the start.
- **Rows with `NULL`** do not enter the set. A2 sends them to the old store. A row has a `NULL` or not, so no row can be in both.
- **`admit(batch)`** works out part and hash of each row, sorts the rows by part with a counting sort, and then locks one part after the other. For fewer than 64 rows, it locks for each row instead.
- **The hash** is that of the trial (`mix`). The part comes from other bits than the place in the table, otherwise the tables fill unevenly.
- **Memory:** before a part would grow, it reserves the size of the new table, because old and new exist at the same time. After growing, it releases the old size. Use `try_grow_optional`. The limit for all parts together is a quarter of `spill_trigger_bytes`, as in `KeyedStateStore`.
- **Dependency:** the standard `HashSet` does not tell its size in bytes. Use `hashbrown` if `Cargo.lock` already has it, otherwise work with `capacity()` and count 17 bytes and one eighth spare room for each entry.
- **Cancelling** is checked before each part.

**Unit tests:** equal rows in one batch, in two batches and from 8 threads are accepted once. The smallest and largest values of each type. A part that may not grow returns `Full`, and exactly the rows in `added` are in the set. The reservation is 0 after dropping.

### A2. The recursion uses it

In `RoundOutput`, `seen: Option<KeyedStateStore>` becomes `Option<Seen>`, outside the lock of the output:

```rust
struct Seen {
    /// Read by every worker while it adds rows. Written once, to give up the set.
    numbers: RwLock<Option<NumberSet>>,
    /// Rows with NULL, all other schemas, and everything after the set was given up.
    rows: Mutex<KeyedStateStore>,
}
```

1. **`push`** checks `max_recursion_rows` first, as today. `step_rows` becomes an atomic number.
2. **With a set:** hold `numbers` for reading, add the rows without `NULL`, and send the others to `rows`.
3. **If the set is full:** release the lock and take it for writing. If another worker was faster, go on. Otherwise move all rows of the set to `rows` in batches of `target_batch_size` and drop the set. `KeyedStateStore` spills by itself. Then add the rest of the batch there.
4. **Without a set:** as today.
5. **Only then** lock the output to push the new rows to the frontier. A batch without new rows does not take that lock.
6. **At the end** `scan_all` returns the rows of the set, part by part, and then those of the store.

Only `UNION` uses `Seen`. `USING KEY`, and `round_keys` in `upsert_round_with_diff`, keep `KeyedStateStore`. The spec wants the parts for `USING KEY` as well, but that was not tried and stays for later.

The counters `recursive_anti_rows` and `recursive_frontier_rows` keep their meaning, and [profile.rs](../src/exec/database_tests/profile.rs) checks them.

### A3. The threshold, tests and documentation

**Threshold.** Run the queries of `graph-bench` with one and with 64 starting nodes with `recursive_lazy_build_threshold` at 0, 0.01, 0.02 and 0.05. Change the default only if no query gets more than 1.2 times slower. The likely loser is a recursion that visits a few rows of a large table.

**Tests** in `graph_sql_tests.rs`, each with 1 and 7 workers, compared as sorted rows with a result worked out in Rust:

| Test | What |
| --- | --- |
| `a_union_of_numbers_returns_each_row_once` | One and two columns, each type, a graph with many paths to the same node |
| `a_union_keeps_rows_with_null_apart` | `(1, NULL)`, `(NULL, 1)`, `(NULL, NULL)` and `(1, 1)`, in the same batch and in different rounds |
| `a_union_changes_to_the_spilling_store_with_little_memory` | A `statement_memory_limit_bytes` that the set exceeds in a later round. A counter for tests shows that it changed once |
| `the_row_limit_counts_rows_of_all_workers` | `max_recursion_rows` fails with the same error |

The memory reservation is 0 after each, also after cancelling. The existing tests for recursion pass unchanged.

**Documentation:** the paragraph on the `UNION` sink in [EXECUTION.md](../docs/EXECUTION.md), and the default in `CONFIGURATION.md` if it changes.

**Done when**

- [x] `graph-bench` (scale 13, 16 edges per node): 64 starting nodes take at most 0.4 s instead of 14.6, and no query is more than 1.2 times slower
- [x] Everything reachable from 16 nodes takes at most a third of the time with 7 threads compared with 1 thread before the change, and is not slower with 1 thread
- [x] The peak memory of these queries, from `ExecutionStats`, is not higher than before

## 3. Part B: One stage for reading and joining

### B1. Measure first

**`plan-bench`** in `src/bin/`, with the data and the 38 queries of the [trial](../specs/statistics.md#appendix-a-trials). It runs each query with the plan that was chosen and with each method forced, and prints the ratio to the best one. It gets its directory from `bench_tmp::local_tmp` and is listed in [bench_tmp_tests.rs](../tests/bench_tmp_tests.rs) and `AGENTS.md`. Loading and all queries should take about a minute.

**A hidden setting** forces the method: `Database::set_join_method_for_tests`, `#[doc(hidden)]` and only with `test-hooks`, or for `plan-bench`. It is not an SQL setting (D8). Values: by cost, hash join, look up the left side, look up the right side. If a method is not possible for a join, the choice falls back to the hash join.

**The random queries** in [random_sql_tests.rs](../tests/random_sql_tests.rs) run once with each value and are compared with `prepare_unoptimized`.

In this step, the setting steers today's `lower_join`. So the benchmark also shows the state before.

### B2. Decisions in the plan

`RelNode::Join` gets a field, as `Scan` has `index_hint`:

```rust
/// How a join is executed. `None` until the physical stage has decided, and in circuits.
method: Option<Box<JoinMethod>>,

pub enum JoinMethod {
    /// Build a hash table of the right side.
    Hash,
    /// For each row of the outer side, look up `index` of the scan on the other side.
    IndexLookup { outer: Side, index: IndexId, key_columns: Vec<usize>, cost: JoinCost },
    NestedLoop,
}
```

- **A new pass writes it** after `extract_access_paths`, at first with today's rule, moved from `lower_join`. `node_is_filtered_or_selective` moves too. So this step changes no plan.
- **`lower_join` only follows.** The speculative lowering, `pending_right_stamps` and the choice of the index in `try_build_inlj` go away. What remains builds the operator for the given index.
- **`validate` checks** that the inner side is a scan with only this consumer, that its table has the index, that at least one key column comes from the join, and that the kind of join allows it.
- **Recursive steps** keep deciding in each round (`adaptive_scans`). Their joins get no `method`, except where both sides are fixed tables.
- **`EXPLAIN LOGICAL`** shows the method. About 140 places name `RelNode::Join`. Most use `..`, and the rest have to pass the field on or set `None`.

**Check:** the plans of all tests with `EXPLAIN` are the same as before.

### B3. Better estimates

- **ST-10:** `TableStatsProvider::view_rows(name, registration_id) -> Option<f64>`. `SessionCatalog` adds up the rows of the runs of the view. `CatalogStats` and `fdb-query` return `None`, which means 100 as today.
- **ST-11:** the new formula in `estimate_join_rows`. It needs the rows of the table **without** filters and the distinct values for all key columns, so `ColumnEstimate` gets `table_rows`.
- **Circuits must not change.** Without distinct values, which circuits never have, the branch with `n^0.75` stays. The branches for unique keys get the new formula only if `table_rows` is known, and `view_table_stats` leaves it empty. A test saves the output of `EXPLAIN DBSP` for all views of `dbsp_circuit_tests` before this step and compares it afterwards.

### B4. Choose by cost

New directory `opt/physical/`, with `mod.rs` (the stage), `join.rs` (options and choice) and `cost.rs` (constants, and `AccessCost` from `access_path.rs`). It is called after phase 3d and replaces the pass of B2 and phase 4a. Circuits do not call it.

1. **From the tables upwards,** work out for each node the rows and the cost of reading it. For a scan, that is `pick_index` as today.
2. **For each join, compare up to three options** with the formulas of [ST-9](../specs/statistics.md#32-what-the-planner-does-with-it). The matches for a lookup come from `index_matches` with an unknown key.
3. **`LIMIT` without `ORDER BY`** passes the needed share down, at least two batches.
4. **PL-19:** in a recursive step, two fixed tables are only joined before the recursion if that costs less than looking up the rows of the first round. This decision is in `join_order.rs` (`rounds = 16`), so its cost gets the rows of the first round.
5. **Without statistics** for a table, the rule of B2 applies.
6. **`EXPLAIN`** prints rows and cost of each option at the join.

Measure the constants with `plan-bench` before fixing them. Three tests get another expectation, [listed in the spec](../specs/statistics.md#6-implementation-and-tests).

### B5. `UPDATE` and `DELETE`

`dml_index_candidates` finds the same candidates as `extract_access_paths`, but from `BoundExpr` instead of `MirExpr`. Turn the filters of the statement into a plan with one `Scan`, let `physical/` choose, and take its `index_hint`. The rest of `statement_plan.rs` stays, also the fixed order of the rows.

**If the conversion turns out to be larger than what it saves,** share only the search for candidates over a small trait for both kinds of expressions, and write that into the results.

### B6. Documentation and measurements

[SQL_INTERNALS.md](../docs/SQL_INTERNALS.md) (phases, statistics, method of a join), [INDEXES.md](../docs/INDEXES.md), `AGENTS.md` for `plan-bench`, and `layer_tests.rs` for new files. Names that no longer exist go to `FORBIDDEN_IDENTIFIERS` in [docs_tests.rs](../tests/docs_tests.rs).

**Done when**

- [x] In `plan-bench` with 100,000 orders, the average is at most 1.9 times the best plan. It was 6.2 before and about 1.7 in the trial. The rest needs the samples of ST-12
- [ ] No query takes more than twice as long as before, unless it is less than 1 ms. Two still do, and wait for ST-12
- [ ] No query of `graph-bench` is more than 1.2 times slower, and 3 steps over nodes of some kinds take at most 2.5 ms. One query takes 2.3 instead of 1.8 ms, because planning takes longer
- [x] The tests with `EXPLAIN` that the [spec](../specs/statistics.md#6-implementation-and-tests) lists for the planner exist, except those that need ST-12 or ST-13
- [x] The circuits of all views are the same as before
- [ ] Preparing a read by key takes no longer than before, and a join at most 0.3 ms longer. This is so for the median query, but a join of 4 tables takes up to 0.9 ms longer

## 4. Checks after each step

Set `TMPDIR` to a local disk. Build `fdb-udf-worker` first.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked -- -D warnings
cargo build --locked --bin fdb-udf-worker
cargo test --locked --all-targets
```

After A2 and B4 also `cargo test --locked --release --test concurrency_tests`.

## 5. Risks

| Risk | What to do |
| --- | --- |
| Two workers give up the set at the same time, and a row gets lost or comes twice | Only one can hold the lock for writing, and it checks again. The test with little memory runs with 7 workers |
| The set needs more memory than today's store for a few rows, because of its 32 parts | An empty part allocates nothing. Queries with many small recursions, such as `x8_per_source_bfs_through_a_lateral_recursive_cte`, are measured before and after |
| A prepared join gets worse when it is planned again with today's estimates | It is not planned again because of growth before [C2 of the statistics plan](statistics_plan.md#c2-joins-follow-the-data-too), which waits for ST-12. After a change of an index it is, from B2 there on |
| A wrong estimate now chooses a hash join where a lookup was safe | Possible for few rows of a large table. The hash join then costs one scan. `plan-bench` has such queries, and ST-12 improves the estimates |
| B2 touches many places | It changes no plan, so every difference in a test is a mistake |

## 6. Not part of this plan

- The statistics service with its thread, ST-12, ST-13 and FI-52. They come next, see [their plan](statistics_plan.md)
- All other steps of the planner spec, and the circuits of views (PL-23, PL-24)
- `USING KEY` in parts, see [A2](#a2-the-recursion-uses-it)
