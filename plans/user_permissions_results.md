# Users and permissions — implementation results

- **Snapshot** — 2026-12-23. U1 is the working tree based on `0f5f564`
- **Specification** — [Users and permissions](../specs/users_permissions.md)
- **Plan** — [Phases U1–U8](user_permissions_plan.md)

**Current status.** U1 is implemented. Boundaries work, but only a test switch marks relations until U3.

## 1. U1 — Conditions run in the right order

| Step | Place |
| --- | --- |
| Conditions on a table keep their order (F-01) | [`opt/rewrite.rs`](../src/sql/opt/rewrite.rs) |
| Which conditions cannot fail | `is_infallible_pred` in [`opt/rewrite.rs`](../src/sql/opt/rewrite.rs) |
| Mark on a relation | `BoundRelation::boundary` in [`binder/hir.rs`](../src/sql/binder/hir.rs), set in [`binder/scope.rs`](../src/sql/binder/scope.rs) |
| `RelNode::Boundary` | [`ir/mod.rs`](../src/sql/ir/mod.rs), emitted in [`ir/lower.rs`](../src/sql/ir/lower.rs) |
| Moving conditions in, removing boundaries | `pushdown_predicates` and `eliminate_redundant` in [`opt/rewrite.rs`](../src/sql/opt/rewrite.rs) |
| Test switch | `SqlSession::set_view_boundaries`, hidden from the documentation |

No persisted format changed. [`SQL_INTERNALS.md`](../docs/SQL_INTERNALS.md#boundaries) describes the rules.

### Differences from the plan

- **A remaining filter keeps the boundary.** The plan would remove a boundary around any filters and projections of one scan. That leaks if the condition of the view is `NULL` for a hidden row: two merged `Filter` nodes become one `AND`, which still evaluates the second condition. So the scan must have taken over all filters first. For a condition on plain columns it always does. A separate copy with the rule of the plan failed 19 of the 760 combinations below.
- **A condition must be a Boolean.** `is_infallible_pred` accepted any column. A text column used as a condition fails for each row where it is not `NULL`, which could be only hidden ones. This also applies to `ASOF` joins, the other user of the function.
- **`IN` lists** may contain `NULL`. Each other item must be a literal that can be compared with the expression without an error.

### Decision for each `match` on `RelNode`

"Closed" means that the pass treats a boundary as a leaf or stops at it.

| Place | Decision |
| --- | --- |
| **`ir/mod.rs`**: children, replacing a child, output schemas, compaction, `EXPLAIN LOGICAL` | One input, same columns, printed as `Boundary` |
| `ir/mod.rs`: `split_recursive_group` | No change, uses the children |
| **`ir/inline.rs`**: defined columns, cloning | Defines none, cloned with its input |
| **`ir/lower.rs`**: referenced columns | None of its own |
| **`ir/validate.rs`**: node checks | No change, nothing to check |
| `ir/validate.rs`: path of a recursion to itself | Not allowed. A view cannot read the recursion that uses it |
| `ir/validate.rs`: visible columns | Passes to the input |
| **`opt/decorrelate.rs`**: direct unnesting, three places | Closed. They stop at the boundary, so the conditions above it are taken and those inside are not |
| `opt/decorrelate.rs`: dependent join | Rebuilt around its input. Not reached today, since a view reads no outer row and the join then stays above |
| **`opt/rewrite.rs`**: `simplify_exprs` | No expressions |
| `opt/rewrite.rs`: `pushdown_predicates` | Only conditions that cannot fail move in |
| `opt/rewrite.rs`: `prune_columns` | Needs the columns that its reader needs |
| `opt/rewrite.rs`: `eliminate_redundant` | Removed if empty or not needed. An `ORDER BY` without `LIMIT` inside is dropped as before, since that evaluates nothing |
| `opt/rewrite.rs`: band joins, `Project` fusion, other rules for certain nodes | Closed |
| **`opt/join_order.rs`, `opt/wcoj.rs`** | Closed, a leaf of the join graph |
| **`opt/access_path.rs`** | No change, looks only at scans |
| **`opt/stats.rs`** | Statistics and unique keys of the input |
| **`planner.rs`**: lowering | No operator, lowers the input |
| `planner.rs`: `LIMIT` hints, early stop of recursion, strict leaves, selectivity | Looks through it. None of them evaluates an expression |
| `planner.rs`: point lookup, index join, adaptive joins | Closed, they need the scan itself |
| **`dbsp/circuit`**: lowering, validation, layout | No operator, own layout tag. Not reached today, since materialized views cannot read ordinary views |
| `sql/views.rs`, `db/views.rs`, table and view stamps | No change, look only at scans |

## 2. U1 — Measurements

50,000 users and 500,000 orders in 4 spaces, 100 members, an index on `orders.uid`, default configuration, local ext4, Intel i7-1165G7, release build with LTO off. Median time to run a prepared query, without planning. The variants alternate within one run. A second run gave the same picture.

| Query | Switch off | Switch on | Same filters without views |
| --- | --- | --- | --- |
| `LEFT JOIN` with an index join, 1 user | 60.3 µs | 60.2 µs | 59.2 µs |
| `LEFT JOIN` with an index join, 1,000 users | 3.57 ms | 3.63 ms | 3.58 ms |
| `JOIN`, 1 user, no index join | 5.54 ms | 5.54 ms | 5.61 ms |
| View with `EXISTS`, `id = 8` | 29.0 µs | 29.3 µs | |
| View with `EXISTS`, `price < 3` | 4.75 ms | 4.68 ms | |
| View with `EXISTS`, `price * 2 < 6` | 5.11 ms | **383 ms** | |

- **Boundaries around plain filters cost nothing at run time.** The physical plans are identical. Planning takes 7 to 37 µs longer for a query with two views (2–7%). With the `EXISTS` view, where the boundary stays, it takes about 40 to 65 µs longer if the condition can move in (10–18%).
- **A condition that can fail is slow above a view with a lookup**, as expected: it runs after the lookup for every row. Most of the 383 ms is a separate weakness, see below.

### What U3 should know

- **Bind a right as a filter directly above the scan, without a projection.** The planner only considers an index join if the inner side is a scan. A view that filters by a column which the query does not read leaves a projection above the scan. The planner then uses a hash join, 5.8 ms instead of 60 µs here. This happens with the switch off too.
- **An inner join of two filtered tables may not use the index.** If the larger table has a filter of its own, the planner does not swap the sides for an index join. This is the third row of the table, and it is as slow without views. With rights, almost every table has a filter, so this matters more than the boundaries.
- **The planner looks up `EXISTS` row by row even for a whole table.** Reading all rows of the view takes 362 ms with the switch off. The same lookup as a hash join takes 5.5 ms.
- **Conditions with parameters stay above a view with a lookup.** `id = $1` then reads the whole view, while `id = 8` uses the index. Views and rights with plain filters are not affected. Knowing the types of parameters while planning would solve it.

## 3. U1 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 42 binaries, four at a time | 1,494 passed, 0 failed, 7 ignored |

`a_snapshot_and_large_commits_of_a_database_arrive_complete` in [`ingest_frame_tests.rs`](../tests/ingest_frame_tests.rs) failed once in an earlier run. It depends on timing and not on U1: with 20 copies running at once, it failed in 70 of 600 runs on unmodified `0f5f564` and in 71 of 600 with U1.

### Tests

All in [`sql_optimizer_tests.rs`](../tests/sql_optimizer_tests.rs), with unit tests in [`opt/rewrite.rs`](../src/sql/opt/rewrite.rs).

- **Hidden values.** 19 views, 40 queries each, and 0, 14, 15 and 40 more conditions. Each of the 760 combinations runs with 777, which only hidden rows have, and with 778, which no row has, optimized and unoptimized. All four results must be equal and must not be errors. The queries put the condition into `WHERE`, `ON`, `HAVING`, `FILTER`, `ORDER BY`, `GROUP BY`, windows, join keys, subqueries and the select list, with the view on either side. The test checks that hash, nested-loop, index, band, `ASOF` and multiway joins occur.
- **Views on views**, where the outer view has the condition that can fail.
- **Same plan.** Ten queries on views with plain filters, also nested, have the same physical plan with the switch on and off.

### Removed protections

Each was removed in a separate copy of the code, and at least one test failed.

| Removed | Combinations that failed |
| --- | --- |
| The boundary itself | 228 of 760 |
| Check before moving a condition in | 228 of 760 |
| Check before removing a boundary | 228 of 760 |
| A remaining filter keeps the boundary | 19 of 760 |
| A condition must be a Boolean | Separate test |
| Items of an `IN` list must be literals | Separate test |
| Mark on views inside views | Separate test, added because this first went unnoticed |

## 4. Open points

- **Writes.** The switch does not cover the target of `INSERT`, `UPDATE` and `DELETE` through a view. U6 routes them.
- **Materialized views as a source** with a filter that can be `NULL` cannot be tested yet, because ordinary views cannot read them. U3 can.
- **Not hidden.** The plan and the time of a query still depend on hidden rows, which §13 of the specification allows.
