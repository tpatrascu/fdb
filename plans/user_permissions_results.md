# Users and permissions — implementation results

- **Snapshot** — 2026-12-23. U1 is `58c3c8e`, U2 `3f05cbb`, U3 `4df86bd`, U4 `f4110d6`, U5 `b65bf64`, U6 `2109e6c`, U7 `8c69495`, U8 `b0aeb63` and the commit after it
- **Specification** — [Users and permissions](../specs/users_permissions.md)
- **Plan** — [Phases U1–U8](user_permissions_plan.md)

**Current status.** All phases are implemented. Users can read and write with SQL and Z-sets, create tables and views, and be the source of a subscription. Sessions without a user are as fast as before.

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

## 4. U1 — Open points

- **Writes.** The switch does not cover the target of `INSERT`, `UPDATE` and `DELETE` through a view. U6 routes them.
- **Materialized views as a source** with a filter that can be `NULL` cannot be tested yet, because ordinary views cannot read them. U3 can.
- **Not hidden.** The plan and the time of a query still depend on hidden rows, which §13 of the specification allows.

## 5. U2 — Users and rights are stored

| Step | Place |
| --- | --- |
| Syntax | [`binder/rights.rs`](../src/sql/binder/rights.rs) |
| Rights in memory | [`rights/mod.rs`](../src/rights/mod.rs) |
| Loading, changing, `Database::change_rights` | [`rights/store.rs`](../src/rights/store.rs) |
| Checking a condition | [`rights/condition.rs`](../src/rights/condition.rs) and `bind_row_predicate` in [`binder/preprocess.rs`](../src/sql/binder/preprocess.rs), shared with `bind_cdc_predicate` |
| Names, IDs and creators of relations | [`db/rights.rs`](../src/db/rights.rs) |
| Creators in the catalog | [`page/meta.rs`](../src/page/meta.rs) |

**The disk format changed, so databases must be recreated.** [`STORAGE_FORMAT.md`](../docs/STORAGE_FORMAT.md#system-tables) describes the table `fdb_rights` and the creators in the catalog. The later phases need no further change.

### Differences from the plan

- **The statements are parsed before `try_parse_custom_statement`**, in `parse_rights_command`. The text of a condition is stored as written, and only this place has it, as for `CREATE TRIGGER`.
- **Rights to materialized views load in two steps.** Their columns are only known after `recover_views`. Until then they grant nothing. A right to a view that failed to load stays without effect.
- **Conditions are checked before they are simplified.** Otherwise `false AND id / 0 = 1` would be accepted. A minus sign in front of a literal is allowed, unless it overflows, because `-5` is not a literal for the parser. This also lets U1 move such conditions into a view.
- **Rights to in-memory views are not stored**, since the IDs of these views are used again after a restart. They end with the view.
- **An uncertain write blocks further changes.** If the log cannot be synced or the outcome of the commit is unknown, the old rights stay in effect and every change fails until the database is reopened.
- **An unreadable page** of `fdb_rights` lets the database open without any rights. `SHOW USERS`, `SHOW GRANTS` and every change then fail, so that nobody overwrites what could still be repaired. A damaged row only affects that row.
- **The table is vacuumed** when the database opens. Between that, the engine reuses the space of deleted rows: 800 changes with a condition of 5 KB each kept 58 pages.

### What U3 should know

- **Bound conditions are not kept.** `Right` has the text, the columns and `problem`. U3 has to bind the condition for a query, or keep the bound form in `Right`. **A right with a `problem` must grant nothing.**
- **Every creator is still the host.** `create_table_as`, the creation of views and `TableHandle::new` need the user from the session. DDL, `RENAME` and `TRUNCATE` already keep it.
- **Dropped relations.** Their rights are removed right after the drop. In between, and after a view with a TTL expired, a right can point to a relation that is gone. IDs of stored relations are not reused, so this grants nothing.
- **`Rights::version`** only grows if a change has an effect. Plans can use it as a stamp.

## 6. U2 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 43 binaries, four at a time | 1,516 passed, 4 failed, 7 ignored. The four passed when their suites ran again alone |
| `cargo test --locked --release --test concurrency_tests` | 25 passed |

The failures under load, compared with unmodified `58c3c8e`:

| Test | Failure | Failed runs without U2 | With U2 |
| --- | --- | --- | --- |
| `a_snapshot_and_large_commits_of_a_database_arrive_complete` | Timing, see [U1](#3-u1--checks) | 70 of 600 at `0f5f564` | Not measured |
| `g7_variance_and_mode_are_exact_across_threads_and_spills` | Memory limit of 256 KiB with several threads | 2 of 24 | 3 of 24 |
| `a_worker_ends_soon_while_it_waits_to_try_again` | Dropping a subscription took more than a second | 0 of 84 | 0 of 84 |
| `x7_four_cycles_and_four_cliques_with_multiway_join` | Memory limit of 64 KiB with four threads | 0 of 508 | 1 of 492 |

`ordinary_view_ddl_races_other_ddl_reads_and_commits` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs) failed in an earlier run with `ViewMemoryExceeded`, while other tests used all cores. Its table grows until its DDL is done, and each statement takes longer the larger the table is. So it takes 3 s or many minutes, and in the second case the in-memory view passes its limit of 64 MiB. **This does not depend on U2**: with two to four copies running at once, it took more than 60 s in 4 of 16 runs on unmodified `58c3c8e` and in 1 of 16 with U2.

### Tests

- **[`permission_tests.rs`](../tests/permission_tests.rs)** — Every form of the statements and malformed ones, 20 allowed and 61 refused conditions, replacing and revoking, `change_rights` with a failing statement, 1,000 rights with long conditions, renamed, dropped and recreated relations of all kinds, IDs of dropped users, and a CDC slot for `AllTables`.
- **[`db/tests/rights.rs`](../src/db/tests/rights.rs)** — Crashes before and after the commit of a change, also of the first one, which creates the table. A failed commit and a failed sync. 24 kinds of damaged rows, rights stored twice, a lost counter and unreadable pages. Creators after a crash behind each kind of DDL. A grant that races with a drop.

### Removed protections

Each was removed in a separate copy of the code, and at least one test failed.

| Area | Removed |
| --- | --- |
| Conditions | Check that they cannot fail, when granted and when loaded. No parameters. For CDC slots, no `random()` |
| Changes | Sync before a change applies. Old rights stay in effect until then. No further change after an uncertain one or after unreadable pages |
| Loading | Damaged rows, positions without a column, rights stored twice and rights of missing users grant nothing. The second step for materialized views. Removing rights to relations that are gone. Vacuum |
| Dropped relations | Removing the rights after a drop. Removing those that are left with the next change |
| IDs of users | Counter. IDs of stored users and of creators as a lower limit |
| Creators | `TRUNCATE`, `RENAME`, every other write of the catalog, creators of materialized views |
| System table | Not found by name. IDs of other relations stay below it. Rights to in-memory views are not stored |

Four of these first went unnoticed: `RENAME`, parameters, rights to in-memory views, and rights to relations that are gone. They have tests now.

## 7. U2 — Open points

- **The rights hash of a materialized view** is only stored. U5 defines it.
- **`SHOW GRANTS` for hosts only.** Like the other statements, it needs a session without a user once U3 adds users to sessions.
- **Two failures are not explained.** `x7_four_cycles…` and `a_worker_ends_soon…` failed once each in the full suite, and never on unmodified code. U2 changes nothing that they run: in `src/exec` only a unit test changed, and the change to the optimizer only concerns minus signs in front of literals. Such rare failures cannot be ruled out by these numbers of runs, though.

## 8. U3 — Sessions with a user can read

| Step | Place |
| --- | --- |
| `set_user`, `user`, `last_original_error` | [`sql/mod.rs`](../src/sql/mod.rs) |
| What a user may read | `Rights::access` and `Caller::read` in [`rights/mod.rs`](../src/rights/mod.rs) |
| Readable columns and rows of a relation | `restricted_relation` in [`binder/scope.rs`](../src/sql/binder/scope.rs), `BoundSource::Restricted`, lowered in [`ir/lower.rs`](../src/sql/ir/lower.rs) |
| Allowed statements | [`binder/user.rs`](../src/sql/binder/user.rs) |
| Prepared statements and streams | `RightsStamp` in [`sql/executor.rs`](../src/sql/executor.rs) |
| `SHOW` and `DESCRIBE` | [`sql/executor.rs`](../src/sql/executor.rs) |
| Errors | [`rights/errors.rs`](../src/rights/errors.rs) |
| `--user` | [`fdb-sql.rs`](../src/bin/fdb-sql.rs) |

### Differences from the plan

- **No derived relation.** A `SELECT` around the table would add a projection, and the planner only uses an index join if the inner side is a filtered scan. The condition is therefore a filter directly above the scan, and hidden columns are only left out of the scope.
- **Statements are refused three times.** Binding `ALTER TABLE x …` fails differently for a missing and for a hidden table. So the first words and the parsed statement are checked before any name is looked up. The `match` on `BoundStatement` follows after binding.
- **The right is checked before the relation is looked at.** An incomplete copy of a table would otherwise fail with `SubscriptionNotReady`, which shows that it exists.
- **Errors of statements with views are withheld,** if they carry a text. The expressions of a view see hidden rows, and a message such as `cannot cast 'x' to INT64` quotes their values.
- **`COMMIT` returns no timestamp** to a user, because it counts the commits of everybody. **`setseed`** ends with the statement, because it would change a setting of the session.
- **New errors:** `AccessDenied`, `RightsChanged`, `Withheld` and `StatementInvalidated`. The last one was a text in `SqlExec` before.

### Direct uses of the `Database` in `src/sql`

Statements that users cannot run yet need no check here. U4 to U6 have to look at theirs. These are left:

| Use | Why it is safe |
| --- | --- |
| `binder/catalog.rs`, `bind_relation`: `relation_table`, `get_view`, `ordinary_view_state` | Runs after `read_access`. The relation that was found must be the one that was checked |
| `binder/ordinary.rs`, `expand_view` | Definitions of the host run with its rights. Errors are withheld |
| `binder/scope.rs`: `view_by_id` | Only for that comparison |
| `temp_store.rs`, `SessionCatalog`: lookups by name | Users have no temporary tables. Reads go through `read_access` first |
| `temp_store.rs`, `planner.rs`, `opt/stats.rs`: statistics, samples, `list_indexes`, `index_matches`, `table_schema`, versions | By ID of a relation that was bound. They only affect the plan, which users cannot see. **They can affect how long it takes** |
| `executor.rs`: `prepared_view`, `use_view`, `validate_stamps` | By name and registration ID of a view that was bound |
| `executor.rs`: `begin_owned_txn`, transactions | Rows are read by the plan |
| `executor.rs`: `config`, `memory_manager`, `spill_manager` | Limits of the host. Errors show the limit, not what others use, except `active` of `SpillLimitExceeded` |
| `executor.rs`, `SHOW TABLES`: `list_tables`, `ordinary_view_names`, `list_views_and_storage` | Each name passes `can_read` |
| `executor.rs`, `SHOW INDEXES`: `all_indexes`, `list_indexes`, `table_schema` | `read_access` for a named table, `can_read_index` for each index |
| `executor.rs`, `DESCRIBE`: `table_schema`, `relation_columns` | By the ID from `read_access`, filtered by column |
| `mod.rs`: `rights`, `validate_trigger_stamps` | The rights themselves. Triggers only concern writes |

### What U4 should know

- **`BoundStatement::refused_for_users`** is the list to extend. `check_user_command` and `check_user_statement` in the same file also have to let a statement pass. **Whatever then binds must check the right before any other error about the relation.**
- **`NotNullViolation` and `TypeMismatch` are withheld.** They name a column but not the table, so `errors.rs` cannot decide. A check of the row can. `IngestConflict` and `IngestRejected` are withheld too.
- **`UniqueViolation`** is withheld if the user has no `SELECT` right to the table. An app that may only insert does not learn why that failed.
- **`Rights::access`** treats the creator as somebody without limits. No relation has a user as its creator yet.

## 9. U3 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 45 binaries, four at a time next to a release build | 1,540 passed, 2 failed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests` | 25 passed |

An earlier run under more load had six failures. Two were tests that still expected `SqlExec` instead of `StatementInvalidated`. The others passed when they ran again alone. Three tests were compared with unmodified `3f05cbb`, both versions at the same time:

| Test | Failure | Failed runs without U3 | With U3 |
| --- | --- | --- | --- |
| `one_delta_larger_than_the_queue_is_replayed_async` | Takes longer than 20 s under load | 6 of 6 | 6 of 6 |
| `constrained_memory_and_descriptors_only_slow_output_down_async` | Takes longer than 20 s under load | 5 of 6 | 6 of 6 |
| `the_output_of_a_view_on_a_copy_never_outlives_the_commits_it_belongs_to` | Mostly "inconsistent cuts" | 5 of 63 | 2 of 63 |

All three are errors of the tests. The first two [give up too early](../review/3f05cbb/VIEW_REPAIR_TEST_TIMEOUT_BUG.md), the last one [copies files that do not fit together](../review/3f05cbb/POWER_LOSS_TEST_RACE_BUG.md).

### The comparison of two databases

[`permission_comparison_tests.rs`](../tests/permission_comparison_tests.rs) creates worlds of 3 tables, 7 views, 2 materialized views and random rights. In the second database it changes random rows, and keeps only what the user cannot notice. Each statement runs in both, optimized and not, and must return the same rows or the same error. The expressions fail for values that only hidden rows can have. The rows of each relation are also compared with what the host reads with the same condition.

| Seeds | Statements | With rows | Without rows | Errors | Result |
| --- | --- | --- | --- | --- | --- |
| 1–200 and 1001–1200 | 100,000 | 42,777 | 41,299 | 15,924 | Passed |
| 5001–5200 and 6001–6200, final code | 100,000 | 42,298 | 41,780 | 15,922 | Passed |

`cargo test` runs 3,000 statements. `FDB_PERMISSION_STATEMENTS=100000` runs all of them, in about four minutes with a release build. `FDB_PERMISSION_SEED` sets the first seed, and a failure names its seed.

The first run of 100,000 failed for three seeds. It was an error of the test: some expressions overflowed for rows that the user can read, and such an error may depend on the plan.

### Tests

- **[`permission_read_tests.rs`](../tests/permission_read_tests.rs)** — The example of §2.1, hidden and denied relations, views, UP-10, renamed relations, metadata, temporary tables, users per call, dropped users, prepared statements and streams after a revoked right, 45 kinds of statements, 25 refused statements with existing and missing names, all methods of `SqlSession`, index joins and the command line.
- **[`rights/errors.rs`](../src/rights/errors.rs)** — An example of every error and its treatment. A new error does not compile without one.
- **[`db/tests/rights.rs`](../src/db/tests/rights.rs)** — A damaged right also grants nothing to a session.

### Removed protections

Each was removed in a separate copy of the code.

| Area | Removed |
| --- | --- |
| Reading | All rights, the condition, the hidden columns, `_row_id`, the boundary, boundaries of views inside views, `TableNotFound` for hidden relations, rights with a `problem` |
| Statements | The check of the first words, the check of the parsed statement, `SELECT INTO`, all of them together |
| Rights that change | Stamp of prepared statements, check before each batch, check for dropped users |
| Sessions | Temporary tables of the host, `COMMIT` without a timestamp, `setseed` |
| Metadata | Filters of `SHOW TABLES`, `SHOW INDEXES`, `SHOW INDEXES ON` and `DESCRIBE` |
| Errors | The conversion, withholding errors of views |

At least one test failed for each of these. **The comparison fails** without rights, without conditions, with hidden columns and without boundaries. It did not notice `_row_id`, which has its own test. Boundaries inside views and errors of views first went unnoticed and have tests now.

Three removals go unnoticed:

- **The last check of a bound statement.** The two checks before it already refuse everything. A unit test calls it directly.
- **Withholding errors while a view is expanded or planned.** No statement was found that fails there with something hidden, since `CREATE VIEW` already binds and plans the definition. The checks stay in case one exists.

## 10. U3 — Open points

- **An error inside a view of the host still shows that there is one.** If its own expression fails on a hidden row, the statement of the user fails too, only without the message. Hosts should not offer such views.
- **Time and counters.** How long a statement takes can depend on hidden rows. `last_exec_stats` and `SqlBatchStream::stats` include them, and are for the host only.
- **Any change of rights ends the statements of all users.** The version counts for all of them. `execute` can fail with `RightsChanged` too, if the rights change between planning and running, and does not try again by itself.
- **The planner keeps some boundaries that cost time,** see [U1](#2-u1--measurements). U3 did not measure this again.

## 11. U4 — Z-sets of a user

| Step | Place |
| --- | --- |
| Write policy | [`rights/policy.rs`](../src/rights/policy.rs) |
| Checks in the transaction | `TxnState::policy`, `insert`, `update`, `delete` and `replace` in [`db/txn.rs`](../src/db/txn.rs). `OwnedTransaction::with_policies` sets and removes the policies |
| The right as the highest view | `resolve_view_chain` in [`binder/view_dml.rs`](../src/sql/binder/view_dml.rs) |
| Checks before the first write | `translate` in [`ingest/view.rs`](../src/ingest/view.rs) |
| Planning and writing apart | `plan` and `Planned::write` in [`ingest/apply.rs`](../src/ingest/apply.rs) |
| `ingest_target`, `apply_zset`, `check_zset` | [`sql/mod.rs`](../src/sql/mod.rs) |
| Errors | `Call` in [`rights/errors.rs`](../src/rights/errors.rs) |

### Differences from the plan

- **The right is a level of `ViewChain`, not of `ViewMapping`.** Z-sets only need the chain. For a user, a table is a chain without views, so tables and views share all code.
- **Rows are checked before their keys are looked up.** Otherwise a user could find out whether a key exists that its condition does not let it insert (§13).
- **An update that changes another unique column stays an update.** ZI-8 deletes and inserts such a row, because two rows can exchange their values. That would need the `DELETE` and `INSERT` rights. The new `TxnState::replace` checks the row as an `UPDATE` and then does the same as before.
- **`TxnState` returns no old rows.** It reads and checks the old row itself, before it writes. A refused row therefore changes nothing and leaves the transaction usable.
- **`check_zset` returns the counts of the plan,** and so does `apply_zset`. They were counted while writing before.
- **Errors about a delta are not withheld,** as `src/ingest/` words them for the target. They name no hidden view, table, column or index. `IngestConflict` has the timestamp 0, because it counts the commits of everybody. `IngestTargetInvalid` always has the same text for a user.
- **A target of a user does not work for the host either.** It contains only what the user reads.

### What U5 should know

- **A target holds its rights until the version changes.** Revoking them while a call runs does not stop this call, only the next one.
- **`Caller::write` treats the creator as somebody without limits,** as `Rights::access` does. Its policies have no conditions then, but still name the only table that a call may write.
- **`WritePolicy` works for SQL too** (U6). Triggers are not covered: Z-sets do not run them, and a view with an `INSTEAD OF` trigger cannot be a target.
- **`TxnState::insert` with policies is for permanent tables.** Temporary tables of the host are refused like any table without a policy.

## 12. U4 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 46 binaries, four at a time next to a release build | 1,557 passed, 2 failed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests` | 25 passed |

The two failures were the two tests of `permission_comparison_tests.rs`. They run at the same time and used the same directories. Now each has its own, and both pass together. The other binaries did not run again after this change to the test.

### Random tests

| Test | Seeds | Deltas | Result |
| --- | --- | --- | --- |
| [Model](../tests/permission_zset_tests.rs) that decides about each row | 1001–2000 | 60,000: 12,798 applied, 31,444 denied, 4,905 conflicts, 10,853 rejected | Passed |
| [Comparison](../tests/permission_comparison_tests.rs) of two databases | 1001–1200 | 40,000, in 20,000 transactions of two: 5,439 applied, 34,561 errors | Passed |
| Model, with only the checks in `TxnState` | 1–334 | 20,040: 4,264 applied, 7,898 denied, 3,773 conflicts, 4,105 rejected | Passed |

- **The model** covers tables, ordinary views, chains of two, and synchronous and asynchronous materialized views, with a primary key, a unique index or no key. Each delta runs through `check_zset`, which must change nothing, and then through `apply_zset`, which must return the same.
- **The comparison** also checks the rows that the user reads after each delta. It keeps the hidden values that a condition or filter uses for a readable row, because they decide what the user may write. New rows only use keys for which both databases agree (§13). Retracted rows also use the others.
- **The last row is the exit check.** In a separate copy, every check of the rights before the first write was removed. `TxnState` alone still refused every forbidden write. Only the comparison with `check_zset` had to go, since that does not write.

`cargo test` runs 6,000 deltas against the model and 6,000 in the comparison. `FDB_PERMISSION_ZSETS`, `FDB_PERMISSION_DELTAS` (transactions) and `FDB_PERMISSION_SEED` change this. A failure names its seed.

### Tests

- **[`permission_zset_tests.rs`](../tests/permission_zset_tests.rs)** — The example of §2.1, targets and what makes them stale, keys that a user may not insert, exchanged unique values, defaults, errors, two users and the host in one transaction with calls that fail before and during the write, copies of a subscription, sessions without a user, the model.
- **[`rights/policy.rs`](../src/rights/policy.rs)** — `TxnState` with policies but nothing in front of it: every kind of refused row, tables without a policy, temporary tables, the end of the limits after an error and a panic.
- **[`ingest/view.rs`](../src/ingest/view.rs)** — A test switch turns off the first check. The transaction must then refuse the same deltas.
- **[`rights/errors.rs`](../src/rights/errors.rs)** — The treatment of every error for Z-sets.

### Removed protections

Each was removed in a separate copy of the code.

| Area | Removed |
| --- | --- |
| Transaction | All its checks, refusing tables without a policy, handing over the policies, removing them after the call, the check in `replace` |
| Policy | Defaults for `INSERT`, columns of `UPDATE`, readable rows, the condition of the action, the condition for the old and for the new row of an update, the condition of `DELETE` |
| Before the first write | All checks of the policy, the check of new rows before their keys are looked up, the check for missing rights, hidden rows, hidden columns, updates of unique columns |
| Targets | The stamp, its version, its part in the comparison of targets |
| Errors | The conversion, the timestamp, names of indexes, tables, views and hidden columns, the reason of an invalid target |
| Session | Its memory limit, `check_zset` for replicated tables |

At least one test failed for each of these. The check for missing rights first went unnoticed and has a test now. The comparison did not notice hidden rows at first. It does since its deltas also retract rows that only one database has.

**One removal goes unnoticed:** the comparison of the relation that was found with the one whose rights were checked. It matters only if a relation is renamed or created again between the two lookups of its name.

## 13. U4 — Open points

- **An expression of a view of the host that fails** for a hidden value fails the call of the user, without the message. This is the same as for reading.
- **Conditions of `INSERT`, `UPDATE` and `DELETE` can use hidden columns.** Whether a write is refused then tells something about their values, as the host decided with the condition.
- **The cost was not measured.** Each row of a user is checked twice and its old version is read once more. M6 measures it.

## 14. U5 — Views and revocation

| Step | Place |
| --- | --- |
| Rights of creators, `CREATE` and `DROP` by users | [`rights/creator.rs`](../src/rights/creator.rs), `create_dbsp_materialized_view` in [`sql/views.rs`](../src/sql/views.rs) |
| Definitions bound with the rights of the creator | `expand_view` in [`binder/ordinary.rs`](../src/sql/binder/ordinary.rs), `SavedCatalog` in [`binder/catalog.rs`](../src/sql/binder/catalog.rs) |
| Writes through views | `ViewMapping::policy` in [`binder/view_dml.rs`](../src/sql/binder/view_dml.rs), `ViewWritePlan::policies` |
| Unreadable, drop, compare on open | [`db/revocation.rs`](../src/db/revocation.rs) |
| `DROP USER` | `RightsStatement::DropUser` in [`rights/store.rs`](../src/rights/store.rs) |

### Differences from the plan

- **`SELECT *` counts too.** If the creator of an ordinary view reads other columns than before, a view with `SELECT *` would change its shape. It fails with `RightsChanged` until the old rights are back.
- **Statements of the host can go stale.** A prepared statement or stream over an ordinary view of a user, and a Z-set target through one, end with every change of rights, because their plans contain the old ones.
- **`REVOKE` succeeds even if a view cannot be dropped from disk.** The view is unreadable anyway. The next change or the next open drops it.
- **If the stored rights are damaged,** ordinary views of users that are not known stay, but are unreadable. A materialized view whose hash differs is dropped. It can be created again, an ordinary view could not.
- **Tables of a dropped user stay.** Their creator ID is never used again, so they belong to the host.
- **`DROP` by a user names only the views above that it can read.** If there are others, it still fails.
- **`ALTER MATERIALIZED VIEW`, triggers and `EXPLAIN` stay with the host.**
- **A filter that can be `NULL` no longer lets a later one fail.** Circuits evaluate the filters of a scan as one `AND`, so a condition that was `NULL` did not protect the next filter. `lower.rs` now turns `NULL` into `FALSE` there.

### What U6 should know

- **`Caller::write` only needs `SELECT`,** and says nothing about missing rights to write until a row is checked. A statement must refuse them earlier.
- **`ViewMapping::policy` already takes the right of a user** besides those of the creators. Only Z-sets use it so far.
- **Triggers run without policies,** also inside a statement with some. Until users can write, nothing tests this.
- **`Caller::droppable`** is the check of UP-7, for views only.
- **Tables can store a creator,** but no table has one yet.

## 15. U5 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | One warning about a type for tests, fixed after the run. None since |
| `cargo test --locked --all-targets`, 47 binaries, four at a time next to a release build | 1,576 passed, 2 failed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests` | 27 passed |

Both failures also happen without U5. `readers_never_see_an_evicted_view_as_empty` needs an eviction within 20 ms: eight at a time, it failed in 6 of 20 runs of unmodified `f4110d6` and in 5 of 20 with U5. `g7_variance_and_mode_are_exact_across_threads_and_spills` exceeds its memory limit under load, as in U1. It passed 15 of 15 runs alone. Its cause, an error of the engine, was fixed after U8.

### Random tests

| Test | Seeds | Statements | Result |
| --- | --- | --- | --- |
| Comparison of two databases, now with views that the user creates | 1–12 | 3,000: 1,378 with rows, 1,132 without, 490 errors, 448 views, 184 hidden changes of rights | Passed |
| The same | 501–512 | 3,000: 1,297 with rows, 1,276 without, 427 errors, 463 views, 166 hidden changes of rights | Passed |
| Race of `REVOKE` with readers, streams, slots, writes and new views | 8 runs | About 3,000 reads, 1,100 streams, 800 changes and 800 writes each | Passed |

### Tests

- **[`permission_view_tests.rs`](../tests/permission_view_tests.rs)** — Creating and dropping views, reading and writing with the rights of the creator, every kind of revocation under open statements, streams and slots, `DROP USER`, definitions that would fail on hidden rows.
- **[`db/tests/rights.rs`](../src/db/tests/rights.rs)** — A crash at every step after a change of rights, a view that cannot be dropped, a view that is created meanwhile, damaged rights.
- **[`concurrency_tests.rs`](../tests/concurrency_tests.rs)** — The race.

### Removed protections

Each was removed in a separate copy of the code.

| Area | Removed |
| --- | --- |
| Binding | The rights of the creator for ordinary views and for stored definitions, and for writes through views |
| `CREATE` and `DROP` | The right `CREATE VIEW`, the check of the creator, the comparison of the rights before a view is registered, the refusal while a user is being dropped |
| Revocation | Making views unreadable, ending their readers and slots, dropping the views above, the comparison on open, dropping ordinary views of dropped users |
| Host | Ending prepared statements, streams and targets, the check after a query has run |
| Other | The check for views of others in `DROP USER`, names of hidden views in errors, `NULL` as `FALSE` |

At least one test failed for each of these. The refusal while a user is being dropped and the check after a query first went unnoticed and have tests now.

**One removal goes unnoticed:** lifting the policies while a trigger runs. Before U6, no statement that fires a trigger has any.

## 16. U5 — Open points

- **Any larger right drops materialized views too,** because their hash changes (UP-21). Grant rights before the user builds views with them.
- **Dropping views is not part of the change of rights.** A failure is not reported, only repaired later.
- **Building a view again is up to the application.** Nothing remembers that it existed.

## 17. U6 — SQL writes and own tables

| Step | Place |
| --- | --- |
| Rights before any other error, columns, visible rows, policy of a table | [`binder/user_dml.rs`](../src/sql/binder/user_dml.rs) |
| Hidden columns in a scope | `ScopeColumn::hidden` in [`binder/hir.rs`](../src/sql/binder/hir.rs) |
| Writes to views, rows that a trigger gets | [`binder/view_dml.rs`](../src/sql/binder/view_dml.rs) |
| `ON CONFLICT`, order of the rows, DDL | [`executor.rs`](../src/sql/executor.rs) |
| Creators of tables, DDL on own tables | `Caller::own` in [`rights/creator.rs`](../src/rights/creator.rs), `DdlCaller::User` in [`db/catalog.rs`](../src/db/catalog.rs) |
| Names in errors | `Written` in [`rights/errors.rs`](../src/rights/errors.rs) |
| Allowed statements | [`binder/user.rs`](../src/sql/binder/user.rs) |

### Differences from the plan

- **A table is not bound as a view.** `INSERT`, `UPDATE` and `DELETE` on a table use the code for tables with the condition as the first filter, so that their plans stay those of the host. Only the policy and the wrapper, `ViewWrite`, are shared with views.
- **Hidden columns stay in the scope, but have no name.** Removing them would have moved all positions behind them.
- **Rows of a user are written in the order of their row IDs.** The comparison showed that a hidden index could decide which row fails first. Whether the transaction was still usable then depended on it.
- **The new row of `ON CONFLICT` is checked before the conflict is looked for.** Otherwise a user could find keys that it may not insert (§13). `DO NOTHING` also fails with `UniqueViolation` for a hidden row.
- **For users, the filters of views are part of the policy.** A new row that leaves a view fails with `AccessDenied`, not with the error of the check option.
- **Errors while committing are withheld,** except for some without names. They can come from any materialized view.
- **Statements that name a table to drop or truncate** check its ID again. A new table with the same name is not touched.
- **A creator who is dropped while creating a table** gets `RightsChanged`. If the table was first, it stays and belongs to the host, as in U5.

### What U7 should know

- **Users cannot write to a copy.** The error is withheld, because it names the subscription.
- **`WriteAccess::visible_rows` and `ReadAccess::condition`** have the condition of a right as an expression, not as text.
- **`refused_for_users`** needs no change for U7, which adds no SQL for users.

## 18. U6 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 48 binaries, four at a time next to a release build | 1,595 passed, 0 failed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests` | 27 passed |

### Random tests

| Test | Seeds | Number | Result |
| --- | --- | --- | --- |
| Comparison of two databases with writes | 1001–1200 | 20,000 pairs of statements: 18,125 done, 21,875 errors, 4,511 pairs with changes, 3,109 hidden changes | Passed |
| SQL and the Z-set that says the same | 5001–5200 | 20,000: 3,435 applied, 16,565 refused by both | Passed |
| Comparison with queries and views | 3001–3040 | 10,000: 4,334 with rows, 4,074 without, 1,592 errors, 1,647 views | Passed |
| Comparison with Z-sets | 3001–3100 | 10,000 pairs: 2,812 applied, 17,188 errors | Passed |

- **The comparison with writes** runs each pair in a transaction, in both databases, optimized and not. The results must be the same, and so must every changed value in the three tables, as the host sees them. The statements use `RETURNING`, `ON CONFLICT`, `FROM`, `USING` and `MERGE`.
- **SQL and Z-sets** are compared for changes that keep the key. With another key, a Z-set deletes and inserts a row, and SQL updates it.
- **Three failures were errors of the test:** the order of the changes in its output, hidden values in a row with a new key, and expressions that failed for rows that the user can read.

`cargo test` runs 2,000 pairs of writes and 3,000 comparisons of SQL with Z-sets. `FDB_PERMISSION_WRITES`, `FDB_PERMISSION_DELTAS` and `FDB_PERMISSION_SEED` change this.

### Tests

- **[`permission_write_tests.rs`](../tests/permission_write_tests.rs)** — The example of §2.1 as SQL, columns, inserts without `SELECT`, rows that must not change, `ON CONFLICT`, joined writes, `MERGE`, views of the host and of users, triggers, prepared statements, errors. Each of nine DDL statements as the creator, the host, a user with all other rights, one without any, and a new user with the name of the creator, with and without reopening the database.
- **[`permission_read_tests.rs`](../tests/permission_read_tests.rs)** — Who may run each kind of statement, and that a refused one does not show which relations exist.
- **[`rights/creator.rs`](../src/rights/creator.rs)** — Tables and rights that change between the check and the DDL.
- **[`rights/errors.rs`](../src/rights/errors.rs)** — Names of columns and indexes below a view.

### Removed protections

Each was removed in a separate copy of the code.

| Area | Removed |
| --- | --- |
| Rights | To the action, to `SELECT`, to columns in `SET` and in `INSERT` with and without a list |
| Rows | The condition for `UPDATE` and `DELETE`, for joined writes, for views and for triggers |
| Policy | All its checks, that of a table, of a view and of the rows for a trigger, lifting it for the actions of a trigger |
| `ON CONFLICT` | The check of the new row before the conflict, of the row in the way, and of the index that is named |
| Names | Hidden columns, columns that are missing in an `INSERT`, tables, indexes and views in errors, errors while committing |
| DDL | The right `CREATE TABLE`, also a second time while creating, the creator, who created an index, storing the creator, the ID of a dropped table or index, forms of `ALTER TABLE` |
| Other | The order of the rows, the check of the first words |

At least one test failed for each of these. The error for a view that cannot be written, the second check of the right and the IDs first went unnoticed and have tests now.

Two removals go unnoticed, because another check does the same:

- **The empty list of policies** that applies until a statement sets its own. Every write of a user has the wrapper that does this, and `refused_for_users` refuses one without it.
- **The early refusal of temporary tables.** The last check of the bound statement refuses them too.

## 19. U6 — Open points

- **Which of several errors a statement returns can depend on the plan,** for example of `INSERT ... SELECT`. This is the same as for reading.
- **A user can find out whether a key exists,** if it may insert a row with it (§13).
- **Dropping a table shows that hidden views read it,** but not which.
- **DDL of a user needs a moment without open transactions,** like that of the host. A user can therefore see that others have some open.
- **The cost was not measured.** M6 does.

## 20. U7 — Subscriptions

| Step | Place |
| --- | --- |
| `restrict_scope`, the predicate of a slot, checking the rights | [`rights/scope.rs`](../src/rights/scope.rs) |
| `DatabaseSource::with_user` | [`ingest/source.rs`](../src/ingest/source.rs) |

### Differences from the plan

- **Two texts in parentheses are not enough.** `AND` evaluates its right side for `NULL` too, so a predicate such as `1 / (price - 777) > 0` could fail for a hidden row and show it (UP-10). The predicate is `COALESCE((condition), FALSE) AND (requested)`.
- **The requested predicate is bound on its own first.** `TRUE) OR (TRUE` would otherwise have lifted the condition. Both texts end with a line break because of `--` comments.
- **New: `Database::slot_rights`.** A scope has names and a slot has IDs. If tables exchange their names before the slot is created, the condition of one would filter the other. After a restart, there is no scope at all, only the slot. So `DatabaseSource` compares the slot itself with the current rights, after creating and when resuming it. `RestrictedScope::check` stays as in the specification and also fails if a name has another meaning now.
- **A right without a condition adds `TRUE`.** Without that, a slot would not show that the right had no condition when it was created. The format of slots did not change.
- **The check comes after an event was read, not before.** The rights can change while the source waits. The event is then lost, so the slot has to be resumed.
- **The conditions are compared as texts.** Granting the same condition again changes nothing, the same rows in other words end the subscription.
- **Dropping a relation ends the subscription** with `RightsChanged`, because its rights are gone. `DROP TABLE` does not reach the copy.

### What U8 should know

- **Every event compares the rights,** with one lookup per relation in the scope. This was not measured.
- **`restrict_scope`, `slot_rights` and `with_user` are for the host.** They take a predicate, names of relations and a slot, so they belong in the review of public methods.

## 21. U7 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 49 binaries, four at a time next to a release build | 1,606 passed, 1 failed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests` | 28 passed |

**The failure was in the new race test,** which found no wrong row. Under load, it had seen only 7 changed rows and wants at least 11, because refused subscriptions tried again without a pause. They wait a millisecond now, and the rights go on changing until every case occurred often enough. After that, the debug suite passed 28 of 28, and the race three more times. The other binaries did not run again.

### Random tests

| Test | Seeds | Number | Result |
| --- | --- | --- | --- |
| Copies of a user against its `SELECT` | 1001–1200 | 14,460 commits with 214,092 rows, 3,114 subscriptions ended | Passed |

Each seed copies two tables and two materialized views with random conditions and predicates. Some predicates fail for hidden rows. The copy is compared at every commit of the source. Rights change while a copy is behind, and both databases are reopened once. `cargo test` runs 8 seeds, `FDB_PERMISSION_COPIES` and `FDB_PERMISSION_SEED` change this.

### Tests

- **[`permission_subscription_tests.rs`](../tests/permission_subscription_tests.rs)** — What is copied and later changed, refused scopes and predicates, every kind of change of a right with and without reopening, changes that do not matter, renamed and dropped relations, slots that a host creates itself. A right is revoked at every point between two calls to the source and between two events of a snapshot, and while the source waits.
- **[`concurrency_tests.rs`](../tests/concurrency_tests.rs)** — 240 changes of a right while four subscriptions to a table and a view are created and followed. No row arrives that no right in effect allowed.
- **[`rights/scope.rs`](../src/rights/scope.rs)** — A predicate is only accepted for the condition that it was made with, also for conditions that contain parentheses, comments and the text of a predicate.

### Removed protections

Each was removed in a separate copy of the code.

| Area | Removed |
| --- | --- |
| Predicate | The condition, `COALESCE`, the order of the two parts, both line breaks, binding the requested part on its own |
| Scope | The refusal of a list of columns and of `AllTables`, the comparison of names |
| Slot | Comparing it after it was created and when it is resumed, the current condition, the rest of its predicate |
| Events | The check for a snapshot, for later events, after waiting instead of before, giving up the reader after an error |
| `check` | All of it, that the user exists |

At least one test failed for each of these. A dropped user with a table of its own, the check after waiting and giving up the reader went unnoticed at first and have tests now.

One removal goes unnoticed: that `check` looks whether the relation still exists. `DROP TABLE` removes the rights to it shortly afterwards, so this only decides about the moment in between.

## 22. U7 — Open points

- **A host has to pass the same user again after a restart.** A source without a user accepts the slot too. It then still has its old condition, but nobody checks the rights.
- **A new user with the name and the rights of a dropped one** can go on with its slot after a restart. It reads the same rows.
- **The copy keeps its rows** when the subscription ends. The host decides whether to drop them.
- **A condition that names its table** cannot be used for new subscriptions after a rename. The error says to grant the right again.

## 23. U8 — Costs and release checks

| Step | Place |
| --- | --- |
| Benchmark | [`src/bin/rights-bench.rs`](../src/bin/rights-bench.rs) |
| Copies of batches for users | `ExecBatch::detached` in [`exec/batch.rs`](../src/exec/batch.rs), used in [`sql/executor.rs`](../src/sql/executor.rs) and [`ingest/source.rs`](../src/ingest/source.rs) |
| Copies for slots with a predicate | `select_from_snapshot` in [`cdc/subscription.rs`](../src/cdc/subscription.rs) |
| Versions of the rights | [`rights/store.rs`](../src/rights/store.rs) |
| A host with two users | [`docs/RUST_API.md`](../docs/RUST_API.md#a-host-with-two-users) |

No persisted format changed. F-01 and F-02 are marked as fixed in the [bug report](../review/b01b069/FILTER_ORDER_BUG.md).

## 24. U8 — Measurements

`rights-bench` on a virtual machine with 8 cores and a virtual disk, release build, `sync_on_commit` off, 100,000 rows. Each run gives the median of 31 rounds in µs. The tables show the median of all runs and in parentheses the fastest one. The three versions ran in turns, the calls 32 times and the rest nine times.

**Sessions without a user did not become slower.** `dc7b1a1` is the version that the plan names. `0f5f564` is the last commit before U1 and already contains the last phase of Z-set ingestion.

| Without a user | `dc7b1a1` | `0f5f564` | U8 |
| --- | --- | --- | --- |
| `SELECT` by primary key, prepared | 7.3 (6.4) | 8.1 (6.2) | 7.2 (6.3) |
| The same as text | 101 (88) | 107 (88) | 105 (92) |
| Join of 100 rows by primary key, prepared | 990 (783) | 1,014 (730) | 1,041 (759) |
| `SUM` over 50,000 rows, prepared | 646 (517) | 676 (516) | 608 (520) |
| `UPDATE` by primary key, prepared | 23.8 (19.5) | 26.1 (19.0) | 24.1 (19.0) |
| Z-set that updates one row | 19.2 (15.7) | 20.1 (15.7) | 19.1 (15.7) |
| The same with a durable filter view | 66.8 (57.4) | 62.3 (51.9) | 71.3 (60.0) |
| The same with a filter view in memory | 55.6 (49.0) | 45.0 (42.4) | 50.2 (41.0) |
| Reading a commit from a slot | 9.6 (7.9) | 9.2 (7.9) | 9.9 (8.1) |
| The same with a predicate | 10.4 (8.7) | 10.4 (8.6) | 10.8 (8.9) |

The machine is noisy: two runs of the same version differ by 10 to 40 %, more than the versions do. So preparing and running single statements was measured again in slices of ten calls, 12 times for each version. The fastest twentieth took 61 µs as text and 5.0 µs prepared in all three. `perf` counts about 3 % more instructions than before U1.

**With a user:**

| | Host | Host, view with the condition | User | User with a condition |
| --- | --- | --- | --- | --- |
| `SELECT` by primary key, prepared | 7.1 | 10.4 | 7.2 | 10.4 |
| The same as text | 106 | 186 | 125 | 161 |
| Join of 100 rows by primary key, prepared | 894 | 978 | 890 | 988 |
| `SUM` over 50,000 rows, prepared | 574 | 558 | 569 | 567 |
| `UPDATE` by primary key, prepared | 23.6 | 25.0 | 25.9 | 27.7 |
| Z-set that updates one row | 19.1 | 25.9 | 26.2 | 29.6 |
| The same with a durable view of the host, `WHERE space = 1` | 71.3 | 78.1 | 82.1 | 83.7 |
| The same with a durable view of a user with that condition | 68.2 | 78.4 | 80.6 | 82.3 |
| The same with such a view of the host in memory | 50.2 | 57.3 | 58.8 | 62.1 |
| The same with such a view of a user in memory | 53.3 | 60.5 | 59.3 | 63.9 |
| Reading a commit from a slot | 9.9 | 10.8 | 15.3 | 16.0 |

For the slot, the second column is one with the condition as its predicate.

- **A condition costs about 3 µs** for a prepared `SELECT` by primary key, as much as a view of the host with the same condition.
- **SQL as text costs 20 to 55 µs more,** because the names, the columns and the condition are bound each time. Prepared statements avoid it.
- **A written row costs 2 to 10 µs more,** for the check of the old and the new row.
- **A view with a condition costs a commit as much as the same view of the host,** durable or in memory.
- **An event of a slot costs about 5 µs more** with a user, for comparing the rights and copying the batch.

**Many users,** each with 20 rights with a condition, in ms. Median of three runs:

| Users | Rights | All rights at once | Open | One `GRANT` | The same with a materialized view of each user | `SELECT` by primary key, prepared | The same as text |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 20 | 4.0 | 7.4 | 1.15 | 1.19 | 0.0056 | 0.120 |
| 10 | 200 | 5.9 | 11.4 | 1.22 | 1.27 | 0.0059 | 0.128 |
| 100 | 2,000 | 28.4 | 27.5 | 1.98 | 2.10 | 0.0051 | 0.119 |

**The number of users does not matter for reading.** The rights are read once when the database opens and looked up by key afterwards. Nothing here is slow enough to need a target, so none is set.

## 25. U8 — Search for ways around the checks

### Methods that take SQL, a name or an ID

| Methods | Who may call them |
| --- | --- |
| `SqlSession`: `execute`, `execute_params`, `execute_batch`, `execute_stream`, `execute_stream_params`, `execute_stream_params_with_token`, `prepare`, `prepare_unoptimized` | A user. The SQL is bound with its rights. |
| `SqlSession`: `execute_prepared`, `execute_prepared_stream`, `execute_prepared_stream_with_token` | A user, if the statement was prepared for it with the current rights and in the same database |
| `SqlSession`: `ingest_target`, `apply_zset`, `check_zset` | A user. The target has its rights. |
| `DatabaseSource::with_user` | The host for a user. The slot has the rights, and each event compares them. |
| `Database`: `restrict_scope`, `slot_rights` | The host for a user |
| `SqlSession`: `set_user`, `db`, `set_setting`, `setting`, `settings`, `last_exec_stats`, `last_original_error`, `set_view_boundaries` | The host |
| `Database`, tables and indexes: `create_table`, `create_table_with_indexes`, `alter_table_add_column`, `rename_table`, `drop_table`, `truncate_table`, `truncate_tables`, `table_id`, `table_schema`, `table_schema_version`, `table_exists`, `list_tables`, `create_index`, `drop_index`, `index_exists`, `index_by_name`, `index_def`, `list_indexes`, `all_indexes`, `vacuum`, `sweep_hints`, `split_table_morsels` | The host |
| `Database`, views: `create_materialized_view`, `create_in_memory_view`, `get_view`, `list_views`, `drop_view`, `checkpoint_view`, `view_checkpoint_commit_ts`, `view_memory_stats`, `view_applied_commit_ts`, `wait_for_view_commit_ts`, `set_view_ttl`, `view_ttl`, `advance_view_event_time`, `view_event_time` | The host |
| `Database`, changes: `open_cdc_reader`, `open_view_cdc_reader`, `open_view_cdc_reader_with_snapshot`, `create_cdc_slot`, `create_cdc_slot_with_snapshot`, `create_view_cdc_slot`, `create_view_cdc_slot_with_snapshot`, `create_filtered_view_cdc_slot_with_snapshot`, `complete_cdc_bootstrap`, `open_cdc_slot`, `drop_cdc_slot`, `list_cdc_slots`, `view_cdc_stats`, `set_cdc_config`, `update_cdc_config`, `set_table_cdc_retention`, `set_view_cdc_retention` | The host |
| `Database`, ingestion and copies: `ingest_target`, `open_ingest_stream`, `drop_ingest_stream`, `create_subscription`, `attach_subscription`, `drop_subscription`, `wait_for_source_commit`, `DatabaseSource::new` | The host |
| `Database::change_rights` | The host. In a session with a user, the same statements are refused. |
| `Transaction` and `OwnedTransaction`: everything, also `apply_zset` | The host |
| `MaterializedView`, `IngestStream`, `Subscription`: everything | The host |
| `sql::binder::parse_and_bind`, `sql::executor::execute_plan` and `execute_plan_stream`, `sql::views::explain_dbsp_query` | The host. They bind and run without a user. |

The [Rust API](../docs/RUST_API.md#what-an-app-may-reach) contains a short form of this table.

### Findings

| Finding | Repair | Regression test |
| --- | --- | --- |
| **Batches contained text of hidden rows.** A filter over a materialized view does not copy text, so the batches of `execute_stream` referred to buffers that also held rows that the user cannot read. No value showed them, but a host that passes buffers on as a whole, as shared memory or Arrow IPC, would have given them to the app. The same applied to numbers behind a `NULL` in events of a subscription, such as those that `NULLIF` in a view hides. | Users get copies with nothing but their rows | `batches_of_a_user_have_no_bytes_of_hidden_rows`, `events_have_no_bytes_of_hidden_rows`, `a_detached_batch_has_no_bytes_of_other_rows_or_behind_nulls` |
| **The snapshot of a slot with a predicate could do so too,** if the predicate was true for a whole batch. This concerns hosts that read a slot themselves. | Such a batch is copied as well | `events_have_no_bytes_of_hidden_rows` |
| **An ingest target worked in another database, and after a reopen.** It knows its user and the version of the rights, but versions started at 1 in each database. A host that kept a target could apply a delta with rights that were no longer valid. | No two rights in a process have the same version | `a_target_does_not_outlive_its_database` |

All three need a host that keeps a target or passes whole buffers on. With SQL or Z-sets alone, no way around the checks was found:

| Tried | Result |
| --- | --- |
| Eight conditions that are `NULL` for hidden rows, with 64 statements each that could fail for a hidden value, optimized and not | No error or row differs from a database without that value |
| 100 statements about names, columns, indexes, views and metadata, in a database with hidden relations and one without | Same results |
| About 85 extreme statements: deep nesting, huge literals and numbers, long lists, recursion without end | An error or a result each time, no crash |

These were probes and are not part of the test suite. The comparison covers their cases with random statements.

### What stays as it is

- **Writing can make rows readable.** If an app may write a column that the filter of a view checks, and may read the view, it can bring other rows into the view. The comparison of two databases came across this, see the random tests below. Each right alone is respected, and the documentation now says so.
- **A view with `REFRESH SYNC` of an app can make commits of the host fail,** if its expression fails for a new row. This follows from running in the commit. Only `CREATE VIEW` allows it, and the documentation now says so.
- **`COMMIT` and `ROLLBACK` of an app end a transaction of the host.** UP-8 allows both statements.
- **An app with `CREATE TABLE` can take a name before the host does.** The host should create its tables first.
- **In-memory views share one budget.** One app can use it up.

## 26. U8 — Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | No warnings |
| `cargo test --locked --all-targets`, 50 binaries, four at a time | 1,609 passed, 2 failed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests` | 28 passed |
| The example with two users, as printed in the documentation | Runs |

An earlier run of the suite, before the last changes of tests, passed with 1,611 tests. **Neither failure is about a wrong row.** Both tests need something to happen often enough, which it did not under load:

- `no_subscription_delivers_a_row_after_its_right_was_revoked` (from U7) had seen 10 changed rows and wants 11. Its rights now stay ten times as long once the first 240 changes were not enough. It then passed three times next to 16 busy processes.
- `readers_never_see_an_evicted_view_as_empty` in `in_memory_view_tests.rs` has nothing to do with rights. Its readers had 20 ms to find an evicted view, and need up to 70 ms under load. The test now waits for them.

After that correction, the debug concurrency suite failed once and passed once with all 28 tests. **The failure was in `ordinary_view_ddl_races_other_ddl_reads_and_commits`,** which has nothing to do with rights either. Its table grows as long as the test runs. Under load it became too large for an in-memory view of 64 MiB, and `CREATE MATERIALIZED VIEW` failed with `ViewMemoryExceeded`. This happened again in one of four suites that ran in pairs, and never in 39 runs of this test without the others. The test now keeps at most 200 batches in its table. It also took more than 100 s under load, because `DROP TABLE` is refused while a transaction is open, and one almost always was. Its other threads now pause after five refusals.

`b0aeb63` contains a new unit test with a wrong column number, `a_detached_batch_has_no_bytes_of_other_rows_or_behind_nulls`. It fails there and is corrected in the commit after it.

### Random tests

All in release mode.

| Test | Seeds | Number | Result |
| --- | --- | --- | --- |
| Comparison of two databases with queries and views | 10001–14000 | 1,000,000: 430,585 with rows, 411,666 without, 157,749 errors, 161,336 views, 61,753 hidden changes | Passed |
| Comparison with Z-sets | 20001–21000 | 100,000 pairs: 28,753 applied, 171,247 errors | Passed |
| Comparison with writes | 20001–21000 | 100,000 pairs of statements: 90,732 done, 109,268 errors, 23,567 pairs with changes | Four worlds failed, passed after correcting the test |
| SQL and the Z-set that says the same | 20001–21000 | 99,800: 17,618 applied, 82,182 refused by both | Passed |

**The four failures (seeds 20224, 20254, 20460 and 20482) were errors of the test:**

- **Two had made rows readable** by writing a column that the filter of a view checks, see above. The rows had different values in the two databases, as intended for hidden ones. The host now reads after every statement what the user may read, without using any right. Once that differs, the comparison of this pair ends. It happened in 450 of 300,000 comparisons, and the result of the statement itself is still compared.
- **Two had set a hidden value to `NULL`** that already was `NULL` in one of the databases. The test took this for a missing change.

The corrected test still finds a lifted condition for writes and an optimizer that moves every condition across a boundary.

### Removed protections

Each was removed in a separate copy of the code, and at least one test failed for each: the copy of a batch in a stream, in the snapshot and in later events of a source with a user, in the snapshot of a slot of the host, and the versions of the rights. The copy in the snapshot went unnoticed at first, because `select_from_snapshot` had already copied the batches of the test. The test has a condition now that keeps a part of a batch.

## 27. U8 — Open points

- **Batches of a slot that the host reads itself** can still have numbers behind a `NULL`. The host has to call `ExecBatch::detached` before it writes their buffers out.
- **Times, counters and memory are not hidden,** and there are no limits for time, memory or storage per user (§13).
- **One line of defence.** The boundary is inside one process. Data that a hostile app must never see belongs in another database.
