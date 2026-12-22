# Non-materialized views — implementation results

- **Snapshot** — 2026-12-22, working tree based on `aa87325`
- **Scope** — [Read-only ordinary views](../specs/non_materialized_views.md)
- **Plan** — [Implementation phases N1–N6](non_materialized_views_plan.md)

**Current status.** The working tree implements phases N1–N6: ordinary view
creation, reads, inspection, dependency protection and durable removal. The
[write specification](../specs/update_views.md) covers automatic updates, check
options and triggers in later milestones.

## 1. Progress by phase

| Phase | State | Evidence |
| --- | --- | --- |
| N1 — V1 catalog | Implemented | [Catalog codec and tests](../src/page/meta.rs) store ordinary definitions separately and share durable view IDs. Decoder tests cover duplicate names and references to later views. |
| N2 — Definition binding | Implemented | [Binder](../src/sql/binder/ordinary.rs) captures direct dependencies, checks output metadata and rejects invalid definitions. The regression suite covers parameters, volatile expressions, system columns, aliases and untyped nulls. |
| N3 — DDL and recovery | Implemented | [Database operations](../src/db/ordinary_views.rs) publish catalog images through the existing WAL path. Reopen tests passed with a checkpoint and a pre-checkpoint copy. |
| N4 — Reads | Implemented | [Scope resolution](../src/sql/binder/scope.rs) expands ordinary views as derived queries. Tests cover nested views, repeated references, snapshots, rollback, temporary shadowing and DML sources. |
| N5 — Plans and inspection | Implemented | [Planner](../src/sql/planner.rs), [session](../src/sql/mod.rs) and [executor](../src/sql/executor.rs) track view identities and caller-visible names. Prepared and streaming invalidation tests passed. |
| N6 — Acceptance | Complete | All five acceptance groups of the specification have automated tests (§2). |

**Compatibility.** `DROP VIEW` now applies only to ordinary views. DBSP views
require `DROP MATERIALIZED VIEW`. The [V1 catalog layout](../docs/STORAGE_FORMAT.md)
changed in place. Databases written with the previous layout require recreation.
Ordinary views are read-only and add no materialized state or CDC subscription.

## 2. Automated checks

All results are for one source state, the working tree based on `aa87325`.
The test databases used local ext4 storage under `/var/tmp`. The debug test
binaries were built with `--all-targets --no-run` and then run four at a time.

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` | 1,319 passed, 2 failed, 6 ignored across 35 test binaries. Both failures depend on timing and passed when rerun, see below |
| `cargo test --locked --release --test concurrency_tests` | 20 passed, 0 failed. The new DDL race test passed another 8 of 8 runs. |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | Passed without warnings |

No single run of the full suite was free of failures. Three existing tests
failed once each while other tests or a release build shared the machine. Every
test passed in at least one run of this source state.

| Test | Finding |
| --- | --- |
| `one_delta_larger_than_the_queue_is_replayed_async` | Missed its fixed deadline in the full run. Passed 3 of 3 alone and in a rerun of the library tests. |
| `readers_never_see_an_evicted_view_as_empty` | No reader ran in a 20 ms window. Passed 3 of 3 alone and in a rerun of its suite. |
| `drop_wins_over_a_checkpoint_in_progress` | Failed in the library rerun. With six copies at once it failed 7 of 60 runs here and 4 of 90 on an unmodified `aa87325`, so it predates this work. The directory of a dropped materialized view can still exist when the drop returns. |

The six ignored cases are four timing tests, a seeded stress test and a
crash-test child invoked by its parent.

### Feature regressions

| Test | Observed behavior |
| --- | --- |
| [`ordinary_views_require_distinct_names_and_older_dependencies`](../src/page/meta.rs) | A two-view catalog round-trips. A cycle through a later ID and duplicate names are rejected. |
| [`ordinary_views_expand_in_the_callers_snapshot`](../tests/sql_tests.rs) | The transaction saw its own edit and retained its snapshot across another session's commit. The sum was 9 inside the transaction and 15 after rollback. A stream failed on its next batch after drop and recreation. No DBSP registration or CDC pin appeared. |
| [`ordinary_views_protect_dependencies_and_keep_saved_names_private`](../tests/sql_tests.rs) | Wrong-kind drops, dependency violations and direct writes failed. A temporary shadow invalidated directly bound statements while a nested stored reference continued to read the permanent row. |
| [`ordinary_view_definitions_survive_wal_replay_and_checkpoint`](../tests/view_recovery_tests.rs) | A quoted name, a Unicode string containing a semicolon, aliases and a frozen star survived both recovery paths. Oversized DDL and a dropped view left no entry. Subsequent base inserts remained visible. |
| [`damaged_ordinary_view_records_are_refused`](../src/page/meta.rs) | Bad IDs, names, dependency lists, counts and nullability tags, and every truncation of a record, fail to decode. |
| [`ordinary_views_return_the_rows_of_their_defining_queries`](../tests/sql_tests.rs) | 17 query shapes return the same bag as their definition, once and twice in a statement. Covers an outer filter over a limit, a join with a materialized view, caller parameters, base index selection and the ban on materialized definitions through SQL and Rust. |
| [`ordinary_views_are_dml_sources_but_never_targets`](../tests/sql_tests.rs) | Four DML forms read a view. Sixteen statements that target one fail with `Error::SqlPlan` naming a view, and leave the rows alone. A temporary table of the same name is a normal target. |
| [`ordinary_view_expansion_is_bounded_in_depth_and_count`](../tests/sql_tests.rs) | 32 levels and 256 occurrences work. One more of either fails before an `INSERT` writes. |
| [`a_chain_of_deeply_nested_ordinary_views_does_not_overflow_the_stack`](../tests/sql_tests.rs) | 32 views with up to 40 nested levels each bind, run and reopen. Statements run on a 2 MiB stack. |
| [`cancelling_an_ordinary_view_stream_releases_its_snapshot`](../tests/sql_tests.rs) | Cancelling an open stream releases its transaction and memory. |
| [`ordinary_views_survive_unrelated_catalog_changes_and_never_reuse_an_id`](../tests/view_recovery_tests.rs) | Definitions are unchanged after recovery from a crash copy following each of 12 unrelated statements. A dropped highest ID stays retired after WAL replay. |
| [`a_damaged_ordinary_view_fails_open_without_running_its_text`](../tests/view_recovery_tests.rs) | 14 kinds of damage, including stored DML and DDL, fail open. Restoring the definition gives back the original rows. |
| [`ordinary_view_ddl_races_other_ddl_reads_and_commits`](../tests/concurrency_tests.rs) | Two views, a table and a materialized view compete for one name alongside dependent views, readers, commits and checkpoints. A name never has two owners. The catalog is the same after reopen. |

A CLI check initially found that an empty quoted name could be written but
would fail catalog validation on reopen. The binder now rejects it before
publication. The recovery regression includes this case, and the CLI reopened
the database successfully after the rejected statement.

## 3. Manual SQL checks

These observations came from `fdb-sql` using fresh local databases. They are
separate from the automated counts in §2.

| Scenario | Result |
| --- | --- |
| Three examples from the specification | The aggregate changed from 12 to 16 and back to 12 on rollback. The join retained `id, label, other_id` after two column additions. The temporary relation returned 99 while both stored reads returned 7. |
| Filtered view with a primary-key lookup | `EXPLAIN` selected `stock_pkey` and retained both the caller's key test and the saved quantity filter. |
| Query boundary and mixed reads | Filtering for `x > 2` outside the first two ordered values of 1, 2, 3 returned zero rows. Joining that view to a materialized view returned the pairs (1, 1) and (2, 2). |
| Additional query shapes | A windowed view joined to its source, a scalar subquery, an array expression and a recursive CTE referenced twice all returned the expected rows. |
| DML source and target checks | `UPDATE ... FROM`, `DELETE ... USING` and `MERGE ... USING` accepted view sources. A view target failed for `MERGE`, a zero-match delete, `TRUNCATE`, `ALTER TABLE`, `CREATE INDEX` and `VACUUM`. The original two table rows were unchanged. |
| CLI inspection | `.schema` displayed the quoted view `"Some Labels"` with both output aliases. `EXPLAIN DBSP` rejected an ordinary source. |

### Expansion boundaries

- **Depth.** Start with `v1 AS SELECT 1 AS n` and define each successor as
  `SELECT * FROM` its predecessor. Reading `v32` returned 1. Creating `v33`
  failed with `ordinary view expansion limit exceeded`.
- **Occurrences.** Start with a one-row `r0`. Define each of `r1` through
  `r7` as two references to its predecessor joined by `UNION ALL`. Expanding
  `r7` visits 255 occurrences. A single wrapper `r8` reached 256 and returned
  128 rows. A further wrapper failed at 257. Reopening and counting `r8`
  still returned 128.

## 4. Corrections made during acceptance

- **Wrong-kind diagnostics.** `TRUNCATE`, `ALTER TABLE`, `CREATE INDEX`, `VACUUM`,
  `SHOW INDEXES ON` and `DROP TABLE` reported a view as a missing table. They
  now fail with `Error::SqlPlan` and `'v' is a view, not a table`. `DROP TABLE
  IF EXISTS` on a view also fails, like the other wrong-kind drops.
- **Concurrent DDL.** Dropping a source while a view was being created or read
  could surface an internal ID or a schema corruption error. Creation now
  reports `Error::SqlExec` and binding reports that the view changed.
- **CLI.** `.schema` accepts one quoted name that contains spaces.

## 5. Remaining notes

- Binding a long chain of deeply nested definitions is quadratic, because each
  `CREATE VIEW` expands its sources again. In a debug build, 32 views with 40
  nested `IN` subqueries each took more than a minute to create. The expansion
  limits bound the cost.
- A table dropped by another session between the lookup of its ID and its schema
  still gives `Error::TableIdNotFound`. This applies to every table reference
  and predates ordinary views.
