# Code Review: SQL Engine (commit `281ef10`) + Docs (commit `a5dea2d`)

Scope: the new `src/sql/` module (binder, planner, executor, expr, join, types,
views, mod) and the supporting changes to `src/db.rs`, `src/btree/mod.rs`,
`src/storage/buffer_pool.rs`, `src/mvcc/txn.rs`, `src/dbsp/view.rs` introduced
in commit `281ef106a0d68c5ad135d9a1c1a53b01e2ed7058` ("add sql"), read against
the behavior documented in commit `a5dea2de618fd5c1369a33ed202fe15f912cdf54`
("update docs", notably `docs/SQL.md` and `docs/DBSP_ZSETS.md` §5).

Method: six parallel deep-dive passes, one per subsystem, each required to
quote exact `file:line` evidence, trace a concrete failing scenario, and check
`tests/sql_tests.rs` / `tests/concurrency_tests.rs` / `tests/dbsp_tests.rs` for
why the existing suite doesn't catch it. A sample of the highest-severity
claims (pushdown truncation, pinned-page free, mid-transaction partial-apply,
invalid-date rollover, view prepared-statement staleness) was independently
re-verified by reading the current source directly — all confirmed accurate.
Nothing below was fixed; this is a findings record only.

## Findings by severity

| # | Severity | Area | File | Summary |
|---|----------|------|------|---------|
| 1 | High | Storage / DROP TABLE | `storage/buffer_pool.rs` | `free_page`/`free_overflow_chain` free a **pinned** page on disk while leaving it live in the buffer-pool cache — use-after-free / cross-table page corruption, reachable via `DROP TABLE` racing a concurrent scan. |
| 2 | High | Storage / DROP TABLE | `db.rs` | `drop_table`'s `has_active_txns()` check is a snapshot, not a barrier — `begin_txn`/`begin_owned_txn` only take the same *shared* lock, so a new autocommit read can start scanning the table in the race window right before pages are reclaimed. |
| 3 | High | Predicate pushdown | `sql/expr.rs` + `sql/types.rs` | `try_to_column_predicate` coerces a float literal/param to the column's integer type via a **silently truncating** `as` cast, then uses that as the *sole* filter (no residual re-check) — `WHERE int_col = 3.5` wrongly matches `int_col = 3`. Also corrupts `CREATE MATERIALIZED VIEW ... WHERE` compilation permanently. |
| 4 | High | Transactions | `sql/executor.rs` | Inside an explicit `BEGIN` block, a mid-batch row failure in `INSERT`/`ScanUpdate`/`ScanDelete`/`InsertSelect` leaves earlier rows in the same statement already applied to the open transaction with **no abort** — only the autocommit path has abort-on-error. A later `COMMIT` durably persists a statement that was supposed to fail atomically. |
| 5 | High | Types | `sql/types.rs` | `parse_timestamp_micros` range-checks month/day independently (`1..=12`, `1..=31`) but never validates the day against the actual month/leap-year, so `'2026-02-30'` silently becomes `2026-03-02` instead of erroring. |
| 6 | High | Prepared statements | `sql/mod.rs` + `sql/planner.rs` | `schema_stamps` invalidation is populated only for `BoundSource::Table`, never for `BoundSource::View` — materialized views have no version/generation concept anywhere in the codebase. Dropping and recreating a view with a different shape between `prepare()` and `execute_prepared()` is undetected, contradicting the documented guarantee and risking stale-column-index reads instead of the promised clean error. |
| 7 | Medium | Binder | `sql/binder.rs` | `LEFT JOIN` never widens the outer side's column `nullable` metadata — `ColumnMeta` for a `NOT NULL` column on the right of a `LEFT JOIN` still reports `nullable: false` even though it is NULL-padded at runtime. Currently masked because `CREATE MATERIALIZED VIEW` joins are restricted to `INNER`; becomes a real Arrow-panic risk if that restriction is ever lifted. |
| 8 | Medium | Join execution | `sql/join.rs` + `sql/expr.rs` | `HashJoin` numeric key-type promotion is computed from `BoundExpr::inferred_type()`, which is `None` for `Param` and for `CASE`/`COALESCE`/`NULLIF`/`ABS` wrapping only params — when that happens, promotion silently becomes a no-op and numerically-equal keys of different `Value` variants (e.g. `Int64(7)` vs `UInt64(7)`) fail to match in the hash table. |
| 9 | Medium | Expr / SUBSTRING | `sql/expr.rs` | `SUBSTRING(s, start, length)` clamps a non-positive `start` to `1` *before* computing the window, instead of shrinking `length` by the clamped amount — returns extra trailing characters vs. PostgreSQL semantics. Also silently clamps a negative `length` to `""` instead of erroring. |
| 10 | Medium | Aggregates | `sql/executor.rs` | `AVG` accumulates independently in `f64` rather than reusing the engine's own exact integer `SUM`, so for large `BIGINT` values `AVG(x)` disagrees with `SUM(x)/COUNT(x)` computed from the same engine's exact `SUM`. |
| 11 | Medium | Types / CAST | `sql/types.rs` | Float→integer coercion (`CAST(1e20 AS INT32)`) uses a saturating `as` cast and succeeds silently (`2147483647`), while the integer→integer path in the exact same `match` correctly errors via `try_from` on overflow — inconsistent overflow checking for the same logical operation. |
| 12 | Medium | Parsing | `sql/binder.rs` + `bin/fdb-sql.rs` | The hand-rolled statement splitter (used identically by the REPL buffer and `parse_sql_statements`) has no notion of `/* ... */` block comments — a quote character inside one (e.g. `/* don't */`) desyncs the quote-tracking state machine and can swallow the rest of the input as an "unterminated string." |
| 13 | Low | Binder | `sql/binder.rs` | `ORDER BY` on a grouped aggregate that isn't in the `SELECT` list is wrongly rejected (`ORDER BY SUM(salary)` with only `dept` projected) — valid, unambiguous PostgreSQL is refused even though the binder's own `HAVING` path proves it knows how to bind a fresh aggregate not present in `SELECT`. |

Per-subsystem detail, including quoted code, full traces, and the "checked
and found correct" areas (which were extensive — most of the Halloween
protection, 3-valued NULL logic, RowId pushdown, LIMIT/OFFSET, sort NULL
ordering, and view-delta commit ordering held up under scrutiny) is in:

- [`expr.md`](expr.md) — `src/sql/expr.rs`
- [`binder.md`](binder.md) — `src/sql/binder.rs`
- [`planner_join.md`](planner_join.md) — `src/sql/planner.rs`, `src/sql/join.rs`
- [`executor.md`](executor.md) — `src/sql/executor.rs`
- [`views_storage.md`](views_storage.md) — `src/sql/views.rs`, `src/dbsp/view.rs`, `src/db.rs` (`drop_table`), `src/btree/mod.rs` (`free_table_pages`), `src/storage/buffer_pool.rs`
- [`types_mod.md`](types_mod.md) — `src/sql/types.rs`, `src/sql/mod.rs`, `src/bin/fdb-sql.rs`

## Notable pattern across findings

Four independent subsystems (predicate pushdown, hash-join key promotion,
float→int CAST, and timestamp parsing) share the same root pattern: a
**silent, non-erroring lossy conversion** (`as` cast, or a type-inference
fallback to "no normalization") substitutes for what should be either an
exact operation or a hard error. In every one of these, an adjacent code path
in the *same function* does the equivalent conversion correctly with a
checked/erroring variant, so the inconsistency is local and specific rather
than a wholesale design gap — but it means the engine fails open (wrong
answer, no signal) exactly where it should fail closed (error) or fail
correct (exact arithmetic).

Separately, the two `DROP TABLE` findings (storage) share a root cause: the
new page-reclamation path assumes "no concurrent readers/writers" as a
caller-enforced invariant that nothing in `drop_table` actually establishes —
it's a point-in-time check, not a barrier, and the buffer pool's own
pinned-page skip has no fallback other than freeing the page on disk anyway.
