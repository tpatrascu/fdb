# Remediation progress

Baseline is `a5dea2de618fd5c1369a33ed202fe15f912cdf54` on `main` tracking `origin/main`. The seven original audit files in `review/` were untracked. An existing detached review worktree was present and left in place. Workstream checkouts are under `/tmp/fdb-remediation.RqmmiEhj/`.

| ID | Severity | Status | Owner | Dependencies | Modified files / implementation | Verification / remaining concerns |
|---|---|---|---|---|---|---|
| 1 | High | VERIFIED | Storage | 2 at SQL entry | `storage/buffer_pool.rs`, `btree/mod.rs` | Pin preflight covers each page and overflow chain before logging or reclaiming. Direct pin and page reuse regressions pass. |
| 2 | High | VERIFIED | Storage | 1 | `db.rs`, `concurrency_tests.rs` | Exclusive drop admission and shared standalone scan gates. Active reader, concurrent admission, and retained Arrow batch regressions pass. |
| 3 | High | VERIFIED | Numeric | 11 related | `sql/{expr,types}.rs`, `sql_numeric_tests.rs` | Mixed type scans and live view filters pass. |
| 4 | High | VERIFIED | Transactions | — | `db.rs`, `sql/executor.rs`, `sql_transaction_tests.rs` | Partial DML cannot commit. Rollback, unaffected writers, and reopen pass. |
| 5 | High | VERIFIED | Numeric | — | `sql/types.rs`, `sql_numeric_tests.rs` | Gregorian leap days, invalid dates, and epoch range pass. |
| 6 | High | VERIFIED | Prepared plans | — | `dbsp/view.rs`, `sql/{binder,planner,executor,mod,views}.rs`, `sql_transaction_tests.rs` | Drop and both same-shape and changed-shape replacement invalidate. Commit updates and live reads pass. |
| 7 | Medium | VERIFIED | Query | — | `sql/binder.rs`, `sql_query_tests.rs` | Right-side wildcard, system column, and expression nullability pass. |
| 8 | Medium | VERIFIED | Numeric | 3 | `sql/{join,types,expr}.rs`, `sql_numeric_tests.rs` | Runtime numeric keys, mixed types, and unmatched LEFT rows pass. |
| 9 | Medium | VERIFIED | Numeric | — | `sql/expr.rs`, `sql_numeric_tests.rs` | Signed Unicode windows and length errors pass. |
| 10 | Medium | VERIFIED | Query | — | `sql/executor.rs`, `sql_query_tests.rs` | Exact signed cancellation, unsigned, floating, and NULL cases pass. |
| 11 | Medium | VERIFIED | Numeric | — | `sql/types.rs`, `sql_numeric_tests.rs` | Checked limits, truncation, and nonfinite errors pass. |
| 12 | Medium | VERIFIED | Query | — | `sql/binder.rs`, `bin/fdb-sql.rs`, `sql_query_tests.rs` | Nested comments, quoted delimiters, and CLI input pass. |
| 13 | Low | VERIFIED | Query | — | `sql/{binder,planner}.rs`, `sql_query_tests.rs` | Hidden grouped sort expressions, aliases, DISTINCT and INSERT SELECT pass. |
| NEW-01 | High | VERIFIED | Numeric | 3 | `sql/executor.rs`, `sql_numeric_tests.rs` | Numeric point and range filters, updates and deletes pass. |
| NEW-02 | High | VERIFIED | Numeric | 3 | `exec/mod.rs`, `sql_numeric_tests.rs` | Kleene NULL handling in scans and live filters passes. |
| NEW-03 | High | VERIFIED | Storage | 1, 2 | `db.rs`, `storage/disk.rs`, `wal/{record,recovery}.rs`, recovery tests | Atomic DropTable WAL and replayable free-list repair. Torn frame, page reuse, schema ID watermark and second-crash regressions pass. |
| NEW-04 | Medium | VERIFIED | Query | 10 | `dbsp/operator.rs`, `sql_query_tests.rs` | Weighted cancellation, UInt64, retraction, and wide exact sum pass. |
| NEW-05 | High | VERIFIED | Prepared plans | 6 | `db.rs`, `dbsp/view.rs`, `sql/{planner,views}.rs` | New and prepared reads after ALTER agree; join positions and retractions pass. |
| NEW-06 | High | VERIFIED | Prepared plans | 3, 8 | `dbsp/{view,zset}.rs`, `sql/views.rs` | Live numeric equi-join matches ordinary SQL before and after deltas, and unsupported projection is rejected. |
| NEW-07 | Medium | VERIFIED | Query | — | `dbsp/operator.rs`, `sql/views.rs`, `db.rs` | CountNonNull preserves weighted NULL behavior. Seed and retraction regression passes. |
| NEW-08 | High | VERIFIED | Query | NEW-07 | `dbsp/{operator,view}.rs`, `db.rs` | Affected scalar group outputs validated while holding view guards before base commit. Overflow rejection, cancellation and reopen regressions pass. |
| NEW-09 | High | VERIFIED | Prepared plans | 6 | `sql/{mod,planner}.rs`, `sql_transaction_tests.rs` | Handle identity allows same-database sessions and rejects writes against another database with matching table IDs. |

Baseline gates and per-batch decisions are recorded in [the log](REMEDIATION_LOG.md).


## Integrated workspace

The numeric, query and storage worktrees have been integrated into the primary working tree on `main`. Their changes remain uncommitted. A separate agent compared the final worktrees against the primary working tree and found all workstream changes present, with the shared registration, planner and executor contracts preserved. All 64 debug tests, the build and type check pass. Clippy completes with baseline warnings. The full formatting check retains pre-existing differences, while the SQL, CLI and newly added SQL test files pass scoped formatting.

The integration report records compatibility changes and the scope of independent verification. All four release concurrency tests passed on the integrated tree.

## Final-review findings

| ID | Severity | Status | Owner | Dependencies | Modified files | Implementation and evidence |
|---|---|---|---|---|---|---|
| NEW-10 | Medium | VERIFIED | Primary, reviewed by final_contracts | Existing table stamp validation | `sql/binder.rs`, `sql/planner.rs`, `tests/sql_transaction_tests.rs` | Bound ALTER includes target schema version. Regression reproduced the missing invalidation before the fix. All 24 targeted SQL tests, type check and Clippy passed. Fresh reviewer confirmed the version stamp and regression coverage. |


## Independent final review

Four fresh reviewers assessed storage/recovery, numeric expressions and optimizations, SQL binding and transaction contracts, and live aggregate/view publication sequentially. Review found NEW-10, which the primary agent fixed and its original reviewer then independently confirmed. All 13 original findings and NEW-01 through NEW-10 have documented dispositions and regression evidence. The final debug suite passed all 65 tests. Build, type check, Clippy, scoped SQL formatting and diff checks passed, with the baseline Clippy warnings retained. All four final release concurrency tests passed. Remediation and independent final review are complete for the audited scope.

## Group commit audit

See the [current progress for 6424f75](6424f75/REMEDIATION_PROGRESS.md).

## Hint sweeper supplemental audit

The active backlog and per-finding status are in [the hint sweeper progress ledger](95cd019/REMEDIATION_PROGRESS.md).

## Phase 1 scan audit at 0c0aaa4

See the [current Phase 1 finding ledger](0c0aaa4/REMEDIATION_PROGRESS.md) and [serial plan](0c0aaa4/REMEDIATION_PLAN.md) for active ownership, verification status, and remaining work.
