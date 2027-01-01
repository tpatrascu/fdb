# Audit report: `f4abab1`

**Plan a prepared statement again when an index comes or goes (FI-52)**

- **Target:** `f4abab1fbff527d0d5d10fb015fd3d712134de03` (2026-12-30 20:02:54 +0200), range `f4abab1^..f4abab1`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step B2, `specs/frt_improvements_9.md` FI-52
- **Method:** read-only audit by one reviewer per slice, and a second one that did not know the first report. Both results are merged here. Every finding below was then checked again in the code by the orchestrator, and F-001 to F-003 were reproduced in a copy outside the repository
- **Audited at:** `72bf819`, and again at `d20b9b8` and `718c51b`. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The wrong result of `SELECT DISTINCT` after its unique index was dropped is gone, and planning again is sound for queries, changes of rows and streams: locks, waiting threads, rights and old transactions were traced without a defect. But `CREATE TABLE ... AS` is now also started again **after** it has created its table. With `IF NOT EXISTS` it then reports success, and the new table is empty. This was reproduced at `72bf819`. Two smaller gaps came up in the second review: changes of rows through a view do not follow new indexes, and an old transaction can plan again at each execution.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 3 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:prepared-replan` | `docs/ERRORS.md` (+3/-3), `docs/INDEXES.md` (+2/-2), `docs/RUST_API.md` (+1/-1), `docs/SQL.md` (+4/-3), `docs/SQL_INTERNALS.md` (+15/-4), `plans/implementation_order.md` (+1/-1), `plans/statistics_results.md` (+26/-0), `specs/frt_improvements_9.md` (+1/-1), `specs/statistics.md` (+1/-1), `src/btree/mod.rs` (+10/-2), `src/db/catalog.rs` (+16/-9), `src/db/index_build.rs` (+1/-1), `src/db/mod.rs` (+7/-0), `src/db/statistics.rs` (+57/-0), `src/db/tests/index_build.rs` (+61/-5), `src/sql/executor.rs` (+92/-40), `src/sql/mod.rs` (+77/-36), `src/sql/prepared.rs` (+257/-8), `src/sql/statement_plan.rs` (+60/-3), `src/sql/stats.rs` (+20/-5), `src/sql/temp_store.rs` (+53/-38), `tests/concurrency_tests.rs` (+111/-0), `tests/graph_sql_tests.rs` (+1/-4), `tests/prepared_statement_tests.rs` (+277/-0), `tests/sql_index_tests.rs` (+20/-10) | R-01 to R-10 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | `index_epoch` goes up under the lock of the list of indexes, wherever an index comes or goes | `sub:prepared-replan` | Met | `src/db/statistics.rs:28`, used at `src/db/catalog.rs:584,620` and `src/db/index_build.rs:562`; `src/sql/temp_store.rs:92,442,453,508,515` | - |
| R-02 | A plan remembers its tables with `index_epoch` and indexes from before planning | `sub:prepared-replan` | Partial | `src/db/catalog.rs:662-682`, `src/sql/stats.rs:60-86`, `src/sql/mod.rs:419`. Not for changes through a view and in triggers | F-002 |
| R-03 | Each execution first checks everything but indexes, with the same errors, then the numbers | `sub:prepared-replan` | Met | `src/sql/prepared.rs:138-149` | - |
| R-04 | Other threads go on with the old plan, or wait if an index is gone; a failed planning is handled as specified | `sub:prepared-replan` | Met | `src/sql/prepared.rs:151-182`. The branch for a failure is not tested | F-004 |
| R-05 | A new plan must have the same meaning before it replaces the old one | `sub:prepared-replan` | Met | `src/sql/prepared.rs:208`, `src/sql/statement_plan.rs:133`. Not tested | F-004 |
| R-06 | A transaction older than a unique index plans for itself and does not store the plan | `sub:prepared-replan` | Met | `src/sql/prepared.rs:139-142,185`, but it also plans again when its plan is still right | F-003 |
| R-07 | A drop between comparison and snapshot starts the execution again, with nothing executed yet | `sub:prepared-replan` | Broken | Right for queries, changes of rows and streams, wrong for `CREATE TABLE ... AS` | F-001 |
| R-08 | Streams keep their plan and check the same stamps as before | `sub:prepared-replan` | Met | `stamps_of` in `src/sql/mod.rs`, `src/sql/executor.rs:487` | - |
| R-09 | No statement relies on a unique index that is gone | `sub:prepared-replan` | Met | Only the removal of `DISTINCT` depends on it (`crates/fdb-query/src/sql/opt/rewrite.rs:1758`), and all plans that can contain it are compared | - |
| R-10 | The seven tests of B2 | `sub:prepared-replan` | Partial | All cases exist, two under other names (`tests/sql_index_tests.rs:1195`, `src/db/tests/index_build.rs:632`) | F-004 |

## 4. Canonical findings

### F-001: `CREATE TABLE ... AS` and `SELECT ... INTO` start again after they have created their table, and can report success with an empty one

- **Severity / Confidence / Category:** Critical / Confirmed, reproduced at `72bf819` / bug
- **Slice / Req ID:** `sub:prepared-replan` / R-07
- **Location:** `src/sql/executor.rs:1131`
- **Issue and failure scenario:** A session runs `CREATE TABLE IF NOT EXISTS copy AS SELECT ... FROM src`. While its query runs, another session drops any index of `src`, also one that the plan does not use.
  - With `IF NOT EXISTS`, the statement **returns success, and `copy` is empty**. Nobody notices that the rows are missing.
  - Without it, the statement fails with `TableAlreadyExists`, and an empty table stays behind.
  - Plain `execute` is affected too, because it also prepares the statement. If `src` itself is dropped at that moment, the statement fails and the empty table stays (traced, not reproduced).
  - Any time while the query runs is enough, which can be long for a large table. Another session may drop an index meanwhile, because readers do not block that.
  - The rows of `src` are not harmed. The first version of this report said High and that the time is short, which was wrong. A statement that reports success and loses its rows is loss of data.
- **Evidence:** 
  1. The query is finished, and `create_permanent_table` has created the table (`:1129`).
  2. To insert the rows, `begin_session_txn(db, temp, execution)?` is called a second time (`:1131`). `has_lost_index` is true, so it sets `outdated` and returns an error (`:609`). The `?` leaves before `drop_unfinished_table` can run.
  3. `execute_prepared_inner` sees `outdated` and runs the whole statement again (`src/sql/mod.rs:602-608`).
  4. The second run finds the table (`:1077`): success with `IF NOT EXISTS`, otherwise `TableAlreadyExists`.
  5. Before this commit, the second begin could not fail. The comment of `Execution::outdated` says "nothing has been executed", which is not true here.

  **Reproduction:** a hook at the first snapshot sets a second hook, which drops the index at the second snapshot. The source has 2 rows. Results: `Ok(CommandOk { tag: "CREATE TABLE" })` with `COUNT(*) = 0`, and `Err(TableAlreadyExists("copy"))` with `COUNT(*) = 0`.
- **Fix and regression test:** begin the second transaction without the comparison, for example with empty `reads`. The rows are already there, so the indexes of the source do not matter anymore. Also call `drop_unfinished_table` if this begin fails. Test: the reproduction above in `src/db/tests/index_build.rs`, with and without `IF NOT EXISTS`, expecting both rows, also after opening the database again. At HEAD: same line, with the loop at `src/sql/mod.rs:613-626`.

### F-002: `UPDATE` and `DELETE` through a view, or in a trigger, never use a new index if the table had none before

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `d20b9b8` / missing-req
- **Slice / Req ID:** `sub:prepared-replan` / R-02
- **Location:** `src/sql/statement_plan.rs:1575`, `src/sql/statement/view_dml.rs:298`, `src/sql/statement/trigger.rs:336`
- **Issue and failure scenario:** Table `t` has no index, and `plain` is `SELECT id, v FROM t`. A program prepares `UPDATE plain SET v = $1 WHERE id = $2`, and later somebody creates an index on `t (id)`. Each execution still reads the whole table, until the statement is prepared again. The documentation says that the statement is planned again (`docs/SQL.md:1192`). The same is true for a trigger on `INSERT` that updates another table, where the whole table is read for each new row (traced, not reproduced).
- **Evidence:** 
  1. The table is bound with `Database` or `SessionCatalog::permanent`, which do not record what was asked.
  2. `build_mapped_scan_for_dml` only asks the recording catalog if `rel.indexes` is not empty.
  3. So the plan has no `reads`, and `is_current` is always true (`src/sql/prepared.rs:143-149`).
  4. **Reproduced** with 20,000 rows: after `CREATE INDEX`, the plan of the direct `UPDATE` uses the index. The one through the view that was prepared before does not, and the same statement prepared afterwards does.
- **Fix and regression test:** always ask the recording catalog for the indexes of the table in `build_mapped_scan_for_dml`. Test: a view and a trigger in `a_statement_uses_a_new_index_and_goes_on_without_a_dropped_one`. At HEAD (`718c51b`): applies, `view_dml.rs:298`, `trigger.rs:336`.

### F-003: An old transaction plans a statement again at each execution after a new index

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `d20b9b8` / perf
- **Slice / Req ID:** `sub:prepared-replan` / R-06
- **Location:** `src/sql/prepared.rs:164-189`
- **Issue and failure scenario:** A session has a prepared statement and begins a transaction. Others commit something, create a unique index on **any** table, and an ordinary index on a table of the statement. From then on, each execution in the transaction plans again and throws the plan away, until the transaction ends. Before this commit, the old plan simply went on. The documentation only says this for plans that may rely on the new index.
- **Evidence:** 
  1. The plan is older than the unique index, so the branch at `:139` does not apply.
  2. `index_epoch` has changed, so `plan_again` runs (`:170`).
  3. `is_in_snapshot_before(db.unique_from())` is true, so the plan is not stored (`:185`), and the new number is not remembered either. `unique_from` is one number for all tables.
  4. **Reproduced:** 100 executions of a read by key in such a transaction made 100 plans, and none after `COMMIT`. On average, one took 12.4 instead of 2.2 ms (debug build on a busy machine).
- **Fix and regression test:** if no index is missing and the transaction is older than `db.unique_from()`, go on with the old plan. At HEAD there is such a rule for changed data (`only_data && is_old`), but not for a new index. Test: count the plans of 100 executions in such a transaction.

### F-004: No test reaches the comparison of the meaning, or a planning that fails

- **Severity / Confidence / Category:** Medium / Confirmed by reading the tests / test-gap
- **Slice / Req ID:** `sub:prepared-replan` / R-04, R-05, R-10
- **Location:** `tests/prepared_statement_tests.rs:183-251`
- **Issue and failure scenario:** If `depends_on_same` always returned true, no test of this commit should fail. Then a column that is added between the check and the planning could change the result of `SELECT *`, or a plan made with other rights could be stored.
- **Evidence:** 
  - `errors_for_other_changes_stay` makes both changes before it executes. So `validate_prepared` (`src/sql/prepared.rs:138`) already returns the error, and `plan_again` is never called.
  - No test makes planning fail while all indexes are still there (`prepared.rs:173-181`), so nothing shows that it is not tried again each time.
  - `DROP INDEX` together with a new trigger is left out with `continue`.
  - The hook before the snapshot is only tried with `SELECT`, `INSERT ... SELECT` and a stream (`src/db/tests/index_build.rs:696-735`). Those are three of nine places that begin a transaction, and F-001 is in another one.
- **Fix and regression test:** add a hook for tests before `plan_again`. Use it to add a column, take a right away, replace a view and create a trigger. Check the exact error, and that the stored plan is the old one. For a failed planning, count how often two executions plan. At HEAD: `tests/prepared_statement_tests.rs:183`, `src/sql/prepared.rs:438`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:prepared-replan`

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:prepared-replan`
- F-003 (Medium), `sub:prepared-replan`
- F-004 (Medium), `sub:prepared-replan`

## 6. High-leverage adversarial and differential tests to add

- `CREATE TABLE ... AS` with an index or the table dropped at each of its two snapshots (F-001).
- Changes of tables and rights between the comparison and the planning, for whole results and for streams (F-004).
- Random `CREATE INDEX`, `DROP INDEX`, `TRUNCATE` and inserts of duplicates. After each step, a statement that is kept returns the same as a new one and as `prepare_unoptimized`: `DISTINCT` in a subquery, `INSERT ... SELECT`, `MERGE`, `UPDATE` through a view, and a trigger.
- All kinds of statements, with a `DROP INDEX` at each begin of a transaction. Compare with the result without indexes (F-001).
- Create and drop indexes at random. After each step, compare the plan of each prepared statement with that of a new one, also for views and triggers (F-002).
- Drop an index after the snapshot but before it is opened, for an `UPDATE` with and without `BEGIN`. Each row changes exactly once.
- A temporary table: `BEGIN`, `TRUNCATE`, `DROP INDEX`, duplicates, execute, `ROLLBACK`, execute.

## 7. Validation results and unverified areas

Checks at `72bf819`, in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 90 test programs, debug build | 2,167 passed, 0 failed, 14 ignored |

- The unit tests of `fdb` ran in two parts, because the first run ended at a time limit of the audit (25 minutes) after 350 tests. The other 211 ran after it.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- `concurrency_tests` in release mode, which the plan asks for after B2. The debug build ran as part of the suite.
- The cost of a read by key that `plans/statistics_results.md` reports.
- Whether a real statement can fail to plan only because of a new index.
- Whether a write through a view or a trigger can turn a missing index into another error before `note_dropped_index` sees it.
