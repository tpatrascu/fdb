# Audit report: `01d67cf`

**Leave out unused joins in materialized views too (PL-23)**

- **Target:** `01d67cf988ca1210bd58acf289c8e067659b49dc` (2027-01-01 01:19:48 +0200), range `01d67cf^..01d67cf`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 12 (N6, N17), `specs/planner.md` PL-23 and PL-8
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The circuits of views now leave out a `LEFT JOIN` that nobody reads. Indexes play no role in the proof, as the plan asks, and the view still depends on all its tables. There are two defects.

**1. A view can lose rows.** If the right side has a join between text and `TIMESTAMP`, the planner believes that it finds at most one row, although it can find several. The join goes away, and its additional rows with it. This was reproduced.

**2. A database from before can refuse to open.** That happens with a stored `REFRESH ASYNC` view that reads another view only in such an unused join. This was reproduced too.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:view-unused-joins` | `crates/fdb-query/src/sql/opt/mod.rs` (+3/-1), `docs/SQL_INTERNALS.md` (+15/-10), `plans/frt_improvements_7_plan.md` (+11/-11), `plans/frt_improvements_8_plan.md` (+22/-22), `plans/planner_next_plan.md` (+2/-1), `plans/planner_next_results.md` (+15/-0), `tests/random_sql_tests.rs` (+48/-0), `tests/sql_optimizer_tests.rs` (+96/-0) | R-01 to R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | For a view, only the query itself may prove that there is at most one row per key | `sub:view-unused-joins` | Met | Gate in `crates/fdb-query/src/sql/opt/mod.rs:180-187`. The statistics of views have no indexes: `src/sql/stats.rs:427-434`, `crates/fdb-query/src/local.rs:206-208` | - |
| R-02 | The proof holds for every state of the tables and all types | `sub:view-unused-joins` | Broken | `crates/fdb-query/src/sql/opt/stats.rs:778-797,854-861` does not look at the types of nested joins. `NULL`, `NaN`, `-0.0` and numbers of different types are right | F-001 |
| R-03 | Errors, native functions and volatile functions are kept as specified | `sub:view-unused-joins` | Met | `crates/fdb-query/src/sql/opt/unused_joins.rs:180`. That errors may disappear is specified (`specs/planner.md:271`) | - |
| R-04 | The view still depends on the tables of the removed join | `sub:view-unused-joins` | Met | `retain_dependencies` in `crates/fdb-query/src/dbsp/view_plan.rs:267`, `src/dbsp/view.rs:3969-4010`, `src/db/catalog.rs:206-215` | - |
| R-05 | Stored views whose state still has the join are handled | `sub:view-unused-joins` | Partial | A synchronous view is computed again (`src/db/view_recovery.rs:968-1004`). An `ASYNC` view over a view stops the opening | F-002 |
| R-06 | Tests and documentation, and the goals that were ticked in two older plans | `sub:view-unused-joins` | Partial | `tests/sql_optimizer_tests.rs:5236` has cases that a wrong rule would break. No ticked goal was found to be wrong | F-003, F-004 |

## 4. Canonical findings

### F-001: A view loses rows if the unused side joins text with `TIMESTAMP`

- **Severity / Confidence / Category:** High / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:view-unused-joins` / R-02
- **Location:** `crates/fdb-query/src/sql/opt/stats.rs:778-797,854-861`, reached for views through `crates/fdb-query/src/sql/opt/mod.rs:180-187`
- **Issue and failure scenario:** Two texts can stand for the same time. Then the join below finds two rows for each `id`, but the view only has one:

  ```sql
  CREATE TABLE t (id BIGINT PRIMARY KEY, ts TIMESTAMP);
  CREATE TABLE u (id BIGINT PRIMARY KEY, s VARCHAR);
  INSERT INTO t VALUES (1, '2024-01-01 00:00:00');
  INSERT INTO u VALUES (1, '2024-01-01'), (2, '2024-01-01 00:00:00');
  CREATE MATERIALIZED VIEW v AS
    SELECT t.id FROM t LEFT JOIN (
      SELECT a.id FROM (SELECT id, MAX(ts) AS ts FROM t GROUP BY id) a
      LEFT JOIN (SELECT s, COUNT(*) AS n FROM u GROUP BY s) c ON c.s = a.ts) x ON x.id = t.id;
  ```
- **Evidence:** 
  1. `c` is unique by `s`. `compute_meta` only checks that the key columns of the join cover it, so `right_key_unique` is true, and the join inherits the unique key `id` of `a`.
  2. `is_same_value` (`unused_joins.rs:113`) checks the types, but only for the join that is removed. It rightly keeps the inner join when that is the one in question.
  3. So the outer join on `x.id = t.id` seems to find at most one row, and goes away.
  4. Text and `TIMESTAMP` are compared after the text was parsed (`crates/fdb-query/src/exec/join_core.rs:311`), so both texts match.

  **Reproduced:** `v` has 1 row. A view with the same joins that also returns `n` has 2, which is right. The query behind `v` returns 1 row as well. That part came with `dab1f4c`, so comparing a view with its query does not show the error.
- **Fix and regression test:** in `compute_meta`, a column may only count for `left_key_unique` and `right_key_unique` if each value has one equal value, as in `is_same_value`. That repairs queries too. Test: the statements above as a query and as a view, both compared with `prepare_unoptimized`.

### F-002: A stored `ASYNC` view from an older version can stop the whole database from opening

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `718c51b` / integration
- **Slice / Req ID:** `sub:view-unused-joins` / R-05
- **Location:** `src/db/view_recovery.rs:934-939`, with `:394-398` and `:654-665`
- **Issue and failure scenario:** An older version stored these views:

  ```sql
  CREATE MATERIALIZED VIEW v AS SELECT k, id FROM b;
  CREATE MATERIALIZED VIEW w REFRESH ASYNC AS
    SELECT t.id FROM t LEFT JOIN (SELECT k, COUNT(*) AS n FROM v GROUP BY k) c ON c.k = t.k;
  ```

  After the update, no table of the database can be reached, and `w` cannot be dropped either. It is Medium because the project does not promise to read older files. But then the version of the format has to change, and the message blames the catalog.
- **Evidence:** 
  1. For an `ASYNC` view, the older version replaced `v` by its definition and stored `t` and `b` as the tables of `w`.
  2. Now the optimizer removes the join before `inline_async_view_scans` runs (`:394-398`), so the circuit only reads `t`.
  3. The comparison with the catalog fails before the check for another layout, which would compute the view again.
  4. `replan_view` returns an error that only blocks the view if it is about a function (`:654-665`). All others end the opening.

  **Reproduced:** created with `d20b9b8` and opened with `718c51b`: `cannot reload materialized view 'w' (ID 2): its circuit reads other tables than the catalog lists`. The older version can still open it afterwards, so `w` can be dropped there. An `ASYNC` view that reads the table directly opens, and so does `w` if the new version created it.
- **Fix and regression test:** treat other tables like another layout: compute the view again and store its new list. Test: store a longer list for such a view, open the database, and compare the rows.

### F-003: The tests cannot find F-001 and F-002

- **Severity / Confidence / Category:** Low / Confirmed by reading the tests / test-gap
- **Slice / Req ID:** `sub:view-unused-joins` / R-06
- **Location:** `tests/random_sql_tests.rs:932,1320,1355`
- **Issue and failure scenario:** A wrong proof with keys of different types, and everything about `ASYNC` views and views over views, goes unnoticed.
- **Evidence:** `one_row_each` only joins columns of the same type. The random views are in memory, and after changes they are compared with the optimized query, which uses the same rule. `tests/sql_optimizer_tests.rs:5236` only has synchronous views with `BIGINT` keys.
- **Fix and regression test:** compare with `prepare_unoptimized` after changes too, and add keys of different types.

### F-004: The documentation contradicts itself

- **Severity / Confidence / Category:** Low / Confirmed / integration
- **Slice / Req ID:** `sub:view-unused-joins` / R-06
- **Location:** `docs/SQL_INTERNALS.md:570`
- **Issue and failure scenario:** Line 570 says about all rules for whole operators that views do not use them. Line 572 says that views use the one for unused joins.
- **Evidence:** Compared both lines.
- **Fix and regression test:** name the exception in line 570.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:view-unused-joins`

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:view-unused-joins`
- F-003 (Low), `sub:view-unused-joins`
- F-004 (Low), `sub:view-unused-joins`

## 6. High-leverage adversarial and differential tests to add

- Nested joins on the right side with text and `TIMESTAMP`, `BIGINT` and `DOUBLE`, `INT` and `BIGINT`, as query and as view, against `prepare_unoptimized` (F-001).
- Create a view with the rule switched off, open the database with the rule, and compare the rows, for synchronous and `ASYNC` views over tables and over views (F-002).
- A view whose removed table gets all commits, with a subscription, a checkpoint and a crash in between.

## 7. Validation results and unverified areas

Checks at `718c51b`, which contains all eight commits that were audited together (`dab1f4c` to `01d67cf`), in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 91 test programs, debug build | 2,206 passed, 0 failed, 14 ignored |

- So none of the findings of these reports makes an existing test fail.
- The unit tests of `fdb` ran in six parts at the same time.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- The measured times and sizes in the results file, and the 40,000 random queries.
- That every ticked goal was really measured. The results support them, except that they only describe the cleanup after `kill -9`, not after a normal end and an error (`plans/frt_improvements_8_plan.md:318`).
