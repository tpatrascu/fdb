# Audit report: `af59fe4`

**Copy simple CTEs for readers that need few rows (PL-13)**

- **Target:** `af59fe40c763672b1bcacde00ba27616171d9ae6` (2027-01-01 01:19:46 +0200), range `af59fe4^..af59fe4`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 7 (N8), `specs/planner.md` PL-13
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

A simple CTE is now copied for readers that filter it, so that each one can use an index. All copies read the same snapshot, and no wrong rows were found. Three things got worse: a condition outside a CTE can fail on rows that the CTE removes, some readers get a copy although they need all rows, and long chains of CTEs take very long to plan.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 3 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:simple-ctes` | `crates/fdb-query/src/sql/opt/inline_cte.rs` (+111/-0), `crates/fdb-query/src/sql/opt/mod.rs` (+7/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+4/-1), `docs/SQL.md` (+1/-1), `docs/SQL_INTERNALS.md` (+1/-0), `plans/planner_next_plan.md` (+1/-0), `plans/planner_next_results.md` (+6/-2), `src/exec/database_tests/read_sweep.rs` (+2/-2), `tests/random_sql_tests.rs` (+30/-1), `tests/spill_tests.rs` (+1/-1), `tests/sql_optimizer_tests.rs` (+66/-1), `tests/sql_query_tests.rs` (+4/-1), `tests/vectorized_exec_tests.rs` (+1/-1) | R-01 to R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Only CTEs that read, filter and project are copied, never `MATERIALIZED`, volatile or native ones | `sub:simple-ctes` | Met | `crates/fdb-query/src/sql/opt/inline_cte.rs:101-111` | - |
| R-02 | All copies see the same rows | `sub:simple-ctes` | Met | One transaction for each statement (`src/sql/executor.rs:2455-2483`). Statements that write read everything first (`:2932,3019,3067`) | - |
| R-03 | Only readers that may need fewer rows get a copy (N8), and the plan stays small | `sub:simple-ctes` | Partial | `inline_cte.rs:49-60,77-97` | F-002, F-003 |
| R-04 | Conditions that can fail behave as before | `sub:simple-ctes` | Broken | `crates/fdb-query/src/sql/opt/rewrite.rs:930-950`, reached through the copies | F-001 |
| R-05 | Views do not use it | `sub:simple-ctes` | Met | `crates/fdb-query/src/dbsp/view_plan.rs:218` | - |
| R-06 | Names of columns, and boundaries of views, are right in the copy | `sub:simple-ctes` | Met | `crates/fdb-query/src/sql/ir/inline.rs:74-112` | - |
| R-07 | The changed tests still test the same | `sub:simple-ctes` | Partial | The four changed ones do, with `MATERIALIZED`. One that was not changed lost its purpose | F-004 |

## 4. Canonical findings

### F-001: A query with two readers of a CTE can fail on rows that the CTE removes

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:simple-ctes` / R-04
- **Location:** `crates/fdb-query/src/sql/opt/inline_cte.rs:49-68`, with `crates/fdb-query/src/sql/opt/rewrite.rs:930-950`
- **Issue and failure scenario:** ```sql
  CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, x BIGINT);
  INSERT INTO t VALUES (1, 1, 5), (2, 2, 0), (3, 1, 2);
  WITH w AS (SELECT id, x FROM (SELECT id, x, a % 2 AS odd FROM t) AS i WHERE odd = 1)
  SELECT p.id, q.id FROM w p JOIN w q ON q.id = p.id WHERE 10 / p.x > 1;
  ```

  `docs/SQL.md:230` promises the order among conditions on the same table.
- **Evidence:** 
  1. Before, `w` was shared, and no condition moves into a shared part. Now each reader has its own.
  2. `10 / x > 1` moves down and meets `odd = 1`. At the next projection, `x` is a plain column and `a % 2` is not. So the division moves on, and the condition that protects it stays behind.
  3. For joins, there is a check against exactly this (`rewrite.rs:1027`). For projections, there is none.

  **Reproduced:** `division by zero`. The version before returns rows 1 and 3, and so does `718c51b` with `MATERIALIZED`. With only one reader, both versions fail, so the cause is older, and this commit made it reach more queries.
- **Fix and regression test:** at a projection, keep a condition that can fail if an earlier one stays. That also repairs a CTE with one reader. Test: the query above, with one and two readers, with and without `MATERIALIZED`.

### F-002: Readers that need all rows still get a copy

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `718c51b` / perf
- **Slice / Req ID:** `sub:simple-ctes` / R-03
- **Location:** `crates/fdb-query/src/sql/opt/inline_cte.rs:83-95`
- **Issue and failure scenario:** A share of the total, with a slow condition on a large table:

  ```sql
  WITH w AS (SELECT id, x FROM big WHERE s LIKE '%9%7%')
  SELECT id, x * 100 / (SELECT SUM(x) FROM w) FROM w;
  ```

  The condition now runs twice for each row. N8 wants one result for such readers, and `plans/planner_next_results.md:76` gives the reason: 2.6 instead of 1.4 ms.
- **Evidence:** `may_need_less` returns true for each kind of node that it does not know, among them a scalar subquery next to the reader, and `ORDER BY` without `LIMIT`. It also does for a CTE that several others read, without asking what those need.

  **Reproduced** with `EXPLAIN LOGICAL`: two scans of `big` instead of one, for the query above and for a CTE that is read by another CTE.
- **Fix and regression test:** go on through the outer side of scalar subqueries and through an order without a limit. With several readers above, only return true if one of them may need less. Test: count the scans for each of these readers.

### F-003: Long chains of CTEs take very long to plan

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `718c51b` / perf
- **Slice / Req ID:** `sub:simple-ctes` / R-03
- **Location:** `crates/fdb-query/src/sql/opt/inline_cte.rs:49-60`
- **Issue and failure scenario:** Each CTE filters the one before it, and the query reads all of them, as generated SQL often does. Each reader gets a copy of the whole chain below it, so the plan grows with the square of its length. There is no limit.
- **Evidence:** **Measured** with a chain of `wN AS (SELECT * FROM wN-1 WHERE a <> N)`, and a `UNION ALL` over `SELECT id FROM wN WHERE id = N`. Time of `EXPLAIN` including the start of the program:

  | CTEs | `718c51b` | `d20b9b8`, before the change |
  | --- | --- | --- |
  | 15 | 0.5 s | 0.2 s |
  | 30 | 3.9 s | 0.2 s |
  | 60 | **46 s** | 0.3 s |

  This was a debug build on a busy machine, and each was measured once. Such a build also checks each step of the optimizer. So a release build will be much faster, but the growth remains.
- **Fix and regression test:** limit how many nodes a statement may copy, and share the rest. Test: the number of nodes for chains of 10, 20 and 40 CTEs.

### F-004: The test for shared parts no longer has one

- **Severity / Confidence / Category:** Low / Confirmed by reading the test / test-gap
- **Slice / Req ID:** `sub:simple-ctes` / R-07
- **Location:** `tests/sql_optimizer_tests.rs:358-368`
- **Issue and failure scenario:** The test wants to verify that filters do not move into a shared CTE. Its CTE is copied now, so it would also pass if they did. Tests with `MATERIALIZED` elsewhere cover part of this. The random test cannot find F-001 for the reason in F-002 of `review/d9b9078`.
- **Evidence:** `base` only reads and filters one table, and both readers filter it.
- **Fix and regression test:** add `MATERIALIZED`, as in the other tests.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:simple-ctes`
- F-002 (Medium), `sub:simple-ctes`
- F-003 (Medium), `sub:simple-ctes`
- F-004 (Low), `sub:simple-ctes`

## 6. High-leverage adversarial and differential tests to add

- Random CTEs with a calculated condition, and a reader that divides. If it succeeds with `MATERIALIZED`, it must succeed without (F-001).
- The number of scans for each kind of reader: scalar subquery, `ORDER BY`, `EXCEPT`, a CTE that is read by a CTE (F-002).
- `INSERT ... SELECT`, `UPDATE ... FROM` and `MERGE` that read their target twice through a CTE, in a transaction with earlier changes.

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

- The planning times of F-003 in a release build.
- The measured times in the results file.
