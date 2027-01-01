# Audit report: `dab1f4c`

**Remove joins that nobody needs from queries (PL-8)**

- **Target:** `dab1f4c752f8d60531e25fe31d0d5f987f0fbf2f` (2027-01-01 01:19:46 +0200), range `dab1f4c^..dab1f4c`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 5 (N6), `specs/planner.md` PL-8
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

A `LEFT JOIN` that nobody reads leaves the plan if it finds at most one row for each row of the left side. The proof is careful with `NULL`, types and fixed columns of the join itself. **It trusts a wrong statement about joins below it, though:** if text is joined with `TIMESTAMP` there, rows are lost. This was reproduced, and the version before the change is right. The cause is older and already gave wrong rows with `DISTINCT`, `EXCEPT` and `INTERSECT`.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:unused-joins` | `crates/fdb-query/src/sql/opt/mod.rs` (+12/-2), `crates/fdb-query/src/sql/opt/rewrite.rs` (+33/-25), `crates/fdb-query/src/sql/opt/stats.rs` (+4/-1), `crates/fdb-query/src/sql/opt/unused_joins.rs` (+197/-0), `docs/SQL_INTERNALS.md` (+7/-0), `plans/planner_next_plan.md` (+1/-0), `plans/planner_next_results.md` (+13/-0), `tests/derived_filter_tests.rs` (+6/-1), `tests/random_sql_tests.rs` (+62/-2), `tests/sql_optimizer_tests.rs` (+130/-0) | R-01 to R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A join only goes away if each left row comes out exactly once | `sub:unused-joins` | Broken | `crates/fdb-query/src/sql/opt/unused_joins.rs:74-109` is right, but `compute_meta` in `crates/fdb-query/src/sql/opt/stats.rs` reports unique keys that are not unique | F-001 |
| R-02 | The proof by a unique index handles `NULL`, types and fixed columns | `sub:unused-joins` | Met | `unused_joins.rs:113-155`. Keys with `NULL` only count for a primary key or `NOT NULL` | - |
| R-03 | Errors, native and volatile functions | `sub:unused-joins` | Met | `unused_joins.rs:28-29,177-197`. That an error may disappear is specified (`specs/planner.md:271`) | - |
| R-04 | Shared parts, nested joins and the order of rules | `sub:unused-joins` | Met | `unused_joins.rs:31-70`, `crates/fdb-query/src/sql/opt/rewrite.rs:1391` | - |
| R-05 | The statement plans again if the unique index is dropped | `sub:unused-joins` | Met | `src/sql/stats.rs:114-146`, `src/sql/prepared.rs:280`. Tested in `a_left_join_goes_away_if_nobody_needs_it` | - |
| R-06 | Rights and tables of the statement stay as they were | `sub:unused-joins` | Met | They come from the plan before the optimizer (`crates/fdb-query/src/sql/planner.rs:200-203`) | - |
| R-07 | The changes in `rewrite.rs` keep their meaning for other rules | `sub:unused-joins` | Met | They only move code | - |
| R-08 | The random queries fail on an invalid plan | `sub:unused-joins` | Partial | Not for all kinds of invalid plans | F-002 |

## 4. Canonical findings

### F-001: A `LEFT JOIN` goes away although it doubles rows, if text is joined with `TIMESTAMP` below it

- **Severity / Confidence / Category:** High / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:unused-joins` / R-01
- **Location:** `crates/fdb-query/src/sql/opt/stats.rs`, function `compute_meta`, used by `crates/fdb-query/src/sql/opt/unused_joins.rs:74-109`
- **Issue and failure scenario:** Two texts can stand for the same time:

  ```sql
  CREATE TABLE event (id BIGINT PRIMARY KEY, at TIMESTAMP);
  CREATE TABLE day (d VARCHAR PRIMARY KEY);
  CREATE TABLE t (id BIGINT PRIMARY KEY);
  INSERT INTO event VALUES (1, TIMESTAMP '2024-01-01 00:00:00');
  INSERT INTO day VALUES ('2024-01-01'), ('2024-01-01 00:00:00');
  INSERT INTO t VALUES (1);
  SELECT t.id FROM t LEFT JOIN
    (SELECT e.id FROM event e JOIN day ON day.d = e.at) x ON x.id = t.id;
  ```
- **Evidence:** 
  1. `day` is unique by `d`, and the join uses `d`. So `compute_meta` lets the join keep the unique key `id` of `event`. It does not look at the types.
  2. But a text is parsed before it is compared with a `TIMESTAMP`, so one event finds both texts.
  3. The outer join seems to find at most one row, and goes away.

  **Reproduced:**

  | Statement | Right | `718c51b` | `d20b9b8`, before the change |
  | --- | --- | --- | --- |
  | The query above | 2 rows | **1** | 2 |
  | The inner join as a scalar subquery that nobody reads | Error: more than one row | **1 row** | Error |
  | `SELECT DISTINCT e.id` from the inner join | 1 row | **2** | **2** |
  | Inner join `EXCEPT SELECT id FROM t` | 0 rows | **1** | **1** |
  | Inner join `INTERSECT SELECT id FROM t` | 1 row | **2** | **2** |

  This commit added the first two. The others have the same cause, but are older, so they are not findings of this commit. `01d67cf` extended the first one to views.
- **Fix and regression test:** in `compute_meta`, let a column only count as a key if each of its values has one equal value on the other side, as `is_same_value` in `unused_joins.rs:113` does. That repairs all five. Test: the statements above, also as a view, against `prepare_unoptimized`.

### F-002: Some invalid plans still only count as an error in the random tests

- **Severity / Confidence / Category:** Low / Confirmed by reading the code / test-gap
- **Slice / Req ID:** `sub:unused-joins` / R-08
- **Location:** `tests/random_sql_tests.rs:1934,1253`
- **Issue and failure scenario:** An invalid plan with an `ASOF JOIN`, a join over a range or a join of several tables at once would not make a test fail. F-004 in `review/4500152` has exactly such an error. Today the generator makes no `ASOF JOIN`, so nothing is hidden yet.
- **Evidence:** Only `Error::SqlPlan` counts as a failure here. The checks for these joins return `Error::InvalidSchema` (`crates/fdb-query/src/sql/ir/validate.rs:567,585,633-663`). The other random test looks for the text `PlanGraph`, which they do not contain.
- **Fix and regression test:** give the check of plans an error of its own.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:unused-joins`

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Low), `sub:unused-joins`

## 6. High-leverage adversarial and differential tests to add

- Nested joins over `TIMESTAMP` with text, and `INT` with `DOUBLE`, for `LEFT JOIN`, scalar subqueries, `DISTINCT`, `EXCEPT` and `INTERSECT` (F-001).
- An older transaction that still sees duplicates, while another session removes them and creates the unique index. Then an unused `LEFT JOIN`, prepared and as text.
- Unused joins in `UPDATE ... FROM`, `DELETE ... USING`, `INSERT ... SELECT` and `MERGE`, compared with the rule switched off.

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

- The measured times.
- A temporary table whose unique index is created in a transaction that is rolled back. That would concern `DISTINCT` too, and is older.
