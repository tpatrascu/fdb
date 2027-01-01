# Audit report: `4500152`

**Group by the key only (PL-12)**

- **Target:** `450015294f52519f2046d4dec11f4ee6f99b922e` (2027-01-01 01:19:46 +0200), range `4500152^..4500152`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 6 (N7), `specs/planner.md` PL-12
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

If a `GROUP BY` has the key of a table, its other columns leave the grouping and are fetched again afterwards. The idea is right, and `NULL`, outer joins, dropped indexes and older transactions are handled. **But four shapes of ordinary queries were missed, and the commit should not stay as it is:**

1. A `GROUP BY` over another one can crash the planner.
2. A CTE that is read twice gives wrong groups.
3. In `UNION ALL` and `EXCEPT`, two columns can change places.
4. A query with `ASOF JOIN` is refused.

All four were reproduced, and the version before the change answers each query correctly. Until they are fixed, the call in `crates/fdb-query/src/sql/opt/mod.rs:236` could be left out. Then such plans are only slower.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 3 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:group-key` | `crates/fdb-query/src/sql/opt/group_key.rs` (+370/-0), `crates/fdb-query/src/sql/opt/mod.rs` (+7/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+5/-2), `docs/SQL_INTERNALS.md` (+1/-1), `plans/planner_next_plan.md` (+1/-0), `plans/planner_next_results.md` (+6/-2), `tests/random_sql_tests.rs` (+52/-1), `tests/sql_optimizer_tests.rs` (+107/-0) | R-01 to R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Columns leave the grouping only if the key decides them | `sub:group-key` | Broken | `crates/fdb-query/src/sql/opt/group_key.rs:131-136,184-218` only compares the scans. `NULL` in unique indexes, outer joins and keys of several columns are right (`:146-171`) | F-002 |
| R-02 | The join afterwards finds exactly the row of the group, in the same snapshot | `sub:group-key` | Met | `group_key.rs:338-366`. `INSERT ... SELECT` collects its rows first (`src/sql/executor.rs:2930`) | - |
| R-03 | All types of keys | `sub:group-key` | Met | `group_key.rs:149-160`. Floating-point numbers and lists are left out | - |
| R-04 | It fits everything around the grouping: subqueries, set operations, joins, `HAVING`, `FILTER`, windows | `sub:group-key` | Broken | Right for `HAVING`, `FILTER`, `DISTINCT` aggregates and windows | F-001, F-003, F-004 |
| R-05 | The statement plans again if the unique index is dropped or changed | `sub:group-key` | Met | `src/sql/stats.rs:114-146`, `src/sql/prepared.rs:280`, `src/db/catalog.rs:677`. Not tested for this rule | F-005 |
| R-06 | Hidden rows and columns stay hidden | `sub:group-key` | Met | No way was found to see one. But the documentation promises more than the code does | F-006 |
| R-07 | It is used as N7 says, and not for the circuits of views | `sub:group-key` | Met | `group_key.rs:64-91,117-122`, `crates/fdb-query/src/sql/opt/mod.rs:148-150,236` | - |
| R-08 | The tests compare with plans without the rule | `sub:group-key` | Partial | `tests/random_sql_tests.rs:1665-1710`, `tests/sql_optimizer_tests.rs:5364`. None of the four shapes is among them | F-005 |

## 4. Canonical findings

### F-001: A `GROUP BY` over another one can crash the planner

- **Severity / Confidence / Category:** Critical / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:group-key` / R-04
- **Location:** `crates/fdb-query/src/sql/opt/group_key.rs:62`
- **Issue and failure scenario:** ```sql
  CREATE TABLE c (id BIGINT PRIMARY KEY, name VARCHAR);
  CREATE TABLE o (id BIGINT PRIMARY KEY, c BIGINT);
  INSERT INTO c SELECT g, 'n' || (g % 40) FROM generate_series(1, 60) AS g;
  INSERT INTO o SELECT g, g % 60 + 1 FROM generate_series(1, 3000) AS g;
  SELECT name, MAX(id) FROM
    (SELECT c.id, c.name FROM c JOIN o ON o.c = c.id GROUP BY c.id, c.name) AS g
  GROUP BY name;
  ```

  The thread that runs the query panics. A program that uses the library and does not catch that ends, and any user who may read such tables can cause it. No data is harmed.
- **Evidence:** 
  1. The subquery returns its columns unchanged, so its projection goes away, and the outer aggregate reads the inner one directly.
  2. The inner one is handled first. `add_joins` adds new nodes, and the outer one now reads the last of them.
  3. For the outer one, `meta.stats[input.0 as usize]` (`:62`) looks up this new node in statistics from before.

  **Reproduced:** `panicked at crates/fdb-query/src/sql/opt/group_key.rs:62:30: index out of bounds: the len is 7 but the index is 10`. With `COUNT(id)` instead of `MAX(id)` it does not happen, because `id` is then not needed, and the projection stays. The version before answers the query.
- **Fix and regression test:** make all decisions before the graph is changed, or stop after one aggregate and run the rule again with new statistics. `eef2238` repaired the same mistake in `join_order.rs`, so the other rules are worth a look too. Test: the query above.

### F-002: Two readers of one CTE are taken for the same row, so groups are merged and names are wrong

- **Severity / Confidence / Category:** High / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:group-key` / R-01
- **Location:** `crates/fdb-query/src/sql/opt/group_key.rs:131-136,184-218`, also `:84-88,222-245`
- **Issue and failure scenario:** Who has bought the same item as whom:

  ```sql
  CREATE TABLE c (id BIGINT PRIMARY KEY, name VARCHAR);
  CREATE TABLE o (id BIGINT PRIMARY KEY, c BIGINT, item BIGINT);
  INSERT INTO c VALUES (1, 'ann'), (2, 'bob'), (3, 'cid');
  INSERT INTO o VALUES (1, 1, 7), (2, 2, 7), (3, 3, 7);
  WITH x AS (SELECT c.id, c.name, o.item FROM c JOIN o ON o.c = c.id)
  SELECT a.id, COUNT(*) FROM x AS a JOIN x AS b ON a.item = b.item AND a.id <> b.id
  GROUP BY a.id, b.name;
  ```
- **Evidence:** 
  1. A CTE with several readers is one shared part of the plan. `origin` follows `a.id` and `b.name` down to the same scan.
  2. So the key `a.id` seems to decide `b.name`, although it belongs to another row.
  3. If the name is needed, it is fetched with the key of `a`. The check for other readers (`nodes_with`) stops at the projection that renames the columns, and does not notice the shared part.

  **Reproduced:**

  | Query | `718c51b` | `d20b9b8`, before the change |
  | --- | --- | --- |
  | The one above | 3 rows, each with a count of 2 | 6 rows, each with a count of 1 |
  | With `b.name` in the result, 200 customers, first row | `1, ann, 199` | `1, bob, 1` |

  Since `af59fe4`, a CTE that only reads and filters one table is copied for each reader, so it takes a join, an aggregate or `MATERIALIZED` in the CTE. Two references to the same table or view are not affected.
- **Fix and regression test:** let `origin` also return the way down to the scan, and only combine columns with the same way. Or give up at a node that has more than one reader. Test: both queries, with plain, joined and `MATERIALIZED` CTEs, against `prepare_unoptimized`.

### F-003: Columns change places in `UNION ALL` and `EXCEPT`

- **Severity / Confidence / Category:** High / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:group-key` / R-04
- **Location:** `crates/fdb-query/src/sql/opt/group_key.rs:37-47,313-347`
- **Issue and failure scenario:** ```sql
  CREATE TABLE c (code VARCHAR PRIMARY KEY, name VARCHAR);
  CREATE TABLE o (id BIGINT PRIMARY KEY, c VARCHAR);
  INSERT INTO c SELECT 'c' || g, 'n' || g FROM generate_series(1, 5) AS g;
  INSERT INTO o SELECT g, 'c' || (g % 5 + 1) FROM generate_series(1, 1000) AS g;
  -- 1
  (SELECT c.name, c.code FROM c JOIN o ON o.c = c.code
   GROUP BY c.name, c.code ORDER BY c.code LIMIT 2) UNION ALL SELECT 'x', 'y';
  -- 2
  SELECT name, code FROM c EXCEPT
  SELECT c.name, c.code FROM c JOIN o ON o.c = c.code GROUP BY c.name, c.code;
  ```

  If both columns have different types, such a query should fail instead (traced, not run).
- **Evidence:** 
  1. Set operations find their columns by position. So the rule leaves out an aggregate that is a direct input of a union (`positional`).
  2. With `ORDER BY ... LIMIT`, or the negation of `EXCEPT`, there is a node in between, and the aggregate is changed.
  3. The new projection returns the key first and the fetched columns last (`:313-347`), so `name, code` becomes `code, name`.

  **Reproduced:**

  | Query | `718c51b` | `d20b9b8`, before the change |
  | --- | --- | --- |
  | 1 | `(c1, n1)`, `(c2, n2)`, `(x, y)` | `(n1, c1)`, `(n2, c2)`, `(x, y)` |
  | 2 | All 5 rows | No rows |
- **Fix and regression test:** build the projection in the order of the old columns. Test: a grouped query as a branch of each set operation, with and without `ORDER BY ... LIMIT`, with its columns in each order.

### F-004: Grouping by the right side of an `ASOF JOIN` is refused

- **Severity / Confidence / Category:** High / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:group-key` / R-04
- **Location:** `crates/fdb-query/src/sql/opt/group_key.rs:286-294`
- **Issue and failure scenario:** Each trade with the last quote before it, counted for each quote:

  ```sql
  CREATE TABLE t (id BIGINT PRIMARY KEY, ts TIMESTAMP);
  CREATE TABLE q (id BIGINT PRIMARY KEY, name VARCHAR, ts TIMESTAMP);
  INSERT INTO q SELECT g, 'q' || g, CAST(g * 1000000 AS TIMESTAMP) FROM generate_series(1, 5) AS g;
  INSERT INTO t SELECT g, CAST((g % 5 + 1) * 1000000 AS TIMESTAMP) FROM generate_series(1, 1000) AS g;
  SELECT q.id, q.name, COUNT(*) FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts)
  GROUP BY q.id, q.name;
  ```
- **Evidence:** `rename_below` gives the column a new name in `eq_keys` and `residual` of a join, but not in `range_pred`. An `ASOF JOIN` keeps all columns of its right side there.

  **Reproduced:** `IR validation failed: ASOF Join n2 tie column c4 missing from right input`. The version before returns the 5 groups with 200 rows each.
- **Fix and regression test:** rename in `range_pred` too, with the existing `RangeJoinPred::remap_cols`. Test: the query above, and one that fetches a column of the left side.

### F-005: The tests leave out the shapes that fail

- **Severity / Confidence / Category:** Medium / Confirmed by reading the tests / test-gap
- **Slice / Req ID:** `sub:group-key` / R-05, R-08
- **Location:** `tests/random_sql_tests.rs:1665-1710`, `tests/sql_optimizer_tests.rs:5364`
- **Issue and failure scenario:** None of the findings above made a test fail. Also, nothing tests this rule with a unique index that is dropped after a statement was prepared, with an older transaction, or for a user with a condition on rows.
- **Evidence:** `key_groups` has no CTE that is read twice, no grouping over a grouping whose columns are used, no branch of a set operation with `ORDER BY ... LIMIT`, and no `ASOF JOIN`. The general generator gives each column a new name, and that keeps exactly those projections that hide F-001 and F-003.
- **Fix and regression test:** add these shapes, also without new names.

### F-006: Tables behind a `Boundary` are read again, although the documentation says never

- **Severity / Confidence / Category:** Low / Confirmed by code trace / architecture
- **Slice / Req ID:** `sub:group-key` / R-06
- **Location:** `docs/SQL_INTERNALS.md:568`, comment at `crates/fdb-query/src/sql/opt/group_key.rs:183`
- **Issue and failure scenario:** The second read of a table does not have the conditions of the first one. If a view or a right hides rows, this read covers them too. No way was found to see such a row, because the key always comes from a visible one.
- **Evidence:** `eliminate_redundant` removes a boundary once there are only projections above a scan with its own filters (`crates/fdb-query/src/sql/opt/rewrite.rs:1872-1879,2134`). `origin` then reaches the scan, and `add_joins` reads the table with `pushed_filters: Vec::new()` (`:355`).
- **Fix and regression test:** copy the filters of the first scan, or correct the text.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:group-key`
- F-002 (High), `sub:group-key`
- F-003 (High), `sub:group-key`
- F-004 (High), `sub:group-key`

**Tier 2: optional or polish (Medium, Low)**

- F-005 (Medium), `sub:group-key`
- F-006 (Low), `sub:group-key`

## 6. High-leverage adversarial and differential tests to add

- Random groupings by key and text over CTEs that are read twice: plain, `MATERIALIZED`, and with a join (F-002).
- A grouping over a grouping, with each subset of the inner columns in the outer query (F-001).
- Each grouped query as a branch of `UNION ALL`, `UNION`, `EXCEPT` and `INTERSECT`, with key and text both as `VARCHAR`, in each order (F-003).
- A prepared grouping: drop the unique index, insert a second row with the same key and another name, and run it again. The same in a transaction that is older than the index.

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
- Whether the panic of F-001 leaves a lock unusable for other sessions of the same program.
- Views that are read through a `Boundary` in a union, and first rows of a recursion with `ORDER BY ... LIMIT`. By the code, F-003 should apply there too.
