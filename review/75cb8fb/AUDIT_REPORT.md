# Audit report: `75cb8fb`

**Split a join with OR into several joins (PL-17)**

- **Target:** `75cb8fb9adc44170d34963654b9a5ed196e2f836` (2027-01-01 01:19:47 +0200), range `75cb8fb^..75cb8fb`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 10 (N13, N14), `specs/planner.md` PL-17
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

A join with `OR` becomes one join for each alternative. For ordinary joins this is right: each pair comes once, also with `NULL`, and a later alternative leaves out what the ones before it found.

**In a recursion, a step with `random()` now returns wrong rows, or fails.** Each of the joins computes the random numbers again, so they see different values. This was reproduced, and the version before the change is right. Also, nothing is split if the step has another join above the one with `OR`, although the documentation promises it.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:or-joins` | `crates/fdb-query/src/sql/opt/inline_cte.rs` (+1/-1), `crates/fdb-query/src/sql/opt/mod.rs` (+6/-1), `crates/fdb-query/src/sql/opt/physical/mod.rs` (+2/-1), `crates/fdb-query/src/sql/opt/physical/or_joins.rs` (+493/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+7/-1), `docs/SQL.md` (+2/-0), `docs/SQL_INTERNALS.md` (+2/-0), `plans/planner_next_plan.md` (+2/-0), `plans/planner_next_results.md` (+14/-0), `tests/random_sql_tests.rs` (+89/-4), `tests/sql_optimizer_tests.rs` (+110/-0) | R-01 to R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The same rows as often as without the rule | `sub:or-joins` | Broken | Right for conditions and `NULL` (`crates/fdb-query/src/sql/opt/physical/or_joins.rs:146-223`), wrong for volatile sides in recursions | F-001 |
| R-02 | Several alternatives, `AND` inside, constants, and conditions next to the `OR` | `sub:or-joins` | Met | `or_joins.rs:146-182`. At most 4 alternatives, each with a key | - |
| R-03 | In a recursion, each alternative becomes a step, or a `UNION ALL` within it with `USING KEY` | `sub:or-joins` | Partial | `or_joins.rs:419-493` | F-001, F-002 |
| R-04 | Only inner joins, and only conditions without errors | `sub:or-joins` | Partial | `or_joins.rs:72-80,115-119` check the condition of the join, but not the functions in its sides | F-001 |
| R-05 | The split depends on the cost and has a limit | `sub:or-joins` | Met | `or_joins.rs:306-361`. A split join has a key, so it is not split again | F-003 |
| R-06 | Views do not use it | `sub:or-joins` | Met | Circuits return before this phase in `crates/fdb-query/src/sql/opt/mod.rs` | - |
| R-07 | The tests compare with an unsplit plan | `sub:or-joins` | Partial | `tests/random_sql_tests.rs:1738-1795`, `tests/sql_optimizer_tests.rs:5762-5868`. Not for doubled pairs in recursions | F-004 |

## 4. Canonical findings

### F-001: A recursion with `random()` or a volatile native function in a joined side returns wrong rows, or fails

- **Severity / Confidence / Category:** High / Confirmed, reproduced at `718c51b`. Volatile native functions by code trace / bug
- **Slice / Req ID:** `sub:or-joins` / R-01, R-03, R-04
- **Location:** `crates/fdb-query/src/sql/opt/physical/or_joins.rs:393-397,466-474`, `crates/fdb-query/src/sql/planner.rs:342-349,1906-1916`
- **Issue and failure scenario:** Each of 1,000 nodes picks 1 or 2 at random, and both match the same row of `t` exactly once:

  ```sql
  CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL);
  INSERT INTO t VALUES (1, 1, 2);
  INSERT INTO t SELECT g, g + 100, g + 100 FROM generate_series(2, 5000) AS g;
  WITH RECURSIVE r(v, d) AS (
    SELECT g, 0 FROM generate_series(1, 1000) AS g
    UNION ALL
    SELECT q.v, q.d + 1
    FROM (SELECT v, d, CASE WHEN random() < 0.5 THEN 1 ELSE 2 END AS k FROM r WHERE d < 1) q
    JOIN t x ON x.a = q.k OR x.b = q.k)
  SELECT COUNT(*), COUNT(DISTINCT v) FROM r WHERE d = 1;
  ```

  A random walk that follows edges in both directions has this form.
- **Evidence:** 
  1. `can_read_twice` notices that the side is volatile. It is then shared by both joins, so that they see the same rows (`:393`).
  2. But the joins become two steps, and each step is planned by itself. A shared node that reads the recursion is only computed once per round with `USING KEY` (`planner.rs:1906`).
  3. With `USING KEY`, `is_self_ref_chain` leaves out nodes that only filter and calculate (`planner.rs:342`), so it happens there too.

  **Reproduced**, three runs each:

  | | Rows | Different nodes |
  | --- | --- | --- |
  | `718c51b` | 1,007 to 1,029 | 750 to 760 |
  | `718c51b`, `t` with 2 rows, so nothing is split | 1,000 | 1,000 |
  | `d20b9b8`, before the change | 1,000 | 1,000 |
  | `718c51b` with `USING KEY` | Error: `recursive CTE 'r' produced duplicate keys in round 1` | |
  | `d20b9b8` with `USING KEY` | 1,000 | 1,000 |

  Outside recursions, a shared side is computed once, and the result is right. The sentence "computed once for all joins" in `docs/SQL_INTERNALS.md:624` is wrong for recursions.
- **Fix and regression test:** do not split if a side that reads the recursion calls a volatile or native function. Correct the sentence in the documentation. Test: the query above, and the one with `USING KEY`.

### F-002: Nothing is split if the step has another join

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `718c51b` / missing-req
- **Slice / Req ID:** `sub:or-joins` / R-03
- **Location:** `crates/fdb-query/src/sql/opt/physical/or_joins.rs:290-303`, used at `:278-282`
- **Issue and failure scenario:** This adds the table of the nodes to the usual query over edges in both directions:

  ```sql
  WITH RECURSIVE r(v, d) AS (SELECT CAST(9 AS BIGINT), 0 UNION
    SELECT n.id, r.d + 1 FROM r JOIN edges e ON e.src = r.v OR e.dst = r.v
    JOIN nodes n ON n.id = CASE WHEN e.src = r.v THEN e.dst ELSE e.src END WHERE r.d < 3)
  SELECT COUNT(*) FROM r;
  ```

  `docs/SQL.md:972` says for such joins that the planner looks up each direction in its own index or hash table. It compares all pairs instead. That is no slower than before this commit.
- **Evidence:** `path` only accepts projections, filters, boundaries and `DISTINCT` between the step and the join.

  **Reproduced** with 20,000 edges, 5,000 nodes and an index on each column: without `nodes`, the plan has two steps with `eq` keys. With `nodes`, it has one step that combines all new rows with all nodes and compares each of these with every edge.
- **Fix and regression test:** also accept inner, semi, anti and left joins if the join with `OR` is on the side that is kept and the other one does not read the recursion. Otherwise name the limit in the documentation. Test: the query above has another plan with the rule than without it, and the same rows.

### F-003: The cost does not count how many pairs a key finds

- **Severity / Confidence / Category:** Low / **Unverified risk**, needs a measurement / perf
- **Slice / Req ID:** `sub:or-joins` / R-05
- **Location:** `crates/fdb-query/src/sql/opt/physical/or_joins.rs:334-361`, `crates/fdb-query/src/sql/opt/physical/cost.rs:74-79`
- **Issue and failure scenario:** `(a.kind = b.kind AND a.p < b.p) OR a.x = b.y` with two values of `kind`: the first hash join finds half of all pairs, and has to check each of them. The cost only counts the rows of both sides, so the split seems much cheaper than it is.
- **Evidence:** `hash_join` has no term for the matches. That is fine for comparing methods of one join, because they all have the same matches, but not for comparing with all pairs.
- **Fix and regression test:** add the estimated matches times a cost per pair. Test: such a join in `plan-bench`.

### F-004: The random recursions cannot find a pair that comes twice

- **Severity / Confidence / Category:** Low / Confirmed by reading the tests / test-gap
- **Slice / Req ID:** `sub:or-joins` / R-07
- **Location:** `tests/random_sql_tests.rs:2170`
- **Issue and failure scenario:** A later change that lets two steps return the same pair would go unnoticed.
- **Evidence:** `is_undirected` needs `UNION`, which removes duplicates itself, and steps with `USING KEY` have `GROUP BY` or `DISTINCT`. Only one fixed query uses `UNION ALL`. No test has a volatile function in a side, or a parameter within the `OR`.
- **Fix and regression test:** allow it for `UNION ALL` on graphs without cycles.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:or-joins`

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:or-joins`
- F-003 (Low), `sub:or-joins`
- F-004 (Low), `sub:or-joins`

## 6. High-leverage adversarial and differential tests to add

- The query of F-001 with `UNION ALL` and `USING KEY`, and with a native function that counts its calls.
- Random recursions with `UNION ALL` and `OR` over graphs without cycles, compared with the rule switched off.
- Three alternatives in every order over `DOUBLE` and list columns with `NaN`, `-0.0` and `NULL`.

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
- Whether the cost rule chooses a slower plan (F-003).
