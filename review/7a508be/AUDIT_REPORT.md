# Audit report: `7a508be`

**graph G2 implementation**

- **Target:** `7a508befda54b1b230bb82fd49bd2d2b7631c6df` (2026-12-21 03:18:02 +0200), range `7a508be^..7a508be`, without uncommitted changes
- **Plan / spec:** `plans/graph/graph_plan.md`, phase G2 (steps G2.1 to G2.5 and the verification gates); `specs/graph_reqs.md` for `REC-1` to `REC-4`, `ENG-1`, `ENG-2`, `ENG-3`, `ENG-11`, `ENG-12`, `DBSP-1`
- **Method:** Two reviewers read one half of the commit each. The auditor built the commit, ran targeted tests, and checked the reviewers' findings by running them at this commit and at HEAD. Generated recursive queries were compared with a reference that runs the rounds as the spec defines them, with SQLite only evaluating the single step queries
- **Line numbers:** those of `7a508be`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec` and `src/sql` are mostly in `crates/fdb-query/src`

## 1. Executive summary and verdict

**Verdict: `Pass with Notes`**

The commit adds recursive queries with a keyed state (`USING KEY`, `recurring.name`, `KEEP UNCHANGED`), several start and step branches, and a faster execution of loops: inputs that don't change are built once, and the state is looked up by key.

The results are right. 14,650 generated queries gave no wrong row in 25,400 runs with different memory limits, batch sizes and worker counts. The author's timing claims also hold: 100,000 rounds take 0.7 s for reachability and 1.3 s for keyed BFS. The cost per round doesn't depend on the size of the state, even when it is on disk.

The problems are in shapes that the author's tests don't contain:

- **Several shapes of step are much slower than they need to be.** One of them is the new lookup itself: in a typical query for connected components it takes 6.4 s, the ordinary join it replaces 1.0 s.
- **A keyed loop that starts with no rows never runs its step**, although the spec says it must. The result is empty instead of wrong in an obvious way.
- **The durable output of a recursive view gets stuck** if the view needs more than 10,000 rounds and has to be replayed, whatever limit is configured.

At HEAD, the lookup is fixed. The other points are open, one of them only for loops without `USING KEY`.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 7 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:bind-plan` | `src/sql/**`, `src/error.rs`, `src/dbsp/**`, `src/db/views.rs`, `src/lib.rs`, `tests/{sql_query,sql_optimizer,dbsp_circuit,docs}_tests.rs` | REC-1, REC-2, REC-3, REC-4, ENG-1 (planning), DBSP-1 |
| `sub:recursion-exec` | `src/exec/**`, `tests/graph_sql_tests.rs`, `tests/zz_recursion.rs` | ENG-1 (execution), ENG-2, ENG-3, ENG-11, ENG-12, REC-3, REC-4 |
| Auditor | the seams: step plans against their execution, limits in views and their replay, `docs/*` | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| REC-1 | Several start and step branches | `sub:bind-plan` | Met | generated queries with up to 2 start and 3 step branches, no difference | – |
| REC-2 | Subqueries, `LEFT JOIN`, `DISTINCT` in a step | `sub:bind-plan` | Partial | right results; cost grows with each correlated subquery | F-001 |
| REC-3 | `USING KEY`, `recurring`, `KEEP UNCHANGED`, duplicate keys are an error | both | Partial | no difference, all expected errors raised; an empty start is not handled as specified | F-006, F-008 |
| REC-4 | Limits on rounds and rows from the settings | both | Partial | exact in queries, counted as documented; the replay of view output ignores the setting | F-007 |
| ENG-1 | Inputs that don't change are built once | both | Partial | no input was wrongly treated as unchanged; some builds go to disk, some joins are turned the wrong way | F-004, F-005, F-010 |
| ENG-2 | Keyed state with lookup, can go to disk | `sub:recursion-exec` | Partial | 800 rounds next to a state of 64,000 rows on disk add 0.14 s to 200 rounds; the lookup join and full reads are slow | F-002, F-003, F-009 |
| ENG-3 | Little work per round | `sub:recursion-exec` | Partial | 7 and 13 µs per round in the two measured queries; 1.3 ms with an aggregate before a join | F-004 |
| ENG-11 | Result doesn't depend on workers, batches or memory | both | Met | 1 to 8 workers, batches of 7 to 2,048 rows, limits from 256 KiB | – |
| ENG-12 | Memory is charged and limited | `sub:recursion-exec` | Met | errors instead of overruns, nothing left charged, no spill files left; one overcharge | F-003 |
| DBSP-1 | Views refuse `USING KEY` | `sub:bind-plan` | Met | clear error | – |
| Gates | Tests and docs of the plan | both | Partial | all pass; the shapes of F-001 to F-007 are missing | F-010 |

## 4. Canonical findings

### F-001: Each correlated subquery in a step makes the plan three times larger

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance
- **Slice / Req:** `sub:bind-plan` / REC-2, ENG-1
- **Location:** `src/sql/planner.rs:828-834`, `:1658-1678`
- **Issue:** When several parts of a plan read the same intermediate result, the planner normally stores it once. It skips this for everything that depends on the recursive table. Such a part is planned again for each reader. A correlated scalar subquery reads its input three times, so each further one multiplies the plan by three, and all copies run in every round. A CTE inside the step that is joined with itself doubles it at each level.
- **Evidence:** lines of `EXPLAIN` for a step with `k` conditions of the form `(SELECT COUNT(*) FROM edges x WHERE x.src = e.dst AND x.w > i) >= 0`, and the time of the query on a table with 3 rows:

  | Subqueries | 1 | 2 | 3 | 4 | 5 | 6 | 7 |
  | --- | --- | --- | --- | --- | --- | --- | --- |
  | Lines of the plan | 56 | 165 | 483 | 1,431 | 4,269 | 12,777 | 38,295 |
  | Time | 0.004 s | 0.004 s | 0.009 s | 0.035 s | 0.10 s | 0.38 s | – |

  With nested CTEs in a keyed step, 8 levels give 2,820 lines.
- **Fix and test:** Store results with several readers once per round. Test that the number of stages grows evenly with the number of subqueries.
- **At HEAD:** fixed for `USING KEY` (`crates/fdb-query/src/sql/planner.rs:1911`, since `9af53f1`). Open for loops without a key, with the same numbers as above.

### F-002: The keyed lookup join is slower than the join it replaces

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance
- **Slice / Req:** `sub:recursion-exec` / ENG-2
- **Location:** `src/exec/pipeline/join/keyed.rs:104-114`
- **Issue:** For inner and left joins, and for `EXISTS` with further conditions, the lookup sends each match on as its own batch of one row. Every later operator, the check for duplicate keys and the state itself then work row by row.
- **Evidence:** connected components by smallest label, in groups of 10 vertices, 1 worker, 1 GiB. Writing `s.v + 0 = m.v` instead of `s.v = m.v` turns the lookup off:

  | Vertices | With lookup | Without lookup |
  | --- | --- | --- |
  | 50,000 | 6.4 s | 1.0 s |
  | 200,000 | more than 40 s (stopped) | 12 s (while being traced) |

- **Fix and test:** Collect the matches of a batch and build the output once. Test that the number of output batches stays near rows divided by batch size.
- **At HEAD:** fixed by `bdea898`, `crates/fdb-query/src/exec/pipeline/join/keyed.rs:134`. There the lookup is the faster one (1.6 against 4.6 s, both while being traced).

### F-003: A step that reads the whole state is slow and fills the memory limit

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance, resources
- **Slice / Req:** `sub:recursion-exec` / ENG-2, ENG-12
- **Location:** `src/exec/pipeline/keyed_state.rs:115-145`, `:233`, `:302`
- **Issue:** Two causes add up.
  - Reading the state cuts out every row as its own small batch and then joins them together again.
  - If a step returns all rows but only a few differ, only those are stored. Yet the state is charged for the size of the whole incoming batch, until the last row of that batch is replaced. After some rounds it counts as full and moves to disk, and it never moves back.
- **Evidence:**
  - A state of 100,000 rows with 3 columns, read and returned in each round, 100 rows changed: 5.8 s for 15 rounds, 27.9 s for 60 rounds, so about 0.4 s per round.
  - With 20,000 rows, 60 rounds and a limit of 16 MB, the query writes 312 spill files and takes 9.0 s. With 1 GB it takes 5.2 s. The same loop returning only the changed rows takes 1.1 s at 16 MB, with 14 files.
- **Fix and test:** Gather the live rows of all batches in one step. Charge the batch that is really stored. Test that a small state stays in memory over 500 rounds.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/keyed_state.rs:124-154`, `:254`, `:326`. 15 rounds take 6.2 s; 312 files and 12 s at 16 MB.

### F-004: A loop with an aggregate before a join always writes to disk

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance
- **Slice / Req:** `sub:recursion-exec` / ENG-1, ENG-3
- **Location:** `src/exec/pipeline/plan.rs:1645-1650`, `src/exec/pipeline/join/build.rs:728-731`
- **Issue:** The side of a join that doesn't change is built before the first round. At that time, the size of the other side is not known if it comes from an aggregate, `DISTINCT`, a window or a sort inside the step. The code then assumes the largest possible number, so the memory request is always refused. The finished table is thrown away and written to disk, whatever the limit is. After that, every round writes and reads files.
- **Evidence:** 1,000 rounds, limit 1 GiB. In both queries each round joins one row with table `n`; in the first, a `MIN ... GROUP BY` comes before it:

  | Rows in `n` | With aggregate | Spill files | Without aggregate | Spill files |
  | --- | --- | --- | --- | --- |
  | 20,000 | 1.35 s | 1,065 | 0.03 s | 0 |
  | 200,000 | 2.29 s | 1,065 | 0.14 s | 0 |

  That is 1.3 to 2.3 ms per round. The plan's target for a round with one row is 20 µs.
- **Fix and test:** Use a fixed allowance, such as one block, if the size isn't known yet. Test this query at the default limit and require 0 spilled bytes.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/plan.rs:2084`. The same 1,065 files, 1.7 and 4.3 s.

### F-005: A join on part of the key rebuilds the state in every round

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance
- **Slice / Req:** `sub:bind-plan` / ENG-1
- **Location:** `src/sql/planner.rs:1898`
- **Issue:** If `recurring.r` is on the left of an inner join, the planner swaps the two sides so that the state can be looked up. It doesn't check first whether the join covers the whole key. If it doesn't, no lookup is possible. Each round then builds a hash table over the state and reads all of the other table, which could have been built once.
- **Evidence:** `USING KEY (a, b)`, `recurring.r s JOIN e ON e.src = s.b`, 300,200 edges, 200 rounds: 0.88 s. The same query with the working table `r` instead of `recurring.r` keeps the order and takes 0.05 s.
- **Fix and test:** Swap only if the lookup applies. Test the plan for a join on part of the key. F-004 doesn't affect this query, but should be fixed first for others.
- **At HEAD:** open, `crates/fdb-query/src/sql/planner.rs:2220-2230`, 2.3 against 0.2 s.

### F-006: A keyed loop that starts with no rows never runs its step

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong results
- **Slice / Req:** both / REC-3
- **Location:** `src/exec/pipeline/recursive.rs:380`, `src/sql/opt/rewrite.rs:1782-1784`
- **Issue:** The spec (section 4.4, marked as normative) evaluates the step at least once and stops when it changes nothing. The code stops as soon as the start is empty, and the optimizer removes the whole loop if it can see that. For most steps this makes no difference. A step that counts, or that reads other tables, can return rows without any input.
- **Evidence:** with an empty table `seeds`, this returns no row. By the spec it is `(1, 1)`: the first round inserts `(1, 0)`, the second one counts that row.

  ```sql
  WITH RECURSIVE r(k, n) USING KEY (k) AS (
    SELECT v, CAST(0 AS BIGINT) FROM seeds
    UNION SELECT CAST(1 AS BIGINT), COUNT(*) FROM r
  ) SELECT * FROM r;
  ```

  The same happens with `SELECT 1, 0 WHERE FALSE` as the start.
- **Fix and test:** For keyed loops, stop on an empty working table only after the first step, and don't remove the loop in the optimizer. Or change the spec and say so in `docs/SQL.md`. Test both queries.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/recursive.rs:780`, `crates/fdb-query/src/sql/opt/rewrite.rs:2039`, same result.

### F-007: The replay of a view's output ignores the configured round limit

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Availability
- **Slice / Req:** Auditor, `sub:bind-plan` / REC-4
- **Location:** `src/db/view_replication.rs:231-241`, compared with `src/db/views.rs:861`
- **Issue:** This commit makes the limit for recursive views configurable (`exec.max_recursion_rounds`). The normal update of a view uses it. The replay, which computes the durable output again if the queue overflowed, creates its own settings and keeps the default of 10,000. If a commit needed more rounds, the replay fails each time. Readers of the slot wait without an error, and only the statistics show the cause.
- **Evidence:** limit 20,000, one commit with a chain of 11,000 edges and 30,000 other rows at a memory limit of 4 MB. The commit succeeds and the view is right. The slot stays at commit 1 of 3 for the 25 s of the test, with the last error "recursive CTE 'p' exceeded max_recursion_rounds limit of 10000 (reached 10001)". With a chain of 1,000 or 4,000 edges, the replay finishes.
- **Fix and test:** Create these settings in one place for both uses. Test a replay with a configured limit below and above the default.
- **At HEAD:** open, `src/db/view_replication.rs:258-267`, same result.

### F-008: Three problems when names and recursive queries are nested

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Correctness, errors, performance
- **Slice / Req:** `sub:bind-plan` / REC-3
- **Location:** `src/sql/binder/scope.rs:298-301`, `src/sql/binder/query.rs:81-118`, `:263-274`
- **Issue and evidence:**
  - `"recurring".r` with quotes silently reads the working table instead of the state. A count over it gave 1 instead of 2.
  - A `WITH RECURSIVE` inside the step that reads the outer keyed table fails with a misleading error, or with an internal one: "PlanGraph validation failed: escaped RecursiveSelfRef".
  - Recursive queries nested in the step of another one are bound three times per level. `EXPLAIN` takes 0.01 s at 4 levels and 0.23 s at 8 levels.
- **Fix and test:** Refuse unknown names before the dot, find the recursive branches from the syntax tree, and test each case.
- **At HEAD:** all three are fixed. The quoted name is refused, the nested query returns `(1, 2)`, and 9 levels take 0.003 s.

### F-009: `NOT IN` on the state reads all of it in every round

- **Severity:** Low
- **Confidence:** High (measured)
- **Category:** Performance
- **Slice / Req:** `sub:recursion-exec` / ENG-2
- **Location:** `src/sql/planner.rs` (`state_lookup`), planned as a nested loop join
- **Issue:** `NOT EXISTS` on the key becomes a lookup. `c.v NOT IN (SELECT v FROM recurring.p)` becomes a nested loop over the whole state, also with `WHERE v IS NOT NULL`. `EXPLAIN` shows this as `[recurring scan O(|S|)/round]`, so it is visible, but this is the usual way to write it.
- **Evidence:** a chain with one new row per round:

  | Rounds | `NOT EXISTS` | `NOT IN` | `NOT IN` without NULLs |
  | --- | --- | --- | --- |
  | 1,000 | 0.01 s | 0.4 s | 0.4 s |
  | 2,000 | 0.03 s | 1.2 s | 1.0 s |
  | 4,000 | 0.04 s | 4.2 s | 3.6 s |

- **Fix and test:** Use the lookup if neither side can be NULL, and otherwise remember whether the state contains a NULL key. At least recommend `NOT EXISTS` in `docs/SQL.md`.
- **At HEAD:** open, 5.2 s for 4,000 rounds.

### F-010: Gaps in the tests

- **Severity:** Low
- **Confidence:** Medium (read)
- **Category:** Tests
- **Slice / Req:** both / gates
- **Location:** `tests/graph_sql_tests.rs:264`, `:347`, `:977-987`, `:996`, `:1063`, `:1314`, `tests/dbsp_circuit_tests.rs:1492-1499`
- **Issue and evidence:**
  - All graph tests use one batch size (32).
  - The tests for little memory check that something was written to disk, not that the state was. No test requires that nothing is written at the default limit, so F-003 and F-004 pass.
  - Several tests for refused queries accept any error.
  - The test for time per round is ignored in normal runs.
  - The plan allows building the changing side if the other one is more than 16 times larger. This is missing, and the results file says so.
- **Fix and test:** Add the cases from section 6.
- **At HEAD:** not checked.

## 5. Prioritized remediation plan

**Tier 1: wrong results and stuck readers**

1. F-006: run the step at least once in keyed loops, or change the spec (open at HEAD)
2. F-007: use the configured limit in the replay (open)

**Tier 2: cost**

3. F-004: don't write small tables to disk in loops with an aggregate (open)
4. F-003: read and charge the state by what it holds (open)
5. F-001: store shared results once per round, also without `USING KEY` (open for those)
6. F-005: swap the sides only for a lookup (open)
7. F-009: use the lookup for `NOT IN` (open)
8. F-010: tests
9. F-002 and F-008: fixed at HEAD

## 6. Adversarial tests to add

1. Each of the ten graph queries at the default memory limit: 0 spilled bytes.
2. Connected components with the lookup and with `s.v + 0 = m.v`: same rows, and the lookup isn't slower.
3. A keyed loop with an empty start and a step that counts, reads another table or reads `recurring`.
4. A step with 1 to 6 correlated subqueries: the number of stages grows evenly.
5. A recursive view with a slot, a raised round limit and a forced replay of more than 10,000 rounds.
6. Generated loops compared with a plain evaluation round by round, as in this audit, at batch sizes 1, 7, 32 and 2,048.
7. A state that changes few rows in each of 500 rounds: its charged memory stays the same.

## 7. Validation results

| Check | Result |
| --- | --- |
| Targeted tests (`graph_sql_tests`, `zz_recursion`, `sql_query_tests`, `sql_optimizer_tests`, `dbsp_circuit_tests`, and the unit tests of `sql`, `exec::pipeline::{join,plan,spool,scheduler}`, `exec::profile`, `exec::spill::spine`) | 262 passed, 0 failed, 1 ignored (timing, measured separately) |
| 14,650 recursive queries against the reference, 25,400 runs | 25,031 as expected, including all expected errors for duplicate keys; 369 stopped by the memory limit; 0 different |
| Random changes to views, including recursive ones | 2,532 comparisons, 0 wrong |
| 100,000 rounds on a path | 0.74 s reachability, 1.32 s keyed BFS with `NOT EXISTS`, 1.78 s with `LEFT JOIN` |
| A CTE with `LIMIT` used twice in a step | 150 runs with 4 workers, always the right count |
| The same queries at HEAD | 10,000 runs, 1 different (see below), 33 stopped by the memory limit |

**Notes:**

- If a table that doesn't change is larger than the memory, each round reads all of it from disk: 128 rounds over 14 MB took 6 to 9 s. The plan accepts this.
- At HEAD, a filter on the key of the result is applied inside the loop. This can hide the error for duplicate keys in rows that are filtered out. It comes from a later commit.

**Not verified:**

- The full test suite was not run, at the user's request.
- One reviewer suspected that a loop can fail if its working table first fits in memory and later doesn't. This was not tested on its own.
- Recursive queries with parameters were not part of the generated ones.
