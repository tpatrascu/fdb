# Audit report: `0865cff`

**graph G3 implementation**

- **Target:** `0865cff70e3ffa065e5adcc35e40aba4167b4644` (2026-12-21 12:51:16 +0200), range `0865cff^..0865cff`, without uncommitted changes
- **Plan / spec:** `plans/graph/graph_plan.md`, phase G3 (steps G3.1 to G3.5 and the verification gates); `specs/graph_reqs.md` for `TYP-1`, `TYP-2`, `TYP-3`, `QRY-1`, `QRY-5` (arrays), `AGG-3`, `ENG-7`, `FN-3`
- **Method:** Two reviewers read one half of the commit each. The auditor built the commit, ran targeted tests, and checked the reviewers' findings by running them at this commit and at HEAD. Generated queries were compared with a reference written for this audit in Python, following `docs/SQL.md`
- **Line numbers:** those of `0865cff`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec` and `src/sql` are mostly in `crates/fdb-query/src`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit adds arrays, `unnest`, `generate_series`, `LATERAL`, `ARRAY_AGG`, `STRING_AGG`, `hash64` and `random`. The array functions themselves are solid: 27,000 runs of generated queries gave no wrong row. 16 of them failed with an internal error that has a single cause (F-006).

The serious problems are around these functions:

- **`random()` is treated like an ordinary function.** `WHERE x > random()` draws one number for the whole table and keeps all rows or none. The same goes for `DELETE`. Conditions with `random()` are also moved below `GROUP BY`, which changes the counts. In recursive queries, rows disappear.
- **`WHERE` doesn't protect a `LATERAL` part.** `WHERE t.d <> 0` doesn't prevent a division by zero in `LATERAL (SELECT 10 / t.d)`, and the work is done for excluded rows too.
- **`unnest` of one long array takes quadratic time and a lot of memory.** 100,000 elements take 28 seconds. With a memory limit of 32 MB, 20,000 elements use about 380 MB.

All five findings rated High are still open at HEAD. Only the memory use of `unnest` is fixed there.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 5 | 7 | 4 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:array-values` | `src/types.rs`, `src/sql/{types,expr}.rs`, `src/sql/binder/expr.rs`, `src/exec/{vec_expr/**,xxh3,batch,join_core}.rs`, `src/index/key.rs`, `src/cdc/codec.rs`, `src/exec/spill/**`, `src/dbsp/**`, `src/db/catalog.rs` | TYP-1, TYP-2, QRY-5, ENG-7, FN-3 |
| `sub:lateral-agg` | `src/exec/pipeline/**`, `src/sql/binder/**`, `src/sql/ir/**`, `src/sql/opt/**`, `src/sql/{planner,executor,mod}.rs`, `tests/{sql_query,graph_sql}_tests.rs` | TYP-3, QRY-1, AGG-3 |
| Auditor | the seams: `random()` in the optimizer and in scans, arrays in windows and views, memory | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| TYP-1 | Array type up to depth 4, literals, casts | `sub:array-values` | Partial | depth, casts, order and text form are right; mixed number types are refused | F-006, F-013 |
| TYP-2 | Array operators and functions | `sub:array-values` | Partial | no difference in generated queries; appending a decimal number changes it | F-007, F-008 |
| TYP-3 | `generate_series`, `unnest`, ordinality | `sub:lateral-agg` | Partial | right results, also at the ends of the number range; chunks aren't limited by size | F-005, F-011 |
| QRY-1 | `LATERAL` | `sub:lateral-agg` | Partial | no difference in 4,200 runs; false errors with `WHERE` | F-004, F-014 |
| QRY-5 | `= ANY`, `<> ALL` on arrays | `sub:array-values` | Met | no difference, including all cases with `NULL`; slow for constants | F-008 |
| AGG-3 | `ARRAY_AGG`, `STRING_AGG` | `sub:lateral-agg` | Partial | right with `ORDER BY`, `DISTINCT`, `FILTER`, several workers and spilling; two clauses are ignored | F-009, F-010, F-015 |
| ENG-7 | Arrays as keys, on disk, and in memory accounting | both | Partial | keys are right in joins, groups, sorts and views; one error and two memory overruns | F-005, F-006, F-008 |
| FN-3 | `hash64`, `random`, `setseed` | both | Broken | `hash64` is right and equal for equal numbers; `random()` isn't evaluated per row | F-001, F-002, F-003, F-012 |
| Gates | Tests and docs of the plan | both | Partial | all pass; gaps in F-016 | F-016 |

## 4. Canonical findings

### F-001: A filter that compares a column with `random()` draws one number per scan

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Wrong results, data loss
- **Slice / Req:** `sub:array-values` / FN-3
- **Location:** `src/sql/expr.rs:2494`, used at `:2400` and `:2404`; same check in `src/sql/opt/access_path.rs:233-386` and `src/sql/planner.rs:2430`
- **Issue:** The scan turns `column > constant` into a fast filter. An expression counts as constant if it has no column. `random()` has none, so it is evaluated once before the scan. Keys of indexes are chosen the same way.
- **Evidence:** 1,000 rows with `x = 0.5`:

  | Statement | Expected | Result |
  | --- | --- | --- |
  | `SELECT COUNT(*) ... WHERE x > random()`, 12 times | about 500 | 0 or 1,000 |
  | `... WHERE x + 0 > random()`, 12 times | about 500 | 472 to 535 |
  | `DELETE ... WHERE x > random()`, 8 times | about 500 left | 0 or 1,000 left |

- **Fix and test:** An expression with `random()` is never constant. Use one shared check in all of these places. Test samples in `SELECT`, `DELETE` and `UPDATE`, with and without an index.
- **At HEAD:** open, `crates/fdb-query/src/sql/expr.rs:3006`. Only native functions are excluded there.

### F-002: Conditions with `random()` are moved below `GROUP BY`, `DISTINCT` and windows

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Wrong results
- **Slice / Req:** both / FN-3
- **Location:** `src/sql/opt/rewrite.rs:1044` (`DISTINCT`), `:1053` (`GROUP BY`), `:1091` (windows)
- **Issue:** The optimizer moves a condition down if it only uses group columns. With `random()`, the condition then removes single rows instead of whole groups.
- **Evidence:** one group of 1,000 rows:

  | Query | Expected | Result |
  | --- | --- | --- |
  | `GROUP BY g HAVING g + random() < 1.5` | count 1,000, or no row | count 472 to 520 |
  | the same over `COUNT(*) OVER (PARTITION BY g)` | 1,000 or no row | 490 to 543 |
  | `SELECT DISTINCT g`, then `g + random() < 1.01` | a row in 1% of the runs | a row in all 12 runs |

  Two equal conditions `x + 0 > random() AND x + 0 > random()` are also merged into one: about 500 rows stay instead of 250.
- **Fix and test:** Leave conditions with `random()` where they are and don't merge them. Test the queries above.
- **At HEAD:** open, `crates/fdb-query/src/sql/opt/rewrite.rs:1146-1240`, same results.

### F-003: In recursive queries, `random()` before a `LATERAL` makes rows disappear

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Wrong results
- **Slice / Req:** `sub:lateral-agg` / FN-3, QRY-1
- **Location:** `src/sql/planner.rs:824-850`, `:1707-1731`, `src/sql/opt/decorrelate.rs:189-224`
- **Issue:** A `LATERAL` is executed as a join, and both sides read the outer rows. Within a recursive step, the outer part is computed twice, so `random()` gives different numbers on the two sides, and the join finds nothing. This is the same double planning as F-001 in `review/7a508be`. There it only cost time.
- **Evidence:** 100 random walkers, 3 steps. Each step draws `random() AS r` and picks an edge with `LATERAL (... WHERE e.lo <= k.r ORDER BY e.lo DESC LIMIT 1)`. Expected are 100 rows for each of the steps 0 to 3. The result has only step 0. Outside of a recursion, the same join returns all 100 rows.
- **Fix and test:** Store results with several readers once per round. Test the query above.
- **At HEAD:** open for recursion without `USING KEY`, `crates/fdb-query/src/sql/planner.rs:1911`, same result.

### F-004: `WHERE` on the outer table doesn't limit a `LATERAL` part

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** False errors, performance
- **Slice / Req:** `sub:lateral-agg` / QRY-1, TYP-3
- **Location:** `src/sql/opt/decorrelate.rs:189-194`, `:345-361`, `src/sql/opt/rewrite.rs:648-1150`
- **Issue:** The `LATERAL` part is computed for the distinct values of the outer table before `WHERE` applies. For table functions, the optimizer has no rule to move a condition below them, and that includes the join condition of tables before it.
- **Evidence:** table `t` with `d` = 2, 0 and 5:
  - `SELECT t.id, s.q FROM t CROSS JOIN LATERAL (SELECT 10 / t.d AS q) s WHERE t.d <> 0` fails with "division by zero". Expected: `(1, 5)` and `(3, 2)`, as without `LATERAL`.
  - `FROM t, generate_series(1, 4, t.d) AS g(g) WHERE t.d <> 0` fails with "generate_series step cannot be zero".
  - Tables `a` and `b` with 6,000 rows each:

    | Query | Time |
    | --- | --- |
    | `FROM a, b, generate_series(1, a.n) AS g(g) WHERE a.id = b.id` | 2.5 s |
    | `FROM a JOIN b ON a.id = b.id CROSS JOIN generate_series(1, a.n) AS g(g)` | 0.016 s |
    | `LATERAL (SELECT COUNT(*) FROM b WHERE b.id < a.id)` with `WHERE a.id = 5` | 0.74 s |
    | the same with the condition in a subquery | 0.001 s |

- **Fix and test:** Move conditions that only use outer columns into the outer side before `LATERAL` is rewritten, and add a rule for table functions. Test the queries above and the shape of their plans.
- **At HEAD:** open, `crates/fdb-query/src/sql/opt/rewrite.rs:724-1274`, same errors.

### F-005: `unnest` copies the whole array for every element

- **Severity:** High
- **Confidence:** High (measured)
- **Category:** Performance, memory
- **Slice / Req:** `sub:lateral-agg` / TYP-3, ENG-7
- **Location:** `src/exec/pipeline/table_func.rs:366-386`, `src/sql/planner.rs:1047-1057`
- **Issue:** Each output row carries all columns of its input row, including the array that is being unpacked, even if nobody reads it. The chunks are only limited by their number of rows, and the memory isn't charged.
- **Evidence:** `SELECT COUNT(*), SUM(u) FROM (SELECT ARRAY_AGG(x) AS a FROM ...) q, unnest(q.a) AS u`

  | Elements | This commit | HEAD |
  | --- | --- | --- |
  | 12,500 | 0.47 s | 0.05 s |
  | 25,000 | 1.9 s | 0.15 s |
  | 50,000 | 7.4 s | 0.56 s |
  | 100,000 | 28 s | 3.2 s |

  The same 50,000 values in 500 arrays take 0.015 s including the aggregation. With a limit of 32 MB, 20,000 elements use about 380 MB of real memory. Written as `LATERAL (SELECT u FROM unnest(q.a) AS u)`, 20,000 elements take 10 s.
- **Fix and test:** Drop columns that nothing above needs, limit chunks by size and reserve the memory. Test that 200,000 elements take about twice as long as 100,000.
- **At HEAD:** the memory is limited (`crates/fdb-query/src/exec/pipeline/table_func.rs:413-469`). The time is still quadratic, and the `LATERAL (SELECT ...)` form still takes 8.6 s for 20,000 elements.

### F-006: Windows and `ARRAY_AGG` fail on nested arrays with `NULL`

- **Severity:** Medium
- **Confidence:** High (reproduced, cause read)
- **Category:** Correctness, errors
- **Slice / Req:** Auditor / ENG-7, TYP-1
- **Location:** `src/exec/batch.rs:2354`
- **Issue:** When rows are copied out of a batch, the start of an empty range is taken as 0: `let base = if len == 0 { 0 } else { src_offsets[offset] }`. If the empty range lies behind other values, the copied list points past its end.
- **Evidence:** 20,000 rows, default settings, 1 and 4 workers:

  ```sql
  SELECT id, ROW_NUMBER() OVER (ORDER BY aa) FROM (
    SELECT id, CASE WHEN id > 15000 THEN ARRAY[ARRAY[id, x]] ELSE CAST(NULL AS BIGINT[][]) END AS aa FROM t
  ) q;
  ```

  This fails with "Max offset of 10000 exceeds length of values 0". It needs arrays with a depth of at least 2 and a run of rows without values. The generated queries hit it 16 times in 27,000 runs, in windows and in `ARRAY_AGG`. They never returned wrong rows.
- **Fix and test:** Always use `src_offsets[offset]`. Add a unit test that copies each range of a nested list, including empty ones.
- **At HEAD:** open, `crates/fdb-query/src/exec/batch.rs:2400`, same error.

### F-007: Appending a decimal number to an integer array cuts it off

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong results
- **Slice / Req:** `sub:array-values` / TYP-2
- **Location:** `src/sql/binder/expr.rs:1170-1245`, `src/sql/expr.rs:1864`, `:1890`, `src/exec/vec_expr/array.rs:495`
- **Issue and evidence:** `ARRAY[1,2] || 2.7` and `array_append(ARRAY[1,2], 2.7)` return `{1,2,2}`, and `array_prepend(0.9, ARRAY[1])` returns `{0,1}`. There is no error. Two arrays with these types can't be joined at all, so the two forms don't agree.
- **Fix and test:** Find a common type or refuse the expression. Test all three forms.
- **At HEAD:** fixed, "got 2.7 in an expression of type INT64; add an explicit CAST".

### F-008: Constant arrays are copied for each row

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance, memory
- **Slice / Req:** `sub:array-values` / TYP-2, QRY-5, ENG-7
- **Location:** `src/exec/vec_expr/array.rs:1097-1125`, `src/exec/batch.rs:2836-2839`
- **Issue:** The fast paths only apply if the array comes from a column. A constant or parameter is copied completely for each row. `||` with a constant array builds it once for all rows of the batch at the same time, without charging the memory.
- **Evidence:** 20,000 rows:

  | Query | Time |
  | --- | --- |
  | `x IN (...)` with 4,000 numbers | 0.006 s |
  | `x = ANY (...)` with the same numbers as an array | 0.9 s |
  | `ARRAY_CONTAINS(..., x)` | 0.9 s |
  | `... @> ARRAY[x]` | 6.0 s |
  | `<array with 10,000 numbers> \|\| id` | 9.7 s, 1.8 GB of real memory at a limit of 64 MB |

- **Fix and test:** Read the constant in place, build a hash set for `= ANY`, and split the batch by output size. Test `= ANY` with a constant against `IN`, and the real memory of the last query.
- **At HEAD:** open, `crates/fdb-query/src/exec/vec_expr/array.rs:1098`, `crates/fdb-query/src/exec/batch.rs:3037`, same numbers.

### F-009: `IGNORE NULLS` and `WITHIN GROUP` are silently ignored

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong results
- **Slice / Req:** `sub:lateral-agg` / AGG-3
- **Location:** `src/sql/binder/aggregate.rs:1084-1260`
- **Issue and evidence:** `SELECT ARRAY_AGG(v) IGNORE NULLS` keeps the `NULL`: `{3,NULL,1}`. `STRING_AGG(s, ',') WITHIN GROUP (ORDER BY s)` returns `c,x,a` instead of `a,c,x`. The docs list `IGNORE NULLS` as not supported, so an error would be right.
- **Fix and test:** Refuse both clauses, and test for the error.
- **At HEAD:** `WITHIN GROUP` is refused. `IGNORE NULLS` is still ignored.

### F-010: `ARRAY_AGG(DISTINCT ...)` keeps all duplicates in memory

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Memory
- **Slice / Req:** `sub:lateral-agg` / AGG-3
- **Location:** `src/exec/pipeline/agg/acc.rs:1144-1160`, `:1382-1390`
- **Issue and evidence:** Duplicates are only removed at the end. With a limit of 32 MB, `ARRAY_AGG(DISTINCT v)` over 1,000,000 rows with 5 different values fails with "memory limit exceeded". `COUNT(DISTINCT v)` works. The set that is used to remove the duplicates isn't charged.
- **Fix and test:** Remove duplicates while collecting. Test the query above.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/agg/bag.rs:432`, same error.

### F-011: A streamed query with a long series writes all of it to disk first

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Resources
- **Slice / Req:** `sub:lateral-agg` / TYP-3
- **Location:** `src/exec/pipeline/scheduler/mod.rs:1099-1113`
- **Issue and evidence:** `FROM one CROSS JOIN LATERAL generate_series(one.x, 20000000)` through `execute_stream`, memory limit 32 MB: the first rows arrive after 148 MB have been written to disk. The amount grows with the length of the series. Without `LATERAL`, or if the series doesn't use a column, rows arrive at once.
- **Fix and test:** Let the operator stop in the middle of an input row and continue later. Test that no spill file exists when the first batch arrives.
- **At HEAD:** open by reading, `crates/fdb-query/src/exec/pipeline/scheduler/mod.rs:1150-1157`.

### F-012: Equal outer rows share one random choice in `LATERAL`

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong results, documentation
- **Slice / Req:** `sub:lateral-agg` / FN-3, QRY-1
- **Location:** `src/sql/opt/decorrelate.rs:189-194`
- **Issue and evidence:** The `LATERAL` part is computed once per distinct outer value. 1,000 walkers on the same vertex with two edges and `ORDER BY random() LIMIT 1` all take the same edge. One would expect a choice per row. The docs recommend `hash64` for repeatable samples, but don't mention this.
- **Fix and test:** Add a row number to the distinct values if the inner part uses `random()`. Test that both edges are taken.
- **At HEAD:** open, `crates/fdb-query/src/sql/opt/decorrelate.rs:188`. The fix exists there, but only applies if a native function is involved.

### F-013: Number types don't combine as documented

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Correctness, documentation
- **Slice / Req:** `sub:array-values` / TYP-1, FN-3
- **Location:** `src/sql/binder/expr.rs:1444`, `src/sql/binder/query.rs:999`
- **Issue and evidence:**
  - `SELECT ARRAY[1, 2.5]` is refused.
  - `SELECT ARRAY[k] ... UNION ALL SELECT ARRAY[x]` with `INT` and `BIGINT` is refused, although `docs/SQL.md` says it gives `BIGINT[]`.
  - `hash64(id) % 10`, the usual way to take a sample, fails with "out of range for INT64" for about half of all values. `hash64(id) % CAST(10 AS BIGINT UNSIGNED)` works.
- **Fix and test:** Use the same rules as for `UNION` of single values, or correct the docs. Mention the cast next to `hash64`.
- **At HEAD:** open, same errors.

### F-014: Small errors with limits and seeds

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Correctness, errors
- **Slice / Req:** both / QRY-1, FN-3
- **Location:** `src/sql/opt/decorrelate.rs:1128-1195`, `src/sql/executor.rs:359`
- **Issue and evidence:**
  - `LIMIT -1` in a correlated `LATERAL` returns no rows instead of an error. `LIMIT 9223372036854775807 OFFSET 1` fails with an overflow.
  - `SELECT setseed(0.42)` through `execute_stream` doesn't set the seed of the session.
  - `EXISTS (SELECT 1 FROM generate_series(1, 9000000000000) AS g)` doesn't stop at the first row (ended after 6 s).
- **Fix and test:** Check the limit once at the start, store the seed when the stream ends, and stop `EXISTS` after one row.
- **At HEAD:** open. The seed was only checked by reading.

### F-015: `STRING_AGG` with different separators depends on the order of the rows

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Determinism
- **Slice / Req:** `sub:lateral-agg` / AGG-3
- **Location:** `src/exec/pipeline/agg/acc.rs:1246-1254`
- **Issue and evidence:** For rows with the same sort key and the same text, the separator isn't used to order them. `STRING_AGG(v, s ORDER BY k)` returned `a+a*a` at this commit and `a+a-a` at HEAD for the same rows.
- **Fix and test:** Use the separator as the last sort key.
- **At HEAD:** fixed.

### F-016: Gaps in the tests

- **Severity:** Low
- **Confidence:** Medium (read)
- **Category:** Tests
- **Slice / Req:** both / gates
- **Location:** `tests/sql_query_tests.rs:1577`, `:1804`, `:2101`
- **Issue and evidence:**
  - `src/index/key.rs` and `src/exec/pipeline/table_func.rs` have no unit tests. Nothing tests the order of array keys or the copying of nested arrays directly (F-006).
  - Two tests with "spill" in their name don't check that anything was written to disk. One checks only the number of rows of a query with `LIMIT 5`.
  - No test contains a fixed `hash64` value, although the values are meant to stay the same between releases.
  - `random()` is only tested in the select list.
  - No `LATERAL` test has a `WHERE` on the outer table, an `OFFSET` or repeated outer values.
- **Fix and test:** Add the cases from section 6.
- **At HEAD:** there is still no fixed `hash64` value. The rest wasn't checked.

## 5. Prioritized remediation plan

**Tier 1: wrong results, lost rows, false errors**

1. F-001: `random()` is never a constant; affects `DELETE` and `UPDATE` (open at HEAD)
2. F-002: don't move or merge conditions with `random()` (open)
3. F-003: compute shared parts of a recursive step once (open)
4. F-004: apply `WHERE` before `LATERAL` (open)
5. F-005: don't copy the array in `unnest` (time open)

**Tier 2**

6. F-006: one-line fix for nested arrays (open)
7. F-012, F-009: random choice per row, refuse `IGNORE NULLS` (open)
8. F-008, F-010, F-011: memory and time with constants, duplicates and streams (open)
9. F-013, F-014, F-016: types, limits, tests (open)
10. F-007, F-015: fixed at HEAD

## 6. Adversarial tests to add

1. `random()` in each place a condition can be: scan, index key, `HAVING`, above `DISTINCT` and windows, join, `DELETE`, `UPDATE`. Check that the share of rows lies in a range.
2. Random walks with repeated start vertices, in and outside of a recursion: the number of rows per step stays the same.
3. `LATERAL` and table functions with a `WHERE` that excludes rows which would cause an error.
4. Generated `LATERAL` queries compared with a loop over the outer rows, as in this audit.
5. Copying each range of a nested array, with `NULL`, empty and sliced arrays.
6. `unnest`, `= ANY` and `||` with arrays of 1,000 and 100,000 elements: time and real memory.
7. Fixed `hash64` values for each type.

## 7. Validation results

| Check | Result |
| --- | --- |
| Targeted tests (`graph_sql_tests`, `sql_query_tests`, `sql_optimizer_tests`, and the unit tests of `sql`, `types`, `exec::vec_expr`, `exec::pipeline::agg`, `exec::xxh3`, `cdc::codec`, `exec::spill::run_file`) | 255 passed, 0 failed, 1 ignored |
| 9,000 generated queries (arrays, arrays as keys, aggregates, `LATERAL`), each in 3 settings: 1 and 4 workers, batches of 7 to 2,048 rows, 400 kB to 256 MB | 27,000 runs: 26,984 as expected, 16 failed because of F-006, 0 wrong |
| Views with array columns and array keys against the same query, with random writes, restarts and a limit of 3 MB | 1,764 comparisons, 0 different |
| `generate_series` at both ends of `BIGINT`, with timestamps and very long series under `LIMIT` | as expected |
| The same kinds of queries at HEAD | 7,200 queries, 7,181 as expected, 19 failed because of F-006, 0 wrong |

**Checked and not confirmed:**

- A reviewer expected `ARRAY_AGG(... ORDER BY COALESCE(bigint, double))` to sort differently from a normal `ORDER BY`. Both sort the same way. That they sort numbers as text here is an older problem, which is fixed at HEAD.
- Memory estimates for list columns look too rough in the code. Sorting, grouping and windows over 100,000 arrays still worked with a limit of 1 MB.

**Not verified:**

- The full test suite was not run, at the user's request.
- The memory for the result of `ARRAY_AGG` after spilling isn't charged according to a reviewer. This was not measured.
- Parameters with array values were not part of the generated queries.
