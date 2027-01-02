# Audit report: `3360a04`

**graph G6 implementation**

- **Target:** `3360a046367d5d7eddb30d823f1424dd9e478648` (2026-12-21 22:08:51 +0200), range `3360a04^..3360a04`, without uncommitted changes
- **Plan / spec:** `plans/graph/graph_plan.md`, Phase G6: bit operators (`FN-4`), Boolean and bitwise aggregates (`AGG-4`), joins over several tables at once (`ENG-8`), filters passed sideways (`ENG-9`). The author's results and deviations are in `plans/graph/graph_G6_results.md`
- **Method:** Two reviewers read one half of the commit each. The auditor built the commit, ran targeted tests, and checked the reviewers' findings by running them at this commit and at HEAD. Generated cyclic joins and recursive queries were compared with SQLite, generated bit expressions and aggregates with a calculation in Python
- **Line numbers:** those of `3360a04`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec` and `src/sql` are mostly in `crates/fdb-query/src`
- **Terms:** a *multiway join* is the new `MultiwayJoin`, which joins all tables of a cycle at once. *Binary joins* are the older joins of two inputs each. The setting `multiway_join` is `auto` (default), `on` or `off`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

Most of this phase is solid. 1,876 generated cyclic joins, 2,570 generated bit queries and 1,054 recursive queries returned exactly the expected rows. On graphs where a few vertices have many edges, the multiway join is much faster: one triangle query takes 0.24 s instead of more than 4 s.

But two serious problems can occur with default settings, and both are still open at HEAD:

- **A join condition disappears (F-001).** `... JOIN z ON z.a = x.a AND z.b = y.b AND 1 = 0` returns all triangles instead of none. This affects conditions in `ON` that name no column, such as `1 = 0`, `random() < 0` or `$1 = 1`.
- **Some joins practically never finish (F-002).** When the tables have more than about 600,000 to 700,000 distinct keys, the join rebuilds its lookup tables again and again. With 700,000 rows per table it takes 0.6 s, with 800,000 it doesn't finish in 45 s. Cancelling doesn't help either.

The multiway join also has gaps when memory is short. It fails with long strings (F-003) and with longer cycles (F-004), where the binary joins work. If several workers run, the user often sees only "input build failed in another worker" instead of the memory error (F-005).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 1 | 6 | 6 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:multiway` | `src/exec/pipeline/multiway_join.rs`, `src/sql/opt/**`, `src/sql/ir/**`, `src/sql/planner.rs`, `src/exec/pipeline/plan.rs`, `src/sql/{settings,temp_store,executor,views}.rs`, `src/bin/graph-bench.rs` | ENG-8 |
| `sub:bits-filters` | `src/sql/{expr,types}.rs`, `src/sql/binder/**`, `src/exec/vec_expr/**`, `src/exec/pipeline/agg/**`, `src/exec/pipeline/join/sip.rs`, `src/exec/pipeline/{keyed_state,recursive}.rs`, `src/dbsp/**` | FN-4, AGG-4, ENG-9 |
| Auditor | the seams: generated queries for both parts, `auto` against `on` and `off`, memory limits, several workers, views | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| FN-4 | `&`, `\|`, `#`, `~`, `<<`, `>>`, `bit_count` for `INT`, `BIGINT`, `UINT64`, with errors for wrong shift counts | `sub:bits-filters` | Partial | 2,570 generated queries right, including errors. Parameters and the rank of `~` are not | F-008, F-009, F-010 |
| AGG-4 | `BOOL_AND`, `EVERY`, `BOOL_OR`, `BIT_AND`, `BIT_OR`, `BIT_XOR` | `sub:bits-filters` | Implemented | right with NULLs, `DISTINCT`, `FILTER`, 1 to 4 workers and small memory limits. Not as window functions | F-013 |
| ENG-8a | Find cycles and choose by cost | `sub:multiway` | Partial | all generated cycles were found. `auto` misses some large gains | F-001, F-006, F-007 |
| ENG-8b | Multiway join with lookup tables built on demand | `sub:multiway` | Partial | right results. Sorted ranges with optional lookup tables (declared) | F-002 |
| ENG-8c | Spill when memory is short | `sub:multiway` | Partial | 691 joins with limits of 0.4 and 2 MB, 1 stopped by the limit. Long strings and longer cycles fail | F-003, F-004 |
| ENG-8d | Several workers | `sub:multiway` | Implemented | 1 to 4 workers | F-005 |
| ENG-8e | Few intermediate rows, visible in the statistics | `sub:multiway` | Partial | the tests for W9 and X7 pass | F-011 |
| ENG-9 | Filters passed sideways into recursive steps | `sub:bits-filters` | Implemented | 1,054 recursive queries right, no wrong filter found by reading. Rows are skipped after reading them, not whole pages (declared) | F-014 |

## 4. Canonical findings

### F-001: Conditions without columns disappear from cyclic joins

- **Severity:** Critical
- **Confidence:** High (reproduced, also with default settings)
- **Category:** Wrong results; new in this commit
- **Slice / Req:** `sub:multiway` / ENG-8a
- **Location:** `src/sql/opt/wcoj.rs:396-399,463-466`
- **Issue:** When the optimizer builds a multiway join, it sets aside all conditions that don't belong to the cycle, to apply them later. Conditions that name no column are among them. If every table belongs to the cycle, the function returns early and the conditions are lost. `EXPLAIN` doesn't show them any more.
- **Evidence:** Triangles in a graph with 6,000 edges, `h x JOIN h y ON y.a = x.b JOIN h z ON z.a = x.a AND z.b = y.b`:

  | Added to the last `ON` | `off` | `on` | `auto` (default) |
  | --- | --- | --- | --- |
  | nothing | 5,997 | 5,997 | 5,997 |
  | `AND 1 = 0` | 0 | **5,997** | **5,997** |
  | `AND random() < 0` | 0 | **5,997** | **5,997** |

  The same conditions in `WHERE` work, and so does a subquery such as `(SELECT COUNT(*) FROM e) = 0`. Parameters are lost too: at HEAD, `AND $1 = 1` with `$1 = 2` returns 5,997 rows with `auto` and 0 with `off`, also as a prepared statement. That is the most likely case in an application, for example to switch a part of a query off or to check a permission.
- **Fix and test:** Keep these conditions in the multiway join, or put a filter above it. Test all three settings with a constant, a parameter and `random()`.
- **At HEAD:** open, with the same results.

### F-002: Joins with many distinct keys practically never finish

- **Severity:** High
- **Confidence:** High (reproduced, also with default settings)
- **Category:** Performance, availability; new in this commit
- **Slice / Req:** `sub:multiway` / ENG-8b
- **Location:** `src/exec/pipeline/multiway_join.rs:505-527` (the cache is cleared at 514-517), limits at 49-51
- **Issue:** Each worker may keep 64 MB of lookup tables, at 48 bytes per distinct key. When a new table doesn't fit, all tables are thrown away. If a join needs two large tables in turn, it rebuilds both for every key. A simple search in the sorted input would be much faster. Cancelling is checked only every 1,024 steps, and each step can rebuild a table.
- **Evidence:** Limit 512 MB:

  | Data | Setting | Rows per table | Time |
  | --- | --- | --- | --- |
  | One value in a quarter of each column | `auto`, 4 workers | 700,000 | 0.6 s |
  | | | 800,000 | not finished in 45 s |
  | All values distinct | `on`, 1 worker | 690,000 | 3.0 s |
  | | | 710,000 | not finished in 40 s |
  | | `off`, 1 worker | 710,000 | 2.3 s |

  With `on` and 710,000 rows, a query that was cancelled after 3 s hadn't returned when the test was stopped after 60 s.
- **Fix and test:** If a table doesn't fit, don't build it, and search in the sorted input. Keep the tables of the first level. Check for cancelling while tables are built. Test with sizes on both sides of the limit.
- **At HEAD:** open. With 800,000 rows, the query didn't finish in 45 s either.

### F-003: Long strings break the spilling and the memory limit

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Memory; new in this commit
- **Slice / Req:** `sub:multiway` / ENG-8c
- **Location:** `src/exec/pipeline/multiway_join.rs:266-276,852-925,1193-1229`
- **Issue:** When memory is short, the inputs are split into parts. Each part keeps the text of all rows that were read with it, even of those that were filtered out. So splitting further doesn't make the parts smaller. Before that, the whole input is collected and copied without being counted. By reading, the keys of text columns are never counted, and a batch of results is limited by rows, not by bytes.
- **Evidence:**

  | Query | Limit | Binary joins | Multiway join |
  | --- | --- | --- | --- |
  | 400,000 rows with a text of 100 characters that isn't a key | 4 MB | right result | memory error |
  | the same without the text in the query | 4 MB | right result | right result |
  | keys of 1,000 characters, 60,000 rows per table | 64 MB | right result, process grows by 34 MB | memory error, process grows by 122 MB |

- **Fix and test:** Compact the texts after filtering; `compact_sparse_views` in `src/exec/batch.rs` does this. Reserve memory before the inputs are copied. Test both queries.
- **At HEAD:** open.

### F-004: Longer cycles and larger cliques fail when one input doesn't fit in memory

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Memory; new in this commit
- **Slice / Req:** `sub:multiway` / ENG-8c
- **Location:** `src/exec/pipeline/multiway_join.rs:996-1018,1077-1088`
- **Issue:** The inputs are split by at most three variables. A cycle of 7 tables needs four to cover all its inputs, and by reading a clique of 5 does too. An input that isn't covered must fit in memory as a whole. The documentation says that such inputs are shared, but not that the query then fails.
- **Evidence:** A cycle of 7 over a table with 210,000 rows, limit 2 MB. With `off`: 210,000 after 2.9 s. With `on`: "execution memory limit exceeded (requested 3503152 bytes, limit 2097152 bytes)".
- **Fix and test:** Use as many variables as needed, with fewer parts each. Or keep the binary joins when an uncovered input is too large. Test this query.
- **At HEAD:** open.

### F-005: The real error is replaced by "input build failed in another worker"

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Error handling; new in this commit
- **Slice / Req:** `sub:multiway` / ENG-8d
- **Location:** `src/exec/pipeline/multiway_join.rs:927-950`
- **Issue:** One worker prepares the inputs. If this fails, the error isn't stored, and the other workers return a general message. Usually the user gets that one. So a memory error can't be recognized, neither by the user nor by a program that checks the kind of error. By reading, this also applies to errors while reading the data.
- **Evidence:** With 4 workers and too little memory, all 33 runs returned "multiway join input build failed in another worker". At HEAD it was 180 of 197.
- **Fix and test:** Store the error and return it from all workers. Test the kind of error with several workers.
- **At HEAD:** open.

### F-006: Two separate cycles in one query are searched as a product

- **Severity:** Medium
- **Confidence:** High (reproduced with `on`)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:multiway` / ENG-8a
- **Location:** `src/sql/opt/wcoj.rs:339-343`
- **Issue:** All tables that belong to any cycle end up in one multiway join, also when the cycles have nothing in common. Then the second cycle is searched again for each result of the first.
- **Evidence:** 34,220 triangles in a small table, combined with a second triangle that has no results. `on` doesn't finish in 25 s, `off` takes 0.04 s. `auto` keeps the binary joins in this example.
- **Fix and test:** Build one multiway join for each connected part. Test this query.
- **At HEAD:** open with `on`.

### F-007: `auto` misses large gains

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Performance
- **Slice / Req:** `sub:multiway` / ENG-8a
- **Location:** `src/sql/opt/wcoj.rs:651-672`
- **Issue:** The cost of the multiway join is an upper bound that can be far too high, for example when keys are unique. So `auto` often keeps binary joins that are much slower. The opposite error, a multiway join that is much slower than the binary joins, was not found in 64 timed queries (except for F-002).
- **Evidence:** Single-threaded, best of 2 runs:

  | Query | `off` | `on` | `auto` | `auto` at HEAD |
  | --- | --- | --- | --- | --- |
  | Customers, orders, items and suppliers of the same country | 2,252 ms | 486 ms | 2,465 ms | 164 ms |
  | Three tables joined by keys, 20,000 rows | 555 ms | 16 ms | 533 ms | 7 ms |
  | Triangles with `a < b < c`, even graph | 164 ms | 17 ms | 156 ms | 5 ms |
  | Cycle of 4 with two filters, uneven graph | 222 ms | 19 ms | 244 ms | 8 ms |

- **Fix and test:** Use unique keys and the numbers of distinct values for the bound.
- **At HEAD:** fixed for these queries.

### F-008: Shifts with a parameter on the left return text

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong results; new in this commit
- **Slice / Req:** `sub:bits-filters` / FN-4
- **Location:** `src/sql/types.rs:23,52-55`; text is the fallback in `src/sql/binder/aggregate.rs:1411-1412` and in `src/sql/binder/query.rs`
- **Issue:** The type of `$1 << x` and `~$1` is taken from `$1`, which has no type. Then text is assumed. `MAX`, `MIN` and `ORDER BY` compare the numbers as text. `$1 * x` and `$1 | x` take the type from the other side and are right.
- **Evidence:** With `$1 = 1` and `id` from 0 to 4: `MAX($1 << id)` returns the text "8" instead of 16. `ORDER BY $1 << id` returns 0, 4, 1, 2, 3. `MAX(CAST($1 AS BIGINT) << id)` is right.
- **Fix and test:** Assume `BIGINT`, or ask for a `CAST`. Test each operator with parameters on both sides.
- **At HEAD:** open.

### F-009: `~` binds tighter than `+` and `-`

- **Severity:** Low
- **Confidence:** High (reproduced; PostgreSQL's rule from its documentation of operator precedence)
- **Category:** Compatibility
- **Slice / Req:** `sub:bits-filters` / FN-4
- **Location:** the SQL parser library; accepted in `src/sql/binder/expr.rs:507,527`
- **Issue:** In PostgreSQL, `~1 + 1` means `~(1 + 1)`. Here it means `(~1) + 1`, as in C. All other bit operators follow PostgreSQL. The documentation doesn't mention the difference.
- **Evidence:** `SELECT ~1 + 1` returns -1. PostgreSQL's rule gives -3.
- **Fix and test:** Describe it in `docs/SQL.md`, or change the order while binding.
- **At HEAD:** open.

### F-010: A parameter that is wider than the column is refused

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Compatibility
- **Slice / Req:** `sub:bits-filters` / FN-4
- **Location:** `src/sql/types.rs:48-51`
- **Issue:** The type of `i | $1` comes from the column alone. With an `INT` column and a large `BIGINT` parameter, the result doesn't fit. `+` has the same older limitation.
- **Evidence:** `SELECT i | $1` with 2^40 fails with "out of range for INT32". The same number written in the query works.
- **Fix and test:** Assume `BIGINT` for `INT` with a parameter. Document that `UINT64` needs a `CAST`.
- **At HEAD:** open.

### F-011: No peak of intermediate rows when a query ends early

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Wrong output
- **Slice / Req:** `sub:multiway` / ENG-8e
- **Location:** `src/exec/pipeline/multiway_join.rs:1320-1330`
- **Issue and evidence:** The number is stored only when a worker has seen everything. With `LIMIT 1`, `multiway_peak_rows` is 0. Without it, it is 5,999.
- **Fix and test:** Store it also when the join ends early. Test with `LIMIT`.
- **At HEAD:** open.

### F-012: Setting `multiway_join` to the same value invalidates prepared statements

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Behaviour against the documentation
- **Slice / Req:** `sub:multiway` / ENG-8
- **Location:** `src/sql/settings.rs:490-500`
- **Issue and evidence:** After `SET multiway_join = auto` in a session where it is already `auto`, a prepared statement fails with "planner-affecting session settings changed". The documentation says that only a change does this.
- **Fix and test:** Compare the value before and after.
- **At HEAD:** open.

### F-013: Small gaps that aren't documented

- **Severity:** Low
- **Confidence:** High (first two reproduced, the third by reading)
- **Category:** Documentation
- **Slice / Req:** both / FN-4, AGG-4, ENG-8a
- **Location:** `src/sql/binder/window.rs:217`, `docs/SQL.md`, `src/sql/opt/wcoj.rs:361`
- **Issue:**
  - The new aggregates don't work as window functions ("unsupported window function 'bool_and'"). They are missing from the list of unsupported functions. `MIN(v) OVER ()` on the same column works.
  - `1<<+3` without a space is refused.
  - One join column with a list type, or with different types such as timestamp and text, turns the multiway join off for the whole query, also with `on`. Results stay right.
- **Fix and test:** Add these points to the documentation.
- **At HEAD:** open.

### F-014: Tests that check less than they claim

- **Severity:** Low
- **Confidence:** High (by reading)
- **Category:** Tests
- **Slice / Req:** both / ENG-8, ENG-9
- **Location:** `tests/sql_query_tests.rs:2741-2762`, `src/exec/pipeline/recursive.rs:1069,1100`, `tests/graph_sql_tests.rs`
- **Issue:**
  - The test for NULL keys expects 0 rows, but it would also get 0 if NULL matched NULL. The test for a variable that occurs twice in one table multiplies this same 0.
  - The tests for W9 and X7 only count rows over `BIGINT` keys without duplicates. Other types, duplicates, extra conditions and other joins around the cycle have no test.
  - The two tests for the sideways filters use one worker and plenty of memory. The results file says "including after index spill".
- **Fix and test:** Compare rows, not counts, between `on` and `off`, as in section 6.
- **At HEAD:** the filter tests still exist; the others weren't checked.

## 5. Prioritized remediation

**Tier 1: must fix**

1. F-001: keep conditions without columns. *Open at HEAD.*
2. F-002: don't throw away all lookup tables; check for cancelling. *Open at HEAD.*

**Tier 2: follow-up**

1. F-005: return the real error
2. F-008: types of shifts with parameters
3. F-003, F-004: spilling with long strings and longer cycles
4. F-006: one multiway join per connected part
5. F-009, F-010, F-011, F-012, F-013: small differences and documentation
6. F-014: tests

F-007 is fixed at HEAD for the measured queries.

## 6. Adversarial tests

- **Same query, three settings:** generate cyclic joins and compare the sorted rows with `on`, `off` and `auto`. Add conditions without columns, parameters, `random()`, and conditions that raise errors.
- **Shapes:** cycles of 3 to 8 tables, cliques of 4 and 5, two separate cycles, attached tables, a table with `a = b`, outer joins and `EXISTS` around the cycle.
- **Types and data:** `INT`, `BIGINT`, `UINT64`, `DOUBLE`, text and mixtures; NULL, negative numbers, values above 2^63, duplicates; long texts as keys and as other columns.
- **Size:** 600,000 to 900,000 distinct keys, with a time limit, and cancelling after one second.
- **Parameters:** each bit expression once with numbers in the query and once with parameters, in `MAX`, `ORDER BY` and `GROUP BY`. Values and types must be the same.
- **Errors:** too little memory with 1 and 4 workers must give the same kind of error.

## 7. Validation results

The full test suite was not run, at the user's request.

| Check | Result |
| --- | --- |
| Targeted tests: `graph_sql_tests`, `sql_query_tests`, `zz_recursion`, `sql_optimizer_tests`, unit tests of `exec::vec_expr`, `exec::pipeline`, `sql`, `dbsp` | 488 passed, 0 failed, 1 ignored |
| Generated cyclic joins against SQLite: triangles, cycles, cliques, attached tables, five key types, NULLs, duplicates, 1 to 4 workers, limits from 0.4 to 256 MB | 1,939 compared: 1,876 equal, 15 stopped by memory limits, 3 cut off by the time limit, 45 used `GROUP BY 1`, which didn't exist yet, 0 wrong |
| The same at HEAD | 463 compared: 452 equal, 11 stopped by memory limits |
| Use of the multiway join in 99 of these queries | `on`: 99, `auto`: 55 |
| Generated bit expressions and aggregates against Python | 2,570 compared, all equal |
| Generated recursive queries against SQLite (they use the sideways filters) | 1,089 compared: 1,054 equal, 35 stopped by memory limits, 0 wrong |
| Views with `BOOL_AND`, `BOOL_OR`, `EVERY` and bit operators: changes, deletes, reopening | 24 comparisons, all equal. `BIT_OR` is refused with a clear error |
| 64 cyclic queries timed with `on`, `off` and `auto` | see F-007; the same results, except for `LIMIT` without an order |

**Checked and not confirmed**

- That `auto` picks the multiway join for a join over keys as in TPC-H Q5, and is slower: it kept the binary joins, and the multiway join would have been faster.
- That planning takes long for 12 tables: 6.7 ms instead of 1.6 ms.

**Not verified**

- Sideways filters with `INT` and `UINT64` keys (the generated recursions use `BIGINT`), by reading only
- Whether the lookup tables of one worker can take the memory that another worker needs for its part
- Inputs that mix batches with and without weights when spilled; no query was found that does this
