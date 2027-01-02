# Audit report: `bdea898`

**review/5bd8f2b/ and fix**

- **Target:** `bdea898fdab9b7d3e7c193011f6760bd9fc11774` (2026-12-21 19:26:25 +0200), range `bdea898^..bdea898`, without uncommitted changes
- **Plan / spec:** `review/5bd8f2b/AUDIT_REPORT.md`, findings F-01 to F-06, which this commit fixes; its `REMEDIATION_REPORT.md`; recursive groups in `plans/graph/graph_plan.md` (REC-1, REC-5, REC-7, DBSP-4, DBSP-6, ENG-4, ENG-5). Those findings have two digits here ("F-05"), the findings of this report have three ("F-005")
- **Method:** Two reviewers read one half of the commit each. The auditor built this commit and the one before it, ran targeted tests, and checked the reviewers' findings by running them at both commits and at HEAD. Generated recursive queries and views were compared with a simple loop in SQLite
- **Line numbers:** those of `bdea898`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec` and `src/sql` are mostly in `crates/fdb-query/src`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The six findings are fixed as described. Views with several anchors work again, also after changes and restarts. Long lists of CTEs no longer overflow the stack. Recursions that match many stored rows are much faster: one example takes 0.4 s instead of more than 20 s. The logic of the rewritten execution code is sound: 2,028 generated recursive queries returned exactly the expected rows.

The verdict has one main reason, and it is older than this commit:

- **Swapped columns (F-001).** `SELECT a.x, b.y FROM a, b ... UNION ALL SELECT 1, 2` can return the two columns the wrong way round, in queries and in views. Views with several anchors, which this commit makes possible again, are affected too. This is fixed at HEAD.

The fixes for speed brought three new costs, and all of them are still there at HEAD:

- **Slow lookups with text columns (F-002).** When each round stores one row, the time grows much faster than before. 1,000 rounds take 3.4 s instead of 0.4 s.
- **Memory for the worst case (F-003).** A lookup reserves about 0.9 MB before it finds the first row, for each worker and each lookup.
- **One file per round when memory is short (F-004).** A recursion of 500 rounds now fails where the previous commit finished it.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 3 | 7 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:binder-views` | `src/sql/binder/query.rs`, `src/sql/ir/{mod,lower/work}.rs`, `src/sql/{views,opt/stats}.rs`, `src/dbsp/circuit/{validate,lower,checkpoint}.rs`, `tests/view_recovery_tests.rs`, `docs/DBSP_ZSETS.md` | F-01, F-02, F-03 |
| `sub:exec-spool` | `src/exec/pipeline/{spool,recursive,plan}.rs`, `src/exec/pipeline/join/keyed.rs`, `tests/zz_recursion.rs`, `docs/EXECUTION.md` | F-04, F-05, F-06 |
| Auditor | the seams: groups with several members, anchors and steps; views against their own query; before and after | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| F-01 | Views accept recursive CTEs with several anchors | `sub:binder-views` | Implemented | 1,107 comparisons of views with changes and restarts, 0 different. Anchors made of cross joins can have swapped columns | F-001, F-005 |
| F-02 | Long CTE lists and deep plans don't overflow the stack | `sub:binder-views` | Implemented | 50,000 chained CTEs work; the same components in the same order, by reading | F-006, F-007 |
| F-03 | Each kind of plan node has its own tag | `sub:binder-views` | Implemented | tags 0 to 16 are unique; an old checkpoint gives a clear error, by reading | – |
| F-04 | Old rows aren't copied in each round | `sub:exec-spool` | Partial | copying is gone; 1,000 rounds take 4.8 s instead of 6.1 s. New cost when memory is short | F-004 |
| F-05 | Many matches are joined in large batches | `sub:exec-spool` | Partial | 60,000 matches: 0.6 s instead of 2.0 s. New cost for thin rounds and small limits | F-002, F-003, F-008, F-009 |
| F-06 | External spools are bound in one place | `sub:exec-spool` | Implemented | only `run` binds them. 58 memory limits tested: works with 46, before with 38 | F-010 |

## 4. Canonical findings

### F-001: Reordering a join swaps columns in `UNION` and in anchors

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Wrong results; older than this commit
- **Slice / Req:** `sub:binder-views` / F-01, REC-1
- **Location:** `src/sql/opt/join_order.rs:115-136`, `src/sql/opt/rewrite.rs:1636`; `merge_recursive_anchors` in `src/sql/ir/mod.rs:2247` relies on the order
- **Issue:** The optimizer removes a projection that just repeats the columns of the join below it. Then it swaps the sides of the join, which changes the order of the columns. `UNION` and recursive groups combine their inputs by position, and nothing checks the order.
- **Evidence:** Default settings, one row (5) in `a`, one row (7) in `b`:

  | Statement | Result | Right |
  | --- | --- | --- |
  | View: `SELECT a.x, b.y FROM a, b WHERE a.x = 5 UNION ALL SELECT 1, 2` | (7, 5), (1, 2) | (5, 7), (1, 2) |
  | The same as a query, after two more rows in `b` | (7, 5), (8, 5), (9, 5), (1, 2) | (5, 7), (5, 8), (5, 9), (1, 2) |
  | View with two anchors and a step, first anchor as above | (7, 5), (1, 2) | (5, 7), (1, 2) |

  Generated queries with cross joins as anchors: 21 of 204 wrong. Views with such anchors: 190 of 727 comparisons wrong. The commit before this one has the same error in queries and in the view without recursion.
- **Fix and test:** Put a projection with the original order above each input that is used by position. Compare generated queries with cross joins as `UNION` inputs and anchors.
- **At HEAD:** fixed by `f204a58`. 1,452 comparisons with cross joins as anchors, 0 different.

### F-002: Lookups in thin rounds became much slower with text columns

- **Severity:** Medium
- **Confidence:** High (measured before and after)
- **Category:** Performance, regression
- **Slice / Req:** `sub:exec-spool` / F-05
- **Location:** `src/exec/pipeline/join/keyed.rs:267-326`, `src/exec/batch.rs:2006`, `:2052`
- **Issue:** The matches of a probe batch are now gathered from all stored batches they come from. If each round stored one row, that can be thousands of batches. For strings longer than 12 bytes, every source buffer is compared with every other one, to see which memory is already counted. This happens before the filter, even if one row remains.
- **Evidence:** One worker, batch size 4,096, no other load:

  ```sql
  WITH RECURSIVE r(n, k, pad) AS (
    SELECT 1, 1, '<40 characters>' UNION
    SELECT a.n + 1, a.k, b.pad FROM r a JOIN r b ON a.k = b.k AND b.n = 1 WHERE a.n < 1000
  ) SELECT COUNT(*), MAX(n) FROM r;
  ```

  | Rounds | Text | Before | `bdea898` | HEAD |
  | --- | --- | --- | --- | --- |
  | 500 | 40 characters | 0.12 s | 0.63 s | 0.64 s |
  | 1,000 | 40 characters | 0.42 s | 3.42 s | 4.13 s |
  | 2,000 | 40 characters | 2.5 s | over 40 s | over 20 s |
  | 1,000 | 8 characters | 0.36 s | 0.54 s | 0.62 s |

  The process also needs 136 MB instead of 37 MB for 1,000 rounds.
- **Fix and test:** Apply the filters first, pass on only the batches that still have rows, and look up owners in a hash set. Merge very small stored batches. Measure 500, 1,000 and 2,000 rounds.
- **At HEAD:** open, same code in `crates/fdb-query/src/exec/pipeline/join/keyed.rs`.

### F-003: A lookup reserves memory for 4,096 matches before it finds one

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Memory, regression
- **Slice / Req:** `sub:exec-spool` / F-05
- **Location:** `src/exec/pipeline/join/keyed.rs:138`, `:201`
- **Issue:** `charge.try_grow(chunk_rows * BYTES_PER_HIT)` is based on the batch size, not on the number of rows. With the default batch size this is about 0.9 MB for each lookup and worker.
- **Evidence:** With `SET statement_memory_limit_bytes = 524288`, this query over a single row fails with "execution memory limit exceeded (requested 901993 bytes, limit 524288 bytes)". The commit before returns (1, 1, 3). The setting allows values down to 64 kB.

  ```sql
  WITH RECURSIVE r(k, x, i) USING KEY(k) AS (
    SELECT 1, 1, 0 UNION ALL
    SELECT w.k, s.x, w.i + 1 FROM r w JOIN recurring.r s ON s.k = w.k WHERE w.i < 3
  ) SELECT * FROM r;
  ```
- **Fix and test:** Grow the reservation with the matches, and pass on the chunk if it can't grow. Add this query as a test.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/join/keyed.rs:138`, same error.

### F-004: When memory is short, each round leaves a file, and long recursions fail

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Memory, files, regression
- **Slice / Req:** `sub:exec-spool` / F-04
- **Location:** `src/exec/pipeline/recursive.rs:774-782`, `src/exec/pipeline/spool.rs:493`
- **Issue:** If memory is above the trigger, each round writes its rows to its own file. These files are never merged, because only parts that are still in memory are written together. Each file also keeps some memory until the recursion ends. The comment in the code says that a long recursion "does not leave a file per round".
- **Evidence:** Limit of 1 MB, most of it held by another reservation, one worker. 500 rounds with one short row each, step that scans all old rows:

  | Commit | Result | Most files at once |
  | --- | --- | --- |
  | before | right, 4.5 s | 18 |
  | `bdea898` | "execution memory limit exceeded" after 0.5 s | 179 |
  | HEAD | the same error | 174 |

  With free memory both finish with at most 8 files.
- **Fix and test:** Merge the spilled parts once there are more than a fixed number. Test the number of files and the reserved memory with many rounds.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/recursive.rs:956`.

### F-005: A view is refused if one of its steps can never return a row

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Compatibility
- **Slice / Req:** `sub:binder-views` / F-01
- **Location:** `src/sql/opt/stats.rs:674`, `src/dbsp/circuit/validate.rs:58`
- **Issue:** Steps that the optimizer knows to be empty still count. The view is then refused because of "more than one recursive term".
- **Evidence:** `SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 5 UNION ALL SELECT n+10 FROM r WHERE FALSE` is refused as a view. By reading, it was accepted at `e25a016`, where the steps were merged and empty inputs were removed. The remediation report says that several recursive terms were never accepted.
- **Fix and test:** Drop empty anchors and steps before they are counted.
- **At HEAD:** no longer applies. Several steps are allowed in views, and the view returns 1 to 5.

### F-006: Planning a long chain of CTEs takes quadratic time and a lot of memory

- **Severity:** Low
- **Confidence:** High (measured)
- **Category:** Performance; older than this commit
- **Slice / Req:** `sub:binder-views` / F-02
- **Location:** `src/sql/opt/rewrite.rs:1644-1680`, `:1892`; `tests/zz_recursion.rs:691`
- **Issue:** Each removed projection counts all references again. If the CTEs compute something, such as `k + 1`, they are merged into one expression with the depth of the whole chain. The memory for this isn't limited.
- **Evidence:** 1 or 2 workers:

  | CTEs in the chain | Only passing `k` on | Computing `k + 1` |
  | --- | --- | --- |
  | 1,000 | 0.3 s | 0.4 s, 164 MB |
  | 2,000 | – | 1.6 s, 544 MB |
  | 4,000 | – | 7.9 s, 2.1 GB |
  | 5,000 | 4.4 s | – |
  | 8,000 | – | over 20 s, 5 GB |
  | 20,000 | over 25 s | – |

  The new test with 50,000 CTEs takes 1.5 s, because its last line reads from the table and not from the chain. A reviewer also expected a stack overflow. It didn't happen with 4,000 CTEs and a stack of 2 MB.
- **Fix and test:** Limit the depth up to which projections are merged, and update the counts step by step. Let the test read from `c0`.
- **At HEAD:** open, 12.3 s and 2.1 GB for 4,000 CTEs.

### F-007: Large groups of CTEs that refer to each other take quadratic time to bind

- **Severity:** Low
- **Confidence:** High (measured)
- **Category:** Performance; older than this commit
- **Slice / Req:** `sub:binder-views` / F-02, REC-7
- **Location:** `src/sql/binder/query.rs:815-885`
- **Issue:** Members without an anchor are resolved in passes, and each pass looks at all open members again.
- **Evidence:** A ring of CTEs with one anchor: 0.46 s with 1,000 members, 1.81 s with 2,000, 8.70 s with 4,000.
- **Fix and test:** Work through a list of members whose references are known.
- **At HEAD:** open, 3.1 s with 2,000 members.

### F-008: Several filters above a lookup no longer protect each other

- **Severity:** Low
- **Confidence:** High (reproduced, only without the optimizer)
- **Category:** False errors
- **Slice / Req:** `sub:exec-spool` / F-05
- **Location:** `src/exec/pipeline/join/keyed.rs:307`
- **Issue:** Each filter is evaluated for all gathered rows, and the results are combined afterwards. Before, a row was dropped at the first filter that excluded it.
- **Evidence:** A subquery `WHERE x <> 0` inside another with `WHERE 10 / x > 1`, used in a keyed step: "division by zero" with `prepare_unoptimized`, no error at the commit before. In normal use the optimizer combines the two filters, and the result is right.
- **Fix and test:** Evaluate each filter only for the rows that the previous ones kept.
- **At HEAD:** open, same error.

### F-009: Wide stored rows count in full, so chunks can be small

- **Severity:** Low
- **Confidence:** Medium (code read)
- **Category:** Performance
- **Slice / Req:** `sub:exec-spool` / F-05
- **Location:** `src/exec/pipeline/join/keyed.rs:158`, `:225`
- **Issue:** A chunk ends when the stored batches it touches reach the byte budget, even if only one row of each is needed. Wide batches that are close to the budget themselves give chunks of one or two batches.
- **Evidence:** Read. In practice the new code is still faster: 48,000 matches with texts of 2,000 characters take 5.3 s, before more than 20 s.
- **Fix and test:** Count the bytes of the gathered rows. Repeat the test for F-05 with wide rows.
- **At HEAD:** open, same code.

### F-010: A join with a grouped step always goes through files

- **Severity:** Low
- **Confidence:** High (measured)
- **Category:** Performance; older than this commit
- **Slice / Req:** `sub:exec-spool` / F-06, ENG-4
- **Location:** `src/exec/pipeline/plan.rs:2022`
- **Issue:** If the step groups the frontier before the join, the size of this side isn't known when the join table is built. It then counts as unlimited, and the table is written to disk regardless of its size.
- **Evidence:** A table of 20 rows with default settings: 8,892 bytes are written for `(SELECT v, MIN(d) ... GROUP BY v) x JOIN edges e`, 0 bytes without the `GROUP BY`. The commit before does the same (8,256 bytes).
- **Fix and test:** Use one maximum block as the estimate if the size isn't known.
- **At HEAD:** open, 8,400 bytes.

### F-011: Tests and documents promise more than they check

- **Severity:** Low
- **Confidence:** High (code read, one case reproduced)
- **Category:** Test coverage, documentation
- **Slice / Req:** both / F-01 to F-05
- **Location:** `tests/view_recovery_tests.rs`, `src/dbsp/circuit/checkpoint.rs`, `docs/SQL.md:858`, `:876`
- **Issue:**
  - There is no SQL test with a `CYCLE` clause, although F-02 rewrites its path search. One `CYCLE` query inside the step of another fails with "internal error: missing recursive self-reference in CYCLE step" (older, works at HEAD).
  - The view with `UNION ALL` anchors reads no table, so the changes in the test never reach it.
  - The test for F-05 has one kind of join, no filter and no match list that is longer than a chunk.
  - `docs/SQL.md` lists keyed recursion as supported in views, and mutual recursion as unsupported in queries. Both are wrong.
- **Fix and test:** See section 6.
- **At HEAD:** `CYCLE` has SQL tests, and `docs/SQL.md` is corrected.

## 5. Prioritized remediation plan

**Tier 1: wrong results, failing queries**

1. F-001: keep the column order of inputs that are used by position (fixed at HEAD)
2. F-003: reserve memory for the matches that exist (open at HEAD)
3. F-004: merge spilled parts of old rows (open)
4. F-002: don't compare all source batches with each other (open)

**Tier 2**

5. F-008, F-009: filters and chunk size in the same function (open)
6. F-006, F-007: planning and binding time (open)
7. F-010: size of an unknown probe side (open)
8. F-005, F-011: done at HEAD, except for the gaps in the tests for lookups

## 6. Adversarial tests to add

1. Generated recursive groups with several members, anchors and steps, also non-linear ones, compared with a simple loop, as in this audit. Anchors should include cross joins of tables with different sizes.
2. The same as views, with random changes and restarts.
3. Recursions with 500, 1,000 and 2,000 rounds of one row, with short and long texts: the time must not grow faster than with the square of the rounds.
4. The same with a memory limit that is already nearly used up: number of files and reserved memory.
5. Lookups with limits from 64 kB to 8 MB at the default batch size.
6. Left, semi and anti lookups with a condition, where the matches of one row span several chunks.
7. 2,000 CTEs that each compute something, read from the last one.

## 7. Validation results

| Check | Result |
| --- | --- |
| Targeted tests (`zz_recursion`, `view_recovery_tests`, `graph_sql_tests`, and the unit tests of `dbsp::circuit`, `exec::pipeline::{recursive,spool,join}`, `sql::ir`, `sql::binder`) | 151 passed, 0 failed, 4 ignored |
| Generated recursive queries: 1 to 3 members, 1 to 3 anchors and steps, non-linear, `UNION` and `UNION ALL`; 1 to 4 workers, batches of 1 to 4,096 rows, 1.5 MB to 256 MB | 2,163 queries: 2,028 equal, 0 wrong, 133 stopped by the small limits (see below), 2 not finished because their script ran out of time with batches of one row |
| The same with cross joins as anchors | 204 comparisons, 21 wrong because of F-001; at HEAD 605, 0 wrong |
| Views with several anchors, random writes and restarts | 1,107 comparisons, 0 wrong; with cross joins as anchors 190 of 727 wrong because of F-001; at HEAD 847, 0 wrong |
| Before and after: one key with 60,000 stored rows | 2.04 s before, 0.63 s after |
| Before and after: 20 x 10,000 matches | over 20 s before, 0.43 s after |
| Before and after: 1,000 rounds that scan all old rows | 6.1 s before, 4.8 s after |

**Checked and not confirmed:**

- A reviewer expected that F-06 makes joins fail under tight limits, because memory for reading the other side is no longer set aside. With 58 limits from 192 kB to 2 MB, the new code works in 46 cases and the old code in 38. No limit got worse.
- A reviewer expected that a list of 32 kB that is matched 4,096 times needs 128 MB at once. The query worked with a limit of 32 MB, and the process used 47 MB.
- 133 generated queries failed with "memory limit exceeded" under limits of 1.5 and 4 MB, although their data is small. This depends on the number of workers: none with one worker and 4 MB, and one of 54 with 7 workers and 16 MB. It is the same at HEAD. F-003 explains part of it. The rest wasn't traced.

**Not verified:**

- The full test suite was not run, at the user's request.
- F-009 and the claim about old checkpoints were only read.
- Lookups whose index is on disk were not tested on their own.
