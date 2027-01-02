# Audit report: `d5c07db`

**graph G7 fixes**

- **Target:** `d5c07db3a1170169ee3b4dbda45281f3fddccae5` (2026-12-22 02:37:20 +0200), range `d5c07db^..d5c07db`, without uncommitted changes
- **Plan / spec:** `plans/graph/graph_plan.md`, Phase G7 (`AGG-5`, `DBSP-2`, `DBSP-3`), and `specs/graph_reqs.md`, which this commit rewrites. The author's results are in `plans/graph/graph_G7_results.md`
- **Method:** One reviewer read the code, the other compared the plan, requirements, docs and tests with the code. The auditor built the commit, ran targeted tests, and checked the findings by running them at this commit and at HEAD. Generated views were compared with their own query
- **Line numbers:** those of `d5c07db`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec`, `src/sql` and parts of `src/dbsp` are in `crates/fdb-query/src`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

This small commit adds `VAR_*`, `STDDEV_*` and `STRING_AGG` to materialized views, and adapts the plan and the requirements to what was built. The calculation itself is good: 2,289 comparisons of views with their query showed no difference, also with infinities, `NaN`, overflows, removed rows and a reopened database.

But the commit doesn't fix the critical problem of `9af53f1`, and makes it reachable with the new aggregates:

- **Views with `STRING_AGG` can stop the whole database from opening (F-001).** One example is `STRING_AGG(s, ',' ORDER BY k), MAX(v)`. Before this commit, such views were refused.
- **A single large value can stop an `ASYNC` view for good (F-002).** If someone inserts `1e200`, a variance view stays at its old state. Deleting the value doesn't help, and reading the view gives no error.

The other findings are small. The text now says that it "describes the implemented behavior", but several statements don't match the code (F-004).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 1 | 5 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:aggregates` | `src/dbsp/ops/{agg,mod}.rs`, `src/exec/pipeline/agg/**`, `src/sql/binder/hir.rs` | AGG-5, DBSP-2, DBSP-3 |
| `sub:claims-tests` | `plans/graph/**`, `specs/graph_reqs.md`, `docs/**`, `tests/**`, `src/db/tests.rs` | truth of the changed text, quality of the changed tests |
| Auditor | generated views with the new aggregates, extreme values, reopening, cost per change | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| AGG-5, DBSP-2 | `VAR_*`, `STDDEV_*` in views, rows can be removed | `sub:aggregates` | Implemented | same bits as the query, also after removing infinities and `NaN` | F-002 |
| DBSP-3 | `STRING_AGG` in views | `sub:aggregates` | Partial | values right, but many combinations can't be reopened | F-001, F-007 |
| – | New state is saved and restored | `sub:aggregates` | Partial | the encoding is right and checks its lengths | F-001 |
| AGG-3 | `STRING_AGG` with equal sort keys doesn't depend on the order of arrival | `sub:aggregates` | Implemented | right; the memory estimate isn't | F-003 |
| – | Plan and requirements describe the implementation | `sub:claims-tests` | Partial | most changed statements are true | F-004, F-005 |
| – | Changed tests | `sub:claims-tests` | Implemented | none was weakened | F-006 |

## 4. Canonical findings

### F-001: Views with `STRING_AGG` can stop the whole database from opening

- **Severity:** Critical
- **Confidence:** High (reproduced at this commit and at HEAD)
- **Category:** Availability; the cause is F-001 of `9af53f1`, new here for `STRING_AGG`, `VAR_*` and `STDDEV_*`
- **Slice / Req:** `sub:aggregates` / DBSP-3
- **Location:** `src/dbsp/ops/agg.rs:1197` (order of the stored parts), `src/dbsp/checkpoint.rs:174` (check when reading)
- **Issue:** The parts of a view's state must be stored in ascending order of their number, but they are written in the order of the aggregates. `STRING_AGG` gets the highest number (18), so every other ordered aggregate after it is out of order. So is every aggregate with `DISTINCT` next to it, because those are written last with the low number 7.
- **Evidence:** One view with `GROUP BY g`, then close and open:

  | Aggregates in the view | Opens again |
  | --- | --- |
  | `STRING_AGG(s, ',' ORDER BY k), COUNT(*)` | yes |
  | `MAX(v), STRING_AGG(s, ',' ORDER BY k)` | yes |
  | `STRING_AGG(s, ',' ORDER BY k), MAX(v)` | **no** |
  | `STRING_AGG(s, ',' ORDER BY k), ARRAY_AGG(v ORDER BY k)` | **no** |
  | `STRING_AGG(s, ',' ORDER BY k), COUNT(DISTINCT v)` | **no** |
  | `STRING_AGG(s, ',' ORDER BY k), VAR_POP(DISTINCT v)` | **no** |

  `docs/STORAGE_FORMAT.md:756` says the parts are stored "in ascending order". The report for `9af53f1` describes how to rescue an affected database: move the manifest away, open, and drop the view immediately.
- **Fix and test:** As in the report for `9af53f1`. Test all ordered pairs of `MIN`, `ARG_MIN`, `ARRAY_AGG`, `STRING_AGG` and `COUNT(DISTINCT ...)`.
- **At HEAD:** open. In generated views, 10 of 24 databases couldn't be opened again.

### F-002: A single large value blocks writers or stops an `ASYNC` view

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Availability, documentation; new in this commit for variances
- **Slice / Req:** `sub:aggregates` / AGG-5
- **Location:** `src/exec/pipeline/agg/stat.rs:59-61`, `src/dbsp/ops/agg.rs:1892`; `docs/SQL.md:765`
- **Issue:** `VAR_*` and `STDDEV_*` report an error if the square of a value is too large, which is the case from about 1.3e154. In a query, only that query fails. In a view, the error hits the writers or the view itself.
- **Evidence:** View `SELECT g, VAR_POP(x) FROM t GROUP BY g`:

  | View | What happens |
  | --- | --- |
  | `SYNC` | `INSERT` of `1e200` is refused. The author's test expects this |
  | `SYNC`, group holds `Infinity` and `1e200` | `DELETE` of the `Infinity` row is **refused**, because the rest overflows. Deleting `1e200` first works |
  | `ASYNC` | The `INSERT` succeeds, and the view stops at its old state. After deleting the value and inserting others, it still returns 1.0 instead of 8.67, **without an error** |
  | `ASYNC`, value deleted, then reopened | the view is right again |
  | `ASYNC`, reopened, then value deleted | the view stays at its old state |

  `docs/DBSP_ZSETS.md:192` describes a stopped view in general, for integer overflow. `docs/SQL.md` mentions neither effect.
- **Fix and test:** Document both effects in `docs/SQL.md`. Better: let an `ASYNC` view try again when new commits arrive, so that it recovers once the value is gone. Consider returning infinity for the group instead of an error. Test the `ASYNC` case, which has no test.
- **At HEAD:** open. The refused `DELETE` was reproduced there too, and the `ASYNC` view also recovers only after a reopen with the value already deleted.

### F-003: The memory estimate for `STRING_AGG` ignores a copy of the separator

- **Severity:** Low
- **Confidence:** High (reproduced in a debug build)
- **Category:** Memory accounting; new in this commit
- **Slice / Req:** `sub:aggregates` / AGG-3
- **Location:** `src/exec/pipeline/agg/acc.rs:1254`; `src/exec/pipeline/agg/hash_table.rs:304-315,372`
- **Issue:** The commit adds the separator to the sort key, so it is stored twice. The estimate used when another aggregate has `DISTINCT` wasn't changed. In a debug build, an assertion fails. In a release build, the results are right, but the query can use up to about twice the memory it accounts for.
- **Evidence:** `SELECT COUNT(DISTINCT k % 5), LENGTH(STRING_AGG(v, '<separator>' ORDER BY k)) FROM t` works with separators of 1 and 33 characters, and crashes with "assertion failed: live <= res.reserved()" at 40, 60 and 10,000 characters. This was run in a debug build of the next commit, `aa87325`, whose aggregate code is identical.
- **Fix and test:** Add the separator to the estimate. Test long separators in a debug build.
- **At HEAD:** open by reading, the formula is unchanged.

### F-004: The plan and the requirements don't always "describe the implemented behavior"

- **Severity:** Low
- **Confidence:** High (statements and code compared, the first three also run)
- **Category:** Documentation; new in this commit
- **Slice / Req:** `sub:claims-tests`
- **Location:** `specs/graph_reqs.md:3` and `plans/graph/graph_G7_results.md:49` make the general claim
- **Evidence:**

  | Statement | In fact |
  | --- | --- |
  | `specs/graph_reqs.md:288`, `docs/SQL.md:742`: `LIMIT` ends a recursion early if the CTE is used once | not with `AS MATERIALIZED` and not in a correlated `LATERAL` (F-007 of `9af53f1`) |
  | `graph_plan.md:670`: in a view, the `ORDER BY` of `DISTINCT ON` doesn't count as a sort | only at the top level of the view (F-006 of `9af53f1`) |
  | `docs/SQL.md:765`, AGG-5, DBSP-2: the sums of `x` and `x²` are exact | not for integers above 2^53 (F-011 of `9af53f1`) |
  | ENG-6: statistics about frequent values reach the rule of ENG-4 | that rule uses the average, as ENG-4 itself says |
  | ENG-10: recursions report rounds and the reason for stopping | only those at the top level, as `docs/EXECUTION.md` says |
  | The plan names `SeriesSource`, `TempTxnHandle`, `MultiwayBuild` and `HoistedState`; the requirements name `RelNode::Series` | none of them exists in `src` |
  | The results list the differences from the original plan | four are missing. Three are in the G5 and G6 results, and the dropped stopping reason `RoundLimit` isn't declared anywhere |
  | ENG-1, item 3: a join may be turned around if the fixed side is larger than `rounds_estimate × frontier_estimate` | no such estimate exists in `src`; according to the G2 results, the fixed side is always built (read) |
  | `src/sql/settings.rs:87`: `recursive_lazy_build_threshold` is the share of rows that a frontier may reach | it is compared with the expected number of rows read |

- **Fix:** Correct these statements, or limit the claim to the sections that were revised.
- **At HEAD:** the plan and the results are unchanged. In the requirements, only two unrelated places changed.

### F-005: `STRING_AGG` differs from PostgreSQL without saying so

- **Severity:** Low
- **Confidence:** High for `fdb` (run); PostgreSQL's behavior is from its documentation, not run
- **Category:** Documentation; the plan's statement is from this phase
- **Slice / Req:** `sub:claims-tests` / AGG-3
- **Location:** `plans/graph/graph_plan.md:386`, `docs/SQL.md:763`
- **Evidence:**
  - **Separator `NULL`:** `fdb` leaves out the value (`a,c` instead of `a` followed by `b` without a separator). The plan calls this "per PostgreSQL", but PostgreSQL keeps the value.
  - **`DISTINCT`:** `fdb` compares only the values. PostgreSQL compares value and separator together.
  - **Types:** `STRING_AGG(k, ',')` on a `BIGINT` fails with a clear error. The docs don't mention that both arguments must be `VARCHAR`.
- **Fix:** Describe the three points in `docs/SQL.md` and correct the plan.
- **At HEAD:** open.

### F-006: Gaps in the changed tests

- **Severity:** Low
- **Confidence:** High for the gaps, Medium for the time limit (read, not observed)
- **Category:** Tests; new in this commit
- **Slice / Req:** `sub:claims-tests`
- **Location:** `tests/view_recovery_tests.rs`, `tests/sql_query_tests.rs`, `src/db/tests.rs:5156` and following
- **Issue:**
  - No view mixes the new aggregates in an order that fails (F-001).
  - There is no test for an `ASYNC` view with an overflow, for a `STRING_AGG` view that becomes empty and is filled again, or for the documented ascending order without `ORDER BY`. The last two work (run by the auditor).
  - Only one of the three random runs of the generated views uses `ASYNC`.
  - `racing_drops_and_replacements_lose_no_delta_of_a_survivor` now stops after 30 s even if it's making progress. On a slow computer it could therefore fail without a defect. It took less than 0.2 s here.
- **Fix:** Add the cases, and apply the time limit only after the first ten rounds.
- **At HEAD:** the list of generated views and the time limit are unchanged.

### F-007: Large groups and damaged files in view maintenance

- **Severity:** Low
- **Confidence:** Medium (read, not run)
- **Category:** Performance, memory; the first three points are new for `STRING_AGG`, the last two are older than this commit
- **Slice / Req:** `sub:aggregates` / DBSP-3
- **Location:** `src/dbsp/ops/agg.rs:793,807,1003-1012,1483-1519`
- **Issue:**
  - Equal rows are added one by one in a loop that doesn't check for cancellation. If value and separator are empty, no memory limit stops it either. A very high number of equal rows could block a commit for a long time. This case is constructed.
  - A changed row rebuilds the whole group. For a result of `L` bytes, this reserves about `12 × L`. A commit therefore fails once a group's text exceeds about a twelfth of the memory limit. The docs mention the rebuild, but not this factor.
  - A view refuses a result of more than 2 GB with a clear error. The same query without a view has no such check.
  - Rows and keys aren't charged to the memory limit while a change is being prepared.
  - When a stored state is read, memory for the stored number of entries is reserved before the number is checked. Whether the checksums catch a damaged file first wasn't checked.
- **Fix:** Check for cancellation in the loop, document the memory factor, and limit the reservation by the remaining length.
- **At HEAD:** not checked, except that `docs/SQL.md` mentions no memory factor in the description of `STRING_AGG`.

## 5. Prioritized remediation

**Tier 1, before the next release**

1. F-001, together with F-001 of `9af53f1`.

**Tier 2**

2. F-002: let `ASYNC` views recover, and document the effect on writers.
3. F-003 to F-007.

**Take care when fixing the variance** (F-002 of `9af53f1`): a view calculates the old result again from its state when a group changes. If the formula changes, views from older checkpoints would remove a row that differs from the stored one. Such a fix must raise `CIRCUIT_STATE_VERSION` or rebuild these views.

## 6. Adversarial tests

1. **Order of the aggregates:** every ordered pair, with closing and opening in between.
2. **`ASYNC` and overflow:** insert `1e200`, delete it, insert normal values. The view must follow again or report an error when read.
3. **Extreme values:** random changes with values from 4.9e-324 to 1e308, infinities and `NaN`, compared bit by bit, as in section 7.
4. **Long separators** from 0 to 10,000 characters, in a debug build and with a small memory limit in a release build.

## 7. Validation results

**Targeted tests** (debug build): `sql_query_tests`, `view_recovery_tests` and the unit tests of `dbsp` and `exec::pipeline::agg`. 157 passed, 3 were ignored, none failed. The changed test in `src/db/tests.rs` passed three times out of three.

**Generated comparisons of views with their query**

| Kind | Compared | Different |
| --- | --- | --- |
| `VAR_*`, `STDDEV_*`, `STRING_AGG` and others, with `DISTINCT`, `FILTER`, transactions and reopening | 2,139 | 0 |
| Variances with extreme values, infinities and `NaN` | 150 | 0 |
| The first kind at HEAD | 2,177 | 0, but 10 of 24 databases no longer opened (F-001) |

For the run at this commit, the generator avoided the orders that fail. Otherwise every run would have ended at F-001.

**Cost** (100,000 rows, 50,000 groups, one update of 10,000 rows): `VAR_POP` took 2.4 s and 24 MB, `AVG` 2.0 s and 20 MB. Both include creating the view. In a group of 50,000 rows, one inserted row costs about 50 ms with `STRING_AGG`, as much as with `ARRAY_AGG`. The docs say that these are rebuilt at every change.

**Checked and not confirmed, or not counted**

- Encoding of the new state: lengths are checked, and damaged input gives an error (read).
- No error arises for a value that is removed again in the same transaction (read).
- `STRING_AGG` without `ORDER BY` has a different order in a view than in a query. This is documented.

**Not verified**

- The full test suite was not run, at the user's request.
- The higher memory use of F-003 in a release build was calculated, not measured.
- F-003 was run with the next commit's build, because its aggregate code is the same.
- ENG-10, ENG-1, the time limit of the test in F-006 and all of F-007 were only read.
