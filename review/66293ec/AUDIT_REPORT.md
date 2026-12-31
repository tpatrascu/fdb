# Audit report: `66293ec`

**Choose the index of UPDATE and DELETE like that of a query**

- **Target:** `66293ec0d3c860b5db327b4844f53ba088bdce1b` (2026-12-30 23:03:49 +0200), range `66293ec^..66293ec`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md` step B5
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The second search for an index is gone, and the shared one was compared with it line by line: types, flipped comparisons, `BETWEEN`, prefixes and `NULL` behave as before, and each filter is still checked again on the row. No wrong result is reachable in ordinary use. The documentation now says that `UPDATE` and `DELETE` find the same indexes as queries, which is not true for filters that only the optimizer of queries simplifies.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:dml-access-path` | `crates/fdb-query/src/sql/ir/mod.rs` (+7/-5), `crates/fdb-query/src/sql/opt/access_path.rs` (+176/-98), `crates/fdb-query/src/sql/planner.rs` (+0/-22), `docs/INDEXES.md` (+1/-1), `docs/SQL_INTERNALS.md` (+1/-1), `plans/planner_results.md` (+14/-0), `src/sql/statement_plan.rs` (+26/-183), `tests/docs_tests.rs` (+4/-0), `tests/sql_index_tests.rs` (+74/-0) | R-01, R-02, R-03, R-04, R-05, R-06, R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | One search for candidates and one comparison for both kinds of expressions | `sub:dml-access-path` | Met | `KeyExpr` in `crates/fdb-query/src/sql/opt/access_path.rs:376-461`; the old copy is deleted | - |
| R-02 | The index returns at least the matching rows, and the filter is still applied | `sub:dml-access-path` | Met | Same rules as the deleted code, except for one guard | F-002 |
| R-03 | Filters with `OLD` and `NEW` still work in triggers | `sub:dml-access-path` | Met | `Transition` counts as fixed and as a parameter | F-003 |
| R-04 | Same order of rows, and no row changed twice | `sub:dml-access-path` | Met | `serial: true`; matches are collected before the first write | - |
| R-05 | `SELECT`, `UPDATE` and `DELETE` use the same index for the same filters | `sub:dml-access-path` | Partial | Not for `IN` with one value and similar forms | F-001 |
| R-06 | The row filters of a user still apply | `sub:dml-access-path` | Met | First conjunct, `TableTarget::visible` | - |
| R-07 | Queries behave as before | `sub:dml-access-path` | Met | The path for `MirExpr` is the same, arm by arm | - |

## 4. Canonical findings

### F-001: `UPDATE` and `DELETE` scan the table for filters for which a query uses the index

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** missing-req | **Slice:** `sub:dml-access-path` | **Req ID:** R-05
- **Location:** `src/sql/statement_plan.rs:1575`
- **Issue and concrete failure scenario:** `t` is a large table with the primary key `id`. `SELECT * FROM t WHERE id IN (7)` uses the key, and `DELETE FROM t WHERE id IN (7)` reads the whole table. The same goes for `NOT (a <> 7)`, and for a user whose right says `WHERE space IN (1)` with the key `(space, id)`: each `UPDATE ... WHERE id = 7` reads everything. This was so before the commit. But the commit claims parity in `docs/INDEXES.md` ("finds and compares the same indexes") and `docs/SQL_INTERNALS.md` ("with the same search and costs as queries").
- **Evidence:** For queries, `simplify_expr` turns an `InList` with one value into `=` (`crates/fdb-query/src/sql/opt/rewrite.rs:376`). `UPDATE` and `DELETE` split their conjuncts and pass them on as they are (`statement_plan.rs:1575-1577`). `as_binary` and `as_between` return `None` for an `InList` (`access_path.rs:425-441`), so there is no candidate.
- **Recommended fix and test:** Simplify these forms for `BoundExpr` before the search, or correct both documents and write the limit into the results. Add the three filters to the test of parity.
- **At HEAD:** Present at `src/sql/statement_plan.rs:1592`, `docs/INDEXES.md` and `docs/SQL_INTERNALS.md`.

### F-002: The check that kept `_row_id` out of the candidates is gone

- **Severity:** Low | **Confidence:** Possible (needs two DDL statements between two neighbouring reads) | **Category:** concurrency | **Slice:** `sub:dml-access-path` | **Req ID:** R-02
- **Location:** `crates/fdb-query/src/sql/opt/access_path.rs:368`
- **Issue and concrete failure scenario:** The host prepares `DELETE FROM t WHERE _row_id > 5`. Between two neighbouring reads in the binder, others commit `ADD COLUMN c BIGINT` and `CREATE INDEX ON t (c)`. The position of `_row_id` in the filter is now that of `c` in the statistics, and the candidate becomes `c > 5`. If it is chosen, rows with a small or empty `c` are not deleted, without an error.
- **Evidence:** The deleted code required `*index < n_user` from the bound relation. The new one maps all columns of `stats.col_types` (`:368`), which are read later. `relation_table` reads the schema and then the indexes (`src/sql/statement/catalog.rs:103-104`), and `TableTarget::new` reads the schema again. It compares the versions only for users and not for the host (`src/sql/statement/user_dml.rs:154-160`).
- **Recommended fix and test:** Pass `rel.user_col_count` and map only so many columns, or compare the versions for the host too. Test `pick_table_index` with statistics that have one more column.
- **At HEAD:** Present at `crates/fdb-query/src/sql/opt/access_path.rs:368`.

### F-003: The new test has no filter for which the two sides could differ

- **Severity:** Low | **Confidence:** Likely (not run on the parent commit) | **Category:** test-gap | **Slice:** `sub:dml-access-path` | **Req ID:** R-03, R-05
- **Location:** `tests/sql_index_tests.rs:1712`
- **Issue and concrete failure scenario:** All 13 filters are of forms that the deleted code handled in the same way, so by reading, the test passes on the parent commit too. F-001 is therefore not seen. And no test of triggers looks at the index: if `is_fixed` refused `OLD` and `NEW` one day, triggers would read whole tables and all tests would stay green.
- **Evidence:** The list of filters at `:1739-1755`, compared with `dml_index_candidates` of the parent commit.
- **Recommended fix and test:** Add the filters of F-001, and check that `WHERE id = OLD.id` in a trigger uses the key.
- **At HEAD:** Present at `tests/sql_index_tests.rs:1712`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Filters of `UPDATE` and `DELETE` are not simplified before the search | F-001 | `sub:dml-access-path` |
| 2 | Columns are counted from a later read of the schema than the filters | F-002 | `dom:concurrency-perf` |
| 3 | The test of parity only has filters that both versions knew | F-003 | `dom:testing` |

## 6. High-leverage adversarial and differential tests to add

- Differential: random filters (`IN` with one value, `NOT`, `BETWEEN` with reversed bounds, `NULL`, `NaN`, `-0.0`, 7.5 against `BIGINT`). `SELECT`, `UPDATE` and `DELETE` hit the same rows, with and without indexes.
- `EXPLAIN` of the three statements for `id IN (7)`, `NOT (a <> 7)`, `CAST(id AS BIGINT) = 7`, and for a user with `WHERE space IN (1)`.
- A trigger with `WHERE id = OLD.id AND b >= NEW.b`, also with `NULL` fields: it uses the index and changes the right rows.
- `UPDATE t SET a = a + 1 WHERE a >= $1` with an index on `a`: each row changes once.
- `pick_table_index` with statistics that have one column more than the bound relation, and a range of `_row_id`.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- Keys that can fail, such as `1 / 0`, are not worked out while planning. The scan falls back to the table as before.
- Native functions are still excluded as keys.

**Not verified**

- `is_fixed` accepts `random()`, as the code before it did. `DELETE ... WHERE a = CAST(floor(random() * 10) AS BIGINT)` seems to work out the key once and the filter again for each row. This was not caused by the commit and was not run.
