# Audit report: `aef006d`

**Try filters on sampled rows (ST-12)**

- **Target:** `aef006db2c90e564184cccf7d6f40a2c40330e42` (2026-12-31 02:10:00 +0200), range `aef006d^..aef006d`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step C1, `specs/statistics.md` ST-12 and section 3.1
- **Method:** read-only audit by one reviewer per slice, and a second one that did not know the first report. Both results are merged here. Every finding below was then checked again in the code by the orchestrator, and F-001 and F-002 were reproduced
- **Audited at:** `72bf819`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies. `main` moved on to `d20b9b8` during the audit. The findings still apply there; those in `src/db/statistics.rs` are 8 or 9 lines further down

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Estimates from sampled rows never change what a query returns: every error while trying a filter becomes "no estimate", and native functions are kept out twice. Neither review found anything Critical or High. All findings are about the quality of plans, memory or tests. The two that matter: a statement that is cancelled at the wrong moment leaves a table without sampled rows for everybody, and `=` on a column with very long values is estimated as almost no rows.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 4 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:sampled-filters` | `crates/fdb-query/src/exec/xxh3.rs` (+1/-1), `crates/fdb-query/src/sql/opt/access_path.rs` (+13/-0), `crates/fdb-query/src/sql/opt/mod.rs` (+1/-0), `crates/fdb-query/src/sql/opt/sample.rs` (+471/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+79/-31), `docs/SQL_INTERNALS.md` (+13/-1), `plans/statistics_results.md` (+31/-0), `specs/statistics.md` (+1/-1), `src/db/mod.rs` (+4/-2), `src/db/statistics.rs` (+76/-7), `src/db/tests/statistics.rs` (+41/-2), `src/sql/stats.rs` (+39/-10), `src/sql/temp_store.rs` (+4/-1), `tests/spill_tests.rs` (+2/-1), `tests/sql_optimizer_tests.rs` (+75/-0), `tests/udf_catalog_tests.rs` (+31/-0) | R-01 to R-09 |

## 3. Requirement compliance matrix

All requirements belong to `sub:sampled-filters`. `sample.rs` and `opt/stats.rs` are in `crates/fdb-query/src/sql/opt/`.

| Req ID | Requirement | Status | Evidence | Findings |
| --- | --- | --- | --- | --- |
| R-01 | Up to 512 whole rows by reservoir sampling, with a random number that depends only on table and edition | Met | `sample.rs:58-71`, mixed before the cut by size at `:86-89`; seed at `src/db/statistics.rs:493-495` | F-001 |
| R-02 | A column with a value that was left out is marked, and no condition on it is tried; no page number gets into the batch | Partial | `sample.rs:76-79,100-109,153-161`. `=` does not get its fixed share | F-002, F-004 |
| R-03 | At most 256 KB for a table and 16 MB for all, given back when a sample is dropped | Partial | Counted and given back exactly once, `src/db/statistics.rs:343-370`. The 256 KB limit applies to an estimate | F-003, F-005 |
| R-04 | Only conditions without parameters that cannot fail, without native functions and `_row_id`, tried together | Met | `sample.rs:145-164,243-250` | F-004 |
| R-05 | The rules of ST-12 in their order | Partial | `sample.rs:236-277` | F-002 |
| R-06 | `PlanAnswers` remembers the result by table and filters | Met | `src/sql/stats.rs:278-290`, `sample.rs:180-187` | F-006 |
| R-07 | Circuits, filters above a scan and conditions that cannot be tried keep `estimate_filter_selectivity` | Met | Default `None` at `opt/stats.rs:262` | - |
| R-08 | Planning does not fail or call a native function because of a sampled filter | Met | `sample.rs:145-163` | F-004 |
| R-09 | The tests of C1 | Partial | They exist, but several cases cannot detect the defect that they are named for | F-004 |

## 4. Canonical findings

### F-001: Cancelling a statement while it takes the first sample leaves the table without sampled rows for all sessions

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `72bf819` / bug
- **Slice / Req ID:** `sub:sampled-filters` / R-01, R-05
- **Location:** `crates/fdb-query/src/sql/opt/sample.rs:114`, kept at `src/db/statistics.rs:299`
- **Issue and failure scenario:** Session A prepares a join on a table that has no sample yet, and is cancelled while the leaves are read. A ends as cancelled, but its sample is kept, without any rows. Later joins on the table by any session get fixed shares for `<>`, `LIKE`, ranges, lists and conditions that belong together. This lasts until the next edition, `refresh_statistics`, `TRUNCATE` or `ALTER TABLE`, so for a table that is no longer written until the database is closed. Results stay correct.
- **Evidence:**
  1. `sample_leaf` (`src/btree/mod.rs:604`) does not look at the cancellation. The checks in `buffer_pool.rs` are only in the paths that flush pages. So all leaves are read.
  2. `into_rows` calls `rows_to_record_batch`, which starts each column with `stop::check()?` (`crates/fdb-query/src/exec/batch.rs`) and returns `Cancelled`.
  3. `.ok()?` turns that into a sample without rows.
  4. `keep` only tests `sampled.sample.rows() > 0`. That is the number of rows that were counted, not of those that were kept, so the sample is stored.
  5. **Reproduced** with a table of 5,000 rows and a cancelled flag while the first sample is taken. A later session gets the same sample, with 5,000 counted rows and 0 bytes of values. For `n <> 3`, which 9 of 10 rows pass, it estimates 2,424 rows. After `refresh_statistics` it is 4,375.
- **Fix:** let `into_rows` and `summary` return the error, so that `pages.sample()` fails and nothing is kept. Or build the batch under `stop::shield()`.
- **Regression test:** set the flag with `stop::cancellable`, take a sample, and expect either no kept sample or one with `values_bytes() > 0`.
- **At HEAD:** applies, `sample.rs:114` and `src/db/statistics.rs:299` (`:307` at `d20b9b8`).

### F-002: `=` on a column with values on overflow pages counts as almost no rows

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `72bf819` / bug
- **Slice / Req ID:** `sub:sampled-filters` / R-02, R-05
- **Location:** `crates/fdb-query/src/sql/opt/sample.rs:241`
- **Issue and failure scenario:** A table has 100,000 rows, and `doc` has 3 different texts of 5 KB. For `doc = '<text>'` in a join, with 4,000 rows in the sampled leaves, the estimate is about 5 rows. The truth is about 33,000, and it was 10,000 before this commit. Such a low number favours a lookup for each row and a wrong order of the joins. The spec says that conditions on such a column get their fixed share (`specs/statistics.md:119`).
- **Evidence:**
  1. `sample_value` (`src/page/pax_leaf.rs:855`) returns the number of the overflow page, so equal long values count as different ones. Its comment says so.
  2. `ColumnSummary::stats` then estimates `sqrt(100000 / 4000) * 4000 = 20,000` distinct values.
  3. The column is marked, so `try_filter` returns `None`, and line 241 uses `one_value` (1 / 20,000) before `fixed`.
  4. **Reproduced** with 1,500 rows and three texts, so that 500 rows match. The estimate is 423 for texts of 40 bytes, 325 for 200 bytes, and 1 for 20,000 bytes.
- **Limits:** values from 65 bytes up to the overflow threshold are not affected, because their distinct values are counted correctly. For `doc = $1` the estimate has the same error, but there rule 3 of the spec asks for it, which contradicts line 119.
- **Fix:** remember for each column whether one of its values was on an overflow page, and do not use `one_value` then. Say in the spec which rule wins for a parameter.
- **Regression test:** a column with three repeating overflow texts gets 0.1 for `=`. `filters_that_cannot_be_tried_keep_their_fixed_share` only tests `<>` on the long column.
- **At HEAD:** applies, same line.

### F-003: The rows of a table can need more than 256 KB, and the tests accept that

- **Severity / Confidence / Category:** Low / Confirmed by arithmetic / perf
- **Slice / Req ID:** `sub:sampled-filters` / R-03
- **Location:** `crates/fdb-query/src/sql/opt/sample.rs:90-99,121-128`
- **Issue and failure scenario:** The size is an estimate. A `TEXT[]` with 8 empty texts counts as 80 bytes but needs about 132, so a table with many such columns keeps about 420 KB. The fixed size of each column does not count either, which matters for a table with 2,000 columns and few sampled rows. The tests allow 1.5 and 2 times the limit (`:453`, `:469`). The limit of 16 MB for all tables counts the real size, so the total stays bounded.
- **Evidence:** `value_bytes` counts 8 bytes for each element of a list, while the view of a text needs 16.
- **Fix:** count 16 bytes for texts in lists, or remove rows until `get_array_memory_size()` fits. Then assert `<= MAX_BYTES`.
- **Regression test:** the wide table of the existing test, with lists of empty texts.
- **At HEAD:** applies, same lines.

### F-004: Several test cases cannot detect the defect that they are named for

- **Severity / Confidence / Category:** Low / Confirmed / test-gap
- **Slice / Req ID:** `sub:sampled-filters` / R-02, R-04, R-08, R-09
- **Location:** `tests/udf_catalog_tests.rs:1511`, `crates/fdb-query/src/sql/opt/sample.rs:296`, `tests/sql_optimizer_tests.rs:4651`
- **Issue and failure scenario:**
  - **Native function:** the optimizer never moves a filter with a native call into a scan (`opt/rewrite.rs:775-792`), so such a filter never reaches `filter_share`. The test would also pass without the checks in `try_filter`.
  - **Page number:** the plan names this case, but the unit test only has a text of 100 bytes. No test puts a `UInt64` into a text column.
  - **Division by zero:** one of 20,000 rows has the value that fails, so the sample hardly ever contains it. Only `is_err()` is checked.
  - **Two shares** (`tests/sql_optimizer_tests.rs:4632,4635` at HEAD): the primary key also answers `p.id < 5000`. `p.country = 0 AND p.language = 101` accepts everything below 8 %, so two independent fixed shares would pass as well.
- **Evidence:** as above.
- **Fix and regression test:** unit tests of `try_filter` with a native call and with a page number, both expecting `None`. For the division, a table with fewer than 512 rows, and a check for the kind of error.
- **At HEAD:** applies.

### F-005: A new sample can lose its rows because the old one of the same table still counts

- **Severity / Confidence / Category:** Low / Confirmed by code trace / perf
- **Slice / Req ID:** `sub:sampled-filters` / R-03
- **Location:** `src/db/statistics.rs:247-248,356-361,533`
- **Issue and failure scenario:** All samples together are close to 16 MB, and a table gets a new edition. `KeptSample::new` counts the new rows while the old sample is still kept, finds no room and removes them. Then the old sample is dropped. The table has no sampled rows until its next edition, although they would have fitted. That needs at least 64 joined tables with samples of the full size.
- **Evidence:** `pages.sample()` counts at `:533`, and `keep` replaces the old sample only after that (`:247`, `:299`).
- **Fix:** drop the rows of the old sample first if there is no room, or give its bytes to the new one.
- **Regression test:** a limit of 1.5 samples. Replace a sample and expect rows.
- **At HEAD:** applies.

### F-006: The key of a remembered share prints all literals, also for a hit

- **Severity / Confidence / Category:** Low / **Unverified risk**, the cost was not measured / perf
- **Slice / Req ID:** `sub:sampled-filters` / R-06
- **Location:** `crates/fdb-query/src/sql/opt/sample.rs:180-187`, `src/sql/stats.rs:283`
- **Issue and failure scenario:** A join with a literal of several MB, or with a very long `IN` list, formats all of it in every pass of the optimizer. The keys stay in memory until planning ends, and no memory limit counts them.
- **Evidence:** `format!("{:?}", self.filters)` runs before the lookup.
- **Fix:** compare or hash the filters instead of printing them.
- **Regression test:** measure `prepare` for a join with a literal of 4 MB, before and after.
- **At HEAD:** applies.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Findings | Root cause | Specialty |
| --- | --- | --- | --- |
| 1 | F-001 | An error while building the rows is swallowed | `sub:sampled-filters` |
| 2 | F-002 | Overflow values have no usable number of distinct values | `sub:sampled-filters` |
| 3 | F-004 | Tests that do not reach the code they are about. Do it with 1 and 2 | `dom:testing` |
| 4 | F-003, F-005 | Accounting of the sampled rows | `dom:concurrency-perf` |
| 5 | F-006 | Measure first | `dom:concurrency-perf` |

## 6. High-leverage adversarial and differential tests to add

- Cancel at each point of the first sample. Afterwards the table has no sample, or one with rows (F-001).
- Three repeating overflow texts and `doc = '...'` in a join: the estimate is the fixed share (F-002).
- Random conditions that cannot fail, on a table with at most 512 rows: the estimated share equals that of `COUNT(*)`, also with `NULL` in all columns.
- Threads that replace, truncate and drop tables while others plan. In the end, the counter equals the sum of the kept samples, and 0 without tables.

## 7. Validation results and unverified areas

Checks at `72bf819`, in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 90 test programs, debug build | 2,167 passed, 0 failed, 14 ignored |

- The unit tests of `fdb` ran in two parts, because the first run ended at a time limit of the audit (25 minutes) after 350 tests. The other 211 ran after it.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- The numbers in `plans/statistics_results.md`, and the time that sampled filters add to planning.
- `plans/statistics_results.md:182` says that a filter keeps "1,600 rows and not 535". With the 2,000 rows of that test, a fixed share of a third would be 660, so the two numbers may not have the same basis.
- How often F-001 happens. The window is the time to read 8 leaves, which is longest with a cold cache.
- Whether the changed query in `tests/spill_tests.rs` still spills both sides for every order of the joins.
