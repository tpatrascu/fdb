# Audit report: `0839285`

**Keep the samples of tables, and number their statistics (ST-1 to ST-3, ST-5, ST-8)**

- **Target:** `083928587d74b6b66227979bac2211f2adb8573a` (2026-12-30 23:35:28 +0200), range `0839285^..0839285`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step A2, `specs/statistics.md` ST-1 to ST-5 and ST-8
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The structure is sound: the numbers never go down, the handle is looked up again for each page, and errors never reach `prepare`. But the way distinct values of an index are kept is wrong as soon as two indexes begin with the same column. The estimate then falls back to the clustered sample, which is what the index was meant to correct. That is a regression, and `PRIMARY KEY (space, id)` plus a second index on `(space, ...)` has exactly this shape. Results of queries stay correct; plans get worse.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 1 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:table-statistics` | `crates/fdb-query/src/sql/opt/stats.rs` (+147/-36), `docs/SQL_INTERNALS.md` (+18/-1), `plans/statistics_results.md` (+26/-0), `specs/statistics.md` (+1/-1), `src/btree/mod.rs` (+29/-26), `src/db/catalog.rs` (+2/-0), `src/db/checkpoint.rs` (+5/-0), `src/db/mod.rs` (+1/-63), `src/db/statistics.rs` (+425/-2), `src/db/tests.rs` (+1/-0), `src/db/tests/statistics.rs` (+293/-0), `src/db/txn.rs` (+1/-0), `src/sql/stats.rs` (+62/-37), `src/sql/temp_store.rs` (+15/-17), `tests/docs_tests.rs` (+18/-2) | R-01, R-02, R-03, R-04, R-05, R-06, R-07, R-08, R-09, R-10 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | `TableStatistics` in an `Arc` of the handle; numbers never go down, also after `TRUNCATE` and rollback | `sub:table-statistics` | Met | `src/btree/mod.rs:140`, `src/sql/temp_store.rs:109-121` | - |
| R-02 | `write_row` counts each inserted, updated and deleted row; system tables are never checked | `sub:table-statistics` | Met | `src/db/txn.rs:454`, four callers | - |
| R-03 | Rules of a check: doubling at once, half or as many changes after 10 s, `check_at` also after an error, a delayed edition is not forgotten | `sub:table-statistics` | Partial | Thresholds right (`src/db/statistics.rs:183-222`); lost after a failed check | F-002 |
| R-04 | First the sample, then the basis, then the edition; unused samples are removed | `sub:table-statistics` | Met | `src/db/statistics.rs:226-244` | - |
| R-05 | Five numbers per column give the numbers of the old formula; distinct values of indexes are scaled | `sub:table-statistics` | Broken | Formula equal, but wrong with two indexes on one leading column | F-001 |
| R-06 | An empty sample is not kept; `first_sample` is locked and the sample looked up again; not stored for a replaced handle | `sub:table-statistics` | Met | `src/db/statistics.rs:250-281` | F-004 |
| R-07 | Gate and `smo_lock` anew for each page, handle looked up again | `sub:table-statistics` | Met | `src/db/statistics.rs:360-427`, at most 8 leaves | - |
| R-08 | `TRUNCATE` and `ADD COLUMN` remove the sample; vacuum makes a check due | `sub:table-statistics` | Met | `src/db/catalog.rs:776,1367`, `src/db/checkpoint.rs:150` | - |
| R-09 | A damaged page leads to a plan without a sample, never to an error | `sub:table-statistics` | Met | `src/db/statistics.rs:147,160,265` | - |
| R-10 | `column_stats_cache`, `table_stats_epoch` and `COLUMN_STATS_CACHE_TABLES` are gone | `sub:table-statistics` | Met | Names only in the forbidden list of `tests/docs_tests.rs` | - |

## 4. Canonical findings

### F-001: A second index with the same first column cancels the distinct values of the index

- **Severity:** High | **Confidence:** Confirmed (code trace) | **Category:** bug | **Slice:** `sub:table-statistics` | **Req ID:** R-05
- **Location:** `crates/fdb-query/src/sql/opt/stats.rs:157`
- **Issue and concrete failure scenario:** Table `events(device, ts, kind)` is loaded device by device, 10,000 devices with 100 rows each, with indexes `(device, ts)` and `(device, kind)`. The 8 sampled leaves see about 20 devices, and both indexes know about 10,000. The planner gets about 20 distinct values instead of 10,000. A join on `device` is then estimated about 500 times too large, and `GROUP BY device` at 20 groups. An even number of such indexes gives the wrong number, an odd one the right one.
- **Evidence:** `take_sample` calls `use_index` once per index (`src/db/statistics.rs:408-428`). The second call takes `column.stats(sampled, rows).ndv` as "what the sample alone said" (`stats.rs:157`), but `stats` already applies `in_index` of the first call (`stats.rs:189-193`) and returns `d1`. So `in_index = (d2, d1)`, and later `ndv = d2 * e / d1`, which is about `e`, the estimate of the clustered sample. The parent commit overwrote the value with that of the last index (`src/sql/stats.rs`, `st.ndv = Some(distinct.clamp(..))`), so this is a regression.
- **Recommended fix and test:** Work out the estimate without `in_index`, for example by setting it to `None` first. Unit test: call `use_index` twice for one column and expect the value of the second index. End to end: two indexes on one clustered column, compared with one index.
- **At HEAD:** Present at `crates/fdb-query/src/sql/opt/stats.rs:195-202`, called from `src/db/statistics.rs:523`.

### F-003: No test covers more than one index per column, or a table that changes while it is sampled

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:table-statistics` | **Req ID:** R-05, R-06, R-07
- **Location:** `src/db/tests/statistics.rs:1`
- **Issue and concrete failure scenario:** `use_index` is only tested with one call per column (`stats.rs:1698`), so F-001 passes all tests. No test drops, truncates or alters a table between two leaves of a sample. Removing the `Arc::ptr_eq` checks or the lock `first_sample`, or raising the edition before the sample is stored, would leave the tests of this commit green.
- **Evidence:** Read all tests in `src/db/tests/statistics.rs` and the unit tests of `SampleSummary` as of the commit.
- **Recommended fix and test:** Add a test hook between two leaves, and the tests of section 6.
- **At HEAD:** F-001 is still not caught by a test. `8fbafdf` added a test with `DROP`, `TRUNCATE` and `VACUUM` next to the thread.

### F-002: A failed check forgets a delayed edition

- **Severity:** Low | **Confidence:** Confirmed (code trace), trigger possible | **Category:** bug | **Slice:** `sub:table-statistics` | **Req ID:** R-03
- **Location:** `src/db/statistics.rs:202-204`
- **Issue and concrete failure scenario:** All rows are updated right after an edition, the check returns `CheckAgain`, and the writes stop. When the 10 seconds end, one page cannot be read for a passing reason such as `BufferPoolFull`. Nobody checks again, and prepared statements keep the old plan until another quarter of the rows changes. ST-5 says that a delayed edition is not forgotten.
- **Evidence:** `check` clears `early` and `basis.again` and moves `check_at` before `rows?` returns the error (`statistics.rs:200-204`); an error of `pages.sample()` at `:230` does the same. `is_due()` is false afterwards.
- **Recommended fix and test:** If an edition was due, restore `again` and `early` with a later time after an error. Test with a read error that is injected once.
- **At HEAD:** Present at `src/db/statistics.rs:220-223`. The thread of `8fbafdf` does not put the table back into `later` either.

### F-004: An empty sample is taken again for every plan, also if the table has many pages

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** perf | **Slice:** `sub:table-statistics` | **Req ID:** R-06
- **Location:** `src/db/statistics.rs:280`
- **Issue and concrete failure scenario:** In a queue table most rows are deleted but not vacuumed, and the live rows are on the last leaves. All 8 sampled leaves hold only dead rows, so nothing is kept. Each plan with a join or a group reads 8 leaves and the paths of each index again, and concurrent planners wait for each other at `first_sample`. The parent commit remembered this result.
- **Evidence:** `sample` (`:263-270`) -> `take_sample` (`:395-430`) -> `keep` drops samples with `rows() == 0` (`:280`). "Taking it costs nothing" (ST-3) only holds for a table without pages.
- **Recommended fix and test:** Do not ask the indexes if the sample is empty, and keep an empty one until `changes` moves if more than one leaf was read. Count the samples of repeated `prepare` calls.
- **At HEAD:** Present at `src/db/statistics.rs:299` and `:503`.

### F-005: The lock order does not name the new locks

- **Severity:** Low | **Confidence:** Confirmed | **Category:** architecture | **Slice:** `sub:table-statistics` | **Req ID:** R-07
- **Location:** `src/btree/mod.rs:11-24`
- **Issue and concrete failure scenario:** `basis` and `first_sample` are held while `checkpoint_gate` is taken for reading, and `sample` while `Database::catalog` is. Code that asks for an edition while it holds the gate could deadlock with a checkpoint that waits for the gate. No cycle exists today, but the file that others rely on does not say so.
- **Evidence:** `statistics.rs:192` -> `:367` and `:263` -> `:367` (gate), `:276-279` (catalog). The list in `btree/mod.rs:11-24` has none of them.
- **Recommended fix and test:** Add `first_sample`/`basis` -> `checkpoint_gate`, and `sample` -> `Database::catalog`.
- **At HEAD:** Present. `8fbafdf` only added the lock of the thread's queue.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | `use_index` reads an estimate that already contains the previous index | F-001 | `sub:table-statistics` |

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Tests of the service cover neither indexes nor interleavings | F-003 | `dom:testing` |
| 2 | A failed check drops the state of a delayed edition | F-002 | `sub:table-statistics` |
| 3 | Empty samples of non-empty trees are not remembered | F-004 | `dom:concurrency-perf` |
| 4 | The documented lock order lacks the locks of the service | F-005 | `dom:architecture` |

## 6. High-leverage adversarial and differential tests to add

- Property: for 1 to 4 indexes with the same first column, in any order, the distinct values at the sampled size are those of the last index.
- Differential: `column_stats` against the formula of the parent commit, for clustered tables with random sets of indexes.
- A hook between two leaves runs `TRUNCATE`, `DROP TABLE` or `ADD COLUMN`: the old sample is never kept, and the next plan has the right number of columns.
- One read fails exactly when a delayed edition is due, and nothing is written afterwards: the edition still comes.
- Eight threads prepare a join on a table that has only dead rows: the number of samples stays bounded.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- `ADD COLUMN` during a sample does not read out of bounds: `sample_leaf` uses the smaller number of columns, and `kept()` compares the count.
- `changes - basis.changes` cannot underflow, because both are read under `basis`.
- `TRUNCATE` next to a check does not lose the check: the added rows keep it due.

**Not verified**

- How much slower real queries get because of F-001. `plan-bench` has no table with two indexes on one clustered column.
- How often `BufferPoolFull` really occurs during a check (F-002).
