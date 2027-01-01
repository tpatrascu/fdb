# Audit report: `f9ba680`

**Keep the distinct values of a column that begins several indexes**

- **Target:** `f9ba6807f2ac5ea5638e8f5129d827e3a1969ceb` (2026-12-31 22:31:41 +0200), range `f9ba680^..f9ba680`, without uncommitted changes
- **Plan / spec:** finding F-001 (High) of `review/0839285/AUDIT_REPORT.md`
- **Method:** read-only audit by one reviewer for two small commits, with separate results. Every finding below was then checked again in the code by the orchestrator. The new tests were also run without the fix, in a copy outside the repository
- **Audited at:** `d20b9b8`. Line numbers are those of the target commit, and the code of the findings is the same at `d20b9b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The fix is right: the estimate of the sample is taken without an earlier index, so any number of indexes gives the number of the last one. Both new tests fail without the fix. The rule that the **last** index counts is as before `0839285`, but it is not always the best choice.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:index-distinct` | `crates/fdb-query/src/sql/opt/stats.rs` (+26/-5), `src/db/tests/statistics.rs` (+21/-0) | R-01 to R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Several indexes that begin with the same column do not cancel out | `sub:index-distinct` | Met | `crates/fdb-query/src/sql/opt/stats.rs:196-204` | - |
| R-02 | The choice of the index is stable and good | `sub:index-distinct` | Partial | Stable: indexes are always sorted by their number (`src/db/mod.rs:982`, `src/db/index_build.rs:562`). Not always the best one | F-001 |
| R-03 | Empty samples, only `NULL`, and tables that shrink are handled | `sub:index-distinct` | Met | `stats.rs:219-242`, `src/index/mod.rs:1094`: never 0, `NaN` or infinite | - |
| R-04 | Everything else that uses `in_index`, `null_frac` and `max_freq` stays consistent | `sub:index-distinct` | Met | `stats.rs:232-241` | - |
| R-05 | The tests fail without the fix | `sub:index-distinct` | Met | Run without the fix: 1,042 instead of 5,000 distinct values, and `a_second_index_on_a_column_does_not_change_its_distinct_values` fails too | - |

## 4. Canonical findings

### F-001: The newest index counts, also if another one knows the distinct values better

- **Severity / Confidence / Category:** Low / Confirmed by code trace, the size of the effect is an **unverified risk** / perf
- **Slice / Req ID:** `sub:index-distinct` / R-02
- **Location:** `crates/fdb-query/src/sql/opt/stats.rs:193-203`, called at `src/db/statistics.rs:513-534`
- **Issue and failure scenario:** A table has an index `(space, id)` and later gets `(space, path)` with long paths. The leaves of the new index hold few entries, so 8 of them give few pairs of neighbours to compare. If no pair differs, the estimate is at most 8 distinct values, and it replaces the better one of the first index. Joins on `space` are then estimated too large.
- **Evidence:** `estimate_prefix_ndv` returns `max(entries * changes / pairs, leaf_prefixes, 1)` (`src/index/mod.rs:1094`), and the loop replaces the number without comparing. This is no regression: the last index also won before `0839285`.
- **Fix and regression test:** keep the number with the most compared pairs. Test: a narrow and a wide index on one column, created in both orders, give about the same number.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:index-distinct`

## 6. High-leverage adversarial and differential tests to add

- One to four indexes in every order give the same number as the deciding one alone, for several sizes of the table.
- A narrow and a wide index on the same column, in both orders (F-001).
- A column that is mostly `NULL`, with two indexes.

## 7. Validation results and unverified areas

Checks at `d20b9b8`, which contains all four commits that were audited together (`eef2238`, `f9ba680`, `138e42e`, `d20b9b8`), in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 90 test programs, debug build | 2,173 passed, 0 failed, 14 ignored |
| The new tests of the four commits, with the four fixes taken out | All of them fail, as they should |

- The unit tests of `fdb` ran in six parts at the same time.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- How often a wide index gives a clearly worse number in practice (F-001).
