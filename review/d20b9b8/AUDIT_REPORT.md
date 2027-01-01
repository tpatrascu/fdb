# Audit report: `d20b9b8`

**Tell NaN from -NaN when deriving filters through join keys**

- **Target:** `d20b9b8190ae2f026472766d0e8ef229dfb63484` (2027-01-01 00:54:39 +0200), range `d20b9b8^..d20b9b8`, without uncommitted changes
- **Plan / spec:** finding F-001 of `review/a448bbf/AUDIT_REPORT.md`
- **Method:** read-only audit by one reviewer for two small commits, with separate results. Every finding below was then checked again in the code by the orchestrator. The new tests were also run without the fix, in a copy outside the repository
- **Audited at:** `d20b9b8`. Line numbers are those of the target commit, and the code of the findings is the same at `d20b9b8`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The lost rows are fixed: two conditions have the same text only if they are equal, also for lists and for `REAL`. The new tests check rows, not only plans, and fail without the fix. What remains is a comment that now belongs to the wrong test.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:derived-filters` | `crates/fdb-query/src/sql/opt/derive.rs` (+60/-1), `tests/derived_filter_tests.rs` (+47/-1) | R-01 to R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Two conditions that are not equal never have the same key | `sub:derived-filters` | Met | `crates/fdb-query/src/sql/opt/derive.rs:95-115`. `Debug` is unambiguous except for the bits of a `NaN`, and those follow in a fixed order | - |
| R-02 | Equal conditions still have the same key | `sub:derived-filters` | Met | `derive.rs:98-103`: `MirExpr::any` visits equal trees in the same order | - |
| R-03 | Equality of `NaN`, `-NaN`, `0.0` and `-0.0` agrees with how joins and filters compare | `sub:derived-filters` | Met | `crates/fdb-query/src/sql/expr.rs:1101`, `exec/join_core.rs:59-77`; both keys must have the same type (`derive.rs:180`) | - |
| R-04 | No other key of this phase has the same problem | `sub:derived-filters` | Met | All three uses go through `text` (`derive.rs:47,77,389`) | - |
| R-05 | The tests fail without the fix and check results | `sub:derived-filters` | Met | Run without the fix: 1 row instead of 2, and equal text for `NaN` and `-NaN` | F-001 |

## 4. Canonical findings

### F-001: The comment of the random test now belongs to the new one

- **Severity / Confidence / Category:** Low / Confirmed / test-gap
- **Slice / Req ID:** `sub:derived-filters` / R-05
- **Location:** `tests/derived_filter_tests.rs:412-415`
- **Issue and failure scenario:** The comment about `FDB_JOIN_STEPS` and `FDB_JOIN_SEED` is now above `a_union_of_both_signs_of_nan_keeps_the_rows_of_both`, which reads neither. `random_joins_with_filters_on_keys_give_the_same_rows_with_every_plan_and_as_views` reads both and has no comment anymore. Whoever wants to repeat a failed random run looks in the wrong place.
- **Evidence:** The new test was inserted between the comment and its function.
- **Fix and regression test:** move the two lines down to the random test. No test is needed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:derived-filters`

## 6. High-leverage adversarial and differential tests to add

- Filters in the branches of a `UNION ALL` in the random test. Today its branches have none (`tests/derived_filter_tests.rs:538`), so it could not have found this defect.
- The same union with `0.0` and `-0.0`, with `IN (NaN, 1.0)` and `IN (-NaN, 1.0)`, and with `NaN` in a `DOUBLE[]`, compared with `prepare_unoptimized`.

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

- Whether a stored view that was saved with the wrong filter is computed again when the database is opened. `docs/SQL_INTERNALS.md` says so.
- `ScanFilters::key` (`opt/sample.rs:186`) also uses the text of filters. Two scans still have different keys, because the numbers of their columns are part of it. So nothing was found there.
