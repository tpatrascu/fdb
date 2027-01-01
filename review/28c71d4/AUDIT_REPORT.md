# Audit report: `28c71d4`

**Look up many changed keys of a view with one cursor**

- **Target:** `28c71d4529d9cfd3c90e343d272576a330efc2f2` (2027-01-01 01:19:48 +0200), range `28c71d4^..28c71d4`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 11 (N15, N16), `specs/planner.md` PL-24
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

A step of a view now looks up all changed keys of a join with one cursor per side. No way was found to get wrong rows: the cursor finds its position for each key, also for missing ones and across blocks, and older files stay readable. What is left are details of the memory rules and gaps in the new test.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:view-join-lookups` | `crates/fdb-query/src/dbsp/circuit/tests.rs` (+158/-0), `crates/fdb-query/src/dbsp/ops/join.rs` (+378/-191), `crates/fdb-query/src/dbsp/ops/mod.rs` (+3/-0), `crates/fdb-query/src/exec/spill/run_file/mod.rs` (+5/-0), `crates/fdb-query/src/exec/spill/run_file/tests.rs` (+1/-0), `crates/fdb-query/src/exec/spill/run_file/writer.rs` (+5/-3), `crates/fdb-query/src/exec/spill/spine/compact.rs` (+8/-1), `docs/DBSP_ZSETS.md` (+2/-0), `plans/planner_next_plan.md` (+2/-0), `plans/planner_next_results.md` (+25/-0) | R-01 to R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Every kind of join gives the same changes as before | `sub:view-join-lookups` | Met | `crates/fdb-query/src/dbsp/ops/join.rs:416-516,1601-1680,1801-2060` | - |
| R-02 | The cursor finds each key in each run, in any order | `sub:view-join-lookups` | Met | `crates/fdb-query/src/exec/spill/merge/cursor.rs:486-570`, `run_file/reader.rs:1262` | - |
| R-03 | Rows that are passed on together respect the limits and nothing is left behind | `sub:view-join-lookups` | Met | `join.rs:668-815`, the last ones at `:512` | - |
| R-04 | Nothing is kept if less than half of the memory is free, and no more memory is needed than before | `sub:view-join-lookups` | Partial | `join.rs:626-638`. Each cursor only looks at itself | F-001, F-002 |
| R-05 | Cancelling still works within long steps | `sub:view-join-lookups` | Met | `crates/fdb-query/src/exec/spill/spine/probe.rs:327-345`, `merge/mod.rs:405-426` | - |
| R-06 | Blocks on disk hold at most 128 KiB, and a larger row gets one of its own | `sub:view-join-lookups` | Met | `run_file/writer.rs:588-618`, `spine/compact.rs:57,500`. Readers take the sizes from the index of the file | - |
| R-07 | The test compares all kinds of joins with an independent calculation | `sub:view-join-lookups` | Partial | The calculation is independent, but several kinds are missing | F-003 |

## 4. Canonical findings

### F-001: A join keeps blocks although little memory is free

- **Severity / Confidence / Category:** Low / Confirmed for the kept blocks. **Unverified risk** that a step fails because of it / perf
- **Slice / Req ID:** `sub:view-join-lookups` / R-04
- **Location:** `crates/fdb-query/src/dbsp/ops/join.rs:626-638,1634,1845-1848`
- **Issue and failure scenario:** `docs/DBSP_ZSETS.md:103` says that nothing is kept between two lookups if less than half of the memory is free. An outer, semi or anti join has five cursors, and each one only checks this when its own lookup ends. If memory gets short later, the blocks of the other four stay. In recursions, the two counters for `NOT EXISTS` also stay for the whole batch without any check. A step near its memory limit could fail that succeeded before. This was not seen in a run.
- **Evidence:** `Lookups::end` is the only place that calls `is_short`. An error because of memory is passed on without giving up the other cursors. A counter only gives up its own blocks before it tries again (`spine/probe.rs:161-175`).
- **Fix and regression test:** if memory runs out, give up all kept blocks and try the lookup once more. Test: find the smallest limit that works for a wide row after many narrow ones, and compare it with a run that keeps nothing.

### F-002: Rows of a view in memory are charged again while they are passed on

- **Severity / Confidence / Category:** Low / Confirmed for the charge. **Unverified risk** that another view is refused / perf
- **Slice / Req ID:** `sub:view-join-lookups` / R-04
- **Location:** `crates/fdb-query/src/dbsp/ops/join.rs:765-780`
- **Issue and failure scenario:** A view in memory has a text column with 30 MB. Each time a join passes on rows from it, these 30 MB are charged once more for a moment, although only a few rows are copied. The charge also counts for the pool that all views share, so another view that needs memory at that moment could be refused.
- **Evidence:** `concat_batches` shares the buffers of text columns instead of copying them (`append_array` in `arrow-array` 60.2.0). `record_batch_memory_bytes` counts each buffer as a whole. A refusal of this charge itself is harmless, because the rows are then passed on one lookup at a time.
- **Fix and regression test:** only charge what the copy adds. Test: the peak of such a step stays close to the size of the state.

### F-003: The new test covers fewer joins than the results say

- **Severity / Confidence / Category:** Low / Confirmed by reading the test / test-gap
- **Slice / Req ID:** `sub:view-join-lookups` / R-07
- **Location:** `crates/fdb-query/src/dbsp/circuit/tests.rs:2237-2244`
- **Issue and failure scenario:** `plans/planner_next_results.md:145` says that it compares all kinds of joins. Missing are `RIGHT` and `FULL` joins, `EXISTS` without another condition, joins over ranges, and recursions. Its keys are never `NULL`, and there is no memory limit between 128 KiB and 64 MiB, where blocks are first kept and then given up.
- **Evidence:** Read the list of cases.
- **Fix and regression test:** add them, with `NULL` keys, rows that occur several times, and limits of 1 to 4 MiB.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:view-join-lookups`
- F-002 (Low), `sub:view-join-lookups`
- F-003 (Low), `sub:view-join-lookups`

## 6. High-leverage adversarial and differential tests to add

- Hundreds of changed keys on disk for every kind of join, with `NULL`, text keys and repeated rows, compared with a simple loop, at limits of 128 KiB, 1, 2, 4 and 64 MiB.
- The same step with and without kept cursors: equal changes, and an equal smallest limit (F-001).
- A recursion with `LEFT JOIN`, `EXISTS` and `NOT EXISTS` on disk, where a commit changes the other side.

## 7. Validation results and unverified areas

Checks at `718c51b`, which contains all eight commits that were audited together (`dab1f4c` to `01d67cf`), in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 91 test programs, debug build | 2,206 passed, 0 failed, 14 ignored |

- So none of the findings of these reports makes an existing test fail.
- The unit tests of `fdb` ran in six parts at the same time.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- The measured times, and that files keep their size.
- Whether a real step needs a higher limit now (F-001), or another view is refused (F-002).
- How much smaller than 128 KiB the blocks get for rows with many number columns, and what that costs when a whole view is read.
