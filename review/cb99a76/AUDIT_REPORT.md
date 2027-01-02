# Audit report: `cb99a76`

**implement A1.3 fixes**

- **Target:** `cb99a7663b39aadfc2d35cb0f31ed0afad0613e0` (2026-12-17 17:08:49 +0200), range `cb99a76^..cb99a76`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan_A1.3.md`. This commit fixes the failure that the last test run of `885709c` found, and closes the step
- **Method:** One auditor read the whole change. The random view test, the change stream test, the comparison with SQLite, the several-worker sorts and a repeated `EXCEPT` ran, and were compared with `885709c`
- **Line numbers:** those of `cb99a76`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass`**

Two places that read rows back from disk now ask the other workers of the query for memory if they are refused. The change is small and right: a refused read keeps nothing, so it can be repeated, and the waiting worker holds no lock that another worker needs. The new test fails without the fix.

Results, CPU work and the number of refused queries are the same as before. The one finding is about the record: the step was closed while its random test still failed now and then.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:reads` | `src/exec/pipeline/{pressure,scheduler,spool}.rs` | R-01, R-02 |
| `sub:gate` | `architecture_review_plan_A1.3_results.md`, `docs/EXECUTION.md` | R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Reading a block from disk asks the own sink and then the other workers for memory | `sub:reads` | Met | `pressure.rs`, `read_block_with_relief`, used by both reads; the new unit test covers both, with and without released memory | – |
| R-02 | The wait cannot block the workers it waits for, and ends if the query is canceled | `sub:reads` | Met | read: the output queue belongs to one caller, and neither read holds a lock during the wait | – |
| R-03 | All gates pass on the final code | `sub:gate` | Partial | the results document says that the random test and the test under load did not run on the final code | F-001 |

## 4. Canonical findings

### F-001: The step was closed while its random test still failed now and then

- **Severity / Confidence / Category:** Low / Confirmed (documented by the author later) / process
- **Slice / Req ID:** `sub:gate` / R-03
- **Location:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan_A1.3_results.md`, "Closure"
- **Issue and failure scenario:** The random test of `DISTINCT` and `EXCEPT` with 256 KiB and two workers did not run on the final code, and the document says so. It would have failed in some runs: the next step ran it 30 times on this commit, and one run failed. A worker reserves 4,096 bytes for its `DISTINCT` table when it starts, but the other worker may already have used all memory. Such a query then fails, depending on timing.
- **Evidence:** `vectorization_drift_results.md` in `4260111`, section 1d, and the explanation in `architecture_review_plan_A3_results.md` in `0903f06`. I repeated one `EXCEPT` 90 times with 256 KiB and two workers, and none failed, so the failure needs other data or timing.
- **Fix and regression test:** let all workers reserve their minimum before the first one reads rows. `0903f06` does this and adds tests.
- **At HEAD:** fixed (`0903f06`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing that is still open at HEAD.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:gate`: The step was closed while its random test still failed now and then. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- The results document names other reads from disk that were not checked: those of joins, top-k and windows. A test that refuses each of these reads once, with a second worker that could give memory back, would settle it.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `cb99a76`, debug build | 822 passed, 0 failed, 1 ignored |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,827, 1,905, 5,606 and 1,400 comparisons, no difference |
| Change streams under concurrent writes | 5,264 snapshots, no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 229, 18 and 0 (before: 231, 19 and 0) |
| 24 sorts with four workers, four runs each | refused with 262,144 bytes: 10, 10, 11 and 9 (before: 8, 12, 8 and 9); with 524,288 bytes: 4, 0, 3 and 1 (before: 3, 0, 1 and 0) |
| CPU instructions of 15 queries, five joins, 24 sorts and of changes under four views, optimized build, against `885709c` | the same, within 0.4 percent |

With two writers, one asynchronous view stopped catching up. This is F-002 of `review/ff190ce`, which this commit does not change.

**Not verified**

- The failure in the author's random test was not reproduced. The unit test that injects it passes.
- The other reads that the results document names as a remaining risk.
