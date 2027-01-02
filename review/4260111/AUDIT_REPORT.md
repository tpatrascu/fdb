# Audit report: `4260111`

**vectorized_optimizer_dbsp_spine/vectorization_drift_plan.md implementation**

- **Target:** `426011164cda26a7d86b93d189e621c89f6f126b` (2026-12-17 21:40:13 +0200), range `4260111^..4260111`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/vectorization_drift_plan.md`, steps V0 to V5
- **Method:** One auditor read the changes outside tests. 700 random filters, 400 random queries and the joins were compared with SQLite. The random view test, the change stream test, a new test that creates views during writes, and the timing sets were compared with `cb99a76`, the code before this commit
- **Line numbers:** those of `4260111`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Filters now mark the rows they keep and copy only the needed columns at the end. Simple filters on numbers run directly on the table page, before long texts are read. Joins on one `INT64` column compare the numbers directly instead of building byte keys.

The main promise holds: a query that rejects all or most of 3,000 rows with 9,000-byte texts took 225 ms before and at most 0.3 ms now. Other queries cost the same CPU work as before. No check found a wrong row, and filters with guarded divisions fail or succeed exactly as before.

The condition concerns the gate: the plan demands that all checks pass before the work continues, and the random `DISTINCT` test did not.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:measure` | `src/exec/profile.rs`, test hooks in other files, `a1_2_bench/src/main.rs` | R-01 |
| `sub:selection` | `src/exec/{selection,batch,vec_expr}.rs`, `src/exec/pipeline/{spool,plan,pressure}.rs`, `src/dbsp/circuit.rs` | R-02, R-03 |
| `sub:scan` | `src/exec/mod.rs`, `src/exec/pipeline/scan.rs`, `src/db.rs`, `src/page/pax_leaf.rs` | R-04 |
| `sub:join` | `src/exec/keys.rs`, `src/exec/pipeline/join.rs` | R-05 |
| `sub:gate` | `tests/*`, `vectorization_drift_results.md`, `docs/EXECUTION.md` | R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 (V0) | Count copies and calls in tests, without cost in normal builds | `sub:measure` | Met | all counters are behind `cfg(test)` | – |
| R-02 (V1) | A selection never leaves the call, keeps the owners of its memory, and refuses without side effects | `sub:selection` | Met | read, and a unit test covers 48 combinations of owner and selection | – |
| R-03 (V2) | SQL and views share the filter code. Guarded expressions see only the rows that are still active | `sub:selection` | Met | 700 random filters with divisions, `CASE`, `COALESCE` and nested queries: 571 give the same rows as before and as SQLite, 129 are refused as before | – |
| R-04 (V3) | A filter on the page reads no long text of a rejected row, and no page memory escapes | `sub:scan` | Met | 3,000 rows with 9,000 bytes each, none kept: 225 ms before, 0.1 ms now. Results are right under concurrent writes | – |
| R-05 (V4) | `INT64` joins without byte keys, and the old path when memory is short | `sub:join` | Met | five joins of 120,000 rows with 3,000,000 bytes give the rows of SQLite; 2 percent less CPU work in memory | – |
| R-06 (V5) | All checks pass on the final code before the next step starts | `sub:gate` | Partial | the results document says "V is not signed off" | F-001 |

## 4. Canonical findings

### F-001: The gate was not passed, and a `DISTINCT` query can still fail depending on timing

- **Severity / Confidence / Category:** Low / Confirmed (documented by the author) / correctness
- **Slice / Req ID:** `sub:gate` / R-06
- **Location:** `plans/vectorized_optimizer_dbsp_spine/vectorization_drift_results.md`, section 1d; `src/exec/pipeline/agg.rs`, `init_distinct_progress`
- **Issue and failure scenario:** With 256 KiB and two workers, a `DISTINCT` aggregate sometimes fails although there is enough work that could be written to disk. The second worker asks for its first 4,096 bytes after the first worker has used all memory. The document reports 4 failures in 40 runs of the random test here, and 1 in 30 at `cb99a76`. The defect is older than this commit, which the document says plainly.
- **Evidence:** the results document. My 60 `DISTINCT` and grouped queries with 200,000 bytes, three runs each, were refused once in 180, as before.
- **Fix and regression test:** let all workers reserve their minimum before the first one reads rows. `0903f06` does this and adds tests.
- **At HEAD:** fixed (`0903f06`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing that is still open at HEAD.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:gate`: The gate was not passed, and a `DISTINCT` query can still fail depending on timing. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Random filters over nested queries, with divisions that only earlier conditions guard, compared with a build that evaluates every row on its own. The repository tests cover chosen cases.
- A scan with a filter on the page during concurrent splits, with columns that were added later and have defaults.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `4260111`, debug build | 841 passed, 0 failed, 1 ignored |
| 700 random filters, compared with `cb99a76` and SQLite | no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 229, 19 and 0 (before: 229, 18 and 0) |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,823, 1,913, 5,606 and 1,402 comparisons, no difference |
| Views created and dropped while two threads write, with much memory and with 1,000,000 bytes | 142 comparisons each, no difference |
| Change streams under concurrent writes | 7,915 snapshots, no difference |
| CPU instructions of 15 queries, five joins, 24 sorts and of changes under four views, optimized build, against `cb99a76` | between 2 percent fewer and 1 percent more |

With little memory, two asynchronous views stopped catching up. This is F-002 of `review/ff190ce`, which this commit does not change.

**Not verified**

- The times in the results document were not measured again one by one. My own set gives the same picture.
- That no page memory escapes was checked by reading and through the repository tests, not with a test of my own.
