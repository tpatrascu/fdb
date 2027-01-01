# Audit report: `35ca13c`

**fix review/46612f7**

- **Target:** `35ca13c7859e91c752c6db96e879569563cbba8f` (2026-12-05 12:32:04 +0200), range `35ca13c^..35ca13c`, without uncommitted changes
- **Plan / spec:** `review/46612f7/REPORT.md` and `review/46612f7/REMEDIATION_PLAN.md` (19 findings on `46612f7`)
- **Method:** One auditor read all changes, repeated the earlier tests and compared random batches with a model. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `35ca13c`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit fixes the findings on the batches of columns and the settings of the engine, and the fixes work. Rows added after `finish` are refused instead of lost, batches with other columns cause an error, and zero is refused for the three sizes. Filtered batches no longer keep the text of whole tables alive.

41,951 random parts were joined without a difference to a model, and no joined batch held more than 1.9 times the memory of its content. 21,454 random queries gave the same results as before. Two small gaps remain (F-001, F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:batches` | `src/exec/batch.rs`, `src/sql/types.rs`, `src/types.rs` | R-01 |
| `sub:pipelines` | `src/exec/pipeline/*`, `src/exec/mod.rs`, `src/exec/vec_expr.rs`, `docs`, `tests` | R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | No lost rows after `finish`, no batches with other columns, limits are checked | `sub:batches` | Met | `src/exec/batch.rs:73`. All four programs that showed the errors in `46612f7` now get errors or the right rows | – |
| R-02 | Sparse texts are copied before they are kept, and rows with weight zero are removed | `sub:pipelines` | Partial | `src/exec/batch.rs:615`. 80 rows with 80 KB of text now hold 82 KB instead of 41 MB | F-001 |
| R-03 | Settings are checked when the database is opened, and the documents are right | `sub:pipelines` | Partial | `src/exec/mod.rs:125`. Zero is refused, and both documents name `DbConfig::exec` | F-002 |

## 4. Canonical findings

### F-001: Streams still return rows with weight zero

- **Severity / Confidence / Category:** Low / Confirmed (read) / bug
- **Slice / Req ID:** `sub:pipelines` / R-02
- **Location:** `src/exec/pipeline/scheduler.rs:103` (`run_worker`), `:188`
- **Issue and failure scenario:** Rows with weight zero do not exist in the result and have to be removed. The commit does this where the workers hand rows to a sink. The iterator for streams is a second way through the same operators, and it returns these rows. The new comment on `PipelineSink` says that the scheduler removes them.
- **Evidence:** `PipelineBatchIter` was not changed. No SQL query gives it rows with weight zero at this commit, because `EXCEPT` and `INTERSECT` always end in a sink.
- **Fix and regression test:** use the same step in both. Test: a source with weights 0, 1 and -1 in both ways.
- **At HEAD:** fixed. `main` removes them in both

### F-002: A very large batch size still stops queries with a panic

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:pipelines` / R-03
- **Location:** `src/exec/mod.rs:125`
- **Issue and failure scenario:** The new check refuses zero for the three sizes, but there is no upper limit. Each worker reserves memory for a whole batch.
- **Evidence:** `target_batch_size = usize::MAX`: the database opens, and the first query panics with 'capacity overflow'. Other large values try to reserve as much memory.
- **Fix and regression test:** set an upper limit, for example one million rows. Test: the largest value.
- **At HEAD:** **still there** (`c7646b8`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:pipelines`: Streams still return rows with weight zero. At HEAD: fixed
- F-002 (Low), `sub:pipelines`: A very large batch size still stops queries with a panic. At HEAD: still there (`c7646b8`)

## 6. High-leverage adversarial and differential tests to add

- **F-001:** run each operator with both the scheduler and the iterator, with weights 0, 1 and -1.
- **F-002:** open a database with the largest value of each size.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `35ca13c`, debug build | 296 passed, 0 failed, 0 ignored |
| Parts of random batches with texts of 0 to 300 characters and NULL, joined by `concat` and by the coalescer | 41,951 agree with a model. Worst memory: 125,792 bytes for 65,664 bytes of content |
| Random operations on batches, and random streams | 7,956 operations and 3,000 streams agree |
| The programs that showed the findings on `46612f7` | all fixed except F-002 |
| 21,454 random SQL queries, compared with `3952179` and with SQLite | no new error. The 397 refused queries and 2 wrong results are those already described in `3952179` |
| 18 queries over texts, before and after, twice | between 34% faster and 23% slower, without a clear trend |

**Not verified**

- Another program was using the processor during part of the speed measurements, so they show only large differences.
